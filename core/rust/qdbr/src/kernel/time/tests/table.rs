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
use crate::allocator::AcVec;
use crate::kernel::expr::input::ColumnDesc;
use crate::kernel::expr::tests::layouts::utf16;
use crate::kernel::key_columns::KeyPart;
use crate::kernel::progress::Progress;
use crate::kernel::row_store::RowBatch;
use crate::kernel::time::asof::{AsofParts, Nearest};
use crate::kernel::time::clocks::NULL_TIME;
use crate::kernel::time::dense;
use crate::kernel::time::reach::Reach;
use crate::kernel::time::splice::store::{SpliceStore, SpliceStoreDriver};
use crate::kernel::time::table::frames::{Frame, FrameDesc, FrameRows, Place, Table};
use crate::kernel::time::table::keys::SearchKeys;
use crate::kernel::time::table::pairs::PairColumns;
use crate::kernel::time::table::ranges::{
    right_bound_of, RangeDriver, RangeJoin, STEP_DONE, STEP_HAS_DIRECT_OUTPUT,
    STEP_HAS_PACKED_OUTPUT, STEP_HAS_PARTIAL_OUTPUT, STEP_NEED_FRAME,
};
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

#[test]
fn forward_sweep_and_sparse_symbol_scan_cover_dense_sparse_partitions_tolerance_nulls_and_eviction()
{
    let mut rng = StdRng::seed_from_u64(0x5A0F_2026);

    // 1. Dense forward sweep across batches and partition boundaries for SYMBOL (DirectSymbol),
    //    VARCHAR, INT, and composite (SYMBOL, INT) keys, covering ASOF & LT, is_null_equal true &
    //    false, exact tolerance boundaries, NULL timestamps, duplicate timestamps, and cold start.
    for keys in [
        &[SqlType::SYMBOL][..],
        &[SqlType::VARCHAR],
        &[SqlType::INT],
        &[SqlType::SYMBOL, SqlType::INT],
    ] {
        for nearest in [Nearest::NotAfter, Nearest::Before] {
            for tolerance in [None, Some(0), Some(15)] {
                let size = Size { left: 600, right: 2_400, keys: 12 };
                let mut case = Case::new(keys, SAME_UNIT, size, 600, false, &mut rng);
                case.asof.nearest = nearest;
                case.asof.tolerance = tolerance;
                let time_col = case.asof.time();
                // Deterministic dense ascending timestamps (4 right rows per left row) with
                // leading NULL_TIME, duplicates, and a mid-stream gap.
                for (i, row) in case.asof.right.relation.rows.iter_mut().enumerate() {
                    let ts = 10_000 + (i as i64 / 2) * 2;
                    row[time_col] = long(ts);
                }
                case.table = TableCase::new(&mut case.asof.right, 600, false, &mut rng);
                for (i, row) in case.asof.left.rows.iter_mut().enumerate() {
                    let ts = match i {
                        0 => i64::MIN, // NULL_TIME
                        1 => 9_990,    // before first right row
                        n => 10_000 + (n as i64) * 4,
                    };
                    row[time_col] = long(ts);
                }
                for is_null_equal in [false, true] {
                    for k in &mut case.asof.right.keys {
                        k.is_null_equal = is_null_equal;
                    }
                    case.check(&mut rng);
                }
            }
        }
    }

    // 2. Sparse single-SYMBOL backward SIMD scan (64-at-a-time u32x16) across exact distances:
    //    0, 1, 15, 16, 63, 64, 65, 511, 512, 1000, 4095, 4096, 5000 (fallback), missing key,
    //    and NULL symbol, with and without tolerance, single frame and multi-frame.
    for &frame_max in &[10_000usize, 2_200] {
        for &tolerance in &[None, Some(6_000), Some(50)] {
            for &is_null_equal in &[false, true] {
                let right_rows = 6_000usize;
                let distances = [
                    0usize, 1, 15, 16, 63, 64, 65, 511, 512, 1_000, 4_095, 4_096, 5_000,
                ];
                let left_rows = distances.len() + 3;
                let size = Size { left: left_rows, right: right_rows, keys: 32 };
                let mut case = Case::new(
                    &[SqlType::SYMBOL],
                    SAME_UNIT,
                    size,
                    frame_max,
                    false,
                    &mut rng,
                );
                case.asof.nearest = Nearest::NotAfter;
                case.asof.tolerance = tolerance;
                case.asof.right.keys[0].is_null_equal = is_null_equal;
                let time_col = case.asof.time();
                // Fill right rows with symbol 1, then plant unique target symbols at exact distances
                // behind row 5_500 so each left row lands at a known backward scan depth.
                for (i, row) in case.asof.right.relation.rows.iter_mut().enumerate() {
                    row[0] = value(SqlType::SYMBOL, 1, false);
                    row[time_col] = long(1_000 + i as i64);
                }
                let anchor = 5_500usize;
                for (idx, &dist) in distances.iter().enumerate() {
                    let sym = (idx as u64) + 2;
                    let target_row = anchor - dist;
                    case.asof.right.relation.rows[target_row][0] =
                        value(SqlType::SYMBOL, sym, false);
                }
                // Plant a NULL symbol at distance 120.
                case.asof.right.relation.rows[anchor - 120][0] = null_of(SqlType::SYMBOL);
                let r_types = case.asof.right.relation.types.clone();
                let r_rows = std::mem::take(&mut case.asof.right.relation.rows);
                case.asof.right.relation = Relation::new(r_types, r_rows, 2, &mut rng);
                case.table = TableCase::new(&mut case.asof.right, frame_max, false, &mut rng);

                for (idx, &_dist) in distances.iter().enumerate() {
                    let sym = (idx as u64) + 2;
                    case.asof.left.rows[idx][0] = value(SqlType::SYMBOL, sym, false);
                    case.asof.left.rows[idx][time_col] = long(1_000 + anchor as i64);
                }
                // Extra rows: missing symbol, NULL symbol, and unsorted earlier timestamp.
                case.asof.left.rows[distances.len()][0] = value(SqlType::SYMBOL, 30, false);
                case.asof.left.rows[distances.len()][time_col] = long(1_000 + anchor as i64);
                case.asof.left.rows[distances.len() + 1][0] = null_of(SqlType::SYMBOL);
                case.asof.left.rows[distances.len() + 1][time_col] = long(1_000 + anchor as i64);
                case.asof.left.rows[distances.len() + 2][0] = value(SqlType::SYMBOL, 3, false);
                case.asof.left.rows[distances.len() + 2][time_col] = long(1_000 + 2_000);
                let l_types = case.asof.left.types.clone();
                let l_rows = std::mem::take(&mut case.asof.left.rows);
                case.asof.left = Relation::new(l_types, l_rows, 1, &mut rng);
                case.check(&mut rng);
            }
        }
    }

    // 3. Explicit frame eviction (`close_frame()`) between dense forward-sweep batches + OOM
    //    (`breach_everywhere`) on both dense sweep and sparse SIMD paths with 0 RSS leaks.
    for &(left, right, keys) in &[(400usize, 1_600usize, 8u64), (24, 3_000, 16)] {
        let mut case = Case::new(
            &[SqlType::SYMBOL],
            SAME_UNIT,
            Size { left, right, keys },
            800,
            false,
            &mut rng,
        );
        case.asof.nearest = Nearest::NotAfter;
        let time_col = case.asof.time();
        for (i, row) in case.asof.right.relation.rows.iter_mut().enumerate() {
            row[time_col] = long(10_000 + i as i64);
        }
        case.table = TableCase::new(&mut case.asof.right, 800, false, &mut rng);
        for (i, row) in case.asof.left.rows.iter_mut().enumerate() {
            row[time_col] = long(10_000 + (i * (right / left.max(1))) as i64);
        }
        // Evict open frame between batches and verify exact results against oracle.
        let tas = TestAllocatorState::new();
        let alloc = &tas.allocator();
        let mut drivers = case.drivers(1, alloc).unwrap();
        let table = case.table.open(&case.asof.right, alloc).unwrap();
        let mut outputs = Outputs::new(alloc);
        let mut actual = Vec::new();
        for range in cut(case.asof.left.rows.len(), 64, &mut rng) {
            let batch = case
                .asof
                .left
                .batch(&case.asof.left.rows[range.clone()], &mut rng);
            let (driver, memory) = &mut drivers[0];
            case.join(
                driver,
                &table,
                (&batch.descs, range.len()),
                outputs.batch(),
                memory,
                &mut rng,
            )
            .unwrap();
            actual.extend(outputs.take());
            outputs.end();
            batch.end();
            // Force frame eviction between batches so sweep carry-over must handle reopen.
            driver.search().close_frame();
            *memory = None;
        }
        assert_eq!(actual, case.expected());
        drop((drivers, outputs, table));
        assert_eq!(tas.rss_mem_used(), 0);

        breach_everywhere(|tas| {
            let alloc = &tas.allocator();
            let mut r = StdRng::seed_from_u64(0x5A0F_2027);
            let mut drvs = case.drivers(1, alloc)?;
            let batches = cut(case.asof.left.rows.len(), 128, &mut r);
            let mut out = Outputs::new(alloc);
            case.join_all(&mut drvs, &batches, &mut out, &mut r, alloc)
                .map(|_| ())
        });
    }
}

#[test]
fn forward_sweep_unresolved_compaction_preserves_all_targets_with_non_monotone_and_equal_after() {
    use crate::kernel::time::reach::Unit;

    let tas = TestAllocatorState::new();
    let alloc = &tas.allocator();
    let mut rng = StdRng::seed_from_u64(0xC072_2026);

    // Two-frame SYMBOL right table:
    // - Frame 0 (`ts = 1_000..1_063`, 64 rows): unique symbols `sym00..sym31` with payloads `100..131`.
    // - Frame 1 (`ts = 2_000..2_063`, 64 rows): ONLY `sym_other` (none of `sym00..sym31`), so
    //   every target in Frame 1 runs `run_forward_sweep` and leaves all 32 targets unresolved!
    let mut right_rows = Vec::with_capacity(128);
    for i in 0..32usize {
        right_rows.push(vec![
            Some(utf16(&format!("sym{i:02}"))),
            long(1_000 + i as i64 * 2),
            long(100 + i as i64),
        ]);
    }
    for i in 32..64usize {
        right_rows.push(vec![
            Some(utf16("sym_other")),
            long(1_064 + i as i64),
            long(999),
        ]);
    }
    for i in 0..64usize {
        right_rows.push(vec![
            Some(utf16("sym_other")),
            long(2_000 + i as i64),
            long(999),
        ]);
    }
    let right_rel = Relation::new(
        vec![SqlType::SYMBOL, MICRO, SqlType::LONG],
        right_rows,
        1,
        &mut rng,
    );

    let frame_descs = [
        FrameDesc {
            first_time: 1_000,
            last_time: 1_127,
            rows: 64,
            is_exact: 1,
        },
        FrameDesc {
            first_time: 2_000,
            last_time: 2_063,
            rows: 64,
            is_exact: 1,
        },
    ];
    let table = unsafe { Table::new(&frame_descs, &[right_rel.symbol_map(0)], alloc) }.unwrap();
    let f0_batch = right_rel.batch(&right_rel.rows[0..64], &mut rng);
    let f1_batch = right_rel.batch(&right_rel.rows[64..128], &mut rng);
    let f0_times: Vec<i64> = right_rel.rows[0..64]
        .iter()
        .map(|r| time_of(&r[1]))
        .collect();
    let f1_times: Vec<i64> = right_rel.rows[64..128]
        .iter()
        .map(|r| time_of(&r[1]))
        .collect();
    let mut f0_descs = f0_batch.descs.clone();
    f0_descs[1] = dense(MICRO, &f0_times);
    let mut f1_descs = f1_batch.descs.clone();
    f1_descs[1] = dense(MICRO, &f1_times);
    let lasting = [1u8; 3];

    let table_spec = Arc::try_new_in(
        TableSpec::new(
            TableParts {
                output: &[(2, SqlType::LONG)],
                time: (1, MICRO),
                keys: &[KeyPart { ty: SqlType::SYMBOL, is_null_equal: false }],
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

    // Case A: 32 unresolved targets with EQUAL `after` (identical left timestamps = 2_040,
    // tolerance = 1_100). `sort_unstable_by_key` previously permuted equal keys and clobbered
    // slots during in-place compaction.
    {
        let left_rows: Vec<Row> = (0..32usize)
            .map(|i| vec![Some(utf16(&format!("sym{i:02}"))), long(2_040)])
            .collect();
        let left_rel = Relation::new(vec![SqlType::SYMBOL, MICRO], left_rows, 2, &mut rng);
        let left_batch = left_rel.batch(&left_rel.rows, &mut rng);
        let parts = AsofParts {
            nearest: Nearest::NotAfter,
            time: (1, MICRO),
            before: Reach::Constant(0),
            tolerance: Some(1_100),
            check: None,
        };
        let mut driver = TableAsofDriver::new(&table_spec, &parts, None, alloc).unwrap();
        let mut outputs = Outputs::new(alloc);
        unsafe { driver.begin(&table, &left_batch.descs, 32) }.unwrap();
        loop {
            match unsafe { driver.next(&table, outputs.batch()) }.unwrap() {
                Progress::HasOutput => break,
                Progress::NeedsInput => {
                    let (descs, rows) = match driver.search().wanted() {
                        0 => (&f0_descs[..], 64),
                        1 => (&f1_descs[..], 64),
                        w => panic!("unexpected wanted frame {w}"),
                    };
                    unsafe {
                        driver
                            .search()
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
        let rows = outputs.take();
        assert_eq!(rows.len(), 32);
        for (i, row) in rows.iter().enumerate() {
            assert_eq!(
                time_of(&row[2]),
                100 + i as i64,
                "equal-after target {i} lost or clobbered"
            );
        }
        outputs.end();
        left_batch.end();
    }

    // Case B: Non-monotone `after` with `Reach::Column` and tolerance where targets have
    // different `through` and `after` values across ascending/unsorted rows (some within
    // tolerance and some just outside tolerance).
    {
        let left_rows: Vec<Row> = (0..32usize)
            .map(|i| {
                // Alternate `before` reach between 0 and 40 while `ts` stays near 2_050 so
                // `through` and `after` vary across targets (mixed hits & tolerance misses).
                let before = if i % 2 == 0 { 0i64 } else { 40 };
                let ts = 2_040 + (i as i64 % 5) * 3;
                vec![Some(utf16(&format!("sym{i:02}"))), long(ts), long(before)]
            })
            .collect();
        let left_rel = Relation::new(
            vec![SqlType::SYMBOL, MICRO, SqlType::LONG],
            left_rows,
            3,
            &mut rng,
        );
        let left_batch = left_rel.batch(&left_rel.rows, &mut rng);
        let parts = AsofParts {
            nearest: Nearest::NotAfter,
            time: (1, MICRO),
            before: Reach::Column(2, Unit { length: 1, per: 1 }),
            tolerance: Some(1_010),
            check: None,
        };
        let mut driver = TableAsofDriver::new(&table_spec, &parts, None, alloc).unwrap();
        let mut outputs = Outputs::new(alloc);
        unsafe { driver.begin(&table, &left_batch.descs, 32) }.unwrap();
        loop {
            match unsafe { driver.next(&table, outputs.batch()) }.unwrap() {
                Progress::HasOutput => break,
                Progress::NeedsInput => {
                    let (descs, rows) = match driver.search().wanted() {
                        0 => (&f0_descs[..], 64),
                        1 => (&f1_descs[..], 64),
                        w => panic!("unexpected wanted frame {w}"),
                    };
                    unsafe {
                        driver
                            .search()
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
        let rows = outputs.take();
        assert_eq!(rows.len(), 32);
        for (i, row) in rows.iter().enumerate() {
            let ts = time_of(&left_rel.rows[i][1]);
            let before = time_of(&left_rel.rows[i][2]);
            let eff = ts - before;
            let right_ts = 1_000 + i as i64 * 2;
            let expected = if right_ts >= eff - 1_010 {
                100 + i as i64
            } else {
                i64::MIN
            };
            assert_eq!(
                time_of(&row[3]),
                expected,
                "variable-reach target {i} mismatch"
            );
        }
        outputs.end();
        left_batch.end();
    }

    // Case C: Explicitly non-monotone `after` with ascending `through` on `TableSearch`, directly
    // exercising `run_forward_sweep`'s out-of-place `entries` + `sort_run` compaction path.
    {
        let left_rows: Vec<Row> = (0..32usize)
            .map(|i| vec![Some(utf16(&format!("sym{i:02}")))])
            .collect();
        let left_rel = Relation::new(vec![SqlType::SYMBOL], left_rows, 4, &mut rng);
        let left_batch = left_rel.batch(&left_rel.rows, &mut rng);
        let mut keys = SearchKeys::new_for_table(table_spec.keys(), alloc).unwrap();
        let mut search = TableSearch::new(Arc::clone(&table_spec), &[], true, alloc).unwrap();
        let err = unsafe { keys.read_left(table_spec.keys(), &table, &left_batch.descs, 32, true) }
            .unwrap();
        assert!(err.is_none());
        let (through, after) = search.bounds();
        for i in 0..32usize {
            through.push(2_010 + i as i64).unwrap();
            // Alternating low (950) and high (1_080) lower bounds: strictly non-monotone!
            // Frame 0 holds `sym{i}` at `ts = 1_000 + 2*i` (1_000..1_062), so even targets pass
            // (`ts > 950`) and odd targets fall outside tolerance (`ts <= 1_080`).
            after.push(if i % 2 == 0 { 950 } else { 1_080 }).unwrap();
        }
        search.begin(&keys, &table, 0, 1, false).unwrap();
        let mut scratch_batch = RowBatch::new(alloc);
        loop {
            match unsafe { search.next(&mut keys, &table, &mut scratch_batch) }.unwrap() {
                Progress::HasOutput => break,
                Progress::NeedsInput => {
                    let (descs, rows) = match search.wanted() {
                        0 => (&f0_descs[..], 64),
                        1 => (&f1_descs[..], 64),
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
        let mut outputs = Outputs::new(alloc);
        let mut addresses = AcVec::new_in(alloc.clone());
        let found = search.found();
        assert_eq!(found.len(), 32);
        unsafe {
            search
                .kept()
                .share(
                    found.iter().copied(),
                    found.len(),
                    &mut addresses,
                    outputs.batch(),
                )
                .unwrap();
        }
        outputs.batch().end(32, None).unwrap();
        let rows = outputs.take();
        assert_eq!(rows.len(), 32);
        for (i, row) in rows.iter().enumerate() {
            let expected = if i % 2 == 0 { 100 + i as i64 } else { i64::MIN };
            assert_eq!(
                time_of(&row[0]),
                expected,
                "non-monotone after target {i} mismatch"
            );
        }
        outputs.end();
        left_batch.end();
    }

    f0_batch.end();
    f1_batch.end();
    drop((table, table_spec));
    assert_eq!(tas.rss_mem_used(), 0);
}

#[test]
fn oom_during_flush_sweep_forward_sweep_and_sparse_scan_allows_close_frame_and_reuse() {
    let mut rng = StdRng::seed_from_u64(0xC073_2026);
    // 2 frames of 400 rows each (800 right rows) with 32 SYMBOL keys.
    // Batches:
    // - Batch 0 (100 dense rows in Frame 0): populates forward sweep on Frame 0.
    // - Batch 1 (100 dense rows in Frame 1): transitions Frame 0 -> Frame 1, triggering
    //   `flush_sweep_to_track` AND `run_forward_sweep` on Frame 1.
    // - Batch 2 (4 sparse rows in Frame 1): triggers `run_sparse_symbol_scan` on Frame 1.
    let mut case = Case::new(
        &[SqlType::SYMBOL],
        SAME_UNIT,
        Size { left: 204, right: 800, keys: 32 },
        400,
        false,
        &mut rng,
    );
    case.asof.nearest = Nearest::NotAfter;
    case.asof.tolerance = None;
    let time_col = case.asof.time();
    for (i, row) in case.asof.right.relation.rows.iter_mut().enumerate() {
        row[time_col] = long(10_000 + i as i64);
    }
    case.table = TableCase::new(&mut case.asof.right, 400, false, &mut rng);
    // Force exact two frames of 400 rows each.
    case.table.frames = vec![0..400, 400..800];
    for (i, row) in case.asof.left.rows.iter_mut().enumerate() {
        let ts = if i < 100 {
            10_000 + i as i64 * 4
        } else if i < 200 {
            10_400 + (i - 100) as i64 * 4
        } else {
            10_400 + (i - 200) as i64 * 99
        };
        row[time_col] = long(ts);
    }
    let expected = case.expected();
    let batches = [0..100usize, 100..200, 200..204];

    // Breach every single allocation point across Batch 0 -> Batch 1 (flush_sweep_to_track) ->
    // Batch 2 (sparse scan), explicitly calling `close_frame()` on error, then renewing and
    // reusing the SAME driver with a raised limit to verify zero torn state and zero leaks.
    breach_everywhere(|tas| {
        let alloc = &tas.allocator();
        let mut r = StdRng::seed_from_u64(0xC073_2027);
        let mut drivers = case.drivers(1, alloc)?;
        let table = case.table.open(&case.asof.right, alloc)?;
        let mut outputs = Outputs::new(alloc);
        let run = (|| -> KernelResult<()> {
            for range in &batches {
                let batch = case
                    .asof
                    .left
                    .batch(&case.asof.left.rows[range.clone()], &mut r);
                let (driver, memory) = &mut drivers[0];
                let res = case.join(
                    driver,
                    &table,
                    (&batch.descs, range.len()),
                    outputs.batch(),
                    memory,
                    &mut r,
                );
                if let Err(err) = res {
                    // Must NOT panic on `debug_assert!(self.held.is_copied())`!
                    driver.search().close_frame();
                    *memory = None;
                    outputs.end();
                    batch.end();
                    return Err(err);
                }
                let _ = outputs.take();
                outputs.end();
                batch.end();
            }
            Ok(())
        })();
        if let Err(err) = run {
            // Restore memory budget, renew the SAME driver, and confirm it produces exact output.
            tas.set_mem_rss_limit(usize::MAX);
            tas.set_tracker_limit(usize::MAX);
            let (driver, memory) = &mut drivers[0];
            driver.search().close_frame();
            *memory = None;
            driver.renew(&mut Excess::new(0));
            let mut recovered = Vec::new();
            for range in &batches {
                let batch = case
                    .asof
                    .left
                    .batch(&case.asof.left.rows[range.clone()], &mut r);
                case.join(
                    driver,
                    &table,
                    (&batch.descs, range.len()),
                    outputs.batch(),
                    memory,
                    &mut r,
                )
                .unwrap();
                recovered.extend(outputs.take());
                outputs.end();
                batch.end();
            }
            assert_eq!(recovered, expected);
            return Err(err);
        }
        Ok(())
    });

    // Also breach RSS limit directly right before the Frame 0 -> Frame 1 transition (without a
    // query memory tracker, so `flush_sweep_to_track`'s pre-check passes and OOM occurs mid-flush
    // after `held.take()`). Verify `flush_sweep_to_track` rolls back cleanly so `close_frame()`
    // never panics on `debug_assert!(self.held.is_copied())` and driver reuse yields exact rows.
    for extra in [0usize, 64, 256, 512, 1_024, 2_048] {
        let tas = TestAllocatorState::new();
        let alloc = &tas.allocator();
        let mut r = StdRng::seed_from_u64(0xC073_2028);
        let mut drivers = case.drivers(1, alloc).unwrap();
        let table = case.table.open(&case.asof.right, alloc).unwrap();
        let mut outputs = Outputs::new(alloc);

        // Run Batch 0 with full memory to populate `self.sweep` on Frame 0.
        let b0 = case.asof.left.batch(&case.asof.left.rows[0..100], &mut r);
        let (driver, memory) = &mut drivers[0];
        case.join(
            driver,
            &table,
            (&b0.descs, 100),
            outputs.batch(),
            memory,
            &mut r,
        )
        .unwrap();
        let _ = outputs.take();
        outputs.end();
        b0.end();

        // Clamp RSS tight before Batch 1 crosses into Frame 1 (triggers `flush_sweep_to_track`).
        let used = tas.rss_mem_used();
        tas.set_mem_rss_limit(used + extra);
        let b1 = case.asof.left.batch(&case.asof.left.rows[100..200], &mut r);
        let res = case.join(
            driver,
            &table,
            (&b1.descs, 100),
            outputs.batch(),
            memory,
            &mut r,
        );
        if res.is_err() {
            driver.search().close_frame();
            *memory = None;
        }
        outputs.end();
        b1.end();

        // Restore limit, renew driver, and verify exact end-to-end execution + 0 leaks.
        tas.set_mem_rss_limit(usize::MAX);
        driver.search().close_frame();
        *memory = None;
        driver.renew(&mut Excess::new(0));
        let mut recovered = Vec::new();
        for range in &batches {
            let batch = case
                .asof
                .left
                .batch(&case.asof.left.rows[range.clone()], &mut r);
            case.join(
                driver,
                &table,
                (&batch.descs, range.len()),
                outputs.batch(),
                memory,
                &mut r,
            )
            .unwrap();
            recovered.extend(outputs.take());
            outputs.end();
            batch.end();
        }
        assert_eq!(recovered, expected);
        drop((drivers, outputs, table));
        assert_eq!(tas.rss_mem_used(), 0);
    }
}

#[test]
fn flush_sweep_oom_followed_by_sparse_scan_and_settle_does_not_panic_oob() {
    let tas = TestAllocatorState::new();
    let alloc = &tas.allocator();
    let mut rng = StdRng::seed_from_u64(0xF105_0001);

    // 1a. Single-SYMBOL sparse scan: Frame 0 populates `self.sweep` (64 symbols via warm
    // `is_direct_frame` sweep so `HeldRows` stays near-zero capacity), then Batch 1 crosses
    // Frame 0 -> Frame 1 with 0-headroom RSS so `flush_sweep_to_track()` deterministically OOMs
    // inside `reach(1)`, followed on Frame 1 by a 1-row sparse lookup that runs
    // `run_sparse_symbol_scan` and queries `self.track.latest(key, ...)` for an unresolved key.
    {
        let mut right_rows = Vec::with_capacity(65 + 2_048);
        right_rows.push(vec![Some(utf16("sym_pad")), long(1_000), long(999)]);
        for i in 0..64usize {
            right_rows.push(vec![
                Some(utf16(&format!("sym{i:02}"))),
                long(1_001 + i as i64),
                long(100 + i as i64),
            ]);
        }
        for i in 0..2_048usize {
            right_rows.push(vec![
                Some(utf16("sym_pad")),
                long(10_000 + i as i64),
                long(999),
            ]);
        }
        let right_rel = Relation::new(
            vec![SqlType::SYMBOL, MICRO, SqlType::LONG],
            right_rows,
            1,
            &mut rng,
        );
        let frame_descs = [
            FrameDesc {
                first_time: 1_000,
                last_time: 1_064,
                rows: 65,
                is_exact: 1,
            },
            FrameDesc {
                first_time: 10_000,
                last_time: 12_047,
                rows: 2_048,
                is_exact: 1,
            },
        ];
        let table = unsafe { Table::new(&frame_descs, &[right_rel.symbol_map(0)], alloc) }.unwrap();
        let f0_batch = right_rel.batch(&right_rel.rows[0..65], &mut rng);
        let f1_batch = right_rel.batch(&right_rel.rows[65..65 + 2_048], &mut rng);
        let f0_times: Vec<i64> = right_rel.rows[0..65]
            .iter()
            .map(|r| time_of(&r[1]))
            .collect();
        let f1_times: Vec<i64> = right_rel.rows[65..65 + 2_048]
            .iter()
            .map(|r| time_of(&r[1]))
            .collect();
        let f0_syms: Vec<i32> = right_rel.rows[0..65]
            .iter()
            .map(|r| {
                right_rel.dictionaries[0]
                    .as_ref()
                    .unwrap()
                    .key(r[0].as_ref().unwrap())
                    .unwrap()
            })
            .collect();
        let f1_syms: Vec<i32> = right_rel.rows[65..65 + 2_048]
            .iter()
            .map(|r| {
                right_rel.dictionaries[0]
                    .as_ref()
                    .unwrap()
                    .key(r[0].as_ref().unwrap())
                    .unwrap()
            })
            .collect();
        let f0_vals: Vec<i64> = right_rel.rows[0..65]
            .iter()
            .map(|r| time_of(&r[2]))
            .collect();
        let f1_vals: Vec<i64> = right_rel.rows[65..65 + 2_048]
            .iter()
            .map(|r| time_of(&r[2]))
            .collect();
        let mut f0_descs = f0_batch.descs.clone();
        f0_descs[0] = dense(SqlType::SYMBOL, &f0_syms);
        f0_descs[0].symbols = right_rel.dictionaries[0].as_ref().unwrap().address();
        f0_descs[1] = dense(MICRO, &f0_times);
        f0_descs[2] = dense(SqlType::LONG, &f0_vals);
        let mut f1_descs = f1_batch.descs.clone();
        f1_descs[0] = dense(SqlType::SYMBOL, &f1_syms);
        f1_descs[0].symbols = right_rel.dictionaries[0].as_ref().unwrap().address();
        f1_descs[1] = dense(MICRO, &f1_times);
        f1_descs[2] = dense(SqlType::LONG, &f1_vals);
        let lasting = [1u8; 3];

        let table_spec = Arc::try_new_in(
            TableSpec::new(
                TableParts {
                    output: &[(2, SqlType::LONG)],
                    time: (1, MICRO),
                    keys: &[KeyPart { ty: SqlType::SYMBOL, is_null_equal: false }],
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
        let parts = AsofParts {
            nearest: Nearest::NotAfter,
            time: (1, MICRO),
            before: Reach::Constant(0),
            tolerance: None,
            check: None,
        };
        let mut driver = TableAsofDriver::new(&table_spec, &parts, None, alloc).unwrap();
        let mut outputs = Outputs::new(alloc);

        let open_wanted = |driver: &mut TableAsofDriver| {
            let (descs, rows) = match driver.search().wanted() {
                0 => (&f0_descs[..], 65),
                1 => (&f1_descs[..], 2_048),
                w => panic!("unexpected wanted frame {w}"),
            };
            unsafe {
                driver
                    .search()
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
        };

        // Batch 0a: seeds `self.sweep` at `origin = 1, pos = 1` on Frame 0.
        let b0a_rel = Relation::new(
            vec![SqlType::SYMBOL, MICRO],
            vec![vec![Some(utf16("sym_pad")), long(1_000)]],
            2,
            &mut rng,
        );
        let b0a = b0a_rel.batch(&b0a_rel.rows, &mut rng);
        unsafe { driver.begin(&table, &b0a.descs, 1) }.unwrap();
        loop {
            match unsafe { driver.next(&table, outputs.batch()) }.unwrap() {
                Progress::HasOutput => break,
                Progress::NeedsInput => open_wanted(&mut driver),
                other => panic!("unexpected progress {other:?}"),
            }
        }
        assert_eq!(time_of(&outputs.take()[0][2]), 999);
        outputs.end();
        b0a.end();

        // Batch 0b: warm forward sweep `1..65` populates `self.sweep` with 64 symbols via direct
        // frame gather (no `HeldRows` growth).
        let b0b_rows: Vec<Row> = (0..64usize)
            .map(|i| vec![Some(utf16(&format!("sym{i:02}"))), long(1_001 + i as i64)])
            .collect();
        let b0b_rel = Relation::new(vec![SqlType::SYMBOL, MICRO], b0b_rows, 3, &mut rng);
        let b0b = b0b_rel.batch(&b0b_rel.rows, &mut rng);
        unsafe { driver.begin(&table, &b0b.descs, 64) }.unwrap();
        loop {
            match unsafe { driver.next(&table, outputs.batch()) }.unwrap() {
                Progress::HasOutput => break,
                Progress::NeedsInput => open_wanted(&mut driver),
                other => panic!("unexpected progress {other:?}"),
            }
        }
        let rows0 = outputs.take();
        assert_eq!(rows0.len(), 64);
        for (i, row) in rows0.iter().enumerate() {
            assert_eq!(time_of(&row[2]), 100 + i as i64);
        }
        outputs.end();
        b0b.end();

        // Batch 1: 2 sparse rows spanning 1_990 rows (> 2 * SWEEP_MAX_RATIO = 32) cross Frame 0 ->
        // Frame 1. Zero-headroom RSS forces `flush_sweep_to_track()` to OOM inside `reach(1)`,
        // then Frame 1 runs `run_sparse_symbol_scan` and calls `self.track.latest` for `sym05`.
        let b1_rel = Relation::new(
            vec![SqlType::SYMBOL, MICRO],
            vec![
                vec![Some(utf16("sym05")), long(10_010)],
                vec![Some(utf16("sym06")), long(12_000)],
            ],
            4,
            &mut rng,
        );
        let b1 = b1_rel.batch(&b1_rel.rows, &mut rng);
        unsafe { driver.begin(&table, &b1.descs, 2) }.unwrap();
        tas.set_mem_rss_limit(tas.rss_mem_used());
        let first_step = unsafe { driver.next(&table, outputs.batch()) }.unwrap();
        assert_eq!(first_step, Progress::NeedsInput);
        assert_eq!(driver.search().wanted(), 1);
        tas.set_mem_rss_limit(usize::MAX);

        open_wanted(&mut driver);
        loop {
            match unsafe { driver.next(&table, outputs.batch()) }.unwrap() {
                Progress::HasOutput => break,
                Progress::NeedsInput => open_wanted(&mut driver),
                other => panic!("unexpected progress {other:?}"),
            }
        }
        let rows1 = outputs.take();
        assert_eq!(rows1.len(), 2);
        assert_eq!(time_of(&rows1[0][2]), 105);
        assert_eq!(time_of(&rows1[1][2]), 106);
        outputs.end();
        b1.end();
        driver.search().close_frame();
        f0_batch.end();
        f1_batch.end();
        drop((driver, outputs, table, table_spec));
        assert_eq!(tas.rss_mem_used(), 0);
    }

    // 1b. Non-SYMBOL LONG key hitting `settle()` on Frame 1 after `flush_sweep_to_track()` OOM.
    {
        let mut right_rows = Vec::with_capacity(65 + 2_048);
        right_rows.push(vec![long(999), long(1_000), long(9_999)]);
        for i in 0..64usize {
            right_rows.push(vec![
                long(i as i64),
                long(1_001 + i as i64),
                long(200 + i as i64),
            ]);
        }
        for i in 0..2_048usize {
            right_rows.push(vec![long(999), long(10_000 + i as i64), long(9_999)]);
        }
        let right_rel = Relation::new(
            vec![SqlType::LONG, MICRO, SqlType::LONG],
            right_rows,
            10,
            &mut rng,
        );
        let frame_descs = [
            FrameDesc {
                first_time: 1_000,
                last_time: 1_064,
                rows: 65,
                is_exact: 1,
            },
            FrameDesc {
                first_time: 10_000,
                last_time: 12_047,
                rows: 2_048,
                is_exact: 1,
            },
        ];
        let table = unsafe { Table::new(&frame_descs, &[], alloc) }.unwrap();
        let f0_batch = right_rel.batch(&right_rel.rows[0..65], &mut rng);
        let f1_batch = right_rel.batch(&right_rel.rows[65..65 + 2_048], &mut rng);
        let f0_times: Vec<i64> = right_rel.rows[0..65]
            .iter()
            .map(|r| time_of(&r[1]))
            .collect();
        let f1_times: Vec<i64> = right_rel.rows[65..65 + 2_048]
            .iter()
            .map(|r| time_of(&r[1]))
            .collect();
        let f0_vals: Vec<i64> = right_rel.rows[0..65]
            .iter()
            .map(|r| time_of(&r[2]))
            .collect();
        let f1_vals: Vec<i64> = right_rel.rows[65..65 + 2_048]
            .iter()
            .map(|r| time_of(&r[2]))
            .collect();
        let mut f0_descs = f0_batch.descs.clone();
        f0_descs[1] = dense(MICRO, &f0_times);
        f0_descs[2] = dense(SqlType::LONG, &f0_vals);
        let mut f1_descs = f1_batch.descs.clone();
        f1_descs[1] = dense(MICRO, &f1_times);
        f1_descs[2] = dense(SqlType::LONG, &f1_vals);
        let lasting = [1u8; 3];

        let table_spec = Arc::try_new_in(
            TableSpec::new(
                TableParts {
                    output: &[(2, SqlType::LONG)],
                    time: (1, MICRO),
                    keys: &[KeyPart { ty: SqlType::LONG, is_null_equal: false }],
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
        let parts = AsofParts {
            nearest: Nearest::NotAfter,
            time: (1, MICRO),
            before: Reach::Constant(0),
            tolerance: None,
            check: None,
        };
        let mut driver = TableAsofDriver::new(&table_spec, &parts, None, alloc).unwrap();
        let mut outputs = Outputs::new(alloc);

        let open_wanted = |driver: &mut TableAsofDriver| {
            let (descs, rows) = match driver.search().wanted() {
                0 => (&f0_descs[..], 65),
                1 => (&f1_descs[..], 2_048),
                w => panic!("unexpected wanted frame {w}"),
            };
            unsafe {
                driver
                    .search()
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
        };

        // Batch 0a: seed `self.sweep` at `origin = 1, pos = 1`.
        let b0a_rel = Relation::new(
            vec![SqlType::LONG, MICRO],
            vec![vec![long(999), long(1_000)]],
            11,
            &mut rng,
        );
        let b0a = b0a_rel.batch(&b0a_rel.rows, &mut rng);
        unsafe { driver.begin(&table, &b0a.descs, 1) }.unwrap();
        loop {
            match unsafe { driver.next(&table, outputs.batch()) }.unwrap() {
                Progress::HasOutput => break,
                Progress::NeedsInput => open_wanted(&mut driver),
                other => panic!("unexpected progress {other:?}"),
            }
        }
        let _ = outputs.take();
        outputs.end();
        b0a.end();

        // Batch 0b: warm forward sweep `1..65` populates 64 keys in `self.sweep`.
        let b0b_rows: Vec<Row> = (0..64usize)
            .map(|i| vec![long(i as i64), long(1_001 + i as i64)])
            .collect();
        let b0b_rel = Relation::new(vec![SqlType::LONG, MICRO], b0b_rows, 12, &mut rng);
        let b0b = b0b_rel.batch(&b0b_rel.rows, &mut rng);
        unsafe { driver.begin(&table, &b0b.descs, 64) }.unwrap();
        loop {
            match unsafe { driver.next(&table, outputs.batch()) }.unwrap() {
                Progress::HasOutput => break,
                Progress::NeedsInput => open_wanted(&mut driver),
                other => panic!("unexpected progress {other:?}"),
            }
        }
        assert_eq!(outputs.take().len(), 64);
        outputs.end();
        b0b.end();

        // Batch 1: 2 sparse LONG rows spanning 1_990 rows (> 2 * SWEEP_MAX_RATIO = 32) cross
        // Frame 0 -> Frame 1 -> `flush_sweep_to_track()` OOMs inside `reach(1)`, then Frame 1
        // falls back directly to backward search + `settle()` -> `track.latest`.
        let b1_rel = Relation::new(
            vec![SqlType::LONG, MICRO],
            vec![vec![long(7), long(10_010)], vec![long(8), long(12_000)]],
            13,
            &mut rng,
        );
        let b1 = b1_rel.batch(&b1_rel.rows, &mut rng);
        unsafe { driver.begin(&table, &b1.descs, 2) }.unwrap();
        tas.set_mem_rss_limit(tas.rss_mem_used());
        let first_step = unsafe { driver.next(&table, outputs.batch()) }.unwrap();
        assert_eq!(first_step, Progress::NeedsInput);
        assert_eq!(driver.search().wanted(), 1);
        tas.set_mem_rss_limit(usize::MAX);

        open_wanted(&mut driver);
        loop {
            match unsafe { driver.next(&table, outputs.batch()) }.unwrap() {
                Progress::HasOutput => break,
                Progress::NeedsInput => open_wanted(&mut driver),
                other => panic!("unexpected progress {other:?}"),
            }
        }
        let rows1 = outputs.take();
        assert_eq!(rows1.len(), 2);
        assert_eq!(time_of(&rows1[0][2]), 207);
        assert_eq!(time_of(&rows1[1][2]), 208);
        outputs.end();
        b1.end();
        driver.search().close_frame();
        f0_batch.end();
        f1_batch.end();
        drop((driver, outputs, table, table_spec));
        assert_eq!(tas.rss_mem_used(), 0);
    }
}

#[test]
fn flush_sweep_oom_preserves_track_next_first_preventing_future_rows() {
    let tas = TestAllocatorState::new();
    let alloc = &tas.allocator();
    let mut rng = StdRng::seed_from_u64(0xF105_0002);

    // Frame 0 (`ts = 1_000..1_064`, 65 rows): row 0 padding, rows 1..65 keys `0..64` (`100 + k`).
    // Frame 1 (`ts = 10_000..19_756`, 392 rows):
    //   - row 135 (`ts = 19_500`): key `7`, payload `777` (future relative to `ts = 15_000`).
    //   - rows 136..392 (`ts = 19_501..19_756`, 256 rows > FIRST_BLOCK + 2*FIRST_BLOCK = 192):
    //     padding key `999`, so backward search for key `3` from `ts = 20_000` activates
    //     `learns_before` BEFORE crossing row 135 and learns key `7` at `ts = 19_500`.
    let mut right_rows = Vec::with_capacity(65 + 392);
    right_rows.push(vec![long(999), long(1_000), long(9_999)]);
    for i in 0..64usize {
        right_rows.push(vec![
            long(i as i64),
            long(1_001 + i as i64),
            long(100 + i as i64),
        ]);
    }
    for i in 0..135usize {
        right_rows.push(vec![long(999), long(10_000 + i as i64 * 50), long(9_999)]);
    }
    right_rows.push(vec![long(7), long(19_500), long(777)]);
    for i in 0..256usize {
        right_rows.push(vec![long(999), long(19_501 + i as i64), long(9_999)]);
    }
    let right_rel = Relation::new(
        vec![SqlType::LONG, MICRO, SqlType::LONG],
        right_rows,
        20,
        &mut rng,
    );
    let frame_descs = [
        FrameDesc {
            first_time: 1_000,
            last_time: 1_064,
            rows: 65,
            is_exact: 1,
        },
        FrameDesc {
            first_time: 10_000,
            last_time: 19_756,
            rows: 392,
            is_exact: 1,
        },
    ];
    let table = unsafe { Table::new(&frame_descs, &[], alloc) }.unwrap();
    let f0_batch = right_rel.batch(&right_rel.rows[0..65], &mut rng);
    let f1_batch = right_rel.batch(&right_rel.rows[65..65 + 392], &mut rng);
    let f0_times: Vec<i64> = right_rel.rows[0..65]
        .iter()
        .map(|r| time_of(&r[1]))
        .collect();
    let f1_times: Vec<i64> = right_rel.rows[65..65 + 392]
        .iter()
        .map(|r| time_of(&r[1]))
        .collect();
    let f0_vals: Vec<i64> = right_rel.rows[0..65]
        .iter()
        .map(|r| time_of(&r[2]))
        .collect();
    let f1_vals: Vec<i64> = right_rel.rows[65..65 + 392]
        .iter()
        .map(|r| time_of(&r[2]))
        .collect();
    let mut f0_descs = f0_batch.descs.clone();
    f0_descs[1] = dense(MICRO, &f0_times);
    f0_descs[2] = dense(SqlType::LONG, &f0_vals);
    let mut f1_descs = f1_batch.descs.clone();
    f1_descs[1] = dense(MICRO, &f1_times);
    f1_descs[2] = dense(SqlType::LONG, &f1_vals);
    let lasting = [1u8; 3];

    let table_spec = Arc::try_new_in(
        TableSpec::new(
            TableParts {
                output: &[(2, SqlType::LONG)],
                time: (1, MICRO),
                keys: &[KeyPart { ty: SqlType::LONG, is_null_equal: false }],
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
    let parts = AsofParts {
        nearest: Nearest::NotAfter,
        time: (1, MICRO),
        before: Reach::Constant(0),
        tolerance: None,
        check: None,
    };
    let mut driver = TableAsofDriver::new(&table_spec, &parts, None, alloc).unwrap();
    let mut outputs = Outputs::new(alloc);

    let run_to_output = |driver: &mut TableAsofDriver, outputs: &mut Outputs| loop {
        match unsafe { driver.next(&table, outputs.batch()) }.unwrap() {
            Progress::HasOutput => break,
            Progress::NeedsInput => {
                let (descs, rows) = match driver.search().wanted() {
                    0 => (&f0_descs[..], 65),
                    1 => (&f1_descs[..], 392),
                    w => panic!("unexpected wanted frame {w}"),
                };
                unsafe {
                    driver
                        .search()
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
    };

    // Batch 0a + 0b: warm sweep populates 64 keys on Frame 0 while `HeldRows` stays tiny.
    let b0a_rel = Relation::new(
        vec![SqlType::LONG, MICRO],
        vec![vec![long(999), long(1_000)]],
        21,
        &mut rng,
    );
    let b0a = b0a_rel.batch(&b0a_rel.rows, &mut rng);
    unsafe { driver.begin(&table, &b0a.descs, 1) }.unwrap();
    run_to_output(&mut driver, &mut outputs);
    let _ = outputs.take();
    outputs.end();
    b0a.end();

    let b0b_rows: Vec<Row> = (0..64usize)
        .map(|i| vec![long(i as i64), long(1_001 + i as i64)])
        .collect();
    let b0b_rel = Relation::new(vec![SqlType::LONG, MICRO], b0b_rows, 22, &mut rng);
    let b0b = b0b_rel.batch(&b0b_rel.rows, &mut rng);
    unsafe { driver.begin(&table, &b0b.descs, 64) }.unwrap();
    run_to_output(&mut driver, &mut outputs);
    assert_eq!(outputs.take().len(), 64);
    outputs.end();
    b0b.end();

    // Batch 1 (`ts = 20_000`, key `3`): crosses Frame 0 -> Frame 1 with zero-headroom RSS so
    // `flush_sweep_to_track()` deterministically OOMs inside `reach(1)`. After lifting RSS,
    // Frame 1 backward search learns `(key = 7, ts = 19_500, payload = 777)` and returns `103`.
    let b1_rel = Relation::new(
        vec![SqlType::LONG, MICRO],
        vec![vec![long(3), long(20_000)]],
        23,
        &mut rng,
    );
    let b1 = b1_rel.batch(&b1_rel.rows, &mut rng);
    unsafe { driver.begin(&table, &b1.descs, 1) }.unwrap();
    tas.set_mem_rss_limit(tas.rss_mem_used());
    let step = unsafe { driver.next(&table, outputs.batch()) }.unwrap();
    assert_eq!(step, Progress::NeedsInput);
    assert_eq!(driver.search().wanted(), 1);
    tas.set_mem_rss_limit(usize::MAX);
    unsafe {
        driver
            .search()
            .open_frame(
                &table,
                FrameRows {
                    columns: &f1_descs,
                    rows: 392,
                    lasting: &lasting,
                    passing: None,
                    is_decided: true,
                },
            )
            .unwrap();
    }
    run_to_output(&mut driver, &mut outputs);
    let rows1 = outputs.take();
    assert_eq!(rows1.len(), 1);
    assert_eq!(time_of(&rows1[0][2]), 103);
    outputs.end();
    b1.end();

    // Batch 2 (earlier timestamp `ts = 15_000`, key `7`): `track.next_first()` MUST remain
    // `20_000` so `15_000 < 20_000` forgets the learned `19_500` row and returns Frame 0's `107`.
    let b2_rel = Relation::new(
        vec![SqlType::LONG, MICRO],
        vec![vec![long(7), long(15_000)]],
        24,
        &mut rng,
    );
    let b2 = b2_rel.batch(&b2_rel.rows, &mut rng);
    unsafe { driver.begin(&table, &b2.descs, 1) }.unwrap();
    run_to_output(&mut driver, &mut outputs);
    let rows2 = outputs.take();
    assert_eq!(rows2.len(), 1);
    assert_eq!(
        time_of(&rows2[0][2]),
        107,
        "returned future row from ts=19_500 after flush_sweep_to_track OOM"
    );
    outputs.end();
    b2.end();

    driver.search().close_frame();
    f0_batch.end();
    f1_batch.end();
    drop((driver, outputs, table, table_spec));
    assert_eq!(tas.rss_mem_used(), 0);
}

#[test]
fn flush_sweep_oom_reclaims_prior_notes_and_texts_across_batches() {
    let tas = TestAllocatorState::new();
    let alloc = &tas.allocator();
    let mut rng = StdRng::seed_from_u64(0xF105_0003);

    // 3 frames with non-lasting VARCHAR payloads:
    // - Frame 0: 601 rows (row 0 padding + 600 keys `k0000..k0599`, 64-byte VARCHARs).
    // - Frame 1: 901 rows (row 0 padding + 900 keys `k0000..k0899`, 128-byte VARCHARs).
    //   `b1b` queries only 100 rows spanning Frame 1 (`span = 900 <= 100 * 16`), so `HeldRows`
    //   only holds Frame 0's 600 `Use::Notes` + 100 `Use::Search` (`free` after `b2.begin()` has
    //   only 100 slots), while `self.sweep` accumulates all 900 keys of Frame 1!
    // - Frame 2: 601 rows (row 0 padding + 600 keys `k0000..k0599`, 64-byte VARCHARs).
    // On Frame 1 -> Frame 2, `flush_sweep_to_track()` tries to flush 900 keys (> COPIED = 512)
    // with only 100 free slots: clamping RSS guarantees OOM mid-flush (testing both pre-COPIED
    // `extra = 0` and post-COPIED `extra = 80_000` after the first 512-row `copy_taken`), then
    // Batch 2 matches & notes a row on Frame 2, and Batch 3 runs `HeldRows::begin()`, which MUST
    // reclaim all 600+ demoted `Use::Notes` slots and compact their dropped VARCHAR text arenas.
    const F0_KEYS: usize = 600;
    const F1_KEYS: usize = 900;
    const F2_KEYS: usize = 600;
    const F0_ROWS: usize = F0_KEYS + 1;
    const F1_ROWS: usize = F1_KEYS + 1;
    const F2_ROWS: usize = F2_KEYS + 1;

    let payload = |frame: usize, k: usize| -> Vec<u8> {
        if frame == 1 {
            format!(
                "frame{frame}_key{k:04}_wide_payload_0123456789abcdef_0123456789abcdef_\
                 0123456789abcdef_0123456789abcdef_0123456789abcdef"
            )
            .into_bytes()
        } else {
            format!("frame{frame}_key{k:04}_payload_padding_0123456789_abcdef0123456789")
                .into_bytes()
        }
    };
    let mut right_rows = Vec::with_capacity(F0_ROWS + F1_ROWS + F2_ROWS);
    for (frame, keys) in [(0usize, F0_KEYS), (1, F1_KEYS), (2, F2_KEYS)] {
        let base_ts = (frame as i64 + 1) * 10_000;
        right_rows.push(vec![
            Some(utf16("k_pad")),
            long(base_ts),
            Some(b"pad".to_vec()),
        ]);
        for k in 0..keys {
            right_rows.push(vec![
                Some(utf16(&format!("k{k:04}"))),
                long(base_ts + 1 + k as i64),
                Some(payload(frame, k)),
            ]);
        }
    }
    let right_rel = Relation::new(
        vec![SqlType::SYMBOL, MICRO, SqlType::VARCHAR],
        right_rows,
        30,
        &mut rng,
    );
    let frame_descs = [
        FrameDesc {
            first_time: 10_000,
            last_time: 10_000 + F0_KEYS as i64,
            rows: F0_ROWS as u64,
            is_exact: 1,
        },
        FrameDesc {
            first_time: 20_000,
            last_time: 20_000 + F1_KEYS as i64,
            rows: F1_ROWS as u64,
            is_exact: 1,
        },
        FrameDesc {
            first_time: 30_000,
            last_time: 30_000 + F2_KEYS as i64,
            rows: F2_ROWS as u64,
            is_exact: 1,
        },
    ];
    let f0_slice = &right_rel.rows[0..F0_ROWS];
    let f1_slice = &right_rel.rows[F0_ROWS..F0_ROWS + F1_ROWS];
    let f2_slice = &right_rel.rows[F0_ROWS + F1_ROWS..F0_ROWS + F1_ROWS + F2_ROWS];
    let f0_batch = right_rel.batch(f0_slice, &mut rng);
    let f1_batch = right_rel.batch(f1_slice, &mut rng);
    let f2_batch = right_rel.batch(f2_slice, &mut rng);
    let times_of = |slice: &[Row]| slice.iter().map(|r| time_of(&r[1])).collect::<Vec<_>>();
    let syms_of = |slice: &[Row]| -> Vec<i32> {
        let dict = right_rel.dictionaries[0].as_ref().unwrap();
        slice
            .iter()
            .map(|r| dict.key(r[0].as_ref().unwrap()).unwrap())
            .collect()
    };
    let f0_syms = syms_of(f0_slice);
    let f1_syms = syms_of(f1_slice);
    let f2_syms = syms_of(f2_slice);
    let sym_addr = right_rel.dictionaries[0].as_ref().unwrap().address();
    let f0_times = times_of(f0_slice);
    let f1_times = times_of(f1_slice);
    let f2_times = times_of(f2_slice);
    let mut f0_descs = f0_batch.descs.clone();
    f0_descs[0] = dense(SqlType::SYMBOL, &f0_syms);
    f0_descs[0].symbols = sym_addr;
    f0_descs[1] = dense(MICRO, &f0_times);
    let mut f1_descs = f1_batch.descs.clone();
    f1_descs[0] = dense(SqlType::SYMBOL, &f1_syms);
    f1_descs[0].symbols = sym_addr;
    f1_descs[1] = dense(MICRO, &f1_times);
    let mut f2_descs = f2_batch.descs.clone();
    f2_descs[0] = dense(SqlType::SYMBOL, &f2_syms);
    f2_descs[0].symbols = sym_addr;
    f2_descs[1] = dense(MICRO, &f2_times);
    // Column 2 (VARCHAR) is non-lasting (`0`) so `KeptRows` copies VARCHAR texts into its arena.
    let lasting = [1u8, 1u8, 0u8];

    // Run twice: `extra = 0` OOMs on slot 101 (pre-COPIED), `extra = 80_000` allows the first
    // `COPIED = 512` rows to copy into `HeldRows` and OOMs before completing all 900 keys.
    for extra in [0usize, 80_000] {
        let table = unsafe { Table::new(&frame_descs, &[right_rel.symbol_map(0)], alloc) }.unwrap();
        let table_spec = Arc::try_new_in(
            TableSpec::new(
                TableParts {
                    output: &[(2, SqlType::VARCHAR)],
                    time: (1, MICRO),
                    keys: &[KeyPart { ty: SqlType::SYMBOL, is_null_equal: false }],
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
        let parts = AsofParts {
            nearest: Nearest::NotAfter,
            time: (1, MICRO),
            before: Reach::Constant(0),
            tolerance: None,
            check: None,
        };
        let mut driver = TableAsofDriver::new(&table_spec, &parts, None, alloc).unwrap();
        let mut outputs = Outputs::new(alloc);

        let run_to_output = |driver: &mut TableAsofDriver, outputs: &mut Outputs| loop {
            match unsafe { driver.next(&table, outputs.batch()) }.unwrap() {
                Progress::HasOutput => break,
                Progress::NeedsInput => {
                    let (descs, rows) = match driver.search().wanted() {
                        0 => (&f0_descs[..], F0_ROWS),
                        1 => (&f1_descs[..], F1_ROWS),
                        2 => (&f2_descs[..], F2_ROWS),
                        w => panic!("unexpected wanted frame {w}"),
                    };
                    unsafe {
                        driver
                            .search()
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
        };

        // Batch 0a + 0b: warm sweep populates Frame 0's 600 keys in `self.sweep`.
        let b0a_rel = Relation::new(
            vec![SqlType::SYMBOL, MICRO],
            vec![vec![Some(utf16("k_pad")), long(10_000)]],
            31,
            &mut rng,
        );
        let b0a = b0a_rel.batch(&b0a_rel.rows, &mut rng);
        unsafe { driver.begin(&table, &b0a.descs, 1) }.unwrap();
        run_to_output(&mut driver, &mut outputs);
        let _ = outputs.take();
        outputs.end();
        b0a.end();

        let b0b_rows: Vec<Row> = (0..F0_KEYS)
            .map(|k| vec![Some(utf16(&format!("k{k:04}"))), long(10_001 + k as i64)])
            .collect();
        let b0b_rel = Relation::new(vec![SqlType::SYMBOL, MICRO], b0b_rows, 32, &mut rng);
        let b0b = b0b_rel.batch(&b0b_rel.rows, &mut rng);
        unsafe { driver.begin(&table, &b0b.descs, F0_KEYS) }.unwrap();
        run_to_output(&mut driver, &mut outputs);
        assert_eq!(outputs.take().len(), F0_KEYS);
        outputs.end();
        b0b.end();

        // Batch 1a: crosses Frame 0 -> Frame 1, flushing Frame 0's 600 keys into `HeldRows` as
        // `Use::Notes` (> 30 KiB VARCHARs).
        let b1a_rel = Relation::new(
            vec![SqlType::SYMBOL, MICRO],
            vec![vec![Some(utf16("k_pad")), long(20_000)]],
            33,
            &mut rng,
        );
        let b1a = b1a_rel.batch(&b1a_rel.rows, &mut rng);
        unsafe { driver.begin(&table, &b1a.descs, 1) }.unwrap();
        run_to_output(&mut driver, &mut outputs);
        let _ = outputs.take();
        outputs.end();
        b1a.end();

        // Batch 1b: 100 targets spanning Frame 1 (`20_001..20_900`) sweep all 900 Frame 1 keys
        // into `self.sweep` while only taking 100 rows into `HeldRows` (`Use::Search`).
        let b1b_rows: Vec<Row> = (0..100usize)
            .map(|i| {
                let k = (i * F1_KEYS) / 100;
                let ts = if i == 99 {
                    20_000 + F1_KEYS as i64
                } else {
                    20_001 + k as i64
                };
                vec![Some(utf16(&format!("k{k:04}"))), long(ts)]
            })
            .collect();
        let b1b_rel = Relation::new(vec![SqlType::SYMBOL, MICRO], b1b_rows, 34, &mut rng);
        let b1b = b1b_rel.batch(&b1b_rel.rows, &mut rng);
        unsafe { driver.begin(&table, &b1b.descs, 100) }.unwrap();
        assert!(
            driver.search().kept().text_bytes() > 30_000,
            "expected Frame 0 flush to retain >30 KiB VARCHAR notes after begin(), got {}",
            driver.search().kept().text_bytes()
        );
        run_to_output(&mut driver, &mut outputs);
        let rows1 = outputs.take();
        assert_eq!(rows1.len(), 100);
        assert_eq!(rows1[0][2], Some(payload(1, 0)));
        outputs.end();
        b1b.end();

        // Batch 2: crosses Frame 1 -> Frame 2 with tight RSS (`+extra`) so `flush_sweep_to_track()`
        // OOMs mid-flush while Frame 0's 600 `Use::Notes` (and, for `extra = 80_000`, the first
        // `COPIED = 512` Frame 1 notes) reside in `HeldRows`. After lifting RSS, Batch 2 matches
        // and notes `k0599` (last row of Frame 2) so only 1 key is noted on Frame 2.
        let b2_rel = Relation::new(
            vec![SqlType::SYMBOL, MICRO],
            vec![vec![Some(utf16("k0599")), long(30_000 + F2_KEYS as i64)]],
            35,
            &mut rng,
        );
        let b2 = b2_rel.batch(&b2_rel.rows, &mut rng);
        unsafe { driver.begin(&table, &b2.descs, 1) }.unwrap();
        tas.set_mem_rss_limit(tas.rss_mem_used() + extra);
        let step = unsafe { driver.next(&table, outputs.batch()) }.unwrap();
        assert_eq!(step, Progress::NeedsInput);
        assert_eq!(driver.search().wanted(), 2);
        tas.set_mem_rss_limit(usize::MAX);
        unsafe {
            driver
                .search()
                .open_frame(
                    &table,
                    FrameRows {
                        columns: &f2_descs,
                        rows: F2_ROWS,
                        lasting: &lasting,
                        passing: None,
                        is_decided: true,
                    },
                )
                .unwrap();
        }
        run_to_output(&mut driver, &mut outputs);
        let rows2 = outputs.take();
        assert_eq!(rows2.len(), 1);
        assert_eq!(rows2[0][2], Some(payload(2, F2_KEYS - 1)));
        outputs.end();
        b2.end();

        // Batch 3: runs `HeldRows::begin()` (with `track.is_empty() == false`), which MUST free
        // all 600+ demoted `Use::Notes` slots and compact dropped VARCHAR texts down to only
        // the single newly noted key (`k0599`, ~58 bytes).
        let b3_rel = Relation::new(
            vec![SqlType::SYMBOL, MICRO],
            vec![vec![Some(utf16("k0598")), long(30_000 + F2_KEYS as i64)]],
            36,
            &mut rng,
        );
        let b3 = b3_rel.batch(&b3_rel.rows, &mut rng);
        unsafe { driver.begin(&table, &b3.descs, 1) }.unwrap();
        run_to_output(&mut driver, &mut outputs);
        let rows3 = outputs.take();
        assert_eq!(rows3.len(), 1);
        assert_eq!(rows3[0][2], Some(payload(2, F2_KEYS - 2)));
        let text_bytes_after_reclaim = driver.search().kept().text_bytes();
        assert!(
            text_bytes_after_reclaim < 512,
            "extra={extra}: dropped Use::Notes VARCHAR texts were orphaned ({text_bytes_after_reclaim} bytes retained)"
        );
        outputs.end();
        b3.end();

        driver.search().close_frame();
        drop((driver, outputs, table, table_spec));
        assert_eq!(tas.rss_mem_used(), 0);
    }

    f0_batch.end();
    f1_batch.end();
    f2_batch.end();
    assert_eq!(tas.rss_mem_used(), 0);
}

/// P1-15 (contiguous morsel-slice multi-driver ASOF), M5 (sparse >4,096-symbol L1 bitset),
/// and F4 (large `query_limit` keeps direct output fast path without 512-row fragmentation).
#[test]
fn round2_asof_direct_fixed_shared_segments_sparse_bitset_and_large_limit() {
    // 1. P1-15: 4 real concurrent threads running keyed `ASOF JOIN` on `LONG` with 5,000 keys
    //    across multi-frame right side verifies exact results and ~1.0x total right rows read.
    {
        let mut rng = StdRng::seed_from_u64(0x52_1501);
        let (left, right, keys) = (4_000usize, 80_000usize, 5_000usize);
        let size = Size { left, right, keys: keys as u64 };
        let mut case = Case::new(&[SqlType::LONG], SAME_UNIT, size, 32_768, false, &mut rng);
        (case.asof.nearest, case.asof.has_check) = (Nearest::NotAfter, false);
        for (at, row) in case.asof.right.relation.rows.iter_mut().enumerate() {
            row[0] = long((at % keys) as i64);
            row[1] = long(at as i64 * 10);
        }
        for (at, row) in case.asof.left.rows.iter_mut().enumerate() {
            row[0] = long(((at * 17) % keys) as i64);
            row[1] = long(((at * right / left) as i64) * 10 + 5);
        }
        let expected = case.expected();
        let batches: Vec<Range<usize>> = (0..4).map(|d| d * 1_000..(d + 1) * 1_000).collect();

        let tas1 = TestAllocatorState::new();
        let (rows1, _, read1) = case.run(1, &batches, &mut rng, &tas1).unwrap();
        assert_eq!(rows1, expected);
        assert_eq!(tas1.rss_mem_used(), 0);

        // Concurrent 4-thread time-range execution over 4 contiguous ranges (1,000 rows each).
        let ranges: Vec<Vec<Range<usize>>> = (0..4)
            .map(|d| vec![d * 1_000..d * 1_000 + 500, d * 1_000 + 500..(d + 1) * 1_000])
            .collect();
        let tas4 = TestAllocatorState::new();
        let (rows4, read4) = case
            .run_ranges_concurrent(&ranges, true, false, 4, &tas4)
            .unwrap();
        assert_eq!(rows4, expected);
        // Contiguous time-range partitioning sweeps each right row once across all 4 threads!
        assert!(
            read4 <= right as u64 + 64,
            "P1-15: 4-thread time-range rows_read={read4} exceeded 1.0x right_rows={right}"
        );
        assert_eq!(tas4.rss_mem_used(), 0);

        // F4: setting a generous query memory limit (64 MiB) must still produce exact results
        // with no leaks and without excessive extra reads.
        let tas_lim = TestAllocatorState::new().with_memory_tracker();
        tas_lim.set_tracker_limit(64 << 20);
        let (rows_lim, _, read_lim) = case.run(1, &batches, &mut rng, &tas_lim).unwrap();
        assert_eq!(rows_lim, expected);
        assert!(
            read_lim <= read1.saturating_add(4_096),
            "F4: generous memory limit caused extra reads ({read_lim} vs {read1})"
        );
        assert_eq!(tas_lim.rss_mem_used(), 0);
    }

    // 2. Time M5: sparse single-`SYMBOL` `ASOF JOIN` with >4,096 distinct symbols (`5,000`
    //    symbols, 40 left rows) exercises the L1 bitset single-pass backward scan.
    {
        let mut rng = StdRng::seed_from_u64(0x52_1505);
        let (left, right, keys) = (40usize, 30_000usize, 5_000usize);
        let size = Size { left, right, keys: keys as u64 };
        let mut case = Case::new(&[SqlType::SYMBOL], SAME_UNIT, size, right, false, &mut rng);
        (case.asof.nearest, case.asof.has_check) = (Nearest::NotAfter, false);
        for (at, row) in case.asof.right.relation.rows.iter_mut().enumerate() {
            row[0] = value(SqlType::SYMBOL, (at % keys) as u64, false);
            row[1] = long(at as i64 * 10);
        }
        for (at, row) in case.asof.left.rows.iter_mut().enumerate() {
            row[0] = value(SqlType::SYMBOL, ((at * 113) % keys) as u64, false);
            row[1] = long((15_000 + at * 350) as i64 * 10 + 3);
        }
        let r_types = case.asof.right.relation.types.clone();
        let r_rows = std::mem::take(&mut case.asof.right.relation.rows);
        case.asof.right.relation = Relation::new(r_types, r_rows, 2, &mut rng);
        let l_types = case.asof.left.types.clone();
        let l_rows = std::mem::take(&mut case.asof.left.rows);
        case.asof.left = Relation::new(l_types, l_rows, 1, &mut rng);
        let expected = case.expected();
        let tas = TestAllocatorState::new();
        let batch = 0..left;
        let (rows, _, _) = case
            .run(1, std::slice::from_ref(&batch), &mut rng, &tas)
            .unwrap();
        assert_eq!(rows, expected);
        assert_eq!(tas.rss_mem_used(), 0);
    }
}

impl Case {
    /// Runs `RangeJoin` / `RangeDriver` over `Table` right across `ranges.len()` contiguous left
    /// ranges, executing in rounds of `round_width` real concurrent OS threads (Phase 0 -> barrier
    /// -> Phase 1 -> optional `advance_round`).
    fn run_ranges_concurrent(
        &self,
        ranges: &[Vec<Range<usize>>],
        is_ordered: bool,
        has_prefix: bool,
        round_width: usize,
        tas: &TestAllocatorState,
    ) -> KernelResult<(Vec<Row>, u64)> {
        let allocator = &tas.allocator();
        let (asof, right) = (&self.asof, &self.asof.right);
        let time_col = asof.time();
        let row_id_col = time_col as u32 + 2;
        let check = asof.has_check.then_some(time_col as u32 + 1);
        let parts = AsofParts {
            nearest: asof.nearest,
            time: (time_col as u32, asof.left.types[time_col]),
            before: Reach::Constant(0),
            tolerance: asof.tolerance,
            check,
        };
        let spec = self.table.spec(right, check, allocator)?;
        let table = self.table.open(right, allocator)?;
        let master_cols: Vec<(u32, SqlType)> = asof
            .left
            .types
            .iter()
            .enumerate()
            .map(|(i, &ty)| (i as u32, ty))
            .collect();
        let max_width = round_width.clamp(1, ranges.len().max(1));
        let mut join = RangeJoin::new(
            &spec,
            parts,
            &master_cols,
            max_width,
            is_ordered,
            has_prefix,
            false,
            allocator,
        )?;
        let clocks = join.clocks();

        // Compute exact right-unit time bounds `(right_from_excl, right_to_incl]` for each range.
        let mut bounds: Vec<(i64, i64)> = Vec::with_capacity(ranges.len());
        let mut prev_right_end = NULL_TIME;
        for (idx, batches) in ranges.iter().enumerate() {
            let first_non_null = batches
                .iter()
                .flat_map(|r| r.clone())
                .filter_map(|row| as_long(&asof.left.rows[row][time_col]))
                .next();
            let last_non_null = batches
                .iter()
                .flat_map(|r| r.clone())
                .filter_map(|row| as_long(&asof.left.rows[row][time_col]))
                .next_back();
            let from_excl = if idx == 0 {
                if has_prefix {
                    first_non_null
                        .map(|t| right_bound_of(clocks, asof.nearest, t).saturating_sub(1))
                        .unwrap_or(NULL_TIME)
                } else {
                    NULL_TIME
                }
            } else {
                prev_right_end
            };
            let to_incl = last_non_null
                .map(|t| right_bound_of(clocks, asof.nearest, t).max(from_excl))
                .unwrap_or(from_excl);
            bounds.push((from_excl, to_incl));
            prev_right_end = to_incl;
        }

        let total_ranges = ranges.len();
        let total_left = asof.left.rows.len();
        let mut ordered_out: Vec<Row> = Vec::with_capacity(total_left);
        let mut unordered_out: Vec<Option<Row>> = vec![None; total_left];
        let mut total_read = 0u64;

        let prefix_end = if has_prefix { bounds[0].0 } else { NULL_TIME };
        let mut base = 0usize;
        while base < total_ranges {
            let w = (total_ranges - base).min(max_width);
            if base == 0 {
                join.reset_table(&table, is_ordered, has_prefix, prefix_end, w)?;
            } else {
                join.advance_round(w)?;
            }
            let barrier = std::sync::Barrier::new(w);
            let per_slot: Vec<(Vec<(usize, Row)>, u64)> = std::thread::scope(|s| {
                let mut handles = Vec::with_capacity(w);
                for slot_idx in 0..w {
                    let range_idx = base + slot_idx;
                    let (r_from, r_to) = bounds[range_idx];
                    let is_first_no_prefix = range_idx == 0 && !has_prefix;
                    let is_last_range = range_idx + 1 == total_ranges;
                    let my_batches = &ranges[range_idx];
                    let join_ref = &join;
                    let table_ref = &table;
                    let barrier_ref = &barrier;
                    handles.push(s.spawn(move || -> KernelResult<(Vec<(usize, Row)>, u64)> {
                        let mut rng = StdRng::seed_from_u64(0x9A6E_0001 ^ range_idx as u64);
                        let mut driver = RangeDriver::new(join_ref, allocator)?;
                        let mut out_batch = RowBatch::new(allocator);
                        let mut frame_mem: Option<FrameMemory> = None;
                        let mut rows_out: Vec<(usize, Row)> = Vec::new();
                        let open_wanted = |driver: &mut RangeDriver,
                                           frame_mem: &mut Option<FrameMemory>,
                                           rng: &mut StdRng|
                         -> KernelResult<()> {
                            let num = driver.wanted_frame();
                            let (columns, rows) = self.table.frame(right, num, frame_mem, rng);
                            let fr = FrameRows {
                                columns,
                                rows,
                                passing: None,
                                is_decided: true,
                                ..Default::default()
                            };
                            unsafe { driver.open_frame(join_ref, table_ref, fr) }
                        };

                        driver.begin_phase0(
                            join_ref,
                            Some(table_ref),
                            None,
                            slot_idx,
                            r_from,
                            r_to,
                            is_first_no_prefix,
                            is_last_range,
                        )?;
                        for b_range in my_batches {
                            let left_batch =
                                asof.left.batch(&asof.left.rows[b_range.clone()], &mut rng);
                            unsafe {
                                driver.begin_batch(
                                    join_ref,
                                    Some(table_ref),
                                    &left_batch.descs,
                                    b_range.len(),
                                )?;
                            }
                            loop {
                                let step = unsafe {
                                    driver.step_batch(
                                        join_ref,
                                        Some(table_ref),
                                        None,
                                        &mut out_batch,
                                    )?
                                };
                                match step {
                                    STEP_NEED_FRAME => {
                                        open_wanted(&mut driver, &mut frame_mem, &mut rng)?;
                                    }
                                    STEP_HAS_DIRECT_OUTPUT => {
                                        let right_rows =
                                            read(out_batch.columns(), out_batch.rows());
                                        assert_eq!(right_rows.len(), b_range.len());
                                        for (off, r) in right_rows.into_iter().enumerate() {
                                            let lid = b_range.start + off;
                                            let mut full = asof.left.rows[lid].clone();
                                            full.extend(r);
                                            rows_out.push((lid, full));
                                        }
                                        break;
                                    }
                                    STEP_HAS_PACKED_OUTPUT | STEP_HAS_PARTIAL_OUTPUT => {
                                        let packed = read(out_batch.columns(), out_batch.rows());
                                        for row in packed {
                                            let lid = as_long(&row[row_id_col as usize]).unwrap()
                                                as usize;
                                            rows_out.push((lid, row));
                                        }
                                        break;
                                    }
                                    STEP_DONE => break,
                                    other => panic!("unexpected phase 0 step code {other}"),
                                }
                            }
                            left_batch.end();
                        }
                        loop {
                            let step =
                                unsafe { driver.finish_phase0(join_ref, Some(table_ref), None)? };
                            match step {
                                STEP_NEED_FRAME => {
                                    open_wanted(&mut driver, &mut frame_mem, &mut rng)?;
                                }
                                STEP_DONE => break,
                                other => panic!("unexpected finish_phase0 step code {other}"),
                            }
                        }
                        frame_mem = None;

                        // Phase barrier between Phase 0 and Phase 1!
                        barrier_ref.wait();

                        driver.begin_phase1(join_ref, slot_idx)?;
                        loop {
                            let step = unsafe {
                                driver.step_phase1(
                                    join_ref,
                                    Some(table_ref),
                                    None,
                                    &mut out_batch,
                                )?
                            };
                            match step {
                                STEP_NEED_FRAME => {
                                    open_wanted(&mut driver, &mut frame_mem, &mut rng)?;
                                }
                                STEP_HAS_PACKED_OUTPUT | STEP_HAS_PARTIAL_OUTPUT => {
                                    let packed = read(out_batch.columns(), out_batch.rows());
                                    for row in packed {
                                        let lid =
                                            as_long(&row[row_id_col as usize]).unwrap() as usize;
                                        rows_out.push((lid, row));
                                    }
                                }
                                STEP_DONE => break,
                                other => panic!("unexpected phase 1 step code {other}"),
                            }
                        }
                        driver.close_frame();
                        drop(frame_mem);
                        Ok((rows_out, driver.rows_read()))
                    }));
                }
                handles
                    .into_iter()
                    .map(|h| h.join().unwrap().unwrap())
                    .collect()
            });
            for (slot_rows, read_count) in per_slot {
                total_read += read_count;
                if is_ordered {
                    for (_, r) in slot_rows {
                        ordered_out.push(r);
                    }
                } else {
                    for (lid, r) in slot_rows {
                        assert!(unordered_out[lid].is_none(), "duplicate left row {lid}");
                        unordered_out[lid] = Some(r);
                    }
                }
            }
            base += w;
        }

        let final_rows = if is_ordered {
            ordered_out
        } else {
            unordered_out
                .into_iter()
                .map(|r| r.expect("missing left row in unordered output"))
                .collect()
        };
        Ok((final_rows, total_read))
    }

    /// Runs `RangeJoin` / `RangeDriver` over a finalized `SpliceStore` right across `ranges.len()`
    /// concurrent threads (tests `P1-31` / `M5`).
    fn run_ranges_store_concurrent(
        &self,
        ranges: &[Vec<Range<usize>>],
        is_ordered: bool,
        has_prefix: bool,
        round_width: usize,
        tas: &TestAllocatorState,
    ) -> KernelResult<(Vec<Row>, u64)> {
        let allocator = &tas.allocator();
        let (asof, right) = (&self.asof, &self.asof.right);
        let time_col = asof.time();
        let row_id_col = time_col as u32 + 2;
        let check = asof.has_check.then_some(time_col as u32 + 1);
        let parts = AsofParts {
            nearest: asof.nearest,
            time: (time_col as u32, asof.left.types[time_col]),
            before: Reach::Constant(0),
            tolerance: asof.tolerance,
            check,
        };
        let spec = self.table.spec(right, check, allocator)?;

        // Populate `SpliceStore` with all right columns (keys + output + time).
        let r_rel = &right.relation;
        let store_cols: Vec<(u32, SqlType)> = r_rel
            .types
            .iter()
            .enumerate()
            .map(|(i, &ty)| (i as u32, ty))
            .collect();
        let mut store = SpliceStore::new(
            &store_cols,
            (right.time, r_rel.types[right.time as usize]),
            r_rel.types.len(),
            allocator,
        )?;
        let mut s_rng = StdRng::seed_from_u64(0x5702_E001);
        let mut s_drv = SpliceStoreDriver::new(&store, allocator)?;
        let mut r_batches = Vec::new();
        let mut pos = 0usize;
        let mut dicts: Vec<u64> = vec![0; r_rel.types.len()];
        while pos < r_rel.rows.len() {
            let end = (pos + 200).min(r_rel.rows.len());
            let b = r_rel.batch(&r_rel.rows[pos..end], &mut s_rng);
            for (c, d) in b.descs.iter().enumerate() {
                if d.symbols != 0 {
                    dicts[c] = d.symbols;
                }
            }
            unsafe {
                s_drv.push(&store, 0, &b.descs, end - pos)?;
            }
            r_batches.push(b);
            pos = end;
        }
        store.finish(&mut s_drv)?;
        store.finalize(&dicts)?;

        let master_cols: Vec<(u32, SqlType)> = asof
            .left
            .types
            .iter()
            .enumerate()
            .map(|(i, &ty)| (i as u32, ty))
            .collect();
        let max_width = round_width.clamp(1, ranges.len().max(1));
        let mut join = RangeJoin::new(
            &spec,
            parts,
            &master_cols,
            max_width,
            is_ordered,
            has_prefix,
            true,
            allocator,
        )?;
        let clocks = join.clocks();

        let mut bounds: Vec<(i64, i64)> = Vec::with_capacity(ranges.len());
        let mut prev_right_end = NULL_TIME;
        for (idx, batches) in ranges.iter().enumerate() {
            let first_non_null = batches
                .iter()
                .flat_map(|r| r.clone())
                .filter_map(|row| as_long(&asof.left.rows[row][time_col]))
                .next();
            let last_non_null = batches
                .iter()
                .flat_map(|r| r.clone())
                .filter_map(|row| as_long(&asof.left.rows[row][time_col]))
                .next_back();
            let from_excl = if idx == 0 {
                if has_prefix {
                    first_non_null
                        .map(|t| right_bound_of(clocks, asof.nearest, t).saturating_sub(1))
                        .unwrap_or(NULL_TIME)
                } else {
                    NULL_TIME
                }
            } else {
                prev_right_end
            };
            let to_incl = last_non_null
                .map(|t| right_bound_of(clocks, asof.nearest, t).max(from_excl))
                .unwrap_or(from_excl);
            bounds.push((from_excl, to_incl));
            prev_right_end = to_incl;
        }

        let total_ranges = ranges.len();
        let total_left = asof.left.rows.len();
        let mut ordered_out: Vec<Row> = Vec::with_capacity(total_left);
        let mut unordered_out: Vec<Option<Row>> = vec![None; total_left];
        let mut total_read = 0u64;

        let prefix_end = if has_prefix { bounds[0].0 } else { NULL_TIME };
        let mut base = 0usize;
        while base < total_ranges {
            let w = (total_ranges - base).min(max_width);
            if base == 0 {
                unsafe { join.reset_store(&store, is_ordered, has_prefix, prefix_end, w)? };
            } else {
                join.advance_round(w)?;
            }
            let barrier = std::sync::Barrier::new(w);
            let per_slot: Vec<(Vec<(usize, Row)>, u64)> = std::thread::scope(|s| {
                let mut handles = Vec::with_capacity(w);
                for slot_idx in 0..w {
                    let range_idx = base + slot_idx;
                    let (r_from, r_to) = bounds[range_idx];
                    let is_first_no_prefix = range_idx == 0 && !has_prefix;
                    let is_last_range = range_idx + 1 == total_ranges;
                    let my_batches = &ranges[range_idx];
                    let join_ref = &join;
                    let store_ref = &store;
                    let barrier_ref = &barrier;
                    handles.push(s.spawn(move || -> KernelResult<(Vec<(usize, Row)>, u64)> {
                        let mut rng = StdRng::seed_from_u64(0x5702_1001 ^ range_idx as u64);
                        let mut driver = RangeDriver::new(join_ref, allocator)?;
                        let mut out_batch = RowBatch::new(allocator);
                        let mut rows_out: Vec<(usize, Row)> = Vec::new();
                        driver.begin_phase0(
                            join_ref,
                            None,
                            Some(store_ref),
                            slot_idx,
                            r_from,
                            r_to,
                            is_first_no_prefix,
                            is_last_range,
                        )?;
                        for b_range in my_batches {
                            let left_batch =
                                asof.left.batch(&asof.left.rows[b_range.clone()], &mut rng);
                            unsafe {
                                driver.begin_batch(
                                    join_ref,
                                    None,
                                    &left_batch.descs,
                                    b_range.len(),
                                )?;
                            }
                            let step = unsafe {
                                driver.step_batch(
                                    join_ref,
                                    None,
                                    Some(store_ref),
                                    &mut out_batch,
                                )?
                            };
                            match step {
                                STEP_HAS_DIRECT_OUTPUT => {
                                    let right_rows = read(out_batch.columns(), out_batch.rows());
                                    for (off, r) in right_rows.into_iter().enumerate() {
                                        let lid = b_range.start + off;
                                        let mut full = asof.left.rows[lid].clone();
                                        full.extend(r);
                                        rows_out.push((lid, full));
                                    }
                                }
                                STEP_HAS_PACKED_OUTPUT | STEP_HAS_PARTIAL_OUTPUT => {
                                    let packed = read(out_batch.columns(), out_batch.rows());
                                    for row in packed {
                                        let lid =
                                            as_long(&row[row_id_col as usize]).unwrap() as usize;
                                        rows_out.push((lid, row));
                                    }
                                }
                                STEP_DONE => {}
                                other => panic!("unexpected store phase 0 step code {other}"),
                            }
                            left_batch.end();
                        }
                        let fin = unsafe { driver.finish_phase0(join_ref, None, Some(store_ref))? };
                        assert_eq!(fin, STEP_DONE);

                        barrier_ref.wait();

                        driver.begin_phase1(join_ref, slot_idx)?;
                        loop {
                            let step = unsafe {
                                driver.step_phase1(
                                    join_ref,
                                    None,
                                    Some(store_ref),
                                    &mut out_batch,
                                )?
                            };
                            match step {
                                STEP_HAS_PACKED_OUTPUT | STEP_HAS_PARTIAL_OUTPUT => {
                                    let packed = read(out_batch.columns(), out_batch.rows());
                                    for row in packed {
                                        let lid =
                                            as_long(&row[row_id_col as usize]).unwrap() as usize;
                                        rows_out.push((lid, row));
                                    }
                                }
                                STEP_DONE => break,
                                other => panic!("unexpected store phase 1 step code {other}"),
                            }
                        }
                        Ok((rows_out, driver.rows_read()))
                    }));
                }
                handles
                    .into_iter()
                    .map(|h| h.join().unwrap().unwrap())
                    .collect()
            });
            for (slot_rows, read_count) in per_slot {
                total_read += read_count;
                if is_ordered {
                    for (_, r) in slot_rows {
                        ordered_out.push(r);
                    }
                } else {
                    for (lid, r) in slot_rows {
                        assert!(unordered_out[lid].is_none(), "duplicate left row {lid}");
                        unordered_out[lid] = Some(r);
                    }
                }
            }
            base += w;
        }

        drop((join, s_drv, store));
        for b in r_batches {
            b.end();
        }
        let final_rows = if is_ordered {
            ordered_out
        } else {
            unordered_out
                .into_iter()
                .map(|r| r.expect("missing left row in unordered store output"))
                .collect()
        };
        Ok((final_rows, total_read))
    }
}

#[test]
fn time_range_asof_all_key_modes_ordered_unordered_prefix_and_store() {
    let key_sets: &[&[SqlType]] = &[
        &[SqlType::SYMBOL],
        &[SqlType::INT],
        &[SqlType::LONG],
        &[SqlType::UUID],
        &[SqlType::SYMBOL, SqlType::INT],
        &[SqlType::INT, SqlType::LONG],
        &[SqlType::VARCHAR],
        &[SqlType::DOUBLE],
        &[SqlType::SYMBOL, SqlType::VARCHAR, SqlType::INT],
    ];
    for (idx, &keys) in key_sets.iter().enumerate() {
        let mut rng = StdRng::seed_from_u64(0x7100_0001 + idx as u64);
        let size = Size { left: 1_200, right: 3_600, keys: 40 };
        let mut case = Case::new(keys, SAME_UNIT, size, 700, false, &mut rng);
        case.asof.has_check = idx % 2 == 1;
        case.asof.nearest = if idx % 3 == 0 {
            Nearest::Before
        } else {
            Nearest::NotAfter
        };
        if idx % 2 == 0 {
            case.asof.tolerance = Some(250);
        }
        // Sort left and right rows by timestamp (time-range partitioning operates on ascending
        // designated-timestamp tables and ordered SpliceStores) and drop artificial cell errors.
        let l_ts = case.asof.time();
        let l_id = l_ts + 2;
        let kept_left: Vec<Row> = case
            .asof
            .left
            .rows
            .iter()
            .filter(|row| !case.asof.fails_at(row))
            .cloned()
            .collect();
        case.asof.left.rows = kept_left;
        case.asof
            .left
            .rows
            .sort_by_key(|row| as_long(&row[l_ts]).unwrap_or(NULL_TIME));
        for (at, row) in case.asof.left.rows.iter_mut().enumerate() {
            row[l_id] = long(at as i64);
        }
        let r_ts = case.asof.right.time as usize;
        case.asof
            .right
            .relation
            .rows
            .sort_by_key(|row| as_long(&row[r_ts]).unwrap_or(NULL_TIME));
        // Remove NULL timestamps from right when testing SpliceStore (SpliceStore rejects NULLs)
        // except on one Table-only check below.
        let expected = case.expected();
        let left_len = expected.len();
        case.asof.left.rows.truncate(left_len);
        if left_len < 40 {
            continue;
        }
        let step = left_len / 4;
        let ranges: Vec<Vec<Range<usize>>> = (0..4)
            .map(|d| {
                let s = d * step;
                let e = if d == 3 { left_len } else { (d + 1) * step };
                let mid = s + (e - s) / 2;
                vec![s..mid, mid..e]
            })
            .collect();

        for is_ordered in [true, false] {
            for has_prefix in [false, true] {
                let tas = TestAllocatorState::new();
                let (actual, read_cnt) = case
                    .run_ranges_concurrent(&ranges, is_ordered, has_prefix, 4, &tas)
                    .unwrap();
                assert_eq!(
                    actual, expected,
                    "Table range mismatch keys={keys:?} ordered={is_ordered} prefix={has_prefix}"
                );
                if !has_prefix {
                    assert!(
                        read_cnt <= case.asof.right.relation.rows.len() as u64 + 64,
                        "Table range over-read: {read_cnt} > {}",
                        case.asof.right.relation.rows.len()
                    );
                }
                assert_eq!(tas.rss_mem_used(), 0);
            }
        }

        // Test multi-round (2 rounds of 2 slots each) over Table right.
        {
            let tas = TestAllocatorState::new();
            let (actual, _) = case
                .run_ranges_concurrent(&ranges, true, false, 2, &tas)
                .unwrap();
            assert_eq!(actual, expected, "Multi-round mismatch keys={keys:?}");
            assert_eq!(tas.rss_mem_used(), 0);
        }

        // Test SpliceStore right (P1-31 / M5) in both ordered & unordered modes + prefix.
        for is_ordered in [true, false] {
            let tas = TestAllocatorState::new();
            let (actual, read_cnt) = case
                .run_ranges_store_concurrent(&ranges, is_ordered, idx % 2 == 1, 4, &tas)
                .unwrap();
            assert_eq!(
                actual, expected,
                "SpliceStore range mismatch keys={keys:?} ordered={is_ordered}"
            );
            if idx % 2 == 0 {
                assert!(
                    read_cnt <= case.asof.right.relation.rows.len() as u64 + 64,
                    "SpliceStore range over-read: {read_cnt}"
                );
            }
            assert_eq!(tas.rss_mem_used(), 0);
        }
    }
}

#[test]
fn time_range_asof_high_cardinality_symbol_u64_mode_and_prefix_skip() {
    let mut rng = StdRng::seed_from_u64(0x7100_9999);
    // 1. Dense tail-concentrated query: 80_000 right rows, 4_000 left rows all in the last 10%.
    //    With `has_prefix = true`, Range 0 starts directly at `left_min_ts` so only the tail +
    //    rare missing-key backward scan is read!
    let (left, right, keys) = (4_000usize, 80_000usize, 100usize);
    let size = Size { left, right, keys: keys as u64 };
    let mut case = Case::new(&[SqlType::SYMBOL], SAME_UNIT, size, 8_000, false, &mut rng);
    (case.asof.nearest, case.asof.has_check) = (Nearest::NotAfter, false);
    for (at, row) in case.asof.right.relation.rows.iter_mut().enumerate() {
        row[0] = value(SqlType::SYMBOL, (at % keys) as u64, false);
        row[1] = long(at as i64 * 10);
    }
    for (at, row) in case.asof.left.rows.iter_mut().enumerate() {
        row[0] = value(SqlType::SYMBOL, ((at * 7) % keys) as u64, false);
        row[1] = long((72_000 + at * 2) as i64 * 10 + 5);
    }
    let r_types = case.asof.right.relation.types.clone();
    let r_rows = std::mem::take(&mut case.asof.right.relation.rows);
    case.asof.right.relation = Relation::new(r_types, r_rows, 2, &mut rng);
    let l_types = case.asof.left.types.clone();
    let l_rows = std::mem::take(&mut case.asof.left.rows);
    case.asof.left = Relation::new(l_types, l_rows, 1, &mut rng);
    let expected = case.expected();

    let ranges: Vec<Vec<Range<usize>>> = (0..4)
        .map(|d| vec![d * 1_000..d * 1_000 + 500, d * 1_000 + 500..(d + 1) * 1_000])
        .collect();
    let tas = TestAllocatorState::new();
    let (actual, read_cnt) = case
        .run_ranges_concurrent(&ranges, true, true, 4, &tas)
        .unwrap();
    assert_eq!(actual, expected);
    // Prefix skip avoids sweeping the first 72_000 right rows!
    assert!(
        read_cnt < 12_000,
        "prefix-skip should read only tail (~8k) + small backward scan, got {read_cnt}"
    );
    assert_eq!(tas.rss_mem_used(), 0);
}

/// Regression test for CRITICAL #3: multi-round execution (`round_width = 2`, 4 ranges) with
/// `has_prefix = true` must preserve `prefix_end` across `advance_round` so Round 1+ keys whose
/// only match lies in the skipped prefix still resolve from the prefix on both `Table` and
/// `SpliceStore`.
#[test]
fn time_range_asof_multi_round_with_prefix_resolves_round1_from_prefix() {
    let mut rng = StdRng::seed_from_u64(0x7100_3333);
    let size = Size { left: 400, right: 2_000, keys: 32 };
    let mut case = Case::new(&[SqlType::INT], SAME_UNIT, size, 300, false, &mut rng);
    (case.asof.nearest, case.asof.has_check, case.asof.tolerance) =
        (Nearest::NotAfter, false, None);
    // Keys 900..904 appear ONLY in the early prefix (rows 0..100, ts < 1_000).
    // Keys 0..20 appear throughout the tail (rows 100..2_000, ts = 10_000..29_000).
    for (at, row) in case.asof.right.relation.rows.iter_mut().enumerate() {
        if at < 100 {
            row[0] = value(SqlType::INT, (900 + (at % 5)) as u64, false);
            row[1] = long(at as i64 * 10);
        } else {
            row[0] = value(SqlType::INT, (at % 20) as u64, false);
            row[1] = long(10_000 + (at - 100) as i64 * 10);
        }
    }
    // Left rows all sit in the tail (ts >= 12_000). Ranges 2 & 3 (Round 1!) query prefix-only
    // keys 900..904 that NEVER appear in Round 0 or Round 1 right ranges!
    for (at, row) in case.asof.left.rows.iter_mut().enumerate() {
        let key = if at >= 200 && at % 4 == 0 {
            900 + ((at / 4) % 5)
        } else {
            at % 20
        };
        row[0] = value(SqlType::INT, key as u64, false);
        row[1] = long(12_000 + at as i64 * 40);
        row[3] = long(at as i64);
    }
    let expected = case.expected();
    let ranges: Vec<Vec<Range<usize>>> = (0..4)
        .map(|d| vec![d * 100..d * 100 + 50, d * 100 + 50..(d + 1) * 100])
        .collect();

    for is_ordered in [true, false] {
        let tas = TestAllocatorState::new();
        let (actual, _) = case
            .run_ranges_concurrent(&ranges, is_ordered, true, 2, &tas)
            .unwrap();
        assert_eq!(
            actual, expected,
            "Table multi-round prefix mismatch ordered={is_ordered}"
        );
        assert_eq!(tas.rss_mem_used(), 0);

        let tas_store = TestAllocatorState::new();
        let (actual_store, _) = case
            .run_ranges_store_concurrent(&ranges, is_ordered, true, 2, &tas_store)
            .unwrap();
        assert_eq!(
            actual_store, expected,
            "SpliceStore multi-round prefix mismatch ordered={is_ordered}"
        );
        assert_eq!(tas_store.rss_mem_used(), 0);
    }
}

/// Regression test for CRITICAL #1: calling `flush_open_frame` and freeing the open frame's
/// memory after EVERY Phase 0 left batch (simulating Parquet frame eviction under a tight
/// `MemoryTracker`) must never corrupt or drop live `slot.tab` / `slot.buf_right` entries.
#[test]
fn time_range_asof_mid_phase0_frame_eviction_flush_open_frame() {
    let mut rng = StdRng::seed_from_u64(0x7100_1111);
    let size = Size { left: 800, right: 2_400, keys: 32 };
    let mut case = Case::new(&[SqlType::INT], SAME_UNIT, size, 250, false, &mut rng);
    (case.asof.nearest, case.asof.has_check, case.asof.tolerance) =
        (Nearest::NotAfter, false, None);
    let l_ts = case.asof.time();
    let l_id = l_ts + 2;
    let kept_left: Vec<Row> = case
        .asof
        .left
        .rows
        .iter()
        .filter(|r| !case.asof.fails_at(r))
        .cloned()
        .collect();
    case.asof.left.rows = kept_left;
    case.asof
        .left
        .rows
        .sort_by_key(|r| as_long(&r[l_ts]).unwrap_or(NULL_TIME));
    for (at, row) in case.asof.left.rows.iter_mut().enumerate() {
        row[l_id] = long(at as i64);
    }
    let r_ts = case.asof.right.time as usize;
    case.asof
        .right
        .relation
        .rows
        .sort_by_key(|r| as_long(&r[r_ts]).unwrap_or(NULL_TIME));
    let expected = case.expected();
    let left_len = expected.len();
    case.asof.left.rows.truncate(left_len);

    // Split into 2 ranges, many tiny left batches so multiple batches land inside the same right frame.
    let mid = left_len / 2;
    let make_batches = |start: usize, end: usize| -> Vec<Range<usize>> {
        let mut out = Vec::new();
        let mut p = start;
        while p < end {
            let e = (p + 25).min(end);
            out.push(p..e);
            p = e;
        }
        out
    };
    let ranges = [make_batches(0, mid), make_batches(mid, left_len)];

    for is_ordered in [true, false] {
        let tas = TestAllocatorState::new();
        let allocator = &tas.allocator();
        let (asof, right) = (&case.asof, &case.asof.right);
        let parts = AsofParts {
            nearest: asof.nearest,
            time: (l_ts as u32, asof.left.types[l_ts]),
            before: Reach::Constant(0),
            tolerance: None,
            check: None,
        };
        let spec = case.table.spec(right, None, allocator).unwrap();
        let table = case.table.open(right, allocator).unwrap();
        let master_cols: Vec<(u32, SqlType)> = asof
            .left
            .types
            .iter()
            .enumerate()
            .map(|(i, &ty)| (i as u32, ty))
            .collect();
        let mut join = RangeJoin::new(
            &spec,
            parts,
            &master_cols,
            2,
            is_ordered,
            false,
            false,
            allocator,
        )
        .unwrap();
        let clocks = join.clocks();
        let r0_to = as_long(&asof.left.rows[mid - 1][l_ts])
            .map(|t| right_bound_of(clocks, asof.nearest, t))
            .unwrap_or(NULL_TIME);
        let r1_to = as_long(&asof.left.rows[left_len - 1][l_ts])
            .map(|t| right_bound_of(clocks, asof.nearest, t))
            .unwrap_or(r0_to);
        let bounds = [(NULL_TIME, r0_to), (r0_to, r1_to)];
        join.reset_table(&table, is_ordered, false, NULL_TIME, 2)
            .unwrap();

        let mut drivers = vec![
            RangeDriver::new(&join, allocator).unwrap(),
            RangeDriver::new(&join, allocator).unwrap(),
        ];
        let mut out_batch = RowBatch::new(allocator);
        let mut ordered_out: Vec<Row> = Vec::new();
        let mut unordered_out: Vec<Option<Row>> = vec![None; left_len];
        let mut frame_rng = StdRng::seed_from_u64(0xE01C_7001);

        // Phase 0: evict open frame after EVERY batch!
        for slot_idx in 0..2 {
            let (r_from, r_to) = bounds[slot_idx];
            drivers[slot_idx]
                .begin_phase0(
                    &join,
                    Some(&table),
                    None,
                    slot_idx,
                    r_from,
                    r_to,
                    slot_idx == 0,
                    slot_idx == 1,
                )
                .unwrap();
            let mut frame_mem: Option<FrameMemory> = None;
            for b_range in &ranges[slot_idx] {
                let left_batch = asof
                    .left
                    .batch(&asof.left.rows[b_range.clone()], &mut frame_rng);
                unsafe {
                    drivers[slot_idx]
                        .begin_batch(&join, Some(&table), &left_batch.descs, b_range.len())
                        .unwrap();
                }
                loop {
                    let step = unsafe {
                        drivers[slot_idx]
                            .step_batch(&join, Some(&table), None, &mut out_batch)
                            .unwrap()
                    };
                    match step {
                        STEP_NEED_FRAME => {
                            let num = drivers[slot_idx].wanted_frame();
                            let (columns, rows) =
                                case.table.frame(right, num, &mut frame_mem, &mut frame_rng);
                            let fr = FrameRows {
                                columns,
                                rows,
                                passing: None,
                                is_decided: true,
                                ..Default::default()
                            };
                            unsafe {
                                drivers[slot_idx].open_frame(&join, &table, fr).unwrap();
                            }
                        }
                        STEP_HAS_DIRECT_OUTPUT => {
                            let right_rows = read(out_batch.columns(), out_batch.rows());
                            for (off, r) in right_rows.into_iter().enumerate() {
                                let lid = b_range.start + off;
                                let mut full = asof.left.rows[lid].clone();
                                full.extend(r);
                                if is_ordered {
                                    ordered_out.push(full);
                                } else {
                                    unordered_out[lid] = Some(full);
                                }
                            }
                            break;
                        }
                        STEP_HAS_PACKED_OUTPUT | STEP_HAS_PARTIAL_OUTPUT => {
                            let packed = read(out_batch.columns(), out_batch.rows());
                            for row in packed {
                                let lid = as_long(&row[l_id]).unwrap() as usize;
                                if is_ordered {
                                    ordered_out.push(row);
                                } else {
                                    unordered_out[lid] = Some(row);
                                }
                            }
                            break;
                        }
                        STEP_DONE => break,
                        other => panic!("unexpected step {other}"),
                    }
                }
                // Evict the open right frame right after the batch (simulating MemoryTracker!).
                unsafe {
                    drivers[slot_idx].flush_open_frame(&join).unwrap();
                }
                frame_mem = None;
                left_batch.end();
            }
            loop {
                let step = unsafe {
                    drivers[slot_idx]
                        .finish_phase0(&join, Some(&table), None)
                        .unwrap()
                };
                match step {
                    STEP_NEED_FRAME => {
                        let num = drivers[slot_idx].wanted_frame();
                        let (columns, rows) =
                            case.table.frame(right, num, &mut frame_mem, &mut frame_rng);
                        let fr = FrameRows {
                            columns,
                            rows,
                            passing: None,
                            is_decided: true,
                            ..Default::default()
                        };
                        unsafe {
                            drivers[slot_idx].open_frame(&join, &table, fr).unwrap();
                        }
                    }
                    STEP_DONE => break,
                    other => panic!("unexpected finish {other}"),
                }
            }
            drop(frame_mem);
        }
        // Phase 1
        for (slot_idx, driver) in drivers.iter_mut().enumerate() {
            driver.begin_phase1(&join, slot_idx).unwrap();
            loop {
                let step = unsafe {
                    driver
                        .step_phase1(&join, Some(&table), None, &mut out_batch)
                        .unwrap()
                };
                match step {
                    STEP_HAS_PACKED_OUTPUT => {
                        let packed = read(out_batch.columns(), out_batch.rows());
                        for row in packed {
                            let lid = as_long(&row[l_id]).unwrap() as usize;
                            if is_ordered {
                                ordered_out.push(row);
                            } else {
                                unordered_out[lid] = Some(row);
                            }
                        }
                    }
                    STEP_DONE => break,
                    other => panic!("unexpected p1 step {other}"),
                }
            }
        }
        drop((drivers, out_batch, join, table, spec));
        let actual: Vec<Row> = if is_ordered {
            ordered_out
        } else {
            unordered_out.into_iter().map(|r| r.unwrap()).collect()
        };
        assert_eq!(
            actual, expected,
            "frame eviction mismatch ordered={is_ordered}"
        );
        assert_eq!(tas.rss_mem_used(), 0);
    }
}

/// Regression test for HIGH #7: in ordered buffered Phase 0 (slot 1), once a batch records a
/// row-level cell error, subsequent batches must NOT append rows to `slot.open_left` and must
/// NOT overwrite `slot.left_failure`.
#[test]
fn time_range_asof_ordered_buffered_row_error_preserves_first_failure() {
    let mut rng = StdRng::seed_from_u64(0x7100_7777);
    let size = Size { left: 30, right: 60, keys: 4 };
    let mut case = Case::new(&[SqlType::INT], SAME_UNIT, size, 100, false, &mut rng);
    (case.asof.nearest, case.asof.has_check, case.asof.tolerance) =
        (Nearest::NotAfter, false, None);
    for (at, row) in case.asof.right.relation.rows.iter_mut().enumerate() {
        row[0] = value(SqlType::INT, (at % 4) as u64, false);
        row[1] = long(at as i64 * 10);
    }
    for (at, row) in case.asof.left.rows.iter_mut().enumerate() {
        row[0] = value(SqlType::INT, (at % 4) as u64, false);
        row[1] = long(at as i64 * 20 + 5);
        row[3] = long(at as i64);
    }
    // Slot 0 owns rows 0..10 (clean). Slot 1 (ordered buffered!) receives 3 batches:
    //   batch 0: rows 10..15 (clean, 5 rows)
    //   batch 1: rows 15..20 (row 17 = local row 2 fails on key column!)
    //   batch 2: rows 20..25 (row 21 = local row 1 fails with a different error; MUST be ignored!)
    case.asof.left.rows[17][0] = failed(42);
    case.asof.left.rows[21][0] = failed(99);

    let tas = TestAllocatorState::new();
    let allocator = &tas.allocator();
    let (asof, right) = (&case.asof, &case.asof.right);
    let l_ts = asof.time();
    let parts = AsofParts {
        nearest: asof.nearest,
        time: (l_ts as u32, asof.left.types[l_ts]),
        before: Reach::Constant(0),
        tolerance: None,
        check: None,
    };
    let spec = case.table.spec(right, None, allocator).unwrap();
    let table = case.table.open(right, allocator).unwrap();
    let master_cols: Vec<(u32, SqlType)> = asof
        .left
        .types
        .iter()
        .enumerate()
        .map(|(i, &ty)| (i as u32, ty))
        .collect();
    let mut join =
        RangeJoin::new(&spec, parts, &master_cols, 2, true, false, false, allocator).unwrap();
    join.reset_table(&table, true, false, NULL_TIME, 2).unwrap();

    let mut d0 = RangeDriver::new(&join, allocator).unwrap();
    let mut d1 = RangeDriver::new(&join, allocator).unwrap();
    let mut out_batch = RowBatch::new(allocator);
    let mut frame_mem: Option<FrameMemory> = None;

    // Publish slot 0 cleanly.
    d0.begin_phase0(&join, Some(&table), None, 0, NULL_TIME, 200, true, false)
        .unwrap();
    loop {
        let s = unsafe { d0.finish_phase0(&join, Some(&table), None).unwrap() };
        if s == STEP_NEED_FRAME {
            let num = d0.wanted_frame();
            let (columns, rows) = case.table.frame(right, num, &mut frame_mem, &mut rng);
            let fr = FrameRows {
                columns,
                rows,
                passing: None,
                is_decided: true,
                ..Default::default()
            };
            unsafe { d0.open_frame(&join, &table, fr).unwrap() };
        } else {
            break;
        }
    }
    frame_mem = None;

    // Slot 1: feed all 3 batches (batch 1 fails at local row 2 with error 42; batch 2 fails with 99).
    d1.begin_phase0(&join, Some(&table), None, 1, 200, 1_000, false, true)
        .unwrap();
    for b_range in [10..15, 15..20, 20..25] {
        let lb = asof.left.batch(&asof.left.rows[b_range.clone()], &mut rng);
        unsafe {
            d1.begin_batch(&join, Some(&table), &lb.descs, b_range.len())
                .unwrap()
        };
        loop {
            let s = unsafe {
                d1.step_batch(&join, Some(&table), None, &mut out_batch)
                    .unwrap()
            };
            if s == STEP_NEED_FRAME {
                let num = d1.wanted_frame();
                let (columns, rows) = case.table.frame(right, num, &mut frame_mem, &mut rng);
                let fr = FrameRows {
                    columns,
                    rows,
                    passing: None,
                    is_decided: true,
                    ..Default::default()
                };
                unsafe { d1.open_frame(&join, &table, fr).unwrap() };
            } else {
                assert_eq!(s, STEP_DONE);
                break;
            }
        }
        lb.end();
    }
    loop {
        let s = unsafe { d1.finish_phase0(&join, Some(&table), None).unwrap() };
        if s == STEP_NEED_FRAME {
            let num = d1.wanted_frame();
            let (columns, rows) = case.table.frame(right, num, &mut frame_mem, &mut rng);
            let fr = FrameRows {
                columns,
                rows,
                passing: None,
                is_decided: true,
                ..Default::default()
            };
            unsafe { d1.open_frame(&join, &table, fr).unwrap() };
        } else {
            break;
        }
    }
    drop(frame_mem);

    // Phase 1 on slot 1: must emit EXACTLY 7 rows (10..15 + 15..17) and error at pos 42 (NOT 99!).
    d1.begin_phase1(&join, 1).unwrap();
    let mut emitted_rows = 0usize;
    let mut observed_err: Option<i32> = None;
    loop {
        let s = unsafe {
            d1.step_phase1(&join, Some(&table), None, &mut out_batch)
                .unwrap()
        };
        if s == STEP_HAS_PACKED_OUTPUT {
            emitted_rows += out_batch.rows();
            if let Some(err) = out_batch.failure() {
                assert!(observed_err.is_none(), "error emitted twice");
                observed_err = Some(err.position);
            }
        } else {
            assert_eq!(s, STEP_DONE);
            break;
        }
    }
    assert_eq!(
        emitted_rows, 7,
        "post-error batch 2 rows must not be emitted"
    );
    assert_eq!(
        observed_err,
        Some(42),
        "first error (42) must not be overwritten by batch 2 (99)"
    );
    drop((d0, d1, out_batch, join, table, spec));
    assert_eq!(tas.rss_mem_used(), 0);
}

/// Regression test for CRITICAL #5: `SpliceStore` right side with mixed `TIMESTAMP` /
/// `TIMESTAMP_NS` join keys in `KeyMode::U64` (1-col) and `KeyMode::U128` (2-col), including
/// sub-microsecond nanosecond keys that must NOT match microseconds.
#[test]
fn time_range_asof_splice_store_mixed_timestamp_keys() {
    for &is_pair in &[false, true] {
        let mut rng = StdRng::seed_from_u64(if is_pair { 0x7100_5502 } else { 0x7100_5501 });
        let size = Size { left: 200, right: 600, keys: 16 };
        let key_types: &[SqlType] = if is_pair {
            &[SqlType::INT, SqlType::TIMESTAMP_MICRO]
        } else {
            &[SqlType::TIMESTAMP_MICRO]
        };
        let mut case = Case::new(key_types, SAME_UNIT, size, 200, false, &mut rng);
        (case.asof.nearest, case.asof.has_check, case.asof.tolerance) =
            (Nearest::NotAfter, false, None);
        // Change the right table's timestamp key column to TIMESTAMP_NANO so left=MICRO, right=NANO!
        let ts_key_col = if is_pair { 1 } else { 0 };
        case.asof.right.relation.types[ts_key_col] = SqlType::TIMESTAMP_NANO;
        for (at, row) in case.asof.right.relation.rows.iter_mut().enumerate() {
            if is_pair {
                // `value(SqlType::INT, 0, false)` generates `INT_NULL`; use `1..=4` for non-NULL keys.
                row[0] = value(SqlType::INT, (1 + (at % 4)) as u64, false);
            }
            // Half the right keys have exact microsecond multiples; half have +500ns sub-micro remainder!
            let base_us = 1_000_000i64 + (at % 8) as i64 * 10;
            let ns = base_us * 1_000 + if at % 2 == 0 { 0 } else { 500 };
            row[ts_key_col] = long(ns);
            row[case.asof.right.time as usize] = long(at as i64 * 100);
        }
        let l_ts = case.asof.time();
        let l_id = l_ts + 2;
        for (at, row) in case.asof.left.rows.iter_mut().enumerate() {
            if is_pair {
                row[0] = value(SqlType::INT, (1 + (at % 4)) as u64, false);
            }
            row[ts_key_col] = long(1_000_000i64 + (at % 8) as i64 * 10);
            row[l_ts] = long(at as i64 * 250 + 150);
            row[l_id] = long(at as i64);
        }
        // Independent oracle: right rows with `at % 2 == 0` have exact microsecond timestamps (and
        // even `at % 8`), while `at % 2 == 1` have `+500ns` sub-microsecond remainder (odd `at % 8`)
        // which MUST NEVER match microsecond keys!
        let r_ts_col = case.asof.right.time as usize;
        let l_cols = case.asof.left.types.len();
        let expected_oracle: Vec<Row> = case
            .asof
            .left
            .rows
            .iter()
            .enumerate()
            .map(|(lid, l_row)| {
                let l_time = lid as i64 * 250 + 150;
                let l_key_us = 1_000_000i64 + (lid % 8) as i64 * 10;
                let l_int = (lid % 4) as i32;
                let matched_right = case
                    .asof
                    .right
                    .relation
                    .rows
                    .iter()
                    .enumerate()
                    .rev()
                    .find(|&(rid, _)| {
                        let r_time = rid as i64 * 100;
                        let r_base_us = 1_000_000i64 + (rid % 8) as i64 * 10;
                        let r_exact_us = rid % 2 == 0;
                        r_time <= l_time
                            && r_exact_us
                            && r_base_us == l_key_us
                            && (!is_pair || (rid % 4) as i32 == l_int)
                    })
                    .map(|(_, r)| r);
                let mut full = l_row.clone();
                if let Some(r_row) = matched_right {
                    for &out_col in &case.asof.right.output {
                        full.push(r_row[out_col as usize].clone());
                    }
                } else {
                    for &out_col in &case.asof.right.output {
                        full.push(null_of(case.asof.right.relation.types[out_col as usize]));
                    }
                }
                full
            })
            .collect();
        // Independently verify the test data actually exercises BOTH non-null matches (even keys)
        // AND sub-microsecond rejections (all odd keys must have NULL right output).
        let out_ts_pos = case
            .asof
            .right
            .output
            .iter()
            .position(|&c| c as usize == r_ts_col);
        let mut matched_even = 0usize;
        let mut null_odd = 0usize;
        for (lid, row) in expected_oracle.iter().enumerate() {
            let right_is_null = row[l_cols..]
                .iter()
                .zip(case.asof.right.output.iter())
                .all(|(cell, &c)| is_null(case.asof.right.relation.types[c as usize], cell));
            if lid % 2 == 1 {
                assert!(
                    right_is_null,
                    "sub-microsecond +500ns key at lid={lid} must NOT match"
                );
                null_odd += 1;
            } else if !right_is_null {
                if let Some(pos) = out_ts_pos {
                    let matched_ts = as_long(&row[l_cols + pos]).unwrap();
                    assert!(matched_ts <= lid as i64 * 250 + 150);
                }
                matched_even += 1;
            }
        }
        assert!(matched_even > 90 && null_odd == 100);

        let ranges = vec![vec![0..50, 50..100], vec![100..150, 150..200]];
        let tas_table = TestAllocatorState::new();
        let (actual_table, _) = case
            .run_ranges_concurrent(&ranges, true, false, 2, &tas_table)
            .unwrap();
        assert_eq!(actual_table, expected_oracle);
        assert_eq!(tas_table.rss_mem_used(), 0);

        for (is_ordered, has_prefix) in [(true, false), (false, false), (true, true)] {
            let tas = TestAllocatorState::new();
            let (actual, _) = case
                .run_ranges_store_concurrent(&ranges, is_ordered, has_prefix, 2, &tas)
                .unwrap();
            assert_eq!(
                actual, expected_oracle,
                "SpliceStore mixed TIMESTAMP/TIMESTAMP_NS mismatch is_pair={is_pair} ordered={is_ordered} prefix={has_prefix}"
            );
            assert_eq!(tas.rss_mem_used(), 0);
        }
    }
}

/// Regression test for MEDIUM #12: reusing a `RangeJoin` with a smaller `round_width` (4 -> 2)
/// resets ALL slots (`0..slots.len()`), retaining zero stale allocations or state.
#[test]
fn time_range_asof_reuse_shrinking_round_width_zero_leak() {
    let mut rng = StdRng::seed_from_u64(0x7100_1212);
    let size = Size { left: 200, right: 600, keys: 16 };
    let mut case = Case::new(&[SqlType::INT], SAME_UNIT, size, 200, false, &mut rng);
    (case.asof.nearest, case.asof.has_check, case.asof.tolerance) =
        (Nearest::NotAfter, false, None);
    let l_ts = case.asof.time();
    let l_id = l_ts + 2;
    for (at, row) in case.asof.right.relation.rows.iter_mut().enumerate() {
        row[0] = value(SqlType::INT, (at % 16) as u64, false);
        row[1] = long(at as i64 * 10);
    }
    for (at, row) in case.asof.left.rows.iter_mut().enumerate() {
        row[0] = value(SqlType::INT, (at % 16) as u64, false);
        row[1] = long(at as i64 * 25 + 5);
        row[l_id] = long(at as i64);
    }
    let tas = TestAllocatorState::new();
    let allocator = &tas.allocator();
    let (asof, right) = (&case.asof, &case.asof.right);
    let parts = AsofParts {
        nearest: asof.nearest,
        time: (l_ts as u32, asof.left.types[l_ts]),
        before: Reach::Constant(0),
        tolerance: None,
        check: None,
    };
    let spec = case.table.spec(right, None, allocator).unwrap();
    let table = case.table.open(right, allocator).unwrap();
    let master_cols: Vec<(u32, SqlType)> = asof
        .left
        .types
        .iter()
        .enumerate()
        .map(|(i, &ty)| (i as u32, ty))
        .collect();
    let mut join =
        RangeJoin::new(&spec, parts, &master_cols, 4, true, false, false, allocator).unwrap();
    // Run 1: populate all 4 slots (width = 4).
    join.reset_table(&table, true, false, NULL_TIME, 4).unwrap();
    let mut drv = RangeDriver::new(&join, allocator).unwrap();
    let mut out_batch = RowBatch::new(allocator);
    let mut frame_mem: Option<FrameMemory> = None;
    for slot_idx in 0..4 {
        let r_from = if slot_idx == 0 {
            NULL_TIME
        } else {
            slot_idx as i64 * 1_200
        };
        let r_to = (slot_idx as i64 + 1) * 1_200;
        drv.begin_phase0(
            &join,
            Some(&table),
            None,
            slot_idx,
            r_from,
            r_to,
            slot_idx == 0,
            slot_idx == 3,
        )
        .unwrap();
        let lb = asof.left.batch(
            &asof.left.rows[slot_idx * 50..(slot_idx + 1) * 50],
            &mut rng,
        );
        unsafe { drv.begin_batch(&join, Some(&table), &lb.descs, 50).unwrap() };
        loop {
            let s = unsafe {
                drv.step_batch(&join, Some(&table), None, &mut out_batch)
                    .unwrap()
            };
            if s == STEP_NEED_FRAME {
                let num = drv.wanted_frame();
                let (columns, rows) = case.table.frame(right, num, &mut frame_mem, &mut rng);
                let fr = FrameRows {
                    columns,
                    rows,
                    passing: None,
                    is_decided: true,
                    ..Default::default()
                };
                unsafe { drv.open_frame(&join, &table, fr).unwrap() };
            } else {
                break;
            }
        }
        lb.end();
        loop {
            let s = unsafe { drv.finish_phase0(&join, Some(&table), None).unwrap() };
            if s == STEP_NEED_FRAME {
                let num = drv.wanted_frame();
                let (columns, rows) = case.table.frame(right, num, &mut frame_mem, &mut rng);
                let fr = FrameRows {
                    columns,
                    rows,
                    passing: None,
                    is_decided: true,
                    ..Default::default()
                };
                unsafe { drv.open_frame(&join, &table, fr).unwrap() };
            } else {
                break;
            }
        }
        frame_mem = None;
    }
    let used_after_4 = tas.rss_mem_used();
    // Run 2: reuse with smaller width = 2 -> slots 2 & 3 MUST be reset and drop their buffers!
    join.reset_table(&table, true, false, NULL_TIME, 2).unwrap();
    let used_after_shrink = tas.rss_mem_used();
    assert!(
        used_after_shrink < used_after_4,
        "shrinking round_width 4->2 must release memory from unused slots ({used_after_shrink} vs {used_after_4})"
    );
    drop((drv, out_batch, join, table, spec));
    assert_eq!(tas.rss_mem_used(), 0);
}
