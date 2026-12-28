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

//! The right side of a join by time when it is a sub-query: all of its rows, those of one
//! key together and in time order.
//!
//! # Calls
//!
//! 1. Drivers call [`RightDriver::push`] for their batches, in any order of time and of
//!    keys, and [`Right::finish`] at the end of their input.
//! 2. [`Right::next_round`] plans the tasks of the next [round](crate::kernel::rounds),
//!    which threads run with [`Right::merge`], until there is none.
//! 3. Any number of drivers read the rows, see [`Rows`].
//!
//! # Rounds
//!
//! - The first ones build the table of a hash join ([`crate::kernel::join`]), whose rows of
//!   a key lie back to back. A right side without a key is one whose rows all have the
//!   same: the table spreads the rows of a frequent key over all threads.
//! - The next one goes through the partitions, and looks at each key whether its rows
//!   already lie in time order. Only the rows of a key that do not are sorted. The rows of
//!   a driver keep the order they came in, so what a sort finds are a few ordered runs.
//! - A key with [`HEAVY_ROWS`] or more, as the one of a join without a key, is left to
//!   rounds of its own, whose tasks each take a range of its rows. Only when the rows are
//!   not in order do they pass through [`crate::kernel::sort`]. The rows then stay where
//!   they are, and a list tells their order.
//!
//! # Rows of one time
//!
//! Each row carries the token of its place in the input. It orders the rows of one time,
//! of which a join takes the last, so the result depends neither on the threads nor on the
//! batches.
//!
//! # A key
//!
//! Every row has a *position*: its place among all rows, key after key and in time order
//! within a key. The times lie in an array by position, and so do the columns that a join
//! asks for in [`RightParts::dense`], for loops over neighbours. A WINDOW JOIN reads the
//! rows by position alone, see [`Rows::positions`].
//!
//! The first row of a key is its head, to which the index of the table leads. Once the
//! rows are in order the tokens have served, and their places tell of the key: the first
//! one its first position and the number of rows. A key with more than [`SHORT_ROWS`] has
//! that number in the second row, and in the third one where the list of the order of its
//! rows lies, if there is one. A join that reads rows finds the times of a shorter key in them,
//! which the search for the head brought into the caches.

mod driver;
mod order;
mod rows;
mod spec;

pub use driver::RightDriver;
pub use rows::{Key, Rows};
pub use spec::{RightParts, RightSpec, SHORT_ROWS};

use crate::allocator::{AcVec, QdbAllocator};
use crate::kernel::error::{KernelError, KernelResult};
use crate::kernel::expr::types::SqlType;
use crate::kernel::join::ordered::ByKey;
use crate::kernel::join::Build;
use crate::kernel::lists::Excess;
use crate::kernel::rounds::{Next, Round, Rounds};
use crate::kernel::row_store::{Block, Failed, FailedCells};
use crate::kernel::sort::driver::Limit;
use crate::kernel::sort::keys::{KeyDesc, SortKeys};
use crate::kernel::sort::{Output, Sort};
use crate::kernel::time::positions::Column;
use order::{Heavy, Ordered};
use std::sync::atomic::{AtomicBool, Ordering};
use std::sync::Arc;

/// The rows from which several threads work on one key.
#[cfg(not(test))]
const HEAVY_ROWS: usize = 1 << 18;
#[cfg(test)]
const HEAVY_ROWS: usize = 1 << 11;
/// The rows of such a key that a task takes.
#[cfg(not(test))]
const RANGE_ROWS: usize = 1 << 16;
#[cfg(test)]
const RANGE_ROWS: usize = 1 << 9;

/// What the rounds do once the table is built, each only when it has tasks.
#[derive(Copy, Clone)]
enum Step {
    Order,
    Read,
    Push,
    Sort,
    Settle,
}

#[derive(Copy, Clone)]
enum Task {
    /// Orders the keys of a partition, whose rows have the positions from `first` on.
    Order { partition: usize, first: usize },
    /// Reads the times of a range of a heavy key, and looks whether they are in order.
    Read { key: usize, first: usize },
    /// Takes a range of a heavy key that is not in order into its sort.
    Push { key: usize, first: usize },
    /// A call of a round of the sort of a heavy key.
    Sort { key: usize, call: usize },
    /// Writes what a range of a heavy key has in the arrays, in its order.
    Settle { key: usize, first: usize },
}

/// What a task returns.
enum Done {
    Ordered(Ordered),
    Read {
        key: usize,
        is_ordered: bool,
    },
    Sorted,
    /// The values of the arrays that failed, by their position.
    Settled(AcVec<Failed>),
}

/// The arrays by position.
struct Arrays {
    times: Block,
    /// The columns of [`RightSpec::dense`].
    dense: AcVec<Block>,
}

// SAFETY: the tasks of a round write ranges that do not overlap, and nobody reads them
// before the next round.
unsafe impl Sync for Arrays {}

/// What a right side has besides the table once its rows are in order.
struct InOrder {
    arrays: Arrays,
    /// The most rows that a key has.
    most_rows: usize,
    /// The values that failed, by the place of their row, and those of the arrays by
    /// position.
    failed: FailedCells,
    failed_dense: AcVec<Failed>,
    heavy: AcVec<Heavy>,
    /// The arrays of [`Arrays::dense`], once they are written.
    columns: AcVec<Column>,
}

/// A right side between its first round and the last one.
struct Merge {
    is_building: bool,
    /// The steps that are left once the table is built.
    steps: std::array::IntoIter<Step, 5>,
    /// Whether the last round was one of sorts.
    is_sorting: bool,
    /// Created lazily only when a heavy key needs sorting.
    sort_keys: Option<SortKeys>,
    round: Round<Task, Done>,
    result: InOrder,
}

/// The right side of a join in one execution.
pub struct Right {
    spec: Arc<RightSpec, QdbAllocator>,
    build: Build,
    /// The number of drivers of the execution.
    drivers: usize,
    has_null_time: AtomicBool,
    rounds: Rounds<(), Merge, InOrder>,
    allocator: QdbAllocator,
}

impl Right {
    /// A right side of about `expected_rows` rows, or 0 when nothing tells, which `drivers`
    /// drivers collect.
    pub fn new(
        spec: Arc<RightSpec, QdbAllocator>,
        expected_rows: u64,
        drivers: usize,
        allocator: &QdbAllocator,
    ) -> KernelResult<Self> {
        Ok(Self {
            build: Build::new(Arc::clone(&spec.join), expected_rows, 0, allocator)?,
            spec,
            drivers: drivers.max(1),
            has_null_time: AtomicBool::new(false),
            rounds: Rounds::new(allocator),
            allocator: allocator.clone(),
        })
    }

    /// Resets the right side for another execution of about `expected_rows` rows collected by
    /// `drivers` drivers, freeing `excess` bytes or all that it can.
    pub fn renew(
        &mut self,
        expected_rows: u64,
        drivers: usize,
        excess: &mut Excess,
    ) -> KernelResult<()> {
        self.drivers = drivers.max(1);
        self.has_null_time.store(false, Ordering::Relaxed);
        self.rounds.renew_sources(excess, &self.allocator);
        self.build.renew(expected_rows, excess)
    }

    /// Takes the rows of a driver whose input ended. Drivers may finish at once.
    pub fn finish(&self, driver: &mut RightDriver) -> KernelResult<()> {
        if std::mem::take(&mut driver.has_null_time) {
            self.has_null_time.store(true, Ordering::Relaxed);
        }
        self.build.finish(&mut driver.build)
    }

    /// Whether some row has no time, once every driver finished: no join by time takes it.
    pub fn has_null_time(&self) -> bool {
        self.has_null_time.load(Ordering::Relaxed)
    }

    /// Plans the next round, once every driver finished and every task of the last round
    /// ended, and returns its number of tasks, or 0 when the rows are ready. `symbols` is as
    /// for [`Build::next_round`].
    ///
    /// # Safety
    /// As for [`Build::next_round`].
    pub unsafe fn next_round(&self, symbols: &[u64]) -> KernelResult<usize> {
        self.rounds.next(
            |drivers| Merge::new(drivers.allocator()),
            |mut merge| {
                if merge.is_building {
                    // SAFETY: forwarded to the caller.
                    let tasks = unsafe { self.build.next_round(symbols, self.drivers) }?;
                    if tasks > 0 {
                        return Ok(Next::Tasks(tasks, merge));
                    }
                    merge.is_building = false;
                }
                merge.next_round(self)
            },
        )
    }

    /// Runs the task `task` of the round with the memory of `driver`. All tasks may run at
    /// once, each runs once, and an error ends the right side.
    pub fn merge(&self, driver: &mut RightDriver, task: usize) -> KernelResult<()> {
        if driver.number >= self.drivers {
            let message = format!("no driver {}", driver.number);
            return Err(KernelError::invalid(message));
        }
        self.rounds.run(|merge| {
            if merge.is_building {
                self.build.merge(&mut driver.build, task)
            } else {
                merge.round.run(task, |task| merge.run(self, driver, task))
            }
        })
    }

    /// Whether the last round ended.
    pub fn is_ready(&self) -> bool {
        self.rounds.is_ready()
    }

    fn table(&self) -> KernelResult<ByKey<'_>> {
        self.build.by_key(&self.spec.join)
    }

    /// The rows, once every round ended.
    pub fn rows(&self) -> KernelResult<Rows<'_>> {
        Ok(Rows {
            spec: &self.spec,
            result: self.rounds.result()?,
            table: self.table()?,
        })
    }
}

impl Merge {
    fn new(allocator: &QdbAllocator) -> KernelResult<Self> {
        let steps = [
            Step::Order,
            Step::Read,
            Step::Push,
            Step::Sort,
            Step::Settle,
        ];
        Ok(Self {
            is_building: true,
            steps: steps.into_iter(),
            is_sorting: false,
            sort_keys: None,
            round: Round::new(allocator),
            result: InOrder {
                arrays: Arrays {
                    times: Block::new(0, allocator)?,
                    dense: AcVec::new_in(allocator.clone()),
                },
                most_rows: 0,
                failed: FailedCells::new(allocator),
                failed_dense: AcVec::new_in(allocator.clone()),
                heavy: AcVec::new_in(allocator.clone()),
                columns: AcVec::new_in(allocator.clone()),
            },
        })
    }

    /// Takes what the last round made, and plans the next one that has tasks.
    fn next_round(mut self, right: &Right) -> KernelResult<Next<Self, InOrder>> {
        self.end_round()?;
        if self.is_sorting {
            self.add_sorts(|sort, _| sort.next_round())?;
        }
        while self.round.tasks() == 0 {
            match self.steps.next() {
                Some(Step::Order) => self.plan_order(right)?,
                Some(Step::Read) => {
                    self.result.failed.sort();
                    self.add_ranges(false, |key, first| Task::Read { key, first })?;
                }
                Some(Step::Push) => {
                    self.make_sorts(right)?;
                    self.add_ranges(true, |key, first| Task::Push { key, first })?;
                }
                Some(Step::Sort) => {
                    if let Some(sort_keys) = self.sort_keys.take() {
                        let res = self.add_sorts(|sort, rows| {
                            sort.begin(&sort_keys, 0..rows, right.drivers, Output::Ints)
                        });
                        self.sort_keys = Some(sort_keys);
                        res?;
                    }
                }
                Some(Step::Settle) => {
                    for heavy in self.result.heavy.iter_mut() {
                        if let Some(sort) = &mut heavy.sort {
                            heavy.order = sort.finish()?.cast();
                        }
                    }
                    let is_sorted = right.spec.dense().is_empty();
                    self.add_ranges(is_sorted, |key, first| Task::Settle { key, first })?;
                }
                None => {
                    self.complete(right)?;
                    return Ok(Next::Result(self.result));
                }
            }
        }
        Ok(Next::Tasks(self.round.tasks(), self))
    }

    fn plan_order(&mut self, right: &Right) -> KernelResult<()> {
        let table = right.table()?;
        let mut first = 0;
        for (partition, (_, rows)) in table.partitions().enumerate() {
            self.round.push(Task::Order { partition, first })?;
            first += rows;
        }
        let Arrays { times, dense } = &mut self.result.arrays;
        let allocator = dense.allocator().clone();
        *times = Block::new(first * size_of::<i64>(), &allocator)?;
        for &field in right.spec.dense() {
            let width = right.spec.layout().field(field as usize)?.width;
            dense.push(Block::new(first * width, &allocator)?)?;
        }
        Ok(())
    }

    /// Adds a task for each range of the heavy keys, or of those that a sort orders.
    fn add_ranges(
        &mut self,
        is_sorted: bool,
        task: impl Fn(usize, usize) -> Task,
    ) -> KernelResult<()> {
        for (key, heavy) in self.result.heavy.iter().enumerate() {
            if !is_sorted || heavy.sort.is_some() {
                for first in (0..heavy.key.rows).step_by(RANGE_ROWS) {
                    self.round.push(task(key, first))?;
                }
            }
        }
        Ok(())
    }

    /// Adds the calls that `begin` counts of the next round of each sort, which it gets with
    /// the rows of its key.
    fn add_sorts(
        &mut self,
        begin: impl Fn(&mut Sort, usize) -> KernelResult<usize>,
    ) -> KernelResult<()> {
        self.is_sorting = false;
        for (key, heavy) in self.result.heavy.iter_mut().enumerate() {
            if let Some(sort) = &mut heavy.sort {
                for call in 0..begin(sort, heavy.key.rows)? {
                    self.round.push(Task::Sort { key, call })?;
                    self.is_sorting = true;
                }
            }
        }
        Ok(())
    }

    fn make_sorts(&mut self, right: &Right) -> KernelResult<()> {
        let limit = Limit {
            rows: u64::MAX,
            is_first: true,
            is_presorted: false,
        };
        let allocator = self.result.failed_dense.allocator().clone();
        for heavy in self
            .result
            .heavy
            .iter_mut()
            .filter(|heavy| !heavy.is_ordered)
        {
            if heavy.key.rows > u32::MAX as usize {
                return Err(KernelError::invalid(format!(
                    "a key with {} rows that are not in time order",
                    heavy.key.rows
                )));
            }
            let sort_keys = match &self.sort_keys {
                Some(keys) => keys,
                None => {
                    let by_time = [KeyDesc {
                        column: 0,
                        ty: right.spec.time.1.code(),
                        flags: 0,
                        symbol_count: 0,
                    }];
                    self.sort_keys
                        .insert(SortKeys::new(allocator.clone(), &by_time, true)?)
                }
            };
            let rows = (heavy.key.rows / right.drivers) as u64;
            let times = heavy.key.rows * size_of::<i64>();
            heavy.unordered = Some(Block::new(times, &allocator)?);
            let (allocator, drivers) = (allocator.clone(), right.drivers);
            heavy.sort = Some(Sort::new(allocator, sort_keys, drivers, limit, rows)?);
        }
        Ok(())
    }

    /// Takes what the tasks returned.
    fn end_round(&mut self) -> KernelResult<()> {
        let Self { round, result, .. } = self;
        round.end(|done| {
            match done {
                Done::Ordered(own) => {
                    result.most_rows = result.most_rows.max(own.most_rows);
                    result.failed.append(&own.failed)?;
                    result.failed_dense.extend_from_slice(&own.failed_dense)?;
                    result
                        .heavy
                        .extend(own.heavy.iter().copied().map(Heavy::new))?;
                }
                Done::Read { key, is_ordered } => {
                    if let Some(heavy) = result.heavy.get_mut(key) {
                        heavy.is_ordered &= is_ordered;
                    }
                }
                Done::Sorted => {}
                Done::Settled(failed) => result.failed_dense.extend_from_slice(&failed)?,
            }
            Ok(())
        })
    }

    /// Tells each heavy key what its head has to say, and describes the arrays.
    fn complete(&mut self, right: &Right) -> KernelResult<()> {
        let InOrder { arrays, heavy, failed_dense, columns, .. } = &mut self.result;
        failed_dense.sort_unstable_by_key(|cell| (cell.row, cell.field));
        for heavy in heavy.iter_mut() {
            heavy.unordered = None;
            // SAFETY: no task is left.
            unsafe {
                right
                    .spec
                    .set_head(heavy.key.head, heavy.key.first, heavy.key.rows, heavy.order)
            };
        }
        let table = right.table()?;
        for (at, values) in arrays.dense.iter().enumerate() {
            let is_symbol = right.spec.dense_type(at)? == SqlType::SYMBOL;
            let field = right.spec.dense().get(at).filter(|_| is_symbol);
            let symbols = field.and_then(|&field| table.symbols().get(field as usize));
            columns.push(Column {
                values: values.ptr(),
                symbols: symbols.copied().unwrap_or(0),
            })?;
        }
        Ok(())
    }

    pub(super) fn sort_keys(&self) -> KernelResult<&SortKeys> {
        self.sort_keys
            .as_ref()
            .ok_or_else(|| KernelError::invalid("no sort keys for heavy key"))
    }

    fn run(&self, right: &Right, driver: &mut RightDriver, task: Task) -> KernelResult<Done> {
        let heavy = |key: usize| {
            let heavy = self.result.heavy.get(key);
            heavy.ok_or_else(|| KernelError::invalid("no heavy key"))
        };
        let sort = |key: usize| {
            let sort = heavy(key)?.sort.as_ref();
            sort.ok_or_else(|| KernelError::invalid("no sort of a key"))
        };
        let RightDriver { number, scratch, .. } = driver;
        // SAFETY: a task of a round has its own partition, range or call, and no two
        // drivers have the same number.
        unsafe {
            match task {
                Task::Order { partition, first } => {
                    return self
                        .order(right, scratch, partition, first)
                        .map(Done::Ordered);
                }
                Task::Read { key, first } => {
                    let is_ordered = self.read_times(right, heavy(key)?, first);
                    return Ok(Done::Read { key, is_ordered });
                }
                Task::Push { key, first } => {
                    self.push_range(right, scratch, heavy(key)?, sort(key)?, *number, first)?;
                }
                Task::Sort { key, call } => sort(key)?.run(self.sort_keys()?, call)?,
                Task::Settle { key, first } => {
                    return self.settle(right, heavy(key)?, first).map(Done::Settled);
                }
            }
        }
        Ok(Done::Sorted)
    }
}
