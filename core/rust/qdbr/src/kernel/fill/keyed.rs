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
//! The FILL of rows with keys: its drivers keep the rows of data, threads bring them into the
//! order of the output, and then any thread reads any part of it.

use crate::allocator::{AcVec, QdbAllocator};
use crate::kernel::error::{KernelError, KernelResult};
use crate::kernel::expr::errors::{CellError, CellErrors};
use crate::kernel::expr::input::ColumnDesc;
use crate::kernel::expr::ops::time::buckets::GridSpec;
use crate::kernel::expr::pieces::columns_from;
use crate::kernel::fill::keys::DriverKeys;
use crate::kernel::fill::merge::{Merge, Source, Worker};
use crate::kernel::fill::ranges::Ranges;
use crate::kernel::fill::rows::{Chunk, DriverRows};
use crate::kernel::fill::shape::{Grid, Shape};
use crate::kernel::fill::spec::{Constants, FillSpec};
use crate::kernel::key_columns::KeyReader;
use crate::kernel::key_spec::KeySpec;
use crate::kernel::lists::{pop, Excess, Renew};
use crate::kernel::progress::Progress;
use crate::kernel::rounds::Rounds;
use crate::kernel::row_store::{ColumnReader, FailedCells, Kept, RowBatch};
use crate::kernel::simd::Tier;
use crate::kernel::BATCH_ROWS;
use std::ops::Range;
use std::sync::atomic::{AtomicI64, AtomicUsize, Ordering};
use std::sync::{Arc, OnceLock};

/// The part of the memory limit of the query that the texts of the keys of all drivers may take
/// before they come, and that of the values.
const LIMIT_SHARE: usize = 64;

/// The state of one driver of a FILL with keys.
pub struct FillDriver {
    spec: Arc<FillSpec, QdbAllocator>,
    tier: Tier,
    reading: Option<Reading>,
    /// What the driver of the next execution keeps its keys and rows in, see [`FillDriver::recycle`].
    spare: Option<Source>,
    worker: Option<Worker>,
    failure: CellErrors,
    /// Whether a push failed half way, which leaves rows that hold anything.
    is_broken: bool,
}

/// What a driver reads batches with, from its first row on, and what it keeps.
struct Reading {
    keys: Option<KeyReader>,
    buckets: ColumnReader,
    values: AcVec<ColumnReader>,
    source: Option<Source>,
    /// The first bucket and the last one of its rows.
    span: (i64, i64),
    /// Last seen bucket and next expected token for unkeyed order tracking.
    last_bucket: i64,
    next_token: u64,
    numbers: AcVec<u32>,
    /// The columns of a part of a batch.
    part: AcVec<ColumnDesc>,
}

/// The key of a FILL that has one.
pub(super) fn key_of(spec: &FillSpec) -> KernelResult<&KeySpec> {
    let key = spec.key.as_ref();
    key.ok_or_else(|| KernelError::invalid("a FILL without a key has no key specification"))
}

impl Renew for Reading {
    fn renew(&mut self, excess: &mut Excess) {
        if let Some(keys) = &mut self.keys {
            keys.renew(excess);
        }
        self.buckets.renew(excess);
        self.values.iter_mut().for_each(|own| own.renew(excess));
        self.source = None;
        self.span = (i64::MAX, i64::MIN);
        self.last_bucket = i64::MIN;
        self.next_token = 0;
        self.numbers.renew(excess);
        self.part.renew(excess);
    }
}

impl Reading {
    fn new(spec: &FillSpec, allocator: &QdbAllocator) -> KernelResult<Self> {
        let keys = match &spec.key {
            Some(key) => Some(KeyReader::new(&key.shape, allocator)?),
            None => None,
        };
        Ok(Self {
            keys,
            buckets: ColumnReader::new(spec.bucket_type, allocator)?,
            values: spec.readers(allocator)?,
            source: None,
            span: (i64::MAX, i64::MIN),
            last_bucket: i64::MIN,
            next_token: 0,
            numbers: AcVec::new_in(allocator.clone()),
            part: AcVec::new_in(allocator.clone()),
        })
    }

    fn open(
        &mut self,
        spec: &FillSpec,
        tier: Tier,
        drivers: usize,
        spare: Option<Source>,
    ) -> KernelResult<()> {
        if self.source.is_some() {
            return Ok(());
        }
        let allocator = self.numbers.allocator();
        let share = |limit| limit / LIMIT_SHARE / drivers;
        let ahead = allocator.query_limit().map_or(usize::MAX, share);
        let source = match spare {
            Some(mut source) => {
                if let Some(keys) = &mut source.keys {
                    keys.share_limit(drivers, ahead);
                }
                source.rows.share_limit(ahead);
                source.is_ordered = true;
                source
            }
            None => Source {
                keys: match &spec.key {
                    Some(key) => Some(DriverKeys::new(
                        &key.shape,
                        tier,
                        (drivers, ahead),
                        allocator,
                    )?),
                    None => None,
                },
                rows: DriverRows::new(ahead, allocator),
                is_ordered: true,
            },
        };
        self.source = Some(source);
        self.span = (i64::MAX, i64::MIN);
        self.last_bucket = i64::MIN;
        self.next_token = 0;
        Ok(())
    }

    /// Keeps the rows `window` of a batch, at most [`BATCH_ROWS`], whose tokens count up from
    /// `token`, or returns the error of the first key or bucket that failed.
    ///
    /// # Safety
    /// As for [`FillDriver::push`].
    unsafe fn push(
        &mut self,
        spec: &FillSpec,
        tier: Tier,
        columns: &[ColumnDesc],
        window: Range<usize>,
        token: u64,
    ) -> KernelResult<Option<CellError>> {
        let Self {
            keys,
            buckets,
            values,
            source,
            span,
            last_bucket,
            next_token,
            numbers,
            part,
        } = self;
        let source = source.as_mut().ok_or_else(broken)?;
        let rows = window.len();
        let columns = columns_from(columns, window.start, part)?;
        // SAFETY: forwarded to the caller, in the whole function.
        unsafe {
            if let Some(key_spec) = &spec.key {
                let keys = keys.as_mut().ok_or_else(broken)?;
                if let Some(error) = key_spec.read(keys, columns, rows, tier)? {
                    return Ok(Some(error));
                }
            }
            if let Some(error) = read_buckets(buckets, spec, columns, rows, tier)? {
                return Ok(Some(error));
            }
        }
        let buckets: &[i64] = buckets.vector().values()?;
        numbers.resize(rows, 0)?;
        if let Some(keys) = keys.as_mut() {
            let driver_keys = source.keys.as_mut().ok_or_else(broken)?;
            unsafe {
                driver_keys.number(keys, buckets, token, numbers)?;
                spec.read(values, columns, rows, tier)?;
                source.rows.push(spec, values, buckets, numbers, token)?;
            }
            source.is_ordered = driver_keys.is_ordered();
        } else {
            let starts_later = buckets.first().is_none_or(|&first| first >= *last_bucket);
            let rises = |is_rising, pair: &[i64]| is_rising & (pair[0] <= pair[1]);
            source.is_ordered &= starts_later & (token >= *next_token);
            source.is_ordered &= buckets.windows(2).fold(true, rises);
            *last_bucket = buckets.last().copied().unwrap_or(*last_bucket);
            *next_token = token.saturating_add(buckets.len() as u64);
            unsafe {
                spec.read(values, columns, rows, tier)?;
                source.rows.push(spec, values, buckets, numbers, token)?;
            }
        }
        let widen = |span: (i64, i64), &bucket: &i64| (span.0.min(bucket), span.1.max(bucket));
        *span = buckets.iter().fold(*span, widen);
        Ok(None)
    }
}

impl Renew for FillDriver {
    fn renew(&mut self, excess: &mut Excess) {
        self.spare.iter_mut().for_each(|own| own.renew(excess));
        self.reading.iter_mut().for_each(|own| own.renew(excess));
        self.worker.iter_mut().for_each(|own| own.renew(excess));
        self.failure.renew(excess);
        self.is_broken = false;
    }
}

impl FillDriver {
    /// A driver of an execution of `spec`.
    pub fn new(spec: Arc<FillSpec, QdbAllocator>, allocator: &QdbAllocator) -> KernelResult<Self> {
        Ok(Self {
            tier: Tier::detect(),
            reading: None,
            spare: None,
            worker: None,
            failure: CellErrors::new(allocator.clone()),
            is_broken: false,
            spec,
        })
    }

    /// Takes back the memory that the driver's keys and rows had in `filling`, whose execution
    /// ended, for the one after the next [`Renew::renew`].
    pub fn recycle(&mut self, filling: &mut Filling) {
        if let Some(spare) = filling.take_spare(self.failure.allocator()) {
            self.spare = Some(spare);
        }
    }

    /// The error of the cell for which [`FillDriver::push`] returned [`Progress::Failed`].
    pub fn failure(&self) -> Option<&CellError> {
        self.failure.records().first()
    }

    /// Keeps the rows of a batch, of any number, whose order tokens count up from `token`.
    ///
    /// # Safety
    /// The columns describe readable memory, see
    /// [`input::load`](crate::kernel::expr::input::load), for the call.
    pub unsafe fn push(
        &mut self,
        filling: &Filling,
        columns: &[ColumnDesc],
        rows: usize,
        token: u64,
    ) -> KernelResult<Progress> {
        if self.is_broken {
            return Err(broken());
        }
        if rows == 0 {
            return Ok(Progress::NeedsInput);
        }
        self.is_broken = true;
        let reading = match &mut self.reading {
            Some(reading) => reading,
            none => none.insert(Reading::new(&self.spec, self.failure.allocator())?),
        };
        reading.open(&self.spec, self.tier, filling.drivers, self.spare.take())?;
        for first in (0..rows).step_by(BATCH_ROWS) {
            let window = first..rows.min(first + BATCH_ROWS);
            let token = token + first as u64;
            // SAFETY: forwarded to the caller, here and below.
            let error = unsafe { reading.push(&self.spec, self.tier, columns, window, token) }?;
            if let Some(mut error) = error {
                error.row += first as u32;
                self.failure.clear();
                unsafe { self.failure.push(error) }?;
                return Ok(Progress::Failed);
            }
        }
        self.is_broken = false;
        Ok(Progress::NeedsInput)
    }
}

/// Reads the bucket of each row, and returns the first error.
///
/// # Safety
/// As for [`FillDriver::push`].
pub(super) unsafe fn read_buckets(
    reader: &mut ColumnReader,
    spec: &FillSpec,
    columns: &[ColumnDesc],
    rows: usize,
    tier: Tier,
) -> KernelResult<Option<CellError>> {
    let desc = columns.get(spec.bucket as usize);
    let desc = desc.ok_or_else(|| KernelError::invalid("a batch without its bucket"))?;
    // SAFETY: forwarded to the caller.
    unsafe { reader.read(desc, spec.bucket, rows, tier) }?;
    Ok(reader.errors().first().copied())
}

/// The keys and the rows of data in the order of the output.
pub(super) struct Merged {
    pub shape: Shape,
    /// The keys of each block, which the batches of the output hold.
    pub keys: AcVec<Arc<RowBatch, QdbAllocator>>,
    pub ranges: Ranges,
    /// The cells of the rows that failed, by their tokens.
    pub failed: FailedCells,
    /// What the values and the errors point at, unless they were copied.
    pub _kept: AcVec<Kept>,
    /// Recycled back to a kept driver when there is one driver and one range.
    pub spare_keys: Option<DriverKeys>,
    pub spare_chunk: Option<Chunk>,
}

/// A FILL in one execution (keyed or parallel unkeyed). Its drivers keep the rows they get, see
/// [`FillDriver`]; then the grid is laid; then threads run the tasks of each round, and any thread
/// reads any part with a [`FillReader`](super::FillReader).
pub struct Filling {
    pub(super) spec: Arc<FillSpec, QdbAllocator>,
    pub(super) constants: Constants,
    /// The drivers that share the memory of the query during input collection.
    drivers: usize,
    /// The drivers that read the parts of the output in parallel.
    output_drivers: AtomicUsize,
    /// The first bucket and the last one of the rows of data.
    first: AtomicI64,
    last: AtomicI64,
    grid: OnceLock<Grid>,
    rounds: Rounds<Option<Source>, Merge, Merged>,
}

// SAFETY: raw pointers of the parts lead into memory they own, and the methods say which
// calls may overlap.
unsafe impl Send for Filling {}
// SAFETY: as above.
unsafe impl Sync for Filling {}

impl Renew for Filling {
    fn renew(&mut self, excess: &mut Excess) {
        self.constants.renew(excess);
        self.output_drivers.store(self.drivers, Ordering::Relaxed);
        self.first.store(i64::MAX, Ordering::Relaxed);
        self.last.store(i64::MIN, Ordering::Relaxed);
        self.grid.take();
        let allocator = self.constants.allocator().clone();
        drop(self.rounds.renew(AcVec::new_in(allocator)));
    }
}

impl Filling {
    /// `constants` describes one row, with the value of each column that a constant fills.
    /// `drivers` is the most drivers that share the memory of the execution.
    ///
    /// # Safety
    /// The columns describe readable memory, see
    /// [`input::load`](crate::kernel::expr::input::load), for the call.
    pub unsafe fn new(
        spec: Arc<FillSpec, QdbAllocator>,
        constants: &[ColumnDesc],
        drivers: usize,
        allocator: &QdbAllocator,
    ) -> KernelResult<Self> {
        let drivers = drivers.max(1);
        Ok(Self {
            // SAFETY: forwarded to the caller.
            constants: unsafe { Constants::new(&spec, constants, allocator) }?,
            drivers,
            output_drivers: AtomicUsize::new(drivers),
            first: AtomicI64::new(i64::MAX),
            last: AtomicI64::new(i64::MIN),
            grid: OnceLock::new(),
            rounds: Rounds::new(allocator),
            spec,
        })
    }

    /// Reopens a kept filling for a new execution with `constants` and at most `drivers` drivers.
    ///
    /// # Safety
    /// As for [`Filling::new`].
    pub unsafe fn reopen(&mut self, constants: &[ColumnDesc], drivers: usize) -> KernelResult<()> {
        let drivers = drivers.max(1);
        self.drivers = drivers;
        self.output_drivers.store(drivers, Ordering::Relaxed);
        self.first.store(i64::MAX, Ordering::Relaxed);
        self.last.store(i64::MIN, Ordering::Relaxed);
        self.grid.take();
        let allocator = self.constants.allocator().clone();
        self.rounds.renew_sources(&mut Excess::new(0), &allocator);
        // SAFETY: forwarded to the caller.
        unsafe { self.constants.set(&self.spec, constants) }
    }

    /// Sets the number of drivers that will read the parts of the output, before [`Filling::lay_grid`].
    pub fn set_output_drivers(&self, drivers: usize) -> KernelResult<()> {
        if self.grid.get().is_some() {
            return Err(KernelError::invalid(
                "output drivers cannot be set after grid is laid",
            ));
        }
        self.output_drivers.store(drivers.max(1), Ordering::Relaxed);
        Ok(())
    }

    pub(super) fn output_drivers(&self) -> usize {
        self.output_drivers.load(Ordering::Relaxed)
    }

    /// Gives the kept driver's keys and rows back and clears execution state before `renew`.
    pub fn recycle(&mut self, driver: Option<&mut FillDriver>) {
        if let Some(driver) = driver {
            driver.recycle(self);
        }
        self.output_drivers.store(self.drivers, Ordering::Relaxed);
        self.first.store(i64::MAX, Ordering::Relaxed);
        self.last.store(i64::MIN, Ordering::Relaxed);
        self.grid.take();
        let allocator = self.constants.allocator().clone();
        drop(self.rounds.renew(AcVec::new_in(allocator)));
    }

    /// Takes the rows of a driver whose input ended. Drivers may finish at once.
    pub fn finish(&self, driver: &mut FillDriver) -> KernelResult<()> {
        if driver.is_broken {
            return Err(broken());
        }
        let Some(reading) = &mut driver.reading else {
            return Ok(());
        };
        let Some(source) = reading.source.take() else {
            return Ok(());
        };
        let span = std::mem::replace(&mut reading.span, (i64::MAX, i64::MIN));
        self.first.fetch_min(span.0, Ordering::Relaxed);
        self.last.fetch_max(span.1, Ordering::Relaxed);
        self.rounds.add(Some(source))
    }

    /// What the driver with `allocator` had for its keys and rows, once the execution ended.
    pub(super) fn take_spare(&mut self, allocator: &QdbAllocator) -> Option<Source> {
        let mut merged = self
            .rounds
            .renew(AcVec::new_in(self.constants.allocator().clone()))?;
        let keys = if self.spec.key.is_some() {
            Some(
                merged
                    .spare_keys
                    .filter(|keys| keys.map.allocator().shares_accounts(allocator))?,
            )
        } else {
            None
        };
        let mut kept = None;
        while let Some(own) = pop(&mut merged._kept) {
            if own.failed.allocator().shares_accounts(allocator) {
                kept = Some(own);
                break;
            }
        }
        let kept = kept?;
        let chunk = merged
            .spare_chunk
            .filter(|chunk| chunk.keys.allocator().shares_accounts(allocator));
        let mut spare = Source {
            keys,
            rows: DriverRows::from_spare(chunk, kept, allocator),
            is_ordered: true,
        };
        // Clear logical state immediately so recycle -> reopen -> push without renew_driver
        // never carries rows or keys from the prior execution.
        spare.renew(&mut Excess::new(0));
        Some(spare)
    }

    /// The first bucket with a row of data, once every driver finished, or `None` without a row.
    pub fn first_bucket(&self) -> Option<i64> {
        let [first, last] = [&self.first, &self.last].map(|it| it.load(Ordering::Relaxed));
        (first <= last).then_some(first)
    }

    /// Lays the grid, before the first round. It ends behind the last row of data, unless it
    /// has an end.
    pub fn lay_grid(&self, grid: &GridSpec) -> KernelResult<()> {
        let grid = Grid::new(grid, self.last.load(Ordering::Relaxed))?;
        let grid = self.grid.set(grid);
        grid.map_err(|_| KernelError::invalid("a FILL has one grid"))
    }

    pub(super) fn grid(&self) -> KernelResult<&Grid> {
        let grid = self.grid.get();
        grid.ok_or_else(|| KernelError::invalid("a FILL that is merged before it has a grid"))
    }

    /// Plans the next round, once the grid is laid and every task of the last round ended, and
    /// returns its number of tasks, or 0 when the output is ready. A small merge runs on this
    /// thread using `driver`'s worker if one is passed.
    pub fn next_round(&self, driver: Option<&mut FillDriver>) -> KernelResult<usize> {
        let worker = driver.map(|driver| {
            let allocator = driver.failure.allocator();
            driver.worker.get_or_insert_with(|| Worker::new(allocator))
        });
        self.rounds.next(
            |sources| Merge::new(self, sources),
            |merge| merge.next_round(self, worker),
        )
    }

    /// Runs the task `task` of the round with the memory of `driver`. All tasks may run at
    /// once, each runs once, and an error ends the merge.
    pub fn merge(&self, driver: &mut FillDriver, task: usize) -> KernelResult<()> {
        let allocator = driver.failure.allocator();
        let worker = driver.worker.get_or_insert_with(|| Worker::new(allocator));
        self.rounds.run(|merge| merge.run(self, task, worker))
    }

    /// The number of parts of the output, once it is ready.
    pub fn parts(&self) -> KernelResult<u64> {
        Ok(self.merged()?.shape.parts)
    }

    #[cfg(test)]
    pub(super) fn has_step_states(&self) -> KernelResult<bool> {
        Ok(self.merged()?.ranges.has_step_states())
    }

    pub(super) fn merged(&self) -> KernelResult<&Merged> {
        self.rounds.result()
    }
}

#[cold]
fn broken() -> KernelError {
    KernelError::invalid("a driver of a FILL goes on after it failed")
}
