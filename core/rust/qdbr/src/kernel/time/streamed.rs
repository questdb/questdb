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

//! ASOF and LT JOIN that read both sides at once: one driver passes the right rows up to
//! the time of each left row, and keeps the last one of each key.
//!
//! With a TOLERANCE it also lets go of keys that no later left row takes, so its memory is that
//! of the keys within it.
//!
//! It is for a query without threads to share the work, or one that may end before it has
//! read the right side. [`crate::kernel::time::asof`] collects the right side first, which
//! many drivers do together, as they join the left one.

use crate::allocator::{AcVec, QdbAllocator};
use crate::kernel::error::{KernelError, KernelResult};
use crate::kernel::expr::errors::CellError;
use crate::kernel::expr::input::ColumnDesc;
use crate::kernel::expr::types::SqlType;
use crate::kernel::key_columns::{KeyPart, KeyReader};
use crate::kernel::key_map::NO_NUMBER;
use crate::kernel::lists::copied;
use crate::kernel::progress::Progress;
use crate::kernel::row_store::RowBatch;
use crate::kernel::simd::Tier;
use crate::kernel::time::asof::{compute_each, fill_same_clock_bounds, AsofParts, Nearest};
use crate::kernel::time::clocks::{Clocks, NULL_TIME};
use crate::kernel::time::kept::NO_ROW;
use crate::kernel::time::lookup::{first_error, RowCheck, RowTimes};
use crate::kernel::time::reach::Reach;
use crate::kernel::time::search::count_all;
use crate::kernel::time::sweep::{Input, InputParts, Numbering, SideSymbols};

/// What makes a [`StreamedAsof`], beside the [`AsofParts`].
pub struct StreamParts<'a> {
    pub keys: &'a [KeyPart],
    /// The key columns of both sides.
    pub left_keys: &'a [u32],
    pub right_keys: &'a [u32],
    /// The columns of the right side that the join returns, and their types.
    pub output: &'a [(u32, SqlType)],
    /// The column of the times of the right side.
    pub right_time: (u32, SqlType),
}

/// An ASOF or LT JOIN in one execution, by one driver.
pub struct StreamedAsof {
    parts: AsofParts,
    clocks: Clocks,
    numbering: Numbering,
    right: Input,
    times: RowTimes,
    key_columns: AcVec<u32>,
    key_reader: Option<KeyReader>,
    check: Option<Box<RowCheck, QdbAllocator>>,
    /// The columns of the left batch, and the error of the row behind those that the join
    /// returns.
    columns: AcVec<ColumnDesc>,
    failure: Option<CellError>,
    /// The number of the key of each row of the left batch, as of the last step.
    numbers: AcVec<u32>,
    /// Whether `numbers` reflects the current key numbering (invalidated on `begin` and key compaction).
    are_numbers_valid: bool,
    /// `numbering.len()` as of the last `numbering.find` for this left batch.
    seen_keys: usize,
    #[cfg(test)]
    find_calls: usize,
    /// The last time that a match of each left row may have, in the unit of the right side.
    through: AcVec<i64>,
    /// How many right rows ahead are not after it, for each left row without its match.
    counts: AcVec<u64>,
    /// The match of each left row that has it already, or [`NO_ROW`].
    found: AcVec<u32>,
    addresses: AcVec<u64>,
    tier: Tier,
}

impl StreamedAsof {
    pub fn new(
        parts: AsofParts,
        stream: StreamParts,
        allocator: &QdbAllocator,
    ) -> KernelResult<Self> {
        if parts.before != Reach::Constant(0) {
            return Err(KernelError::invalid("a streamed join with a before reach"));
        }
        if parts.tolerance.is_some_and(|tolerance| tolerance < 0) {
            return Err(KernelError::invalid("a negative tolerance"));
        }
        let clocks = Clocks::new(parts.time.1, stream.right_time.1)?;
        let numbering = Numbering::new(stream.keys, allocator)?;
        // Keep right timestamps in right's own native unit so mixed-precision joins convert
        // left bounds in `i128` without saturating right timestamps.
        let input = InputParts {
            output: stream.output,
            time: stream.right_time,
            keys: stream.right_keys,
        };
        let right = Input::new(input, &numbering, allocator)?;
        let key_columns = copied(stream.left_keys, allocator)?;
        let check = parts
            .check
            .map(|column| {
                let own = RowCheck::new(column, allocator)?;
                Ok::<_, KernelError>(Box::try_new_in(own, allocator.clone())?)
            })
            .transpose()?;
        Ok(Self {
            clocks,
            times: RowTimes::new(parts.time, allocator)?,
            key_columns,
            key_reader: numbering.reader(allocator)?,
            check,
            columns: AcVec::new_in(allocator.clone()),
            failure: None,
            numbers: AcVec::new_in(allocator.clone()),
            are_numbers_valid: false,
            seen_keys: 0,
            #[cfg(test)]
            find_calls: 0,
            through: AcVec::new_in(allocator.clone()),
            counts: AcVec::new_in(allocator.clone()),
            found: AcVec::new_in(allocator.clone()),
            addresses: AcVec::new_in(allocator.clone()),
            tier: Tier::detect(),
            parts,
            numbering,
            right,
        })
    }

    /// How many rows of the left batch have their match, those that [`StreamedAsof::cut`]
    /// returns.
    pub fn matched(&self) -> usize {
        self.found.len()
    }

    /// Whether a right row has no time, so that the side has no order.
    pub fn has_null_time(&self) -> bool {
        self.right.has_null_time()
    }

    /// Takes a batch of at most [`BATCH_ROWS`] rows of the right side, none of them before
    /// those of the last one.
    ///
    /// # Safety
    /// As for [`Input::push`].
    pub unsafe fn push(
        &mut self,
        columns: &[ColumnDesc],
        rows: usize,
        lasting: &[u8],
    ) -> KernelResult<()> {
        // SAFETY: forwarded to the caller.
        let symbols = SideSymbols::Interned;
        unsafe {
            self.right
                .push(&mut self.numbering, columns, rows, lasting, symbols)
        }
    }

    /// Tells that the right side has no more rows.
    pub fn finish(&mut self) {
        self.right.finish();
    }

    /// Begins with a left batch of at most [`BATCH_ROWS`] rows, none of them before those of
    /// the last one.
    ///
    /// # Safety
    /// As for [`Numbering::read`]. The batch stays there until its output was read.
    pub unsafe fn begin(&mut self, columns: &[ColumnDesc], rows: usize) -> KernelResult<()> {
        self.found.clear();
        self.columns.clear();
        self.columns.extend_from_slice(columns)?;
        // SAFETY: forwarded to the caller, here and below.
        let mut failure = unsafe { self.times.read(columns, rows) }?;
        if let Some(check) = &mut self.check {
            failure = first_error(unsafe { check.read(columns, rows) }?, failure.as_slice());
        }
        let rows = failure.map_or(rows, |error| error.row as usize);
        let (reader, own) = (&mut self.key_reader, &self.key_columns);
        self.failure = unsafe {
            self.numbering
                .read(reader, columns, own, rows, SideSymbols::Interned)
        }?
        .or(failure);
        let rows = self.failure.map_or(rows, |error| error.row as usize);
        self.numbers.resize(rows, NO_NUMBER)?;
        self.are_numbers_valid = false;
        self.seen_keys = 0;
        let clocks = self.clocks;
        let times = self.times.values()?.get(..rows).unwrap_or_default();
        if clocks.is_same() {
            let delta = i128::from(self.parts.nearest == Nearest::Before);
            fill_same_clock_bounds(self.tier, times, &mut self.through, delta)
        } else {
            match self.parts.nearest {
                Nearest::NotAfter => compute_each(self.tier, times, &mut self.through, |time| {
                    clocks.through(clocks.fine(time))
                }),
                Nearest::Before => compute_each(self.tier, times, &mut self.through, |time| {
                    clocks.before(clocks.fine(time))
                }),
            }
        }
    }

    /// Goes on with the left batch. [`Progress::NeedsInput`] asks for a batch of the right
    /// side, or its end, or for [`StreamedAsof::cut`]. [`Progress::HasOutput`] ends the left
    /// batch: the output has its columns as they are, and then those of the right side. It ends
    /// before the first row whose time, key or check failed, or that needs a right row which
    /// did, with the error.
    ///
    /// # Safety
    /// The left batch is still there, as are the texts and dictionaries of the right side.
    pub unsafe fn next(&mut self, batch: &mut RowBatch) -> KernelResult<Progress> {
        batch.clear();
        let first = self.found.len();
        let passed = self.right.passed();
        let ahead = self.right.ahead();
        let through = self.through.get(first..).unwrap_or_default();
        self.counts.resize(through.len(), 0)?;
        count_all(self.tier, ahead, through, 0, &mut self.counts);
        // a row that no right one ahead is after may have a match in the next batch, or need
        // the last one ahead, which failed
        let ready = match self.right.is_ended() {
            true => through.len(),
            false => self
                .counts
                .partition_point(|&count| count < ahead.len() as u64),
        };
        if ready > 0 && self.key_reader.is_some() {
            let needs_find = !self.are_numbers_valid
                || (self.numbering.len() > self.seen_keys
                    && self.numbers[first..first + ready].contains(&NO_NUMBER));
            if needs_find {
                // SAFETY: forwarded to the caller.
                unsafe { self.numbering.find(&mut self.key_reader, &mut self.numbers) }?;
                self.are_numbers_valid = true;
                self.seen_keys = self.numbering.len();
                #[cfg(test)]
                {
                    self.find_calls += 1;
                }
            }
        }
        let checks = self.check.as_deref().map(RowCheck::values).transpose()?;
        let times = self.times.values()?;
        let is_keyed = self.key_reader.is_some();
        for at in 0..ready {
            self.right.pass(passed + self.counts[at] as usize);
            let row = first + at;
            let may_match = times[row] != NULL_TIME && checks.is_none_or(|checks| checks[row] != 0);
            let key = if is_keyed { self.numbers[row] } else { 0 };
            let latest = self.right.latest(key);
            let is_match = may_match && latest != NO_ROW && self.is_near(row, latest)?;
            self.found.push(if is_match { latest } else { NO_ROW })?;
        }
        if first + ready < self.through.len() {
            if let Some(&error) = self.right.failure() {
                // the first left row without a match needs the right row that failed
                self.failure = Some(CellError { row: self.found.len() as u32, ..error });
                return self.finish_batch(batch);
            }
            self.right.pass(self.right.rows().len());
            self.forget_keys()?;
            let found = &mut self.found;
            self.right
                .forget(found.len(), |each| found.iter_mut().for_each(each))?;
            return Ok(Progress::NeedsInput);
        }
        self.finish_batch(batch)
    }

    /// Ends the batch before the first left row that needs further right rows, for a caller
    /// that reads none now. The next batch begins with this row.
    ///
    /// # Safety
    /// As for [`StreamedAsof::next`].
    pub unsafe fn cut(&mut self, batch: &mut RowBatch) -> KernelResult<()> {
        batch.clear();
        self.failure = None;
        self.finish_batch(batch).map(|_| ())
    }

    /// Whether the right row is within the TOLERANCE of the left one.
    #[inline(always)]
    fn is_near(&self, left: usize, right: u32) -> KernelResult<bool> {
        let Some(tolerance) = self.parts.tolerance else {
            return Ok(true);
        };
        let after = self.clocks.before(
            self.clocks
                .fine(self.times.values()?[left])
                .map(|fine| fine - tolerance as i128),
        );
        Ok(self.right.rows().times()[right as usize] > after)
    }

    /// Writes the left rows that have their match to `batch`.
    fn finish_batch(&mut self, batch: &mut RowBatch) -> KernelResult<Progress> {
        let rows = self.right.rows();
        for column in self.columns.iter() {
            batch.add(*column)?;
        }
        // SAFETY: the rows are those of the input.
        unsafe { rows.gather(self.found.iter().copied(), &mut self.addresses, batch) }?;
        batch.end(self.found.len(), self.failure.as_ref())?;
        self.forget_keys()?;
        self.right.forget(0, |_| ())?;
        Ok(Progress::HasOutput)
    }

    /// Drops the keys that the TOLERANCE keeps from every left row without its match, and from
    /// the later batches.
    fn forget_keys(&mut self) -> KernelResult<()> {
        let times = self.times.values()?;
        let next = times.get(self.found.len()).or(times.last());
        if let (Some(tolerance), Some(&time)) = (self.parts.tolerance, next) {
            if let Some(fine) = self.clocks.fine(time) {
                let after = self.clocks.before(Some(fine - tolerance as i128));
                if self.right.forget_keys(&mut self.numbering, after)? {
                    self.are_numbers_valid = false;
                }
            }
        }
        Ok(())
    }

    #[cfg(test)]
    pub(crate) fn find_calls(&self) -> usize {
        self.find_calls
    }
}
