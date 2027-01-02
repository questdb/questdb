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

//! The FILL of rows without a key, whose input is ordered by bucket: one thread streams it.

use crate::allocator::{AcVec, QdbAllocator};
use crate::kernel::error::{KernelError, KernelResult};
use crate::kernel::expr::errors::{CellError, CellErrors};
use crate::kernel::expr::input::ColumnDesc;
use crate::kernel::expr::ops::time::buckets::{Buckets, GridSpec};
use crate::kernel::expr::pieces::columns_from;
use crate::kernel::expr::types::nulls;
use crate::kernel::fill::columns::{Data, State};
use crate::kernel::fill::keyed::read_buckets;
use crate::kernel::fill::order::line_columns;
use crate::kernel::fill::output::{Dictionaries, Values, Writer};
use crate::kernel::fill::picks::{off_grid, KeyRange};
use crate::kernel::fill::shape::Grid;
use crate::kernel::fill::spec::{Constants, FillSpec};
use crate::kernel::lists::{Excess, Renew};
use crate::kernel::progress::Progress;
use crate::kernel::row_store::{
    ColumnReader, Failed, FailedCells, LeftTexts, RowBatch, SharedTexts,
};
use crate::kernel::simd::Tier;
use crate::kernel::BATCH_ROWS;
use std::ops::Range;
use std::sync::Arc;

/// The one driver of a FILL without a key.
///
/// It holds the rows of data of a batch until the next one comes, and of those before only the
/// last one, which the buckets to come still read. A batch that leaves no bucket out passes
/// through as it is.
pub struct FillStream {
    spec: Arc<FillSpec, QdbAllocator>,
    tier: Tier,
    constants: Constants,
    dictionaries: Dictionaries,
    grid: Option<Lines>,
    /// Buckets of the grid, kept across executions: the first `closed` are written, and behind
    /// the last one of the grid no instant.
    open: AcVec<i64>,
    buckets: ColumnReader,
    /// By value of a row of data.
    readers: AcVec<ColumnReader>,
    /// The rows of data of the last batch, behind one that waited for them.
    data: Data,
    /// The first row of data that is not written.
    row: usize,
    /// The values of the last one that is.
    state: Option<State>,
    has_state: bool,
    /// The texts of the batch before, at which `state` may point.
    texts_before: SharedTexts,
    left_texts: LeftTexts,
    failed: FailedCells,
    /// What their errors point at, for the last batch and for the one before.
    errors: CellErrors,
    errors_before: CellErrors,
    /// Whether a cell failed until now.
    has_failed: bool,
    /// The token of the first row of `data`, behind which they count up.
    token: i64,
    writer: Writer,
    is_done: bool,
    source: AcVec<ColumnDesc>,
    failure: CellErrors,
    is_broken: bool,
}

/// The buckets of the grid that are not written.
struct Lines {
    grid: Grid,
    /// Whether the grid goes on behind the last row of data.
    has_end: bool,
    /// The next line whose bucket is not in `open`.
    next: u64,
    closed: usize,
    /// Whether every line of `grid` has been appended into `open` (leaving a trailing
    /// `nulls::LONG` lookahead sentinel at `open.last()`).
    is_ended: bool,
    /// Whether the first row of data lies in the first bucket.
    is_joined: [bool; 1],
}

impl Lines {
    /// The next buckets, at most `count`, once [`Lines::open`] opened as many.
    fn buckets<'a>(&self, open: &'a [i64], count: usize) -> &'a [i64] {
        let open = open.get(self.closed..).unwrap_or_default();
        let available = open.len().saturating_sub(self.is_ended as usize);
        open.get(..count.min(available)).unwrap_or_default()
    }

    /// Opens buckets until there are more than `count` of them, or all.
    fn open(&mut self, open: &mut AcVec<i64>, count: usize) -> KernelResult<()> {
        let len = open.len();
        if len - self.closed > count || self.is_ended {
            return Ok(());
        }
        open.copy_within(self.closed..len, 0);
        open.truncate(len - self.closed);
        self.closed = 0;
        while open.len() <= count && self.next < self.grid.buckets.lines() {
            let step = (count + 1 - open.len()) as u64;
            let end = self.next.saturating_add(step);
            self.grid.buckets.append(self.next..end, open)?;
            self.next = end;
        }
        if self.next >= self.grid.buckets.lines() {
            open.push(nulls::LONG)?;
            self.is_ended = true;
        }
        Ok(())
    }

    /// Whether every bucket is written.
    fn is_over(&self, open: &[i64]) -> bool {
        self.is_ended && self.closed + 1 >= open.len()
    }
}

impl Renew for FillStream {
    fn renew(&mut self, excess: &mut Excess) {
        self.constants.renew(excess);
        self.grid = None;
        self.open.renew(excess);
        self.buckets.renew(excess);
        self.readers.iter_mut().for_each(|own| own.renew(excess));
        self.left_texts.trim(excess);
        self.data.renew(excess);
        self.data.texts.detach_into(&mut self.left_texts, excess);
        self.row = 0;
        if let Some(state) = &mut self.state {
            state.reset(&self.spec);
        }
        self.has_state = false;
        self.texts_before.detach_into(&mut self.left_texts, excess);
        self.failed.renew(excess);
        self.errors.renew(excess);
        self.errors_before.renew(excess);
        self.has_failed = false;
        self.token = 0;
        self.writer.renew(excess);
        self.is_done = false;
        self.source.renew(excess);
        self.failure.renew(excess);
        self.is_broken = false;
    }
}

impl FillStream {
    /// A stream whose constants are NULL until [`FillStream::set_constants`].
    pub fn empty(
        spec: Arc<FillSpec, QdbAllocator>,
        symbols: &[u64],
        allocator: &QdbAllocator,
    ) -> KernelResult<Self> {
        if spec.key.is_some() {
            return Err(KernelError::invalid("a FILL with a key is no stream"));
        }
        Ok(Self {
            tier: Tier::detect(),
            constants: Constants::empty(&spec, allocator)?,
            dictionaries: Dictionaries::new(&spec, symbols, allocator)?,
            grid: None,
            open: AcVec::new_in(allocator.clone()),
            buckets: ColumnReader::new(spec.bucket_type, allocator)?,
            readers: spec.readers(allocator)?,
            data: Data::empty(&spec, allocator)?,
            row: 0,
            state: match spec.carried(false) {
                [] => None,
                _ => Some(State::nulls(&spec, false, 1, allocator)?),
            },
            has_state: false,
            texts_before: SharedTexts::new(allocator)?,
            left_texts: LeftTexts::new(allocator),
            failed: FailedCells::new(allocator),
            errors: CellErrors::new(allocator.clone()),
            errors_before: CellErrors::new(allocator.clone()),
            has_failed: false,
            token: 0,
            writer: Writer::new(allocator),
            is_done: false,
            source: AcVec::new_in(allocator.clone()),
            failure: CellErrors::new(allocator.clone()),
            is_broken: false,
            spec,
        })
    }

    /// `constants` describes one row, with the value of each column that a constant fills,
    /// and `symbols` has the address of the dictionary of each column of the output, or 0.
    ///
    /// # Safety
    /// The columns describe readable memory, see
    /// [`input::load`](crate::kernel::expr::input::load), for the call.
    #[cfg(test)]
    pub unsafe fn new(
        spec: Arc<FillSpec, QdbAllocator>,
        constants: &[ColumnDesc],
        symbols: &[u64],
        allocator: &QdbAllocator,
    ) -> KernelResult<Self> {
        let mut own = Self::empty(spec, symbols, allocator)?;
        // SAFETY: forwarded to the caller.
        unsafe { own.set_constants(constants) }?;
        Ok(own)
    }

    /// Sets the constants of an execution before its first push: `constants` describes one row,
    /// with the value of each column that a constant fills.
    ///
    /// # Safety
    /// The columns describe readable memory, see
    /// [`input::load`](crate::kernel::expr::input::load), for the call.
    pub unsafe fn set_constants(&mut self, constants: &[ColumnDesc]) -> KernelResult<()> {
        // SAFETY: forwarded to the caller.
        unsafe { self.constants.set(&self.spec, constants) }
    }

    /// The error of the cell for which [`FillStream::push`] returned [`Progress::Failed`].
    pub fn failure(&self) -> Option<&CellError> {
        self.failure.records().first()
    }

    /// The bucket of the first row, for which [`FillStream::push`] returned
    /// [`Progress::Evaluate`].
    pub fn first_bucket(&self) -> KernelResult<i64> {
        let buckets: &[i64] = self.buckets.vector().values()?;
        let first = buckets.first().copied();
        first.ok_or_else(|| KernelError::invalid("a FILL that read no row"))
    }

    /// Lays the grid, before the second push of the first row, or before the end of an input
    /// without one.
    pub fn lay_grid(&mut self, grid: &GridSpec) -> KernelResult<()> {
        self.open.clear();
        let end = if grid.end == i64::MAX {
            i64::MAX as i128 + 1
        } else {
            grid.end as i128
        };
        self.grid = Some(Lines {
            grid: Grid {
                buckets: Buckets::new_with_end(grid, end, self.tier)?,
                first: grid.first,
            },
            has_end: grid.end != i64::MAX,
            next: 0,
            closed: 0,
            is_ended: false,
            is_joined: [false],
        });
        Ok(())
    }

    /// Takes the rows of a batch, at most [`BATCH_ROWS`], and writes the first rows of output
    /// to `batch`; [`Progress::HasOutput`]: the others come from [`FillStream::next`].
    /// [`Progress::Evaluate`]: it took no row, see [`FillStream::first_bucket`].
    /// [`Progress::DoneEarly`]: the grid ended.
    ///
    /// # Safety
    /// The columns describe readable memory, see
    /// [`input::load`](crate::kernel::expr::input::load), for the call, and for as long as
    /// someone reads `batch` when it has [written](RowBatch::written) nothing: then its columns
    /// are those of the input.
    pub unsafe fn push(
        &mut self,
        columns: &[ColumnDesc],
        rows: usize,
        batch: &mut RowBatch,
    ) -> KernelResult<Progress> {
        if self.is_broken || self.is_done || self.row < self.complete_rows() {
            return Err(KernelError::invalid(
                "a FILL goes on after it failed or ended, or before all output is read",
            ));
        }
        if rows > BATCH_ROWS {
            return Err(KernelError::invalid(format!("a batch of {rows} rows")));
        }
        batch.clear();
        if rows == 0 {
            batch.end(0, None)?;
            return Ok(Progress::NeedsInput);
        }
        let (spec, tier) = (&self.spec, self.tier);
        // SAFETY: forwarded to the caller, in the whole function.
        let failure = unsafe { read_buckets(&mut self.buckets, spec, columns, rows, tier) }?;
        if let Some(error) = failure {
            self.failure.clear();
            unsafe { self.failure.push(error) }?;
            return Ok(Progress::Failed);
        }
        let Some(lines) = &mut self.grid else {
            return Ok(Progress::Evaluate);
        };
        self.is_broken = true;
        let buckets: &[i64] = self.buckets.vector().values()?;
        lines.open(&mut self.open, rows)?;
        if self.data.keys.is_empty() {
            lines.is_joined = [buckets.first() == lines.buckets(&self.open, 1).first()];
        }
        let is_complete = !spec.has_ways && lines.buckets(&self.open, rows) == buckets;
        if is_complete {
            // the last row is the only one that a bucket still reads
            lines.closed += rows;
            unsafe { self.take(columns, rows - 1..rows) }?;
            self.pass(1)?;
            columns.iter().try_for_each(|&column| batch.add(column))?;
            batch.end(rows, None)?;
            self.is_broken = false;
            return Ok(self.progress());
        }
        unsafe { self.take(columns, 0..rows) }?;
        self.is_broken = false;
        self.next(batch)
    }

    /// Makes the rows `rows` of a batch those of `data`, behind the one that is not written.
    ///
    /// # Safety
    /// As for [`FillStream::push`].
    unsafe fn take(&mut self, columns: &[ColumnDesc], rows: Range<usize>) -> KernelResult<()> {
        let spec = &*self.spec;
        // SAFETY: forwarded to the caller, in the whole function.
        let source = columns_from(columns, rows.start, &mut self.source)?;
        unsafe { spec.read(&mut self.readers, source, rows.len(), self.tier) }?;
        let waiting = self.row..self.data.keys.len();
        let (first, token_before) = (waiting.len(), self.token);
        self.token += waiting.start as i64;
        self.row = 0;
        // the row that waits, and the last one before it, have theirs in the others
        if self.data.texts.arena().taken() > 0 || self.texts_before.arena().taken() > 0 {
            std::mem::swap(&mut self.data.texts, &mut self.texts_before);
        }
        self.data.texts.clear(&mut self.left_texts)?;
        if self.has_failed
            || self
                .readers
                .iter()
                .any(|reader| !reader.errors().is_empty())
        {
            unsafe { self.take_errors(token_before..self.token, first) }?;
        }
        let spec = &*self.spec;
        let buckets = self.buckets.vector().bytes();
        let buckets = buckets.get(rows.start * size_of::<i64>()..);
        unsafe {
            self.data.go_on(
                spec,
                waiting,
                buckets.unwrap_or_default(),
                &self.readers,
                self.has_failed,
                self.token,
            )
        }?;
        let Some(state) = self.state.as_mut().filter(|_| self.has_state) else {
            return Ok(());
        };
        // the line behind the last row leads to the next one
        for (own, end) in line_columns(spec, self.has_failed) {
            let end = spec.carried_at(end, true)?;
            if let Some(column) = state.columns.get_mut(end) {
                column.set_each(self.data.column(spec, own)?, [(0, 0)].into_iter())?;
            }
        }
        Ok(())
    }

    /// Brings the failed cells to the rows of `data`: `first` of them waited, and the last of
    /// those with the tokens `before` may still be read.
    ///
    /// # Safety
    /// The errors of the readers are readable.
    #[cold]
    unsafe fn take_errors(&mut self, before: Range<i64>, first: usize) -> KernelResult<()> {
        if !std::mem::replace(&mut self.has_failed, true) {
            if let Some(state) = &mut self.state {
                state.add_tokens(&self.spec)?;
            }
        }
        std::mem::swap(&mut self.errors, &mut self.errors_before);
        self.errors.clear();
        let allocator = self.source.allocator();
        let known = std::mem::replace(&mut self.failed, FailedCells::new(allocator));
        let (last, own) = (before.start as u64, before.end as u64);
        let readers = (0..).zip(self.readers.iter());
        let read = readers.flat_map(|(field, reader)| {
            let first = own + first as u64;
            let cell =
                move |&error: &CellError| Failed { row: first + error.row as u64, field, error };
            reader.errors().iter().map(cell)
        });
        let waiting = known.of_rows(own..u64::MAX);
        for cell in known.of_rows(last..own) {
            self.failed.push(cell)?;
        }
        for cell in waiting.chain(read) {
            // SAFETY: forwarded to the caller, and the known ones are in `errors_before`.
            unsafe {
                self.failed
                    .keep(&mut self.errors, cell.row, cell.field, cell.error)?;
            }
        }
        self.failed.sort();
        Ok(())
    }

    /// Notes that `rows` more rows of data are written.
    fn pass(&mut self, rows: usize) -> KernelResult<()> {
        if rows > 0 {
            self.row += rows;
            if let Some(state) = &mut self.state {
                let last = [(0, self.row as u32 - 1)];
                state.read(
                    &self.spec,
                    &self.data,
                    self.spec.carried(self.has_failed),
                    last.into_iter(),
                )?;
            }
            self.has_state = true;
        }
        Ok(())
    }

    /// Ends the input. [`FillStream::next`] writes the rest of the output.
    pub fn finish(&mut self) {
        self.is_done = true;
    }

    /// The number of rows of data whose buckets are complete: a way reaches to the row
    /// behind it.
    fn complete_rows(&self) -> usize {
        let is_open = self.spec.has_ways && !self.is_done;
        self.data.keys.len().saturating_sub(is_open as usize)
    }

    /// Whether buckets are left behind the last row of data.
    fn has_tail(&self) -> bool {
        self.is_done && self.grid.as_ref().is_some_and(|lines| lines.has_end)
    }

    fn progress(&self) -> Progress {
        if self
            .grid
            .as_ref()
            .is_none_or(|lines| lines.is_over(&self.open))
        {
            Progress::DoneEarly
        } else if self.has_tail() || self.row < self.complete_rows() {
            Progress::HasOutput
        } else {
            Progress::NeedsInput
        }
    }

    /// Writes the next rows of output to `batch`. [`Progress::NeedsInput`]: the rest needs the
    /// next rows of data, or there is none.
    pub fn next(&mut self, batch: &mut RowBatch) -> KernelResult<Progress> {
        batch.clear();
        let (has_tail, complete) = (self.has_tail(), self.complete_rows());
        let (mut count, mut taken) = (0, 0);
        if let Some(lines) = &mut self.grid {
            let buckets: &[i64] = self.data.base(self.spec.bucket_at())?.values()?;
            let buckets = buckets.get(..complete).unwrap_or_default();
            let avail = self.open.get(lines.closed..).unwrap_or_default();
            let is_covered = !has_tail
                && buckets.last().is_some_and(|&last| {
                    lines.is_ended || avail.last().is_some_and(|&top| top > last)
                });
            if !is_covered {
                let want = if has_tail || !buckets.is_empty() {
                    BATCH_ROWS
                } else {
                    0
                };
                lines.open(&mut self.open, want)?;
            }
            let open = lines.buckets(&self.open, BATCH_ROWS);
            count = match buckets.last() {
                _ if has_tail => open.len(),
                Some(&last) => open.partition_point(|&line| line <= last),
                None => 0,
            };
            if let (0, Some(&next), Some(&bucket)) = (count, open.first(), buckets.get(self.row)) {
                return Err(off_grid(bucket, next));
            }
            if count > 0 {
                let values = Values {
                    spec: &self.spec,
                    constants: &self.constants,
                    state: self.state.as_ref(),
                    data: &self.data,
                    keys: KeyRange { first: 0, len: 1 },
                    is_joined: &lines.is_joined,
                    failed: &self.failed,
                    dictionaries: &self.dictionaries,
                };
                let starts = self.open.get(lines.closed..=lines.closed + count);
                (_, taken) = self.writer.write(
                    &lines.grid,
                    values,
                    self.row,
                    starts.unwrap_or_default(),
                    &[],
                    batch,
                )?;
                lines.closed += count;
                if self.spec.has_texts {
                    if self.data.texts.arena().taken() > 0 {
                        batch.hold_texts(self.data.texts.hold(), 0, 0)?;
                    }
                    if self.texts_before.arena().taken() > 0 {
                        batch.hold_texts(self.texts_before.hold(), 0, 0)?;
                    }
                }
            }
        }
        self.pass(taken)?;
        batch.end(count, None)?;
        Ok(self.progress())
    }
}
