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

//! The driver of a WINDOW JOIN: it joins each row of its left batches with the aggregates of
//! its window.
//!
//! With a collected right side the caller hands each left batch over ([`WindowDriver::begin`]) and
//! goes on with it ([`WindowDriver::next`]). With a table the driver first reads the rows of the
//! windows, a slice of the table:
//!
//! 1. [`WindowDriver::begin_slice`] takes the left batch.
//! 2. [`Slices::next`] asks for frames of the table, and returns the rows that the caller filters
//!    and brings to [`WindowDriver::push_slice`].
//! 3. [`WindowDriver::finish_slice`] puts them in order and finds the windows of the first
//!    [ready](Slices::ready) left rows. The caller begins again with the others.

use crate::allocator::{AcVec, QdbAllocator};
use crate::kernel::error::{KernelError, KernelErrorKind, KernelResult};
use crate::kernel::expr::errors::{CellError, CellErrors};
use crate::kernel::expr::input::ColumnDesc;
use crate::kernel::expr::types::SqlType;
use crate::kernel::lists::{renew_all, Excess, Renew};
use crate::kernel::progress::Progress;
use crate::kernel::row_store::RowBatch;
use crate::kernel::time::lookup::{first_error, Lookup};
use crate::kernel::time::positions::Positions;
use crate::kernel::time::side::Side;
use crate::kernel::time::table::frames::Table;
use crate::kernel::time::table::keys::TableKeySpec;
use crate::kernel::time::table::slices::Slices;
use crate::kernel::time::window::blocks::Blocks;
use crate::kernel::time::window::frames::{Frames, Prevailing};
use crate::kernel::time::window::pairs::{Pairs, WindowRows};
use crate::kernel::time::window::prevailing::PrevailingRows;
use crate::kernel::time::window::ranges::{Ranges, RowFailure};
use crate::kernel::time::window::slice_rows::SliceRows;
use crate::kernel::time::window::totals::{Totals, GROWING_ROW_BUDGET};
use crate::kernel::time::window::{Source, WindowSpec};
use crate::kernel::BATCH_ROWS;
use std::ops::Range;
use std::sync::Arc;

/// The left batch of a driver.
pub struct Batch {
    pub columns: AcVec<ColumnDesc>,
    /// The rows that the driver joins: all of them, or those before one that failed.
    pub rows: usize,
    failure: CellErrors,
}

impl Batch {
    /// Ends the batch before `row`, which failed with `error`.
    ///
    /// # Safety
    /// The data of the error is readable.
    pub unsafe fn end_at(&mut self, row: usize, error: CellError) -> KernelResult<()> {
        self.rows = row;
        self.failure.clear();
        // SAFETY: forwarded to the caller.
        unsafe { self.failure.push(error) }
    }
}

/// What is left of a batch after some work on it.
#[derive(Copy, Clone, Debug, PartialEq, Eq)]
pub enum Rest {
    Nothing,
    Some,
    /// Pairs that the caller evaluates.
    Pairs,
}

/// How a driver adds rows to the states of their windows.
enum Adder {
    Ranges(Ranges),
    Pairs(Pairs),
}

/// Where a driver finds the right rows of its left batches.
enum Right {
    /// In a [`Side`], which the caller has.
    Collected(Box<Lookup, QdbAllocator>),
    /// In slices of a table.
    Table(Box<(Slices, SliceRows), QdbAllocator>),
}

impl Right {
    fn left_keys(&self) -> Option<(&[u32], usize)> {
        match self {
            Self::Collected(_) => None,
            Self::Table(table) => Some(table.1.left_keys()),
        }
    }

    /// The right rows, and the aggregates of blocks of them. `side` is there for a collected
    /// right side.
    fn rows<'a>(
        &'a self,
        side: Option<&'a Side>,
    ) -> KernelResult<(Positions<'a>, Option<&'a Blocks>)> {
        match self {
            Self::Collected(_) => {
                let side = side.ok_or_else(no_side)?;
                Ok((side.rows()?.positions()?, side.blocks()?))
            }
            Self::Table(table) => Ok((table.1.positions(), table.1.blocks())),
        }
    }
}

/// The search for the row whose total passed the range of its type, by halves.
struct Overflow {
    error: KernelError,
    /// The rows of the batch that do without it, and rows among which one has it.
    without: usize,
    with: usize,
    /// The rows that the driver tries now.
    tried: usize,
}

/// The state of one driver of the join. Any number of them read one right side.
pub struct WindowDriver {
    spec: Arc<WindowSpec, QdbAllocator>,
    right: Right,
    /// The positions of the rows of the key of each left row, if there is a key.
    keys: AcVec<Range<usize>>,
    frames: Frames,
    /// The rows that prevail, when they are in the left side.
    prevailing: Option<Box<PrevailingRows, QdbAllocator>>,
    adder: Adder,
    totals: Totals,
    batch: Batch,
    /// Whether the driver has rows of the batch to return.
    is_open: bool,
    /// Whether every window of the current batch is guaranteed empty with no prevailing row.
    is_all_empty: bool,
    /// Whether fixed-call prevailing rows have already been folded for the current `is_all_empty` batch.
    has_empty_prevailing_added: bool,
    /// Active master row index when streaming paired growing calls one master row at a time.
    paired_row: usize,
    overflow: Option<Overflow>,
}

/// [`WindowDriver::begin`] and [`WindowDriver::begin_slice`] forget the rest.
impl Renew for WindowDriver {
    fn renew(&mut self, excess: &mut Excess) {
        match &mut self.right {
            Right::Collected(lookup) => lookup.renew(excess),
            Right::Table(table) => {
                let (slices, rows) = &mut **table;
                renew_all(&mut [slices, rows], excess);
            }
        }
        match &mut self.adder {
            Adder::Ranges(ranges) => ranges.renew(excess),
            Adder::Pairs(pairs) => pairs.renew(excess),
        }
        self.is_open = false;
        self.is_all_empty = false;
        self.has_empty_prevailing_added = false;
        self.paired_row = 0;
        self.overflow = None;
        let Self { keys, frames, prevailing, totals, batch, .. } = self;
        let Batch { columns, failure, .. } = batch;
        renew_all(
            &mut [keys, frames, prevailing, totals, columns, failure],
            excess,
        );
    }
}

impl WindowDriver {
    pub fn new(
        spec: Arc<WindowSpec, QdbAllocator>,
        allocator: &QdbAllocator,
    ) -> KernelResult<Self> {
        let prevailing = spec
            .prevailing
            .as_ref()
            .map(|spec| {
                let own = PrevailingRows::new(spec, allocator)?;
                Ok::<_, KernelError>(Box::try_new_in(own, allocator.clone())?)
            })
            .transpose()?;
        Ok(Self {
            right: match &spec.source {
                Source::Collected(right) => {
                    let lookup = Lookup::new(right, None, allocator)?;
                    Right::Collected(Box::try_new_in(lookup, allocator.clone())?)
                }
                Source::Table(slices) => {
                    let rows = SliceRows::with_prefixes(
                        slices,
                        spec.block_size(),
                        spec.prefix_plan(),
                        allocator,
                    )?;
                    let table = (Slices::new(slices.frame_time, allocator), rows);
                    Right::Table(Box::try_new_in(table, allocator.clone())?)
                }
            },
            keys: AcVec::new_in(allocator.clone()),
            frames: Frames::new(&spec.frames, allocator)?,
            prevailing,
            adder: match &spec.pairs {
                Some(pairs) => Adder::Pairs(Pairs::new(&spec, pairs, allocator)?),
                None => Adder::Ranges(Ranges::new(&spec, allocator)?),
            },
            totals: Totals::new(&spec, allocator)?,
            batch: Batch {
                columns: AcVec::new_in(allocator.clone()),
                rows: 0,
                failure: CellErrors::new(allocator.clone()),
            },
            is_open: false,
            is_all_empty: false,
            has_empty_prevailing_added: false,
            paired_row: 0,
            overflow: None,
            spec,
        })
    }

    /// Takes a left batch of at most [`BATCH_ROWS`](crate::kernel::BATCH_ROWS) rows, in any
    /// order, and finds its windows in a collected right side.
    ///
    /// # Safety
    /// The columns describe readable memory, see
    /// [`input::load`](crate::kernel::expr::input::load), until the batch is done and its
    /// output read. The texts and dictionaries of the right side are still there.
    pub unsafe fn begin(
        &mut self,
        side: &Side,
        columns: &[ColumnDesc],
        rows: usize,
    ) -> KernelResult<()> {
        // SAFETY: forwarded to the caller, here and below; the data of an error lies in the batch
        // or in the driver.
        let mut failure = unsafe { self.take(columns, rows) }?;
        let Right::Collected(lookup) = &mut self.right else {
            return Err(no_side());
        };
        if self.spec.source.is_keyed() {
            let right = side.rows()?;
            let failed = unsafe { lookup.begin(&right, columns, rows) }?;
            failure = first_error(failure, failed.as_slice());
            self.keys.clear();
            // SAFETY: the heads are those of the side.
            unsafe { right.positions_of(&lookup.heads()[..rows], &mut self.keys) }?;
        }
        if let Some(error) = failure {
            unsafe { self.batch.end_at(error.row as usize, error) }?;
        }
        unsafe { self.start(Some(side)) }
    }

    /// Takes a left batch, or what is left of one, as [`WindowDriver::begin`] does, whose right
    /// rows lie in `table`. The driver reads the least of the table when the left rows rise in time.
    /// Returns whether it forgot the rows of the last slice.
    ///
    /// # Safety
    /// As for [`WindowDriver::begin`].
    pub unsafe fn begin_slice(
        &mut self,
        table: &Table,
        columns: &[ColumnDesc],
        rows: usize,
    ) -> KernelResult<bool> {
        // SAFETY: as for `begin`.
        let failure = unsafe { self.take(columns, rows) }?;
        let Self { spec, right, frames, totals, .. } = self;
        let (slices, right) = slices_of(right)?;
        let bounds = frames.bounds(failure.map_or(rows, |error| error.row as usize));
        let is_new = slices.begin(bounds, rows, right.is_whole())?;
        let slice_spec = spec.slices()?;
        let is_keyed = spec.source.is_keyed();
        if is_new {
            right.begin(slices.reads_on() || !is_keyed);
            totals.invalidate_sliding(right.blocks().map_or(0, Blocks::id));
            right.constrain_slices(slices, is_keyed);
        } else if can_fast_empty(spec)
            && can_skip_read_left(&slice_spec.keys, columns)
            && right.is_disjoint_from(bounds)
        {
            self.is_all_empty = true;
            if let Some(error) = failure {
                unsafe { self.batch.end_at(error.row as usize, error) }?;
            }
            return Ok(false);
        }
        let failed = unsafe { right.read_left(slice_spec, table, columns, rows) }?;
        if let Some(error) = first_error(failure, failed.as_slice()) {
            unsafe { self.batch.end_at(error.row as usize, error) }?;
        }
        Ok(is_new)
    }

    /// Takes rows of the slice, see [`SliceRows::push`].
    ///
    /// # Safety
    /// As for [`SliceRows::push`].
    pub unsafe fn push_slice(
        &mut self,
        columns: &[ColumnDesc],
        rows: usize,
        lasting: &[u8],
    ) -> KernelResult<()> {
        let slice_spec = self.spec.slices()?;
        let is_keyed = slice_spec.is_keyed();
        let (slices, right) = slices_of(&mut self.right)?;
        // SAFETY: forwarded to the caller.
        unsafe { right.push(slice_spec, columns, rows, lasting) }?;
        right.constrain_slices(slices, is_keyed);
        Ok(())
    }

    /// Brings the rows of the slice in order, once the driver has them all. Returns
    /// [`Progress::NotDone`] while there is more to do, so that the caller can cancel the query,
    /// and [`Progress::DoneEarly`] once the first [ready](Slices::ready) left rows have their
    /// windows, which [`WindowDriver::next`] goes on with.
    ///
    /// # Safety
    /// As for [`WindowDriver::begin`]. The dictionaries have all keys of the slice.
    pub unsafe fn finish_slice(&mut self) -> KernelResult<Progress> {
        let Self { spec, right, keys, batch, .. } = self;
        let (slices, right) = slices_of(right)?;
        let progress = right.finish(spec)?;
        if progress == Progress::NotDone || self.is_open {
            return Ok(progress);
        }
        if slices.ready() <= batch.rows {
            batch.rows = slices.ready();
            batch.failure.clear();
        }
        if !self.is_all_empty && can_fast_empty(spec) && right.is_empty() {
            self.is_all_empty = true;
        }
        if !self.is_all_empty && spec.source.is_keyed() {
            keys.clear();
            keys.extend(right.of_left())?;
        }
        // SAFETY: forwarded to the caller.
        unsafe { self.start(None) }?;
        if self.is_all_empty {
            return Ok(Progress::DoneEarly);
        }
        let windows = self.frames.windows().get(..self.batch.rows);
        let (_, right) = slices_of(&mut self.right)?;
        let has_more = right.begin_blocks(&self.spec, windows.unwrap_or_default())?;
        Ok(if has_more {
            Progress::NotDone
        } else {
            Progress::DoneEarly
        })
    }

    /// The slices that the driver reads.
    pub fn slices(&mut self) -> KernelResult<&mut Slices> {
        slices_of(&mut self.right).map(|(slices, _)| slices)
    }

    /// Read-only view of the slices that the driver reads.
    pub fn slices_ref(&self) -> KernelResult<&Slices> {
        match &self.right {
            Right::Table(table) => Ok(&table.0),
            Right::Collected(_) => Err(KernelError::invalid("a right side without slices")),
        }
    }

    /// Takes a left batch and finds the times that its windows begin and end at. Returns the error
    /// of the first row that has none because a cell failed.
    ///
    /// # Safety
    /// As for [`WindowDriver::begin`].
    unsafe fn take(
        &mut self,
        columns: &[ColumnDesc],
        rows: usize,
    ) -> KernelResult<Option<CellError>> {
        if rows > BATCH_ROWS {
            return Err(KernelError::invalid(format!(
                "window batch has {rows} rows, at most {BATCH_ROWS}"
            )));
        }
        self.batch.columns.clear();
        self.batch.columns.extend_from_slice(columns)?;
        self.batch.rows = rows;
        self.batch.failure.clear();
        self.overflow = None;
        self.is_open = false;
        self.is_all_empty = false;
        // SAFETY: forwarded to the caller.
        unsafe { self.frames.read_bounds(&self.spec.frames, columns, rows) }
    }

    /// Finds the windows of the batch.
    ///
    /// # Safety
    /// As for [`WindowDriver::begin`].
    unsafe fn start(&mut self, side: Option<&Side>) -> KernelResult<()> {
        let Self {
            spec,
            right,
            keys,
            frames,
            prevailing,
            adder,
            batch,
            overflow,
            ..
        } = self;
        let (right, _) = right.rows(side)?;
        if !self.is_all_empty && can_fast_empty(spec) && right.times.is_empty() {
            self.is_all_empty = true;
        }
        if self.is_all_empty {
            if let Some(prevailing) = prevailing {
                frames.set_all_open(batch.rows)?;
                // SAFETY: forwarded to the caller; the data of an error lies in the batch.
                unsafe {
                    prevailing.read(&batch.columns, batch.rows, frames.opens())?;
                }
                if prevailing.has_errors() {
                    if let Adder::Ranges(ranges) = adder {
                        frames.set_empty(batch.rows)?;
                        let failure = ranges.first_failure(
                            spec,
                            &right,
                            Some(&**prevailing),
                            frames.windows(),
                        )?;
                        if let Some((row, failure)) = failure {
                            match failure {
                                RowFailure::Cell(error) => unsafe { batch.end_at(row, error) }?,
                                RowFailure::Query(error) => {
                                    batch.rows = row;
                                    batch.failure.clear();
                                    *overflow =
                                        Some(Overflow { error, without: 0, with: row, tried: row });
                                }
                            }
                        }
                    }
                }
            }
        } else {
            let keys = spec.source.is_keyed().then_some(&keys[..]);
            frames.find(&spec.frames, right.times, keys, batch.rows)?;
            // SAFETY: forwarded to the caller; the data of an error lies in the batch or in the
            // right side.
            unsafe {
                if let Some(prevailing) = prevailing {
                    prevailing.read(&batch.columns, batch.rows, frames.opens())?;
                }
                if let Adder::Ranges(ranges) = adder {
                    let (prevailing, windows) = (prevailing.as_deref(), frames.windows());
                    let failure = ranges.first_failure(spec, &right, prevailing, windows)?;
                    if let Some((row, failure)) = failure {
                        match failure {
                            RowFailure::Cell(error) => batch.end_at(row, error)?,
                            RowFailure::Query(error) => {
                                batch.rows = row;
                                batch.failure.clear();
                                *overflow =
                                    Some(Overflow { error, without: 0, with: row, tried: row });
                            }
                        }
                    }
                }
            }
        }
        self.is_open = true;
        self.restart(side)
    }

    /// Begins to add the windows of the batch up.
    fn restart(&mut self, side: Option<&Side>) -> KernelResult<()> {
        self.has_empty_prevailing_added = false;
        self.paired_row = 0;
        if !self.is_all_empty {
            match &mut self.adder {
                Adder::Ranges(ranges) => ranges.restart(),
                Adder::Pairs(pairs) if self.spec.streams_paired_growing() => {
                    pairs.restart_range(0..self.batch.rows.min(1))?;
                }
                Adder::Pairs(pairs) => pairs.restart()?,
            }
        }
        // SAFETY: the caller of `begin` keeps the dictionaries.
        unsafe {
            let (right, blocks) = self.right.rows(side)?;
            let prevailing = self.prevailing.as_deref();
            self.totals
                .begin(&self.spec, &right, blocks, prevailing, self.batch.rows)
        }
    }

    /// Goes on with the left batch. Returns [`Progress::HasOutput`] once, with its rows or
    /// those before one that failed in `output`: the columns of the left side as they are, and
    /// a column per call. [`Progress::NotDone`] says that there is more to do, and
    /// [`Progress::NeedsInput`] or, with the error of a row, [`Progress::Failed`] end the batch.
    /// A total that passes the range of its type is an error, after the rows before it.
    ///
    /// A join of pairs returns [`Progress::Evaluate`] with the columns of
    /// [`PairParts`](crate::kernel::time::window::pairs::PairParts) for them, and goes on after
    /// [`WindowDriver::resolve`].
    ///
    /// `side` is the collected right side that the batch began with.
    ///
    /// # Safety
    /// As for [`WindowDriver::begin`].
    pub unsafe fn next(
        &mut self,
        side: Option<&Side>,
        output: &mut RowBatch,
    ) -> KernelResult<Progress> {
        output.clear();
        if !self.is_open {
            return match self.overflow.take() {
                Some(overflow) => Err(overflow.error),
                None => {
                    let failure = self.batch.failure.records().first();
                    output.end(0, failure)?;
                    let is_failed = failure.is_some();
                    Ok(if is_failed {
                        Progress::Failed
                    } else {
                        Progress::NeedsInput
                    })
                }
            };
        }
        if self.spec.streams_paired_growing() {
            // SAFETY: forwarded to the caller.
            return unsafe { self.next_paired_growing(side, output) };
        }
        let Self {
            spec,
            right,
            frames,
            prevailing,
            adder,
            totals,
            batch,
            ..
        } = self;
        let key_ids = spec.source.is_keyed().then(|| right.left_keys()).flatten();
        let (right, blocks) = right.rows(side)?;
        let rest = if self.is_all_empty {
            if !self.has_empty_prevailing_added {
                self.has_empty_prevailing_added = true;
                let has_prefixes = blocks.is_some_and(|blocks| blocks.prefixes().is_some());
                if let (Adder::Ranges(ranges), Some(prevailing)) = (adder, prevailing.as_deref()) {
                    ranges
                        .add_prevailing(spec, prevailing, batch.rows, has_prefixes, totals)
                        .map(|()| Rest::Nothing)
                } else {
                    Ok(Rest::Nothing)
                }
            } else {
                Ok(Rest::Nothing)
            }
        } else {
            match adder {
                Adder::Ranges(ranges) => {
                    let windows = frames.windows().get(..batch.rows).unwrap_or_default();
                    let prevailing = prevailing.as_deref();
                    ranges.advance(spec, &right, blocks, prevailing, windows, key_ids, totals)
                }
                // SAFETY: forwarded to the caller.
                Adder::Pairs(pairs) => unsafe {
                    let prevailing = prevailing.as_deref().map(PrevailingRows::rows);
                    let windows = WindowRows { right, frames, prevailing };
                    pairs.advance(spec, windows, totals, batch, output)
                },
            }
        };
        match rest {
            Ok(Rest::Some) => Ok(Progress::NotDone),
            Ok(Rest::Pairs) => Ok(Progress::Evaluate),
            Ok(Rest::Nothing) => {
                let rows = self.batch.rows;
                let (right, blocks) = self.right.rows(side)?;
                let prevailing = self.prevailing.as_deref();
                let windows = if self.is_all_empty {
                    &[][..]
                } else {
                    self.frames.windows().get(..rows).unwrap_or_default()
                };
                if self.spec.streams_growing() {
                    match self.totals.advance_growing(
                        &self.spec, &right, blocks, prevailing, windows, rows, output,
                    ) {
                        Ok(Rest::Some) => return Ok(Progress::NotDone),
                        Ok(Rest::Nothing | Rest::Pairs) => {}
                        Err(error) => return self.look_for_overflow(error, side),
                    }
                }
                for column in self.batch.columns.iter() {
                    output.add(*column)?;
                }
                if let Err(error) = self.totals.finish(
                    &self.spec, &right, blocks, prevailing, windows, rows, output,
                ) {
                    return self.look_for_overflow(error, side);
                }
                if self.has_more_without_overflow() {
                    self.restart(side)?;
                    return Ok(Progress::NotDone);
                }
                self.is_open = false;
                if rows == 0 {
                    return Ok(Progress::NotDone);
                }
                output.end(rows, None)?;
                Ok(Progress::HasOutput)
            }
            Err(error) => self.look_for_overflow(error, side),
        }
    }

    /// Drives a paired `WINDOW JOIN` with growing aggregates one master row at a time so only one
    /// row's growing aggregate states live in memory at once.
    ///
    /// # Safety
    /// As for [`WindowDriver::next`].
    unsafe fn next_paired_growing(
        &mut self,
        side: Option<&Side>,
        output: &mut RowBatch,
    ) -> KernelResult<Progress> {
        self.totals
            .ensure_paired_results(&self.spec, self.batch.rows, output)?;
        let mut completed_rows = 0usize;
        while self.paired_row < self.batch.rows {
            let cur_row = self.paired_row;
            let rest = if self.is_all_empty {
                Ok(Rest::Nothing)
            } else {
                let Adder::Pairs(pairs) = &mut self.adder else {
                    return Err(KernelError::invalid("a paired join without pairs"));
                };
                let (right, _) = self.right.rows(side)?;
                let prevailing = self.prevailing.as_deref().map(PrevailingRows::rows);
                let windows = WindowRows { right, frames: &self.frames, prevailing };
                // SAFETY: forwarded to the caller.
                unsafe { pairs.advance(&self.spec, windows, &self.totals, &self.batch, output) }
            };
            match rest {
                Ok(Rest::Pairs) => return Ok(Progress::Evaluate),
                Ok(Rest::Some) => return Ok(Progress::NotDone),
                Ok(Rest::Nothing) => {
                    if let Err(error) =
                        self.totals
                            .finish_paired_row(&self.spec, cur_row, self.batch.rows)
                    {
                        return self.fail_paired_row(cur_row, error, output);
                    }
                    self.paired_row += 1;
                    completed_rows += 1;
                    if self.paired_row < self.batch.rows {
                        self.totals.begin_paired_row(&self.spec, self.paired_row);
                        if !self.is_all_empty {
                            let Adder::Pairs(pairs) = &mut self.adder else {
                                return Err(KernelError::invalid("a paired join without pairs"));
                            };
                            pairs.restart_range(self.paired_row..self.paired_row + 1)?;
                        }
                        if completed_rows >= GROWING_ROW_BUDGET {
                            return Ok(Progress::NotDone);
                        }
                    }
                }
                Err(error) => {
                    self.totals.release_heaps();
                    return self.fail_paired_row(cur_row, error, output);
                }
            }
        }
        self.totals.trim_heaps();
        self.emit_paired_growing(self.batch.rows, output)
    }

    /// Emits rows `0..row` that completed before a query error on paired master row `row` and
    /// defers `error` to the next [`WindowDriver::next`] call. Non-query errors propagate at once.
    #[cold]
    fn fail_paired_row(
        &mut self,
        row: usize,
        error: KernelError,
        output: &mut RowBatch,
    ) -> KernelResult<Progress> {
        if !matches!(error.kind(), KernelErrorKind::Query) {
            return Err(error);
        }
        self.batch.rows = row;
        self.batch.failure.clear();
        self.overflow = Some(Overflow { error, without: row, with: row, tried: row });
        output.clear();
        self.emit_paired_growing(row, output)
    }

    /// Publishes `0..rows` from `totals.growing_results` into `output` and closes the batch.
    fn emit_paired_growing(
        &mut self,
        rows: usize,
        output: &mut RowBatch,
    ) -> KernelResult<Progress> {
        self.totals.truncate_paired_results(&self.spec, rows)?;
        for column in self.batch.columns.iter() {
            output.add(*column)?;
        }
        self.totals.finish_streamed(&self.spec, output)?;
        self.is_open = false;
        if rows == 0 {
            return Ok(Progress::NotDone);
        }
        output.end(rows, None)?;
        Ok(Progress::HasOutput)
    }

    /// Takes what the pairs of [`Progress::Evaluate`] evaluate to: the outputs of
    /// [`PairParts`](crate::kernel::time::window::pairs::PairParts), whose failed cells fail
    /// the rows that read them.
    ///
    /// # Safety
    /// As for [`WindowDriver::next`], and the columns describe readable memory until the
    /// next call for the driver.
    pub unsafe fn resolve(
        &mut self,
        side: Option<&Side>,
        columns: &[ColumnDesc],
    ) -> KernelResult<()> {
        let Self { spec, adder, totals, batch, .. } = self;
        let result = match adder {
            // SAFETY: forwarded to the caller.
            Adder::Pairs(pairs) => unsafe { pairs.resolve(spec, totals, batch, columns) },
            Adder::Ranges(_) => Err(KernelError::invalid("a join without pairs")),
        };
        match result {
            Ok(()) => Ok(()),
            Err(error) if self.spec.streams_paired_growing() => {
                self.totals.release_heaps();
                if !matches!(error.kind(), KernelErrorKind::Query) {
                    return Err(error);
                }
                let row = self.paired_row;
                self.batch.rows = row;
                self.batch.failure.clear();
                self.overflow = Some(Overflow { error, without: row, with: row, tried: row });
                Ok(())
            }
            Err(error) => self.look_for_overflow(error, side).map(|_| ()),
        }
    }

    /// Tries again with fewer rows after `error`, if it tells that some total passed the
    /// range of its type. Any other error is returned.
    #[cold]
    fn look_for_overflow(
        &mut self,
        error: KernelError,
        side: Option<&Side>,
    ) -> KernelResult<Progress> {
        let without = self
            .overflow
            .as_ref()
            .map_or(0, |overflow| overflow.without);
        let with = self.batch.rows;
        if !matches!(error.kind(), KernelErrorKind::Query) || with <= without {
            return Err(error);
        }
        let tried = without + (with - without) / 2;
        self.batch.rows = tried;
        self.overflow = Some(Overflow { error, without, with, tried });
        self.restart(side)?;
        Ok(Progress::NotDone)
    }

    /// Whether [`WindowDriver::look_for_overflow`] has more rows to try, once the rows of the
    /// batch did without one.
    fn has_more_without_overflow(&mut self) -> bool {
        let Some(overflow) = &mut self.overflow else {
            return false;
        };
        if self.batch.rows < overflow.tried {
            // a row before it failed
            self.overflow = None;
            return false;
        }
        overflow.without = overflow.tried;
        overflow.tried += (overflow.with - overflow.without) / 2;
        self.batch.rows = overflow.tried;
        overflow.tried > overflow.without
    }
}

/// Whether an empty-window batch can bypass right-side lookup and window scanning.
fn can_fast_empty(spec: &WindowSpec) -> bool {
    match spec.frames.prevailing() {
        Prevailing::Nowhere => true,
        Prevailing::InLeft => spec.pairs.is_none() && !spec.frames.has_candidates(),
        Prevailing::InSide => false,
    }
}

/// Whether reading left key columns can be skipped without hiding an invalid column or cell error.
fn can_skip_read_left(spec: &TableKeySpec, columns: &[ColumnDesc]) -> bool {
    spec.left().len() == spec.parts().len()
        && spec.left().iter().zip(spec.parts()).all(|(&col, part)| {
            columns.get(col as usize).is_some_and(|desc| {
                desc.errors == 0
                    && (desc.ty == part.ty.code()
                        || (part.ty == SqlType::TIMESTAMP_MICRO
                            && desc.ty == SqlType::TIMESTAMP_NANO.code()))
            })
        })
}

/// The slices of a driver, and their rows.
fn slices_of(right: &mut Right) -> KernelResult<(&mut Slices, &mut SliceRows)> {
    match right {
        Right::Collected(_) => Err(KernelError::invalid("a right side without slices")),
        Right::Table(table) => {
            let (slices, rows) = &mut **table;
            Ok((slices, rows))
        }
    }
}

#[cold]
fn no_side() -> KernelError {
    KernelError::invalid("a join without its right side")
}
