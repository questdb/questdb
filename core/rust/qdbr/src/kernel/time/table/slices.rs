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

//! The rows of a table that one driver reads, a slice of the table at a time.
//!
//! The slice of a SPLICE JOIN is a range of time ([`Slices::begin_range`]).
//!
//! A table on the right of a WINDOW JOIN stays where it is. For a left batch the driver reads
//! the rows whose times lie in one of its windows, and collects them as a right side of its
//! own ([`SliceRows`](crate::kernel::time::window::slice_rows::SliceRows)). The left rows rise in time, so the slices
//! go through the table once. One that begins inside the last one reads as many rows behind
//! its windows as for them, for the batches after it: a row of the table is in about two
//! slices, however long the windows are. To read on three or seven times as far, or for 16,384
//! rows at least, made no difference beyond the noise, with and without a key.
//!
//! Windows with very many rows end a slice before the windows of the whole batch are read. The
//! driver then joins the left rows that have their windows, and begins again with the rest. It does
//! the same with a batch that begins inside a slice and ends behind it: a slice for the whole batch
//! may end a row behind the last one, and read two long windows for it.
//!
//! A filter of the table and the values that the aggregates read are the caller's: it gets the
//! rows of a slice in batches ([`Slices::next`]). A slice has no row that prevails when a
//! window begins, which may lie far before it, see [`Prevailing::InLeft`].

use crate::allocator::{AcVec, QdbAllocator};
use crate::kernel::error::{KernelError, KernelResult};
use crate::kernel::lists::{renew_all, Excess, Renew};
use crate::kernel::progress::Progress;
use crate::kernel::row_store::RowBatch;
use crate::kernel::simd::{dispatch, Tier};
use crate::kernel::sort::run::Loop;
use crate::kernel::time::search::count_through_tiered;
use crate::kernel::time::table::frames::{Frame, FrameRows, Place, Table};
#[cfg(doc)]
use crate::kernel::time::window::frames::Prevailing;
use crate::kernel::BATCH_ROWS;

/// The rows from which on a slice ends before the windows of its batch do, unless the window of
/// the first row has half of them.
const MANY_ROWS: usize = if cfg!(test) { 300 } else { 1 << 18 };

/// The least part of a left batch, as one over this number, that the driver joins with the slice at
/// hand before it reads one for the others. A smaller part costs more as a batch of its own than
/// its rows in the next slice.
const READY_PART: usize = 4;

/// The times from the first one to the last one.
#[derive(Copy, Clone, Debug, PartialEq, Eq)]
struct Span {
    first: i64,
    last: i64,
}

/// Puts spans in order, and joins those that overlap or touch.
fn join_spans(spans: &mut AcVec<Span>) {
    spans.sort_unstable_by_key(|span| span.first);
    let mut count = 0;
    for at in 0..spans.len() {
        let span = spans[at];
        match spans[..count].last_mut() {
            Some(before) if span.first <= before.last.saturating_add(1) => {
                before.last = before.last.max(span.last)
            }
            _ => {
                spans[count] = span;
                count += 1;
            }
        }
    }
    spans.truncate(count);
}

/// The span of windows of which each begins inside the one before it or right behind that, as long
/// windows of rows in time order do.
fn one_span(tier: Tier, from: &[i64], to: &[i64]) -> Option<Span> {
    let (first, next) = from.split_first()?;
    let is_joined = #[inline(always)]
    || {
        let mut is_all = true;
        for ((from, to), next) in from.iter().zip(to).zip(next) {
            is_all &= (from <= next) & (next <= to);
        }
        is_all
    };
    let last = #[inline(always)]
    || {
        let mut max = i64::MIN;
        for &time in to {
            max = max.max(time);
        }
        max
    };
    let is_joined = dispatch(tier, Loop(is_joined));
    let last = dispatch(tier, Loop(last));
    (is_joined && *first < last).then(|| Span { first: first + 1, last })
}

/// Whether each of the spans `inner` lies in one of `outer`, both in order and apart.
fn have_all(outer: &[Span], inner: &[Span]) -> bool {
    let mut outer = outer.iter().peekable();
    inner.iter().all(|span| {
        while outer.next_if(|outer| outer.last < span.first).is_some() {}
        let around = outer.peek();
        around.is_some_and(|outer| outer.first <= span.first && span.last <= outer.last)
    })
}

/// The number of the first windows that lie in the last one of `spans`, or have no row.
fn first_inside(spans: &[Span], from: &[i64], to: &[i64]) -> usize {
    let Some(span) = spans.last() else {
        return 0;
    };
    let is_outside = |(from, to): (&i64, &i64)| {
        from < to && (*from < span.first.saturating_sub(1) || *to > span.last)
    };
    let first = from.iter().zip(to).position(is_outside);
    first.unwrap_or(from.len())
}

/// Representation of the rows queued for the next [`Slices::next`] batch.
#[derive(Copy, Clone, Debug, PartialEq, Eq)]
enum QueuedRows {
    Empty,
    /// Contiguous ascending frame rows `first..first + len` (avoids filling `rows`).
    ContiguousAsc {
        first: u32,
        len: usize,
    },
    /// Contiguous descending frame rows starting at `first` going down for `len` rows.
    ContiguousDesc {
        first: u32,
        len: usize,
    },
    /// General row list stored in `Slices::rows`.
    Listed,
}

/// What one driver reads of the table.
pub struct Slices {
    /// The column of the times in a frame.
    time: u32,
    /// The last time of the window of each left row.
    to: AcVec<i64>,
    /// The left rows that have the rows of their windows once the slice is read.
    ready: usize,
    /// The times of the slice that the driver reads now, and of the one that it read last.
    wanted: AcVec<Span>,
    read: AcVec<Span>,
    is_reading: bool,
    /// The spans of the slice before this one are read, whether the driver is in this one, and
    /// whether it is in the frame and at the row that the one before ended at.
    span: usize,
    is_in_span: bool,
    is_behind_span: bool,
    /// See [`Slices::reads_on`], and once the slice does the end of its windows.
    reads_on: bool,
    windows_end: Option<i64>,
    /// The rows of the slice so far, and how many end it.
    count: usize,
    most: Option<usize>,
    /// Row cap derived from the query memory limit, or `None` when unlimited.
    row_limit: Option<usize>,
    /// Per-call batch size cap in [`Slices::list`] (used to probe unknown variable-width rows)
    /// that does not terminate the slice early in [`Slices::is_full`].
    batch_limit: Option<usize>,
    /// Set by the caller when buffered slice memory reached its share of the query limit.
    memory_full: bool,
    /// Span index and timestamp of the last row emitted into the slice.
    last_emitted: Option<(usize, i64)>,
    frame: Frame,
    /// The frame that the caller has to open, and whether the driver was inside it when the caller
    /// closed it.
    wanted_frame: Option<usize>,
    is_inside: bool,
    /// The row of the open frame that the driver goes on with.
    row: usize,
    /// The rows of the open frame that the caller takes next (used only in [`QueuedRows::Listed`]).
    rows: AcVec<u32>,
    queued: QueuedRows,
    /// Whether the active ascending range slice starts at row 0 to include NULL (`i64::MIN`) rows.
    include_nulls: bool,
    /// Whether the active range slice walks frames and rows in descending timestamp order.
    is_descending: bool,
    /// Whether the descending range slice includes NULL (`i64::MIN`) timestamps after non-NULLs.
    desc_include_nulls: bool,
    /// Whether the descending range slice is in its trailing NULL (`i64::MIN`) pass.
    desc_in_nulls: bool,
    /// Exclusive lower bound and inclusive upper bound of the descending range.
    desc_from: i64,
    desc_to: i64,
    /// Whether the descending scan already located its starting frame via [`Table::find`].
    desc_started: bool,
    /// Current frame index of the descending scan, or `None` once the current pass ends.
    desc_frame: Option<usize>,
    /// Remaining `[desc_lo, desc_hi)` slice in the currently open frame in descending mode.
    desc_lo: usize,
    desc_hi: usize,
    /// Whether `[desc_lo, desc_hi)` has been computed for the open frame.
    desc_in_frame: bool,
    tier: Tier,
}

/// [`Slices::begin`] forgets the rest.
impl Renew for Slices {
    fn renew(&mut self, excess: &mut Excess) {
        self.is_reading = false;
        self.row_limit = None;
        self.batch_limit = None;
        self.memory_full = false;
        self.last_emitted = None;
        self.include_nulls = false;
        self.is_descending = false;
        self.desc_include_nulls = false;
        self.desc_in_nulls = false;
        self.desc_started = false;
        self.desc_frame = None;
        (self.desc_lo, self.desc_hi, self.desc_in_frame) = (0, 0, false);
        self.queued = QueuedRows::Empty;
        let Self { to, wanted, read, frame, rows, .. } = self;
        renew_all(&mut [to, wanted, read, frame, rows], excess);
    }
}

impl Slices {
    /// The slices of a table whose frames have their times in the column `time`.
    pub fn new(time: u32, allocator: &QdbAllocator) -> Self {
        Self {
            time,
            to: AcVec::new_in(allocator.clone()),
            ready: 0,
            wanted: AcVec::new_in(allocator.clone()),
            read: AcVec::new_in(allocator.clone()),
            is_reading: false,
            span: 0,
            is_in_span: false,
            is_behind_span: false,
            reads_on: false,
            windows_end: None,
            count: 0,
            most: None,
            row_limit: None,
            batch_limit: None,
            memory_full: false,
            last_emitted: None,
            frame: Frame::new(allocator),
            wanted_frame: None,
            is_inside: false,
            row: 0,
            rows: AcVec::new_in(allocator.clone()),
            queued: QueuedRows::Empty,
            include_nulls: false,
            is_descending: false,
            desc_include_nulls: false,
            desc_in_nulls: false,
            desc_from: i64::MIN,
            desc_to: i64::MIN,
            desc_started: false,
            desc_frame: None,
            desc_lo: 0,
            desc_hi: 0,
            desc_in_frame: false,
            tier: Tier::detect(),
        }
    }

    /// Takes the windows of the `rows` rows of a left batch, or of those before one that failed:
    /// the last time before each, and the last one in it, see
    /// [`Frames::bounds`](crate::kernel::time::window::frames::Frames::bounds). The driver reads the least of the table
    /// when they rise in time. Returns whether the batch needs a new slice. `has_all_keys` tells
    /// whether the slice at hand has the rows of any key.
    pub fn begin(
        &mut self,
        (from, to): (&[i64], &[i64]),
        rows: usize,
        has_all_keys: bool,
    ) -> KernelResult<bool> {
        self.include_nulls = false;
        self.is_descending = false;
        self.desc_include_nulls = false;
        self.desc_in_nulls = false;
        self.desc_started = false;
        self.desc_frame = None;
        (self.desc_lo, self.desc_hi, self.desc_in_frame) = (0, 0, false);
        self.to.clear();
        self.to.extend_from_slice(to)?;
        self.ready = rows;
        self.wanted.clear();
        if let Some(span) = one_span(self.tier, from, to) {
            self.wanted.push(span)?;
        } else {
            let windows = from.iter().zip(to).filter(|(from, to)| from < to);
            let spans = windows.map(|(&from, &to)| Span { first: from + 1, last: to });
            self.wanted.extend(spans)?;
            join_spans(&mut self.wanted);
        }
        let at_hand = if has_all_keys { &self.read[..] } else { &[] };
        self.is_reading = !have_all(at_hand, &self.wanted);
        if self.is_reading {
            let ready = first_inside(at_hand, from, to);
            if ready * READY_PART >= rows {
                (self.is_reading, self.ready) = (false, ready);
                return Ok(false);
            }
            let ends = self.wanted.first().zip(self.read.last());
            self.reads_on = ends.is_some_and(|(first, last)| first.first <= last.last);
            (self.span, self.is_in_span, self.is_behind_span) = (0, false, false);
            (self.windows_end, self.count, self.most) = (None, 0, None);
            (
                self.row_limit,
                self.batch_limit,
                self.memory_full,
                self.last_emitted,
            ) = (None, None, false, None);
            (self.wanted_frame, self.is_inside) = (None, false);
        }
        Ok(self.is_reading)
    }

    /// Takes a range of time, from behind `from` up to `to`, whose rows are the next slice.
    pub fn begin_range(&mut self, from: i64, to: i64) -> KernelResult<()> {
        self.begin_range_asc(from, to, false)
    }

    /// Takes an ascending range of time `(from_exclusive, to_inclusive]`, optionally including
    /// leading NULL (`i64::MIN`) timestamps when `include_nulls` is true.
    pub fn begin_range_asc(
        &mut self,
        from_exclusive: i64,
        to_inclusive: i64,
        include_nulls: bool,
    ) -> KernelResult<()> {
        if !include_nulls {
            self.read.clear();
            self.begin((&[from_exclusive], &[to_inclusive]), 1, false)?;
            self.reads_on = false;
            return Ok(());
        }
        self.is_descending = false;
        self.desc_include_nulls = false;
        self.desc_in_nulls = false;
        self.desc_started = false;
        self.desc_frame = None;
        (self.desc_lo, self.desc_hi, self.desc_in_frame) = (0, 0, false);
        self.to.clear();
        self.to.push(to_inclusive)?;
        self.ready = 1;
        self.wanted.clear();
        self.read.clear();
        self.include_nulls = true;
        if from_exclusive == i64::MIN {
            self.wanted
                .push(Span { first: i64::MIN, last: to_inclusive })?;
        } else {
            self.wanted.push(Span { first: i64::MIN, last: i64::MIN })?;
            if from_exclusive < to_inclusive {
                self.wanted
                    .push(Span { first: from_exclusive + 1, last: to_inclusive })?;
            }
        }
        self.is_reading = true;
        self.reads_on = false;
        (self.span, self.is_in_span, self.is_behind_span) = (0, false, false);
        (self.windows_end, self.count, self.most) = (None, 0, None);
        (
            self.row_limit,
            self.batch_limit,
            self.memory_full,
            self.last_emitted,
        ) = (None, None, false, None);
        (self.wanted_frame, self.is_inside) = (None, false);
        Ok(())
    }

    /// Takes a descending range of time `(from_exclusive, to_inclusive]`, emitting rows in
    /// strictly descending table order and optionally emitting NULL (`i64::MIN`) timestamps last
    /// when `include_nulls` is true.
    pub fn begin_range_desc(
        &mut self,
        from_exclusive: i64,
        to_inclusive: i64,
        include_nulls: bool,
    ) -> KernelResult<()> {
        self.to.clear();
        self.ready = 1;
        self.wanted.clear();
        self.read.clear();
        self.reads_on = false;
        (self.span, self.is_in_span, self.is_behind_span) = (0, false, false);
        (self.windows_end, self.count, self.most) = (None, 0, None);
        (
            self.row_limit,
            self.batch_limit,
            self.memory_full,
            self.last_emitted,
        ) = (None, None, false, None);
        (self.wanted_frame, self.is_inside) = (None, false);
        self.include_nulls = false;
        self.is_descending = true;
        self.desc_from = from_exclusive;
        self.desc_to = to_inclusive;
        self.desc_started = false;
        self.desc_frame = None;
        (self.desc_lo, self.desc_hi, self.desc_in_frame) = (0, 0, false);

        if from_exclusive < to_inclusive {
            self.desc_include_nulls = include_nulls;
            self.desc_in_nulls = false;
            self.is_reading = true;
        } else if include_nulls {
            self.desc_include_nulls = true;
            self.desc_in_nulls = true;
            self.is_reading = true;
        } else {
            self.desc_include_nulls = false;
            self.desc_in_nulls = false;
            self.is_reading = false;
        }
        Ok(())
    }

    /// Whether the slice reads on behind the windows of its batch, for those of later ones.
    pub fn reads_on(&self) -> bool {
        self.reads_on
    }

    /// Caps the slice row count (and per-call batch size when smaller than [`BATCH_ROWS`]) so
    /// buffered slice rows stay within the query memory limit.
    pub fn set_row_limit(&mut self, limit: Option<usize>) {
        self.row_limit = limit;
        if let (Some(most), Some(limit)) = (&mut self.most, limit) {
            *most = (*most).min(limit);
        }
    }

    /// Caps the per-call batch size in [`Slices::list`] without terminating the slice early in
    /// [`Slices::is_full`].
    pub fn set_batch_limit(&mut self, limit: Option<usize>) {
        self.batch_limit = limit;
    }

    /// Tells the slice that buffered rows reached their share of the query memory limit, so it
    /// stops as soon as the first left row's window is complete.
    pub fn mark_full(&mut self) {
        self.memory_full = true;
        self.most = Some(self.count);
    }

    #[cfg(test)]
    pub(crate) fn is_memory_full(&self) -> bool {
        self.memory_full
    }

    #[cfg(test)]
    pub(crate) fn row_limit(&self) -> Option<usize> {
        self.row_limit
    }

    #[cfg(test)]
    pub(crate) fn batch_limit(&self) -> Option<usize> {
        self.batch_limit
    }

    #[cfg(test)]
    pub(crate) fn read_spans_valid(&self) -> bool {
        self.read.iter().all(|span| span.first <= span.last)
    }

    /// Goes on with the slice. It returns [`Progress::NeedsInput`] until the caller opens the
    /// frame [`Slices::wanted`], and [`Progress::HasOutput`] with rows of the slice in `batch`, which
    /// has the columns of the frame: they come behind those of the calls before, and the first
    /// ones take the place of the slice at hand. [`Progress::DoneEarly`] says that the slice at
    /// hand has the rows of [`Slices::ready`] windows.
    ///
    /// # Safety
    /// The memory of the open frame is still readable.
    pub unsafe fn next(&mut self, table: &Table, batch: &mut RowBatch) -> KernelResult<Progress> {
        batch.clear();
        self.rows.clear();
        self.queued = QueuedRows::Empty;
        if !self.is_reading {
            return Ok(Progress::DoneEarly);
        }
        if self.memory_full {
            if self.is_descending {
                self.is_reading = false;
                return Ok(Progress::DoneEarly);
            }
            if let Some((span, last)) = self
                .last_emitted
                .filter(|&(_, last)| !self.needs_first(last))
            {
                self.span = span;
                self.end_before(last);
                self.is_reading = false;
                std::mem::swap(&mut self.wanted, &mut self.read);
                return Ok(Progress::DoneEarly);
            }
        }
        if self.wanted_frame.is_some() {
            return Ok(Progress::NeedsInput);
        }
        // SAFETY: forwarded to the caller, here and below.
        let next = if self.is_descending {
            unsafe { self.list_desc(table) }?
        } else {
            unsafe { self.list(table) }?
        };
        if next.is_none() {
            self.is_reading = false;
            if !self.is_descending {
                std::mem::swap(&mut self.wanted, &mut self.read);
            }
        }
        if self.queued_len() > 0 {
            unsafe { self.put(batch) }?;
            return Ok(Progress::HasOutput);
        }
        let Some(frame) = next else {
            return Ok(Progress::DoneEarly);
        };
        self.frame.close();
        self.wanted_frame = Some(frame);
        Ok(Progress::NeedsInput)
    }

    /// The frame that [`Progress::NeedsInput`] asks for.
    pub fn wanted(&self) -> usize {
        self.wanted_frame.unwrap_or(0)
    }

    /// Opens the frame [`Slices::wanted`].
    ///
    /// # Safety
    /// As for [`Frame::open`], until the driver wants another frame or the caller closes it.
    pub unsafe fn open_frame(&mut self, table: &Table, frame: FrameRows) -> KernelResult<()> {
        let Some(number) = self.wanted_frame else {
            return Err(KernelError::invalid("no slice needs a frame"));
        };
        if self.is_inside && self.is_descending && self.desc_in_frame && self.desc_hi > frame.rows {
            return Err(KernelError::invalid(
                "reopened frame has fewer rows than descending slice",
            ));
        }
        if self.is_inside && !self.is_descending && self.row > frame.rows {
            return Err(KernelError::invalid(
                "reopened frame has fewer rows than slice position",
            ));
        }
        // SAFETY: forwarded to the caller.
        unsafe { self.frame.open(table, number, self.time, frame) }?;
        self.wanted_frame = None;
        if !std::mem::take(&mut self.is_inside) {
            (self.row, self.is_behind_span) = (0, false);
            self.desc_in_frame = false;
        }
        Ok(())
    }

    /// Closes the open frame, which the caller may do between two calls. A slice that goes on in it
    /// wants it again.
    pub fn close_frame(&mut self) {
        if self.is_reading
            && self.wanted_frame.is_none()
            && (!self.is_descending || self.desc_in_frame)
        {
            self.wanted_frame = self.frame.number();
            self.is_inside = self.wanted_frame.is_some();
        }
        self.frame.close();
    }

    /// The first left rows, which have the rows of their windows.
    pub fn ready(&self) -> usize {
        self.ready
    }

    /// Lists the next rows of the slice that the open frame has, at most a batch. Returns the
    /// frame that has the ones behind them, or `None` at the end of the slice.
    ///
    /// # Safety
    /// As for [`Slices::next`].
    unsafe fn list(&mut self, table: &Table) -> KernelResult<Option<usize>> {
        loop {
            let Some(&span) = self.wanted.get(self.span) else {
                if self.read_on() {
                    continue;
                }
                return Ok(None);
            };
            // SAFETY: forwarded to the caller.
            let times = unsafe { self.frame.times() };
            if !self.is_in_span {
                if self.include_nulls && self.span == 0 {
                    let mut frame = 0;
                    while frame < table.frames() && table.is_empty(frame) {
                        frame += 1;
                    }
                    if frame >= table.frames() {
                        self.extend_to_end();
                        self.span += 1;
                        (self.is_in_span, self.is_behind_span) = (false, false);
                        continue;
                    }
                    if table.time_before(frame) > span.last {
                        self.span += 1;
                        (self.is_in_span, self.is_behind_span) = (false, false);
                        continue;
                    }
                    if self.frame.number() != Some(frame) {
                        return Ok(Some(frame));
                    }
                    self.row = 0;
                    self.is_in_span = true;
                } else {
                    let before = span.first.saturating_sub(1);
                    let has_first = times.last().is_some_and(|&time| time > before);
                    if !self.is_behind_span || !has_first {
                        let mut frame = match table.find(before) {
                            Place::Ask(frame) => return Ok(Some(frame)),
                            Place::Frame(frame) => frame,
                            Place::Nowhere if table.frames() == 0 => {
                                self.extend_to_end();
                                return Ok(None);
                            }
                            Place::Nowhere => 0,
                        };
                        while frame < table.frames()
                            && (table.is_empty(frame) || table.time_after(frame) <= before)
                        {
                            frame += 1;
                        }
                        if frame >= table.frames() {
                            self.extend_to_end();
                            self.span += 1;
                            (self.is_in_span, self.is_behind_span) = (false, false);
                            continue;
                        }
                        if table.time_before(frame) > span.last {
                            self.span += 1;
                            (self.is_in_span, self.is_behind_span) = (false, false);
                            continue;
                        }
                        if self.frame.number() != Some(frame) {
                            return Ok(Some(frame));
                        }
                        self.row = 0;
                    }
                    self.row += count_through_tiered(self.tier, &times[self.row..], before, 0);
                    self.is_in_span = true;
                }
            }
            let mut batch_cap = match self.row_limit {
                None => BATCH_ROWS,
                Some(limit) if self.memory_full => limit.min(64).clamp(1, BATCH_ROWS),
                Some(limit) => limit.saturating_sub(self.count).clamp(1, BATCH_ROWS),
            };
            if let Some(limit) = self.batch_limit {
                batch_cap = batch_cap.min(limit.clamp(1, BATCH_ROWS));
            }
            let left = &times[self.row..];
            let left = &left[..left.len().min(batch_cap.saturating_sub(self.queued_len()))];
            let end = if self.memory_full && self.windows_end.is_none() {
                span.last.min(self.to.first().copied().unwrap_or(span.last))
            } else {
                span.last
            };
            let count = count_through_tiered(self.tier, left, end, 0);
            let last = left[..count].last().copied();
            let next_after = (end < span.last && count < left.len()).then(|| left[count]);
            if let Some(last) = last {
                self.last_emitted = Some((self.span, last));
            }
            let is_at_end = self.row + count == times.len();
            let first = self.row as u32;
            self.push_asc_rows(first, count)?;
            self.row += count;
            self.count += count;
            if let Some(last) = last.filter(|&last| self.is_full(last)) {
                self.end_before(last);
                return Ok(None);
            }
            if let Some(next_after) = next_after {
                // `next_after` is the first row strictly after `end` (`to[0]`); stop before it
                // without pulling unneeded rows past the first window's end.
                self.end_before(next_after);
                return Ok(None);
            }
            if self.queued_len() >= batch_cap {
                return Ok(self.frame.number());
            }
            if is_at_end {
                let mut next = self.frame.number().map_or(0, |frame| frame + 1);
                while next < table.frames() && table.is_empty(next) {
                    next += 1;
                }
                if next >= table.frames() {
                    self.extend_to_end();
                } else if table.time_before(next) <= end {
                    return Ok(Some(next));
                } else if end < span.last {
                    self.end_before(table.time_before(next));
                    return Ok(None);
                }
            }
            self.span += 1;
            (self.is_in_span, self.is_behind_span) = (false, true);
        }
    }

    /// Lists the next rows of a descending range slice in reverse table order, at most a batch.
    ///
    /// # Safety
    /// As for [`Slices::next`].
    unsafe fn list_desc(&mut self, table: &Table) -> KernelResult<Option<usize>> {
        loop {
            if self.memory_full {
                return Ok(None);
            }
            if let Some(limit) = self.row_limit {
                if self.count >= limit {
                    return Ok(None);
                }
            }

            if !self.desc_started {
                if table.frames() == 0 {
                    return Ok(None);
                }
                let upper = if self.desc_in_nulls {
                    i64::MIN
                } else {
                    self.desc_to
                };
                let found = match table.find(upper) {
                    Place::Ask(frame) => return Ok(Some(frame)),
                    Place::Frame(frame) => Some(frame),
                    Place::Nowhere => None,
                };
                self.desc_started = true;
                self.desc_in_frame = false;
                if let Some(frame) = found {
                    self.desc_frame = Some(frame);
                } else {
                    return Ok(None);
                }
            }

            let Some(mut frame) = self.desc_frame else {
                if !self.desc_in_nulls && self.desc_include_nulls && self.desc_from > i64::MIN {
                    self.desc_in_nulls = true;
                    self.desc_started = false;
                    self.desc_in_frame = false;
                    continue;
                }
                return Ok(None);
            };

            let include_nulls_here =
                self.desc_in_nulls || (self.desc_include_nulls && self.desc_from == i64::MIN);
            let upper = if self.desc_in_nulls {
                i64::MIN
            } else {
                self.desc_to
            };

            if !self.desc_in_frame {
                loop {
                    if !table.is_empty(frame) {
                        if !include_nulls_here && table.time_after(frame) <= self.desc_from {
                            self.desc_frame = None;
                            break;
                        }
                        if table.time_before(frame) <= upper {
                            self.desc_frame = Some(frame);
                            break;
                        }
                    }
                    if frame == 0 {
                        self.desc_frame = None;
                        break;
                    }
                    frame -= 1;
                }
                let Some(frame) = self.desc_frame else {
                    continue;
                };
                if self.frame.number() != Some(frame) {
                    return Ok(Some(frame));
                }
                // SAFETY: forwarded to the caller.
                let times = unsafe { self.frame.times() };
                let hi = count_through_tiered(self.tier, times, upper, times.len());
                let lo = if include_nulls_here {
                    0
                } else {
                    count_through_tiered(self.tier, &times[..hi], self.desc_from, 0)
                };
                if lo >= hi {
                    if !include_nulls_here && lo > 0 {
                        self.desc_frame = None;
                    } else {
                        self.desc_frame = frame.checked_sub(1);
                    }
                    continue;
                }
                self.desc_lo = lo;
                self.desc_hi = hi;
                self.desc_in_frame = true;
            } else if self.frame.number() != Some(frame) {
                return Ok(Some(frame));
            }

            let mut batch_cap = match self.row_limit {
                None => BATCH_ROWS,
                Some(limit) => limit.saturating_sub(self.count).clamp(1, BATCH_ROWS),
            };
            if let Some(limit) = self.batch_limit {
                batch_cap = batch_cap.min(limit.clamp(1, BATCH_ROWS));
            }
            let avail = self.desc_hi - self.desc_lo;
            let room = batch_cap.saturating_sub(self.queued_len());
            let take = avail.min(room);
            let new_hi = self.desc_hi - take;
            if take > 0 {
                self.push_desc_rows((self.desc_hi - 1) as u32, take)?;
            }
            self.desc_hi = new_hi;
            self.count += take;

            if self.desc_hi == self.desc_lo {
                self.desc_in_frame = false;
                if !include_nulls_here && self.desc_lo > 0 {
                    self.desc_frame = None;
                } else {
                    self.desc_frame = frame.checked_sub(1);
                }
            }

            if self.queued_len() > 0 {
                let has_more = self.desc_in_frame
                    || self.desc_frame.is_some()
                    || (!self.desc_in_nulls
                        && self.desc_include_nulls
                        && self.desc_from > i64::MIN);
                if !has_more || self.row_limit.is_some_and(|limit| self.count >= limit) {
                    return Ok(None);
                }
                return Ok(self.frame.number());
            }
        }
    }

    /// Extends the last span through [`i64::MAX`] when no row of the table lies behind it, so
    /// later batches past the end of the table reuse the slice without reading frames again.
    fn extend_to_end(&mut self) {
        if self.windows_end.is_none() && self.span + 1 >= self.wanted.len() {
            if let Some(span) = self.wanted.last_mut() {
                span.last = i64::MAX;
            }
        }
    }

    /// Lets the slice go on behind its windows, once, if it [reads on](Slices::reads_on).
    fn read_on(&mut self) -> bool {
        if !self.reads_on || self.memory_full || self.windows_end.is_some() || self.count == 0 {
            return false;
        }
        let Some(span) = self.wanted.last_mut().filter(|span| span.last < i64::MAX) else {
            return false;
        };
        let mut most = self.count + self.count.max(BATCH_ROWS);
        if let Some(limit) = self.row_limit {
            most = most.min(limit);
            if most <= self.count {
                return false;
            }
        }
        self.windows_end = Some(span.last);
        span.last = i64::MAX;
        self.most = Some(most);
        (self.span, self.is_in_span) = (self.span - 1, true);
        true
    }

    fn needs_first(&self, time: i64) -> bool {
        self.windows_end.is_none() && self.to.first().is_some_and(|&to| time <= to)
    }

    /// Whether the slice ends with the rows before `time`, that of its last one.
    fn is_full(&mut self, time: i64) -> bool {
        if self.needs_first(time) {
            return false;
        }
        if self.memory_full {
            return true;
        }
        if let Some(limit) = self.row_limit {
            let cap = limit.min(MANY_ROWS);
            let most = *self.most.get_or_insert(cap);
            return self.count >= most.min(cap);
        }
        let most = self.most.get_or_insert(MANY_ROWS.max(2 * self.count));
        self.count >= *most
    }

    /// Ends the slice with the rows before `time`: more rows of this time may follow.
    fn end_before(&mut self, time: i64) {
        self.wanted.truncate(self.span + 1);
        if let Some(span) = self.wanted.last_mut() {
            let before = time.saturating_sub(1);
            let last = self.windows_end.map_or(before, |end| end.max(before));
            if last < span.first {
                let len = self.wanted.len() - 1;
                self.wanted.truncate(len);
            } else {
                span.last = last;
            }
        }
        if self.windows_end.is_none() {
            self.ready = self.to.iter().take_while(|&&to| to < time).count();
        }
    }

    #[inline(always)]
    fn queued_len(&self) -> usize {
        match self.queued {
            QueuedRows::Empty => 0,
            QueuedRows::ContiguousAsc { len, .. } | QueuedRows::ContiguousDesc { len, .. } => len,
            QueuedRows::Listed => self.rows.len(),
        }
    }

    fn push_asc_rows(&mut self, first: u32, count: usize) -> KernelResult<()> {
        if count == 0 {
            return Ok(());
        }
        match self.queued {
            QueuedRows::Empty => {
                self.queued = QueuedRows::ContiguousAsc { first, len: count };
                return Ok(());
            }
            QueuedRows::ContiguousAsc { first: prev_first, len }
                if prev_first as usize + len == first as usize =>
            {
                self.queued = QueuedRows::ContiguousAsc { first: prev_first, len: len + count };
                return Ok(());
            }
            QueuedRows::ContiguousAsc { first: prev_first, len } => {
                append_asc_rows(&mut self.rows, prev_first, len)?;
                self.queued = QueuedRows::Listed;
            }
            QueuedRows::ContiguousDesc { first: prev_first, len } => {
                append_desc_rows(&mut self.rows, prev_first, len)?;
                self.queued = QueuedRows::Listed;
            }
            QueuedRows::Listed => {}
        }
        append_asc_rows(&mut self.rows, first, count)
    }

    fn push_desc_rows(&mut self, first: u32, count: usize) -> KernelResult<()> {
        if count == 0 {
            return Ok(());
        }
        if self.queued == QueuedRows::Empty
            && self.frame.columns().iter().all(|column| column.index == 0)
        {
            self.queued = QueuedRows::ContiguousDesc { first, len: count };
            return Ok(());
        }
        if let QueuedRows::ContiguousDesc { first: prev_first, len } = self.queued {
            append_desc_rows(&mut self.rows, prev_first, len)?;
            self.queued = QueuedRows::Listed;
        } else if let QueuedRows::ContiguousAsc { first: prev_first, len } = self.queued {
            append_asc_rows(&mut self.rows, prev_first, len)?;
            self.queued = QueuedRows::Listed;
        } else if self.queued == QueuedRows::Empty {
            self.queued = QueuedRows::Listed;
        }
        append_desc_rows(&mut self.rows, first, count)
    }

    /// Writes the listed rows to `batch`, with the columns of the frame.
    ///
    /// # Safety
    /// As for [`Slices::next`].
    unsafe fn put(&self, batch: &mut RowBatch) -> KernelResult<()> {
        match self.queued {
            QueuedRows::Empty => batch.end(0, None),
            QueuedRows::ContiguousAsc { first, len } => {
                for column in 0..self.frame.columns().len() {
                    batch.add(self.frame.column_from(column as u32, first as usize)?)?;
                }
                batch.end(len, None)
            }
            QueuedRows::ContiguousDesc { first, len } => {
                for column in 0..self.frame.columns().len() {
                    batch.add(
                        self.frame
                            .column_reverse_from(column as u32, first as usize)?,
                    )?;
                }
                batch.end(len, None)
            }
            QueuedRows::Listed => {
                let len = self.rows.len();
                // SAFETY: the rows are those of the frame, and stay until the next call.
                unsafe {
                    batch.borrow_rows(&self.rows);
                    for column in self.frame.columns() {
                        batch.select(column)?;
                    }
                }
                batch.end(len, None)
            }
        }
    }
}

fn append_asc_rows(rows: &mut AcVec<u32>, first: u32, count: usize) -> KernelResult<()> {
    let old = rows.len();
    rows.resize(old + count, 0)?;
    for (i, dst) in rows[old..].iter_mut().enumerate() {
        *dst = first + i as u32;
    }
    Ok(())
}

fn append_desc_rows(rows: &mut AcVec<u32>, first: u32, count: usize) -> KernelResult<()> {
    let old = rows.len();
    rows.resize(old + count, 0)?;
    for (i, dst) in rows[old..].iter_mut().enumerate() {
        *dst = first - i as u32;
    }
    Ok(())
}
