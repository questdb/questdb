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

//! The rows of a table in time order, in the frames of its scan. The caller opens a frame
//! when a search asks for it.
//!
//! A table may have many partitions that no search needs, and to open one takes time. So the
//! caller describes a frame by what it knows without the rows: a time that no row is before,
//! such as the start of the partition, and the most rows that the frame can have. The first
//! driver that opens a frame tells the others the time of its first row.

use crate::allocator::{AcVec, QdbAllocator};
use crate::kernel::boundary::assert_layout;
use crate::kernel::error::{KernelError, KernelResult};
use crate::kernel::expr::input::{layout, ColumnDesc};
use crate::kernel::expr::pieces::{column_from, column_reverse_from};
use crate::kernel::expr::types::SqlType;
use crate::kernel::key_columns::Translator;
use crate::kernel::lists::{renew_all, Excess, Renew};
use crate::kernel::symbol_map::{SymbolMap, SymbolMapDesc};
use crate::kernel::time::table::morsel_slice::MorselCoordinator;
use std::mem::{align_of, size_of};
use std::ops::Range;
use std::slice;
use std::sync::atomic::{AtomicI64, AtomicU8, Ordering};

/// A frame of a table, as the caller describes it.
#[repr(C)]
#[derive(Copy, Clone, Debug)]
pub struct FrameDesc {
    /// A time that no row is before.
    pub first_time: i64,
    /// A time that no row is after, or [`i64::MAX`] when unknown.
    pub last_time: i64,
    /// The most rows that the frame can have.
    pub rows: u64,
    /// Non-zero when `first_time` is the exact time of the frame's first row and the frame has at
    /// least one row (before any table filter).
    pub is_exact: u64,
}

// NativeTimeJoins.java writes or reads it at these places.
assert_layout!(
    FrameDesc,
    32,
    first_time = 0,
    last_time = 8,
    rows = 16,
    is_exact = 24
);

/// What the drivers know of a frame: nothing but its description, or the time of its first
/// row, or that it has no row, or none that passes the filter that they all share.
const UNKNOWN: u8 = 0;
const KNOWN: u8 = 1;
const EMPTY: u8 = 2;

/// Where a table has the last row that is not after a time.
#[derive(Copy, Clone, Debug, PartialEq, Eq)]
pub enum Place {
    /// In this frame.
    Frame(usize),
    /// To tell, a driver has to open this frame.
    Ask(usize),
    Nowhere,
}

/// A table as an execution reads it, which its drivers share. Its rows have places, numbers
/// that rise in time order. A frame has the places of the most rows that it can have.
pub struct Table {
    /// A time that no row of each frame is before, and once the frame is [`KNOWN`] that of its
    /// first row. They never fall from frame to frame, or do so only while a driver that opened
    /// a frame still tells it.
    first_times: AcVec<AtomicI64>,
    /// A time that no row of each frame is after, or [`i64::MAX`] when unknown.
    last_times: AcVec<AtomicI64>,
    states: AcVec<AtomicU8>,
    /// The first place of each frame, and behind them the end of the last one.
    starts: AcVec<u64>,
    /// The symbol map of each key column, `None` for one that is no SYMBOL.
    symbols: AcVec<Option<Translator<SymbolMap>>>,
    /// Multi-driver contiguous morsel-slice coordinator for ASOF / LT joins.
    morsels: MorselCoordinator,
}

impl Renew for Table {
    fn renew(&mut self, excess: &mut Excess) {
        self.clear();
        let Self {
            first_times,
            last_times,
            states,
            starts,
            symbols,
            morsels,
        } = self;
        morsels.renew(excess);
        renew_all(
            &mut [first_times, last_times, states, starts, symbols],
            excess,
        );
    }
}

impl Table {
    /// The table with `frames` in time order, and the symbol map of each key column.
    ///
    /// # Safety
    /// The symbol maps are those of all frames, and last as long as the table.
    pub unsafe fn new(
        frames: &[FrameDesc],
        symbols: &[SymbolMapDesc],
        allocator: &QdbAllocator,
    ) -> KernelResult<Self> {
        let mut table = Self {
            first_times: AcVec::with_capacity_in(frames.len(), allocator.clone())?,
            last_times: AcVec::with_capacity_in(frames.len(), allocator.clone())?,
            states: AcVec::with_capacity_in(frames.len(), allocator.clone())?,
            starts: AcVec::with_capacity_in(frames.len() + 1, allocator.clone())?,
            symbols: AcVec::with_capacity_in(symbols.len(), allocator.clone())?,
            morsels: MorselCoordinator::new(allocator),
        };
        // SAFETY: forwarded to the caller.
        unsafe { table.reset(frames, symbols) }?;
        Ok(table)
    }

    /// Drops frame metadata and symbol map pointers while keeping vector capacities.
    pub fn clear(&mut self) {
        self.first_times.clear();
        self.last_times.clear();
        self.states.clear();
        self.starts.clear();
        self.symbols.clear();
        self.morsels.reset();
    }

    /// Repopulates `self` for a new execution's `frames` and `symbols`, reusing vector capacities.
    ///
    /// # Safety
    /// As for [`Table::new`]. No other thread reads the table during this call.
    pub unsafe fn reset(
        &mut self,
        frames: &[FrameDesc],
        symbols: &[SymbolMapDesc],
    ) -> KernelResult<()> {
        self.clear();
        let allocator = self.starts.allocator().clone();
        self.first_times.reserve(frames.len())?;
        self.last_times.reserve(frames.len())?;
        self.states.reserve(frames.len())?;
        self.starts.reserve(frames.len() + 1)?;
        self.symbols.reserve(symbols.len())?;
        let (mut rows, mut first_time) = (0, i64::MIN);
        for frame in frames {
            // no row is before those of the frames before it
            let is_exact = frame.is_exact != 0 && frame.rows > 0 && frame.first_time >= first_time;
            first_time = frame.first_time.max(first_time);
            let last_time = if frame.last_time >= first_time {
                frame.last_time
            } else {
                i64::MAX
            };
            self.first_times.push(AtomicI64::new(first_time))?;
            self.last_times.push(AtomicI64::new(last_time))?;
            self.states
                .push(AtomicU8::new(if is_exact { KNOWN } else { UNKNOWN }))?;
            self.starts.push(rows)?;
            rows = rows
                .checked_add(frame.rows)
                .ok_or_else(|| KernelError::invalid("too many rows in table frames"))?;
        }
        self.starts.push(rows)?;
        for desc in symbols {
            // SAFETY: forwarded to the caller.
            let map = unsafe { SymbolMap::at(desc) }?;
            let translator = map.map(|map| Translator::new(map, &allocator));
            self.symbols.push(translator)?;
        }
        Ok(())
    }

    pub fn symbols(&self) -> &[Option<Translator<SymbolMap>>] {
        &self.symbols
    }

    /// A time that no row is before.
    pub fn first_time(&self) -> i64 {
        self.time_before(0)
    }

    /// The number of frames.
    pub fn frames(&self) -> usize {
        self.first_times.len()
    }

    /// A time that no row of the frame `frame` is before, nor one behind it.
    pub fn time_before(&self, frame: usize) -> i64 {
        let time = self.first_times.get(frame);
        time.map_or(i64::MAX, |time| time.load(Ordering::Relaxed))
    }

    /// A time that no row of the frame `frame` is after, or [`i64::MAX`] when unknown.
    pub fn time_after(&self, frame: usize) -> i64 {
        let time = self.last_times.get(frame);
        time.map_or(i64::MIN, |time| time.load(Ordering::Relaxed))
    }

    /// Whether the frame `frame` is known to have no row, or none that passes the table's filter.
    pub fn is_empty(&self, frame: usize) -> bool {
        self.states
            .get(frame)
            .is_some_and(|state| state.load(Ordering::Acquire) == EMPTY)
    }

    /// The first place of a frame.
    pub fn start(&self, frame: usize) -> u64 {
        self.starts.get(frame).copied().unwrap_or(u64::MAX)
    }

    /// Finds the last row that is not after `time`.
    pub fn find(&self, time: i64) -> Place {
        let state = |frame: usize| self.states[frame].load(Ordering::Acquire);
        let least = |frame: usize| self.first_times[frame].load(Ordering::Relaxed);
        // no row from `end` on is through, also while another driver raises the times
        let is_through = |least: &AtomicI64| least.load(Ordering::Relaxed) <= time;
        let end = self.first_times.partition_point(is_through);
        for frame in (0..end).rev() {
            match state(frame) {
                KNOWN if least(frame) <= time => return Place::Frame(frame),
                UNKNOWN => {
                    // the unknown frames of a partition share a time: ask the middle one
                    let shared = least(frame);
                    let alike = (0..=frame)
                        .rev()
                        .take_while(|&at| state(at) != KNOWN && least(at) == shared)
                        .filter(|&at| state(at) == UNKNOWN);
                    let middle = alike.clone().count().saturating_sub(1) / 2;
                    return Place::Ask(alike.clone().nth(middle).unwrap_or(frame));
                }
                _ => {}
            }
        }
        Place::Nowhere
    }

    #[inline(always)]
    pub(crate) fn allocator(&self) -> &QdbAllocator {
        self.starts.allocator()
    }

    #[inline(always)]
    pub(crate) fn morsels(&self) -> &MorselCoordinator {
        &self.morsels
    }

    /// Tells all drivers that the first and last rows of a frame have times `first` and `last`,
    /// or that they need no row of it, even if one of them opened it before: it had no memory to
    /// test the filter.
    fn learn(
        &self,
        frame: usize,
        first: Option<i64>,
        last: Option<i64>,
        _rows: u64,
    ) -> KernelResult<()> {
        match self.states[frame].load(Ordering::Relaxed) {
            EMPTY => return Ok(()),
            KNOWN if first.is_some() => {
                if let Some(time) = first {
                    if time < self.first_times[frame].load(Ordering::Relaxed) {
                        return Err(KernelError::invalid("a frame with a row before its time"));
                    }
                    for least in self.first_times.iter().skip(frame) {
                        if least.fetch_max(time, Ordering::Relaxed) >= time {
                            break;
                        }
                    }
                }
                if let Some(last) = last {
                    if last > self.last_times[frame].load(Ordering::Relaxed) {
                        return Err(KernelError::invalid("a frame with a row after its time"));
                    }
                    self.last_times[frame].fetch_min(last, Ordering::Relaxed);
                }
                return Ok(());
            }
            _ => {}
        }
        if let Some(time) = first {
            if time < self.first_times[frame].load(Ordering::Relaxed) {
                return Err(KernelError::invalid("a frame with a row before its time"));
            }
            for least in self.first_times.iter().skip(frame) {
                if least.fetch_max(time, Ordering::Relaxed) >= time {
                    break;
                }
            }
            if let Some(last) = last {
                if last > self.last_times[frame].load(Ordering::Relaxed) {
                    return Err(KernelError::invalid("a frame with a row after its time"));
                }
                self.last_times[frame].fetch_min(last, Ordering::Relaxed);
            }
        }
        let state = if first.is_some() { KNOWN } else { EMPTY };
        self.states[frame].store(state, Ordering::Release);
        Ok(())
    }

    /// The frame of the row at `place`.
    pub fn frame_of(&self, place: u64) -> usize {
        self.starts
            .partition_point(|&start| start <= place)
            .saturating_sub(1)
    }
}

/// The rows of a frame, as the caller gives them to a search.
#[derive(Copy, Clone, Debug, Default)]
pub struct FrameRows<'a> {
    /// The columns, whose rows lie one after the other. A frame without rows, or none of which
    /// passes the filter, needs none.
    pub columns: &'a [ColumnDesc],
    pub rows: usize,
    /// A byte for each column: one that is not 0 promises that the texts of the column last as
    /// long as the search.
    pub lasting: &'a [u8],
    /// A bit for each row, set for those that may pass the filter of the search, or `None` when
    /// all may.
    pub passing: Option<&'a [u64]>,
    /// Whether these rows do pass, so that nobody has to evaluate the filter.
    pub is_decided: bool,
}

/// The frame that a search has open.
pub struct Frame {
    number: Option<usize>,
    columns: AcVec<ColumnDesc>,
    /// See [`FrameRows::lasting`].
    lasting: AcVec<u8>,
    times: *const i64,
    rows: usize,
    /// See [`FrameRows::passing`]: null for `None`.
    passing: *const u64,
    is_decided: bool,
}

/// The rows of a frame that pass its filter as far as the caller knows, see
/// [`FrameRows::passing`]: all of them for `None`.
#[derive(Copy, Clone, Default)]
pub struct Passing<'a>(Option<&'a [u64]>);

impl Passing<'_> {
    /// The bits of the 64 rows from `row` on.
    #[inline(always)]
    pub fn word(self, row: usize) -> u64 {
        let Some(bits) = self.0 else {
            return u64::MAX;
        };
        let bits_of = |word: usize| bits.get(word).copied().unwrap_or(0);
        let shift = row % 64;
        bits_of(row / 64) >> shift | bits_of(row / 64 + 1) << 1 << (63 - shift)
    }

    /// The last one of `rows` that passes.
    #[inline(always)]
    pub fn last(self, rows: Range<usize>) -> Option<usize> {
        let mut end = rows.end;
        while end > rows.start {
            let start = end.saturating_sub(64).max(rows.start);
            let word = self.word(start) << (64 - (end - start));
            if word != 0 {
                return Some(end - 1 - word.leading_zeros() as usize);
            }
            end = start;
        }
        None
    }

    /// Whether one of `rows` passes.
    pub fn has_any(self, rows: Range<usize>) -> bool {
        let end = rows.end;
        let mut words = rows.step_by(64);
        words.any(|row| self.word(row) << (64 - (end - row).min(64)) != 0)
    }
}

impl Renew for Frame {
    fn renew(&mut self, excess: &mut Excess) {
        self.close();
        renew_all(&mut [&mut self.columns, &mut self.lasting], excess);
    }
}

impl Frame {
    pub fn new(allocator: &QdbAllocator) -> Self {
        Self {
            number: None,
            columns: AcVec::new_in(allocator.clone()),
            lasting: AcVec::new_in(allocator.clone()),
            times: std::ptr::null(),
            rows: 0,
            passing: std::ptr::null(),
            is_decided: false,
        }
    }

    /// Opens the frame `number` of `table`, with the times in the column `time`.
    ///
    /// # Safety
    /// What `frame` points at stays readable until the next call, see
    /// [`input::load`](crate::kernel::expr::input::load).
    pub unsafe fn open(
        &mut self,
        table: &Table,
        number: usize,
        time: u32,
        frame: FrameRows,
    ) -> KernelResult<()> {
        let FrameRows { columns, rows, lasting, passing, is_decided } = frame;
        self.close();
        if number >= table.frames() {
            return Err(KernelError::invalid("a frame outside the table"));
        }
        if rows as u64 > table.start(number + 1).wrapping_sub(table.start(number)) {
            return Err(KernelError::invalid(
                "a frame with more rows than it can have",
            ));
        }
        if passing.is_some_and(|bits| bits.len() < rows.div_ceil(64)) {
            return Err(KernelError::invalid("a frame without a bit for each row"));
        }
        if rows == 0 {
            table.learn(number, None, None, 0)?;
            self.number = Some(number);
            return Ok(());
        }
        let times = columns.get(time as usize).filter(|desc| {
            let is_dense = desc.layout == layout::FIXED
                && desc.error_count == 0
                && desc.data != 0
                && desc.data.is_multiple_of(align_of::<i64>() as u64)
                && SqlType::of(desc.ty).vector_width() == Some(size_of::<i64>())
                && desc.index == 0
                && desc.identity_step == 1
                && desc.identity_start >= 0;
            is_dense
                && (desc.identity_start as u64)
                    .checked_add(rows as u64)
                    .is_some_and(|end| end <= desc.data_size / 8 && end <= (isize::MAX as u64) / 8)
        });
        let times = times.ok_or_else(|| KernelError::invalid("a frame without its times"))?;
        // SAFETY: the descriptor passed layout, error, non-null, alignment, width, and bounds
        // checks above, and the caller guarantees readable memory for the lifetime of the open
        // frame.
        let ptr = unsafe { (times.data as *const i64).add(times.identity_start as usize) };
        let values = unsafe { slice::from_raw_parts(ptr, rows) };
        table.learn(
            number,
            values.first().copied(),
            values.last().copied(),
            rows as u64,
        )?;
        self.columns.clear();
        self.columns.extend_from_slice(columns)?;
        self.lasting.clear();
        self.lasting.extend_from_slice(lasting)?;
        self.times = ptr;
        self.rows = rows;
        self.passing = passing.map_or(std::ptr::null(), <[u64]>::as_ptr);
        self.is_decided = is_decided;
        self.number = Some(number);
        Ok(())
    }

    /// Forgets the frame, whose memory the search does not read any more.
    pub fn close(&mut self) {
        (self.number, self.rows) = (None, 0);
    }

    pub fn number(&self) -> Option<usize> {
        self.number
    }

    pub fn row_count(&self) -> usize {
        self.rows
    }

    pub fn lasting(&self) -> &[u8] {
        &self.lasting
    }

    /// The times of the rows.
    ///
    /// # Safety
    /// The memory of the frame is still readable.
    pub unsafe fn times(&self) -> &[i64] {
        if self.rows == 0 {
            return &[];
        }
        // SAFETY: forwarded to the caller.
        unsafe { slice::from_raw_parts(self.times, self.rows) }
    }

    /// See [`FrameRows::passing`].
    ///
    /// # Safety
    /// As for [`Frame::times`].
    pub unsafe fn passing(&self) -> Passing<'_> {
        // SAFETY: forwarded to the caller, for a slice of at least that many words.
        let bits = (!self.passing.is_null())
            .then(|| unsafe { slice::from_raw_parts(self.passing, self.rows.div_ceil(64)) });
        Passing(bits)
    }

    pub fn is_decided(&self) -> bool {
        self.is_decided
    }

    pub fn columns(&self) -> &[ColumnDesc] {
        &self.columns
    }

    /// The column `column` from the row `first` on.
    pub fn column_from(&self, column: u32, first: usize) -> KernelResult<ColumnDesc> {
        let column = self.columns.get(column as usize);
        let column = column.ok_or_else(|| KernelError::invalid("a frame without a key column"))?;
        column_from(column, first)
    }

    /// The column `column` from the row `first` stepping backward by one row per output row.
    pub fn column_reverse_from(&self, column: u32, first: usize) -> KernelResult<ColumnDesc> {
        let column = self.columns.get(column as usize);
        let column = column.ok_or_else(|| KernelError::invalid("a frame without a key column"))?;
        column_reverse_from(column, first)
    }
}
