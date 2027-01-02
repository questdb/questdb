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

//! MARKOUT JOIN: each left row with each offset, in the order of the left time plus the
//! offset, then of the left rows, then of the offsets.
//!
//! The left rows come in time order, so the pairs of one offset are in order, too, and the
//! output is a merge of as many runs as there are offsets, which [`merge`] does as it does
//! for a sort. A pair may come out once every left row that goes before it is there: when
//! its time is at most that of the last left row plus the lowest offset.
//!
//! # Tasks
//!
//! One driver keeps the offsets ([`Markout::push_offsets`]) and the left rows
//! ([`Markout::push`]). [`Markout::begin_stage`] then cuts the pairs that may come out into
//! tasks, which any number of drivers run at once, and whose rows follow each other in the
//! order of the tasks. Every so many pairs of an offset are a sample, and the samples in their
//! order cut the pairs into tasks of about the same size, however the offsets lie. A pair is
//! two numbers until a driver reads its rows. The output has a row for each left row and
//! offset, so nearly all of the work is that of the tasks.
//!
//! A sum of a time and an offset that passes the range of a LONG stays at its end.

use crate::allocator::{AcVec, QdbAllocator};
use crate::kernel::error::{KernelError, KernelResult};
use crate::kernel::expr::errors::{CellError, CellErrors};
use crate::kernel::expr::input::ColumnDesc;
use crate::kernel::expr::types::SqlType;
use crate::kernel::lists::{renew_all, Excess, Renew};
use crate::kernel::progress::Progress;
use crate::kernel::row_store::{ColumnReader, RowBatch};
use crate::kernel::simd::{dispatch, Tier};
use crate::kernel::sort::entry::Fixed;
use crate::kernel::sort::merge::{merge, Room};
use crate::kernel::sort::run::Loop;
use crate::kernel::time::clocks::NULL_TIME;
use crate::kernel::time::kept::KeptRows;
use crate::kernel::time::lookup::{first_error, RowTimes};
use crate::kernel::time::SIGN;
use crate::kernel::BATCH_ROWS;
use std::ops::Range;

/// The pairs of a task, about: its entries stay in the caches near the core.
const TASK_PAIRS: usize = if cfg!(test) { 1 << 7 } else { 1 << 14 };
/// The fewest pairs of a task for each offset, as a task looks for its part of each run.
const RUN_PAIRS: usize = 16;
/// The samples of a task.
const SAMPLES: usize = 8;
/// The most offsets, and the most left rows that the join keeps.
const MAX_ROWS: usize = i32::MAX as usize;

/// The time of a pair, then its left row, then its offset.
type Pair = (i64, u32, u32);

/// Adds `time` and `offset`, preserving [`NULL_TIME`] and clamping non-NULL sums into
/// `[NULL_TIME + 1, i64::MAX]`.
#[inline(always)]
fn pair_time(time: i64, offset: i64) -> i64 {
    if time == NULL_TIME || offset == NULL_TIME {
        NULL_TIME
    } else {
        time.saturating_add(offset).max(NULL_TIME + 1)
    }
}

/// What makes a [`Markout`].
pub struct MarkoutParts<'a> {
    /// The columns of both sides that the join returns, and their types.
    pub left: &'a [(u32, SqlType)],
    pub right: &'a [(u32, SqlType)],
    /// The column of the times of the left side.
    pub time: (u32, SqlType),
    /// The column of the right side with the offsets, LONGs in the unit of the times.
    pub offset: (u32, SqlType),
}

/// A MARKOUT JOIN in one execution.
pub struct Markout {
    left: KeptRows,
    right: KeptRows,
    left_times: RowTimes,
    offset_reader: (u32, ColumnReader),
    offsets: AcVec<i64>,
    lowest_offset: Option<i64>,
    /// The left rows of the pairs of this stage, from and to, for each offset.
    from: AcVec<usize>,
    to: AcVec<usize>,
    /// The last pair of each task but the last one.
    bounds: AcVec<Pair>,
    is_ended: bool,
    failure: CellErrors,
    tier: Tier,
}

// SAFETY: a shared reference reads what only `&mut self` writes. The pointers of the readers
// of the batches are those of the last batch, and only `&mut self` reaches them.
unsafe impl Sync for Markout {}

impl Renew for Markout {
    fn renew(&mut self, excess: &mut Excess) {
        let Self {
            left,
            right,
            left_times,
            offset_reader: (_, offset_reader),
            offsets,
            lowest_offset,
            from,
            to,
            bounds,
            is_ended,
            failure,
            tier: _,
        } = self;
        *lowest_offset = None;
        *is_ended = false;
        renew_all(
            &mut [left, right, left_times, offset_reader, failure],
            excess,
        );
        renew_all(&mut [offsets, from, to, bounds], excess);
    }
}

impl Markout {
    pub fn new(parts: MarkoutParts, allocator: &QdbAllocator) -> KernelResult<Self> {
        let (offset, ty) = parts.offset;
        if ty != SqlType::LONG {
            return Err(KernelError::invalid(format!("an offset is no {ty}")));
        }
        Ok(Self {
            left: KeptRows::new(parts.left, &[], allocator)?,
            right: KeptRows::new(parts.right, &[], allocator)?,
            left_times: RowTimes::new(parts.time, allocator)?,
            offset_reader: (offset, ColumnReader::new(ty, allocator)?),
            offsets: AcVec::new_in(allocator.clone()),
            lowest_offset: None,
            from: AcVec::new_in(allocator.clone()),
            to: AcVec::new_in(allocator.clone()),
            bounds: AcVec::new_in(allocator.clone()),
            is_ended: false,
            failure: CellErrors::new(allocator.clone()),
            tier: Tier::detect(),
        })
    }

    /// The error of an offset or of a left time, at which the join ends: it counts once the
    /// pairs of the left rows before it are out.
    pub fn failure(&self) -> Option<&CellError> {
        self.failure.records().first()
    }

    /// The number of offsets. Without one the join has no rows, and needs no left side.
    pub fn offsets(&self) -> usize {
        self.offsets.len()
    }

    /// Keeps a batch of at most [`BATCH_ROWS`] rows of the right side, all of which come
    /// before the first left row. Returns whether the join ended due to a cell error.
    /// `lasting` is as for [`KeptRows::push`].
    ///
    /// # Safety
    /// As for [`KeptRows::push`].
    pub unsafe fn push_offsets(
        &mut self,
        columns: &[ColumnDesc],
        rows: usize,
        lasting: &[u8],
    ) -> KernelResult<bool> {
        if self.is_ended {
            return Ok(true);
        }
        if rows > MAX_ROWS - self.offsets.len() {
            return Err(KernelError::query("markout horizon offset count too large"));
        }
        let (column, reader) = &mut self.offset_reader;
        let desc = columns.get(*column as usize);
        let desc = desc.ok_or_else(|| KernelError::invalid("a right batch without its offset"))?;
        // SAFETY: forwarded to the caller, here and below.
        unsafe { reader.read(desc, *column, rows, self.tier) }?;
        if let Some(error) = first_error(None, reader.errors()) {
            // SAFETY: the data of the error lies in the batch.
            unsafe { self.failure.push(error) }?;
            self.is_ended = true;
            return Ok(true);
        }
        let offsets: &[i64] = reader.vector().values()?;
        let new_len = self.offsets.len() + offsets.len();
        self.offsets.reserve(offsets.len())?;
        self.from.reserve(offsets.len())?;
        self.to.reserve(offsets.len())?;
        unsafe { self.right.push(columns, offsets.iter().copied(), lasting) }?;
        for &offset in offsets {
            self.lowest_offset = Some(self.lowest_offset.map_or(offset, |low| low.min(offset)));
        }
        self.offsets.extend_from_slice(offsets)?;
        self.from.resize(new_len, 0)?;
        self.to.resize(new_len, 0)?;
        Ok(false)
    }

    /// Keeps a batch of at most [`BATCH_ROWS`] left rows, none of them before those of the
    /// last one, and returns whether the join takes more.
    ///
    /// # Safety
    /// As for [`KeptRows::push`], and no driver has a task.
    pub unsafe fn push(
        &mut self,
        columns: &[ColumnDesc],
        rows: usize,
        lasting: &[u8],
    ) -> KernelResult<bool> {
        if self.is_ended {
            return Ok(false);
        }
        if rows > MAX_ROWS - self.left.len() {
            return Err(KernelError::query(
                "markout horizon window exceeds the supported row count",
            ));
        }
        // SAFETY: forwarded to the caller, here and below.
        let failure = unsafe { self.left_times.read(columns, rows) }?;
        let rows = failure.map_or(rows, |error| error.row as usize);
        if let Some(error) = failure {
            // SAFETY: the data of the error lies in the batch.
            unsafe { self.failure.push(error) }?;
            self.is_ended = true;
        }
        let times = self.left_times.values()?.get(..rows).unwrap_or_default();
        unsafe { self.left.push(columns, times.iter().copied(), lasting) }?;
        Ok(!self.is_ended)
    }

    /// Tells that the left side has no more rows.
    pub fn finish(&mut self) {
        self.is_ended = true;
    }

    /// Ends the last stage and begins the next one. Returns its number of tasks: 0 when the
    /// join needs more left rows, or after its last row. Before that a stage has `wanted`
    /// rows at least, so that many drivers have work; a caller that reads no further now takes
    /// what is there by asking for 1.
    pub fn begin_stage(&mut self, wanted: usize) -> KernelResult<usize> {
        self.forget()?;
        self.bounds.clear();
        let Some(lowest_offset) = self.lowest_offset else {
            return Ok(0);
        };
        let times = self.left.times();
        let last = times.last().copied().unwrap_or(NULL_TIME);
        let through = pair_time(last, lowest_offset);
        let mut pairs = 0;
        for at in 0..self.offsets.len() {
            let offset = self.offsets[at];
            let rest = &times[self.from[at]..];
            // When any offset is NULL_TIME, `lowest_offset == NULL_TIME` so `through == NULL_TIME`:
            // NULL_TIME pairs emit in left-row order while finite pairs stay buffered until
            // `is_ended`, preserving global ascending `pair_time` (NULLS FIRST) order across stages.
            // When all offsets are NULL_TIME, every lane advances so `forget()` reclaims left rows.
            let rows = match self.is_ended || offset == NULL_TIME {
                true => rest.len(),
                false => rest.partition_point(|&time| pair_time(time, offset) <= through),
            };
            self.to[at] = self.from[at] + rows;
            pairs += rows;
        }
        if pairs < wanted && !self.is_ended {
            self.to.copy_from_slice(&self.from);
            return Ok(0);
        }
        if pairs == 0 {
            return Ok(0);
        }
        self.cut(pairs)?;
        Ok(self.bounds.len() + 1)
    }

    /// Finds the bounds of the tasks. Skips sampling and sorting whenever all ready pairs fit
    /// within a single cache-sized task (which always yields zero split bounds).
    fn cut(&mut self, pairs: usize) -> KernelResult<()> {
        let task_pairs = TASK_PAIRS.max(RUN_PAIRS * self.offsets.len());
        if pairs < task_pairs {
            return Ok(());
        }
        let step = task_pairs / SAMPLES;
        // the pairs of all offsets one after the other, those before the next sample
        let mut ahead = step - 1;
        for at in 0..self.offsets.len() {
            for row in (self.from[at] + ahead..self.to[at]).step_by(step) {
                self.bounds.push(self.pair(row, at))?;
                ahead += step;
            }
            ahead -= self.to[at] - self.from[at];
        }
        self.bounds.sort_unstable();
        let tasks = self.bounds.len() / SAMPLES;
        for task in 0..tasks {
            self.bounds[task] = self.bounds[(task + 1) * SAMPLES - 1];
        }
        self.bounds.truncate(tasks);
        Ok(())
    }

    /// Goes on behind the last stage, and lets go of the left rows that no offset needs.
    fn forget(&mut self) -> KernelResult<()> {
        self.from.copy_from_slice(&self.to);
        let done = self.from.iter().copied().min().unwrap_or(0);
        if done > self.left.len() / 2 {
            let gone = self.left.forget(done, 0, |_| ())?;
            self.from.iter_mut().for_each(|row| *row -= gone);
        }
        Ok(())
    }

    /// The left rows whose pairs with the offset `at` are in a task.
    fn rows_of(&self, at: usize, task: usize) -> Range<usize> {
        let (from, to) = (self.from[at], self.to[at]);
        let through = |bound: &Pair| {
            let (mut low, mut high) = (from, to);
            while low < high {
                let middle = low + (high - low) / 2;
                match self.pair(middle, at) <= *bound {
                    true => low = middle + 1,
                    false => high = middle,
                }
            }
            low
        };
        let before = task.checked_sub(1).and_then(|task| self.bounds.get(task));
        before.map_or(from, through)..self.bounds.get(task).map_or(to, through)
    }

    #[inline(always)]
    fn pair(&self, row: usize, at: usize) -> Pair {
        let time = pair_time(self.left.times()[row], self.offsets[at]);
        (time, row as u32, at as u32)
    }
}

/// The state of one driver, which merges the pairs of a task and reads their rows.
pub struct MarkoutDriver {
    /// The pairs of the task, those of each offset in a run.
    entries: AcVec<Fixed<1>>,
    ends: AcVec<usize>,
    room: Room,
    /// The left row and the offset of each pair of the task in order, and how many are out.
    pairs: AcVec<u64>,
    taken: usize,
    addresses: AcVec<u64>,
}

impl Renew for MarkoutDriver {
    fn renew(&mut self, excess: &mut Excess) {
        let Self { entries, ends, room, pairs, taken, addresses } = self;
        *taken = 0;
        room.renew(excess);
        renew_all(&mut [entries, ends, pairs, addresses], excess);
    }
}

impl MarkoutDriver {
    pub fn new(allocator: &QdbAllocator) -> Self {
        Self {
            entries: AcVec::new_in(allocator.clone()),
            ends: AcVec::new_in(allocator.clone()),
            room: Room::new(allocator.clone()),
            pairs: AcVec::new_in(allocator.clone()),
            taken: 0,
            addresses: AcVec::new_in(allocator.clone()),
        }
    }

    /// Begins with a task of the stage.
    pub fn begin(&mut self, join: &Markout, task: usize) -> KernelResult<()> {
        self.taken = 0;
        self.pairs.clear();
        self.entries.clear();
        self.ends.clear();
        for (at, &offset) in join.offsets.iter().enumerate() {
            let rows = join.rows_of(at, task);
            let times = join.left.times().get(rows.clone()).unwrap_or_default();
            let start = self.entries.len();
            self.entries
                .resize_with(start + times.len(), Fixed::default)?;
            let dst = &mut self.entries[start..];
            let first_row = rows.start;
            dispatch(
                join.tier,
                Loop(
                    #[inline(always)]
                    || {
                        for (i, (slot, &time)) in dst.iter_mut().zip(times).enumerate() {
                            let row = first_row + i;
                            *slot = Fixed {
                                words: [pair_time(time, offset) as u64 ^ SIGN],
                                row: (row as u64) << 32 | at as u64,
                            };
                        }
                    },
                ),
            );
            self.ends.push(self.entries.len())?;
        }
        let mut runs = AcVec::with_capacity_in(self.ends.len(), self.ends.allocator().clone())?;
        let mut from = 0;
        for &end in self.ends.iter() {
            runs.push(&self.entries[from..end])?;
            from = end;
        }
        self.pairs.resize(self.entries.len(), 0)?;
        merge(&mut runs, &mut self.room, &mut self.pairs)
    }

    /// Writes the next rows of the task to `batch`, the columns of the left side and then
    /// those of the right one, and returns [`Progress::HasOutput`], or
    /// [`Progress::NeedsInput`] when it has no more.
    ///
    /// # Safety
    /// The texts that the join did not copy, and the dictionaries, are still there.
    pub unsafe fn next(&mut self, join: &Markout, batch: &mut RowBatch) -> KernelResult<Progress> {
        batch.clear();
        let rest = self.pairs.get(self.taken..).unwrap_or_default();
        let pairs = rest.get(..BATCH_ROWS).unwrap_or(rest);
        if pairs.is_empty() {
            return Ok(Progress::NeedsInput);
        }
        self.taken += pairs.len();
        let (left, right) = (
            pairs.iter().map(|&pair| (pair >> 32) as u32),
            pairs.iter().map(|&pair| pair as u32),
        );
        // SAFETY: the rows are those of the stores.
        unsafe {
            join.left.gather(left, &mut self.addresses, batch)?;
            join.right.gather(right, &mut self.addresses, batch)?;
        }
        batch.end(pairs.len(), None)?;
        Ok(Progress::HasOutput)
    }
}
