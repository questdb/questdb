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

//! SPLICE JOIN: the rows of both sides in time order, each with the last row of the other
//! side that goes before it and has its key, or with NULLs.
//!
//! Of the rows of one key and one time that both sides have, the n-th left one pairs with
//! the n-th right one, and those that one side has more of with the last one of the other.
//! In the output, the right rows of a time come first, in their order, each with its left
//! row, and then the left rows that no right one took.
//!
//! One driver takes the rows of both sides ([`Splice::push`]) and pairs them
//! ([`Splice::begin_stage`]): two loads and two stores per row, once the keys have numbers.
//! A pair is two numbers until its batch is read. The rows may be those of a range of time, of
//! which each driver takes others: see [`ranges`] for how the pairs get the rows that lie before
//! their range.

use crate::allocator::{AcVec, QdbAllocator};
use crate::kernel::dictionary::Dictionary;
use crate::kernel::error::KernelResult;
use crate::kernel::expr::errors::CellError;
use crate::kernel::expr::input::ColumnDesc;
use crate::kernel::expr::types::SqlType;
use crate::kernel::key_columns::KeyPart;
use crate::kernel::key_map::KeyMap;
use crate::kernel::lists::{renew_all, Excess, Renew};
use crate::kernel::row_store::RowBatch;
use crate::kernel::simd::Tier;
use crate::kernel::time::clocks::Clocks;
use crate::kernel::time::kept::{KeptRows, NO_ROW};
use crate::kernel::time::search::{count_through_tiered, LANES};
#[cfg(doc)]
use crate::kernel::time::sweep::WAITS;
use crate::kernel::time::sweep::{waited_key, Input, InputParts, Numbering, SideSymbols};
use crate::kernel::BATCH_ROWS;
use std::sync::Arc;

pub mod links;
pub mod ranges;
pub mod store;

/// One of the two sides.
#[derive(Copy, Clone, Debug, PartialEq, Eq)]
pub enum Side {
    Left,
    Right,
}

/// A side of a [`Splice`].
pub struct SideParts<'a> {
    /// The columns that the join returns, and their types.
    pub output: &'a [(u32, SqlType)],
    /// The column of the times.
    pub time: (u32, SqlType),
    pub keys: &'a [u32],
}

/// Which pairs of a sweep wait until its last stage is over.
#[derive(Copy, Clone, Debug, PartialEq, Eq)]
pub enum Waiting {
    /// None: there are no rows before those of the sweep.
    None,
    /// Those that lack a row, which may lie before the sweep.
    Apart,
    /// All of them, in their order.
    All,
}

/// Where a run of rows ends.
struct Run {
    end: usize,
    /// Whether the side fails there.
    is_cut: bool,
}

/// The sweep over the rows of both sides, or those of a range of time.
pub struct Splice {
    clocks: Clocks,
    tier: Tier,
    numbering: Numbering,
    left: Input,
    right: Input,
    /// The rows of the output: a left and a right one, or [`NO_ROW`].
    pairs: AcVec<[u32; 2]>,
    /// The pairs that wait. In the place of a row that they lack is the key, with [`WAITS`].
    waiting: AcVec<[u32; 2]>,
    waits: Waiting,
    /// Whether the drivers have the pairs, which the next stage drops.
    is_handed_out: bool,
    /// The side without which the join cannot go on.
    waits_for: Option<Side>,
    failed: Option<Side>,
    /// Of the left rows of a time, those of a key that no right row took: the first one of
    /// each key, and the next one of each row.
    first: AcVec<u32>,
    next: AcVec<u32>,
    is_taken: AcVec<bool>,
}

// SAFETY: a shared reference reads what only `&mut self` writes. The pointers of the readers
// of the batches are those of the last batch, and only `&mut self` reaches them.
unsafe impl Sync for Splice {}

/// [`Splice::begin`] forgets the rest.
impl Renew for Splice {
    fn renew(&mut self, excess: &mut Excess) {
        let Self {
            clocks: _,
            tier: _,
            numbering,
            left,
            right,
            pairs,
            waiting,
            waits: _,
            is_handed_out: _,
            waits_for: _,
            failed: _,
            first,
            next,
            is_taken,
        } = self;
        renew_all(&mut [waiting, pairs, first, next, is_taken], excess);
        renew_all(&mut [numbering, left, right], excess);
    }
}

impl Splice {
    #[cfg(test)]
    pub fn new(
        keys: &[KeyPart],
        left: SideParts,
        right: SideParts,
        allocator: &QdbAllocator,
    ) -> KernelResult<Self> {
        Self::with_dictionaries(keys, left, right, &[], allocator)
    }

    /// Creates a [`Splice`] whose `SYMBOL` key columns intern into `dictionaries` when provided.
    pub fn with_dictionaries(
        keys: &[KeyPart],
        left: SideParts,
        right: SideParts,
        dictionaries: &[Option<Arc<Dictionary, QdbAllocator>>],
        allocator: &QdbAllocator,
    ) -> KernelResult<Self> {
        let clocks = Clocks::new(left.time.1, right.time.1)?;
        let numbering = Numbering::with_dictionaries(keys, dictionaries, allocator)?;
        let input = |own: &SideParts| {
            let parts = InputParts { output: own.output, time: own.time, keys: own.keys };
            Input::new(parts, &numbering, allocator)
        };
        Ok(Self {
            clocks,
            tier: Tier::detect(),
            left: input(&left)?,
            right: input(&right)?,
            numbering,
            pairs: AcVec::new_in(allocator.clone()),
            waiting: AcVec::new_in(allocator.clone()),
            waits: Waiting::None,
            is_handed_out: false,
            waits_for: Some(Side::Left),
            failed: None,
            first: AcVec::new_in(allocator.clone()),
            next: AcVec::new_in(allocator.clone()),
            is_taken: AcVec::new_in(allocator.clone()),
        })
    }

    /// Begins again with other rows, and keeps the memory.
    pub fn begin(&mut self, waits: Waiting) -> KernelResult<()> {
        self.waits = waits;
        self.numbering.clear();
        self.left.begin(waits != Waiting::None)?;
        self.right.begin(waits != Waiting::None)?;
        self.pairs.clear();
        self.waiting.clear();
        self.first.clear();
        self.is_handed_out = false;
        (self.waits_for, self.failed) = (Some(Side::Left), None);
        Ok(())
    }

    /// The keys by number, `None` for a join without any.
    pub fn keys(&self) -> Option<&KeyMap> {
        self.numbering.keys()
    }

    pub fn sides(&self) -> [&Input; 2] {
        [&self.left, &self.right]
    }

    /// The rows of the side with this number.
    pub fn rows(&self, side: usize) -> &KeptRows {
        self.sides()[side].rows()
    }

    /// The pairs that wait. With [`Waiting::All`] some have both rows.
    pub fn waiting(&self) -> &[[u32; 2]] {
        &self.waiting
    }

    /// Whether some pairs wait.
    pub fn has_waiting(&self) -> bool {
        !self.waiting.is_empty()
    }

    /// Whether a pair of these rows may wait.
    pub fn may_wait(&self) -> bool {
        self.waits != Waiting::None
    }

    /// The side that the join needs a batch of, or its end, when a stage has no batch. It is
    /// over when that is none.
    pub fn waits_for(&self) -> Option<Side> {
        self.waits_for
    }

    /// The error of the time, the key or the source at which the join ended, which counts once
    /// the batches of the last stage are out.
    pub fn failure(&self) -> Option<&CellError> {
        match self.failed? {
            Side::Left => self.left.failure(),
            Side::Right => self.right.failure(),
        }
    }

    /// The side whose error ended the join, if any.
    pub fn failed_side(&self) -> Option<Side> {
        self.failed
    }

    /// Takes a batch of at most [`BATCH_ROWS`] rows of one side.
    ///
    /// # Safety
    /// As for [`Input::push`], and no driver reads a batch.
    pub unsafe fn push(
        &mut self,
        side: Side,
        columns: &[ColumnDesc],
        rows: usize,
        lasting: &[u8],
        symbols: SideSymbols,
    ) -> KernelResult<()> {
        let input = match side {
            Side::Left => &mut self.left,
            Side::Right => &mut self.right,
        };
        // SAFETY: forwarded to the caller.
        unsafe { input.push(&mut self.numbering, columns, rows, lasting, symbols) }
    }

    /// Tells that a side has no more rows.
    pub fn finish(&mut self, side: Side) {
        match side {
            Side::Left => self.left.finish(),
            Side::Right => self.right.finish(),
        }
    }

    /// Tells that the source of a side failed, see [`Input::fail`]: the join is over there.
    pub fn fail(&mut self, side: Side) -> KernelResult<()> {
        match side {
            Side::Left => self.left.fail(),
            Side::Right => self.right.fail(),
        }
    }

    /// Ends the last stage and pairs the rows that are there. Returns the number of batches
    /// of the output, or 0, see [`Splice::waits_for`]. A join that waits for rows returns none
    /// before it has `wanted` of them; a caller that reads no further now takes what is there by
    /// asking for 1. The pairs that wait are in none, see [`Splice::waiting`].
    pub fn begin_stage(&mut self, wanted: usize) -> KernelResult<usize> {
        if self.is_handed_out {
            self.pairs.clear();
            self.is_handed_out = false;
        }
        self.forget()?;
        let keys = self.numbering.len();
        if keys > self.first.capacity() && self.first.allocator().query_limit().is_none() {
            let target = keys.max(self.first.capacity().saturating_mul(2)).max(16);
            self.first.reserve(target - self.first.len())?;
        }
        self.first.resize(keys, NO_ROW)?;
        self.waits_for = None;
        let ready = self.pairs.len();
        while self.waits_for.is_none() && self.failed.is_none() && self.pair_next()? {}
        self.set_waiting_apart(ready)?;
        if self.waits_for.is_some() && self.pairs.len() < wanted {
            return Ok(0);
        }
        self.is_handed_out = true;
        Ok(self.pairs.len().div_ceil(BATCH_ROWS))
    }

    /// Drops rows that neither a later row nor a pair needs.
    fn forget(&mut self) -> KernelResult<()> {
        if self.waits == Waiting::All {
            return Ok(());
        }
        let Self { left, right, pairs, waiting, .. } = self;
        for (side, input) in [left, right].into_iter().enumerate() {
            input.forget(pairs.len() + waiting.len(), |each| {
                let pairs = pairs.iter_mut().chain(waiting.iter_mut());
                pairs.for_each(|pair| each(&mut pair[side]))
            })?;
        }
        Ok(())
    }

    /// Moves the pairs that wait, of those from `first` on, away from the others.
    fn set_waiting_apart(&mut self, first: usize) -> KernelResult<()> {
        let Self { pairs, waiting, .. } = self;
        let new = pairs.get_mut(first..).unwrap_or_default();
        let is_waiting =
            |[left, right]: &[u32; 2]| waited_key(*left).is_some() | waited_key(*right).is_some();
        match self.waits {
            Waiting::None => return Ok(()),
            Waiting::All => {
                if waiting.len() + new.len() > waiting.capacity()
                    && waiting.allocator().query_limit().is_none()
                {
                    let target = (waiting.len() + new.len())
                        .max(waiting.capacity().saturating_mul(2))
                        .max(BATCH_ROWS * 2);
                    waiting.reserve(target - waiting.len())?;
                }
                waiting.extend_from_slice(new)?;
                pairs.truncate(first);
            }
            // most batches have none
            Waiting::Apart => {
                let count = new.iter().filter(|pair| is_waiting(pair)).count();
                if count == 0 {
                    return Ok(());
                }
                if waiting.len() + count > waiting.capacity() {
                    if waiting.allocator().query_limit().is_none() {
                        let target = (waiting.len() + count)
                            .max(waiting.capacity().saturating_mul(2))
                            .max(BATCH_ROWS);
                        waiting.reserve(target - waiting.len())?;
                    } else {
                        waiting.reserve(count)?;
                    }
                }
                waiting.extend(new.iter().copied().filter(is_waiting))?;
                let mut ready = 0;
                for at in 0..new.len() {
                    let pair = new[at];
                    new[ready] = pair;
                    ready += !is_waiting(&pair) as usize;
                }
                pairs.truncate(first + ready);
            }
        }
        Ok(())
    }

    /// Pairs the rows up to the next time of the other side, or those of one time. Returns
    /// false when no rows are left.
    fn pair_next(&mut self) -> KernelResult<bool> {
        let (left, right) = (self.left.ahead().first(), self.right.ahead().first());
        for (side, input, next) in [
            (Side::Left, &self.left, left),
            (Side::Right, &self.right, right),
        ] {
            if next.is_none() && !input.is_ended() {
                match input.failure() {
                    Some(_) => self.failed = Some(side),
                    None => self.waits_for = Some(side),
                }
                return Ok(false);
            }
        }
        match (left.copied(), right.copied()) {
            (Some(left_ts), Some(right_ts)) => {
                let left_fine = self.clocks.fine(left_ts);
                let right_fine = self.clocks.fine_right(right_ts);
                if left_fine == right_fine {
                    self.pair_time(left_ts, right_ts)?;
                } else if left_fine < right_fine {
                    let through = self.clocks.swap().before(right_fine);
                    self.emit_left_run(Some(through))?;
                } else {
                    let through = self.clocks.before(left_fine);
                    self.emit_right_run(Some(through))?;
                }
            }
            (Some(_), None) => self.emit_left_run(None)?,
            (None, Some(_)) => self.emit_right_run(None)?,
            (None, None) => return Ok(false),
        }
        Ok(true)
    }

    fn emit_left_run(&mut self, through: Option<i64>) -> KernelResult<()> {
        let run = run_through(&self.left, through, self.tier);
        let first = self.left.passed();
        self.reserve_pairs(run.end - first)?;
        let right = &self.right;
        let keys = self.left.numbers()[first..run.end].iter();
        let rows = keys.zip(first as u32..);
        self.pairs
            .extend(rows.map(|(&key, row)| [row, right.latest(key)]))?;
        self.left.pass(run.end);
        self.failed = run.is_cut.then_some(Side::Left);
        Ok(())
    }

    fn emit_right_run(&mut self, through: Option<i64>) -> KernelResult<()> {
        let run = run_through(&self.right, through, self.tier);
        let first = self.right.passed();
        self.reserve_pairs(run.end - first)?;
        let left = &self.left;
        let keys = self.right.numbers()[first..run.end].iter();
        let rows = keys.zip(first as u32..);
        self.pairs
            .extend(rows.map(|(&key, row)| [left.latest(key), row]))?;
        self.right.pass(run.end);
        self.failed = run.is_cut.then_some(Side::Right);
        Ok(())
    }

    /// Adds the rows of the batch `at` of the stage to `batch`: the columns of the left side, and
    /// then those of the right one. Returns their number.
    ///
    /// # Safety
    /// The texts that the join did not copy, and the dictionaries, are still there.
    pub unsafe fn read(
        &self,
        at: usize,
        addresses: &mut AcVec<u64>,
        batch: &mut RowBatch,
    ) -> KernelResult<usize> {
        let pairs = self.pairs.chunks(BATCH_ROWS).nth(at).unwrap_or_default();
        for (side, input) in self.sides().into_iter().enumerate() {
            let numbers = pairs.iter().map(
                #[inline(always)]
                |pair| pair[side],
            );
            // SAFETY: the pairs are rows of the inputs, or have no row.
            unsafe { input.rows().gather(numbers, addresses, batch) }?;
        }
        Ok(pairs.len())
    }

    /// Pairs the rows of a time that both sides have, unless one of them may have more.
    fn pair_time(&mut self, left_time: i64, right_time: i64) -> KernelResult<()> {
        let Some(left) = run_of(&self.left, left_time, self.tier) else {
            self.waits_for = Some(Side::Left);
            return Ok(());
        };
        let Some(right) = run_of(&self.right, right_time, self.tier) else {
            self.waits_for = Some(Side::Right);
            return Ok(());
        };
        let start = self.left.passed();
        let rows = start..left.end;
        self.next.clear();
        self.next.resize(rows.len(), NO_ROW)?;
        self.is_taken.clear();
        self.is_taken.resize(rows.len(), false)?;
        // the last row goes first, so each key ends up with its first one
        for row in rows.clone().rev() {
            let key = self.left.numbers()[row] as usize;
            if let Some(first) = self.first.get_mut(key) {
                self.next[row - start] = std::mem::replace(first, row as u32);
            }
        }
        self.left.pass(left.end);
        let right_len = right.end - self.right.passed();
        self.reserve_pairs(right_len + rows.len())?;
        for row in self.right.passed()..right.end {
            let key = self.right.numbers()[row];
            let first = self
                .first
                .get_mut(key as usize)
                .filter(|first| **first != NO_ROW);
            let other = match first {
                Some(first) => {
                    let place = *first as usize - start;
                    self.is_taken[place] = true;
                    std::mem::replace(first, self.next[place])
                }
                // the left side fails before the row that this one may take
                None if left.is_cut => {
                    self.failed = Some(Side::Left);
                    return Ok(());
                }
                None => self.left.latest(key),
            };
            self.pairs.push([other, row as u32])?;
        }
        self.right.pass(right.end);
        if right.is_cut {
            self.failed = Some(Side::Right);
            return Ok(());
        }
        for row in rows {
            let key = self.left.numbers()[row];
            if !self.is_taken[row - start] {
                self.pairs.push([row as u32, self.right.latest(key)])?;
            }
            if let Some(first) = self.first.get_mut(key as usize) {
                *first = NO_ROW;
            }
        }
        self.failed = left.is_cut.then_some(Side::Left);
        Ok(())
    }

    fn reserve_pairs(&mut self, add: usize) -> KernelResult<()> {
        let need = self.pairs.len() + add;
        if need > self.pairs.capacity() && self.pairs.allocator().query_limit().is_none() {
            let target = need.max(self.pairs.capacity().saturating_mul(2)).max(16);
            self.pairs.reserve(target - self.pairs.len())?;
        }
        Ok(())
    }
}

/// How many of `times`, which ascend, are at most `through`. Most runs have a row or two, so it
/// looks at some times one by one before it searches.
#[inline(always)]
fn run_length(tier: Tier, times: &[i64], through: i64) -> usize {
    let near = times.iter().take(LANES);
    match near.take_while(|&&time| time <= through).count() {
        LANES => count_through_tiered(tier, times, through, LANES),
        few => few,
    }
}

/// The rows of `input` whose native times are at most `through`, or all rows when `None`.
fn run_through(input: &Input, through: Option<i64>, tier: Tier) -> Run {
    let ahead = input.ahead();
    let rows = match through {
        Some(through) => run_length(tier, ahead, through),
        None => ahead.len(),
    };
    let end = input.passed() + rows;
    Run {
        end: end.min(input.fails_at()),
        is_cut: input.fails_at() < end,
    }
}

/// The rows of `input` of the time `time`, which its next row has, or `None` when it may
/// have more of them.
fn run_of(input: &Input, time: i64, tier: Tier) -> Option<Run> {
    let end = input.passed() + run_length(tier, input.ahead(), time);
    let is_last = end == input.rows().len();
    let is_cut = input.fails_at() < end || is_last && input.fails_at() == end;
    let is_whole = !is_last || input.is_ended() || is_cut;
    is_whole.then(|| Run { end: end.min(input.fails_at()), is_cut })
}
