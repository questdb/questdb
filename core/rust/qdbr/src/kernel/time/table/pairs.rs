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

//! The filter of a search that reads both sides, which the row that prevails in a window has
//! to pass.
//!
//! The plain search finds the latest row of each key, often one that the driver knows from an
//! earlier batch, and the caller evaluates the filter for these pairs. A left row whose pair
//! does not pass goes on with the rows before that one. The driver reads these from the table
//! again: each left row gets few of them at first, and twice as many each time after, so a
//! row that passes early costs few pairs. The pairs of a batch lie in one frame, which has
//! their right rows, so only a row that passes is copied.
//!
//! A pair for which the filter fails ends the search, too: it is the match of its left row, and
//! all values of the match [fail](HeldRows::fail) with the error. The join of the windows
//! evaluates the filter again where it needs the row that prevails, and only then reads them.
//!
//! Without a key there is no plain search. The pairs of a left row are the rows up to its time
//! one after the other, and the driver reads nothing to list them.

use crate::allocator::{AcVec, QdbAllocator};
use crate::kernel::error::{KernelError, KernelResult};
use crate::kernel::expr::errors::{CellError, CellErrors};
use crate::kernel::expr::input::ColumnDesc;
use crate::kernel::expr::rows::{holds, split};
use crate::kernel::expr::types::SqlType;
use crate::kernel::expr::vector::Sel;
use crate::kernel::lists::{renew_all, Excess, Renew};
use crate::kernel::progress::Progress;
use crate::kernel::row_store::RowBatch;
use crate::kernel::simd::Tier;
use crate::kernel::time::kept::NO_ROW;
use crate::kernel::time::lookup::RowCheck;
use crate::kernel::time::table::frames::Table;
#[cfg(doc)]
use crate::kernel::time::table::held::HeldRows;
use crate::kernel::time::table::keys::{SearchKeys, READ_ROWS};
use crate::kernel::time::table::search::{TableSearch, FIRST_BLOCK};
use crate::kernel::BATCH_ROWS;
use std::{mem, slice};

/// The pairs that a left row gets at first from the table.
const FIRST_DEPTH: usize = 4;

/// The columns that the filter reads, those of the left side first: of a left batch, and of a
/// frame with their types.
pub struct PairColumns<'a> {
    pub left: &'a [u32],
    pub right: &'a [(u32, SqlType)],
}

/// A left row that looks for a match in the open frame.
#[derive(Copy, Clone, Debug)]
struct Seeker {
    /// The rows before this place are left.
    place: u64,
    row: u32,
    key: u32,
    /// Whether the next row of its key is the latest one, which did not pass. Not for a
    /// search without a key.
    is_first: bool,
}

/// What the filter decides next.
#[derive(Copy, Clone, Debug, PartialEq, Eq)]
enum Step {
    /// The matches of the plain search.
    Latest,
    /// Rows of the open frame.
    Earlier,
    Done,
}

/// What the search needs to go on.
enum Next {
    Frame,
    Pairs,
    Nothing,
}

/// The state of one driver.
pub struct PairFilter {
    left_columns: AcVec<u32>,
    right_columns: AcVec<u32>,
    /// The values of the kept rows that come from the right columns.
    right_fields: AcVec<u32>,
    values: RowCheck,
    step: Step,
    /// Whether the caller evaluates the pairs.
    is_waiting: bool,
    /// The left row of each pair, and its right row: the number of a kept one, or a row of
    /// the open frame. A left row has its latest right row first.
    left: AcVec<u32>,
    right: AcVec<u32>,
    /// The index of the seeker of each pair.
    owners: AcVec<u32>,
    passing: AcVec<u32>,
    others: AcVec<u32>,
    /// The left rows that look for a match in the open frame, with a key in the order of their
    /// places, and the number of pairs that each has in the batch.
    seekers: AcVec<Seeker>,
    counts: AcVec<usize>,
    /// Those that did not find one down to the place `floor`, where a frame begins.
    below: AcVec<Seeker>,
    floor: u64,
    /// The most pairs that each left row gets in a batch.
    depth: usize,
    /// The left rows for which the filter failed with the match of the plain search.
    again: AcVec<u32>,
    /// The places of the matches for which it failed, and why.
    failed: CellErrors,
    addresses: AcVec<u64>,
    tier: Tier,
}

/// [`PairFilter::begin`] forgets the rest.
impl Renew for PairFilter {
    fn renew(&mut self, excess: &mut Excess) {
        let Self { left, right, owners, passing, others, .. } = self;
        renew_all(&mut [left, right, owners, passing, others], excess);
        let Self {
            values,
            seekers,
            counts,
            below,
            again,
            failed,
            addresses,
            ..
        } = self;
        renew_all(
            &mut [values, seekers, counts, below, again, failed, addresses],
            excess,
        );
    }
}

impl PairFilter {
    /// The filter of the matches of `search`, whose rows have the right columns.
    pub fn new(
        columns: PairColumns,
        search: &TableSearch,
        allocator: &QdbAllocator,
    ) -> KernelResult<Self> {
        let [mut left_columns, mut right_columns, mut right_fields] =
            [(); 3].map(|_| AcVec::new_in(allocator.clone()));
        left_columns.extend_from_slice(columns.left)?;
        for &(column, _) in columns.right {
            right_columns.push(column)?;
            let field = search.kept().field_of(column);
            right_fields.push(field.ok_or_else(|| {
                KernelError::invalid("a filter of a column that the search does not keep")
            })?)?;
        }
        Ok(Self {
            left_columns,
            right_columns,
            right_fields,
            values: RowCheck::new(0, allocator)?,
            step: Step::Done,
            is_waiting: false,
            left: AcVec::new_in(allocator.clone()),
            right: AcVec::new_in(allocator.clone()),
            owners: AcVec::new_in(allocator.clone()),
            passing: AcVec::new_in(allocator.clone()),
            others: AcVec::new_in(allocator.clone()),
            seekers: AcVec::new_in(allocator.clone()),
            counts: AcVec::new_in(allocator.clone()),
            below: AcVec::new_in(allocator.clone()),
            floor: 0,
            depth: FIRST_DEPTH,
            again: AcVec::new_in(allocator.clone()),
            failed: CellErrors::new(allocator.clone()),
            addresses: AcVec::new_in(allocator.clone()),
            tier: Tier::detect(),
        })
    }

    /// Begins with what `search` found for the first `rows` rows of a left batch, or without a
    /// key with what it looks for.
    pub fn begin(&mut self, search: &TableSearch, rows: usize) -> KernelResult<()> {
        self.clear_pairs();
        self.seekers.clear();
        self.below.clear();
        self.again.clear();
        self.failed.clear();
        self.is_waiting = false;
        self.depth = FIRST_DEPTH;
        self.step = Step::Earlier;
        if !search.is_keyed() {
            return Ok(());
        }
        self.step = Step::Latest;
        for (row, &number) in search.found().iter().enumerate().take(rows) {
            if number != NO_ROW {
                self.left.push(row as u32)?;
                self.right.push(number)?;
            }
        }
        Ok(())
    }

    /// Goes on with the left batch, whose columns are `columns`. It returns
    /// [`Progress::NeedsInput`] when `search` needs another frame, [`Progress::Evaluate`] with
    /// the columns of [`PairColumns`] for [`PairFilter::resolve`], and [`Progress::HasOutput`]
    /// at the end, when [`TableSearch::found`] has the matches that pass.
    ///
    /// # Safety
    /// As for [`TableSearch::next`], and the left batch is readable for as long as `batch`.
    pub unsafe fn next(
        &mut self,
        (search, keys): (&mut TableSearch, &mut SearchKeys),
        table: &Table,
        columns: &[ColumnDesc],
        batch: &mut RowBatch,
    ) -> KernelResult<Progress> {
        batch.clear();
        // SAFETY: forwarded to the caller, here and below.
        let next = match self.step {
            _ if self.is_waiting => return Err(KernelError::invalid("pairs without their values")),
            Step::Latest if self.left.is_empty() => Next::Nothing,
            Step::Latest => Next::Pairs,
            Step::Earlier => unsafe { self.go_on(search, keys, table) }?,
            Step::Done => Next::Nothing,
        };
        match next {
            Next::Frame => Ok(Progress::NeedsInput),
            Next::Pairs => {
                unsafe { self.write(search, columns, batch) }?;
                self.is_waiting = true;
                Ok(Progress::Evaluate)
            }
            Next::Nothing => {
                self.step = Step::Done;
                unsafe { search.held.copy_taken(&search.frame) }?;
                if !self.failed.records().is_empty() {
                    unsafe { search.held.fail(self.failed.records()) }?;
                    self.failed.clear();
                }
                Ok(Progress::HasOutput)
            }
        }
    }

    /// Takes the value of the filter for each pair, a BOOLEAN column.
    ///
    /// # Safety
    /// As for [`TableSearch::resolve`].
    pub unsafe fn resolve(
        &mut self,
        search: &mut TableSearch,
        keys: &SearchKeys,
        column: &ColumnDesc,
    ) -> KernelResult<()> {
        if !mem::take(&mut self.is_waiting) {
            return Err(KernelError::invalid("no pairs wait for their values"));
        }
        let pairs = self.left.len();
        // SAFETY: forwarded to the caller, here and below.
        unsafe { self.values.read(slice::from_ref(column), pairs) }?;
        self.passing.clear();
        self.others.clear();
        let (hit, miss) = (&mut self.passing, &mut self.others);
        split::<u8, _>(
            self.tier,
            self.values.vector(),
            Sel::All(pairs),
            holds,
            hit,
            Some(miss),
        )?;
        if self.step == Step::Latest {
            return self.settle_latest(search, keys);
        }
        unsafe { self.settle(search) }
    }

    fn clear_pairs(&mut self) {
        self.left.clear();
        self.right.clear();
        self.owners.clear();
    }

    /// Keeps the matches of the plain search that pass, and looks for others in the place of
    /// the rest. A pair that failed comes again as one of the table: other left rows may have the
    /// match, too, and their pairs pass.
    fn settle_latest(&mut self, search: &mut TableSearch, keys: &SearchKeys) -> KernelResult<()> {
        let errors = self.values.errors();
        if !errors.is_empty() {
            let left = &self.left;
            let failed = errors.iter().map(|error| error.row);
            self.again.extend(failed.map(|pair| left[pair as usize]))?;
            // they have any value
            let passing = self.passing.iter().copied();
            let is_failed = |pair| {
                errors
                    .binary_search_by_key(&pair, |error| error.row)
                    .is_ok()
            };
            self.others
                .extend(passing.filter(|&pair| is_failed(pair)))?;
            self.others.sort_unstable();
        }
        let rows = self.others.iter().map(|&pair| self.left[pair as usize]);
        search.look_earlier(keys, rows)?;
        self.step = Step::Earlier;
        Ok(())
    }

    /// Gives each left row its first pair that passes, or that failed.
    ///
    /// # Safety
    /// As for [`TableSearch::next`].
    unsafe fn settle(&mut self, search: &mut TableSearch) -> KernelResult<()> {
        let mut failed = 0;
        // the right row that a left row found last, and its number: neighbours share it
        let mut last = (NO_ROW, NO_ROW);
        for at in 0..=self.passing.len() {
            let pair = self.passing.get(at).copied();
            // a pair that failed has any value
            while let Some(&error) = self.values.errors().get(failed) {
                if pair.is_some_and(|pair| error.row > pair) {
                    break;
                }
                failed += 1;
                if let Some(row) = self.end_seeker(error.row) {
                    let right = self.right[error.row as usize] as usize;
                    // SAFETY: forwarded to the caller, who keeps the data of the error.
                    unsafe {
                        // no other left row has this copy
                        let place = search.held.take(&search.frame, right)?;
                        search.found[row as usize] = place;
                        self.failed.push(CellError { row: place, ..error })?;
                    }
                }
            }
            let Some(pair) = pair else {
                break;
            };
            if let Some(row) = self.end_seeker(pair) {
                let right = self.right[pair as usize];
                if last.0 != right {
                    // SAFETY: forwarded to the caller.
                    last = (right, unsafe {
                        search.held.take(&search.frame, right as usize)
                    }?);
                }
                search.found[row as usize] = last.1;
            }
        }
        self.depth *= 2;
        self.leave_frame(search)
    }

    /// Drops the seekers whose search ended, and moves those below that saw all their rows of
    /// the frame.
    fn leave_frame(&mut self, search: &TableSearch) -> KernelResult<()> {
        let mut left = 0;
        for at in 0..self.seekers.len() {
            let seeker = self.seekers[at];
            if seeker.row == NO_ROW {
                continue;
            }
            if seeker.place == search.frame_start {
                self.below.push(seeker)?;
            } else {
                self.seekers[left] = seeker;
                left += 1;
            }
        }
        self.seekers.truncate(left);
        if search.is_keyed() {
            self.seekers.sort_unstable_by_key(|seeker| seeker.place);
        }
        self.floor = search.frame_start;
        Ok(())
    }

    /// Ends the search of the left row of a pair, and returns the row unless it had ended.
    fn end_seeker(&mut self, pair: u32) -> Option<u32> {
        let seeker = &mut self.seekers[self.owners[pair as usize] as usize];
        Some(mem::replace(&mut seeker.row, NO_ROW)).filter(|&row| row != NO_ROW)
    }

    /// Lists the next pairs, unless the search needs a frame or no left row looks for a match.
    ///
    /// # Safety
    /// As for [`TableSearch::next`].
    unsafe fn go_on(
        &mut self,
        search: &mut TableSearch,
        keys: &mut SearchKeys,
        table: &Table,
    ) -> KernelResult<Next> {
        loop {
            if self.seekers.is_empty() {
                let is_open = match search.targets.left.checked_sub(1) {
                    _ if !self.below.is_empty() && self.floor > 0 => {
                        // SAFETY: forwarded to the caller, here and below.
                        unsafe { search.reach(table.frame_of(self.floor - 1)) }?
                    }
                    None => return Ok(Next::Nothing),
                    Some(last) => {
                        self.below.clear();
                        self.depth = FIRST_DEPTH;
                        unsafe { search.reach_target(table, last) }?
                    }
                };
                if !is_open {
                    return Ok(Next::Frame);
                }
                unsafe { self.enter_frame(search) }?;
                continue;
            }
            unsafe { self.pair(search, keys) }?;
            if !self.left.is_empty() {
                return Ok(Next::Pairs);
            }
            self.leave_frame(search)?;
        }
    }

    /// Makes seekers of the left rows whose places are in the open frame, and of those that come
    /// from the frame above.
    ///
    /// # Safety
    /// As for [`TableSearch::next`].
    unsafe fn enter_frame(&mut self, search: &mut TableSearch) -> KernelResult<()> {
        let targets = &mut search.targets;
        for target in targets.placed..targets.left {
            self.seekers.push(Seeker {
                place: targets.place(target),
                row: targets.rows[target],
                key: targets.keys[target],
                is_first: self.again.binary_search(&targets.rows[target]).is_err(),
            })?;
        }
        targets.left = targets.placed;
        if !self.below.is_empty() {
            // SAFETY: forwarded to the caller.
            let place = search.frame_start + unsafe { search.frame.times() }.len() as u64;
            let below = self.below.iter().map(|&seeker| Seeker { place, ..seeker });
            self.seekers.extend(below)?;
            self.below.clear();
        }
        Ok(())
    }

    /// Lists pairs of the seekers and rows of the open frame, back from the place of each.
    ///
    /// # Safety
    /// As for [`TableSearch::next`].
    unsafe fn pair(&mut self, search: &mut TableSearch, keys: &mut SearchKeys) -> KernelResult<()> {
        self.clear_pairs();
        // there are at most as many seekers as rows in a batch
        self.depth = self.depth.min(BATCH_ROWS / self.seekers.len()).max(1);
        if !search.is_keyed() {
            // SAFETY: forwarded to the caller.
            return unsafe { self.pair_all(search) };
        }
        self.counts.clear();
        self.counts.resize(self.seekers.len(), 0)?;
        search.waiting.begin(self.seekers.len())?;
        let start = search.frame_start;
        // the seekers before this one do not wait yet
        let mut idle = self.seekers.len();
        let mut cursor = u64::MAX;
        let mut block_rows = FIRST_BLOCK;
        loop {
            self.wait_from(cursor, &mut idle, search);
            if search.waiting.settle(|_, _, _| false).is_none() {
                let Some(next) = idle.checked_sub(1) else {
                    break;
                };
                (cursor, block_rows) = (self.seekers[next].place, FIRST_BLOCK);
                continue;
            }
            if cursor == start {
                break;
            }
            let low = start.max(cursor.saturating_sub(block_rows as u64));
            for seeker in self.seekers[..idle].iter().rev() {
                if seeker.place <= low {
                    break;
                }
                search.waiting.announce(seeker.key);
            }
            // SAFETY: forwarded to the caller.
            let (first, rows) = ((low - start) as usize, (cursor - low) as usize);
            unsafe { search.list_block(keys, first, rows) }?;
            for at in 0..search.block.rows.len() {
                let row = search.block.rows[at];
                self.wait_from(start + row as u64 + 1, &mut idle, search);
                self.pair_with(row, search)?;
            }
            cursor = low;
            block_rows = (block_rows * 2).min(READ_ROWS);
        }
        for (seeker, &count) in self.seekers.iter_mut().zip(self.counts.iter()) {
            if count < self.depth {
                seeker.place = start;
            }
        }
        Ok(())
    }

    /// Lists the pairs when a row of any key may match: the rows before the place of a seeker, but
    /// for those that do not pass the filter of the right side as far as the caller knows.
    ///
    /// # Safety
    /// As for [`TableSearch::next`].
    unsafe fn pair_all(&mut self, search: &mut TableSearch) -> KernelResult<()> {
        let start = search.frame_start;
        // SAFETY: forwarded to the caller.
        let passing = unsafe { search.frame.passing() };
        for (owner, seeker) in self.seekers.iter_mut().enumerate() {
            let mut end = (seeker.place - start) as usize;
            for _ in 0..self.depth {
                let Some(row) = passing.last(0..end) else {
                    end = 0;
                    break;
                };
                self.left.push(seeker.row)?;
                self.owners.push(owner as u32)?;
                self.right.push(row as u32)?;
                end = row;
            }
            seeker.place = start + end as u64;
        }
        search.rows_read += self.right.len() as u64;
        Ok(())
    }

    /// Lets the seekers wait whose place is `place` or higher.
    #[inline(always)]
    fn wait_from(&self, place: u64, idle: &mut usize, search: &mut TableSearch) {
        while let Some(seeker) = self.seekers[..*idle]
            .last()
            .filter(|seeker| seeker.place >= place)
        {
            *idle -= 1;
            search.waiting.push(&[seeker.key], *idle);
        }
    }

    /// Pairs a row of the block with the seekers that wait for its key, and ends the wait of
    /// those that have enough pairs.
    #[inline(always)]
    fn pair_with(&mut self, row: u32, search: &mut TableSearch) -> KernelResult<()> {
        let key = search.block.keys[row as usize - search.block.first];
        let mut next = search.waiting.take(key);
        while let Some(owner) = next {
            next = search.waiting.before(owner);
            let seeker = &mut self.seekers[owner as usize];
            if mem::take(&mut seeker.is_first) {
                search.waiting.push(&[key], owner as usize);
                continue;
            }
            self.left.push(seeker.row)?;
            self.right.push(row)?;
            self.owners.push(owner)?;
            let count = &mut self.counts[owner as usize];
            *count += 1;
            if *count == self.depth {
                seeker.place = search.frame_start + row as u64;
            } else {
                search.waiting.push(&[key], owner as usize);
            }
        }
        Ok(())
    }

    /// Writes the pairs to `batch`.
    ///
    /// # Safety
    /// As for [`PairFilter::next`].
    unsafe fn write(
        &mut self,
        search: &TableSearch,
        columns: &[ColumnDesc],
        batch: &mut RowBatch,
    ) -> KernelResult<()> {
        let column_of = |columns: &[ColumnDesc], column: u32| {
            let desc = columns.get(column as usize).copied();
            desc.ok_or_else(|| KernelError::invalid("a pair without a column of its filter"))
        };
        // SAFETY: the left rows are those of the batch, the right ones kept ones or rows of the
        // open frame, and the lists stay until the caller has the values.
        unsafe {
            batch.borrow_rows(&self.left);
            for &column in self.left_columns.iter() {
                batch.select(&column_of(columns, column)?)?;
            }
            if self.step == Step::Latest {
                let (numbers, fields) = (self.right.iter().copied(), &self.right_fields);
                search
                    .kept()
                    .gather_fields(fields, numbers, &mut self.addresses, batch)?;
            } else {
                batch.borrow_rows(&self.right);
                for &column in self.right_columns.iter() {
                    batch.select(&column_of(search.frame.columns(), column)?)?;
                }
            }
        }
        batch.end(self.left.len(), None)
    }
}
