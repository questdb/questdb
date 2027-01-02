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

//! One driver of a LATEST ON: it keeps the latest row of each key among those it gets.

use crate::allocator::{AcVec, QdbAllocator};
use crate::kernel::error::{KernelError, KernelResult};
use crate::kernel::expr::errors::{CellError, CellErrors};
use crate::kernel::expr::input::{layout, load_row_ids, ColumnDesc};
use crate::kernel::key_columns::KeyReader;
use crate::kernel::latest::merge::{Latest, Merger, Place};
use crate::kernel::latest::shared::{Parts, SharedTable};
use crate::kernel::latest::spec::{Input, LatestSpec, Newness, Order, Rank};
use crate::kernel::latest::symbols::{morsel_of, newness, SinceEnd, Symbols, Winner};
use crate::kernel::latest::table::{key_size, rank_of, Found, HeadLayout, SymbolHead, Table};
use crate::kernel::lists::{Excess, Renew};
use crate::kernel::prefetch::prefetch_read;
use crate::kernel::progress::Progress;
use crate::kernel::row_store::{column_of, ColumnReader, Kept, RowBatch, RowBuffer, RowWriter};
use crate::kernel::simd::{dispatch, Simd as IsaSimd, SimdTask, Tier};
use std::hint::select_unpredictable;
use std::ops::Range;
use std::simd::num::SimdUint;
use std::simd::{u32x8, u64x8};
use std::sync::Arc;

/// Finder state for hash-keyed LATEST ON, boxed so symbol-array drivers stay compact.
struct KeyFinder {
    columns: KeyReader,
    times: Option<ColumnReader>,
    /// The number of the key of each row.
    numbers: AcVec<u32>,
}

/// How a driver finds the rows that win.
enum Finder {
    /// By the array of all symbols, which the drivers share.
    Symbols {
        columns: AcVec<ColumnReader>,
        winners: AcVec<Winner>,
        since_end: SinceEnd,
    },
    /// By the rows that a table has for their keys.
    Keys(Box<KeyFinder, QdbAllocator>),
}

/// What a driver reads batches with.
struct Reading {
    spec: Arc<LatestSpec, QdbAllocator>,
    tier: Tier,
    finder: Finder,
    /// The rows of the batch that win, where they go, and what their failed cells go by.
    won: AcVec<u32>,
    /// Number of winning rows in the current batch; when `is_all_won`, all rows `0..won_count`
    /// won in identity order and `won` need not be populated.
    won_count: usize,
    is_all_won: bool,
    targets: AcVec<u64>,
    names: AcVec<u64>,
    /// The rank of each row of the batch.
    ranks: AcVec<u64>,
    /// The kept column descriptors when all or most rows win directly without selection.
    dense_cols: AcVec<ColumnDesc>,
    /// Sparse row selection batch, allocated lazily only when `select` is needed.
    view: Option<Box<RowBatch, QdbAllocator>>,
    /// Where all rows go: those that win to their targets, the others to `lost`.
    all_targets: AcVec<u64>,
    lost: AcVec<u64>,
    /// Next expected token for monotonic `Rank::Token` batches under `Newness::Time`.
    next_token: u64,
    writer: RowWriter,
}

/// What a driver takes rows with to the partitions of the table that all drivers share.
struct Sharing {
    parts: Parts,
    /// The columns of the batch for the rows of a partition, and behind them the ids.
    batch: RowBatch,
}

/// The state of one driver of a LATEST ON.
pub struct LatestDriver {
    pub(super) tier: Tier,
    /// `None` until the driver has a batch, of any execution.
    reading: Option<Reading>,
    /// `None` as long as the driver has a table of its own.
    sharing: Option<Box<Sharing, QdbAllocator>>,
    /// What the driver found, see [`Latest::write`]: `None` until it has a batch, and once the
    /// input ended.
    found: Option<Arc<Place, QdbAllocator>>,
    /// What the driver of the next execution finds its rows in, see [`LatestDriver::recycle`].
    spare: Option<(Arc<LatestSpec, QdbAllocator>, Found)>,
    /// Whether the input ended, or a push failed half way.
    is_ended: bool,
    /// The bytes of it that the execution counts.
    counted: usize,
    /// The rows that the driver read since it began.
    read: usize,
    pub(super) merger: Option<Box<Merger, QdbAllocator>>,
    /// The columns of a part of a batch.
    part: AcVec<ColumnDesc>,
    failure: CellErrors,
    end: u32,
}

/// Reads the column `column` of a batch, and returns its first error.
///
/// # Safety
/// As for [`LatestDriver::push`].
unsafe fn read(
    reader: &mut ColumnReader,
    column: u32,
    input: &Input,
    tier: Tier,
) -> KernelResult<Option<CellError>> {
    // SAFETY: forwarded to the caller.
    unsafe { reader.read(column_of(input.columns, column)?, column, input.rows, tier) }?;
    Ok(reader.errors().first().copied())
}

impl Renew for Finder {
    fn renew(&mut self, excess: &mut Excess) {
        match self {
            Self::Symbols { columns, winners, since_end } => {
                columns.iter_mut().for_each(|own| own.renew(excess));
                winners.renew(excess);
                *since_end = SinceEnd::default();
            }
            Self::Keys(keys) => {
                keys.columns.renew(excess);
                keys.times.iter_mut().for_each(|own| own.renew(excess));
                keys.numbers.renew(excess);
            }
        }
    }
}

impl Finder {
    fn new(spec: &LatestSpec, latest: &Latest, allocator: &QdbAllocator) -> KernelResult<Self> {
        if latest.symbols.is_some() {
            let mut columns = AcVec::with_capacity_in(spec.key.columns.len(), allocator.clone())?;
            for part in spec.key.shape.columns() {
                columns.push(ColumnReader::new(part.ty, allocator)?)?;
            }
            return Ok(Self::Symbols {
                columns,
                winners: AcVec::new_in(allocator.clone()),
                since_end: SinceEnd::default(),
            });
        }
        let keys = KeyFinder {
            columns: KeyReader::new(&spec.key.shape, allocator)?,
            times: match spec.newness {
                Newness::Time(_, ty) => Some(ColumnReader::new(ty, allocator)?),
                _ => None,
            },
            numbers: AcVec::new_in(allocator.clone()),
        };
        Ok(Self::Keys(Box::try_new_in(keys, allocator.clone())?))
    }
}

impl Renew for Reading {
    fn renew(&mut self, excess: &mut Excess) {
        self.finder.renew(excess);
        self.won.renew(excess);
        (self.won_count, self.is_all_won) = (0, false);
        for list in [
            &mut self.targets,
            &mut self.names,
            &mut self.ranks,
            &mut self.all_targets,
            &mut self.lost,
        ] {
            list.renew(excess);
        }
        self.dense_cols.renew(excess);
        if let Some(view) = &mut self.view {
            view.renew(excess);
            if excess.takes(size_of::<RowBatch>()) {
                self.view = None;
            }
        }
        self.next_token = 0;
        self.writer.renew(excess);
    }
}

impl Reading {
    fn new(latest: &Latest, allocator: &QdbAllocator) -> KernelResult<Self> {
        let spec = Arc::clone(&latest.spec);
        Ok(Self {
            tier: Tier::detect(),
            finder: Finder::new(&spec, latest, allocator)?,
            won: AcVec::new_in(allocator.clone()),
            won_count: 0,
            is_all_won: false,
            targets: AcVec::new_in(allocator.clone()),
            names: AcVec::new_in(allocator.clone()),
            ranks: AcVec::new_in(allocator.clone()),
            dense_cols: AcVec::new_in(allocator.clone()),
            view: None,
            all_targets: AcVec::new_in(allocator.clone()),
            lost: AcVec::new_in(allocator.clone()),
            next_token: 0,
            writer: match latest.symbols {
                // each row that wins takes new memory
                Some(_) => RowWriter::new(&latest.layout, allocator),
                None => RowWriter::replacing(&latest.layout, allocator),
            }?,
            spec,
        })
    }

    /// Reads the keys and the times of a batch, and returns the first error.
    ///
    /// # Safety
    /// As for [`LatestDriver::push`].
    unsafe fn read(&mut self, input: &Input) -> KernelResult<Option<CellError>> {
        let Self { spec, tier, finder, .. } = self;
        // SAFETY: forwarded to the caller, in the whole function.
        match finder {
            Finder::Symbols { columns, .. } => {
                let mut failure = None;
                for (reader, &column) in columns.iter_mut().zip(spec.key.columns.iter()) {
                    failure = failure.or(unsafe { read(reader, column, input, *tier) }?);
                }
                Ok(failure)
            }
            Finder::Keys(keys) => {
                let key = &spec.key;
                let failure =
                    unsafe { key.read(&mut keys.columns, input.columns, input.rows, *tier) }?;
                match (failure, &mut keys.times, spec.newness) {
                    (None, Some(times), Newness::Time(column, _)) => unsafe {
                        read(times, column, input, *tier)
                    },
                    (failure, ..) => Ok(failure),
                }
            }
        }
    }

    /// The most bytes that the rows of the batch add to a table, see [`Table::size`].
    ///
    /// # Safety
    /// As for [`LatestDriver::push`], after [`Reading::read`] of the batch.
    unsafe fn most_bytes(&mut self, latest: &Latest, input: &Input) -> KernelResult<usize> {
        let mut bytes = input.rows * key_size(&self.spec, &latest.layout);
        if let Finder::Keys(keys) = &mut self.finder {
            for key in keys.columns.columns_mut() {
                bytes += key.text_bytes()?;
            }
        }
        if self.spec.has_texts {
            let columns = self.spec.columns();
            // SAFETY: forwarded to the caller.
            bytes += unsafe {
                self.writer
                    .text_bytes(&latest.layout, columns, input.columns, input.rows)
            }?;
        }
        Ok(bytes)
    }

    /// Writes the rows of the batch that are the latest of their keys until now to `found`, those
    /// of the driver alone. An error leaves rows there that hold anything. Returns the first
    /// morsel that can end when every key has a row, see [`LatestDriver::end`].
    ///
    /// # Safety
    /// As for [`LatestDriver::push`], after [`Reading::read`] of the batch.
    unsafe fn write(
        &mut self,
        latest: &Latest,
        input: &Input,
        found: &mut Found,
    ) -> KernelResult<Option<u32>> {
        // SAFETY: forwarded to the caller, in the whole function.
        match found {
            Found::Symbols { rows, kept } => {
                let end = unsafe { self.find_symbols(latest, input, rows) }?;
                unsafe { self.keep(latest, input, kept) }?;
                Ok(end)
            }
            Found::Keys(table) => {
                unsafe { self.write_keys::<false>(latest, input, &[], table) }?;
                Ok(None)
            }
        }
    }

    /// As [`Reading::write`]. `IS_SHARED`: other drivers wrote to the table as well, and `rows`
    /// has the row of each one in the batch that the tokens count.
    ///
    /// # Safety
    /// As for [`Reading::write`].
    unsafe fn write_keys<const IS_SHARED: bool>(
        &mut self,
        latest: &Latest,
        input: &Input,
        rows: &[u32],
        table: &mut Table,
    ) -> KernelResult<()> {
        // SAFETY: forwarded to the caller.
        unsafe {
            self.find_latest::<IS_SHARED>(input, rows, table)?;
            self.keep(latest, input, &mut table.kept)?;
        }
        table.collect_garbage(&latest.layout)
    }

    /// Reads the keys of a batch, and returns their hashes, or the first error.
    ///
    /// # Safety
    /// As for [`LatestDriver::push`].
    unsafe fn hash(&mut self, input: &Input) -> KernelResult<Result<&[u64], CellError>> {
        let Self { spec, tier, finder: Finder::Keys(keys), .. } = self else {
            return Err(broken());
        };
        // SAFETY: forwarded to the caller.
        let failure = unsafe {
            spec.key
                .read(&mut keys.columns, input.columns, input.rows, *tier)
        }?;
        if let Some(error) = failure {
            return Ok(Err(error));
        }
        keys.columns.hash(*tier)?;
        Ok(Ok(keys.columns.hashes()))
    }

    /// Writes those of the rows `rows` of the batch that are the latest of their keys until now
    /// to `table`, the partition of all of them, or returns the first error.
    ///
    /// # Safety
    /// As for [`LatestDriver::push`], and the batch has the rows.
    unsafe fn write_part(
        &mut self,
        latest: &Latest,
        input: &Input,
        rows: &[u32],
        batch: &mut RowBatch,
        table: &mut Table,
    ) -> KernelResult<Option<CellError>> {
        batch.clear();
        // SAFETY: forwarded to the caller, in the whole function.
        unsafe {
            batch.borrow_rows(rows);
            for column in input.columns {
                batch.select(column)?;
            }
            if let Some(ids) = input.ids {
                batch.select(ids)?;
            }
        }
        let (columns, ids) = batch
            .columns()
            .split_at_checked(input.columns.len())
            .unwrap_or_default();
        let own = Input {
            columns,
            rows: rows.len(),
            first_token: input.first_token,
            ids: ids.first(),
        };
        let failure = unsafe { self.read(&own) }?;
        if failure.is_none() {
            unsafe { self.write_keys::<true>(latest, &own, rows, table) }?;
        }
        Ok(failure)
    }

    /// Writes the rank of each row of the batch to `ranks`. `rows` is empty, or has the row of
    /// each one in the batch that the tokens count.
    ///
    /// # Safety
    /// As for [`LatestDriver::push`].
    unsafe fn rank(&mut self, input: &Input, rows: &[u32]) -> KernelResult<()> {
        let Self { spec, tier, ranks, .. } = self;
        ranks.resize(input.rows, 0)?;
        match (spec.rank, input.ids) {
            (Rank::Id { flip }, Some(ids)) => {
                // SAFETY: forwarded to the caller.
                unsafe { load_row_ids(ids, 0, *tier, ranks) }?;
                if flip != 0 {
                    dispatch(*tier, XorRanksTask { ranks, flip });
                }
            }
            (Rank::Id { .. }, None) => return Err(broken()),
            (Rank::Token, _) => {
                let flip = match spec.newness {
                    Newness::First => !0,
                    _ => 0,
                };
                match rows.is_empty() {
                    true => dispatch(
                        *tier,
                        FillTokenRanksTask { ranks, first_token: input.first_token, flip },
                    ),
                    false => dispatch(
                        *tier,
                        FillIndexedRanksTask { ranks, rows, first_token: input.first_token, flip },
                    ),
                }
            }
        }
        Ok(())
    }

    /// Finds the rows of the batch that are the newest of their symbols: `won` gets the rows,
    /// and `targets` where to keep them. Returns as [`Reading::write`] does.
    ///
    /// # Safety
    /// As for [`Reading::write`].
    unsafe fn find_symbols(
        &mut self,
        latest: &Latest,
        input: &Input,
        rows: &mut RowBuffer,
    ) -> KernelResult<Option<u32>> {
        let Some(symbols) = &latest.symbols else {
            return Err(broken());
        };
        let newness = newness(input.first_token);
        let Finder::Symbols { columns, winners, .. } = &mut self.finder else {
            return Err(broken());
        };
        winners.clear();
        symbols.compete(columns, input.rows, newness, winners)?;
        let need_rank =
            self.spec.order != Order::Listed || self.spec.has_ids || symbols.can_exceed_count();
        if !winners.is_empty() && need_rank {
            // SAFETY: forwarded to the caller.
            unsafe { self.rank(input, &[]) }?;
        }
        let Self {
            finder, won, won_count, is_all_won, targets, ranks, ..
        } = self;
        let Finder::Symbols { winners, since_end, .. } = finder else {
            return Err(broken());
        };
        targets.resize(winners.len(), 0)?;
        rows.add_each(latest.layout.stride(), targets)?;
        if need_rank {
            for (&Winner { row, place }, &target) in winners.iter().zip(targets.iter()) {
                let rank = ranks.get(row as usize).copied().unwrap_or_default();
                // SAFETY: the target is a new row, which starts with a head.
                unsafe { (target as *mut SymbolHead).write(SymbolHead { place, newness, rank }) };
            }
        } else {
            for (&Winner { place, .. }, &target) in winners.iter().zip(targets.iter()) {
                // SAFETY: the target is a new row, which starts with a head.
                unsafe {
                    (target as *mut SymbolHead).write(SymbolHead { place, newness, rank: 0 })
                };
            }
        }
        *won_count = winners.len();
        *is_all_won = *won_count == input.rows;
        if !*is_all_won {
            won.clear();
            won.extend(winners.iter().map(|winner| winner.row))?;
        }
        Ok(symbols.end(since_end, input.rows, winners.len()))
    }

    /// Finds the rows of the batch that are the latest of their keys until now, one for each
    /// key: `won` gets the rows, `targets` where to keep them, and `names` their ranks. See
    /// [`Reading::write_keys`].
    ///
    /// # Safety
    /// As for [`Reading::write`].
    unsafe fn find_latest<const IS_SHARED: bool>(
        &mut self,
        input: &Input,
        rows: &[u32],
        table: &mut Table,
    ) -> KernelResult<()> {
        let Finder::Keys(keys) = &mut self.finder else {
            return Err(broken());
        };
        let columns = &mut keys.columns;
        let numbers = &mut keys.numbers;
        let token = |row: u32| {
            let row = match IS_SHARED {
                true => rows.get(row as usize).copied().unwrap_or_default(),
                false => row,
            };
            input.first_token + row as u64
        };
        // the first row of a key is its latest, unless another driver met it before
        let is_first = self.spec.newness == Newness::First && !IS_SHARED;
        self.won.clear();
        if is_first {
            // SAFETY: forwarded to the caller.
            unsafe { table.find_first(columns, token, numbers, &mut self.targets) }?;
            let added = table.keys.added();
            if added.is_empty() {
                self.won_count = 0;
                self.is_all_won = false;
                self.names.clear();
                return Ok(());
            }
            self.won.extend_from_slice(added)?;
            self.won_count = self.won.len();
            self.is_all_won = self.won_count == input.rows;
            let fast_rank = match (self.spec.rank, input.ids) {
                (Rank::Token, _) => Some((input.first_token, 1i64, !0u64)),
                (Rank::Id { flip }, Some(ids))
                    if ids.layout == layout::ROW_ID
                        && ids.data == 0
                        && ids.index == 0
                        && ids.identity_start >= 0 =>
                {
                    let last = ids.identity_start as i64
                        + (ids.identity_step as i64) * (input.rows.saturating_sub(1) as i64);
                    if (0..(1i64 << 31)).contains(&last) {
                        Some((
                            ids.aux.wrapping_add(ids.identity_start as u64),
                            ids.identity_step as i64,
                            flip,
                        ))
                    } else {
                        None
                    }
                }
                _ => None,
            };
            self.names.clear();
            let keep_names = !self.spec.fields.is_empty();
            if let Some((base, step, flip)) = fast_rank {
                if keep_names {
                    self.names.reserve(self.won.len())?;
                }
                for (&row, &target) in self.won.iter().zip(self.targets.iter()) {
                    let rank = base.wrapping_add((step * row as i64) as u64) ^ flip;
                    // SAFETY: the target is a new row, which starts with a head.
                    unsafe { (target as *mut u64).write(rank) };
                    if keep_names {
                        self.names.push(rank)?;
                    }
                }
            } else {
                unsafe { self.rank(input, rows) }?;
                let Self { won, targets, names, ranks, .. } = self;
                if keep_names {
                    names.reserve(won.len())?;
                }
                for (&row, &target) in won.iter().zip(targets.iter()) {
                    let rank = ranks.get(row as usize).copied().unwrap_or_default();
                    // SAFETY: the target is a new row, which starts with a head.
                    unsafe { (target as *mut u64).write(rank) };
                    if keep_names {
                        names.push(rank)?;
                    }
                }
            }
            return Ok(());
        }
        // SAFETY of the whole function: the caller's batch is still readable, and the target of
        // each row is one of the table, which starts with a head that no one else uses.
        unsafe { table.find(self.tier, columns, token, numbers, &mut self.targets) }?;
        unsafe { self.rank(input, rows) }?;
        let is_ordered =
            !IS_SHARED && self.spec.rank == Rank::Token && input.first_token >= self.next_token;
        self.next_token = self
            .next_token
            .max(input.first_token.saturating_add(input.rows as u64));
        let Self { spec, finder, won, targets, ranks, .. } = self;
        {
            let times = match finder {
                Finder::Keys(keys) => match &keys.times {
                    Some(times) => Some(times.vector().values()?),
                    None => None,
                },
                _ => None,
            };
            unsafe {
                match (times, is_ordered) {
                    (Some(times), true) => keep_latest::<true>(targets, times, ranks),
                    (Some(times), false) => keep_latest::<false>(targets, times, ranks),
                    (None, _) => keep_greatest(targets, ranks),
                }
                if IS_SHARED && spec.order == Order::Keys {
                    // another driver may have met the key at a later row
                    for (row, &target) in (0..).zip(targets.iter()) {
                        table.heads.meet(target, token(row));
                    }
                }
            }
            won.resize(input.rows, 0)?;
            let count = unsafe { find_latest(targets, ranks, won) };
            won.truncate(count);
            targets.truncate(count);
        }
        self.won_count = self.won.len();
        self.is_all_won = self.won_count == input.rows;
        self.names.clear();
        if !self.spec.fields.is_empty() {
            let ranks = &self.ranks;
            let rank = |&row: &u32| ranks.get(row as usize).copied().unwrap_or_default();
            self.names.extend(self.won.iter().map(rank))?;
        }
        Ok(())
    }

    /// Writes the rows that won to their places.
    ///
    /// # Safety
    /// As for [`Reading::write`].
    unsafe fn keep(&mut self, latest: &Latest, input: &Input, kept: &mut Kept) -> KernelResult<()> {
        let spec = &*self.spec;
        if self.won_count == 0 || spec.fields.is_empty() {
            return Ok(());
        }
        // SAFETY of the whole function: no one else uses the rows, and what is written reads the
        // batch of the caller.
        let values = (0..spec.fields.len() as u32).map(Some);
        let names = match latest.symbols {
            Some(_) => &self.targets,
            None => &self.names,
        };
        if self.is_all_won {
            self.dense_cols.clear();
            for column in spec.columns() {
                self.dense_cols.push(*column_of(input.columns, column)?)?;
            }
            return unsafe {
                self.writer.write(
                    &latest.layout,
                    values,
                    &self.dense_cols,
                    &self.targets,
                    names,
                    &[],
                    kept,
                )
            };
        }
        // where most rows win, it is faster to write all of them than to pick those
        let has_errors = input.columns.iter().any(|column| column.error_count > 0);
        let is_dense = 2 * self.won.len() >= input.rows && !spec.has_texts && !has_errors;
        if is_dense {
            self.dense_cols.clear();
            for column in spec.columns() {
                self.dense_cols.push(*column_of(input.columns, column)?)?;
            }
            self.lost
                .resize(latest.layout.stride().div_ceil(size_of::<u64>()), 0)?;
            self.all_targets.clear();
            self.all_targets
                .resize(input.rows, self.lost.as_ptr() as u64)?;
            for (&row, &target) in self.won.iter().zip(self.targets.iter()) {
                if let Some(own) = self.all_targets.get_mut(row as usize) {
                    *own = target;
                }
            }
            return unsafe {
                self.writer.write(
                    &latest.layout,
                    values,
                    &self.dense_cols,
                    &self.all_targets,
                    &[],
                    &[],
                    kept,
                )
            };
        }
        let allocator = self.dense_cols.allocator().clone();
        let view = match &mut self.view {
            Some(view) => view,
            none => none.insert(Box::try_new_in(RowBatch::new(&allocator), allocator)?),
        };
        view.clear();
        unsafe { view.borrow_rows(&self.won) };
        for column in spec.columns() {
            unsafe { view.select(column_of(input.columns, column)?) }?;
        }
        unsafe {
            self.writer.write(
                &latest.layout,
                values,
                view.columns(),
                &self.targets,
                names,
                &[],
                kept,
            )
        }
    }
}

impl Sharing {
    fn new(allocator: &QdbAllocator) -> Self {
        Self {
            parts: Parts::new(allocator),
            batch: RowBatch::new(allocator),
        }
    }
}

/// Lookahead distance for software prefetching target state rows during LATEST ON updates.
const TARGET_PREFETCH_AHEAD: usize = 16;

/// Hints the CPU to bring the cache line holding `ptr` into L1 in exclusive/writable state.
#[inline(always)]
fn prefetch_write<T>(ptr: *const T) {
    #[cfg(target_arch = "x86_64")]
    // SAFETY: PREFETCHT0 is a hint that cannot fault (SSE is baseline on x86-64).
    #[allow(unused_unsafe)]
    unsafe {
        use std::arch::x86_64::{_mm_prefetch, _MM_HINT_T0};
        _mm_prefetch::<_MM_HINT_T0>(ptr as *const i8);
    }
    #[cfg(target_arch = "aarch64")]
    // SAFETY: PRFM PSTL1KEEP is a non-faulting prefetch-for-store hint.
    unsafe {
        std::arch::asm!(
            "prfm pstl1keep, [{ptr}]",
            ptr = in(reg) ptr,
            options(nostack, preserves_flags, readonly)
        );
    }
    #[cfg(not(any(target_arch = "x86_64", target_arch = "aarch64")))]
    let _ = ptr;
}

struct XorRanksTask<'a> {
    ranks: &'a mut [u64],
    flip: u64,
}

impl SimdTask for XorRanksTask<'_> {
    type Output = ();

    #[inline(always)]
    fn run<S: IsaSimd>(self, _simd: S) {
        let flip_v = u64x8::splat(self.flip);
        let (chunks, tail) = self.ranks.as_chunks_mut::<8>();
        for chunk in chunks {
            *chunk = (u64x8::from_array(*chunk) ^ flip_v).to_array();
        }
        for rank in tail {
            *rank ^= self.flip;
        }
    }
}

struct FillTokenRanksTask<'a> {
    ranks: &'a mut [u64],
    first_token: u64,
    flip: u64,
}

impl SimdTask for FillTokenRanksTask<'_> {
    type Output = ();

    #[inline(always)]
    fn run<S: IsaSimd>(self, _simd: S) {
        let flip_v = u64x8::splat(self.flip);
        let step_v = u64x8::splat(8);
        let mut cur = u64x8::splat(self.first_token) + u64x8::from_array([0, 1, 2, 3, 4, 5, 6, 7]);
        let (chunks, tail) = self.ranks.as_chunks_mut::<8>();
        for chunk in &mut *chunks {
            *chunk = (cur ^ flip_v).to_array();
            cur += step_v;
        }
        let base = self.first_token.wrapping_add((chunks.len() * 8) as u64);
        for (i, rank) in tail.iter_mut().enumerate() {
            *rank = base.wrapping_add(i as u64) ^ self.flip;
        }
    }
}

struct FillIndexedRanksTask<'a> {
    ranks: &'a mut [u64],
    rows: &'a [u32],
    first_token: u64,
    flip: u64,
}

impl SimdTask for FillIndexedRanksTask<'_> {
    type Output = ();

    #[inline(always)]
    fn run<S: IsaSimd>(self, _simd: S) {
        let len = self.ranks.len().min(self.rows.len());
        let first_v = u64x8::splat(self.first_token);
        let flip_v = u64x8::splat(self.flip);
        let (r_chunks, r_tail) = self.ranks[..len].as_chunks_mut::<8>();
        let (i_chunks, i_tail) = self.rows[..len].as_chunks::<8>();
        for (dst, src) in r_chunks.iter_mut().zip(i_chunks) {
            let v = first_v + u32x8::from_array(*src).cast::<u64>();
            *dst = (v ^ flip_v).to_array();
        }
        for (rank, &row) in r_tail.iter_mut().zip(i_tail) {
            *rank = self.first_token.wrapping_add(row as u64) ^ self.flip;
        }
    }
}

/// Compares the rows of a batch, each with its time and its rank, with the ones that `targets`
/// has for their keys. Any row may win, so there is no branch. `IS_ORDERED`: no earlier batch
/// has a row of a higher rank, as the rows of one driver come in the order of their tokens.
///
/// # Safety
/// `targets` has addresses of rows that start with a [`Head`](super::table::Head) with a time,
/// and that no one else uses.
#[inline]
unsafe fn keep_latest<const IS_ORDERED: bool>(targets: &[u64], times: &[i64], ranks: &[u64]) {
    let n = targets.len().min(times.len()).min(ranks.len());
    let pf = TARGET_PREFETCH_AHEAD.min(n);
    for &t in &targets[..pf] {
        prefetch_write(t as *const u8);
    }
    for i in 0..n {
        if i + pf < n {
            prefetch_write(targets[i + pf] as *const u8);
        }
        let target = targets[i];
        let time = times[i];
        let rank = ranks[i];
        // SAFETY: forwarded to the caller.
        let (own_rank, own_time) = unsafe {
            (
                &mut *(target as *mut u64),
                &mut *((target as usize + HeadLayout::TIME) as *mut i64),
            )
        };
        let is_latest = match IS_ORDERED {
            true => time >= *own_time,
            false => (time > *own_time) | ((time == *own_time) & (rank >= *own_rank)),
        };
        *own_rank = select_unpredictable(is_latest, rank, *own_rank);
        *own_time = time.max(*own_time);
    }
}

/// As [`keep_latest`], for rows that their ranks alone compare.
///
/// # Safety
/// `targets` has addresses of rows that start with a [`Head`](super::table::Head), and that no one
/// else uses.
#[inline]
unsafe fn keep_greatest(targets: &[u64], ranks: &[u64]) {
    let n = targets.len().min(ranks.len());
    let pf = TARGET_PREFETCH_AHEAD.min(n);
    for &t in &targets[..pf] {
        prefetch_write(t as *const u8);
    }
    for i in 0..n {
        if i + pf < n {
            prefetch_write(targets[i + pf] as *const u8);
        }
        let target = targets[i];
        let rank = ranks[i];
        // SAFETY: forwarded to the caller.
        let own = unsafe { &mut *(target as *mut u64) };
        *own = rank.max(*own);
    }
}

/// Moves the rows of a batch that are still the latest of their keys, as their ranks tell, and
/// their targets to the front of `won` and `targets`, and returns their number.
///
/// # Safety
/// As for [`keep_greatest`], after it or [`keep_latest`].
#[inline]
unsafe fn find_latest(targets: &mut [u64], ranks: &[u64], won: &mut [u32]) -> usize {
    let n = ranks.len().min(targets.len()).min(won.len());
    let pf = TARGET_PREFETCH_AHEAD.min(n);
    for &t in &targets[..pf] {
        prefetch_read(t as *const u8);
    }
    let mut count = 0;
    for row in 0..n {
        if row + pf < n {
            prefetch_read(targets[row + pf] as *const u8);
        }
        let target = targets[row];
        let rank = ranks[row];
        targets[count] = target;
        won[count] = row as u32;
        // SAFETY: forwarded to the caller.
        count += (unsafe { rank_of(target) } == rank) as usize;
    }
    count
}

impl Renew for LatestDriver {
    fn renew(&mut self, excess: &mut Excess) {
        self.spare.iter_mut().for_each(|(_, own)| own.renew(excess));
        self.reading.iter_mut().for_each(|own| own.renew(excess));
        (self.sharing, self.found, self.is_ended) = (None, None, false);
        (self.counted, self.merger, self.end) = (0, None, u32::MAX);
        self.part.renew(excess);
        self.failure.renew(excess);
    }
}

impl LatestDriver {
    pub fn new(allocator: &QdbAllocator) -> Self {
        Self {
            tier: Tier::detect(),
            reading: None,
            sharing: None,
            found: None,
            spare: None,
            is_ended: false,
            counted: 0,
            read: 0,
            merger: None,
            part: AcVec::new_in(allocator.clone()),
            failure: CellErrors::new(allocator.clone()),
            end: u32::MAX,
        }
    }

    /// Gets ready for the first batch of an execution.
    fn open(&mut self, latest: &Latest) -> KernelResult<()> {
        let allocator = self.failure.allocator();
        let is_of = |reading: &mut Reading| {
            let has_symbols = matches!(reading.finder, Finder::Symbols { .. });
            Arc::ptr_eq(&reading.spec, &latest.spec) && has_symbols == latest.symbols.is_some()
        };
        if self.reading.as_mut().is_none_or(|reading| !is_of(reading)) {
            self.reading = Some(Reading::new(latest, allocator)?);
            self.spare = None;
            self.merger = None;
        }
        self.found = Some(latest.add_place(self.spare.take(), allocator)?);
        self.read = 0;
        self.counted = 0;
        Ok(())
    }

    /// How many rows the driver reads at once. An input of symbols ends as soon as all keys have a
    /// row, often after a few, so there each part has no more rows than the ones before it together.
    fn part_rows(&self, latest: &Latest) -> usize {
        let least = latest
            .symbols
            .as_ref()
            .map_or(usize::MAX, Symbols::least_rows);
        self.read.max(least).min(latest.window)
    }

    /// Takes back the memory that the rows of the driver have in `latest`, whose execution ended,
    /// for the one after the next [`Renew::renew`].
    pub fn recycle(&mut self, latest: &mut Latest) {
        self.found = None;
        self.merger = None;
        if let Some(mut spare) = latest.take_spare(self.failure.allocator()) {
            spare.renew(&mut Excess::new(0));
            self.spare = Some((Arc::clone(&latest.spec), spare));
        }
    }

    pub(super) fn allocator(&self) -> &QdbAllocator {
        self.failure.allocator()
    }

    pub(super) fn take_recycled(
        &mut self,
        spec: &Arc<LatestSpec, QdbAllocator>,
        spare: Option<Found>,
    ) {
        self.found = None;
        self.merger = None;
        if let Some(mut spare) = spare {
            spare.renew(&mut Excess::new(0));
            self.spare = Some((Arc::clone(spec), spare));
        }
    }

    /// The error of the cell for which [`LatestDriver::push`] returned [`Progress::Failed`].
    pub fn failure(&self) -> Option<&CellError> {
        self.failure.records().first()
    }

    /// The ordinal of the first morsel that can end now, wherever its driver is, and with it
    /// all later ones, after [`LatestDriver::push`] returned [`Progress::DoneEarly`].
    pub fn end(&self) -> u32 {
        self.end
    }

    /// Keeps the rows of a batch, of any number, that are the latest of their keys until now.
    /// [`Progress::DoneEarly`]: every key has a row, and the input can end, see
    /// [`LatestDriver::end`]. [`Progress::Failed`]: the key or the time of a row did, and the
    /// execution ends, see [`LatestDriver::failure`].
    ///
    /// # Safety
    /// The columns, and those of the ids, describe readable memory, see
    /// [`input::load`](crate::kernel::expr::input::load), for the call.
    pub unsafe fn push(&mut self, latest: &Latest, input: &Input) -> KernelResult<Progress> {
        if self.is_ended {
            return Err(broken());
        }
        // SAFETY: forwarded to the caller.
        let result = unsafe { self.push_all(latest, input) };
        if let Err(error) = &result {
            self.is_ended = true;
            self.found = None;
            latest.fail(error);
        }
        result
    }

    /// # Safety
    /// As for [`LatestDriver::push`].
    unsafe fn push_all(&mut self, latest: &Latest, input: &Input) -> KernelResult<Progress> {
        if input.first_token.checked_add(input.rows as u64).is_none() {
            return Err(KernelError::invalid("order token overflows"));
        }
        if morsel_of(input.first_token) == u32::MAX {
            return Err(KernelError::invalid("morsel ordinal overflows"));
        }
        if self.found.is_none() {
            self.open(latest)?;
        }
        if latest.spec.rank != Rank::Token && input.ids.is_none() {
            return Err(KernelError::invalid("a batch without the ids of its rows"));
        }
        let (mut first, mut progress) = (0, Progress::NeedsInput);
        while first < input.rows {
            // SAFETY: forwarded to the caller, in the whole function.
            progress = match latest.shared()? {
                Some(table) => {
                    let rows = first..input.rows.min(first + table.most_rows());
                    first = rows.end;
                    unsafe { self.push_shared(latest, input, rows, table) }?
                }
                None => {
                    let end = input.rows.min(first + self.part_rows(latest));
                    match unsafe { self.push_rows(latest, input, first..end) }? {
                        Some(progress) => {
                            self.read += end - first;
                            first = end;
                            progress
                        }
                        // the drivers share a table since a moment ago
                        None => Progress::NeedsInput,
                    }
                }
            };
            match progress {
                Progress::NeedsInput => {}
                // other drivers found the keys in later morsels: the rest of this one is newer
                Progress::DoneEarly if self.end > morsel_of(input.first_token) => {}
                _ => break,
            }
        }
        Ok(progress)
    }

    /// Notes the error of a cell, which ends the execution.
    ///
    /// # Safety
    /// Its data is readable.
    unsafe fn fail(&mut self, error: CellError) -> KernelResult<Progress> {
        self.failure.clear();
        // SAFETY: forwarded to the caller.
        unsafe { self.failure.push(error) }?;
        Ok(Progress::Failed)
    }

    /// Adds the rows `rows` of a batch, at most a window, to those of the driver, or
    /// returns `None` when these are elsewhere, or have no room.
    ///
    /// # Safety
    /// As for [`LatestDriver::push`].
    unsafe fn push_rows(
        &mut self,
        latest: &Latest,
        input: &Input,
        rows: Range<usize>,
    ) -> KernelResult<Option<Progress>> {
        let (mut columns, mut ids) = (self.take_part(), None);
        let input = input.part(rows.start, rows.len(), &mut columns, &mut ids)?;
        let reading = self.reading.as_mut().ok_or_else(broken)?;
        // SAFETY: forwarded to the caller, in the whole function.
        if let Some(error) = unsafe { reading.read(&input) }? {
            return unsafe { self.fail(error) }.map(Some);
        }
        if latest.has_hard_limit() {
            let more = unsafe { reading.most_bytes(latest, &input) }?;
            if !latest.reserve(&mut self.counted, more)? {
                return Ok(None);
            }
        }
        let write = |found: &mut Found| unsafe { reading.write(latest, &input, found) };
        let found = self.found.as_ref().ok_or_else(broken)?;
        let end = latest.write(found, &mut self.counted, write)?;
        self.part = columns;
        Ok(end.map(|end| match end {
            None => Progress::NeedsInput,
            Some(end) => {
                self.end = end;
                Progress::DoneEarly
            }
        }))
    }

    /// Adds the rows `rows` of a batch, at most [`SharedTable::most_rows`], to the table of all
    /// drivers.
    ///
    /// # Safety
    /// As for [`LatestDriver::push`].
    unsafe fn push_shared(
        &mut self,
        latest: &Latest,
        input: &Input,
        rows: Range<usize>,
        table: &SharedTable,
    ) -> KernelResult<Progress> {
        let mut sharing = match self.sharing.take() {
            Some(sharing) => sharing,
            None => Box::try_new_in(
                Sharing::new(self.failure.allocator()),
                self.failure.allocator().clone(),
            )?,
        };
        let mut columns = self.take_part();
        let Sharing { parts, batch } = &mut *sharing;
        let reading = self.reading.as_mut().ok_or_else(broken)?;
        parts.clear();
        for first in rows.clone().step_by(latest.window) {
            let (most, mut ids) = (latest.window.min(rows.end - first), None);
            let own = input.part(first, most, &mut columns, &mut ids)?;
            // SAFETY: forwarded to the caller, in the whole function.
            match unsafe { reading.hash(&own) }? {
                Ok(hashes) => parts.add(table, hashes)?,
                Err(error) => return unsafe { self.fail(error) },
            }
        }
        parts.list(rows.start as u32)?;
        let mut failure = None;
        table.write_all(parts, |rows, table| {
            for rows in rows.chunks(latest.window) {
                if failure.is_none() {
                    failure = unsafe { reading.write_part(latest, input, rows, batch, table) }?;
                }
            }
            Ok(())
        })?;
        if let Some(error) = failure {
            return unsafe { self.fail(error) };
        }
        (self.sharing, self.part) = (Some(sharing), columns);
        Ok(Progress::NeedsInput)
    }

    /// The memory for the columns of a part of a batch.
    fn take_part(&mut self) -> AcVec<ColumnDesc> {
        let empty = AcVec::new_in(self.failure.allocator().clone());
        std::mem::replace(&mut self.part, empty)
    }

    /// Ends the input of the driver. With a memory limit it frees what it read it with, as the
    /// merge may need the memory.
    pub fn finish(&mut self) {
        self.is_ended = true;
        self.found = None;
        self.sharing = None;
        if self.failure.allocator().query_limit().is_some() {
            let all = &mut Excess::new(usize::MAX);
            self.reading.iter_mut().for_each(|own| own.renew(all));
        }
    }
}

#[cold]
fn broken() -> KernelError {
    KernelError::invalid("a driver of a LATEST ON goes on after it failed or ended")
}

#[cfg(test)]
mod unit_tests {
    use super::*;
    use crate::kernel::simd::Isa;

    #[test]
    fn rank_simd_tasks_and_prefetched_keep_find_match_scalar_all_tiers() {
        for &len in &[0usize, 1, 7, 8, 9, 15, 16, 17, 35] {
            let first_token = 1_000_000u64;
            let rows: Vec<u32> = (0..len).map(|i| (i * 3) as u32).collect();
            for &flip in &[0u64, !0u64] {
                let exp_token: Vec<u64> =
                    (0..len).map(|i| (first_token + i as u64) ^ flip).collect();
                let exp_idx: Vec<u64> = rows
                    .iter()
                    .map(|&r| (first_token + r as u64) ^ flip)
                    .collect();
                let init_xor: Vec<u64> = (0..len).map(|i| i as u64 * 17 + 3).collect();
                let exp_xor: Vec<u64> = init_xor.iter().map(|&v| v ^ flip).collect();

                for &isa in Isa::ALL {
                    let Ok(tier) = Tier::new(isa) else {
                        continue;
                    };
                    let mut got_tok = vec![0u64; len];
                    dispatch(
                        tier,
                        FillTokenRanksTask { ranks: &mut got_tok, first_token, flip },
                    );
                    assert_eq!(got_tok, exp_token, "FillTokenRanks isa={isa:?} len={len}");

                    let mut got_idx = vec![0u64; len];
                    dispatch(
                        tier,
                        FillIndexedRanksTask {
                            ranks: &mut got_idx,
                            rows: &rows,
                            first_token,
                            flip,
                        },
                    );
                    assert_eq!(got_idx, exp_idx, "FillIndexedRanks isa={isa:?} len={len}");

                    let mut got_xor = init_xor.clone();
                    dispatch(tier, XorRanksTask { ranks: &mut got_xor, flip });
                    assert_eq!(got_xor, exp_xor, "XorRanks isa={isa:?} len={len}");
                }
            }

            // Exercise `keep_latest`, `keep_greatest`, and `find_latest` with prefetch lookahead.
            if len > 0 {
                let mut heads = vec![[0u64; 2]; len];
                let mut targets: Vec<u64> =
                    heads.iter_mut().map(|h| h.as_mut_ptr() as u64).collect();
                let times: Vec<i64> = (0..len).map(|i| (i as i64) * 10).collect();
                let ranks: Vec<u64> = (0..len).map(|i| (i as u64) + 100).collect();
                // SAFETY: each target points to `[rank: u64, time: i64]` (`HeadLayout::TIME == 8`).
                unsafe {
                    keep_latest::<false>(&targets, &times, &ranks);
                    let mut won = vec![0u32; len];
                    let kept = find_latest(&mut targets, &ranks, &mut won);
                    assert_eq!(kept, len);
                    assert_eq!(won, (0..len as u32).collect::<Vec<_>>());
                }
            }
        }
    }
}
