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

//! The rows of one slice of a table, by key and in time order.
//!
//! The rows of a slice come in time order, and few enough to stay in the caches. So a driver
//! writes the columns that the join reads one after the other as they come, numbers the key of
//! each row, and counts the rows of each key. The counts tell the position of each row, to
//! which one pass per column then moves its values. With one key, or without any, the rows are in
//! their places at once.
//!
//! The rows of a slice that no later left batch reads need only the keys of the left batch at
//! hand: the others are dropped as they come, see [`SliceRows::is_whole`].
//!
//! The driver uses the memory of a slice for the next one.

use crate::allocator::{AcVec, QdbAllocator};
use crate::kernel::error::{KernelError, KernelResult};
use crate::kernel::expr::arena::Arena;
use crate::kernel::expr::errors::{CellError, CellErrors};
use crate::kernel::expr::input::ColumnDesc;
use crate::kernel::expr::types::SqlType;
use crate::kernel::key_columns::KeyPart;
use crate::kernel::key_map::NO_NUMBER;
use crate::kernel::lists::{copied, renew_all, Excess, Renew};
use crate::kernel::progress::Progress;
use crate::kernel::row_store::{keep_error, with_value, ColumnReader, Failed, RowArray, RowBatch};
use crate::kernel::simd::Tier;
use crate::kernel::time::positions::{Column, Positions};
use crate::kernel::time::table::frames::{Passing, Table};
use crate::kernel::time::table::keys::{SearchKeys, TableKeySpec};
use crate::kernel::time::table::search::list_rows;
use crate::kernel::time::table::slices::Slices;
use crate::kernel::time::window::blocks::{Blocks, BLOCK};
use crate::kernel::time::window::prefix::PrefixPlan;
use crate::kernel::time::window::ranges::{shares_rows, KeyedOrderScratch};
use crate::kernel::time::window::summary::{has_blocks, has_prefixes, BlockDriver};
use crate::kernel::time::window::WindowSpec;
use crate::kernel::BATCH_ROWS;
use std::ops::Range;
use std::simd::cmp::SimdPartialEq;
use std::simd::u32x8;

/// What makes a [`SliceSpec`].
#[derive(Copy, Clone, Debug)]
pub struct SliceParts<'a> {
    pub keys: &'a [KeyPart],
    /// The columns of the key in a left batch, and those in the rows of a slice.
    pub left: &'a [u32],
    pub right: &'a [u32],
    /// The columns of the rows of a slice that the join reads.
    pub columns: &'a [(u32, SqlType)],
    /// The column with their times.
    pub time: (u32, SqlType),
    /// The column of the times in a frame of the table.
    pub frame_time: u32,
}

/// The slices of a table as the plan of a join knows them.
pub struct SliceSpec {
    pub(super) keys: TableKeySpec,
    key_columns: AcVec<u32>,
    /// The columns that the join reads.
    columns: AcVec<(u32, SqlType)>,
    time: (u32, SqlType),
    pub(super) frame_time: u32,
}

impl SliceSpec {
    pub fn new(parts: SliceParts, allocator: &QdbAllocator) -> KernelResult<Self> {
        Ok(Self {
            keys: TableKeySpec::new(parts.keys, parts.left, allocator)?,
            key_columns: copied(parts.right, allocator)?,
            columns: copied(parts.columns, allocator)?,
            time: parts.time,
            frame_time: parts.frame_time,
        })
    }

    /// The types of the columns that the join reads.
    pub(super) fn types(&self) -> impl ExactSizeIterator<Item = SqlType> + '_ {
        self.columns.iter().map(|&(_, ty)| ty)
    }

    pub(super) fn time_type(&self) -> SqlType {
        self.time.1
    }

    pub(super) fn is_keyed(&self) -> bool {
        !self.key_columns.is_empty()
    }
}

/// A column of the rows.
struct Staged {
    /// Where a batch has it.
    column: u32,
    reader: ColumnReader,
    values: RowArray,
    symbols: u64,
}

/// What comes next once a slice has all of its rows.
#[derive(Copy, Clone, Debug, PartialEq, Eq)]
enum Step {
    /// Finds the positions of the rows.
    Place,
    /// Moves the values of the column to them.
    Move(usize),
    /// Builds one exact prefix-sum column entry.
    BuildPrefix(usize),
    /// Makes the aggregates of the blocks of a task.
    Build(usize),
    Done,
}

/// The rows of the slice that a driver reads, or read last.
pub struct SliceRows {
    keys: SearchKeys,
    /// The columns that the join reads, and behind them that of the times.
    columns: AcVec<Staged>,
    /// Room for the values of a column that move, for each width of one.
    spares: AcVec<RowArray>,
    /// The number of the key of each row, and later the position of the row. None without a key.
    places: AcVec<u32>,
    /// The number of rows of each key, behind that of the rows that were dropped. Once the rows
    /// have their positions, each key has those from its entry to the next one.
    counts: AcVec<u32>,
    rows: usize,
    is_whole: bool,
    /// Number of rows in the current slice whose variable-width columns were copied into `texts`.
    copied_text_rows: usize,
    /// Average bytes per row observed in the previous slice under a memory limit, so the next
    /// slice starts with a realistic row budget even before its first batch arrives.
    last_row_bytes: usize,
    /// Whether any staged column holds variable-size values (whose byte width is unknown until read).
    has_variable: bool,
    /// Minimum and maximum timestamps observed in this slice when valid.
    min_time: i64,
    max_time: i64,
    has_time_bounds: bool,
    /// The values that failed, by row and later by position, and by column.
    failed: AcVec<Failed>,
    errors: CellErrors,
    texts: Arena,
    by_position: AcVec<Column>,
    most_rows: usize,
    step: Step,
    blocks: Blocks,
    /// Whether the slice had segment-tree blocks or prefix arrays built for it.
    are_blocks_made: bool,
    are_prefixes_made: bool,
    /// Whether segment-tree blocks should be built right after prefix arrays finish.
    has_tree_pending: bool,
    /// Makes the blocks, once a slice has any.
    builder: Option<BlockDriver>,
    // memory for a batch
    key_columns: AcVec<ColumnDesc>,
    kept: AcVec<u32>,
    selected: Option<Box<RowBatch, QdbAllocator>>,
    /// Reusable scratch for checking keyed long-window `add_rising` sharing before building blocks.
    keyed_order: KeyedOrderScratch,
    tier: Tier,
}

impl Staged {
    /// The values by position, once they moved there.
    fn describe(&self) -> Column {
        Column {
            values: self.values.row(0) as *const u8,
            symbols: self.symbols,
        }
    }
}

impl Renew for SliceRows {
    fn renew(&mut self, excess: &mut Excess) {
        self.begin(true);
        self.last_row_bytes = 0;
        self.step = Step::Done;
        self.blocks.renew(excess);
        self.builder = None;
        if let Some(selected) = &mut self.selected {
            selected.renew(excess);
            if excess.takes(size_of::<RowBatch>()) {
                self.selected = None;
            }
        }
        let Self {
            keys,
            spares,
            places,
            counts,
            failed,
            errors,
            texts,
            ..
        } = self;
        spares.iter_mut().for_each(|own| own.renew(excess));
        renew_all(&mut [keys, places, counts, failed, errors, texts], excess);
        let Self {
            columns,
            by_position,
            key_columns,
            kept,
            keyed_order,
            ..
        } = self;
        renew_all(&mut [key_columns, kept, keyed_order], excess);
        for (own, described) in columns.iter_mut().zip(by_position.iter_mut()) {
            own.symbols = 0;
            renew_all(&mut [&mut own.reader, &mut own.values], excess);
            *described = own.describe();
        }
    }
}

impl SliceRows {
    #[cfg(test)]
    pub fn new(
        spec: &SliceSpec,
        block_size: usize,
        allocator: &QdbAllocator,
    ) -> KernelResult<Self> {
        Self::create(spec, Blocks::new(block_size, allocator), allocator)
    }

    pub(crate) fn with_prefixes(
        spec: &SliceSpec,
        block_size: usize,
        prefixes: &PrefixPlan,
        allocator: &QdbAllocator,
    ) -> KernelResult<Self> {
        let blocks = Blocks::new_with_prefixes(block_size, prefixes, allocator)?;
        Self::create(spec, blocks, allocator)
    }

    fn create(spec: &SliceSpec, blocks: Blocks, allocator: &QdbAllocator) -> KernelResult<Self> {
        let count = spec.columns.len() + 1;
        let mut columns = AcVec::with_capacity_in(count, allocator.clone())?;
        let mut spares: AcVec<RowArray> = AcVec::new_in(allocator.clone());
        for &(column, ty) in spec.columns.iter().chain([&spec.time]) {
            let reader = ColumnReader::new(ty, allocator)?;
            let width = reader.vector().width();
            if !spares.iter().any(|spare| spare.stride() == width) {
                spares.push(RowArray::new(width, allocator)?)?;
            }
            let values = RowArray::new(width, allocator)?;
            columns.push(Staged { column, reader, values, symbols: 0 })?;
        }
        let has_variable = spec.columns.iter().any(|&(_, ty)| ty.is_variable());
        let mut own = Self {
            keys: SearchKeys::new(&spec.keys, allocator)?,
            columns,
            spares,
            places: AcVec::new_in(allocator.clone()),
            counts: AcVec::new_in(allocator.clone()),
            rows: 0,
            is_whole: true,
            copied_text_rows: 0,
            last_row_bytes: 0,
            has_variable,
            min_time: i64::MAX,
            max_time: i64::MIN,
            has_time_bounds: true,
            failed: AcVec::new_in(allocator.clone()),
            errors: CellErrors::new(allocator.clone()),
            texts: Arena::new(allocator.clone()),
            by_position: AcVec::with_capacity_in(count, allocator.clone())?,
            most_rows: 0,
            step: Step::Done,
            blocks,
            are_blocks_made: false,
            are_prefixes_made: false,
            has_tree_pending: false,
            builder: None,
            key_columns: AcVec::new_in(allocator.clone()),
            kept: AcVec::new_in(allocator.clone()),
            selected: None,
            keyed_order: KeyedOrderScratch::new(allocator),
            tier: Tier::detect(),
        };
        own.describe()?;
        Ok(own)
    }

    /// Forgets the rows, for a slice that begins. Unless `is_whole`, it gets the rows whose keys
    /// the next left batch has, and no others.
    pub fn begin(&mut self, is_whole: bool) {
        self.keys.clear();
        self.places.clear();
        self.counts.clear();
        (self.rows, self.most_rows, self.copied_text_rows) = (0, 0, 0);
        self.is_whole = is_whole;
        (self.min_time, self.max_time, self.has_time_bounds) = (i64::MAX, i64::MIN, true);
        (
            self.are_blocks_made,
            self.are_prefixes_made,
            self.has_tree_pending,
        ) = (false, false, false);
        self.blocks.set_tree_ready(false);
        self.blocks.set_prefixes_ready(false);
        self.blocks.bump_id();
        self.failed.clear();
        self.errors.clear();
        self.texts.clear();
        for spare in self.spares.iter_mut() {
            spare.clear();
        }
        for column in self.columns.iter_mut() {
            column.values.clear();
        }
        if let Some(limit) = self.by_position.allocator().query_limit() {
            let allocated = self.allocated_bytes();
            let free = self.by_position.allocator().free_share(1);
            let cap = (limit / 2).min(allocated.saturating_add(free) / 2);
            if allocated > cap || free < limit / 4 {
                let target = (limit / 4).min(cap / 2);
                if allocated > target {
                    let mut excess = Excess::new(allocated - target);
                    self.shrink_buffers(&mut excess);
                }
            }
            // Keep Arena chunks small relative to the query limit so a single text growth step
            // never grabs a 1 MiB chunk under a tight limit. Must run after `shrink_buffers`,
            // because `Arena::renew` resets `ahead` to `MAX_CHUNK`.
            self.texts.limit_chunks((limit / 16).max(4096));
        }
        self.step = Step::Place;
    }

    fn shrink_buffers(&mut self, excess: &mut Excess) {
        self.blocks.renew(excess);
        if let Some(selected) = &mut self.selected {
            selected.renew(excess);
            if excess.takes(size_of::<RowBatch>()) {
                self.selected = None;
            }
        }
        for spare in self.spares.iter_mut() {
            spare.renew(excess);
        }
        renew_all(
            &mut [&mut self.places, &mut self.counts, &mut self.texts],
            excess,
        );
        for (column, described) in self.columns.iter_mut().zip(self.by_position.iter_mut()) {
            column.values.renew(excess);
            *described = column.describe();
        }
    }

    /// Bytes currently held by the live data of this slice.
    fn data_bytes(&self) -> usize {
        let cols: usize = self
            .columns
            .iter()
            .map(|c| c.values.len().saturating_mul(c.values.stride()))
            .sum();
        cols.saturating_add(self.places.len().saturating_mul(size_of::<u32>()))
            .saturating_add(self.texts.taken())
    }

    /// Reusable buffer bytes already allocated inside this slice (and therefore already charged to
    /// the query's tracker).
    fn reusable_bytes(&self) -> usize {
        let cols: usize = self
            .columns
            .iter()
            .map(|c| c.values.capacity().saturating_mul(c.values.stride()))
            .sum();
        cols.saturating_add(self.places.capacity().saturating_mul(size_of::<u32>()))
            .saturating_add(self.texts.allocated())
    }

    /// Total buffer capacity allocated by this slice, including spares for `move_column`,
    /// key counts, and summary blocks.
    fn allocated_bytes(&self) -> usize {
        let spares: usize = self
            .spares
            .iter()
            .map(|s| s.capacity().saturating_mul(s.stride()))
            .sum();
        self.reusable_bytes()
            .saturating_add(spares)
            .saturating_add(self.counts.capacity().saturating_mul(size_of::<u32>()))
            .saturating_add(self.blocks.allocated_bytes())
    }

    /// Minimum fixed-size bytes per row stored in `columns` and `places`.
    fn fixed_row_bytes(&self, is_keyed: bool) -> usize {
        let cols: usize = self.columns.iter().map(|c| c.values.stride()).sum();
        cols.saturating_add(if is_keyed { size_of::<u32>() } else { 0 })
    }

    /// Extra per-row bytes needed by the largest `move_column` spare buffer when keyed.
    fn spare_row_bytes(&self, is_keyed: bool) -> usize {
        if !is_keyed {
            return 0;
        }
        self.spares.iter().map(|s| s.stride()).max().unwrap_or(0)
    }

    /// Additional bytes `move_column` will allocate for its spare buffers beyond current capacity.
    fn spare_needed_bytes(&self, is_keyed: bool) -> usize {
        if !is_keyed || self.rows == 0 {
            return 0;
        }
        self.spares
            .iter()
            .map(|s| {
                self.rows
                    .saturating_sub(s.capacity())
                    .saturating_mul(s.stride())
            })
            .sum()
    }

    /// Updates `slices` with a row budget derived from the query memory limit and this slice's
    /// actual memory usage (including copied texts and spare buffers needed by `move_column`).
    pub fn constrain_slices(&mut self, slices: &mut Slices, is_keyed: bool) {
        let allocator = self.by_position.allocator();
        let Some(limit) = allocator.query_limit() else {
            return;
        };
        let data = self.data_bytes();
        let spare = self.spare_needed_bytes(is_keyed);
        let free = allocator.free_share(1);
        let spendable = free.saturating_sub(limit / 4);
        let budget = self
            .reusable_bytes()
            .saturating_add(spendable / 2)
            .min(limit / 2);
        let fixed = self.fixed_row_bytes(is_keyed);
        let row_bytes = match self.texts.taken().checked_div(self.copied_text_rows) {
            Some(text_per_row) if text_per_row > 0 => {
                let observed = fixed.saturating_add(text_per_row);
                self.last_row_bytes = observed;
                observed
            }
            _ => self.last_row_bytes.max(fixed),
        };
        let effective = row_bytes
            .saturating_add(self.spare_row_bytes(is_keyed))
            .max(1);
        let row_limit = (budget / effective).max(1);
        slices.set_row_limit(Some(row_limit));
        let batch_limit = if self.has_variable && row_bytes <= fixed {
            // Probe unknown variable-size row width in bounded batches without truncating
            // `row_limit` itself, so lasting native or short-VARCHAR slices keep full slice
            // sizing and WindowBlocks while copied wide Parquet rows remain OOM-safe.
            Some((limit / (128 << 10)).clamp(4, BATCH_ROWS))
        } else {
            None
        };
        slices.set_batch_limit(batch_limit);
        if self.rows > 0
            && (data.saturating_add(spare).saturating_add(effective) > budget
                || data.saturating_add(spare) >= budget
                || spare >= free / 2
                || free.saturating_sub(effective) <= limit / 4)
        {
            slices.mark_full();
        }
    }

    /// Whether the slice has the rows of all keys, once it is [finished](SliceRows::finish).
    pub fn is_whole(&self) -> bool {
        self.is_whole
    }

    /// Whether the slice currently holds zero rows.
    pub fn is_empty(&self) -> bool {
        self.rows == 0
    }

    /// Whether every window `(from[i], to[i]]` is guaranteed to contain zero rows of this slice.
    pub fn is_disjoint_from(&self, (from, to): (&[i64], &[i64])) -> bool {
        if self.rows == 0 {
            return true;
        }
        if !self.has_time_bounds {
            return false;
        }
        let (min_time, max_time) = (self.min_time, self.max_time);
        from.iter()
            .zip(to.iter())
            .all(|(&f, &t)| f >= t || f >= max_time || t < min_time)
    }

    /// Reads the keys of a left batch, whose rows look for their rows in the slice. Those of a slice
    /// that begins have none yet. Returns the error of the first row whose key failed.
    ///
    /// # Safety
    /// As for [`SearchKeys::read_left`].
    pub unsafe fn read_left(
        &mut self,
        spec: &SliceSpec,
        table: &Table,
        columns: &[ColumnDesc],
        rows: usize,
    ) -> KernelResult<Option<CellError>> {
        let is_learning = self.step == Step::Place;
        // SAFETY: forwarded to the caller.
        unsafe {
            self.keys
                .read_left(&spec.keys, table, columns, rows, is_learning)
        }
    }

    /// Takes the next rows of the slice, at most [`BATCH_ROWS`], which are in time order. A byte
    /// of `lasting` that is not 0 promises that the texts of its column last as long as the
    /// driver.
    ///
    /// # Safety
    /// As for [`ColumnReader::read`]. The dictionaries last as long as the driver.
    pub unsafe fn push(
        &mut self,
        spec: &SliceSpec,
        columns: &[ColumnDesc],
        rows: usize,
        lasting: &[u8],
    ) -> KernelResult<()> {
        let first = self.rows;
        if self.step != Step::Place || rows > BATCH_ROWS || first + rows > u32::MAX as usize {
            return Err(KernelError::invalid("rows that a slice does not take"));
        }
        let mut kept = rows;
        if spec.is_keyed() {
            self.key_columns.clear();
            for &column in spec.key_columns.iter() {
                self.key_columns.push(column_of(columns, column)?)?;
            }
            self.places.resize(first + rows, 0)?;
            let (is_learning, numbers) = (self.is_whole, &mut self.places[first..]);
            // SAFETY: forwarded to the caller, here and below.
            unsafe {
                self.keys
                    .read_frame(&spec.keys, &self.key_columns, is_learning, numbers)
            }?;
            kept = self.count(first)?;
            self.places.truncate(first + kept);
        }
        if kept == 0 {
            return Ok(());
        }
        let Self {
            columns: own,
            selected,
            texts,
            errors,
            failed,
            min_time,
            max_time,
            has_time_bounds,
            ..
        } = self;
        let time_col = own.len().saturating_sub(1);
        let mut selected = if kept < rows {
            let allocator = self.kept.allocator();
            let batch = match selected {
                Some(batch) => &mut **batch,
                None => &mut **selected.insert(Box::try_new_in(
                    RowBatch::new(allocator),
                    allocator.clone(),
                )?),
            };
            batch.clear();
            // the list outlives the batch
            unsafe { batch.borrow_rows(self.kept.get(..kept).unwrap_or_default()) };
            Some(batch)
        } else {
            None
        };
        let mut copied_texts = false;
        for (at, own) in own.iter_mut().enumerate() {
            let mut desc = column_of(columns, own.column)?;
            if let Some(selected) = selected.as_deref_mut() {
                unsafe { selected.select(&desc) }?;
                desc = column_of(selected.columns(), at as u32)?;
            }
            unsafe { own.reader.read(&desc, own.column, kept, self.tier) }?;
            // a batch of NULLs may come without the dictionary
            if own.reader.ty() == SqlType::SYMBOL && desc.symbols != 0 {
                own.symbols = desc.symbols;
            }
            let is_lasting = lasting
                .get(own.column as usize)
                .is_some_and(|&byte| byte != 0);
            if own.reader.ty().is_variable() && !is_lasting {
                unsafe { own.reader.keep_texts(texts) }?;
                copied_texts = true;
            }
            own.values.extend(kept)?;
            let bytes = own.reader.vector().bytes();
            let target = own.values.row(first) as *mut u8;
            // the reader has a value for each row, and the array room for them
            unsafe { std::ptr::copy_nonoverlapping(bytes.as_ptr(), target, bytes.len()) };
            if at == time_col {
                let end = kept * size_of::<i64>();
                if !own.reader.errors().is_empty() || bytes.len() < end {
                    *has_time_bounds = false;
                } else if *has_time_bounds {
                    let first_t =
                        i64::from_ne_bytes(bytes[..size_of::<i64>()].try_into().unwrap_or([0; 8]));
                    let last_t = i64::from_ne_bytes(
                        bytes[end - size_of::<i64>()..end]
                            .try_into()
                            .unwrap_or([0; 8]),
                    );
                    if first_t == i64::MIN || last_t == i64::MIN || first_t > last_t {
                        *has_time_bounds = false;
                    } else {
                        *min_time = (*min_time).min(first_t);
                        *max_time = (*max_time).max(last_t);
                    }
                }
            }
            for error in own.reader.errors() {
                let row = first as u64 + error.row as u64;
                // SAFETY: the data of the error lies in the batch, which is still there.
                let error = unsafe { keep_error(errors, *error) }?;
                failed.push(Failed { row, field: at as u32, error })?;
            }
        }
        if copied_texts {
            self.copied_text_rows += kept;
        }
        self.rows += kept;
        Ok(())
    }

    /// Counts the rows of each key, from the row `first` on, whose keys have their numbers. Lists
    /// the rows with a number in `kept`, moves their numbers together, and returns how many they are.
    fn count(&mut self, first: usize) -> KernelResult<usize> {
        let Self { keys, places, counts, kept, tier, .. } = self;
        if counts.len() <= keys.count() {
            counts.resize(keys.count() + 1, 0)?;
        }
        let numbers = places.get_mut(first..).unwrap_or_default();
        let has_number = |numbers: u32x8, _| numbers.simd_ne(u32x8::splat(NO_NUMBER)).to_bitmask();
        list_rows(*tier, numbers, 0, Passing::default(), kept, has_number)?;
        if kept.len() < numbers.len() {
            counts[0] += (numbers.len() - kept.len()) as u32;
            for (at, &row) in kept.iter().enumerate() {
                numbers[at] = numbers[row as usize];
            }
        }
        for &number in numbers.iter().take(kept.len()) {
            counts[number as usize + 1] += 1;
        }
        Ok(kept.len())
    }

    /// Goes on to bring the rows of the slice to their positions once it has all, or to make the
    /// blocks. Returns [`Progress::NotDone`] until that is done, and [`Progress::DoneEarly`] then.
    pub fn finish(&mut self, spec: &WindowSpec) -> KernelResult<Progress> {
        self.step = match self.step {
            Step::Place => {
                if self.place(spec.slices()?.is_keyed())? {
                    Step::Move(0)
                } else {
                    self.sort_failed(false);
                    self.describe()?;
                    Step::Done
                }
            }
            Step::Move(column) => {
                self.move_column(column)?;
                if column + 1 < self.columns.len() {
                    Step::Move(column + 1)
                } else {
                    self.sort_failed(true);
                    self.describe()?;
                    Step::Done
                }
            }
            Step::BuildPrefix(entry) => self.build_prefix(entry)?,
            Step::Build(task) => self.build(spec, task)?,
            Step::Done => return Ok(Progress::DoneEarly),
        };
        Ok(Progress::NotDone)
    }

    /// Finds the position of each row, and returns whether some row is elsewhere.
    fn place(&mut self, is_keyed: bool) -> KernelResult<bool> {
        self.most_rows = self.rows;
        if !is_keyed {
            return Ok(false);
        }
        // a key of the left batch may have no row
        self.counts.resize(self.keys.count() + 1, 0)?;
        self.is_whole |= self.counts[0] == 0;
        self.counts[0] = 0;
        let most = self.counts.iter().fold(0, |most, &count| most.max(count));
        let has_many = (most as usize) < self.rows;
        self.most_rows = most as usize;
        let mut end = 0;
        for count in self.counts.iter_mut() {
            let start = end;
            end += *count;
            // the rows of a key move its entry to its end
            *count = if has_many { start } else { end };
        }
        if has_many {
            for place in self.places.iter_mut() {
                let next = &mut self.counts[*place as usize + 1];
                *place = *next;
                *next += 1;
            }
        }
        Ok(has_many)
    }

    /// Moves the values of a column to the positions of their rows.
    fn move_column(&mut self, column: usize) -> KernelResult<()> {
        let Self { columns, spares, places, .. } = self;
        let values = columns.get_mut(column).map(|own| &mut own.values);
        let values = values.ok_or_else(no_column)?;
        let mut spares = spares.iter_mut();
        let spare = spares.find(|spare| spare.stride() == values.stride());
        let spare = spare.ok_or_else(no_column)?;
        spare.clear();
        spare.extend(values.len())?;
        // SAFETY: both arrays have as many rows as there are places, and each row has another one.
        unsafe { scatter(values, places, spare) }?;
        std::mem::swap(values, spare);
        Ok(())
    }

    /// Brings the values that failed in the order of the positions of their rows.
    fn sort_failed(&mut self, has_moved: bool) {
        let Self { failed, places, .. } = self;
        if has_moved {
            for cell in failed.iter_mut() {
                cell.row = places[cell.row as usize] as u64;
            }
        }
        failed.sort_unstable_by_key(|cell| (cell.row, cell.field));
    }

    /// Begins to make the prefix arrays and/or blocks, unless the slice had them made before, if
    /// `windows` gain from them: a block costs about as much as its rows in a window that adds
    /// them all up, and windows that [share their rows](shares_rows) need none. Returns whether
    /// [`SliceRows::finish`] has to go on.
    pub fn begin_blocks(
        &mut self,
        spec: &WindowSpec,
        windows: &[Range<usize>],
    ) -> KernelResult<bool> {
        let (wants_prefixes, wants_blocks) = {
            let pos = self.positions();
            (
                !self.are_prefixes_made && has_prefixes(spec, &pos),
                !self.are_blocks_made && has_blocks(spec, &pos),
            )
        };
        let total_window_rows: usize = windows.iter().map(Range::len).sum();

        let mut start_prefix = false;
        if wants_prefixes && (total_window_rows > self.rows || self.is_whole) {
            let fits = {
                let allocator = self.by_position.allocator();
                allocator.query_limit().is_none_or(|limit| {
                    let needed = self.blocks.prefixes_raw().additional_bytes(self.rows);
                    needed == 0 || allocator.has_room(needed.saturating_add(limit / 8))
                })
            };
            if fits {
                self.are_prefixes_made = true;
                self.blocks.prefixes_mut().reset(self.rows)?;
                start_prefix = self.blocks.prefixes_raw().entry_count() > 0;
            }
        }

        let has_or_will_have_prefixes = start_prefix || self.blocks.prefixes().is_some();
        let mut start_tree = false;
        if wants_blocks && (has_or_will_have_prefixes || !spec.has_prefix_arrays()) {
            let long_sum: usize = windows
                .iter()
                .map(Range::len)
                .filter(|&rows| rows >= 2 * BLOCK)
                .sum();
            let is_all_over_ranges = spec
                .block_calls()
                .all(|(_, call)| call.over_ranges().is_some());
            let is_shared = if !is_all_over_ranges {
                false
            } else if shares_rows(windows, true) {
                true
            } else if spec.source.is_keyed() {
                let left_keys = (self.keys.left(), self.keys.count());
                self.keyed_order.try_order(windows, Some(left_keys), true)?
            } else {
                false
            };
            if long_sum > self.rows && !is_shared {
                let fits = {
                    let allocator = self.by_position.allocator();
                    allocator.query_limit().is_none_or(|limit| {
                        let needed = self.blocks.additional_bytes(self.rows);
                        needed == 0 || allocator.has_room(needed.saturating_add(limit / 8))
                    })
                };
                if fits {
                    self.are_blocks_made = true;
                    self.blocks.reset(self.rows)?;
                    if self.builder.is_none() {
                        self.builder = Some(BlockDriver::new(spec, self.by_position.allocator())?);
                    }
                    start_tree = self.blocks.tasks() > 0;
                }
            }
        }

        self.has_tree_pending = start_tree;
        if start_prefix {
            self.step = Step::BuildPrefix(0);
            Ok(true)
        } else if start_tree {
            self.step = Step::Build(0);
            Ok(true)
        } else {
            Ok(false)
        }
    }

    /// Populates one prefix-sum entry and advances to the next entry or segment-tree build.
    fn build_prefix(&mut self, entry: usize) -> KernelResult<Step> {
        let rows = positions_of(&self.by_position, self.rows, &self.failed, self.most_rows);
        // SAFETY: `begin_blocks` reset prefix buffers to `self.rows` and this driver has exclusive access.
        unsafe { self.blocks.prefixes_raw().build_entry(entry, &rows) }?;
        if entry + 1 < self.blocks.prefixes_raw().entry_count() {
            return Ok(Step::BuildPrefix(entry + 1));
        }
        self.blocks.set_prefixes_ready(true);
        if self.has_tree_pending {
            self.has_tree_pending = false;
            Ok(Step::Build(0))
        } else {
            Ok(Step::Done)
        }
    }

    /// Makes the blocks of a task, and returns what comes next. Without the blocks, windows add
    /// all of their rows up, and fail when a total passes the range of its type.
    fn build(&mut self, spec: &WindowSpec, task: usize) -> KernelResult<Step> {
        let Self { blocks, builder: Some(builder), .. } = self else {
            return Ok(Step::Done);
        };
        let rows = positions_of(&self.by_position, self.rows, &self.failed, self.most_rows);
        if !builder.build(spec, blocks, &rows, task)? {
            return Ok(Step::Done);
        }
        if task + 1 < blocks.tasks() {
            return Ok(Step::Build(task + 1));
        }
        let is_usable = builder.link_top(spec, blocks)?;
        blocks.set_tree_ready(is_usable);
        Ok(Step::Done)
    }

    fn describe(&mut self) -> KernelResult<()> {
        self.by_position.clear();
        let columns = self.columns.iter().map(Staged::describe);
        Ok(self.by_position.extend(columns)?)
    }

    /// The rows of the slice, once it has them.
    pub fn positions(&self) -> Positions<'_> {
        positions_of(&self.by_position, self.rows, &self.failed, self.most_rows)
    }

    /// The summary (segment-tree blocks, prefix arrays, and slice snapshot ID), see
    /// [`SliceRows::begin_blocks`].
    pub fn blocks(&self) -> Option<&Blocks> {
        Some(&self.blocks)
    }

    /// Left-batch key numbers and total key count for keyed window reordering.
    pub fn left_keys(&self) -> (&[u32], usize) {
        (self.keys.left(), self.keys.count())
    }

    /// The positions of the rows of the key of each left row, none for a key without rows.
    pub fn of_left(&self) -> impl Iterator<Item = Range<usize>> + '_ {
        let end_of = |number: usize| self.counts.get(number).map_or(0, |&end| end as usize);
        self.keys.left().iter().map(move |&number| match number {
            NO_NUMBER => 0..0,
            number => end_of(number as usize)..end_of(number as usize + 1),
        })
    }
}

/// The rows whose columns are `columns`, of which the last one has the times.
fn positions_of<'a>(
    columns: &'a [Column],
    rows: usize,
    failed: &'a [Failed],
    most_rows: usize,
) -> Positions<'a> {
    let Some((times, columns)) = columns.split_last() else {
        return Positions { times: &[], columns, failed, most_rows };
    };
    // SAFETY: the array has the time of each row.
    let times = unsafe { std::slice::from_raw_parts(times.values.cast(), rows) };
    Positions { times, columns, failed, most_rows }
}

#[cold]
fn no_column() -> KernelError {
    KernelError::invalid("a slice without one of its columns")
}

fn column_of(columns: &[ColumnDesc], column: u32) -> KernelResult<ColumnDesc> {
    columns.get(column as usize).copied().ok_or_else(no_column)
}

/// Writes the value of each row of `values` to its place in `target`.
///
/// # Safety
/// There is a place for each row, which is a row of `target` that no other one has, and the rows
/// of both arrays are values.
unsafe fn scatter(values: &RowArray, places: &[u32], target: &RowArray) -> KernelResult<()> {
    let (from, to) = (values.row(0), target.row(0));
    with_value!(values.stride(), T => {
        for (row, &place) in places.iter().enumerate() {
            // SAFETY: forwarded to the caller.
            unsafe { (to as *mut T).add(place as usize).write((from as *const T).add(row).read()) };
        }
        Ok(())
    })
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::allocator::TestAllocatorState;
    use crate::kernel::expr::tests::fixed;
    use crate::kernel::symbol_map::SymbolMapDesc;

    /// The numbers of the rows that a slice has for each left row, which looks for those of its
    /// key.
    fn rows_of_left(slice: &SliceRows) -> Vec<Vec<i64>> {
        let rows = slice.positions();
        let number = |at: usize| unsafe { (rows.columns[0].values as *const i64).add(at).read() };
        slice
            .of_left()
            .map(|own| own.map(number).collect())
            .collect()
    }

    /// The slices of a driver, one after the other: only one that serves later batches, too,
    /// has the rows of keys that its left batch lacks.
    #[test]
    fn a_slice_of_one_batch_has_the_rows_of_its_keys() {
        let tas = TestAllocatorState::new();
        let allocator = &tas.allocator();
        let parts = SliceParts {
            keys: &[KeyPart { ty: SqlType::INT, is_null_equal: true }],
            left: &[0],
            right: &[0],
            columns: &[(1, SqlType::LONG)],
            time: (2, SqlType::TIMESTAMP_MICRO),
            frame_time: 2,
        };
        let spec = SliceSpec::new(parts, allocator).unwrap();
        // SAFETY: there is no symbol map.
        let table = unsafe { Table::new(&[], &[SymbolMapDesc::default()], allocator) }.unwrap();
        let mut slice = SliceRows::new(&spec, 64, allocator).unwrap();
        let keys = [7, 5, 7, 9, 5, 7];
        let numbers = [0i64, 1, 2, 3, 4, 5];
        let right = [
            fixed(SqlType::INT, &keys),
            fixed(SqlType::LONG, &numbers),
            fixed(SqlType::TIMESTAMP_MICRO, &numbers),
        ];
        for (is_whole, left, rows, expected) in [
            (false, [5, 8, 5], 2, vec![vec![1, 4], vec![], vec![1, 4]]),
            (true, [5, 8, 5], 6, vec![vec![1, 4], vec![], vec![1, 4]]),
            (false, [9, 7, 9], 4, vec![vec![3], vec![0, 2, 5], vec![3]]),
            // the slice has no row
            (false, [1, 2, 3], 0, vec![vec![]; 3]),
        ] {
            slice.begin(is_whole);
            // SAFETY: the columns are there for the calls.
            unsafe {
                let left = [fixed(SqlType::INT, &left)];
                let failure = slice.read_left(&spec, &table, &left, 3).unwrap();
                assert!(failure.is_none());
                // the rows come in two batches
                slice.push(&spec, &right, 4, &[]).unwrap();
                let rest = [
                    fixed(SqlType::INT, &keys[4..]),
                    fixed(SqlType::LONG, &numbers[4..]),
                    fixed(SqlType::TIMESTAMP_MICRO, &numbers[4..]),
                ];
                slice.push(&spec, &rest, 2, &[]).unwrap();
            }
            if slice.place(true).unwrap() {
                for column in 0..slice.columns.len() {
                    slice.move_column(column).unwrap();
                }
            }
            slice.describe().unwrap();
            assert_eq!(slice.positions().times.len(), rows);
            assert_eq!(slice.is_whole(), is_whole);
            assert_eq!(rows_of_left(&slice), expected);
        }
    }

    #[test]
    fn constrain_slices_skips_mark_full_when_empty_scales_probe_and_shrinks_blocks() {
        let tas = TestAllocatorState::new().with_memory_tracker();
        let limit = 512 << 10; // 512 KiB -> variable probe = (512 KiB / 64 KiB).clamp(4, 64) = 8
        tas.set_tracker_limit(limit);
        let allocator = &tas.allocator();
        let parts = SliceParts {
            keys: &[KeyPart { ty: SqlType::INT, is_null_equal: true }],
            left: &[0],
            right: &[0],
            columns: &[(1, SqlType::VARCHAR)],
            time: (2, SqlType::TIMESTAMP_MICRO),
            frame_time: 2,
        };
        let spec = SliceSpec::new(parts, allocator).unwrap();
        let mut slice = SliceRows::new(&spec, 256, allocator).unwrap();
        let mut slices = Slices::new(2, allocator);
        slices.begin((&[0, 10], &[5, 20]), 2, false).unwrap();

        // Even when concurrent pressure leaves free <= limit / 4 (budget == 0) at begin(),
        // constrain_slices must NOT mark_full() while slice.rows == 0.
        let mut pressure = AcVec::<u8>::new_in(allocator.clone());
        pressure.resize((limit * 3) / 4 + 4_096, 0).unwrap();
        slice.begin(false);
        slice.constrain_slices(&mut slices, true);
        assert!(
            !slices.is_memory_full(),
            "constrain_slices must not call mark_full() before reading any rows"
        );
        // Variable-width probe scales `batch_limit` down without truncating `row_limit`.
        assert!(
            slices.batch_limit().is_some_and(|cap| cap <= 8),
            "expected scaled variable-width batch probe <= 8, got {:?}",
            slices.batch_limit()
        );
        drop(pressure);

        // Under a generous 256 MiB limit on a variable-width slice, `row_limit` must NOT
        // be capped to 64 rows (so lasting native / short-VARCHAR slices keep full slice sizing).
        tas.set_tracker_limit(256 << 20);
        slice.begin(false);
        slice.constrain_slices(&mut slices, true);
        assert!(
            slices.row_limit().is_some_and(|cap| cap > 100_000),
            "expected generous row_limit > 100_000 under 256 MiB limit, got {:?}",
            slices.row_limit()
        );
        assert_eq!(slices.batch_limit(), Some(BATCH_ROWS));
        tas.set_tracker_limit(limit);

        // Blocks and counts capacity are accounted for in allocated_bytes() and shrunk on begin().
        slice.counts.resize(1_024, 0).unwrap();
        slice.blocks.reset(4_096).unwrap();
        let blocks_before = slice.blocks.allocated_bytes();
        assert!(blocks_before > 0);
        assert!(
            slice.allocated_bytes() >= blocks_before + slice.counts.capacity() * size_of::<u32>(),
            "allocated_bytes() must include blocks and counts"
        );
        // Tightening limit below allocated_bytes() causes begin() to shrink blocks cleanly.
        tas.set_tracker_limit(blocks_before.max(64 << 10));
        slice.begin(false);
        assert!(
            slice.blocks.allocated_bytes() < blocks_before,
            "expected begin() to shrink blocks (before={blocks_before}, after={})",
            slice.blocks.allocated_bytes()
        );
        drop((slices, slice, spec));
        assert_eq!(tas.rss_mem_used(), 0);
    }

    #[test]
    fn table_slice_driver_prefixes_blocks_disjoint_prevailing_and_multi_slice_text_distinct() {
        use crate::kernel::agg::create::Function;
        use crate::kernel::expr::tests::layouts::Column as FixtureColumn;
        use crate::kernel::fixtures::Cell;
        use crate::kernel::progress::Progress;
        use crate::kernel::row_store::RowBatch;
        use crate::kernel::time::reach::Reach;
        use crate::kernel::time::window::driver::WindowDriver;
        use crate::kernel::time::window::frames::{FrameParts, Prevailing};
        use crate::kernel::time::window::prevailing::PrevailingParts;
        use crate::kernel::time::window::{Source, WindowCall, WindowSpec};
        use std::collections::HashSet;
        use std::sync::Arc;

        // (a) Source::Table with mixed SUM(LONG) (prefix) + SUM(DOUBLE) (block) over > 2*BLOCK rows:
        //     Exercises begin_blocks -> Step::BuildPrefix -> Step::Build and WindowDriver::finish_slice
        //     transitioning `has_prefixes: false -> true` on Batch 0 and reusing prefixes on Batch 1.
        {
            let tas = TestAllocatorState::new();
            let alloc = tas.allocator();
            let slice_spec = SliceSpec::new(
                SliceParts {
                    keys: &[],
                    left: &[],
                    right: &[],
                    columns: &[(1, SqlType::LONG), (2, SqlType::DOUBLE)],
                    time: (0, SqlType::TIMESTAMP_MICRO),
                    frame_time: 0,
                },
                &alloc,
            )
            .unwrap();
            let calls = [
                WindowCall {
                    function: Function::CountStar,
                    args: &[],
                    condition: None,
                    result: SqlType::LONG,
                    params: &[],
                    position: 10,
                },
                WindowCall {
                    function: Function::Sum,
                    args: &[0],
                    condition: None,
                    result: SqlType::LONG,
                    params: &[],
                    position: 20,
                },
                WindowCall {
                    function: Function::Sum,
                    args: &[1],
                    condition: None,
                    result: SqlType::DOUBLE,
                    params: &[],
                    position: 30,
                },
            ];
            let spec = Arc::try_new_in(
                WindowSpec::new(
                    Source::Table(slice_spec),
                    FrameParts {
                        time: (0, SqlType::TIMESTAMP_MICRO),
                        before: Reach::Constant(800),
                        after: Reach::Constant(0),
                        prevailing: Prevailing::Nowhere,
                    },
                    None,
                    None,
                    &calls,
                    &alloc,
                )
                .unwrap(),
                alloc.clone(),
            )
            .unwrap();
            let table = unsafe { Table::new(&[], &[], &alloc) }.unwrap();
            let mut drv = WindowDriver::new(Arc::clone(&spec), &alloc).unwrap();
            let mut out = RowBatch::new(&alloc);
            let mut slice_batch = RowBatch::new(&alloc);

            const N: usize = 128;
            let r_ts: Vec<i64> = (1..=N as i64).map(|i| i * 10).collect();
            let r_l: Vec<i64> = (1..=N as i64).collect();
            let r_d: Vec<f64> = (1..=N as i64).map(|i| i as f64 * 0.5).collect();
            let r_cols = [
                fixed(SqlType::TIMESTAMP_MICRO, &r_ts),
                fixed(SqlType::LONG, &r_l),
                fixed(SqlType::DOUBLE, &r_d),
            ];

            // Batch 0: ingests the slice, transitions finish_slice through Step::BuildPrefix -> Step::Build!
            let l_ts0: Vec<i64> = (50..90i64).map(|i| i * 10).collect();
            let l_cols0 = [fixed(SqlType::TIMESTAMP_MICRO, &l_ts0)];
            unsafe {
                let is_new = drv.begin_slice(&table, &l_cols0, l_ts0.len()).unwrap();
                assert!(is_new);
                assert_eq!(
                    drv.slices()
                        .unwrap()
                        .next(&table, &mut slice_batch)
                        .unwrap(),
                    Progress::DoneEarly
                );
                drv.push_slice(&r_cols, N, &[0u8; 3]).unwrap();
                let mut build_steps = 0usize;
                loop {
                    match drv.finish_slice().unwrap() {
                        Progress::NotDone => build_steps += 1,
                        Progress::DoneEarly => break,
                        other => panic!("unexpected finish_slice progress: {other:?}"),
                    }
                }
                assert!(
                    build_steps >= 2,
                    "expected BuildPrefix + Build steps in finish_slice, got {build_steps}"
                );
                loop {
                    match drv.next(None, &mut out).unwrap() {
                        Progress::NotDone => {}
                        Progress::HasOutput => break,
                        other => panic!("unexpected next progress: {other:?}"),
                    }
                }
            }
            let got_l0 = unsafe {
                std::slice::from_raw_parts(out.columns()[2].data as *const i64, l_ts0.len())
            };
            let got_d0 = unsafe {
                std::slice::from_raw_parts(out.columns()[3].data as *const f64, l_ts0.len())
            };
            for (idx, &t) in l_ts0.iter().enumerate() {
                let lo = r_ts.partition_point(|&x| x < t - 800);
                let hi = r_ts.partition_point(|&x| x <= t);
                let exp_l: i64 = r_l[lo..hi].iter().sum();
                let exp_d: f64 = r_d[lo..hi].iter().sum();
                assert_eq!(got_l0[idx], exp_l);
                assert!((got_d0[idx] - exp_d).abs() < 1e-9);
            }

            // Batch 1 inside Batch 0's slice range reuses already-built Prefixes and Blocks.
            let l_ts1: Vec<i64> = (55..85i64).map(|i| i * 10).collect();
            let l_cols1 = [fixed(SqlType::TIMESTAMP_MICRO, &l_ts1)];
            unsafe {
                let is_new = drv.begin_slice(&table, &l_cols1, l_ts1.len()).unwrap();
                assert!(!is_new);
                assert_eq!(drv.finish_slice().unwrap(), Progress::DoneEarly);
                loop {
                    match drv.next(None, &mut out).unwrap() {
                        Progress::NotDone => {}
                        Progress::HasOutput => break,
                        other => panic!("unexpected next progress: {other:?}"),
                    }
                }
            }
            let got_l1 = unsafe {
                std::slice::from_raw_parts(out.columns()[2].data as *const i64, l_ts1.len())
            };
            for (idx, &t) in l_ts1.iter().enumerate() {
                let lo = r_ts.partition_point(|&x| x < t - 800);
                let hi = r_ts.partition_point(|&x| x <= t);
                let exp_l: i64 = r_l[lo..hi].iter().sum();
                assert_eq!(got_l1[idx], exp_l);
            }
            drop((slice_batch, out, drv, table, spec));
            assert_eq!(tas.rss_mem_used(), 0);
        }

        // (b) Source::Table `is_disjoint_from` / `is_all_empty` with Prevailing::InLeft + Prefixes.
        {
            let tas = TestAllocatorState::new();
            let alloc = tas.allocator();
            let slice_spec = SliceSpec::new(
                SliceParts {
                    keys: &[],
                    left: &[],
                    right: &[],
                    columns: &[(1, SqlType::LONG)],
                    time: (0, SqlType::TIMESTAMP_MICRO),
                    frame_time: 0,
                },
                &alloc,
            )
            .unwrap();
            let calls = [
                WindowCall {
                    function: Function::CountStar,
                    args: &[],
                    condition: None,
                    result: SqlType::LONG,
                    params: &[],
                    position: 10,
                },
                WindowCall {
                    function: Function::Count,
                    args: &[0],
                    condition: None,
                    result: SqlType::LONG,
                    params: &[],
                    position: 20,
                },
                WindowCall {
                    function: Function::Sum,
                    args: &[0],
                    condition: None,
                    result: SqlType::LONG,
                    params: &[],
                    position: 30,
                },
                WindowCall {
                    function: Function::Avg,
                    args: &[0],
                    condition: None,
                    result: SqlType::DOUBLE,
                    params: &[],
                    position: 40,
                },
            ];
            let spec = Arc::try_new_in(
                WindowSpec::new(
                    Source::Table(slice_spec),
                    FrameParts {
                        time: (0, SqlType::TIMESTAMP_MICRO),
                        before: Reach::Constant(100),
                        after: Reach::Constant(0),
                        prevailing: Prevailing::InLeft,
                    },
                    Some(PrevailingParts { time: 2, values: &[1] }),
                    None,
                    &calls,
                    &alloc,
                )
                .unwrap(),
                alloc.clone(),
            )
            .unwrap();
            let table = unsafe { Table::new(&[], &[], &alloc) }.unwrap();
            let mut drv = WindowDriver::new(Arc::clone(&spec), &alloc).unwrap();
            let mut out = RowBatch::new(&alloc);
            let mut slice_batch = RowBatch::new(&alloc);

            // Slice holds right rows at ts = 1000..1090, while Batch 0's read span covers [50..1090].
            let r_ts: Vec<i64> = (0..10i64).map(|i| 1_000 + i * 10).collect();
            let r_l: Vec<i64> = (1..=10i64).collect();
            let r_cols = [
                fixed(SqlType::TIMESTAMP_MICRO, &r_ts),
                fixed(SqlType::LONG, &r_l),
            ];
            let l_ts0: Vec<i64> = (150..=1_090i64).step_by(50).collect();
            let l_pv0: Vec<i64> = vec![100i64; l_ts0.len()];
            let l_pt0: Vec<i64> = vec![50i64; l_ts0.len()];
            let l_cols0 = [
                fixed(SqlType::TIMESTAMP_MICRO, &l_ts0),
                fixed(SqlType::LONG, &l_pv0),
                fixed(SqlType::TIMESTAMP_MICRO, &l_pt0),
            ];
            unsafe {
                assert!(drv.begin_slice(&table, &l_cols0, l_ts0.len()).unwrap());
                assert_eq!(
                    drv.slices()
                        .unwrap()
                        .next(&table, &mut slice_batch)
                        .unwrap(),
                    Progress::DoneEarly
                );
                drv.push_slice(&r_cols, 10, &[0u8; 2]).unwrap();
                while drv.finish_slice().unwrap() == Progress::NotDone {}
                while drv.next(None, &mut out).unwrap() == Progress::NotDone {}
            }
            // Batch 1 lies inside Batch 0's read span [50..1090] (`is_new == false`), yet is
            // disjoint from the slice's right rows [1000..1090] (`is_disjoint_from == true`) ->
            // sets `is_all_empty = true` with `Prevailing::InLeft` while `Prefixes` are ready!
            let l_ts1 = [150i64, 160, 170];
            let l_pv1 = [42i64, i64::MIN, 99];
            let l_pt1 = [10i64, 10, i64::MIN];
            let l_cols1 = [
                fixed(SqlType::TIMESTAMP_MICRO, &l_ts1),
                fixed(SqlType::LONG, &l_pv1),
                fixed(SqlType::TIMESTAMP_MICRO, &l_pt1),
            ];
            unsafe {
                let is_new = drv.begin_slice(&table, &l_cols1, 3).unwrap();
                assert!(!is_new);
                assert_eq!(drv.finish_slice().unwrap(), Progress::DoneEarly);
                loop {
                    match drv.next(None, &mut out).unwrap() {
                        Progress::NotDone => {}
                        Progress::HasOutput => break,
                        other => panic!("unexpected progress: {other:?}"),
                    }
                }
            }
            let stars =
                unsafe { std::slice::from_raw_parts(out.columns()[3].data as *const i64, 3) };
            let cnts =
                unsafe { std::slice::from_raw_parts(out.columns()[4].data as *const i64, 3) };
            let sums =
                unsafe { std::slice::from_raw_parts(out.columns()[5].data as *const i64, 3) };
            let avgs =
                unsafe { std::slice::from_raw_parts(out.columns()[6].data as *const f64, 3) };
            assert_eq!(stars, &[1, 1, 0]);
            assert_eq!(cnts, &[1, 0, 0]);
            assert_eq!(sums, &[42, i64::MIN, i64::MIN]);
            assert_eq!(avgs[0], 42.0);
            assert!(avgs[1].is_nan());
            assert!(avgs[2].is_nan());
            drop((slice_batch, out, drv, table, spec));
            assert_eq!(tas.rss_mem_used(), 0);
        }

        // (c) Multi-slice `SliceRows` transitions with non-lasting VARCHAR & STRING `COUNT(DISTINCT)`
        //     under a tight `query_limit`: eager `totals.invalidate_sliding` frees Slice 1's carried
        //     map and clears stale `TextKey` pointers before Slice 2 ingest.
        for single_call in [true, false] {
            let tas = TestAllocatorState::new().with_memory_tracker();
            tas.set_tracker_limit(512 << 10);
            let alloc = tas.allocator();
            let slice_spec = SliceSpec::new(
                SliceParts {
                    keys: &[],
                    left: &[],
                    right: &[],
                    columns: &[(1, SqlType::VARCHAR), (2, SqlType::STRING)],
                    time: (0, SqlType::TIMESTAMP_MICRO),
                    frame_time: 0,
                },
                &alloc,
            )
            .unwrap();
            let all_calls = [
                WindowCall {
                    function: Function::CountDistinct,
                    args: &[0],
                    condition: None,
                    result: SqlType::LONG,
                    params: &[],
                    position: 10,
                },
                WindowCall {
                    function: Function::CountDistinct,
                    args: &[1],
                    condition: None,
                    result: SqlType::LONG,
                    params: &[],
                    position: 20,
                },
            ];
            let calls = if single_call {
                &all_calls[..1]
            } else {
                &all_calls[..]
            };
            let spec = Arc::try_new_in(
                WindowSpec::new(
                    Source::Table(slice_spec),
                    FrameParts {
                        time: (0, SqlType::TIMESTAMP_MICRO),
                        before: Reach::Constant(10_000),
                        after: Reach::Constant(0),
                        prevailing: Prevailing::Nowhere,
                    },
                    None,
                    None,
                    calls,
                    &alloc,
                )
                .unwrap(),
                alloc.clone(),
            )
            .unwrap();
            let table = unsafe { Table::new(&[], &[], &alloc) }.unwrap();
            let mut drv = WindowDriver::new(Arc::clone(&spec), &alloc).unwrap();
            let mut out = RowBatch::new(&alloc);

            // Two disjoint slices, each with 400 rows of non-inline (> 6B) non-lasting text values.
            // Slice 0 has 150 distinct VARCHARs; Slice 1 has 30 distinct VARCHARs so any stale
            // carried state across `blocks.bump_id()` would immediately fail the count check.
            for slice_idx in 0..2usize {
                let base_t = (slice_idx as i64) * 100_000;
                let n = 400usize;
                let vc_mod = if slice_idx == 0 { 150 } else { 30 };
                let str_mod = if slice_idx == 0 { 120 } else { 25 };
                let r_ts: Vec<i64> = (0..n as i64).map(|i| base_t + i * 10).collect();
                let vc_cells: Vec<Cell> = (0..n)
                    .map(|i| {
                        Some(format!("slice{slice_idx}_long_vc_key_{}", i % vc_mod).into_bytes())
                    })
                    .collect();
                let str_cells: Vec<Cell> = (0..n)
                    .map(|i| {
                        let s = format!("slice{slice_idx}_long_str_{}", i % str_mod);
                        Some(
                            s.encode_utf16()
                                .flat_map(|u| u.to_le_bytes())
                                .collect::<Vec<u8>>(),
                        )
                    })
                    .collect();
                let vc_col = FixtureColumn::varchar(&vc_cells);
                let str_col = FixtureColumn::strings(&str_cells);
                let r_cols = [
                    fixed(SqlType::TIMESTAMP_MICRO, &r_ts),
                    vc_col.desc(),
                    str_col.desc(),
                ];
                let l_ts = [base_t + 1_000, base_t + 3_990];
                let l_cols = [fixed(SqlType::TIMESTAMP_MICRO, &l_ts)];
                unsafe {
                    assert!(drv.begin_slice(&table, &l_cols, 2).unwrap());
                    // Non-lasting (`lasting = &[0, 0, 0]`) forces text copying into SliceRows' arena.
                    drv.push_slice(&r_cols, n, &[0u8; 3]).unwrap();
                    // Drop source column buffers immediately after push_slice to prove non-lasting copy!
                    drop((vc_col, str_col));
                    while drv.finish_slice().unwrap() == Progress::NotDone {}
                    loop {
                        match drv.next(None, &mut out).unwrap() {
                            Progress::NotDone => {}
                            Progress::HasOutput => break,
                            other => panic!("unexpected progress: {other:?}"),
                        }
                    }
                }
                let got_vc =
                    unsafe { std::slice::from_raw_parts(out.columns()[1].data as *const i64, 2) };
                for (idx, &t) in l_ts.iter().enumerate() {
                    let lo = r_ts.partition_point(|&x| x < t - 10_000);
                    let hi = r_ts.partition_point(|&x| x <= t);
                    let exp_vc: HashSet<&[u8]> = vc_cells[lo..hi]
                        .iter()
                        .filter_map(|c| c.as_deref())
                        .collect();
                    assert_eq!(got_vc[idx], exp_vc.len() as i64);
                    if !single_call {
                        let got_str = unsafe {
                            std::slice::from_raw_parts(out.columns()[2].data as *const i64, 2)
                        };
                        let exp_str: HashSet<&[u8]> = str_cells[lo..hi]
                            .iter()
                            .filter_map(|c| c.as_deref())
                            .collect();
                        assert_eq!(got_str[idx], exp_str.len() as i64);
                    }
                }
            }
            drop((out, drv, table, spec));
            assert_eq!(tas.rss_mem_used(), 0);
            assert_eq!(tas.tracker_used(), 0);
        }
    }
}
