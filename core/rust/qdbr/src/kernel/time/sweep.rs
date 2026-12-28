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

//! The inputs of a sweep: a join that reads both sides at once, in time order, and needs
//! of the rows behind it only the last one of each key.
//!
//! An [`Input`] keeps the rows of its side from their batch on until the sweep has passed
//! them and a later one of their key, and [`Input::forget`] drops the others once they are
//! as many as those it needs. [`Numbering`] gives equal keys of both sides the same number,
//! so that an array has the last row of each key.

use crate::allocator::{AcVec, QdbAllocator};
use crate::kernel::dictionary::{Dictionary, Interner};
use crate::kernel::error::{KernelError, KernelResult};
use crate::kernel::expr::errors::{CellError, CellErrors, ErrorKind};
use crate::kernel::expr::input::ColumnDesc;
use crate::kernel::expr::types::SqlType;
use crate::kernel::key_columns::{KeyPart, KeyReader, KeyShape, SymbolKeys, Translator};
use crate::kernel::key_map::{KeyMap, NO_NUMBER};
use crate::kernel::lists::{renew_all, Excess, Renew};
use crate::kernel::simd::Tier;
use crate::kernel::symbol_map::SymbolMap;
use crate::kernel::time::clocks::NULL_TIME;
use crate::kernel::time::kept::{KeptRows, NO_ROW};
use crate::kernel::time::lookup::RowTimes;
use crate::kernel::BATCH_ROWS;
use std::sync::Arc;

/// The dictionary that the SYMBOL keys of a batch refer to.
#[derive(Copy, Clone)]
pub enum SideSymbols<'a> {
    /// Each batch may have its own: the sweep makes one that both sides translate to.
    Interned,
    /// That of the batch, which all batches of the side have.
    Own,
    /// That of the other side, by key column.
    Mapped(&'a [Option<Translator<SymbolMap>>]),
}

/// Numbers the keys of both sides of a sweep. Without key columns every row has the
/// number 0.
pub struct Numbering {
    keys: Option<(KeyShape, KeyMap)>,
    /// The dictionary of each SYMBOL key column, once a batch had [`SideSymbols::Interned`].
    interners: AcVec<Option<Interner>>,
    tier: Tier,
}

/// The dictionaries go: they are most of the memory, and would keep the texts of all executions.
impl Renew for Numbering {
    fn renew(&mut self, excess: &mut Excess) {
        for interner in self.interners.iter_mut() {
            if interner.take().is_some() {
                excess.takes(Dictionary::MIN_BYTES);
            }
        }
        if let Some((_, map)) = &mut self.keys {
            map.renew(excess);
        }
    }
}

impl Numbering {
    pub fn new(keys: &[KeyPart], allocator: &QdbAllocator) -> KernelResult<Self> {
        Self::with_dictionaries(keys, &[], allocator)
    }

    /// Creates a key numbering whose `SYMBOL` key columns share `dictionaries` when provided,
    /// so multiple parallel ranges assign identical symbol IDs across range boundaries.
    pub fn with_dictionaries(
        keys: &[KeyPart],
        dictionaries: &[Option<Arc<Dictionary, QdbAllocator>>],
        allocator: &QdbAllocator,
    ) -> KernelResult<Self> {
        let tier = Tier::detect();
        let mut interners = AcVec::with_capacity_in(keys.len(), allocator.clone())?;
        for (at, key) in keys.iter().enumerate() {
            let interner = if key.ty == SqlType::SYMBOL {
                dictionaries
                    .get(at)
                    .and_then(Option::as_ref)
                    .map(|dict| Interner::new(Arc::clone(dict)))
            } else {
                None
            };
            interners.push(interner)?;
        }
        let keys = if keys.is_empty() {
            None
        } else {
            let shape = KeyShape::new(keys, allocator)?;
            let map = KeyMap::new(&shape, tier, allocator)?;
            Some((shape, map))
        };
        Ok(Self { keys, interners, tier })
    }

    /// How many keys have a number.
    pub fn len(&self) -> usize {
        self.keys.as_ref().map_or(1, |(_, map)| map.len())
    }

    /// The keys by number, `None` without key columns.
    pub fn keys(&self) -> Option<&KeyMap> {
        self.keys.as_ref().map(|(_, map)| map)
    }

    /// Drops all keys, and keeps the memory.
    pub fn clear(&mut self) {
        if let Some((_, map)) = &mut self.keys {
            map.clear();
        }
    }

    /// A reader of the keys of one side.
    pub fn reader(&self, allocator: &QdbAllocator) -> KernelResult<Option<KeyReader>> {
        let shape = self.keys.as_ref().map(|(shape, _)| shape);
        shape
            .map(|shape| KeyReader::new(shape, allocator))
            .transpose()
    }

    /// Reads the keys of a batch, those of the columns `own`, and returns the error of the
    /// first one that failed: then it read the keys of the rows before it.
    ///
    /// # Safety
    /// As for [`KeyReader::read`].
    pub unsafe fn read(
        &mut self,
        reader: &mut Option<KeyReader>,
        columns: &[ColumnDesc],
        own: &[u32],
        rows: usize,
        symbols: SideSymbols,
    ) -> KernelResult<Option<CellError>> {
        let (Some((shape, _)), Some(reader)) = (&self.keys, reader) else {
            return Ok(None);
        };
        if let SideSymbols::Interned = symbols {
            let allocator = self.interners.allocator().clone();
            for (interner, key) in self.interners.iter_mut().zip(shape.columns()) {
                if interner.is_none() && key.ty == SqlType::SYMBOL {
                    *interner = Some(Interner::new(Dictionary::new(&allocator)?));
                }
            }
        }
        let mut read = |rows| {
            let symbols = match symbols {
                SideSymbols::Interned => SymbolKeys::Interned(&mut self.interners),
                SideSymbols::Own => SymbolKeys::Own,
                SideSymbols::Mapped(maps) => SymbolKeys::Mapped(maps),
            };
            // SAFETY: forwarded to the caller.
            unsafe { reader.read(shape, columns, own, rows, symbols, self.tier) }
        };
        let failure = read(rows)?;
        if let Some(error) = failure {
            read(error.row as usize)?;
        }
        Ok(failure)
    }

    /// Drops the keys whose flag in `is_kept` is not set. The others get new numbers in the
    /// order of their old ones.
    pub fn retain(&mut self, is_kept: &[bool]) -> KernelResult<()> {
        let map = self.keys.as_mut().map(|(_, map)| map);
        map.map_or(Ok(()), |map| map.retain(is_kept))
    }

    /// Writes the number of each key that `reader` read to `numbers`, after giving every new
    /// one a number, and [`NO_NUMBER`](crate::kernel::key_map::NO_NUMBER) for one that equals
    /// none.
    ///
    /// # Safety
    /// The batch is still there.
    pub unsafe fn add(
        &mut self,
        reader: &mut Option<KeyReader>,
        numbers: &mut [u32],
    ) -> KernelResult<()> {
        match (&mut self.keys, reader) {
            // SAFETY: forwarded to the caller.
            (Some((_, map)), Some(reader)) => unsafe { map.number(reader, numbers) },
            _ => {
                numbers.fill(0);
                Ok(())
            }
        }
    }

    /// [`Numbering::add`] without a number for a new key.
    ///
    /// # Safety
    /// As for [`Numbering::add`].
    pub unsafe fn find(
        &self,
        reader: &mut Option<KeyReader>,
        numbers: &mut [u32],
    ) -> KernelResult<()> {
        match (&self.keys, reader) {
            // SAFETY: forwarded to the caller.
            (Some((_, map)), Some(reader)) => unsafe { map.find(reader, numbers) },
            _ => {
                numbers.fill(0);
                Ok(())
            }
        }
    }
}

/// The bit of the number of a row that says that the rest is that of a key, whose last row lies
/// before the first one of the input. The other rows have lower numbers, but for [`NO_ROW`].
pub const WAITS: u32 = 1 << 31;

/// The key of a number with [`WAITS`].
#[inline(always)]
pub fn waited_key(row: u32) -> Option<u32> {
    (row >= WAITS && row != NO_ROW).then_some(row ^ WAITS)
}

/// The keys that a sweep has at least when it drops some.
const MIN_FORGOTTEN_KEYS: usize = if cfg!(test) { 8 } else { 2 * BATCH_ROWS };

/// What makes an [`Input`].
pub struct InputParts<'a> {
    /// The columns that the join returns, and their types.
    pub output: &'a [(u32, SqlType)],
    /// The column of the times.
    pub time: (u32, SqlType),
    /// The columns of the keys.
    pub keys: &'a [u32],
}

/// One side of a sweep.
pub struct Input {
    /// The rows, with their times in their own native unit.
    rows: KeptRows,
    row_times: RowTimes,
    key_columns: AcVec<u32>,
    key_reader: Option<KeyReader>,
    /// The number of the key of each row that the sweep has not passed, at the place of the
    /// row.
    numbers: AcVec<u32>,
    /// The rows that the sweep has passed.
    passed: usize,
    /// The last passed row of each key, or `absent` with the key.
    latest: AcVec<u32>,
    /// [`NO_ROW`], or [`WAITS`] if there may be rows before those of the input.
    absent: u32,
    /// The number of keys from which on [`Input::forget_keys`] looks for some to drop, and which
    /// of them stay, with the new number of each.
    most_keys: usize,
    is_kept: AcVec<bool>,
    places: AcVec<u32>,
    is_ended: bool,
    /// Sticky flag recording whether any pushed row had [`NULL_TIME`] before scaling or forgetting.
    has_null_time: bool,
    /// The row at which the input fails, and why.
    fails_at: usize,
    failure: CellErrors,
}

/// [`Input::begin`] forgets the rest.
impl Renew for Input {
    fn renew(&mut self, excess: &mut Excess) {
        let Self {
            rows,
            row_times,
            key_columns: _,
            key_reader,
            numbers,
            passed: _,
            latest,
            absent: _,
            most_keys: _,
            is_kept,
            places,
            is_ended: _,
            has_null_time: _,
            fails_at: _,
            failure,
        } = self;
        renew_all(&mut [rows, row_times, key_reader, failure], excess);
        renew_all(&mut [numbers, latest, is_kept, places], excess);
    }
}

impl Input {
    pub fn new(
        parts: InputParts,
        numbering: &Numbering,
        allocator: &QdbAllocator,
    ) -> KernelResult<Self> {
        let mut key_columns = AcVec::with_capacity_in(parts.keys.len(), allocator.clone())?;
        key_columns.extend_from_slice(parts.keys)?;
        Ok(Self {
            rows: KeptRows::new(parts.output, &[], allocator)?,
            row_times: RowTimes::new(parts.time, allocator)?,
            key_columns,
            key_reader: numbering.reader(allocator)?,
            numbers: AcVec::new_in(allocator.clone()),
            passed: 0,
            latest: AcVec::new_in(allocator.clone()),
            absent: NO_ROW,
            most_keys: MIN_FORGOTTEN_KEYS,
            is_kept: AcVec::new_in(allocator.clone()),
            places: AcVec::new_in(allocator.clone()),
            is_ended: false,
            has_null_time: false,
            fails_at: usize::MAX,
            failure: CellErrors::new(allocator.clone()),
        })
    }

    /// Begins again with other rows, and keeps the memory. `has_rows_before`: see [`WAITS`].
    pub fn begin(&mut self, has_rows_before: bool) -> KernelResult<()> {
        self.absent = if has_rows_before { WAITS } else { NO_ROW };
        self.numbers.clear();
        self.latest.clear();
        (
            self.passed,
            self.is_ended,
            self.has_null_time,
            self.fails_at,
        ) = (0, false, false, usize::MAX);
        self.failure.clear();
        self.rows.clear()
    }

    pub fn rows(&self) -> &KeptRows {
        &self.rows
    }

    /// The number of the key of each row that the sweep has not passed, at the place of the
    /// row.
    pub fn numbers(&self) -> &[u32] {
        &self.numbers
    }

    /// The number of rows that the sweep has passed.
    pub fn passed(&self) -> usize {
        self.passed
    }

    /// Whether the side has no more rows, and did not fail either.
    pub fn is_ended(&self) -> bool {
        self.is_ended && self.failure().is_none()
    }

    /// Whether any pushed row had [`NULL_TIME`] in its native timestamp column.
    pub fn has_null_time(&self) -> bool {
        self.has_null_time
    }

    /// The row at which the input fails, behind which it has none, or a number larger than
    /// that of any row.
    pub fn fails_at(&self) -> usize {
        self.fails_at
    }

    pub fn failure(&self) -> Option<&CellError> {
        self.failure.records().first()
    }

    /// The last passed row of a key, or [`NO_ROW`], or the key with [`WAITS`].
    #[inline(always)]
    pub fn latest(&self, key: u32) -> u32 {
        // the other side may have keys that this one does not know
        let row = self.latest.get(key as usize).copied();
        row.unwrap_or(self.absent | key)
    }

    /// The address of the last passed row of a key, if it has one here.
    #[inline(always)]
    pub fn latest_row(&self, key: u32) -> Option<u64> {
        let row = self.latest(key);
        (row < WAITS).then(|| self.rows.row(row))
    }

    /// Takes a batch of at most [`BATCH_ROWS`] rows, none of them before those of the last
    /// one. A byte of `lasting` that is not 0 promises that the texts of its column last as
    /// long as the input. `symbols`: the dictionary of its SYMBOL keys.
    ///
    /// # Safety
    /// As for [`KeptRows::push`].
    pub unsafe fn push(
        &mut self,
        numbering: &mut Numbering,
        columns: &[ColumnDesc],
        rows: usize,
        lasting: &[u8],
        symbols: SideSymbols,
    ) -> KernelResult<()> {
        let first = self.rows.len();
        // SAFETY: forwarded to the caller, here and below.
        let late = unsafe { self.row_times.read(columns, rows) }?;
        let rows = late.map_or(rows, |error| error.row as usize);
        let (reader, own) = (&mut self.key_reader, &self.key_columns);
        let failure = unsafe { numbering.read(reader, columns, own, rows, symbols) }?;
        let numbered = failure.map_or(rows, |error| error.row as usize);
        let kept_rows = rows.min(numbered + 1);
        let need = first + kept_rows;
        if need > self.numbers.capacity() && self.numbers.allocator().query_limit().is_none() {
            let target = need.max(self.numbers.capacity().saturating_mul(2));
            self.numbers.reserve(target - self.numbers.len())?;
        }
        self.numbers.resize(first + numbered, NO_NUMBER)?;
        unsafe { numbering.add(reader, &mut self.numbers[first..]) }?;
        // the last row is the one whose key failed, or the one before a time that failed
        let rows = kept_rows;
        self.numbers.resize(first + rows, NO_NUMBER)?;
        if let Some(error) = failure.or(late) {
            self.fails_at = first + error.row as usize;
            // SAFETY: the data of the error lies in the batch.
            unsafe { self.failure.push(error) }?;
        }
        self.add_keys(numbering.len())?;
        if self.rows.len() + rows > WAITS as usize {
            return Err(KernelError::query("a join by time keeps too many rows"));
        }
        let times = self.row_times.values()?.get(..rows).unwrap_or_default();
        self.has_null_time |= times.contains(&NULL_TIME);
        unsafe { self.rows.push(columns, times.iter().copied(), lasting) }
    }

    /// Makes room for the last row of each of `keys` keys.
    fn add_keys(&mut self, keys: usize) -> KernelResult<()> {
        if keys > self.latest.capacity() && self.latest.allocator().query_limit().is_none() {
            let target = keys.max(self.latest.capacity().saturating_mul(2)).max(16);
            self.latest.reserve(target - self.latest.len())?;
        }
        // the number of a row has room for that of a key, as each key has a row
        let new = self.latest.len() as u32..keys as u32;
        Ok(self.latest.extend(new.map(|key| self.absent | key))?)
    }

    /// Tells that the side has no more rows.
    pub fn finish(&mut self) {
        self.is_ended = true;
    }

    /// Tells that the source of the side failed to read its next row, and holds the error.
    pub fn fail(&mut self) -> KernelResult<()> {
        self.fails_at = self.rows.len();
        let kind = ErrorKind::Server as u16;
        // SAFETY: the error has no data.
        unsafe {
            self.failure
                .push(CellError { kind, ..CellError::default() })
        }
    }

    /// Passes the rows before `end`.
    #[inline(always)]
    pub fn pass(&mut self, end: usize) {
        let first = match self.key_reader {
            // only the last row counts
            None => self.passed.max(end.saturating_sub(1)),
            Some(_) => self.passed,
        };
        for row in first..end {
            if let Some(latest) = self.latest.get_mut(self.numbers[row] as usize) {
                *latest = row as u32;
            }
        }
        self.passed = end;
    }

    /// The times of the rows that the sweep has not passed.
    pub fn ahead(&self) -> &[i64] {
        self.rows.times().get(self.passed..).unwrap_or_default()
    }

    /// Drops the keys whose last row is at or before `after`, for a sweep that needs none of those
    /// rows and has no other input whose rows have numbers. It looks for them each time that the
    /// keys are twice as many as those that stayed.
    pub fn forget_keys(&mut self, numbering: &mut Numbering, after: i64) -> KernelResult<bool> {
        if self.key_reader.is_none() || numbering.len() < self.most_keys {
            return Ok(false);
        }
        let times = self.rows.times();
        let is_near = |&row: &u32| times.get(row as usize).is_some_and(|&time| time > after);
        self.is_kept.clear();
        self.is_kept.extend(self.latest.iter().map(is_near))?;
        let ahead = self.numbers.get_mut(self.passed..).unwrap_or_default();
        for &key in ahead.iter() {
            if let Some(is_kept) = self.is_kept.get_mut(key as usize) {
                *is_kept = true;
            }
        }
        numbering.retain(&self.is_kept)?;
        self.places.clear();
        let mut kept = 0;
        for (key, &is_kept) in self.is_kept.iter().enumerate() {
            self.places.push(kept as u32)?;
            self.latest[kept] = self.latest[key];
            kept += is_kept as usize;
        }
        self.latest.truncate(kept);
        for key in ahead {
            *key = self.places.get(*key as usize).copied().unwrap_or(NO_NUMBER);
        }
        self.most_keys = MIN_FORGOTTEN_KEYS.max(2 * kept);
        Ok(true)
    }

    /// Drops rows that the sweep has passed and does not need, unless they are few. It needs the
    /// last one of each key, and the `held` ones that `visit` tells, as for [`KeptRows::forget`],
    /// which get their new numbers.
    pub fn forget(
        &mut self,
        held: usize,
        mut visit: impl FnMut(&mut dyn FnMut(&mut u32)),
    ) -> KernelResult<()> {
        let latest = &mut self.latest;
        let gone = self.rows.forget(self.passed, latest.len() + held, |each| {
            latest.iter_mut().for_each(&mut *each);
            visit(each)
        })?;
        if gone > 0 {
            // the numbers of the passed rows are not read again
            self.numbers.copy_within(gone.., 0);
            self.numbers.truncate(self.rows.len());
            self.passed -= gone;
            self.fails_at = self.fails_at.saturating_sub(gone);
        }
        Ok(())
    }
}
