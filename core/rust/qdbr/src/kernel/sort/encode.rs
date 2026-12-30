/*+*****************************************************************************
 *     ___                  _   ____  ____
 *    / _ \ _   _  ___  ___| |_|  _ \| __ )
 *   | | | | | | |/ _ \/ __| __| | | |  _ \
 *   | |_| | |_| |  __/\__ \ |_| |_| | |_) |
 *    \__\_\\__,_|\___||___/\__|____/|____/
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

//! The bytes of a key, which order rows as their values do.
//!
//! Comparing two keys byte by byte compares the rows, so a sort knows nothing of
//! types. A signed integer flips its sign bit, a floating-point number flips its
//! sign bit or, below zero, all bits, and a SYMBOL is the rank of its text. NULL is
//! the lowest value, 0, and a falling key is the complement of a rising one. A
//! NULL that goes to the other end takes one step around it: a rising key is one
//! less, which wraps 0 to the highest value, and a falling one is one more. As NULL
//! is one value more than the type has, no two values meet.
//!
//! The parts of fixed size encode into [`Lanes`] of 64 bits per row. Where a key is a
//! text, [`RowKeys`] puts the parts of each row together.

use crate::allocator::{AcVec, QdbAllocator};
use crate::kernel::error::{KernelError, KernelResult};
use crate::kernel::expr::errors::{CellError, Failures};
use crate::kernel::expr::input::{self, ColumnDesc};
use crate::kernel::expr::registry::Cx;
use crate::kernel::expr::services::Services;
use crate::kernel::expr::types::tag;
use crate::kernel::expr::vector::{OwnedVector, PerRow, Sel, Value, Vector};
use crate::kernel::expr::view::View;
use crate::kernel::row_store::compose;
use crate::kernel::simd::{dispatch, first_rows, RowList, Simd, SimdTask, Tier, WORD};
use crate::kernel::sort::entry::Entry;
use crate::kernel::sort::keys::{Key, Kind, SortKeys};
use crate::kernel::sort::row_keys::{self, RowKeys, FIRST_BITS};
use crate::kernel::sort::run::Loop;
use std::mem::MaybeUninit;
use std::simd::cmp::SimdPartialOrd;
use std::simd::Simd as Vector64;
use std::slice;

/// The rows a push reads: those of a batch, in its order or in another one.
#[derive(Copy, Clone)]
pub struct Input<'a> {
    pub columns: &'a [ColumnDesc],
    /// The rows of the batch.
    pub batch_rows: usize,
    /// The first row of the push, among `ordinals` where there are any.
    pub from: usize,
    pub rows: usize,
    /// The rows of the batch in the order the push reads them.
    pub ordinals: Option<&'a [i32]>,
    /// A LONG column of the ids of the rows, one without data for ids that count the
    /// physical rows from `id_base` on, or `None` for rows without ids.
    pub ids: Option<&'a ColumnDesc>,
    pub id_base: u64,
}

impl Input<'_> {
    /// The id of the first row of the batch when the ids of its rows count up from it,
    /// as those of a piece of a table do.
    pub fn first_id(&self) -> Option<u64> {
        let ids = self.ids?;
        let counts_up = ids.data == 0 && ids.index == 0 && ids.identity_step == 1;
        counts_up.then(|| self.id_base.wrapping_add(ids.identity_start as i64 as u64))
    }

    /// The descriptor of the rows of the push in the column `column` of the batch. `index` is
    /// room for the physical rows.
    ///
    /// # Safety
    /// The index of the column holds a row for every row of the batch.
    pub unsafe fn column(&self, column: usize, index: &mut AcVec<u32>) -> KernelResult<ColumnDesc> {
        let desc = self.columns.get(column).ok_or_else(|| {
            KernelError::invalid(format!("column {column} of {}", self.columns.len()))
        })?;
        // SAFETY: forwarded to the caller.
        unsafe { select_rows(desc, self, index) }
    }
}

/// What a driver encodes its rows with, reused from batch to batch.
pub struct Encoder {
    tier: Tier,
    /// A vector and an index per key.
    columns: AcVec<Column>,
    lanes: AcVec<u64>,
    /// The rows of a lane.
    stride: usize,
    ids: AcVec<u64>,
    id_index: AcVec<u32>,
    failures: Failures,
    /// See [`Encoder::first_words`].
    text_words: AcVec<u64>,
    /// The keys of a block of rows with texts.
    row_keys: RowKeys,
}

/// What a key read of its column.
pub struct Column {
    vector: OwnedVector,
    /// The rows of the push, where neither the column nor its index has them.
    index: AcVec<u32>,
    /// The texts of the symbols of the rows.
    texts: AcVec<View>,
}

impl Column {
    /// The texts of the rows, of which [`Encoder::load`] read the column as `key`.
    pub fn texts(&self, key: &Key) -> KernelResult<Texts<'_>> {
        let views = match key.kind {
            Kind::Symbol => &self.texts,
            _ => self.vector.values::<View>()?,
        };
        let last = if views.len() == 1 { 0 } else { usize::MAX };
        Ok(Texts { views, last })
    }
}

/// The texts of rows, one for each or one for all.
#[derive(Copy, Clone)]
pub struct Texts<'a> {
    views: &'a [View],
    /// The last row that has a view of its own.
    last: usize,
}

impl Texts<'_> {
    /// The text of `row`, NULL for a row past those read.
    #[inline(always)]
    pub fn at(&self, row: usize) -> View {
        let view = self.views.get(row.min(self.last));
        view.copied().unwrap_or(View::NULL)
    }

    /// See [`row_keys::first_words`].
    fn first_words(&self, tier: Tier, key: &Key, is_highest: bool, words: &mut [u64]) {
        row_keys::first_words(tier, key, self.views, is_highest, words);
        if let ([_], [word, words @ ..]) = (self.views, words) {
            words.fill(*word);
        }
    }
}

impl Encoder {
    pub fn new(allocator: QdbAllocator, tier: Tier) -> Self {
        Self {
            tier,
            columns: AcVec::new_in(allocator.clone()),
            lanes: AcVec::new_in(allocator.clone()),
            stride: 0,
            ids: AcVec::new_in(allocator.clone()),
            id_index: AcVec::new_in(allocator.clone()),
            failures: Failures::new(allocator.clone()),
            text_words: AcVec::new_in(allocator.clone()),
            row_keys: RowKeys::new(allocator),
        }
    }

    pub fn tier(&self) -> Tier {
        self.tier
    }

    /// Starts the next rows, with room for the lanes of `rows` rows.
    pub fn begin(&mut self, keys: &SortKeys, rows: usize) -> KernelResult<()> {
        let allocator = self.lanes.allocator().clone();
        if self.columns.is_empty() {
            self.columns = AcVec::with_capacity_in(keys.keys().len(), allocator.clone())?;
        }
        for key in keys.keys().get(self.columns.len()..).unwrap_or(&[]) {
            let width = key
                .ty
                .vector_width()
                .ok_or_else(|| KernelError::invalid(format!("no sort key is a {}", key.ty)))?;
            self.columns.push(Column {
                vector: OwnedVector::new(width, allocator.clone()),
                index: AcVec::new_in(allocator.clone()),
                texts: AcVec::new_in(allocator.clone()),
            })?;
        }
        self.stride = rows;
        if self.lanes.len() < keys.lanes() * rows {
            self.lanes.resize(keys.lanes() * rows, 0)?;
        }
        self.failures.clear();
        Ok(())
    }

    /// The 64 bits at `64 * lane` of the parts of fixed size, for each row.
    pub fn lane(&self, lane: usize) -> &[u64] {
        self.lanes
            .get(lane * self.stride..(lane + 1) * self.stride)
            .unwrap_or(&[])
    }

    /// The first 64 bits of the keys of the first `rows` rows, and a mask of those that
    /// belong to the first key where the others start a word of their own. A text has
    /// some of its bytes there: a row of which they are not all known has the lowest or,
    /// with `is_highest`, the highest that may follow.
    pub fn first_words(
        &mut self,
        keys: &SortKeys,
        rows: usize,
        is_highest: bool,
    ) -> KernelResult<(&[u64], u64)> {
        let (Some(key), Some(column)) = (keys.keys().first(), self.columns.first()) else {
            return Ok((&[], 0));
        };
        if key.is_text() {
            self.text_words.resize(rows, 0)?;
            column
                .texts(key)?
                .first_words(self.tier, key, is_highest, &mut self.text_words);
            return Ok((&self.text_words, FIRST_BITS));
        }
        let mask = match keys.words() {
            Some(_) => u64::MAX,
            None => u64::MAX << (64 - 8 * key.width.min(8)),
        };
        Ok((self.lane(0).get(..rows).unwrap_or(&[]), mask))
    }

    /// The ids of the rows, see [`Encoder::read_ids`].
    pub fn ids(&self) -> &[u64] {
        &self.ids
    }

    /// The first failure of a cell among the keys read since [`Encoder::begin`] in
    /// a row before `rows`.
    pub fn failure(&self, rows: usize) -> Option<&CellError> {
        let records = self.failures.records().iter();
        records
            .filter(|record| (record.row as usize) < rows)
            .min_by_key(|record| record.row)
    }

    /// Reads the keys at `range` for the first `rows` rows of `input`, and encodes
    /// those of fixed size into `lanes`, or into its own for `None`. The keys of a row
    /// encode in their order.
    ///
    /// # Safety
    /// As for [`input::load`], for the columns and the ordinals of `input`; what the
    /// keys read stays valid until the next [`Encoder::begin`].
    pub unsafe fn load(
        &mut self,
        keys: &SortKeys,
        range: std::ops::Range<usize>,
        input: &Input,
        rows: usize,
        mut lanes: Option<&mut Lanes>,
    ) -> KernelResult<()> {
        let holds_symbols = keys.holds_symbols();
        let keys = keys.keys().iter().enumerate();
        for (at, key) in keys.take(range.end).skip(range.start) {
            let Some(column) = self.columns.get_mut(at) else {
                return Err(KernelError::invalid(format!("no room for sort key {at}")));
            };
            // SAFETY: forwarded to the caller.
            let desc = unsafe { input.column(key.column, &mut column.index) }?;
            self.failures.begin_root(at as u16)?;
            let mut cx = Cx {
                tier: self.tier,
                rows,
                sel: Sel::All(rows),
                failures: &mut self.failures,
                ty: key.ty,
                imms: &[],
                services: Services::NONE,
                texts: None,
            };
            // SAFETY: forwarded to the caller.
            unsafe { input::load(&desc, key.column as u32, &mut cx, &mut column.vector) }?;
            if key.kind == Kind::Symbol {
                // SAFETY: the dictionary is that of the column just read.
                unsafe { read_symbols(&column.vector, &mut column.texts) }?;
            } else if !key.is_text() {
                let vector = &column.vector;
                match lanes.as_deref_mut() {
                    Some(target) => encode(key, vector, target, self.tier, holds_symbols)?,
                    None => {
                        let mut lanes = Lanes::new(uninit(&mut self.lanes), self.stride, rows);
                        encode(key, vector, &mut lanes, self.tier, holds_symbols)?;
                    }
                }
            }
        }
        Ok(())
    }

    /// Reads the ids of the first `rows` rows of `input`.
    ///
    /// # Safety
    /// As for [`Encoder::load`].
    pub unsafe fn read_ids(&mut self, input: &Input, rows: usize) -> KernelResult<()> {
        // SAFETY: forwarded to the caller.
        unsafe { read_ids(input, rows, &mut self.id_index, &mut self.ids) }
    }

    /// Reads the ids of the `selected` rows among the first `rows` rows of `input`, storing each
    /// id at its row index in `self.ids`.
    ///
    /// # Safety
    /// As for [`Encoder::load`], and every row in `selected` is below `rows`.
    pub unsafe fn read_ids_selected(
        &mut self,
        input: &Input,
        rows: usize,
        selected: &[u32],
    ) -> KernelResult<()> {
        // SAFETY: forwarded to the caller.
        unsafe { read_ids_selected(input, rows, selected, &mut self.id_index, &mut self.ids) }
    }

    /// Encodes the ids read as the last key, at bit `offset` and with the bits of `mask` the
    /// other way round, see [`Encoder::load`].
    pub fn encode_ids(&mut self, offset: usize, mask: u64, lanes: Option<&mut Lanes>) {
        let (ids, tier) = (&self.ids, self.tier);
        let put = |target: &mut Lanes| {
            let (values, encode) = (PerRow::Each(ids.as_slice()), |id: u64| [id ^ mask]);
            dispatch(tier, Put { values, encode, offset, bits: 64, target });
        };
        match lanes {
            Some(target) => put(target),
            None => put(&mut Lanes::new(
                uninit(&mut self.lanes),
                self.stride,
                ids.len(),
            )),
        }
    }

    /// Encodes the ids of `selected` rows at bit `offset` (`offset >= 64`, or `offset == 0` for
    /// all-text variable keys where [`Encoder::first_words`] reads `text_words`) in the encoder's
    /// own lanes, with the bits of `mask` inverted.
    pub fn encode_ids_selected(&mut self, offset: usize, mask: u64, selected: &[u32]) {
        debug_assert!(offset >= 64 || offset == 0);
        let (word, end) = (offset / 64, offset % 64 + 64);
        let stride = self.stride;
        if end == 64 {
            let lane = &mut self.lanes[word * stride..(word + 1) * stride];
            for &row in selected {
                let row = row as usize;
                lane[row] = self.ids[row] ^ mask;
            }
        } else {
            let hi_shift = end - 64;
            let lo_shift = 128 - end;
            let (first_half, second_half) = self.lanes.split_at_mut((word + 1) * stride);
            let low = &mut first_half[word * stride..];
            let high = &mut second_half[..stride];
            for &row in selected {
                let row = row as usize;
                let value = self.ids[row] ^ mask;
                low[row] |= value >> hi_shift;
                high[row] = value << lo_shift;
            }
        }
    }

    /// Encodes the keys of the first of `rows` with texts, a block of them, see
    /// [`RowKeys::encode`]: [`Encoder::row_keys`] has them.
    ///
    /// # Safety
    /// [`Encoder::load`] read every key for the rows, and what it read is still valid.
    #[inline(always)]
    pub unsafe fn encode_rows(
        &mut self,
        keys: &SortKeys,
        rows: impl Iterator<Item = usize>,
    ) -> KernelResult<()> {
        let (lanes, stride) = (&self.lanes, self.stride);
        let lane = |at: usize| lanes.get(at * stride..(at + 1) * stride).unwrap_or(&[]);
        // SAFETY: forwarded to the caller.
        unsafe { self.row_keys.encode(keys, &self.columns, lane, rows) }
    }

    pub fn row_keys(&self) -> &RowKeys {
        &self.row_keys
    }
}

/// Reads the ids of the first `rows` rows of `input` into `ids`. `index_memory` is room for the
/// physical rows.
///
/// # Safety
/// As for [`Encoder::load`].
pub unsafe fn read_ids(
    input: &Input,
    rows: usize,
    index_memory: &mut AcVec<u32>,
    ids: &mut AcVec<u64>,
) -> KernelResult<()> {
    let column = input
        .ids
        .ok_or_else(|| KernelError::invalid("a sort by the ids of rows without any"))?;
    // SAFETY: forwarded to the caller.
    let desc = unsafe { select_rows(column, input, index_memory) }?;
    ids.clear();
    ids.resize(rows, 0)?;
    // SAFETY: the index of the descriptor holds the rows of the push.
    let index = unsafe { index_at(desc.index, rows) };
    let (start, step) = (desc.identity_start as i64, desc.identity_step as i64);
    if desc.data == 0 {
        match index {
            Some(index) => {
                for (id, &row) in ids.iter_mut().zip(index) {
                    *id = input.id_base.wrapping_add(row as i64 as u64);
                }
            }
            None => {
                for (at, id) in ids.iter_mut().enumerate() {
                    *id = input
                        .id_base
                        .wrapping_add((start + step * at as i64) as u64);
                }
            }
        }
        return Ok(());
    }
    let count = (desc.data_size / 8) as usize;
    let last = start + step * (rows as i64 - 1).max(0);
    let is_inside = match index {
        Some(index) => are_below(index, count),
        None => rows == 0 || start.min(last) >= 0 && start.max(last) < count as i64,
    };
    if !is_inside {
        return Err(KernelError::invalid(format!(
            "a row outside {count} ids of rows"
        )));
    }
    // SAFETY: the column holds `count` ids.
    let read = |row: i64| unsafe { (desc.data as *const u64).add(row as usize).read_unaligned() };
    match index {
        Some(index) => {
            for (id, &row) in ids.iter_mut().zip(index) {
                *id = read(row as i64);
            }
        }
        None => {
            for (at, id) in ids.iter_mut().enumerate() {
                *id = read(start + step * at as i64);
            }
        }
    }
    Ok(())
}

/// Reads the ids of `selected` rows among the first `rows` rows of `input` into `ids`, placing
/// each row's id at `ids[row]`.
///
/// # Safety
/// As for [`Encoder::load`], and every row in `selected` is below `rows`.
unsafe fn read_ids_selected(
    input: &Input,
    rows: usize,
    selected: &[u32],
    index_memory: &mut AcVec<u32>,
    ids: &mut AcVec<u64>,
) -> KernelResult<()> {
    let column = input
        .ids
        .ok_or_else(|| KernelError::invalid("a sort by the ids of rows without any"))?;
    // SAFETY: forwarded to the caller.
    let desc = unsafe { select_rows(column, input, index_memory) }?;
    if ids.len() < rows {
        ids.resize(rows, 0)?;
    }
    // SAFETY: the index of the descriptor holds the rows of the push.
    let index = unsafe { index_at(desc.index, rows) };
    let (start, step) = (desc.identity_start as i64, desc.identity_step as i64);
    if desc.data == 0 {
        match index {
            Some(index) => {
                for &at in selected {
                    let at = at as usize;
                    ids[at] = input.id_base.wrapping_add(index[at] as i64 as u64);
                }
            }
            None => {
                for &at in selected {
                    let at = at as usize;
                    ids[at] = input
                        .id_base
                        .wrapping_add((start + step * at as i64) as u64);
                }
            }
        }
        return Ok(());
    }
    let count = (desc.data_size / 8) as usize;
    // SAFETY: checked against `count` before reading.
    let read = |row: i64| unsafe { (desc.data as *const u64).add(row as usize).read_unaligned() };
    match index {
        Some(index) => {
            for &at in selected {
                let at = at as usize;
                let row = index[at] as usize;
                if row >= count {
                    return Err(KernelError::invalid(format!(
                        "a row outside {count} ids of rows"
                    )));
                }
                ids[at] = read(row as i64);
            }
        }
        None => {
            for &at in selected {
                let at = at as usize;
                let row = start + step * at as i64;
                if row < 0 || row as usize >= count {
                    return Err(KernelError::invalid(format!(
                        "a row outside {count} ids of rows"
                    )));
                }
                ids[at] = read(row);
            }
        }
    }
    Ok(())
}

/// The texts of the symbols of `keys`, by row.
///
/// # Safety
/// The dictionary of `keys` holds what its descriptor says.
unsafe fn read_symbols(keys: &Vector, texts: &mut AcVec<View>) -> KernelResult<()> {
    texts.clear();
    for &key in keys.values::<i32>()? {
        texts.push(match keys.symbols() {
            // SAFETY: forwarded to the caller.
            Some(symbols) => unsafe { symbols.text(key) }?,
            None => View::NULL,
        })?;
    }
    Ok(())
}

/// The descriptor of the rows of `input` in the column `desc` of its batch.
/// `index` is room for the physical rows.
///
/// # Safety
/// The index of the column holds a row for every row of the batch.
unsafe fn select_rows(
    desc: &ColumnDesc,
    input: &Input,
    index: &mut AcVec<u32>,
) -> KernelResult<ColumnDesc> {
    let mut desc = *desc;
    let from = input.from;
    let end = from
        .checked_add(input.rows)
        .ok_or_else(|| KernelError::invalid("row range overflows"))?;
    let Some(ordinals) = input.ordinals else {
        if end > input.batch_rows {
            return Err(KernelError::invalid(format!(
                "rows {from}..{end} of a batch of {}",
                input.batch_rows
            )));
        }
        if desc.index != 0 {
            let offset = (from as u64)
                .checked_mul(size_of::<i32>() as u64)
                .ok_or_else(|| KernelError::invalid("row index offset overflows"))?;
            desc.index = desc
                .index
                .checked_add(offset)
                .ok_or_else(|| KernelError::invalid("row index address overflows"))?;
        } else {
            let from_i32 = i32::try_from(from)
                .map_err(|_| KernelError::invalid(format!("row offset {from} overflows")))?;
            desc.identity_start = desc
                .identity_step
                .checked_mul(from_i32)
                .and_then(|delta| desc.identity_start.checked_add(delta))
                .ok_or_else(|| KernelError::invalid("identity row offset overflows"))?;
        }
        return Ok(desc);
    };
    let Some(rows) = ordinals.get(from..end) else {
        return Err(KernelError::invalid(format!(
            "rows {from}..{end} of {} selected",
            ordinals.len()
        )));
    };
    if !are_below(rows, input.batch_rows) {
        return Err(KernelError::invalid(format!(
            "a selected row outside a batch of {}",
            input.batch_rows
        )));
    }
    let mapping = (desc.index, desc.identity_start, desc.identity_step);
    if mapping.0 == 0 && mapping.2 == 0 {
        return Ok(desc);
    }
    index.clear();
    index.resize(rows.len(), 0)?;
    // SAFETY: the rows are not negative, and those of the batch, for which the index holds a
    // row, as the caller vouches.
    unsafe {
        let rows = slice::from_raw_parts(rows.as_ptr().cast(), rows.len());
        compose(mapping, rows, index);
    }
    desc.index = index.as_ptr() as u64;
    Ok(desc)
}

/// Whether each of `rows` is one of `count` rows. It has no branch per row, so that it
/// compares as many at once as a vector holds.
fn are_below(rows: &[i32], count: usize) -> bool {
    // a negative row is higher than any
    let highest = rows.iter().fold(0, |highest, &row| highest.max(row as u32));
    rows.is_empty() || (highest as usize) < count
}

/// The `rows` ints at `address`, or `None` at 0.
///
/// # Safety
/// `address` is 0 or that of `rows` ints that nobody changes for `'a`.
unsafe fn index_at<'a>(address: u64, rows: usize) -> Option<&'a [i32]> {
    // SAFETY: forwarded to the caller.
    (address != 0).then(|| unsafe { slice::from_raw_parts(address as *const i32, rows) })
}

/// Where the parts of fixed size of the keys go: word `word` of row `row` to
/// `words[word * stride + row]`.
pub struct Lanes<'a> {
    words: &'a mut [MaybeUninit<u64>],
    stride: usize,
    rows: usize,
}

impl<'a> Lanes<'a> {
    /// Lanes of `stride` rows, for `rows` of them.
    pub fn new(words: &'a mut [MaybeUninit<u64>], stride: usize, rows: usize) -> Self {
        Self { words, stride, rows }
    }

    /// Writes the part that `part` gives of each value to word `word`, or adds it to
    /// what the keys before left there.
    #[inline(always)]
    fn put<T: Value>(
        &mut self,
        word: usize,
        is_first: bool,
        values: &PerRow<T>,
        part: impl Fn(T) -> u64,
    ) {
        if is_first {
            self.put_each(word, values, part, |to, part| {
                to.write(part);
            });
        } else {
            self.put_each(word, values, part, |to, part| {
                // SAFETY: the parts of a row fill its words from the first bit on, so the
                // first part to reach the word wrote it.
                unsafe { *to.assume_init_mut() |= part };
            });
        }
    }

    /// Calls `set` with word `word` of each row and the part of its value.
    #[inline(always)]
    fn put_each<T: Value>(
        &mut self,
        word: usize,
        values: &PerRow<T>,
        part: impl Fn(T) -> u64,
        set: impl Fn(&mut MaybeUninit<u64>, u64),
    ) {
        let lane = self.words.get_mut(word * self.stride..).unwrap_or(&mut []);
        let lane = lane.iter_mut().take(self.rows);
        match values {
            PerRow::Shared(value) => {
                let part = part(*value);
                lane.for_each(|to| set(to, part));
            }
            PerRow::Each(values) => {
                for (to, value) in lane.zip(*values) {
                    set(to, part(*value));
                }
            }
        }
    }
}

/// `words` as what a key writes.
fn uninit(words: &mut [u64]) -> &mut [MaybeUninit<u64>] {
    // SAFETY: the type has the layout of its content, and the lanes only write values.
    unsafe { &mut *(words as *mut [u64] as *mut [MaybeUninit<u64>]) }
}

/// Where the lowest and the highest value of a key go, for one of `bits` bits.
#[derive(Copy, Clone)]
pub struct Direction {
    /// The bits a key flips.
    flip: u64,
    /// The step around NULL, 0, 1 or -1.
    step: u64,
    field: u64,
}

impl Direction {
    /// The direction of `key`, whose values are integers of `bits` bits with the
    /// sign bit `sign`, or without one for 0.
    pub fn of(key: &Key, bits: usize, sign: u64) -> Self {
        let field = u64::MAX >> (64 - bits);
        let is_geohash = matches!(
            key.ty.tag(),
            tag::GEOBYTE | tag::GEOSHORT | tag::GEOINT | tag::GEOLONG
        );
        let mut flip = sign ^ if key.is_desc { field } else { 0 };
        let mut step = 0;
        if key.is_null_moved && is_geohash {
            // the values of a geohash, all of them positive, leave half the keys free
            flip ^= sign;
        } else if key.is_null_moved {
            step = if key.is_desc { 1 } else { u64::MAX };
        }
        Self { flip, step, field }
    }

    #[inline(always)]
    pub(crate) fn word(self, value: u64) -> u64 {
        (value ^ self.flip).wrapping_add(self.step) & self.field
    }

    #[inline(always)]
    pub(crate) fn parts(self) -> (u64, u64, u64) {
        (self.flip, self.step, self.field)
    }

    /// The value of which [`Direction::word`] made `word`.
    #[inline(always)]
    pub fn value(self, word: u64) -> u64 {
        (word.wrapping_sub(self.step) ^ self.flip) & self.field
    }

    /// Of a value of several words, the highest first, the only one with a sign.
    #[inline(always)]
    fn words<const M: usize>(self, value: [u64; M], sign: u64) -> [u64; M] {
        let mut words = value.map(|word| word ^ self.flip);
        words[0] ^= sign;
        // a step goes on to the next word as long as a word wraps around
        let wrapped = if self.step == 1 { 0 } else { u64::MAX };
        let mut step = self.step;
        for word in words.iter_mut().rev() {
            *word = word.wrapping_add(step);
            step = if *word == wrapped { step } else { 0 };
        }
        words
    }

    /// The value of which [`Direction::words`] made `words`.
    #[inline(always)]
    pub fn values<const M: usize>(self, words: [u64; M], sign: u64) -> [u64; M] {
        let mut value = words;
        let wrapped = if self.step == 1 { u64::MAX } else { 0 };
        let mut step = self.step;
        for word in value.iter_mut().rev() {
            *word = word.wrapping_sub(step);
            step = if *word == wrapped { step } else { 0 };
        }
        value[0] ^= sign;
        value.map(|word| word ^ self.flip)
    }
}

pub const SIGN: u64 = 1 << 63;

/// Encodes the values of `key`, one of fixed size. With `holds_symbols` a rank of 4
/// bytes is the key of its symbol until [`rank_symbols`].
fn encode(
    key: &Key,
    values: &Vector,
    target: &mut Lanes,
    tier: Tier,
    holds_symbols: bool,
) -> KernelResult<()> {
    let bits = key.width * 8;
    let signed = Direction::of(key, bits.min(64), 1 << (bits.min(64) - 1));
    let unsigned = Direction::of(key, bits.min(64), 0);
    macro_rules! put {
        ($type:ty, $encode:expr) => {{
            let encode = $encode;
            let values = values.per_row::<$type>(target.rows)?;
            dispatch(
                tier,
                Put {
                    values,
                    encode,
                    offset: key.offset,
                    bits: bits.min(64),
                    target,
                },
            );
        }};
    }
    match (key.kind, key.width) {
        (Kind::Boolean, _) => put!(u8, move |v: u8| [unsigned.word((v == 1) as u64)]),
        (Kind::Signed, 1) => put!(u8, move |v: u8| [signed.word(v as u64)]),
        (Kind::Signed, 2) => put!(u16, move |v: u16| [signed.word(v as u64)]),
        (Kind::Signed, 4) => put!(u32, move |v: u32| [signed.word(v as u64)]),
        (Kind::Signed, 8) => put!(u64, move |v: u64| [signed.word(v)]),
        (Kind::Unsigned, 2) => put!(u16, move |v: u16| [unsigned.word(v as u64)]),
        (Kind::Unsigned, 4) => put!(u32, move |v: u32| [unsigned.word(v as u64)]),
        (Kind::Float, _) => put!(u32, move |v: u32| {
            const EXPONENT: u32 = 0x7F80_0000;
            const SIGN_F32: u32 = 1 << 31;
            let v = if v == SIGN_F32 { 0 } else { v };
            let key = v ^ (((v as i32) >> 31) as u32 | SIGN_F32);
            let key = if v & EXPONENT == EXPONENT { 0 } else { key };
            [unsigned.word(key as u64)]
        }),
        (Kind::Double, _) => put!(u64, move |v: u64| {
            const EXPONENT: u64 = 0x7FF0_0000_0000_0000;
            let v = if v == SIGN { 0 } else { v };
            let key = v ^ (((v as i64) >> 63) as u64 | SIGN);
            let key = if v & EXPONENT == EXPONENT { 0 } else { key };
            [unsigned.word(key)]
        }),
        (Kind::Rank, width) if key.is_pending() && !(holds_symbols && width == 4) => {
            return Err(KernelError::invalid("a sort by symbols without ranks"));
        }
        (Kind::Rank, 4) if holds_symbols => put!(u32, move |v: u32| [v as u64]),
        (Kind::Rank, _) => {
            let ranks = key.ranks();
            put!(u32, move |v: u32| [unsigned.word(rank(ranks, v))])
        }
        (Kind::Uuid, _) => put!([u64; 2], move |[low, high]: [u64; 2]| {
            unsigned.words(null_first([high, low], [SIGN, SIGN]), 0)
        }),
        (Kind::Long128, _) => {
            let has_null_order = key.has_null_order;
            put!([u64; 2], move |[low, high]: [u64; 2]| {
                // under a placement NULL comes before the values of its high word
                let low = match low {
                    _ if !has_null_order || high != SIGN => low,
                    SIGN => 0,
                    low => low.wrapping_add((low < SIGN) as u64),
                };
                unsigned.words([high, low], SIGN)
            })
        }
        (Kind::Long256, _) => put!([u64; 4], move |[a, b, c, d]: [u64; 4]| {
            unsigned.words(null_first([d, c, b, a], [SIGN; 4]), 0)
        }),
        (Kind::WideDecimal, 16) => {
            put!([u64; 2], move |v: [u64; 2]| unsigned.words(v, SIGN))
        }
        (Kind::WideDecimal, 32) => {
            put!([u64; 4], move |v: [u64; 4]| unsigned.words(v, SIGN))
        }
        (kind, width) => {
            return Err(KernelError::invalid(format!(
                "a sort key of {} as {kind:?} in {width} bytes",
                key.ty
            )));
        }
    }
    Ok(())
}

/// The key of `value`, a number whose highest word comes first, when `null` goes
/// before all others: the values below it move up by one.
#[inline(always)]
pub fn null_first<const M: usize>(value: [u64; M], null: [u64; M]) -> [u64; M] {
    let mut is_below = false;
    let mut is_null = true;
    for at in (0..M).rev() {
        is_below = value[at] < null[at] || value[at] == null[at] && is_below;
        is_null &= value[at] == null[at];
    }
    let mut words = value;
    let mut carry = is_below as u64;
    for word in words.iter_mut().rev() {
        *word = word.wrapping_add(carry);
        carry &= (*word == 0) as u64;
    }
    words.map(|word| if is_null { 0 } else { word })
}

/// The rank of the symbol `key`, 0 for NULL and for a key past the dictionary.
#[inline(always)]
fn rank(ranks: &[u32], key: u32) -> u64 {
    ranks.get(key as usize).copied().unwrap_or(0) as u64
}

/// Writes the keys of the values to a target, `M` words from bit `offset` on, or one
/// of the low `bits` bits of a word.
struct Put<'a, 'b, T, F, const M: usize>
where
    F: Fn(T) -> [u64; M],
{
    values: PerRow<'a, T>,
    encode: F,
    offset: usize,
    bits: usize,
    target: &'a mut Lanes<'b>,
}

impl<T: Value, F: Fn(T) -> [u64; M] + Copy, const M: usize> SimdTask for Put<'_, '_, T, F, M> {
    type Output = ();

    #[inline(always)]
    fn run<S: Simd>(self, _simd: S) {
        let Self { values, encode, offset, bits, target } = self;
        let end = offset % 64 + bits;
        for at in 0..M {
            let word = offset / 64 + at;
            if end <= 64 {
                let is_first = offset.is_multiple_of(64);
                target.put(
                    word,
                    is_first,
                    &values,
                    #[inline(always)]
                    |value| encode(value)[at] << (64 - end),
                );
            } else {
                target.put(
                    word,
                    false,
                    &values,
                    #[inline(always)]
                    |value| encode(value)[at] >> (end - 64),
                );
                target.put(
                    word + 1,
                    true,
                    &values,
                    #[inline(always)]
                    |value| encode(value)[at] << (128 - end),
                );
            }
        }
    }
}

/// Puts the ranks of the symbols of `keys` in the place of the symbols, in `entries`
/// that a push encoded while a key waited for its ranks.
pub fn rank_symbols<E: Entry>(tier: Tier, keys: &SortKeys, entries: &mut [E]) {
    for key in symbol_keys(keys) {
        let direction = Direction::of(key, 32, 0);
        let ranks = key.ranks();
        let (word, end) = (key.offset / 64, key.offset % 64 + 32);
        if end <= 64 {
            assert!(word < E::WORDS);
            let shift = 64 - end;
            let mask = !((u32::MAX as u64) << shift);
            dispatch(
                tier,
                Loop(
                    #[inline(always)]
                    || {
                        for entry in entries.iter_mut() {
                            let low = entry.word_mut(word);
                            let sym = (*low >> shift) as u32;
                            let rank = direction.word(rank(ranks, sym));
                            *low = (*low & mask) | (rank << shift);
                        }
                    },
                ),
            );
        } else {
            assert!(word + 1 < E::WORDS);
            let hi_shift = end - 64;
            let lo_shift = 128 - end;
            let lo_mask = !(u32::MAX as u64 >> hi_shift);
            let hi_mask = u64::MAX >> hi_shift;
            dispatch(
                tier,
                Loop(
                    #[inline(always)]
                    || {
                        for entry in entries.iter_mut() {
                            let sym = (entry.word(word) << hi_shift
                                | entry.word(word + 1) >> lo_shift)
                                as u32;
                            let rank = direction.word(rank(ranks, sym));
                            let low = entry.word_mut(word);
                            *low = (*low & lo_mask) | (rank >> hi_shift);
                            let high = entry.word_mut(word + 1);
                            *high = (*high & hi_mask) | (rank << lo_shift);
                        }
                    },
                ),
            );
        }
    }
}

/// The keys whose place in an entry holds a symbol until they have ranks.
fn symbol_keys(keys: &SortKeys) -> impl Iterator<Item = &Key> {
    let keys = keys.keys().iter();
    keys.filter(|key| key.kind == Kind::Rank && key.width == 4)
}

/// The symbol in the place of the rank of `key`, which waits for its ranks.
#[inline(always)]
pub fn symbol_of<E: Entry>(key: &Key, entry: &E) -> u32 {
    let (word, end) = (key.offset / 64, key.offset % 64 + 32);
    let bits = if end <= 64 {
        entry.word(word) >> (64 - end)
    } else {
        entry.word(word) << (end - 64) | entry.word(word + 1) >> (128 - end)
    };
    bits as u32
}

/// The rows among the first of `keys`, one word of the key of each row, that may
/// go before `bound`, or after it with `is_first` unset: writes them to `rows`
/// as many as there are keys, and returns their count.
pub fn select(tier: Tier, keys: &[u64], bound: u64, is_first: bool, rows: &mut [u32]) -> usize {
    let rows = RowList::new(rows);
    dispatch(tier, Select { keys, bound, is_first, rows })
}

struct Select<'a> {
    keys: &'a [u64],
    bound: u64,
    is_first: bool,
    rows: RowList<'a>,
}

impl SimdTask for Select<'_> {
    type Output = usize;

    #[inline(always)]
    fn run<S: Simd>(mut self, simd: S) -> usize {
        const WIDTH: usize = 8;
        let bound = Vector64::<u64, WIDTH>::splat(self.bound);
        for (at, keys) in self.keys.chunks(WORD).enumerate() {
            let mut word = 0;
            for (block, keys) in keys.chunks(WIDTH).enumerate() {
                let keys = Vector64::load_or_default(keys);
                let kept = if self.is_first {
                    keys.simd_le(bound)
                } else {
                    keys.simd_ge(bound)
                };
                word |= kept.to_bitmask() << (block * WIDTH);
            }
            self.rows
                .put(simd, word & first_rows(keys.len()), at * WORD);
        }
        self.rows.count()
    }
}
