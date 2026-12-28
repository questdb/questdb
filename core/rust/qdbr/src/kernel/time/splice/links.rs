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

//! What a range of a SPLICE JOIN needs of those before it: the last row of each key, of either
//! side.
//!
//! A range that ended lists its keys by partition, each with its last rows ([`RangeKeys`]). A
//! [`Partition`] takes its keys from the ranges in their order: it tells a range the rows before
//! it, and has the last ones of the range from then on.
//!
//! A row stays in its range until the partition links the next ranges, and moves to the partition
//! then, unless one of those had a later row of its key. So a key that every range has moves
//! once for all the ranges that are linked together.

use crate::allocator::{AcVec, QdbAllocator};
use crate::kernel::error::{KernelError, KernelResult};
use crate::kernel::expr::arena::Arena;
use crate::kernel::expr::errors::CellErrors;
use crate::kernel::key_columns::{hash_rows, KeyShape, StoredKeys};
use crate::kernel::key_map::KeyMap;
use crate::kernel::lists::{renew_all, Excess, Renew};
use crate::kernel::partition::Partitioning;
use crate::kernel::row_store::{copy_row, Failed, FailedCells, RowArray, RowLayout};
use crate::kernel::simd::{Tier, CHUNK};
use crate::kernel::time::kept::{copy_texts, KeptRows, Others};
use crate::kernel::time::sweep::Input;
use crate::kernel::BATCH_ROWS;
use std::hint::select_unpredictable;
use std::mem;
use std::ops::Range;
use std::sync::atomic::{AtomicU64, Ordering};

/// The bytes that the texts of a partition may take before it looks for some to drop.
const MIN_TEXTS: usize = if cfg!(test) { 64 } else { 1 << 16 };

/// The place of the last row of a key: that there is none, that it is with the partition, or its
/// address in a range.
pub const NONE: u64 = 0;
const KEPT: u64 = 1;

/// What follows a key in the list of a range.
#[repr(C)]
#[derive(Copy, Clone)]
struct Entry {
    /// The address of the last row of each side, or [`NONE`].
    rows: [u64; 2],
    /// The number that the range gave the key.
    key: u64,
}

/// The keys of a range that ended.
pub struct RangeKeys {
    /// The keys by partition, each with its [`Entry`] behind it.
    entries: RowArray,
    /// The first entry of each partition, and behind them the end of the last one.
    starts: AcVec<u32>,
    /// The address of the last row of each side before the range, or [`NONE`], by the number of
    /// the key.
    before: [AcVec<AtomicU64>; 2],
    /// The partition of each key.
    parts: AcVec<u16>,
}

impl Renew for RangeKeys {
    fn renew(&mut self, excess: &mut Excess) {
        let Self { entries, starts, before, parts } = self;
        let [left, right] = before;
        renew_all(&mut [entries, starts, left, right, parts], excess);
    }
}

impl RangeKeys {
    /// `keys`: a map of the keys, `None` for a join without any.
    pub fn new(keys: Option<&KeyMap>, allocator: &QdbAllocator) -> KernelResult<Self> {
        let stride = keys.map_or(0, |keys| keys.keys().stride());
        Ok(Self {
            entries: RowArray::new(stride + size_of::<Entry>(), allocator)?,
            starts: AcVec::new_in(allocator.clone()),
            before: [(); 2].map(|_| AcVec::new_in(allocator.clone())),
            parts: AcVec::new_in(allocator.clone()),
        })
    }

    /// The number of keys.
    pub fn total(&self) -> usize {
        self.entries.len()
    }

    /// The number of keys of a partition.
    pub fn count(&self, part: usize) -> usize {
        self.of(part).len()
    }

    /// The entries of a partition, or an empty range when `part` is out of bounds.
    fn of(&self, part: usize) -> Range<usize> {
        let Some(&start) = self.starts.get(part) else {
            return 0..0;
        };
        let Some(&end) = self.starts.get(part + 1) else {
            return 0..0;
        };
        let start = start as usize;
        let end = end as usize;
        if start <= end && end <= self.entries.len() {
            start..end
        } else {
            0..0
        }
    }

    /// The last row of the side `side` before the range, for the key with this number.
    #[inline(always)]
    pub fn before(&self, side: usize, key: u32) -> u64 {
        let before = self.before[side].get(key as usize);
        before.map_or(NONE, |row| row.load(Ordering::Relaxed))
    }

    /// Lists `keys`, or the one key of a join without any, with their last rows in `sides`.
    pub fn list(
        &mut self,
        keys: Option<&KeyMap>,
        sides: [&Input; 2],
        partitioning: Partitioning,
        tier: Tier,
    ) -> KernelResult<()> {
        let count = keys.map_or(1, KeyMap::len);
        for before in &mut self.before {
            before.clear();
            before.resize_with(count, AtomicU64::default)?;
        }
        self.place(keys, count, partitioning, tier)?;
        self.entries.clear();
        self.entries.extend(count)?;
        let stride = self.stride();
        for (key, &part) in self.parts.iter().enumerate() {
            // the end of the partition as far as it is written
            let end = &mut self.starts[part as usize + 1];
            let target = self.entries.row(*end as usize);
            *end += 1;
            let rows = sides.map(|side| side.latest_row(key as u32).unwrap_or(NONE));
            let entry = Entry { rows, key: key as u64 };
            // SAFETY: nobody else knows the entry, whose key has `stride` bytes.
            unsafe {
                if let Some(keys) = keys {
                    copy_row(keys.keys().row(key), target, stride);
                }
                ((target as usize + stride) as *mut Entry).write(entry);
            }
        }
        Ok(())
    }

    /// Finds the partition of each key, and the entries before each one: `starts` has them one
    /// place behind that of the partition.
    fn place(
        &mut self,
        keys: Option<&KeyMap>,
        count: usize,
        partitioning: Partitioning,
        tier: Tier,
    ) -> KernelResult<()> {
        self.parts.clear();
        self.parts.reserve(count)?;
        match keys {
            None => self.parts.resize(count, 0)?,
            Some(keys) => {
                let (rows, mut hashes) = (keys.keys(), [0; CHUNK]);
                for first in (0..count).step_by(CHUNK) {
                    let len = CHUNK.min(count - first);
                    let start = rows.row(first);
                    // SAFETY: the map has the keys, each of which starts with its word.
                    unsafe { hash_rows(keys.form(), tier, start, rows.stride(), len, &mut hashes) };
                    let hashes = hashes.iter().take(len);
                    self.parts
                        .extend(hashes.map(|&hash| partitioning.of(hash) as u16))?;
                }
            }
        }
        self.starts.clear();
        self.starts.resize(partitioning.count() + 1, 0)?;
        for &part in self.parts.iter() {
            self.starts[part as usize + 1] += 1;
        }
        let mut first = 0;
        for start in self.starts.iter_mut() {
            first += std::mem::replace(start, first);
        }
        Ok(())
    }

    /// The bytes of a key.
    fn stride(&self) -> usize {
        self.entries.stride() - size_of::<Entry>()
    }

    /// The address of each key of a partition.
    fn rows(&self, part: usize) -> impl Iterator<Item = u64> + '_ {
        self.of(part).map(|entry| self.entries.row(entry))
    }

    /// The entry of each key of a partition.
    fn entries(&self, part: usize) -> impl Iterator<Item = Entry> + '_ {
        let stride = self.stride();
        // SAFETY: the list has the entries.
        self.rows(part)
            .map(move |row| unsafe { ((row as usize + stride) as *const Entry).read() })
    }
}

/// A range that ended: its keys, and the rows of its sides.
pub trait EndedRange {
    fn keys(&self) -> &RangeKeys;

    fn rows(&self, side: usize) -> &KeptRows;
}

/// The last rows of one side, by the number of their key in the partition.
struct LastRows {
    places: AcVec<u64>,
    /// The rows that are [`KEPT`].
    rows: RowArray,
    texts: Arena,
    /// The bytes of texts from which on it looks for some to drop, and the memory for those that
    /// stay then.
    most_texts: usize,
    next_texts: Arena,
    /// The cells of the rows that failed, by the number of the row, and their data.
    failed: FailedCells,
    errors: CellErrors,
    /// The rows that come from the range at hand.
    moved: AcVec<u32>,
}

impl LastRows {
    fn new(stride: usize, allocator: &QdbAllocator) -> KernelResult<Self> {
        Ok(Self {
            places: AcVec::new_in(allocator.clone()),
            rows: RowArray::new(stride, allocator)?,
            texts: Arena::new(allocator.clone()),
            most_texts: MIN_TEXTS,
            next_texts: Arena::new(allocator.clone()),
            failed: FailedCells::new(allocator),
            errors: CellErrors::new(allocator.clone()),
            moved: AcVec::new_in(allocator.clone()),
        })
    }

    /// Makes room for the rows of all keys, and forgets the errors of those that others replace.
    fn begin_move(&mut self) -> KernelResult<()> {
        self.rows.extend(self.places.len() - self.rows.len())?;
        if self.failed.is_empty() {
            return Ok(());
        }
        let allocator = self.failed.allocator().clone();
        let failed = mem::replace(&mut self.failed, FailedCells::new(&allocator));
        // has the data of the errors until the end of the call
        let _errors = mem::replace(&mut self.errors, CellErrors::new(allocator));
        for cell in failed.of_rows(0..u64::MAX) {
            if self.places[cell.row as usize] == KEPT {
                // SAFETY: the data of the error is still there.
                unsafe { self.keep_error(cell.row, cell) }?;
            }
        }
        Ok(())
    }

    /// Takes the row at `row`, one of `source`, if it is the last one of the key `number`.
    ///
    /// # Safety
    /// `source` has the row, and nobody changes it.
    #[inline(always)]
    unsafe fn take(&mut self, number: u32, row: u64, source: &KeptRows) -> KernelResult<()> {
        let place = &mut self.places[number as usize];
        if row == NONE || *place != row {
            return Ok(());
        }
        *place = KEPT;
        // SAFETY: there is room for a row of each key, and both have the same layout.
        unsafe { copy_row(row, self.rows.row(number as usize), self.rows.stride()) };
        for cell in source.failed().of_row(row) {
            // SAFETY: the data of the error lasts as long as the row.
            unsafe { self.keep_error(number as u64, cell) }?;
        }
        if source.text_bytes() > 0 {
            self.moved.push(number)?;
        }
        Ok(())
    }

    /// Copies the texts of the rows that came from `source`.
    fn take_texts(&mut self, source: &KeptRows) -> KernelResult<()> {
        if let Some(texts) = source.texts().filter(|texts| texts.taken() > 0) {
            let moved = self.moved.iter().map(|&number| number as usize);
            copy_texts(source.layout(), &self.rows, moved, texts, &mut self.texts)?;
        }
        self.moved.clear();
        Ok(())
    }

    /// Ends the move: drops the texts of rows that are gone, once they may be half of all.
    fn end_move(&mut self, layout: &RowLayout) -> KernelResult<()> {
        self.failed.sort();
        if self.texts.taken() <= self.most_texts {
            return Ok(());
        }
        mem::swap(&mut self.texts, &mut self.next_texts);
        self.texts.clear();
        let places = &self.places;
        let kept = (0..places.len()).filter(|&number| places[number] == KEPT);
        copy_texts(layout, &self.rows, kept, &self.next_texts, &mut self.texts)?;
        self.most_texts = MIN_TEXTS.max(2 * self.texts.taken());
        Ok(())
    }

    /// # Safety
    /// The data of the error is readable.
    unsafe fn keep_error(&mut self, row: u64, cell: Failed) -> KernelResult<()> {
        // SAFETY: forwarded to the caller.
        unsafe {
            self.failed
                .keep(&mut self.errors, row, cell.field, cell.error)
        }
    }

    /// The address of the last row of a key, or [`NONE`].
    #[inline(always)]
    fn row(&self, number: u32) -> u64 {
        let place = self.places[number as usize];
        select_unpredictable(place == KEPT, self.rows.row(number as usize), place)
    }
}

/// The keys whose hashes lie in one partition, with their last rows in the ranges so far.
pub struct Partition {
    /// `None` for a join without keys, whose rows all have the key 0.
    keys: Option<KeyMap>,
    /// The number of the key of each entry of the ranges that it linked last, range by range.
    numbers: AcVec<u32>,
    sides: [LastRows; 2],
}

impl Partition {
    /// A partition of the keys of `shape`, with rows of these strides.
    pub fn new(
        shape: Option<&KeyShape>,
        strides: [usize; 2],
        tier: Tier,
        allocator: &QdbAllocator,
    ) -> KernelResult<Self> {
        let [left, right] = strides;
        let keys = shape.map(|shape| KeyMap::of_partition(shape, tier, allocator));
        Ok(Self {
            keys: keys.transpose()?,
            numbers: AcVec::new_in(allocator.clone()),
            sides: [
                LastRows::new(left, allocator)?,
                LastRows::new(right, allocator)?,
            ],
        })
    }

    /// Tells each of `ranges` the last rows before it, for its keys of this partition, `part`, and
    /// goes on with those of the range. `linked` has the ranges of the last call, which nobody
    /// needs from then on.
    ///
    /// # Safety
    /// The rows of all these ranges stay as they are.
    pub unsafe fn link<'a, R: EndedRange + 'a>(
        &mut self,
        part: usize,
        linked: impl Iterator<Item = &'a R> + Clone,
        ranges: impl Iterator<Item = &'a R> + Clone,
        stored: Option<&mut StoredKeys>,
    ) -> KernelResult<()> {
        // SAFETY: forwarded to the caller, here and below.
        unsafe { self.keep(part, linked) }?;
        unsafe { self.number(part, ranges.clone(), stored) }?;
        let mut numbers = self.numbers.iter();
        for range in ranges {
            let keys = range.keys();
            for (entry, &number) in keys.entries(part).zip(numbers.by_ref()) {
                for (side, last) in self.sides.iter_mut().enumerate() {
                    let before = &keys.before[side][entry.key as usize];
                    before.store(last.row(number), Ordering::Relaxed);
                    if entry.rows[side] != NONE {
                        last.places[number as usize] = entry.rows[side];
                    }
                }
            }
        }
        Ok(())
    }

    /// Takes the rows that it still has in the ranges `linked`.
    ///
    /// # Safety
    /// As for [`Partition::link`].
    unsafe fn keep<'a, R: EndedRange + 'a>(
        &mut self,
        part: usize,
        linked: impl Iterator<Item = &'a R>,
    ) -> KernelResult<()> {
        if self.numbers.is_empty() {
            return Ok(());
        }
        self.sides.iter_mut().try_for_each(LastRows::begin_move)?;
        let mut numbers = self.numbers.iter();
        let mut last = None;
        for range in linked {
            let sources = [range.rows(0), range.rows(1)];
            for (entry, &number) in range.keys().entries(part).zip(numbers.by_ref()) {
                for (side, last) in self.sides.iter_mut().enumerate() {
                    // SAFETY: forwarded to the caller.
                    unsafe { last.take(number, entry.rows[side], sources[side]) }?;
                }
            }
            for (last, source) in self.sides.iter_mut().zip(sources) {
                last.take_texts(source)?;
            }
            last = Some(sources);
        }
        for (last, source) in self.sides.iter_mut().zip(last.into_iter().flatten()) {
            last.end_move(source.layout())?;
        }
        Ok(())
    }

    /// Finds the number of each key of the ranges, and gives one to those that are new.
    ///
    /// # Safety
    /// As for [`Partition::link`].
    unsafe fn number<'a, R: EndedRange + 'a>(
        &mut self,
        part: usize,
        ranges: impl Iterator<Item = &'a R> + Clone,
        stored: Option<&mut StoredKeys>,
    ) -> KernelResult<()> {
        self.numbers.clear();
        let total: usize = ranges.clone().map(|range| range.keys().count(part)).sum();
        self.numbers.reserve(total)?;
        let mut rows = ranges.flat_map(|range| range.keys().rows(part));
        let count = match (&mut self.keys, stored) {
            (Some(keys), Some(stored)) => loop {
                // SAFETY: the rows start with a key, whose texts last.
                unsafe { stored.read_at(rows.by_ref().take(BATCH_ROWS)) }?;
                let first = self.numbers.len();
                if stored.rows() == 0 {
                    break keys.len();
                }
                self.numbers.resize(first + stored.rows(), 0)?;
                // SAFETY: as above.
                unsafe { keys.number(stored, &mut self.numbers[first..]) }?;
                keys.keep_added()?;
            },
            _ => {
                self.numbers.extend(rows.map(|_| 0))?;
                1
            }
        };
        let mut sides = self.sides.iter_mut();
        Ok(sides.try_for_each(|last| last.places.resize(count, NONE))?)
    }

    /// Adds what the rows of a side need that lie here.
    pub fn add_to(&self, side: usize, others: &mut Others) -> KernelResult<()> {
        let last = &self.sides[side];
        others.has_texts |= last.texts.taken() > 0;
        for cell in last.failed.of_rows(0..u64::MAX) {
            let row = last.rows.row(cell.row as usize);
            others.failed.push(Failed { row, ..cell })?;
        }
        Ok(())
    }

    /// Materializes any last rows still pointing into `linked` and redistributes this single
    /// partition's keys and last rows across `partitioning.count()` partitions.
    ///
    /// # Safety
    /// The rows of `linked` stay as they are until this call returns.
    #[allow(clippy::too_many_arguments)]
    pub unsafe fn reshard<'a, R: EndedRange + 'a>(
        &mut self,
        linked: impl Iterator<Item = &'a R>,
        layouts: [&RowLayout; 2],
        shape: &KeyShape,
        partitioning: Partitioning,
        tier: Tier,
        allocator: &QdbAllocator,
        stored: &mut Option<StoredKeys>,
    ) -> KernelResult<AcVec<Option<Partition>>> {
        // SAFETY: forwarded to the caller.
        unsafe { self.keep(0, linked) }?;
        self.numbers.clear();
        let part_count = partitioning.count();
        let mut out = AcVec::new_in(allocator.clone());
        out.resize_with(part_count, || None)?;
        let Some(old_keys) = &self.keys else {
            return Ok(out);
        };
        let count = old_keys.len();
        if count == 0 {
            return Ok(out);
        }
        let stored = stored
            .as_mut()
            .ok_or_else(|| KernelError::invalid("a keyed partition without stored keys"))?;
        let mut key_parts = AcVec::with_capacity_in(count, allocator.clone())?;
        let mut starts = AcVec::new_in(allocator.clone());
        starts.resize(part_count + 1, 0u32)?;
        let (rows, mut hashes) = (old_keys.keys(), [0; CHUNK]);
        for first in (0..count).step_by(CHUNK) {
            let len = CHUNK.min(count - first);
            let start = rows.row(first);
            // SAFETY: `old_keys` holds `count` valid keys.
            unsafe {
                hash_rows(
                    old_keys.form(),
                    tier,
                    start,
                    rows.stride(),
                    len,
                    &mut hashes,
                )
            };
            for &hash in hashes.iter().take(len) {
                let part = partitioning.of(hash) as u16;
                key_parts.push(part)?;
                starts[part as usize + 1] += 1;
            }
        }
        let mut offset = 0u32;
        for start in starts.iter_mut().skip(1) {
            offset += *start;
            *start = offset;
        }
        let mut grouped = AcVec::new_in(allocator.clone());
        grouped.resize(count, 0u32)?;
        let mut cursors = AcVec::new_in(allocator.clone());
        cursors.extend_from_slice(&starts[..part_count])?;
        for (key, &part) in key_parts.iter().enumerate() {
            let pos = &mut cursors[part as usize];
            grouped[*pos as usize] = key as u32;
            *pos += 1;
        }
        let strides = [layouts[0].stride(), layouts[1].stride()];
        let mut new_nums = AcVec::new_in(allocator.clone());
        for part in 0..part_count {
            let bucket = &grouped[starts[part] as usize..starts[part + 1] as usize];
            if bucket.is_empty() {
                continue;
            }
            let mut dst = Partition::new(Some(shape), strides, tier, allocator)?;
            let dst_keys = dst
                .keys
                .as_mut()
                .ok_or_else(|| KernelError::invalid("a keyed partition without a key map"))?;
            new_nums.clear();
            new_nums.reserve(bucket.len())?;
            let mut key_rows = bucket.iter().map(|&k| old_keys.keys().row(k as usize));
            loop {
                // SAFETY: `old_keys` and its texts stay alive throughout this loop.
                unsafe { stored.read_at(key_rows.by_ref().take(BATCH_ROWS)) }?;
                let first = new_nums.len();
                if stored.rows() == 0 {
                    break;
                }
                new_nums.resize(first + stored.rows(), 0)?;
                // SAFETY: as above.
                unsafe { dst_keys.number(stored, &mut new_nums[first..]) }?;
                dst_keys.keep_added()?;
            }
            let dst_count = dst_keys.len();
            for side in 0..2 {
                let src_side = &self.sides[side];
                let dst_side = &mut dst.sides[side];
                dst_side.places.resize(dst_count, NONE)?;
                dst_side.rows.extend(dst_count)?;
                dst_side.moved.clear();
                let has_texts = src_side.texts.taken() > 0;
                for (&old_num, &new_num) in bucket.iter().zip(new_nums.iter()) {
                    if src_side.places[old_num as usize] != KEPT {
                        continue;
                    }
                    dst_side.places[new_num as usize] = KEPT;
                    // SAFETY: both sides have `strides[side]` bytes per row and room for all keys.
                    unsafe {
                        copy_row(
                            src_side.rows.row(old_num as usize),
                            dst_side.rows.row(new_num as usize),
                            dst_side.rows.stride(),
                        );
                    }
                    for cell in src_side.failed.of_row(old_num as u64) {
                        // SAFETY: `src_side.errors` stays alive while copying errors.
                        unsafe { dst_side.keep_error(new_num as u64, cell) }?;
                    }
                    if has_texts {
                        dst_side.moved.push(new_num)?;
                    }
                }
                if has_texts && !dst_side.moved.is_empty() {
                    let moved = dst_side.moved.iter().map(|&n| n as usize);
                    copy_texts(
                        layouts[side],
                        &dst_side.rows,
                        moved,
                        &src_side.texts,
                        &mut dst_side.texts,
                    )?;
                }
                dst_side.moved.clear();
                dst_side.failed.sort();
                dst_side.most_texts = MIN_TEXTS.max(2 * dst_side.texts.taken());
            }
            out[part] = Some(dst);
        }
        Ok(out)
    }
}
