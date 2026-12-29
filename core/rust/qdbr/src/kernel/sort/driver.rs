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

//! The rows of one driver: the entries of the rows it reads, and of a sort with a
//! LIMIT only those that may be among the rows it keeps.

use crate::allocator::{AcVec, QdbAllocator};
use crate::kernel::error::{KernelError, KernelResult};
use crate::kernel::expr::arena::Arena;
use crate::kernel::expr::errors::CellError;
use crate::kernel::simd::{dispatch, Simd, SimdTask, Tier};
use crate::kernel::sort::encode::{rank_symbols, select, Encoder, Input, Lanes};
use crate::kernel::sort::entry::{Entry, Fixed, Variable, PAST_BYTES};
use crate::kernel::sort::keys::SortKeys;
use crate::kernel::sort::row_keys::SPARE_BYTES;
use crate::kernel::sort::run::{is_falling, is_rising, order_of, KeyOrder};
use crate::kernel::sort::{make_room, take_most};
use crate::kernel::BATCH_ROWS;
use std::mem::{take, MaybeUninit};
use std::ops::Range;
use std::ptr::{null, null_mut};
use std::simd::{simd_swizzle, Simd as Vector64};
use std::sync::atomic::{
    AtomicU64,
    Ordering::{Acquire, Relaxed, Release},
};

/// The most entries of a chunk, which one thread sorts as it is: that takes a scratch buffer of
/// its size, and a millisecond per 100,000 entries or so.
pub const CHUNK_ENTRIES: usize = 1 << 20;

/// How a driver makes room for its entries.
#[derive(Copy, Clone)]
pub struct Growth {
    /// The rows that the driver takes at most, or 0 when nothing tells. It makes room for all of
    /// them once it has a batch: a filter may leave a few of many.
    pub expected_rows: u64,
    /// See [`Sort::limit_chunks`](super::Sort::limit_chunks), or 0 for room as it needs it.
    pub rooms: usize,
}

/// The rows that a push encodes at a time: their keys, of a word or two, take less than
/// the first-level cache, and next to nothing of a query's memory.
const STEP_ROWS: usize = 256;

/// How often the drivers count the rows of a presorted input together, at most, until they have
/// as many as the LIMIT keeps: each time takes the cache line of [`Bar`] from the other drivers.
/// A driver may keep that part of the rows of the LIMIT to itself, which the others read too many.
const COUNTS: u64 = 256;

/// The most words of a key that an entry holds as a whole.
const MAX_WORDS: usize = 4;

/// Which rows a sort keeps.
#[derive(Copy, Clone, Debug)]
pub struct Limit {
    /// The rows it keeps at most, `u64::MAX` for all.
    pub rows: u64,
    /// Whether it keeps the first rows of the order rather than the last.
    pub is_first: bool,
    /// Whether the rows come in the order of the first key, one of 8 bytes, those of each
    /// driver and those of all: a sort that keeps the first rows ends at the first row of a
    /// value past them.
    pub is_presorted: bool,
}

impl Limit {
    /// The limit of a sort that keeps every row.
    pub const NONE: Self = Self {
        rows: u64::MAX,
        is_first: true,
        is_presorted: false,
    };

    /// Whether the input ends at a row that its first key tells.
    pub fn ends_input(&self) -> bool {
        self.is_presorted && self.is_first
    }

    /// The word of [`Bar`] that no row lies past.
    fn open_word(&self) -> u64 {
        if self.is_first {
            u64::MAX
        } else {
            0
        }
    }
}

/// What the drivers of a sort with a LIMIT know of each other: the first word of the keys
/// of the last row that one of them keeps, the best of theirs. A row past it is not among
/// the rows the sort keeps, whichever driver reads it.
///
/// A driver of a presorted input need not have as many rows as the sort keeps by itself: once
/// all of them together read as many, no row past the last of these is among those it keeps.
pub struct Bar {
    word: AtomicU64,
    /// The rows of a presorted input that the drivers read.
    rows: AtomicU64,
    /// A word that none of these rows lies past.
    last: AtomicU64,
}

impl Bar {
    pub fn new(limit: &Limit) -> Self {
        Self {
            word: AtomicU64::new(limit.open_word()),
            rows: AtomicU64::new(0),
            last: AtomicU64::new(0),
        }
    }

    /// The word, or `None` when no driver has as many rows as the sort keeps.
    pub(crate) fn word(&self, limit: &Limit) -> Option<u64> {
        // the word tells all by itself, and an old one only drops fewer rows
        let word = self.word.load(Relaxed);
        (word != limit.open_word()).then_some(word)
    }

    /// Makes `word` that of the bar, unless that is better.
    fn tighten(&self, limit: &Limit, word: u64) {
        if limit.is_first {
            self.word.fetch_min(word, Relaxed);
        } else {
            self.word.fetch_max(word, Relaxed);
        }
    }

    /// Counts `rows` rows of a presorted input, the last of which has the first word `word`.
    fn count(&self, rows: u64, word: u64) {
        self.last.fetch_max(word, Relaxed);
        // who sees the rows sees the word, too
        self.rows.fetch_add(rows, Release);
    }

    /// The rows counted.
    fn rows(&self) -> u64 {
        self.rows.load(Acquire)
    }

    /// Tightens the bar once `words`, the first words of the next rows of a driver, have the
    /// last row that the sort needs, and returns its word. Before them come `rows` rows: those
    /// that [`Bar::rows`] told, and others of the driver, none of which lies past `before`.
    fn reach(&self, limit: &Limit, rows: u64, before: u64, words: &[u64]) -> Option<u64> {
        let missing = limit.rows.saturating_sub(rows);
        if missing > words.len() as u64 {
            return None;
        }
        let last = self.last.load(Relaxed).max(before);
        let own = (missing as usize)
            .checked_sub(1)
            .and_then(|row| words.get(row));
        self.tighten(limit, own.map_or(last, |&word| word.max(last)));
        self.word(limit)
    }

    pub fn clear(&mut self, limit: &Limit) {
        *self = Self::new(limit);
    }
}

/// How a sort refers to its rows. Of rows with equal keys the lowest reference goes
/// first.
#[derive(Copy, Clone, Debug, PartialEq, Eq)]
pub enum Refs {
    /// The rows a sort takes count from a base on.
    Accepted(u64),
    /// The rows of a batch count from a base on.
    Rows(u64),
    /// The id of the row plus an offset.
    Ids(u64),
}

impl Refs {
    /// The references of the rows after the `taken` rows that the push took.
    fn after(self, taken: usize) -> Self {
        match self {
            Self::Accepted(base) => Self::Accepted(base + taken as u64),
            _ => self,
        }
    }

    /// The reference of row `row` of `input`, before which it took `accepted` rows.
    #[inline(always)]
    fn of(self, input: &Input, ids: &[u64], row: usize, accepted: usize) -> u64 {
        match self {
            Self::Accepted(base) => base + accepted as u64,
            Self::Rows(base) => match input.ordinals {
                Some(rows) => base + rows.get(input.from + row).copied().unwrap_or(0) as u64,
                None => base + (input.from + row) as u64,
            },
            Self::Ids(offset) => ids.get(row).copied().unwrap_or(0).wrapping_add(offset),
        }
    }
}

/// What became of the rows of a push, as Java reads it.
#[repr(C)]
#[derive(Copy, Clone, Debug, Default)]
pub struct Pushed {
    /// The rows the sort took.
    pub accepted: u64,
    /// The rows it read, less than there are when it needs no row after them.
    pub consumed: u64,
    /// The address of the rows it took, ints that rise, or 0 when it took all it
    /// read. They last until the driver's next push.
    pub rows: u64,
    /// The address of the [`CellError`] of a key that failed, or 0. It lasts as
    /// long as the batch. A sort with a failed push has no order.
    pub error: u64,
}

pub struct Chunk<E> {
    pub entries: AcVec<E>,
    /// Whether the references of the rows rise.
    pub is_row_order: bool,
    pub key_order: KeyOrder,
    /// Whether the entries hold symbols in the place of ranks.
    pub holds_symbols: bool,
}

impl<E: Entry> Chunk<E> {
    /// Notices the order of the entries from `from` on, which are new, and in the
    /// nearest cache still: the sort then need not read the whole run for it.
    fn notice_order(&mut self, tier: Tier, from: usize) {
        let new = self.entries.get(from.saturating_sub(1)..).unwrap_or(&[]);
        self.key_order = match self.key_order {
            _ if self.holds_symbols => KeyOrder::Unknown,
            KeyOrder::Rising if is_rising(tier, new) => KeyOrder::Rising,
            KeyOrder::Rising if from == 0 && is_falling(tier, new) => KeyOrder::Falling,
            KeyOrder::Falling if is_falling(tier, new) => KeyOrder::Falling,
            _ => KeyOrder::Unknown,
        };
    }
}

fn no_chunk() -> KernelError {
    KernelError::invalid("a sort without room for its rows")
}

/// The state of one driver.
pub struct Driver<E> {
    encoder: Encoder,
    /// Every chunk has room for all entries it will hold, or is the last.
    pub chunks: AcVec<Chunk<E>>,
    /// The most entries of a chunk of a sort without a LIMIT, as the last push found it.
    chunk_entries: usize,
    /// The bytes of the keys past the prefixes of the entries.
    tails: Arena,
    /// The tails of the rows that a compaction keeps.
    spare_tails: Arena,
    selected: AcVec<u32>,
    /// The last of the rows the driver keeps, once it dropped one: a row past it is
    /// not among the rows the sort keeps.
    bound: Option<E>,
    /// The first word of the bounds of all drivers, see [`Bar`], as the last push found it.
    bar: Option<u64>,
    /// Of a presorted input, the first word of the last row that the driver saw: the one that
    /// failed, if any, and otherwise the last one it read. `None` when it is not known.
    last_word: Option<u64>,
    /// The rows of a presorted input that the driver read and [`Bar`] does not count yet.
    uncounted: u64,
    /// What [`Pushed::error`] is the address of.
    failure: CellError,
    pushed: Pushed,
}

impl<E: Assemble> Driver<E> {
    pub fn new(allocator: QdbAllocator, tier: Tier) -> Self {
        Self {
            encoder: Encoder::new(allocator.clone(), tier),
            chunks: AcVec::new_in(allocator.clone()),
            chunk_entries: CHUNK_ENTRIES,
            tails: Arena::new(allocator.clone()),
            spare_tails: Arena::new(allocator.clone()),
            selected: AcVec::new_in(allocator),
            bound: None,
            bar: None,
            last_word: None,
            uncounted: 0,
            failure: CellError::default(),
            pushed: Pushed::default(),
        }
    }

    pub fn row_count(&self) -> usize {
        self.chunks.iter().map(|chunk| chunk.entries.len()).sum()
    }

    /// Forgets the rows, but not the memory of the first chunk.
    pub fn clear(&mut self) {
        self.chunks.truncate(1);
        if let Some(chunk) = self.chunks.first_mut() {
            chunk.entries.clear();
            chunk.is_row_order = true;
            chunk.key_order = KeyOrder::Rising;
            chunk.holds_symbols = false;
        }
        self.tails.clear();
        self.free_spare_tails();
        self.bound = None;
        self.last_word = None;
        self.uncounted = 0;
    }

    /// Forgets the rows, and frees the memory they took.
    pub fn release(&mut self) {
        self.clear();
        self.chunks.clear();
        self.free_tails();
    }

    /// Frees the bytes of the keys past the prefixes of the entries.
    pub fn free_tails(&mut self) {
        let allocator = self.selected.allocator();
        self.tails = Arena::new(allocator.clone());
        self.spare_tails = Arena::new(allocator.clone());
    }

    /// Frees the spare tail arena retained from prior Top-N compactions.
    pub fn free_spare_tails(&mut self) {
        self.spare_tails = Arena::new(self.selected.allocator().clone());
    }

    /// Takes the rows of `input` that the sort may keep, those before `bar` with a LIMIT.
    ///
    /// # Safety
    /// As for [`Encoder::load`].
    pub unsafe fn push(
        &mut self,
        keys: &SortKeys,
        limit: &Limit,
        bar: &Bar,
        input: &Input,
        refs: Refs,
        growth: Growth,
    ) -> KernelResult<&Pushed> {
        self.pushed = Pushed::default();
        if limit.rows == 0 {
            return Ok(&self.pushed);
        }
        let ahead = match growth.rooms {
            0 => usize::MAX,
            rooms => self.selected.allocator().free_share(rooms),
        };
        self.chunk_entries = (ahead / size_of::<E>()).clamp(STEP_ROWS, CHUNK_ENTRIES);
        self.tails.limit_chunks(ahead);
        self.bar = bar.word(limit);
        if self.bar.is_some() || self.bound.is_some() {
            if self.selected.len() < input.rows {
                self.selected.resize(input.rows, 0)?;
            }
            self.pushed.rows = self.selected.as_ptr() as u64;
        }
        let rows_before = if limit.ends_input() {
            bar.rows() + self.uncounted
        } else {
            0
        };
        let refs = match (refs, input.first_id()) {
            (Refs::Ids(offset), Some(id)) => Refs::Rows(id.wrapping_add(offset)),
            _ => refs,
        };
        let mut from = 0;
        while from < input.rows {
            let rows = (input.rows - from).min(self.step_rows(limit));
            let step = Input { from: input.from + from, rows, ..*input };
            // SAFETY: forwarded to the caller.
            let consumed =
                unsafe { self.step(keys, limit, bar, rows_before, &step, refs, growth) }?;
            self.pushed.consumed += consumed as u64;
            if self.pushed.error != 0 {
                self.failure.row += from as u32;
                break;
            }
            if consumed < rows {
                break;
            }
            from += rows;
        }
        if let (true, None, Some(word)) = (limit.ends_input(), self.bar, self.last_word) {
            self.uncounted += self.pushed.consumed;
            if self.uncounted > limit.rows / COUNTS {
                bar.count(take(&mut self.uncounted), word);
            }
        }
        Ok(&self.pushed)
    }

    /// The most rows of the next step: those that fill the last chunk, as what a chunk leaves
    /// free is lost.
    fn step_rows(&self, limit: &Limit) -> usize {
        let entries = self.chunks.last().map(|chunk| &chunk.entries);
        match entries.map_or(0, |entries| entries.capacity() - entries.len()) {
            free @ 1..STEP_ROWS if limit.rows == u64::MAX => free,
            _ => STEP_ROWS,
        }
    }

    /// Takes the rows of `input`, a part of those of the push, and returns how many it read,
    /// fewer than there are when it needs no row after them.
    /// `rows_before`: the rows that [`Bar`] or the driver counted before the push.
    ///
    /// # Safety
    /// As for [`Encoder::load`].
    #[allow(clippy::too_many_arguments)]
    unsafe fn step(
        &mut self,
        keys: &SortKeys,
        limit: &Limit,
        bar: &Bar,
        rows_before: u64,
        input: &Input,
        refs: Refs,
        growth: Growth,
    ) -> KernelResult<usize> {
        let count = keys.keys().len();
        // the push told that it takes each row it reads
        let is_open = self.pushed.rows == 0;
        if !E::HAS_TAIL && is_open && !limit.ends_input() && limit.rows != 0 {
            self.encoder.begin(keys, 0)?;
            // SAFETY: forwarded to the caller, here and below.
            return unsafe { self.step_all(keys, limit, input, refs, growth) };
        }
        self.encoder.begin(keys, input.rows)?;
        // the keys that make up the first word come first, or a text, whose views tell
        // the first bytes of it: they may drop all rows
        let first = keys.keys().iter();
        let first = first
            .take_while(|key| !key.is_text() && key.offset < 64)
            .count()
            .max(1);
        unsafe { self.encoder.load(keys, 0..first, input, input.rows, None) }?;
        let mut rows = input.rows;
        if limit.ends_input() {
            rows = self.needed_rows(limit, bar, rows_before, rows);
        } else if self.fails(rows) {
            return Ok(rows);
        }
        if rows == 0 || limit.rows == 0 {
            return Ok(rows);
        }
        let needs_ids = keys.row_key().is_some() || matches!(refs, Refs::Ids(_));
        let ids_in_first =
            keys.words().is_some() && keys.row_key().is_some_and(|offset| offset < 64);
        if ids_in_first {
            unsafe { self.encoder.read_ids(input, rows) }?;
            if let Some(offset) = keys.row_key() {
                self.encoder.encode_ids(offset, keys.row_mask(), None);
            }
        }
        let taken = self.pushed.accepted as usize;
        let mut selected = None;
        if !is_open {
            let bar = self.bar.unwrap_or(limit.open_word());
            let to = self
                .selected
                .get_mut(taken..taken + rows)
                .unwrap_or(&mut []);
            let tier = self.encoder.tier();
            // what is not known of a word must not drop its row
            let (words, mask) = self.encoder.first_words(keys, rows, !limit.is_first)?;
            let count = select(tier, words, bar & mask, limit.is_first, to);
            if count == 0 {
                return Ok(rows);
            }
            selected = Some(taken..taken + count);
        }
        if first < count {
            unsafe { self.encoder.load(keys, first..count, input, rows, None) }?;
            if self.fails(rows) {
                if !limit.ends_input() {
                    return Ok(rows);
                }
                // the sort may not need the row that fails, which those before it tell
                rows = self.valid_rows(rows);
                self.last_word = self.encoder.lane(0).get(rows).copied();
                if let Some(range) = &mut selected {
                    let selected = self.selected.get(range.clone()).unwrap_or(&[]);
                    range.end =
                        range.start + selected.partition_point(|&row| (row as usize) < rows);
                }
                if rows == 0 || selected.as_ref().is_some_and(Range::is_empty) {
                    return Ok(rows);
                }
            }
        }
        if needs_ids && !ids_in_first {
            match &selected {
                Some(range) => {
                    let surviving = self.selected.get(range.clone()).unwrap_or(&[]);
                    unsafe { self.encoder.read_ids_selected(input, rows, surviving) }?;
                    if let Some(offset) = keys.row_key() {
                        self.encoder
                            .encode_ids_selected(offset, keys.row_mask(), surviving);
                    }
                }
                None => {
                    unsafe { self.encoder.read_ids(input, rows) }?;
                    if let Some(offset) = keys.row_key() {
                        self.encoder.encode_ids(offset, keys.row_mask(), None);
                    }
                }
            }
        }
        let refs = refs.after(taken);
        self.open_chunk(keys, limit, input, refs, rows, selected.clone(), growth)?;
        let Some(chunk) = self.chunks.last_mut() else {
            return Err(no_chunk());
        };
        let from = chunk.entries.len();
        let batch = Batch {
            input,
            refs,
            rows,
            first_row: input.from as u32,
            selected: selected.and_then(|range| self.selected.get_mut(range)),
            bound: self.bound.as_ref(),
            is_first: limit.is_first,
        };
        let accepted = unsafe {
            E::assemble(
                keys,
                &mut self.encoder,
                batch,
                &mut chunk.entries,
                &mut self.tails,
            )
        }?;
        chunk.notice_order(self.encoder.tier(), from);
        self.pushed.accepted += accepted as u64;
        Ok(rows)
    }

    /// Takes all rows of `input` as [`Driver::step`] does, for entries whose words are
    /// the whole key.
    ///
    /// # Safety
    /// As for [`Encoder::load`].
    unsafe fn step_all(
        &mut self,
        keys: &SortKeys,
        limit: &Limit,
        input: &Input,
        refs: Refs,
        growth: Growth,
    ) -> KernelResult<usize> {
        let rows = input.rows;
        // as nothing else reads them, the lanes need no memory of the query
        let mut words = [MaybeUninit::uninit(); MAX_WORDS * STEP_ROWS];
        let mut lanes = Lanes::new(&mut words, STEP_ROWS, rows);
        let all = 0..keys.keys().len();
        // SAFETY: forwarded to the caller, here and below.
        unsafe { self.encoder.load(keys, all, input, rows, Some(&mut lanes)) }?;
        if self.fails(rows) {
            return Ok(rows);
        }
        if keys.row_key().is_some() || matches!(refs, Refs::Ids(_)) {
            unsafe { self.encoder.read_ids(input, rows) }?;
        }
        if let Some(offset) = keys.row_key() {
            let mask = keys.row_mask();
            self.encoder.encode_ids(offset, mask, Some(&mut lanes));
        }
        let refs = refs.after(self.pushed.accepted as usize);
        self.open_chunk(keys, limit, input, refs, rows, None, growth)?;
        let Some(chunk) = self.chunks.last_mut() else {
            return Err(no_chunk());
        };
        let from = chunk.entries.len();
        let (tier, ids) = (self.encoder.tier(), self.encoder.ids());
        let to = &mut chunk.entries;
        let first = match refs {
            Refs::Accepted(base) => Some(base),
            Refs::Rows(base) if input.ordinals.is_none() => Some(base + input.from as u64),
            _ => None,
        };
        // SAFETY: the keys fill the words of an entry for each of the rows, which are at
        // most `STEP_ROWS`.
        unsafe {
            match first {
                Some(first) => E::gather(tier, &words, rows, |row| first + row as u64, to),
                None => E::gather(tier, &words, rows, |row| refs.of(input, ids, row, row), to),
            }
        }?;
        chunk.notice_order(self.encoder.tier(), from);
        self.pushed.accepted += rows as u64;
        Ok(rows)
    }

    /// Makes room for the next `rows` rows in the last chunk, a new one where that is
    /// full.
    #[allow(clippy::too_many_arguments)]
    fn open_chunk(
        &mut self,
        keys: &SortKeys,
        limit: &Limit,
        input: &Input,
        refs: Refs,
        rows: usize,
        selected: Option<Range<usize>>,
        growth: Growth,
    ) -> KernelResult<()> {
        let is_row_order = self.rows_rise(refs, input, rows, selected);
        let is_limited = limit.rows != u64::MAX;
        let held = self.row_count();
        let expected = match held {
            0..BATCH_ROWS => 0,
            _ => growth.expected_rows as usize,
        };
        let more = expected
            .saturating_sub(held)
            .max(held)
            .min(self.chunk_entries);
        let mut has_room = false;
        if let Some(Chunk { entries, .. }) = self.chunks.last_mut() {
            let count = entries.len() + rows;
            has_room = count <= entries.capacity();
            if !has_room && (is_limited || count <= self.chunk_entries) {
                let more = more.min(self.chunk_entries.saturating_sub(entries.len()));
                match take_most(more, rows, |more| Ok(entries.reserve(more)?)) {
                    Ok(()) => has_room = true,
                    // `reserve` doubles the chunk at least, a new one takes no more than it needs
                    Err(error) if is_limited || !error.is_out_of_memory() => return Err(error),
                    Err(_) => {}
                }
            }
        }
        if !has_room {
            if self.chunks.is_empty() {
                make_room(&mut self.chunks, 1)?;
            }
            let allocator = self.selected.allocator().clone();
            self.chunks.push(Chunk {
                entries: take_most(more, rows, |more| {
                    Ok(AcVec::with_capacity_in(more, allocator.clone())?)
                })?,
                is_row_order: true,
                key_order: KeyOrder::Rising,
                holds_symbols: false,
            })?;
        }
        let chunk = self.chunks.last_mut().ok_or_else(no_chunk)?;
        chunk.is_row_order &= is_row_order;
        chunk.holds_symbols |= keys.holds_symbols();
        Ok(())
    }

    /// How many of the next `rows` rows of a presorted input the sort needs, whose first keys
    /// the encoder has: those before the first one that fails, and up to the bar, which they may
    /// tighten.
    fn needed_rows(&mut self, limit: &Limit, bar: &Bar, rows_before: u64, rows: usize) -> usize {
        let valid = self.valid_rows(rows);
        let words = self.encoder.lane(0).get(..valid).unwrap_or(&[]);
        if self.bar.is_none() {
            let (rows, before) = (rows_before + self.pushed.consumed, self.last_word);
            self.bar = bar.reach(limit, rows, before.unwrap_or(0), words);
        }
        self.last_word = words.last().copied().or(self.last_word);
        let needed = self
            .bar
            .map_or(valid, |bar| words.partition_point(|&word| word <= bar));
        if needed == valid {
            self.fails(rows);
        }
        needed
    }

    /// The rows before the first of `rows` rows of which a key failed.
    fn valid_rows(&self, rows: usize) -> usize {
        self.encoder
            .failure(rows)
            .map_or(rows, |error| error.row as usize)
    }

    /// The first word of the last row that this driver saw on a presorted input.
    pub fn last_word(&self) -> Option<u64> {
        self.last_word
    }

    /// Whether a key of a row before `rows` failed, which the push then tells.
    fn fails(&mut self, rows: usize) -> bool {
        let Some(&failure) = self.encoder.failure(rows) else {
            return false;
        };
        // the encoder may move its own as it reads more keys
        self.failure = failure;
        self.pushed.error = &raw const self.failure as u64;
        true
    }

    /// Whether the references of the next rows strictly rise from the last one on.
    fn rows_rise(
        &self,
        refs: Refs,
        input: &Input,
        rows: usize,
        selected: Option<Range<usize>>,
    ) -> bool {
        let last = self
            .chunks
            .iter()
            .rev()
            .find_map(|chunk| chunk.entries.last());
        let first = match refs {
            Refs::Accepted(base) => Some(base),
            Refs::Rows(base) => match input.ordinals {
                Some(ordinals) => {
                    // a push of rows that are not there fails as it reads them
                    let rows = ordinals.get(input.from..input.from + rows).unwrap_or(&[]);
                    if !rows.windows(2).all(|w| w[0] < w[1]) {
                        return false;
                    }
                    rows.first().map(|&row| base + row as u64)
                }
                None => Some(base + input.from as u64),
            },
            Refs::Ids(offset) => {
                let ids = self.encoder.ids();
                match selected {
                    Some(range) => {
                        let surviving = self.selected.get(range).unwrap_or(&[]);
                        if !surviving.windows(2).all(|w| {
                            ids[w[0] as usize].wrapping_add(offset)
                                < ids[w[1] as usize].wrapping_add(offset)
                        }) {
                            return false;
                        }
                        surviving
                            .first()
                            .map(|&row| ids[row as usize].wrapping_add(offset))
                    }
                    None => {
                        if !ids
                            .windows(2)
                            .all(|w| w[0].wrapping_add(offset) < w[1].wrapping_add(offset))
                        {
                            return false;
                        }
                        ids.first().map(|&id| id.wrapping_add(offset))
                    }
                }
            }
        };
        match (last, first) {
            (Some(last), Some(first)) => last.row() < first,
            _ => true,
        }
    }

    /// Drops all rows but those that `limit` keeps, and tells the other drivers of the last
    /// of them.
    pub fn compact(&mut self, keys: &SortKeys, limit: &Limit, bar: &Bar) -> KernelResult<()> {
        let Some(chunk) = self.chunks.first_mut() else {
            return Ok(());
        };
        if chunk.holds_symbols {
            rank_symbols(self.encoder.tier(), keys, &mut chunk.entries);
            chunk.holds_symbols = false;
        }
        let entries = &mut chunk.entries;
        let count = entries.len();
        let keep = limit.rows.min(usize::MAX as u64) as usize;
        if keep == 0 {
            entries.clear();
            chunk.is_row_order = true;
            chunk.key_order = KeyOrder::Rising;
            chunk.holds_symbols = false;
            self.tails.clear();
            self.bound = None;
            return Ok(());
        }
        if keep > count {
            return Ok(());
        }
        let last = if limit.is_first {
            keep - 1
        } else {
            count - keep
        };
        let bound_index = if limit.is_first { last } else { 0 };
        entries.select_nth_unstable_by(last, order_of);
        if !limit.is_first {
            entries.copy_within(last.., 0);
        }
        entries.truncate(keep);
        chunk.is_row_order = false;
        chunk.key_order = KeyOrder::Unknown;
        self.bound = entries.get(bound_index).copied();
        if let Some(bound) = &self.bound {
            bar.tighten(limit, bound.word(0));
        }
        if E::HAS_TAIL {
            self.spare_tails.clear();
            E::move_tails(entries, &mut self.spare_tails)?;
            std::mem::swap(&mut self.tails, &mut self.spare_tails);
            self.bound = entries.get(bound_index).copied();
        }
        Ok(())
    }

    /// Numbers the rows the driver holds anew, from `base` on in the order of their
    /// references, which less `base` are places of `slots`: a slot gets the new place of
    /// its row, and -1 for none.
    pub fn renumber(&mut self, base: u64, slots: &mut [i32]) -> KernelResult<()> {
        slots.fill(-1);
        let Some(chunk) = self.chunks.first_mut() else {
            return Ok(());
        };
        let count = slots.len();
        let outside =
            |row: u64| KernelError::invalid(format!("row {row} of {count} rows of a sort"));
        let place = |entry: &E| entry.row().wrapping_sub(base);
        for entry in chunk.entries.iter() {
            let row = place(entry);
            *slots.get_mut(row as usize).ok_or_else(|| outside(row))? = 0;
        }
        // no branch, as any row may be one that stays
        let mut next = 0;
        for slot in slots.iter_mut() {
            let is_kept = *slot == 0;
            *slot = if is_kept { next } else { -1 };
            next += is_kept as i32;
        }
        for entry in chunk.entries.iter_mut().chain(self.bound.as_mut()) {
            let row = place(entry);
            let slot = *slots.get(row as usize).ok_or_else(|| outside(row))?;
            entry.set_row(base + slot as u64);
        }
        Ok(())
    }
}

/// The rows of a push that may become entries.
pub struct Batch<'a, E> {
    input: &'a Input<'a>,
    refs: Refs,
    rows: usize,
    /// The row of the push that the first row is.
    first_row: u32,
    /// The rows that the first word does not drop, which become those the sort takes, or
    /// `None` for all rows.
    selected: Option<&'a mut [u32]>,
    /// The entry that a row has to go before, or after with `is_first` unset.
    bound: Option<&'a E>,
    is_first: bool,
}

impl<E: Entry> Batch<'_, E> {
    /// How many rows may become entries.
    fn len(&self) -> usize {
        self.selected.as_ref().map_or(self.rows, |rows| rows.len())
    }

    /// The row of the batch at `at` of those that may become entries.
    #[inline(always)]
    fn row(&self, at: usize) -> usize {
        self.selected.as_ref().map_or(at, |rows| rows[at] as usize)
    }

    /// The reference of `row`, before which the sort took `accepted` rows.
    #[inline(always)]
    fn refer(&self, ids: &[u64], row: usize, accepted: usize) -> u64 {
        self.refs.of(self.input, ids, row, accepted)
    }

    /// Whether the sort takes `entry`, that of the row at `at`, after `accepted` others.
    #[inline(always)]
    fn takes(&mut self, at: usize, entry: &E, accepted: usize) -> bool {
        let is_within = self.bound.is_none_or(|bound| {
            if self.is_first {
                entry.is_before(bound)
            } else {
                bound.is_before(entry)
            }
        });
        if let Some(rows) = self.selected.as_mut().filter(|_| is_within) {
            rows[accepted] = self.first_row + rows[at];
        }
        is_within
    }
}

/// The entries of one layout.
pub trait Assemble: Entry {
    /// Appends the entries of the first `rows` rows of `lanes`, lanes of [`STEP_ROWS`]
    /// rows, with the references that `refer` gives. Entries with a tail are not made of
    /// lanes alone.
    ///
    /// # Safety
    /// The lanes hold a value for every word of an entry and each of the rows.
    unsafe fn gather(
        tier: Tier,
        lanes: &[MaybeUninit<u64>; MAX_WORDS * STEP_ROWS],
        rows: usize,
        refer: impl Fn(usize) -> u64,
        entries: &mut AcVec<Self>,
    ) -> KernelResult<()>;

    /// Appends the entries of the rows of `batch` that go before its bound to
    /// `entries`, which has room for them, and returns how many there are.
    ///
    /// # Safety
    /// `encoder` read every key for the rows, and what it read is still valid.
    /// `tails` lasts as long as the entries.
    unsafe fn assemble(
        keys: &SortKeys,
        encoder: &mut Encoder,
        batch: Batch<Self>,
        entries: &mut AcVec<Self>,
        tails: &mut Arena,
    ) -> KernelResult<usize>;

    /// Copies the bytes past the words of all `entries` into `tails` atomically so that an OOM
    /// error leaves every entry pointing at its previous arena.
    fn move_tails(entries: &mut [Self], tails: &mut Arena) -> KernelResult<()>;
}

/// Writes the entries of the rows of lanes, see [`Assemble::gather`], which vouches for
/// the memory at both addresses.
struct Gather<F, const N: usize> {
    lanes: *const u64,
    rows: usize,
    refer: F,
    to: *mut Fixed<N>,
}

impl<F: Fn(usize) -> u64, const N: usize> SimdTask for Gather<F, N> {
    type Output = ();

    #[inline(always)]
    fn run<S: Simd>(self, _simd: S) {
        /// The rows that an `N == 1` step interleaves.
        const WIDTH: usize = 8;
        /// The rows that an `N == 2` step interleaves (4 entries = 12 u64s = 3 x 4-lane stores).
        const WIDTH_2: usize = 4;
        let mut from = 0;
        while N == 1 && from + WIDTH <= self.rows {
            let refs = std::array::from_fn(|at| (self.refer)(from + at));
            // SAFETY: the lane holds this many values, and an entry is two longs.
            unsafe {
                let words = self.lanes.add(from).cast::<Vector64<u64, WIDTH>>();
                let (low, high) = words
                    .read_unaligned()
                    .interleave(Vector64::from_array(refs));
                let to = self.to.add(from).cast::<[Vector64<u64, WIDTH>; 2]>();
                to.write_unaligned([low, high]);
            }
            from += WIDTH;
        }
        while N == 2 && from + WIDTH_2 <= self.rows {
            let refs = Vector64::from_array(std::array::from_fn::<u64, WIDTH_2, _>(|at| {
                (self.refer)(from + at)
            }));
            // SAFETY: both lanes hold `rows` values each, and 4 `Fixed<2>` entries occupy 12 longs.
            unsafe {
                let w0 = self
                    .lanes
                    .add(from)
                    .cast::<Vector64<u64, WIDTH_2>>()
                    .read_unaligned();
                let w1 = self
                    .lanes
                    .add(STEP_ROWS + from)
                    .cast::<Vector64<u64, WIDTH_2>>()
                    .read_unaligned();
                let (ab_lo, ab_hi) = w0.interleave(w1);
                let out0 = simd_swizzle!(ab_lo, refs, [0, 1, 4, 2]);
                let bc1 = simd_swizzle!(ab_lo, refs, [3, 5, 3, 5]);
                let out1 = simd_swizzle!(bc1, ab_hi, [0, 1, 4, 5]);
                let out2 = simd_swizzle!(ab_hi, refs, [6, 2, 3, 7]);
                let to = self.to.add(from).cast::<[Vector64<u64, WIDTH_2>; 3]>();
                to.write_unaligned([out0, out1, out2]);
            }
            from += WIDTH_2;
        }
        for row in from..self.rows {
            // SAFETY: the lanes hold `rows` values each, and there is room for as many
            // entries.
            unsafe {
                let word = |lane: usize| *self.lanes.add(lane * STEP_ROWS + row);
                let words = std::array::from_fn(word);
                self.to
                    .add(row)
                    .write(Fixed { words, row: (self.refer)(row) });
            }
        }
    }
}

impl<const N: usize> Assemble for Fixed<N> {
    unsafe fn gather(
        tier: Tier,
        lanes: &[MaybeUninit<u64>; MAX_WORDS * STEP_ROWS],
        rows: usize,
        refer: impl Fn(usize) -> u64,
        entries: &mut AcVec<Self>,
    ) -> KernelResult<()> {
        const { assert!(N <= MAX_WORDS) };
        let rows = rows.min(STEP_ROWS);
        entries.reserve(rows)?;
        let len = entries.len();
        let to = entries.as_mut_ptr().wrapping_add(len);
        dispatch(
            tier,
            Gather { lanes: lanes.as_ptr().cast(), rows, refer, to },
        );
        // SAFETY: the task wrote as many entries into the room for them.
        unsafe { entries.set_len(len + rows) };
        Ok(())
    }

    unsafe fn assemble(
        _keys: &SortKeys,
        encoder: &mut Encoder,
        mut batch: Batch<Self>,
        entries: &mut AcVec<Self>,
        _tails: &mut Arena,
    ) -> KernelResult<usize> {
        let rows = batch.rows;
        let lanes: [&[u64]; N] = std::array::from_fn(|lane| encoder.lane(lane));
        if lanes.iter().any(|lane| lane.len() < rows) {
            return Err(KernelError::invalid("a push past its lanes"));
        }
        entries.reserve(rows)?;
        let held = entries.len();
        let to = entries.as_mut_ptr().wrapping_add(held);
        let mut accepted = 0;
        for at in 0..batch.len() {
            let row = batch.row(at);
            // SAFETY: the rows of a batch are less than `rows`, the size of the lanes.
            let words = lanes.map(|lane| unsafe { *lane.get_unchecked(row) });
            let row = batch.refer(encoder.ids(), row, accepted);
            let entry = Self { words, row };
            if batch.takes(at, &entry, accepted) {
                // SAFETY: the entries have room for `rows` more, one for each row.
                unsafe { to.add(accepted).write(entry) };
                accepted += 1;
            }
        }
        // SAFETY: the loop wrote as many entries.
        unsafe { entries.set_len(held + accepted) };
        Ok(accepted)
    }

    fn move_tails(_entries: &mut [Self], _tails: &mut Arena) -> KernelResult<()> {
        Ok(())
    }
}

impl Assemble for Variable {
    unsafe fn gather(
        _tier: Tier,
        _lanes: &[MaybeUninit<u64>; MAX_WORDS * STEP_ROWS],
        _rows: usize,
        _refer: impl Fn(usize) -> u64,
        _entries: &mut AcVec<Self>,
    ) -> KernelResult<()> {
        Err(KernelError::invalid("an entry with a tail of lanes alone"))
    }

    unsafe fn assemble(
        keys: &SortKeys,
        encoder: &mut Encoder,
        mut batch: Batch<Self>,
        entries: &mut AcVec<Self>,
        tails: &mut Arena,
    ) -> KernelResult<usize> {
        entries.reserve(batch.len())?;
        let held = entries.len();
        let to = entries.as_mut_ptr().wrapping_add(held);
        let (mut from, mut accepted) = (0, 0);
        while from < batch.len() {
            let rows = (from..batch.len()).map(|at| batch.row(at));
            // SAFETY: forwarded to the caller.
            unsafe { encoder.encode_rows(keys, rows) }?;
            let row_keys = encoder.row_keys();
            let size: usize = row_keys.iter().map(|key| key.tail().len()).sum();
            let room = if size > 0 {
                tails.reserve(size + SPARE_BYTES, 1)?.as_mut_ptr()
            } else {
                null_mut()
            };
            let mut stored = 0;
            for (at, key) in (from..).zip(row_keys.iter()) {
                let words = key.words();
                let row = batch.refer(encoder.ids(), key.row, accepted);
                // SAFETY: the first entry reads the key while the encoder keeps it. The
                // room for the tails of the block and for an entry per row has place for
                // the others; the arena moves none, and lasts as long as the entries.
                unsafe {
                    let tail = key.tail();
                    let entry = Self::new(words, key.size(), tail.as_ptr(), row);
                    if batch.takes(at, &entry, accepted) {
                        let stored_tail = if !tail.is_empty() {
                            let dst = room.add(stored);
                            key.copy_tail(dst);
                            stored += tail.len();
                            dst.cast_const()
                        } else {
                            null()
                        };
                        let entry = Self::new(words, key.size(), stored_tail, row);
                        to.add(accepted).write(entry);
                        accepted += 1;
                    }
                }
            }
            if stored > 0 {
                // SAFETY: `size >= stored > 0`, so `room` holds at least `stored + SPARE_BYTES` bytes.
                unsafe {
                    room.add(stored)
                        .cast::<[u8; PAST_BYTES]>()
                        .write([0; PAST_BYTES])
                };
                tails.commit(stored)?;
            }
            from += row_keys.rows();
        }
        // SAFETY: the loop wrote as many entries.
        unsafe { entries.set_len(held + accepted) };
        Ok(accepted)
    }

    fn move_tails(entries: &mut [Self], tails: &mut Arena) -> KernelResult<()> {
        let mut total = 0usize;
        for entry in entries.iter() {
            if entry.has_more() {
                total = total
                    .checked_add(entry.tail().len())
                    .ok_or_else(|| KernelError::invalid("sort tail bytes overflow"))?;
            }
        }
        if total == 0 {
            return Ok(());
        }
        let need = total
            .checked_add(PAST_BYTES)
            .ok_or_else(|| KernelError::invalid("sort tail bytes overflow"))?;
        let room = tails.reserve(need, 1)?;
        let base = room.as_mut_ptr();
        let mut stored = 0usize;
        for entry in entries.iter() {
            if entry.has_more() {
                let tail = entry.tail();
                // SAFETY: `room` holds `total + PAST_BYTES` bytes and `stored + tail.len() <= total`.
                unsafe {
                    std::ptr::copy_nonoverlapping(tail.as_ptr(), base.add(stored), tail.len());
                }
                stored += tail.len();
            }
        }
        room[stored..stored + PAST_BYTES].fill(0);
        let committed = tails.commit(stored)?.as_ptr();
        let mut offset = 0usize;
        for entry in entries.iter_mut() {
            if entry.has_more() {
                let len = entry.tail().len();
                // SAFETY: the arena moves none of its values and lasts as long as the entries.
                unsafe { entry.set_tail(committed.add(offset)) };
                offset += len;
            }
        }
        Ok(())
    }
}
