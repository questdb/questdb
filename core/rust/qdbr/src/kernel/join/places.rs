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

//! How an integer key finds its rows without a hash.
//!
//! The *place* of a key is its distance from the smallest one, so a table whose keys lie
//! close enough needs neither hashes nor comparisons. What it keeps depends on what the join
//! asks and on how many places have a key:
//!
//! - [`KeySet`]: a bit per place, and no rows. It serves a join that only asks whether a
//!   key is there, or one whose keys have a row each of which nobody reads a value.
//! - [`Ordered`]: the rows in the order of their keys, each at the *number* of its key. A
//!   table with as many rows as places, or more, numbers its keys by their place. In any
//!   other one the number is that of the keys before: 64 bits tell which places have a key,
//!   and beside them stands how many do in all words before. That takes a quarter of a byte
//!   per place, and as the rows have no gaps they stay as near to each other as they can.
//!
//!   With one row per key the number leads to the row. When some keys have several, an entry
//!   of 4 bytes per number leads to the first of them, which lie back to back.
//!
//! None of these takes more memory than the [`Hashed`](super::index::Hashed) index that it
//! replaces, or [`small_bytes`].
//!
//! # The search
//!
//! A search takes a chunk of rows through each step before the next step starts: the places,
//! which vectors compute, then the memory at them. No step branches on a row that finds or
//! lacks its key. In a table larger than the caches each step first asks for the memory of
//! the next one.
//!
//! A rank takes more than the bit that tells whether there is one. When a join needs the rows with
//! a key alone, and fewer than half of a chunk had one, the search tests the bits of the next chunk
//! first, and ranks what is left.
//!
//! Instructions per row for x86, counted in the compiled code; nobody measured them there:
//! the place 10 (SSE2), 2.8 (AVX2) and 0.8 (AVX-512), a bit and what it selects 7, a row by
//! its rank 13, and 33 with SSE2, which has none that counts bits. When the bit comes first it
//! takes 10, and the rank 12 (29 with SSE2) for each row with a key. Gathers of AVX-512 would
//! take a bit and a rank to about 2 and 4, and half of the cycles on Intel, but no fewer on Zen
//! 4, which runs a gather as microcode. This is left out until such a processor can measure it.

use crate::allocator::QdbAllocator;
use crate::kernel::error::KernelResult;
use crate::kernel::join::found::Found;
use crate::kernel::join::index::prefetch_row;
use crate::kernel::key_columns::StoredWord;
use crate::kernel::partition::Partitioning;
use crate::kernel::prefetch::prefetch_read;
use crate::kernel::row_store::{Block, RowRun};
use crate::kernel::simd::{dispatch, KeyRange, Simd, SimdTask, Tier, CHUNK};
use std::cell::UnsafeCell;
use std::hint::select_unpredictable;
use std::ops::Range;
use std::sync::atomic::{AtomicBool, AtomicU64, Ordering};
use std::sync::OnceLock;

/// The memory that an index by place may take for each row whatever the hashed one would: 5
/// [`Word`]s. To make them takes about as many instructions as the rest of the build does for the
/// row, and a probe with three times the rows of the build gets them back.
const SMALL_ROW_BYTES: u64 = 80;
/// The least and the most of that memory. The most lies in the second-level cache.
const SMALL_BYTES: [u64; 2] = [1 << 13, 1 << 16];
/// The rows from which a single driver spreads them by place, and then lays out what lies together.
/// It lays out fewer as fast without that, as it touches each row once.
const SPREAD_ROWS: usize = 1 << 18;
/// The rows that a search takes through its steps at once.
const SEARCHED: usize = 128;
/// The bits of a [`KeySet`] from which a build asks for them ahead.
const FAR_BYTES: usize = 1 << 19;

/// The memory that an index by place for `rows` rows may take whatever the hashed one would, as it
/// spares each row of a probe its hash and the test of a tag.
pub fn small_bytes(rows: usize) -> u64 {
    let [least, most] = SMALL_BYTES;
    (rows as u64)
        .saturating_mul(SMALL_ROW_BYTES)
        .clamp(least, most)
}

/// The distance of each key from the smallest one.
#[derive(Copy, Clone, Debug)]
pub struct Places {
    min: u64,
    /// The integers from the smallest key to the largest. The place of this number is that of
    /// the sentinel, and the next one that of every other word.
    keys: u64,
    sentinel: u64,
}

impl Places {
    pub fn new(range: &KeyRange, sentinel: i64) -> Self {
        let keys = if range.is_empty() {
            0
        } else {
            // the number of keys less one fits a u64 whatever the range
            range.distance().saturating_add(1)
        };
        Self {
            min: range.min as u64,
            keys,
            sentinel: sentinel as u64,
        }
    }

    /// The number of places, or `u64::MAX` when that is out of all proportion.
    pub fn count(self) -> u64 {
        self.keys.saturating_add(2)
    }

    #[inline(always)]
    pub fn of(self, word: u64) -> u64 {
        let place = word.wrapping_sub(self.min);
        let place = if place < self.keys {
            place
        } else {
            self.keys + 1
        };
        if word == self.sentinel {
            self.keys
        } else {
            place
        }
    }

    /// Writes the place of each of the `len` rows from `start` on, `stride` bytes apart, at
    /// most a chunk of them.
    ///
    /// # Safety
    /// The rows start with a `W`.
    #[inline(always)]
    pub unsafe fn of_rows<W: StoredWord>(
        self,
        start: u64,
        stride: usize,
        len: usize,
        places: &mut [u64; CHUNK],
    ) {
        for (at, word) in places.iter_mut().take(len).enumerate() {
            // SAFETY: forwarded to the caller.
            *word = unsafe { W::read(start + (at * stride) as u64) }.word();
        }
        // a loop of its own, as it runs on vectors
        for place in places.iter_mut().take(len) {
            *place = self.of(*place);
        }
    }
}

/// Which places a partition of the rows has.
#[derive(Copy, Clone, Debug)]
pub struct PlacePartitions {
    places: Places,
    shift: u32,
}

impl PlacePartitions {
    /// The partition of a place.
    #[inline(always)]
    pub fn of(self, place: u64) -> usize {
        (place >> self.shift) as usize
    }

    pub fn count(self) -> usize {
        self.of(self.places.count() - 1) + 1
    }

    /// Writes the partition of each of the `len` rows from `start` on.
    ///
    /// # Safety
    /// As for [`Places::of_rows`].
    #[inline(always)]
    pub unsafe fn of_rows<W: StoredWord>(
        self,
        start: u64,
        stride: usize,
        len: usize,
        parts: &mut [u64; CHUNK],
    ) {
        // SAFETY: forwarded to the caller.
        unsafe { self.places.of_rows::<W>(start, stride, len, parts) };
        for part in parts.iter_mut().take(len) {
            *part = self.of(*part) as u64;
        }
    }

    fn places(self, partition: usize) -> Range<u64> {
        let end = (partition as u64 + 1) << self.shift;
        (partition as u64) << self.shift..end.min(self.places.count())
    }
}

/// The keys of a table, a bit for the place of each.
pub struct KeySet {
    places: Places,
    bits: UnsafeCell<Block>,
}

// SAFETY: `bits` is mutated via `UnsafeCell` only during teardown after all probes end.
unsafe impl Send for KeySet {}
// SAFETY: as above.
unsafe impl Sync for KeySet {}

impl KeySet {
    /// The set without a key.
    pub fn empty(allocator: &QdbAllocator) -> Self {
        let places = Places::new(&KeyRange::EMPTY, 0);
        Self {
            places,
            bits: UnsafeCell::new(Block::empty(allocator)),
        }
    }

    /// The bytes that a set takes.
    pub fn bytes(places: Places) -> u64 {
        places.count().div_ceil(64).saturating_mul(8)
    }

    pub fn new(places: Places, allocator: &QdbAllocator) -> KernelResult<Self> {
        let bits = UnsafeCell::new(Block::zeroed(Self::bytes(places) as usize, allocator)?);
        Ok(Self { places, bits })
    }

    pub fn size(&self) -> usize {
        // SAFETY: `bits` is immutable until teardown.
        unsafe { (*self.bits.get()).size() }
    }

    /// Frees the bitset block once no probes read this set.
    ///
    /// # Safety
    /// No other thread reads or mutates this set concurrently.
    pub unsafe fn free_memory(&self, allocator: &QdbAllocator) {
        // SAFETY: caller guarantees exclusive access during teardown.
        unsafe { *self.bits.get() = Block::empty(allocator) };
    }

    /// Adds the keys of `run`, and sets `has_repeats` when one was there before. With
    /// `needs_unique` it ends soon after that. Any number of threads add keys at once, unless
    /// one says that it `is_alone`.
    ///
    /// # Safety
    /// The rows start with a `W` that lies in the range of the places.
    pub unsafe fn add<W: StoredWord>(
        &self,
        run: RowRun,
        stride: usize,
        is_alone: bool,
        needs_unique: bool,
        has_repeats: &AtomicBool,
    ) {
        let is_far = self.size() > FAR_BYTES;
        let mut places = [0; CHUNK];
        for first in (0..run.rows).step_by(CHUNK) {
            if needs_unique && has_repeats.load(Ordering::Relaxed) {
                return;
            }
            let len = CHUNK.min(run.rows - first);
            let start = run.start as u64 + (first * stride) as u64;
            // SAFETY: forwarded to the caller.
            unsafe { self.places.of_rows::<W>(start, stride, len, &mut places) };
            let places = places.get(..len).unwrap_or_default();
            if is_far {
                places
                    .iter()
                    .for_each(|place| prefetch_read(self.word(place / 64)));
            }
            // keys that follow each other share a word, which takes them at once
            let mut is_repeated = false;
            let (mut at, mut bits) = (0, 0u64);
            for place in places {
                if place / 64 != at {
                    // SAFETY: the word is that of a place, or the first one.
                    is_repeated |= unsafe { self.set(at, bits, is_alone) };
                    (at, bits) = (place / 64, 0);
                }
                let bit = 1 << (place % 64);
                is_repeated |= bits & bit != 0;
                bits |= bit;
            }
            // SAFETY: as above.
            is_repeated |= unsafe { self.set(at, bits, is_alone) };
            if is_repeated {
                has_repeats.store(true, Ordering::Relaxed);
            }
        }
    }

    #[inline(always)]
    fn word(&self, at: u64) -> *mut u64 {
        // SAFETY: `bits` is immutable during mark/search.
        (unsafe { (*self.bits.get()).ptr() } as *mut u64).wrapping_add(at as usize)
    }

    /// Sets `bits` in the word `at`, and returns whether one of them was set.
    ///
    /// # Safety
    /// The set has the word.
    #[inline(always)]
    unsafe fn set(&self, at: u64, bits: u64, is_alone: bool) -> bool {
        // SAFETY: while keys come in, all threads use the words as atomics.
        let word = unsafe { AtomicU64::from_ptr(self.word(at)) };
        let mut before = word.load(Ordering::Relaxed);
        if before & bits != bits {
            if is_alone {
                // a processor of x86 would lock the bus for more
                word.store(before | bits, Ordering::Relaxed);
            } else {
                before = word.fetch_or(bits, Ordering::Relaxed);
            }
        }
        before & bits != 0
    }

    /// Tells `found` of each of `words` whether the set has it, and returns it.
    pub fn search<F: Found>(&self, tier: Tier, words: &[u64], is_large: bool, found: F) -> F {
        let lookup = InSet { bits: self.word(0) };
        search(tier, self.places, words, lookup, is_large, found)
    }
}

/// How the keys of an [`Ordered`] table are numbered.
enum Numbers {
    /// By their place.
    Places,
    /// By the keys before them: for each 64 places the bits of those with a key, and the
    /// rows of the keys in the words before, see [`Word`].
    Ranks(UnsafeCell<Block>),
}

/// The bits of 64 places, and the number of the first key among them.
type Word = [u64; 2];

/// Rows in the order of their keys.
pub struct Ordered {
    places: Places,
    partitions: PlacePartitions,
    numbers: Numbers,
    /// What leads from the number of a key to its first row, a u32 each. By place it is the
    /// number of the row plus one, or 0 without a row. By rank it is what the number of the row
    /// is larger by, 0 where each key has one row, and only a table with a key that has
    /// several has entries.
    entries: UnsafeCell<OnceLock<Block>>,
    block: UnsafeCell<Block>,
    /// The rows that it has room for, and those that the build kept.
    rows: usize,
    kept: usize,
    stride: usize,
}

// SAFETY: `UnsafeCell` fields are mutated exclusively during teardown after all probes finish.
unsafe impl Send for Ordered {}
// SAFETY: as above.
unsafe impl Sync for Ordered {}

impl Ordered {
    /// The bytes that the index of `rows` rows takes, but for the entries by rank, which are
    /// 4 for each row.
    pub fn bytes(places: Places, rows: usize) -> u64 {
        if Self::is_by_place(places, rows) {
            places.count() * size_of::<u32>() as u64
        } else {
            let words = places.count().div_ceil(64);
            words.saturating_mul(size_of::<Word>() as u64)
        }
    }

    fn is_by_place(places: Places, rows: usize) -> bool {
        places.keys <= rows as u64
    }

    /// Room for `rows` rows of `stride` bytes, fewer than `u32::MAX`, and one more, laid out by
    /// partitions of as many places for `drivers` drivers: a single one for few rows, else those of
    /// `partitioning`, or more when most places have no key, as the keys may still lie together.
    pub fn new(
        places: Places,
        partitioning: Partitioning,
        drivers: usize,
        rows: usize,
        stride: usize,
        allocator: &QdbAllocator,
    ) -> KernelResult<Self> {
        let index = Block::zeroed(Self::bytes(places, rows) as usize, allocator)?;
        let bits_of = |count: u64| u64::BITS - (count - 1).leading_zeros();
        let place_bits = bits_of(places.count());
        let shift = match partitioning.bits {
            bits if bits == 0 || drivers == 1 && rows < SPREAD_ROWS => place_bits,
            bits => {
                // with a row per key no partition then has more than a sixteenth of many rows
                let sparse = place_bits.saturating_sub(bits_of(rows as u64)) + 4;
                let sparse = sparse.min(Partitioning::most_bits(rows));
                place_bits.saturating_sub(bits.max(sparse))
            }
        };
        let entries = OnceLock::new();
        let (numbers, shift) = if Self::is_by_place(places, rows) {
            let _ = entries.set(index);
            (Numbers::Places, shift)
        } else {
            // no two partitions share a word
            (
                Numbers::Ranks(UnsafeCell::new(index)),
                shift.max(u64::BITS.trailing_zeros()),
            )
        };
        Ok(Self {
            places,
            partitions: PlacePartitions { places, shift },
            numbers,
            entries: UnsafeCell::new(entries),
            block: UnsafeCell::new(Block::new((rows + 1) * stride, allocator)?),
            rows,
            kept: 0,
            stride,
        })
    }

    pub fn places(&self) -> Places {
        self.places
    }

    pub fn partitions(&self) -> PlacePartitions {
        self.partitions
    }

    /// The rows that it has room for.
    pub fn rows(&self) -> usize {
        self.rows
    }

    pub fn size(&self) -> usize {
        // SAFETY: fields are immutable until teardown.
        unsafe {
            let ranks = match &self.numbers {
                Numbers::Places => 0,
                Numbers::Ranks(words) => (*words.get()).size(),
            };
            ranks + (*self.entries.get()).get().map_or(0, Block::size) + (*self.block.get()).size()
        }
    }

    /// Frees the row block, rank words, and entries once no probes read this index.
    ///
    /// # Safety
    /// No other thread reads or mutates this index concurrently.
    pub unsafe fn free_memory(&self, allocator: &QdbAllocator) {
        // SAFETY: caller guarantees exclusive access during teardown.
        unsafe {
            if let Numbers::Ranks(words) = &self.numbers {
                *words.get() = Block::empty(allocator);
            }
            (*self.entries.get()).take();
            *self.block.get() = Block::empty(allocator);
        }
    }

    /// The address of the row `number`.
    #[inline(always)]
    pub fn row(&self, number: usize) -> u64 {
        // SAFETY: `block` is immutable while build/probe reads row addresses.
        unsafe { (*self.block.get()).ptr() as u64 + (number * self.stride) as u64 }
    }

    /// Ends the build, which kept `rows` rows. `needs_entries` tells whether some key has
    /// several, or a number that is not that of its row.
    pub fn end(&mut self, rows: usize, needs_entries: bool) {
        self.kept = rows;
        if !needs_entries {
            self.entries.get_mut().take();
        }
    }

    fn entries(&self) -> *mut u32 {
        // SAFETY: `entries` is only mutated via `OnceLock::set` during build or `free_memory` at teardown.
        let entries = unsafe { (*self.entries.get()).get() };
        entries.map_or(std::ptr::null_mut(), |entries| entries.ptr() as *mut u32)
    }

    /// Tells `found` the first row of the key of each of `words`, and returns it.
    pub fn search<F: Found>(&self, tier: Tier, words: &[u64], is_large: bool, found: F) -> F {
        let (places, start, stride) = (self.places, self.row(0), self.stride as u64);
        // the numbers of rows here count from 1
        let before = start.wrapping_sub(stride);
        let entries = self.entries() as *const u32;
        match (&self.numbers, entries.is_null()) {
            (Numbers::Places, true) => {
                let lookup = AtPlace { start, stride, rows: self.kept as u64 };
                search(tier, places, words, lookup, is_large, found)
            }
            (Numbers::Places, false) => {
                let lookup = ByEntry { entries, before, stride };
                search(tier, places, words, lookup, is_large, found)
            }
            (Numbers::Ranks(words_of), is_direct) => {
                // SAFETY: `words_of` is immutable during search.
                let ranks = Ranks {
                    words: unsafe { (*words_of.get()).ptr() } as *mut Word,
                };
                if is_direct {
                    let lookup = AtRank { ranks, before, stride };
                    search(tier, places, words, lookup, is_large, found)
                } else {
                    let entries = entries.wrapping_sub(1);
                    // no key has it, as there are no more keys than rows before the build left
                    // some out
                    let none = self.rows as u64 + 1;
                    let lookup = ByRankedEntry { ranks, entries, before, stride, none };
                    search(tier, places, words, lookup, is_large, found)
                }
            }
        }
    }
}

/// The words of [`Numbers::Ranks`].
#[derive(Copy, Clone)]
pub struct Ranks {
    words: *mut Word,
}

impl Ranks {
    /// Whether there is a key at `place`, and the number of keys up to it, which is one more than
    /// the number of that key.
    ///
    /// # Safety
    /// The words reach to the place, and no other thread writes them, for both methods.
    #[inline(always)]
    pub unsafe fn count_to(self, place: u64) -> (u64, bool) {
        // SAFETY: forwarded to the caller.
        let [bits, before] = unsafe { *self.word(place) };
        // the bit of the place becomes the top one, so one shift serves the count and the test
        let bits = bits << (!place % 64);
        (before + bits.count_ones() as u64, (bits as i64) < 0)
    }

    /// Whether there is a key at `place`.
    ///
    /// # Safety
    /// See [`Ranks::count_to`].
    #[inline(always)]
    unsafe fn has(self, place: u64) -> bool {
        // SAFETY: forwarded to the caller.
        let [bits, _] = unsafe { *self.word(place) };
        bits >> (place % 64) & 1 != 0
    }

    #[inline(always)]
    fn word(self, place: u64) -> *mut Word {
        self.words.wrapping_add((place / 64) as usize)
    }

    /// Notes the key at `place`, and returns whether it was there.
    ///
    /// # Safety
    /// The words reach to the place, and are the caller's own.
    #[inline(always)]
    unsafe fn add(self, place: u64) -> bool {
        // SAFETY: forwarded to the caller.
        let word = unsafe { &mut *self.word(place) };
        let bit = 1 << (place % 64);
        let is_there = word[0] & bit != 0;
        word[0] |= bit;
        is_there
    }
}

/// How the rows of a partition count per key, and then fill the room of theirs.
pub trait Counted: Copy {
    /// The number of the key at `place`, which has rows.
    ///
    /// # Safety
    /// The place is one of the partition, which is the caller's own, for both methods.
    unsafe fn number(self, place: u64) -> u64;

    /// The entry of the key `number`, and what makes it the number of a row when added.
    ///
    /// # Safety
    /// See [`Counted::number`].
    unsafe fn entry(self, number: u64) -> (*mut u32, u32);
}

/// The entries of an [`Ordered`] table by place.
#[derive(Copy, Clone)]
pub struct PlaceEntries(*mut u32);

impl Counted for PlaceEntries {
    #[inline(always)]
    unsafe fn number(self, place: u64) -> u64 {
        place
    }

    #[inline(always)]
    unsafe fn entry(self, number: u64) -> (*mut u32, u32) {
        // an entry of 0 is that of no row, so the first row has the entry 1
        (self.0.wrapping_add(number as usize), u32::MAX)
    }
}

/// The entries of an [`Ordered`] table by rank.
#[derive(Copy, Clone)]
pub struct RankEntries {
    ranks: Ranks,
    entries: *mut u32,
}

impl Counted for RankEntries {
    #[inline(always)]
    unsafe fn number(self, place: u64) -> u64 {
        // SAFETY: forwarded to the caller. A key with rows counts itself.
        unsafe { self.ranks.count_to(place) }.0 - 1
    }

    #[inline(always)]
    unsafe fn entry(self, number: u64) -> (*mut u32, u32) {
        (self.entries.wrapping_add(number as usize), number as u32)
    }
}

/// What numbers the keys of a partition.
pub enum Numbering {
    /// Their places, in this range.
    Places(PlaceEntries, Range<u64>),
    /// Their ranks, which the build makes from the keys.
    Ranks(Ranks),
}

impl Ordered {
    pub fn numbering(&self, partition: usize) -> Numbering {
        match &self.numbers {
            Numbers::Places => {
                let entries = PlaceEntries(self.entries());
                Numbering::Places(entries, self.partitions.places(partition))
            }
            Numbers::Ranks(words) => {
                // SAFETY: `words` is immutable during build.
                Numbering::Ranks(Ranks {
                    words: unsafe { (*words.get()).ptr() } as *mut Word,
                })
            }
        }
    }

    /// Notes the keys of `runs`, all rows of the partition, and those at the places `others`,
    /// and numbers them from `first` on. Returns the number after the last one, and whether
    /// some key came twice.
    ///
    /// # Safety
    /// The rows start with a `W`. No other thread touches the partition.
    #[inline(always)]
    pub unsafe fn rank<W: StoredWord>(
        &self,
        ranks: Ranks,
        partition: usize,
        runs: &[RowRun],
        others: impl Iterator<Item = u64>,
        first: u64,
    ) -> (u64, bool) {
        let mut has_repeats = false;
        let mut places = [0; CHUNK];
        // SAFETY: the places of the rows are those of the partition (caller), in this block.
        unsafe {
            for run in runs {
                for from in (0..run.rows).step_by(CHUNK) {
                    let len = CHUNK.min(run.rows - from);
                    let start = run.start as u64 + (from * self.stride) as u64;
                    self.places
                        .of_rows::<W>(start, self.stride, len, &mut places);
                    for &place in places.iter().take(len) {
                        has_repeats |= ranks.add(place);
                    }
                }
            }
            for word in others {
                has_repeats |= ranks.add(self.places.of(word));
            }
            let mut number = first;
            for place in self.partitions.places(partition).step_by(64) {
                let word = &mut *ranks.word(place);
                word[1] = number;
                number += word[0].count_ones() as u64;
            }
            (number, has_repeats)
        }
    }

    /// The entries of the keys by rank, which the first partition with a key that has several
    /// rows makes.
    pub fn rank_entries(
        &self,
        ranks: Ranks,
        allocator: &QdbAllocator,
    ) -> KernelResult<RankEntries> {
        // SAFETY: `OnceLock` handles concurrent initialization during build; teardown has not started.
        let entries = unsafe { &*self.entries.get() };
        if entries.get().is_none() {
            // one more than the rows is that of a word without a key
            let size = (self.rows + 1) * size_of::<u32>();
            // another thread may have been faster
            let _ = entries.set(Block::zeroed(size, allocator)?);
        }
        Ok(RankEntries { ranks, entries: self.entries() })
    }
}

/// How a search gets from a place to a row.
trait Lookup: Copy {
    /// Whether [`Lookup::step`] reads memory, and [`Lookup::find`] other memory that depends
    /// on it.
    const HAS_STEP: bool = false;
    /// Whether [`Lookup::find`] leads to a row that nothing asked for.
    const LEADS_ON: bool = true;
    /// Whether [`Lookup::has`] takes much less than the rest.
    const TESTS_FIRST: bool = false;

    /// Asks for the memory at `place`.
    fn ask(self, place: u64);

    /// Whether the table has no key at `place` for sure, when it is `false`.
    ///
    /// # Safety
    /// The index has the place, and nothing writes the table, for all methods.
    #[inline(always)]
    unsafe fn has(self, _place: u64) -> bool {
        true
    }

    /// What [`Lookup::find`] needs of a place.
    ///
    /// # Safety
    /// See [`Lookup::has`].
    #[inline(always)]
    unsafe fn step(self, place: u64) -> u64 {
        place
    }

    /// Asks for the memory that [`Lookup::find`] reads after [`Lookup::step`].
    fn ask_step(self, _step: u64) {}

    /// Asks for the row that [`Lookup::find`] returned.
    fn ask_row(self, _row: u64) {}

    /// The address of a row, and whether it is the one that is looked for.
    ///
    /// # Safety
    /// See [`Lookup::has`]. [`Lookup::step`] returned `step`.
    unsafe fn find(self, step: u64) -> (u64, bool);
}

/// See [`KeySet`]. The row of a key is 1, as there is none.
#[derive(Copy, Clone)]
struct InSet {
    bits: *const u64,
}

impl Lookup for InSet {
    const LEADS_ON: bool = false;

    #[inline(always)]
    fn ask(self, place: u64) {
        prefetch_read(self.bits.wrapping_add((place / 64) as usize));
    }

    #[inline(always)]
    unsafe fn find(self, place: u64) -> (u64, bool) {
        // SAFETY: forwarded to the caller.
        let bits = unsafe { *self.bits.add((place / 64) as usize) };
        (1, bits >> (place % 64) & 1 != 0)
    }
}

/// A table with one row for each of its `rows` first places, and none for the others.
#[derive(Copy, Clone)]
struct AtPlace {
    start: u64,
    stride: u64,
    rows: u64,
}

impl Lookup for AtPlace {
    const LEADS_ON: bool = false;

    #[inline(always)]
    fn ask(self, place: u64) {
        prefetch_row(
            self.start.wrapping_add(place * self.stride),
            self.stride as usize,
        );
    }

    #[inline(always)]
    unsafe fn find(self, place: u64) -> (u64, bool) {
        (
            self.start.wrapping_add(place * self.stride),
            place < self.rows,
        )
    }
}

/// A table with an entry per place, one more than the number of the row.
#[derive(Copy, Clone)]
struct ByEntry {
    entries: *const u32,
    /// The address of the row before the first one.
    before: u64,
    stride: u64,
}

impl Lookup for ByEntry {
    #[inline(always)]
    fn ask(self, place: u64) {
        prefetch_read(self.entries.wrapping_add(place as usize));
    }

    #[inline(always)]
    unsafe fn find(self, place: u64) -> (u64, bool) {
        // SAFETY: forwarded to the caller.
        let entry = unsafe { *self.entries.add(place as usize) };
        (
            self.before.wrapping_add(entry as u64 * self.stride),
            entry != 0,
        )
    }

    #[inline(always)]
    fn ask_row(self, row: u64) {
        prefetch_row(row, self.stride as usize);
    }
}

/// A table with one row per key.
#[derive(Copy, Clone)]
struct AtRank {
    ranks: Ranks,
    /// The address of the row before the first one.
    before: u64,
    stride: u64,
}

impl Lookup for AtRank {
    const TESTS_FIRST: bool = true;

    #[inline(always)]
    fn ask(self, place: u64) {
        prefetch_read(self.ranks.word(place));
    }

    #[inline(always)]
    unsafe fn has(self, place: u64) -> bool {
        // SAFETY: forwarded to the caller.
        unsafe { self.ranks.has(place) }
    }

    #[inline(always)]
    unsafe fn find(self, place: u64) -> (u64, bool) {
        // SAFETY: forwarded to the caller.
        let (count, is_there) = unsafe { self.ranks.count_to(place) };
        (self.before.wrapping_add(count * self.stride), is_there)
    }

    #[inline(always)]
    fn ask_row(self, row: u64) {
        prefetch_row(row, self.stride as usize);
    }
}

/// A table with an entry per key.
#[derive(Copy, Clone)]
struct ByRankedEntry {
    ranks: Ranks,
    /// The entry before that of the first key, as the keys count from 1.
    entries: *const u32,
    /// The address of the row before the first one.
    before: u64,
    stride: u64,
    /// What no key counts as.
    none: u64,
}

impl Lookup for ByRankedEntry {
    const HAS_STEP: bool = true;
    const TESTS_FIRST: bool = true;

    #[inline(always)]
    fn ask(self, place: u64) {
        prefetch_read(self.ranks.word(place));
    }

    #[inline(always)]
    unsafe fn has(self, place: u64) -> bool {
        // SAFETY: forwarded to the caller.
        unsafe { self.ranks.has(place) }
    }

    #[inline(always)]
    unsafe fn step(self, place: u64) -> u64 {
        // SAFETY: forwarded to the caller.
        let (count, is_there) = unsafe { self.ranks.count_to(place) };
        select_unpredictable(is_there, count, self.none)
    }

    #[inline(always)]
    fn ask_step(self, count: u64) {
        prefetch_read(self.entries.wrapping_add(count as usize));
    }

    #[inline(always)]
    unsafe fn find(self, count: u64) -> (u64, bool) {
        // SAFETY: forwarded to the caller.
        let more = unsafe { *self.entries.wrapping_add(count as usize) } as u64;
        (
            self.before.wrapping_add((count + more) * self.stride),
            count != self.none,
        )
    }

    #[inline(always)]
    fn ask_row(self, row: u64) {
        prefetch_row(row, self.stride as usize);
    }
}

fn search<L: Lookup, F: Found>(
    tier: Tier,
    places: Places,
    words: &[u64],
    lookup: L,
    is_large: bool,
    found: F,
) -> F {
    if is_large {
        dispatch(tier, Search::<_, _, true> { places, words, lookup, found })
    } else {
        dispatch(tier, Search::<_, _, false> { places, words, lookup, found })
    }
}

/// See [the search](self#the-search).
struct Search<'a, L, F, const IS_LARGE: bool> {
    places: Places,
    words: &'a [u64],
    lookup: L,
    found: F,
}

impl<L: Lookup, F: Found, const IS_LARGE: bool> SimdTask for Search<'_, L, F, IS_LARGE> {
    type Output = F;

    #[inline(always)]
    fn run<S: Simd>(self, _simd: S) -> F {
        let Self { places, words, lookup, mut found } = self;
        assert!(words.len() <= found.room());
        // an address that is there, for a row that is not
        let there = words.as_ptr() as u64;
        let mut steps = [0; SEARCHED];
        let mut rows = [0; SEARCHED];
        let mut first = 0;
        let mut is_sparse = false;
        for words in words.chunks(SEARCHED) {
            // a loop of its own, as it runs on vectors
            for (step, &word) in steps.iter_mut().zip(words) {
                *step = places.of(word);
            }
            let steps = steps.get_mut(..words.len()).unwrap_or_default();
            if IS_LARGE {
                steps.iter().for_each(|&place| lookup.ask(place));
            }
            let before = found.taken();
            // SAFETY: a table has a place for every word, the room is checked, and each row comes
            // once.
            unsafe {
                if L::TESTS_FIRST && is_sparse {
                    let kept = keep(lookup, steps, &mut rows, first);
                    let steps = steps.get_mut(..kept).unwrap_or_default();
                    let rows = rows.iter().copied();
                    take::<L, F, IS_LARGE, true>(lookup, steps, rows, there, &mut found);
                } else {
                    take::<L, F, IS_LARGE, false>(lookup, steps, first.., there, &mut found);
                }
            }
            if let (Some(before), Some(after)) = (before, found.taken()) {
                is_sparse = (after - before) * 2 < words.len();
            }
            first += words.len() as u32;
        }
        found
    }
}

/// Keeps those of `places`, which the rows from `first` on have, where `lookup` has a key, and
/// writes their rows to `rows`. Returns their number.
///
/// # Safety
/// See [`Lookup::has`]. There are at most as many places as rows.
#[inline(always)]
unsafe fn keep<L: Lookup>(
    lookup: L,
    places: &mut [u64],
    rows: &mut [u32; SEARCHED],
    first: u32,
) -> usize {
    let mut kept = 0;
    for at in 0..places.len() {
        // SAFETY: forwarded to the caller, and no more rows count than came.
        unsafe {
            let place = *places.get_unchecked(at);
            *rows.get_unchecked_mut(kept) = first + at as u32;
            *places.get_unchecked_mut(kept) = place;
            kept += lookup.has(place) as usize;
        }
    }
    kept
}

/// Tells `found` what `lookup` has at the places `steps` of `rows`. With `IS_KEPT` each has a key.
///
/// # Safety
/// See [`Lookup::has`] and [`Found::put`].
#[inline(always)]
unsafe fn take<L: Lookup, F: Found, const IS_LARGE: bool, const IS_KEPT: bool>(
    lookup: L,
    steps: &mut [u64],
    rows: impl Iterator<Item = u32>,
    there: u64,
    found: &mut F,
) {
    // SAFETY: forwarded to the caller, in this block.
    unsafe {
        if IS_LARGE && L::HAS_STEP {
            for step in steps.iter_mut() {
                *step = lookup.step(*step);
                lookup.ask_step(*step);
            }
        }
        for (&mut step, at) in steps.iter_mut().zip(rows) {
            let step = if IS_LARGE { step } else { lookup.step(step) };
            let (row, is_found) = lookup.find(step);
            let is_found = IS_KEPT | is_found;
            if IS_LARGE && L::LEADS_ON {
                lookup.ask_row(select_unpredictable(is_found, row, there));
            }
            found.put(at, row, is_found);
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::kernel::join::found::{Count, Kept, Matches};
    use rand::rngs::StdRng;
    use rand::{RngExt, SeedableRng};
    use std::cell::Cell;

    /// The multiples of 3, each at a row twice its place, and what a search asked for.
    #[derive(Copy, Clone)]
    struct Asked<'a> {
        finds: &'a Cell<usize>,
        tests: &'a Cell<usize>,
    }

    impl Lookup for Asked<'_> {
        const TESTS_FIRST: bool = true;

        fn ask(self, _place: u64) {}

        unsafe fn has(self, place: u64) -> bool {
            self.tests.set(self.tests.get() + 1);
            place.is_multiple_of(3)
        }

        unsafe fn find(self, place: u64) -> (u64, bool) {
            self.finds.set(self.finds.get() + 1);
            (2 * place, place.is_multiple_of(3))
        }
    }

    #[test]
    fn a_search_that_met_few_keys_leaves_out_the_rows_without_one() {
        let range = KeyRange { min: 0, max: 1 << 40, has_sentinel: false };
        let places = Places::new(&range, i64::MIN);
        // the rows with a key of each chunk, and whether the chunk before had fewer than half
        let shares = [
            (0, false),
            (128, true),
            (128, false),
            (10, false),
            (63, true),
            (64, true),
            (10, false),
        ];
        let share_of = |at: usize| shares[at / SEARCHED].0;
        let words: Vec<u64> = (0..SEARCHED * shares.len())
            .map(|at| 3 * at as u64 + (at * 37 % SEARCHED >= share_of(at)) as u64)
            .collect();
        let hits: Vec<(u32, u64)> = (0..)
            .zip(&words)
            .map(|(at, &word)| (at, 2 * word))
            .collect();
        let hits = hits.into_iter().filter(|&(_, row)| row % 3 == 0);
        let (hit_rows, hit_targets): (Vec<u32>, Vec<u64>) = hits.unzip();
        let tests: usize = shares.iter().filter(|own| own.1).count() * SEARCHED;
        let finds: usize = shares
            .iter()
            .map(|&(share, is_sparse)| if is_sparse { share } else { SEARCHED })
            .sum();
        for is_large in [false, true] {
            let (own_finds, own_tests) = (Cell::new(0), Cell::new(0));
            let lookup = Asked { finds: &own_finds, tests: &own_tests };
            let asked = || (own_finds.take(), own_tests.take());
            let mut rows = vec![0; words.len()];
            let mut targets = vec![0; words.len()];
            let tier = Tier::detect();

            let found = Matches::<false> {
                probe: &mut rows,
                build: &mut targets,
                len: 0,
                other: 1,
            };
            let len = search(tier, places, &words, lookup, is_large, found).len;
            assert_eq!(
                (&rows[..len], &targets[..len]),
                (&hit_rows[..], &hit_targets[..])
            );
            assert_eq!(asked(), (finds, tests));

            let found = Kept::<true> { rows: &mut rows, len: 0 };
            let len = search(tier, places, &words, lookup, is_large, found).len;
            assert_eq!(rows[..len], hit_rows);
            assert_eq!(asked(), (finds, tests));

            let found = search(tier, places, &words, lookup, is_large, Count::default());
            assert_eq!(found.0, hit_rows.len());
            assert_eq!(asked(), (finds, tests));

            // these need every row
            let found = Matches::<true> {
                probe: &mut rows,
                build: &mut targets,
                len: 0,
                other: 1,
            };
            let len = search(tier, places, &words, lookup, is_large, found).len;
            assert_eq!(len, words.len());
            assert_eq!(
                targets.iter().filter(|&&row| row != 1).count(),
                hit_rows.len()
            );
            assert_eq!(asked(), (words.len(), 0));

            let found = Kept::<false> { rows: &mut rows, len: 0 };
            let len = search(tier, places, &words, lookup, is_large, found).len;
            assert_eq!(len, words.len() - hit_rows.len());
            assert_eq!(asked(), (words.len(), 0));
        }
    }

    #[test]
    fn a_word_has_the_place_of_its_key_or_none() {
        let mut rng = StdRng::seed_from_u64(7);
        let (first, last) = (i64::MIN + 1, i64::MAX);
        for (min, max) in [
            (first, last - 1),
            (first, first),
            (last, last),
            (-3, 60),
            (i32::MIN as i64 + 1, i32::MAX as i64),
            (first, 0),
            (0, last),
        ] {
            for sentinel in [i64::MIN, i32::MIN as i64] {
                let range = KeyRange { min, max, has_sentinel: false };
                let places = Places::new(&range, sentinel);
                let keys = (max as i128 - min as i128 + 1) as u64;
                assert_eq!(places.count(), keys.saturating_add(2));
                let near = [min, max, sentinel, 0, first, last].into_iter();
                let near = near.flat_map(|word| (-2..=2).map(move |by| word.wrapping_add(by)));
                let words = near.chain((0..100).map(|_| rng.random()));
                for word in words.collect::<Vec<i64>>() {
                    let expected = match word {
                        _ if word == sentinel => keys,
                        _ if (min..=max).contains(&word) => (word as i128 - min as i128) as u64,
                        _ => keys + 1,
                    };
                    assert_eq!(places.of(word as u64), expected, "{word} of {min}..={max}");
                }
            }
        }
        let empty = Places::new(&KeyRange::EMPTY, i64::MIN);
        assert_eq!([empty.of(0), empty.of(i64::MIN as u64)], [1, 0]);
        assert_eq!(empty.count(), 2);
    }
}
