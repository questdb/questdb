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
use crate::kernel::join::index::{head_address, pack_head, prefetch_row};
use crate::kernel::key_columns::StoredWord;
use crate::kernel::partition::Partitioning;
use crate::kernel::prefetch::{l2_cache_bytes, prefetch_read};
use crate::kernel::row_store::{Block, RowRun};
use crate::kernel::simd::{dispatch, first_rows, KeyRange, Simd, SimdTask, Tier, CHUNK, WORD};
use std::cell::UnsafeCell;
use std::hint::select_unpredictable;
use std::ops::Range;
use std::simd::cmp::{SimdPartialEq, SimdPartialOrd};
use std::simd::{u64x8, Select};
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
/// The bits of a [`KeySet`] from which a build asks for them ahead, derived from the detected
/// per-core L2 cache size (clamped to `[128 KiB, 1 MiB]`).
#[inline]
fn far_bytes() -> usize {
    (l2_cache_bytes() / 2).clamp(128 * 1024, 1 << 20)
}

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

    #[inline(always)]
    pub fn places(self, partition: usize) -> Range<u64> {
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

    pub fn word_count(&self) -> usize {
        self.size() / size_of::<u64>()
    }

    /// Adds the keys of `run` into a worker-private non-atomic bitset `words`, setting
    /// `has_repeats` if a key appears twice within this worker. Eliminates cross-core atomic
    /// `fetch_or` cache-line contention on scattered multi-threaded builds.
    ///
    /// # Safety
    /// The rows start with a `W` lying in `self.places`, and `words.len() >= self.word_count()`.
    pub unsafe fn add_local<W: StoredWord>(
        &self,
        run: RowRun,
        stride: usize,
        words: &mut [u64],
        needs_unique: bool,
        has_repeats: &AtomicBool,
    ) {
        let is_far = self.size() > far_bytes();
        let mut places = [0u64; CHUNK];
        let ptr = words.as_mut_ptr();
        for first in (0..run.rows).step_by(CHUNK) {
            if needs_unique && has_repeats.load(Ordering::Relaxed) {
                return;
            }
            let len = CHUNK.min(run.rows - first);
            let start = run.start as u64 + (first * stride) as u64;
            // SAFETY: forwarded to the caller.
            unsafe { self.places.of_rows::<W>(start, stride, len, &mut places) };
            let places = &places[..len];
            if is_far {
                for &place in places {
                    prefetch_read(ptr.wrapping_add((place >> 6) as usize));
                }
            }
            if needs_unique {
                let mut is_repeated = false;
                for &place in places {
                    let idx = (place >> 6) as usize;
                    let bit = 1u64 << (place & 63);
                    // SAFETY: `place < self.places.count()` implies `idx < self.word_count() <= words.len()`.
                    let w = unsafe { &mut *ptr.add(idx) };
                    let before = *w;
                    is_repeated |= (before & bit) != 0;
                    *w = before | bit;
                }
                if is_repeated {
                    has_repeats.store(true, Ordering::Relaxed);
                }
            } else {
                for &place in places {
                    let idx = (place >> 6) as usize;
                    let bit = 1u64 << (place & 63);
                    // SAFETY: as above.
                    unsafe { *ptr.add(idx) |= bit };
                }
            }
        }
    }

    /// Merges worker-private bitsets `locals` into `self` over `word_range` using SIMD ORs
    /// dispatched at `tier`, returning whether any bit overlapped across bitsets when
    /// `check_repeats` is true.
    ///
    /// # Safety
    /// No other thread accesses `word_range` of `self.bits`, and every slice in `locals` has at
    /// least `word_range.end` words.
    pub unsafe fn merge_local_range(
        &self,
        locals: &[&[u64]],
        word_range: Range<usize>,
        check_repeats: bool,
        tier: Tier,
    ) -> bool {
        if locals.is_empty() || word_range.is_empty() {
            return false;
        }
        for local in locals {
            assert!(local.len() >= word_range.end);
        }
        // SAFETY: caller guarantees disjoint mutable access to `word_range` of `self.bits`.
        let dst = unsafe {
            std::slice::from_raw_parts_mut(self.word(0).add(word_range.start), word_range.len())
        };
        dispatch(
            tier,
            MergeLocalRange { dst, locals, base: word_range.start, check_repeats },
        )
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
        let is_far = self.size() > far_bytes();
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
        if self.places.keys < MAX_REG_BITSET_BITS as u64 {
            return dispatch(
                tier,
                SearchRegSet {
                    places: self.places,
                    bits: self.word(0),
                    size_bytes: self.size(),
                    words,
                    is_large,
                    found,
                },
            );
        }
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
    /// Whether `entries` carries exact per-key row counts (with sentinel entries behind every
    /// partition / key) so [`Ordered::search`] can pack counts into build head addresses.
    has_exact_counts: bool,
}

/// High bit set on absent [`Numbers::Places`] entries once [`Ordered::end`] fills in next-key
/// row offsets for O(1) exact row counts.
const ABSENT_BIT: u32 = 1 << 31;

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
        let is_by_place = Self::is_by_place(places, rows);
        // Reserve one trailing sentinel u32 for `Numbers::Places` so a single u64 load at
        // `entries[place]` always reads both `entries[place]` and `entries[place + 1]` in bounds.
        let alloc_bytes =
            Self::bytes(places, rows) as usize + if is_by_place { size_of::<u32>() } else { 0 };
        let index = Block::zeroed(alloc_bytes, allocator)?;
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
        let (numbers, shift) = if is_by_place {
            let _ = entries.set(index);
            (Numbers::Places, shift)
        } else {
            // no two partitions share a word
            (
                Numbers::Ranks(UnsafeCell::new(index)),
                shift.max(u64::BITS.trailing_zeros()),
            )
        };
        let block_bytes = (rows + 1) * stride;
        let block = Block::new(block_bytes, allocator)?;
        let start = block.ptr() as u64;
        let end = start.wrapping_add(block_bytes as u64);
        if start >> 48 != 0 || end >> 48 != 0 {
            return Err(crate::kernel::error::KernelError::invalid(
                "an address of more than 48 bits",
            ));
        }
        Ok(Self {
            places,
            partitions: PlacePartitions { places, shift },
            numbers,
            entries: UnsafeCell::new(entries),
            block: UnsafeCell::new(block),
            rows,
            kept: 0,
            stride,
            has_exact_counts: false,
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
    ///
    /// When all rows were kept (`rows == self.rows`) and entries exist, prepares O(1) exact
    /// per-key row counts by writing sentinel entries behind keys and partitions.
    pub fn end(&mut self, rows: usize, needs_entries: bool) {
        self.kept = rows;
        self.has_exact_counts = false;
        if !needs_entries {
            self.entries.get_mut().take();
            self.has_exact_counts = true;
            return;
        }
        if self.kept != self.rows || self.rows == 0 {
            return;
        }
        let Some(entries_block) = self.entries.get_mut().get_mut() else {
            return;
        };
        let entries = entries_block.ptr() as *mut u32;
        match &mut self.numbers {
            Numbers::Places => {
                // Reserve top bit (`ABSENT_BIT`) to mark absent places while carrying the next
                // present key's 1-based row start so a single u64 load yields exact counts across
                // gaps and after the last key.
                if self.rows >= (ABSENT_BIT as usize - 1) {
                    return;
                }
                let total_places = self.places.count() as usize;
                let mut next_start = self.rows as u32 + 1;
                // SAFETY: `Ordered::new` allocated `total_places + 1` u32 entries.
                unsafe {
                    *entries.add(total_places) = next_start | ABSENT_BIT;
                    // Vectorize the backward sentinel pass 16 places at a time: all-zero runs
                    // (sparse gaps) fill in one SIMD store and all-non-zero runs (dense keys)
                    // skip writes completely.
                    const LANES: usize = 16;
                    let zero = std::simd::Simd::<u32, LANES>::splat(0);
                    let mut p = total_places;
                    while p >= LANES {
                        p -= LANES;
                        let ptr = entries.add(p);
                        let v = std::simd::Simd::<u32, LANES>::from_slice(
                            std::slice::from_raw_parts(ptr, LANES),
                        );
                        let zeros = v.simd_eq(zero).to_bitmask();
                        if zeros == (1u64 << LANES) - 1 {
                            std::simd::Simd::<u32, LANES>::splat(next_start | ABSENT_BIT)
                                .copy_to_slice(std::slice::from_raw_parts_mut(ptr, LANES));
                        } else if zeros == 0 {
                            next_start = *ptr;
                        } else {
                            for i in (0..LANES).rev() {
                                let e = *ptr.add(i);
                                if e != 0 {
                                    next_start = e;
                                } else {
                                    *ptr.add(i) = next_start | ABSENT_BIT;
                                }
                            }
                        }
                    }
                    while p > 0 {
                        p -= 1;
                        let e = *entries.add(p);
                        if e != 0 {
                            next_start = e;
                        } else {
                            *entries.add(p) = next_start | ABSENT_BIT;
                        }
                    }
                }
                self.has_exact_counts = true;
            }
            Numbers::Ranks(words_of) => {
                // Multi-partition `lay_ordered` starts each partition's ranks at its starting row
                // offset `first`, leaving unused entries `[to..next_first]` zeroed when a partition
                // had repeated keys. Write sentinel `entries[to] = next_first - to` behind every
                // non-empty partition that has repeats so `entries[k+1] - entries[k] + 1` gives
                // the exact row count of every key `k`, including the last key of each partition.
                let ranks = Ranks { words: words_of.get_mut().ptr() as *mut Word };
                let mut next_row_start = self.rows as u64;
                for p in (0..self.partitions.count()).rev() {
                    let mut distinct = 0u64;
                    let mut first_word_start = 0u64;
                    let mut is_first = true;
                    for place in self.partitions.places(p).step_by(64) {
                        // SAFETY: every place of every partition lies inside `ranks`.
                        let [bits, before] = unsafe { *ranks.word(place) };
                        if is_first {
                            first_word_start = before;
                            is_first = false;
                        }
                        distinct += bits.count_ones() as u64;
                    }
                    if distinct > 0 {
                        let to = first_word_start + distinct;
                        if to < next_row_start {
                            // SAFETY: `to < next_row_start <= self.rows < self.rows + 2`.
                            unsafe {
                                *entries.add(to as usize) = (next_row_start - to) as u32;
                            }
                        }
                        next_row_start = first_word_start;
                    }
                }
                self.has_exact_counts = true;
            }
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
                if F::PACKS_COUNT {
                    let lookup = AtPlace::<true> { start, stride, rows: self.kept as u64 };
                    search(tier, places, words, lookup, is_large, found)
                } else {
                    let lookup = AtPlace::<false> { start, stride, rows: self.kept as u64 };
                    search(tier, places, words, lookup, is_large, found)
                }
            }
            (Numbers::Places, false) => match (self.has_exact_counts, F::PACKS_COUNT) {
                (true, true) => {
                    let lookup = ByEntry::<true, true> { entries, before, stride };
                    search(tier, places, words, lookup, is_large, found)
                }
                (true, false) => {
                    let lookup = ByEntry::<true, false> { entries, before, stride };
                    search(tier, places, words, lookup, is_large, found)
                }
                (false, _) => {
                    let lookup = ByEntry::<false, false> { entries, before, stride };
                    search(tier, places, words, lookup, is_large, found)
                }
            },
            (Numbers::Ranks(words_of), is_direct) => {
                // SAFETY: `words_of` is immutable during search.
                let ranks = Ranks {
                    words: unsafe { (*words_of.get()).ptr() } as *mut Word,
                };
                if is_direct {
                    if F::PACKS_COUNT {
                        let lookup = AtRank::<true> { ranks, before, stride };
                        search(tier, places, words, lookup, is_large, found)
                    } else {
                        let lookup = AtRank::<false> { ranks, before, stride };
                        search(tier, places, words, lookup, is_large, found)
                    }
                } else {
                    let entries = entries.wrapping_sub(1);
                    // no key has it, as there are no more keys than rows before the build left
                    // some out
                    let none = self.rows as u64 + 1;
                    if self.has_exact_counts && F::PACKS_COUNT {
                        let lookup = ByRankedEntry::<true> { ranks, entries, before, stride, none };
                        search(tier, places, words, lookup, is_large, found)
                    } else {
                        let lookup =
                            ByRankedEntry::<false> { ranks, entries, before, stride, none };
                        search(tier, places, words, lookup, is_large, found)
                    }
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
    /// some key came twice. When `cached_places` is `Some`, records `(place - part_base) as u32`
    /// for every row in `runs` in forward order so later passes avoid re-reading keys.
    ///
    /// # Safety
    /// The rows start with a `W`. No other thread touches the partition. When `cached_places` is
    /// `Some((part_base, buf))`, `buf.len()` equals the total rows in `runs` and every row's place
    /// lies in `part_base..=part_base + u32::MAX as u64`.
    #[inline(always)]
    pub unsafe fn rank<W: StoredWord>(
        &self,
        ranks: Ranks,
        partition: usize,
        runs: &[RowRun],
        others: impl Iterator<Item = u64>,
        first: u64,
        mut cached_places: Option<(u64, &mut [u32])>,
    ) -> (u64, bool) {
        let mut has_repeats = false;
        let mut places = [0; CHUNK];
        let mut out_pos = 0usize;
        // SAFETY: the places of the rows are those of the partition (caller), in this block.
        unsafe {
            for run in runs {
                for from in (0..run.rows).step_by(CHUNK) {
                    let len = CHUNK.min(run.rows - from);
                    let start = run.start as u64 + (from * self.stride) as u64;
                    self.places
                        .of_rows::<W>(start, self.stride, len, &mut places);
                    let chunk = places.get(..len).unwrap_or_default();
                    if let Some((part_base, buf)) = cached_places.as_mut() {
                        if let Some(dst) = buf.get_mut(out_pos..out_pos + len) {
                            for (slot, &place) in dst.iter_mut().zip(chunk) {
                                *slot = (place.wrapping_sub(*part_base)) as u32;
                            }
                        }
                        out_pos += len;
                    }
                    for &place in chunk {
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
            // Two sentinel u32s behind `0..self.rows`: `entries[self.rows]` serves misses (`none`)
            // and the last key's next-entry load, and `entries[self.rows + 1]` keeps the u64 pair
            // load at `count == self.none` strictly in bounds.
            let size = (self.rows + 2) * size_of::<u32>();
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
struct AtPlace<const PACKS: bool> {
    start: u64,
    stride: u64,
    rows: u64,
}

impl<const PACKS: bool> Lookup for AtPlace<PACKS> {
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
        let addr = self.start.wrapping_add(place * self.stride);
        (
            if PACKS { pack_head(addr, 1) } else { addr },
            place < self.rows,
        )
    }
}

/// A table with an entry per place, one more than the number of the row.
///
/// With `EXACT`, absent entries carry [`ABSENT_BIT`] plus the next present key's 1-based row
/// start, and a trailing sentinel sits at `entries[places.count()]`, so a single unaligned `u64`
/// load returns both `entries[place]` and `entries[place + 1]` and yields the exact row count.
#[derive(Copy, Clone)]
struct ByEntry<const EXACT: bool, const PACKS: bool> {
    entries: *const u32,
    /// The address of the row before the first one.
    before: u64,
    stride: u64,
}

impl<const EXACT: bool, const PACKS: bool> Lookup for ByEntry<EXACT, PACKS> {
    #[inline(always)]
    fn ask(self, place: u64) {
        prefetch_read(self.entries.wrapping_add(place as usize));
    }

    #[inline(always)]
    unsafe fn find(self, place: u64) -> (u64, bool) {
        if EXACT {
            // SAFETY: `Ordered::new` allocated `places.count() + 1` u32 entries, so reading 8 bytes
            // at `place < places.count()` is always in bounds.
            let pair = unsafe { (self.entries.add(place as usize) as *const u64).read_unaligned() };
            let cur = pair as u32;
            let is_found = (cur as i32) > 0;
            let start_idx = (cur & !ABSENT_BIT) as u64;
            let addr = self.before.wrapping_add(start_idx * self.stride);
            let row = if PACKS {
                let next = ((pair >> 32) as u32) & !ABSENT_BIT;
                let count = next.wrapping_sub(cur & !ABSENT_BIT) as u64;
                pack_head(addr, count)
            } else {
                addr
            };
            (row, is_found)
        } else {
            // SAFETY: forwarded to the caller.
            let entry = unsafe { *self.entries.add(place as usize) };
            (
                self.before.wrapping_add(entry as u64 * self.stride),
                entry != 0,
            )
        }
    }

    #[inline(always)]
    fn ask_row(self, row: u64) {
        prefetch_row(head_address(row), self.stride as usize);
    }
}

/// A table with one row per key.
#[derive(Copy, Clone)]
struct AtRank<const PACKS: bool> {
    ranks: Ranks,
    /// The address of the row before the first one.
    before: u64,
    stride: u64,
}

impl<const PACKS: bool> Lookup for AtRank<PACKS> {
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
        let addr = self.before.wrapping_add(count * self.stride);
        (if PACKS { pack_head(addr, 1) } else { addr }, is_there)
    }

    #[inline(always)]
    fn ask_row(self, row: u64) {
        prefetch_row(head_address(row), self.stride as usize);
    }
}

/// A table with an entry per key.
#[derive(Copy, Clone)]
struct ByRankedEntry<const PACKS: bool> {
    ranks: Ranks,
    /// The entry before that of the first key, as the keys count from 1.
    entries: *const u32,
    /// The address of the row before the first one.
    before: u64,
    stride: u64,
    /// What no key counts as.
    none: u64,
}

impl<const PACKS: bool> Lookup for ByRankedEntry<PACKS> {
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
        if PACKS {
            // SAFETY: `Ordered::rank_entries` allocates `rows + 2` u32s and `self.entries` is
            // `base - 1`, so reading 8 bytes at `1 <= count <= rows + 1` reads `0..=rows + 1`.
            let pair = unsafe {
                (self.entries.wrapping_add(count as usize) as *const u64).read_unaligned()
            };
            let more = pair as u32;
            let next_more = (pair >> 32) as u32;
            let addr = self
                .before
                .wrapping_add((count + more as u64) * self.stride);
            let rows = next_more.wrapping_sub(more).wrapping_add(1) as u64;
            (pack_head(addr, rows), count != self.none)
        } else {
            // SAFETY: forwarded to the caller.
            let more = unsafe { *self.entries.wrapping_add(count as usize) } as u64;
            (
                self.before.wrapping_add((count + more) * self.stride),
                count != self.none,
            )
        }
    }

    #[inline(always)]
    fn ask_row(self, row: u64) {
        prefetch_row(head_address(row), self.stride as usize);
    }
}

/// Upper bound on bit positions that any SIMD tier can hold in registers (AVX-512: 1,024).
const MAX_REG_BITSET_BITS: usize = 1024;

/// Register-resident [`KeySet`] search: holds up to `S::REG_BITSET_MAX_BITS` in SIMD registers
/// and probes 64 keys per iteration with zero bitset memory loads, falling back cleanly to the
/// general [`InSet`] search when the active tier cannot hold the set in registers.
struct SearchRegSet<'a, F> {
    places: Places,
    bits: *const u64,
    size_bytes: usize,
    words: &'a [u64],
    is_large: bool,
    found: F,
}

impl<F: Found> SimdTask for SearchRegSet<'_, F> {
    type Output = F;

    #[inline(always)]
    fn run<S: Simd>(self, simd: S) -> F {
        let Self {
            places,
            bits,
            size_bytes,
            words,
            is_large,
            mut found,
        } = self;
        assert!(words.len() <= found.room());
        if size_bytes == 0 {
            let mut first = 0u32;
            for chunk in words.chunks(WORD) {
                // SAFETY: `first + chunk.len() <= words.len() <= found.room()`.
                unsafe { found.put_set_mask(simd, first, chunk.len(), 0) };
                first += chunk.len() as u32;
            }
            return found;
        }
        if S::REG_BITSET_MAX_BITS == 0 || places.keys >= S::REG_BITSET_MAX_BITS as u64 {
            let lookup = InSet { bits };
            return if is_large {
                Search::<_, _, true> { places, words, lookup, found }.run(simd)
            } else {
                Search::<_, _, false> { places, words, lookup, found }.run(simd)
            };
        }
        let word_count = ((places.keys + 1).div_ceil(64) as usize)
            .min(size_bytes / size_of::<u64>())
            .min(16);
        let mut table = [0u64; 16];
        if word_count > 0 {
            // SAFETY: `bits` points to `size_bytes >= word_count * 8` readable bytes.
            let src = unsafe { std::slice::from_raw_parts(bits, word_count) };
            table[..word_count].copy_from_slice(src);
        }
        let reg_words = word_count.max(1);
        let vmin = u64x8::splat(places.min);
        let vkeys = u64x8::splat(places.keys);
        let vsentinel = u64x8::splat(places.sentinel);
        let mut first = 0u32;
        let (full_chunks, tail) = words.as_chunks::<WORD>();
        for block in full_chunks {
            let mut d = [u64x8::splat(0); 8];
            let mut valid_mask = 0u64;
            let (vecs, _) = block.as_chunks::<8>();
            for (i, ch) in vecs.iter().enumerate() {
                let v = u64x8::from_array(*ch);
                let diff = v - vmin;
                let in_range = diff.simd_lt(vkeys);
                let is_sentinel = v.simd_eq(vsentinel);
                let valid = in_range | is_sentinel;
                d[i] = is_sentinel.select(vkeys, diff);
                valid_mask |= valid.to_bitmask() << (i * 8);
            }
            let hits = simd.reg_bitset_u64_64(&table, reg_words, &d, valid_mask);
            // SAFETY: `first + WORD <= words.len() <= found.room()`.
            unsafe { found.put_set_mask(simd, first, WORD, hits) };
            first += WORD as u32;
        }
        if !tail.is_empty() {
            let len = tail.len();
            let mut padded = [0u64; WORD];
            padded[..len].copy_from_slice(tail);
            let mut d = [u64x8::splat(0); 8];
            let mut valid_mask = 0u64;
            let (vecs, _) = padded.as_chunks::<8>();
            for (i, ch) in vecs.iter().enumerate() {
                let v = u64x8::from_array(*ch);
                let diff = v - vmin;
                let in_range = diff.simd_lt(vkeys);
                let is_sentinel = v.simd_eq(vsentinel);
                let valid = in_range | is_sentinel;
                d[i] = is_sentinel.select(vkeys, diff);
                valid_mask |= valid.to_bitmask() << (i * 8);
            }
            valid_mask &= first_rows(len);
            let hits = simd.reg_bitset_u64_64(&table, reg_words, &d, valid_mask);
            // SAFETY: `first + len == words.len() <= found.room()` and `hits` has no bits >= `len`.
            unsafe { found.put_set_mask(simd, first, len, hits) };
        }
        found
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

/// SIMD-dispatched OR-merge of worker-private [`KeySet`] bitsets into a disjoint slice of the
/// shared bitset, optionally detecting overlapping bits across bitsets.
struct MergeLocalRange<'a> {
    dst: &'a mut [u64],
    locals: &'a [&'a [u64]],
    base: usize,
    check_repeats: bool,
}

impl SimdTask for MergeLocalRange<'_> {
    type Output = bool;

    #[inline(always)]
    fn run<S: Simd>(self, _simd: S) -> bool {
        let Self { dst, locals, base, check_repeats } = self;
        let (dst_chunks, dst_tail) = dst.as_chunks_mut::<8>();
        let simd_len = dst_chunks.len() * 8;
        let mut found_repeat = false;

        if check_repeats {
            let mut dup_acc = u64x8::splat(0);
            for (chunk_idx, dst_chunk) in dst_chunks.iter_mut().enumerate() {
                let offset = base + chunk_idx * 8;
                let mut acc = u64x8::from_array(*dst_chunk);
                for &local in locals {
                    // SAFETY: `merge_local_range` asserts `local.len() >= base + dst.len()`, and
                    // `offset + 8 <= base + simd_len <= base + dst.len()`.
                    let v = u64x8::from_array(unsafe {
                        *local.as_ptr().add(offset).cast::<[u64; 8]>()
                    });
                    dup_acc |= acc & v;
                    acc |= v;
                }
                *dst_chunk = acc.to_array();
            }
            if dup_acc.to_array().into_iter().fold(0u64, |a, b| a | b) != 0 {
                found_repeat = true;
            }
            for (j, dst_word) in dst_tail.iter_mut().enumerate() {
                let offset = base + simd_len + j;
                let mut acc = *dst_word;
                for &local in locals {
                    // SAFETY: `offset < base + dst.len() <= local.len()`.
                    let v = unsafe { *local.get_unchecked(offset) };
                    found_repeat |= (acc & v) != 0;
                    acc |= v;
                }
                *dst_word = acc;
            }
        } else {
            for (chunk_idx, dst_chunk) in dst_chunks.iter_mut().enumerate() {
                let offset = base + chunk_idx * 8;
                let mut acc = u64x8::from_array(*dst_chunk);
                for &local in locals {
                    // SAFETY: `merge_local_range` asserts `local.len() >= base + dst.len()`, and
                    // `offset + 8 <= base + simd_len <= base + dst.len()`.
                    acc |= u64x8::from_array(unsafe {
                        *local.as_ptr().add(offset).cast::<[u64; 8]>()
                    });
                }
                *dst_chunk = acc.to_array();
            }
            for (j, dst_word) in dst_tail.iter_mut().enumerate() {
                let offset = base + simd_len + j;
                let mut acc = *dst_word;
                for &local in locals {
                    // SAFETY: `offset < base + dst.len() <= local.len()`.
                    acc |= unsafe { *local.get_unchecked(offset) };
                }
                *dst_word = acc;
            }
        }
        found_repeat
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

    #[test]
    fn key_set_register_probe_matches_oracle_across_sizes_and_tiers() {
        use crate::allocator::TestAllocatorState;
        use crate::kernel::join::found::Firsts;
        use crate::kernel::simd::Isa;
        use std::sync::atomic::AtomicBool;

        let tas = TestAllocatorState::new().with_memory_tracker();
        let alloc = tas.allocator();
        let mut rng = StdRng::seed_from_u64(0x5B_F6);

        // Cover 0 (empty), 1, 63, 64, 128, 255, 256, 257, 512, 1023, 1024, 1025 places,
        // negative ranges, sentinel (NULL) present/absent, and extreme min..max wrap boundaries.
        let cases: &[(i64, usize, bool, i64)] = &[
            (0, 0, false, i64::MIN),
            (0, 0, true, i64::MIN),
            (0, 1, false, i64::MIN),
            (-32, 63, true, i64::MIN),
            (-100, 64, false, i64::MIN),
            (10_000, 128, true, i64::MIN),
            (-128, 255, false, i64::MIN),
            (-500, 256, true, i64::MIN),
            (-500, 257, false, i64::MIN),
            (0, 512, true, i64::MIN),
            (-1_000, 1023, true, i64::MIN),
            (-1_000, 1024, false, i64::MIN),
            (-1_000, 1025, true, i64::MIN),
            (i64::MIN + 1, 64, true, i64::MIN),
            (i64::MAX - 63, 64, false, i64::MIN),
            (i32::MIN as i64 + 1, 256, true, i32::MIN as i64),
        ];

        for &(base, span_count, has_sentinel, sentinel) in cases {
            let range = if span_count == 0 {
                KeyRange { min: i64::MAX, max: i64::MIN, has_sentinel }
            } else {
                KeyRange {
                    min: base,
                    max: base.wrapping_add((span_count - 1) as i64),
                    has_sentinel,
                }
            };
            let places = Places::new(&range, sentinel);
            let set = if span_count == 0 && !has_sentinel {
                KeySet::empty(&alloc)
            } else {
                KeySet::new(places, &alloc).unwrap()
            };

            let mut expected = std::collections::HashSet::<u64>::new();
            let mut build_rows: Vec<u64> = Vec::new();
            for off in 0..span_count {
                if off == 0 || off + 1 == span_count || rng.random_bool(0.35) {
                    let k = base.wrapping_add(off as i64) as u64;
                    if k != sentinel as u64 {
                        build_rows.push(k);
                        expected.insert(k);
                    }
                }
            }
            if has_sentinel {
                build_rows.push(sentinel as u64);
                expected.insert(sentinel as u64);
            }
            if !build_rows.is_empty() {
                let has_repeats = AtomicBool::new(false);
                // SAFETY: `build_rows` holds `u64` keys inside `places`.
                unsafe {
                    set.add::<u64>(
                        RowRun {
                            start: build_rows.as_ptr() as *mut u8,
                            rows: build_rows.len(),
                        },
                        size_of::<u64>(),
                        true,
                        false,
                        &has_repeats,
                    );
                }
            }

            // Test multiple batch lengths including 0, 1, 63, 64, 65, 137 (non-multiple of 64).
            for probe_len in [0usize, 1, 63, 64, 65, 137] {
                let mut probe: Vec<u64> = Vec::with_capacity(probe_len);
                for idx in 0..probe_len {
                    let v = match idx % 7 {
                        0 => sentinel as u64,
                        1 => base.wrapping_sub(1) as u64,
                        2 => base.wrapping_add(span_count as i64) as u64,
                        3 => base.wrapping_add((idx as i64) % (span_count.max(1) as i64)) as u64,
                        4 => 0,
                        5 => u64::MAX,
                        _ => {
                            let off = rng.random_range(0..span_count.max(1) + 4) as i64;
                            base.wrapping_add(off - 2) as u64
                        }
                    };
                    probe.push(v);
                }
                let want_hits: Vec<u32> = (0..probe_len as u32)
                    .filter(|&i| expected.contains(&probe[i as usize]))
                    .collect();
                let want_misses: Vec<u32> = (0..probe_len as u32)
                    .filter(|&i| !expected.contains(&probe[i as usize]))
                    .collect();

                for &isa in Isa::ALL {
                    if !isa.is_supported() {
                        continue;
                    }
                    let tier = Tier::new(isa).unwrap();
                    for is_large in [false, true] {
                        let count = set.search(tier, &probe, is_large, Count::default()).0;
                        assert_eq!(
                            count,
                            want_hits.len(),
                            "Count mismatch isa={} span={span_count} len={probe_len}",
                            isa.name()
                        );

                        let mut kept_rows = vec![u32::MAX; probe_len];
                        let kept_len = set
                            .search(
                                tier,
                                &probe,
                                is_large,
                                Kept::<true> { rows: &mut kept_rows, len: 0 },
                            )
                            .len;
                        assert_eq!(&kept_rows[..kept_len], &want_hits[..]);

                        let mut anti_rows = vec![u32::MAX; probe_len];
                        let anti_len = set
                            .search(
                                tier,
                                &probe,
                                is_large,
                                Kept::<false> { rows: &mut anti_rows, len: 0 },
                            )
                            .len;
                        assert_eq!(&anti_rows[..anti_len], &want_misses[..]);

                        let mut firsts = vec![99u64; probe_len];
                        set.search(tier, &probe, is_large, Firsts(&mut firsts));
                        for (i, &got) in firsts.iter().enumerate() {
                            assert_eq!(got, u64::from(expected.contains(&probe[i])));
                        }

                        let mut mp = vec![0u32; probe_len];
                        let mut mb = vec![0u64; probe_len];
                        let m_len = set
                            .search(
                                tier,
                                &probe,
                                is_large,
                                Matches::<false> {
                                    probe: &mut mp,
                                    build: &mut mb,
                                    len: 0,
                                    other: 77,
                                },
                            )
                            .len;
                        assert_eq!(&mp[..m_len], &want_hits[..]);
                        assert!(mb[..m_len].iter().all(|&b| b == 1));
                    }
                }
            }
            drop(set);
        }
        drop(alloc);
        assert_eq!(tas.rss_mem_used(), 0);
    }

    /// Join L1: 16-lane SIMD backward sentinel pass in `Ordered::end` produces identical
    /// per-place entries and exact counts across dense, sparse, mixed, and non-multiple-of-16
    /// place counts (`0..=260`).
    #[test]
    fn round2_ordered_end_simd_sentinel_matches_scalar_oracle() {
        use crate::allocator::TestAllocatorState;
        let tas = TestAllocatorState::new();
        let alloc = tas.allocator();
        let partitioning = Partitioning::new(1, 8, 0).unwrap();

        for total_places in [2usize, 7, 15, 16, 17, 31, 32, 33, 64, 129, 257] {
            for pattern in 0..4usize {
                let places = Places {
                    min: 0,
                    keys: (total_places - 2) as u64,
                    sentinel: i64::MIN as u64,
                };
                // Populate synthetic 1-based start row indices for present keys.
                let mut present_starts = vec![0u32; total_places];
                let mut next_row = 1u32;
                for (p, slot) in present_starts.iter_mut().enumerate() {
                    let is_present = match pattern {
                        0 => true,                            // all dense (non-zero SIMD fast path)
                        1 => p == 0 || p + 1 == total_places, // mostly sparse (all-zero SIMD path)
                        2 => p % 5 == 0,                      // mixed lanes
                        _ => (p / 16) % 2 == 0,               // alternating full 16-lane blocks
                    };
                    if is_present {
                        *slot = next_row;
                        next_row += 1 + (p as u32 % 3);
                    }
                }
                let total_rows = ((next_row - 1) as usize).max(total_places);
                let mut ordered =
                    Ordered::new(places, partitioning, 1, total_rows, 8, &alloc).unwrap();
                {
                    let block = ordered.entries.get_mut().get_mut().unwrap();
                    // SAFETY: `block` holds `total_places + 1` u32 entries.
                    let slice = unsafe {
                        std::slice::from_raw_parts_mut(block.ptr() as *mut u32, total_places + 1)
                    };
                    slice[..total_places].copy_from_slice(&present_starts);
                }
                ordered.end(total_rows, true);
                assert!(ordered.has_exact_counts);

                // Scalar reference oracle.
                let mut oracle = vec![0u32; total_places + 1];
                let mut next_start = total_rows as u32 + 1;
                oracle[total_places] = next_start | ABSENT_BIT;
                for p in (0..total_places).rev() {
                    if present_starts[p] != 0 {
                        next_start = present_starts[p];
                        oracle[p] = present_starts[p];
                    } else {
                        oracle[p] = next_start | ABSENT_BIT;
                    }
                }

                let block = ordered.entries.get_mut().get_mut().unwrap();
                // SAFETY: `block` holds `total_places + 1` u32 entries.
                let got = unsafe {
                    std::slice::from_raw_parts(block.ptr() as *const u32, total_places + 1)
                };
                assert_eq!(
                    got,
                    oracle.as_slice(),
                    "Ordered::end mismatch for places={total_places} pattern={pattern}"
                );
                drop(ordered);
            }
        }
        drop(alloc);
        assert_eq!(tas.rss_mem_used(), 0);
    }
}
