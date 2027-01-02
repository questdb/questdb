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

//! How a word finds the rows of its key.
//!
//! The rows of a key lie back to back, and an [`Index`] tells where. Keys that are integers
//! close to each other need no hash, see [`places`](super::places). All others have a
//! [`Hashed`] index, whose entries are a `u64` each, 0 without a row:
//!
//! ```text
//! | address of the first row (48 bits, the low 3 are 0) | 16 bits |
//! |                             number of rows (3 bits) |         |
//! ```
//!
//! The number stops at [`MANY`]. Three bits are free because a row lies at a multiple
//! of 8, and 48 bits hold every address of a process.
//!
//! There is a slot for each value of the top bits of a hash, at least 9 for 8 rows. The rows
//! of a slot lie back to back, those of one key next to each other, and [`MANY`] rows or more
//! are in the order of their words. The 16 low bits hold 4 bits for the hash of each row of
//! the slot ([`tag_of`]), so that nearly every key the table lacks ends at the entry. This is
//! the unchained table of Birler et al. (*Simple, Efficient, and Robust Hash Tables for Join
//! Processing*) but for two changes that spare large tables a cache miss per row found: the
//! entry tells the number of rows, so no probe reads the next entry to learn where the slot
//! ends, and the rows hold the values of the output.
//!
//! # The search
//!
//! A search takes a chunk of rows through each step before the next step starts, and no
//! step branches on a row that finds or lacks its key: without
//! [`select_unpredictable`] the compiler makes such branches for x86. In a table larger
//! than the caches each step first asks for the memory of the next one; a smaller table
//! would only lose time by that. The first row of a slot is the wanted one for four keys
//! of five. A small table compares two rows at once instead, since the second one costs
//! no cache miss.
//!
//! # On x86
//!
//! Instructions per row of the loops of a join, counted in the compiled code, and the cycles
//! that LLVM's models give them when nothing misses a cache. These are estimates: nobody
//! measured them.
//!
//! | loop | instructions | Ice Lake | Zen 4 |
//! |---|---|---|---|
//! | probe: entry and tag | 15 | 3.2 | 3.0 |
//! | probe: first row, large table | 22 | 3.8 | 3.5 |
//! | probe: first two rows, small table | 31 | 6.4 | 5.3 |
//! | probe: a pair of a key with several rows | 9 | 1.7 | 2.0 |
//! | probe: a value of 8 bytes to the output | 6 | | |
//! | build: count a row | 7 | | |
//! | build: place a row | 15 | | |
//! | build: copy a row of 32 bytes | 13 (SSE2), 7 | | |
//!
//! The first loop needs 12: the product of the hash, the shift, the load of the entry, the
//! tag of the key and its comparison, and what makes no row of a miss without a branch. The
//! other 3 run the loop. A row touches the line of its entry and, when the tag fits, the
//! line of its first row; the lines behind it when its values reach into them.
//!
//! With the gathers of AVX-512 the first two loops would take 2.6 and 3.0 instructions, and
//! half of the cycles on Intel, but no fewer on Zen 4, which runs a gather as microcode.
//! This is left out until such a processor can measure it.

use crate::allocator::{AcVec, QdbAllocator};
use crate::kernel::error::{KernelError, KernelResult};
use crate::kernel::hash::tag_of;
use crate::kernel::join::found::Found;
use crate::kernel::join::places::{small_bytes, KeySet, Ordered, Places};
use crate::kernel::join::spec::JoinSpec;
use crate::kernel::key_columns::{KeyForm, StoredWord};
use crate::kernel::partition::Partitioning;
use crate::kernel::prefetch::{l2_cache_bytes, prefetch_read};
use crate::kernel::row_store::Block;
use crate::kernel::simd::{dispatch, KeyRange, Simd, SimdTask, Tier};
use std::cell::UnsafeCell;
use std::hint::select_unpredictable;
use std::marker::PhantomData;
use std::sync::atomic::{AtomicU64, Ordering};

/// The number of rows from which an entry no longer counts.
pub const MANY: u64 = 7;
/// Where the address of an entry starts.
const ADDRESS_AT: u32 = 16;
/// The size of index and rows from which a search asks for memory ahead: derived at runtime
/// from the detected per-core L2 cache size (clamped to `[256 KiB, 2 MiB]`).
#[inline]
fn large_bytes() -> usize {
    l2_cache_bytes().clamp(256 * 1024, 1 << 21)
}
/// The rows that a search in a large table takes through its steps at once.
const LARGE_CHUNK: usize = 128;
const SMALL_CHUNK: usize = 256;
/// How many times its rows so far a driver that spreads them may still get.
const GROWTH: usize = 16;

/// The entry of `rows` rows whose first one is at `address`, without tags.
#[inline(always)]
pub fn entry_of(address: u64, rows: u64) -> u64 {
    (address | rows.min(MANY)) << ADDRESS_AT
}

/// The address of the first row of an entry.
#[inline(always)]
pub fn address_of(entry: u64) -> u64 {
    entry >> ADDRESS_AT & !MANY
}

/// The number of rows of an entry, [`MANY`] for that many or more.
#[inline(always)]
pub fn rows_of(entry: u64) -> u64 {
    entry >> ADDRESS_AT & MANY
}

/// What an entry changes by when its address moves by `bytes`.
#[inline(always)]
pub fn distance(bytes: usize) -> u64 {
    (bytes as u64) << ADDRESS_AT
}

/// Bit position of the optional exact row count packed into the upper 16 bits of a build head
/// address (`1..=MAX_PACKED_COUNT` when known; `0` means unknown, falling back to [`following`]).
pub const HEAD_COUNT_SHIFT: u32 = 48;
/// Mask extracting the 48-bit row address from a possibly count-packed head.
pub const HEAD_ADDRESS_MASK: u64 = (1u64 << HEAD_COUNT_SHIFT) - 1;
/// Maximum exact row count packed into the upper 16 bits of a head (`65_535`). Keys with more
/// rows leave the upper 16 bits `0` so `walk` falls back cleanly to [`following`].
pub const MAX_PACKED_COUNT: u64 = u16::MAX as u64;

/// Packs `count` into the upper 16 bits of `address` when `address` fits in 48 bits and
/// `1 <= count <= MAX_PACKED_COUNT`; otherwise returns `address` unmodified.
#[inline(always)]
pub fn pack_head(address: u64, count: u64) -> u64 {
    if (address & !HEAD_ADDRESS_MASK) == 0 && count > 0 && count <= MAX_PACKED_COUNT {
        address | (count << HEAD_COUNT_SHIFT)
    } else {
        address
    }
}

/// Extracts the 48-bit build row address from a possibly count-packed head.
#[inline(always)]
pub fn head_address(head: u64) -> u64 {
    head & HEAD_ADDRESS_MASK
}

/// Extracts the packed row count from `head`, or `0` when the count is unknown.
#[inline(always)]
pub fn head_count(head: u64) -> usize {
    (head >> HEAD_COUNT_SHIFT) as usize
}

/// The row after `row` when it has the same word, else 0.
///
/// # Safety
/// The row is one of a built table, whose rows are `stride` bytes apart.
#[inline(always)]
pub unsafe fn following<W: StoredWord>(row: u64, stride: usize) -> u64 {
    let next = row + stride as u64;
    // SAFETY: a row or a guard follows (caller).
    if unsafe { W::read(next) == W::read(row) } {
        next
    } else {
        0
    }
}

/// The index of a table whose rows lie by hash.
pub struct Hashed {
    entries: UnsafeCell<Block>,
    /// The shift that makes the bits of the slot the lowest ones. Above them are those that
    /// every key of the table shares, because its input was partitioned by them.
    shift: u32,
    /// The bits of the slot after the shift.
    mask: usize,
    /// The bits of the slot below those of the partition.
    slot_bits: u32,
    /// Where the rows of each partition end.
    ends: AcVec<AtomicU64>,
}

// SAFETY: `entries` is mutated exclusively during parallel teardown after all probes finish.
unsafe impl Send for Hashed {}
// SAFETY: as above.
unsafe impl Sync for Hashed {}

/// See [`Hashed::slots`].
#[derive(Copy, Clone)]
pub struct Slots {
    entries: *mut u64,
    shift: u32,
    mask: usize,
}

impl Slots {
    #[inline(always)]
    pub fn of(self, hash: u64) -> usize {
        // one shift by a variable, which takes an x86 processor several steps
        (hash >> self.shift) as usize & self.mask
    }

    #[inline(always)]
    pub fn entry(self, slot: usize) -> *mut u64 {
        self.entries.wrapping_add(slot)
    }
}

pub enum Index {
    Hashed(Hashed),
    /// The keys alone.
    Set(KeySet),
    /// With the rows.
    Ordered(Ordered),
}

impl Hashed {
    /// The index of `rows` rows in `1 << partition_bits` partitions, without an entry.
    pub fn new(
        rows: usize,
        partition_bits: u32,
        prior_bits: u32,
        allocator: &QdbAllocator,
    ) -> KernelResult<Self> {
        let slots = Self::slots_for(rows).max(1 << partition_bits);
        let bits = slots.trailing_zeros();
        let mut ends = AcVec::with_capacity_in(1 << partition_bits, allocator.clone())?;
        ends.resize_with(1 << partition_bits, AtomicU64::default)?;
        Ok(Self {
            entries: UnsafeCell::new(Block::zeroed(slots * size_of::<u64>(), allocator)?),
            shift: 64 - bits - prior_bits,
            mask: slots - 1,
            slot_bits: bits - partition_bits,
            ends,
        })
    }

    /// The number of slots for `rows` rows: at least 9 for 8 of them.
    fn slots_for(rows: usize) -> usize {
        (rows + rows / 8 + 1).next_power_of_two().max(2)
    }

    /// What finds an entry, for a loop to keep in registers.
    #[inline(always)]
    pub fn slots(&self) -> Slots {
        // SAFETY: `entries` is immutable while probes and merge tasks read it.
        let entries = unsafe { &*self.entries.get() };
        Slots {
            entries: entries.ptr() as *mut u64,
            shift: self.shift,
            mask: self.mask,
        }
    }

    /// Bytes currently allocated for the hash table entries.
    pub fn allocated_bytes(&self) -> usize {
        // SAFETY: `entries` is not mutated concurrently with `allocated_bytes`.
        unsafe { (*self.entries.get()).size() }
    }

    /// Frees the hash table entry block once no probes read the index.
    ///
    /// # Safety
    /// No other thread reads or mutates this index concurrently.
    pub unsafe fn free_memory(&self, allocator: &QdbAllocator) {
        // SAFETY: caller guarantees exclusive access during teardown.
        unsafe { *self.entries.get() = Block::empty(allocator) };
    }

    /// The slots of the partition `partition`.
    pub fn partition(&self, partition: usize) -> std::ops::Range<usize> {
        partition << self.slot_bits..(partition + 1) << self.slot_bits
    }

    /// The entry of `slot`.
    #[inline(always)]
    pub fn entry(&self, slot: usize) -> *mut u64 {
        // SAFETY: `entries` is immutable during build/probe.
        debug_assert!(slot * 8 < unsafe { (*self.entries.get()).size() });
        self.slots().entry(slot)
    }

    /// Tells where the rows of `partition` end.
    pub fn set_end(&self, partition: usize, end: u64) {
        if let Some(target) = self.ends.get(partition) {
            target.store(end, Ordering::Relaxed);
        }
    }

    /// Where the rows of `slot`, which has some, end.
    ///
    /// # Safety
    /// No one writes the entries of the slot's partition.
    pub unsafe fn slot_end(&self, slot: usize) -> u64 {
        let partition = slot >> self.slot_bits;
        for next in slot + 1..self.partition(partition).end {
            // SAFETY: the slot is one of the partition.
            let entry = unsafe { *self.entry(next) };
            if entry != 0 {
                return address_of(entry);
            }
        }
        self.ends
            .get(partition)
            .map_or(0, |end| end.load(Ordering::Relaxed))
    }
}

impl Index {
    /// The index of a table without a row.
    pub fn none(allocator: &QdbAllocator) -> Self {
        Self::Set(KeySet::empty(allocator))
    }

    /// The index of `rows` rows whose keys are integers in `range`, or hashes, without an
    /// entry, for `drivers` drivers to make. With `is_set` the join needs no rows, as far as their
    /// keys tell.
    pub fn new(
        spec: &JoinSpec,
        rows: usize,
        range: &KeyRange,
        is_set: bool,
        partitioning: Partitioning,
        drivers: usize,
        allocator: &QdbAllocator,
    ) -> KernelResult<Self> {
        let stride = spec.layout.stride();
        if spec.keys.form() != KeyForm::Hash {
            let places = Places::new(range, spec.keys.sentinel());
            let hashed = (Hashed::slots_for(rows) * size_of::<u64>()) as u64;
            let small = small_bytes(rows);
            if is_set && KeySet::bytes(places) <= (hashed + (rows * stride) as u64).max(small) {
                return Ok(Index::Set(KeySet::new(places, allocator)?));
            }
            let is_near = Ordered::bytes(places, rows) <= hashed.max(small);
            if is_near && rows < u32::MAX as usize {
                let index = Ordered::new(places, partitioning, drivers, rows, stride, allocator)?;
                return Ok(Index::Ordered(index));
            }
        }
        let Partitioning { bits, prior_bits } = partitioning;
        Ok(Index::Hashed(Hashed::new(
            rows, bits, prior_bits, allocator,
        )?))
    }

    /// Whether the keys in `range` may turn out to need no hash once there are many more than
    /// the `rows` that have it so far.
    pub fn may_be_near(range: &KeyRange, sentinel: i64, rows: usize) -> bool {
        let places = Places::new(range, sentinel);
        KeySet::bytes(places) <= rows.saturating_mul(GROWTH * size_of::<u64>()) as u64
    }

    /// Total bulk memory currently held by this index.
    pub fn allocated_bytes(&self) -> usize {
        match self {
            Index::Hashed(index) => index.allocated_bytes(),
            Index::Set(set) => set.size(),
            Index::Ordered(index) => index.size(),
        }
    }

    /// Frees bulk memory held by this index once no probes read the table.
    ///
    /// # Safety
    /// No other thread reads or mutates this index concurrently.
    pub unsafe fn free_memory(&self, allocator: &QdbAllocator) {
        match self {
            // SAFETY: forwarded to the caller, in all arms.
            Index::Hashed(index) => unsafe { index.free_memory(allocator) },
            Index::Set(set) => unsafe { set.free_memory(allocator) },
            Index::Ordered(index) => unsafe { index.free_memory(allocator) },
        }
    }

    /// Whether a search asks for memory ahead, in a table of `row_bytes` bytes of rows.
    pub fn is_large(&self, row_bytes: usize) -> bool {
        let bytes = match self {
            Index::Hashed(index) => index.allocated_bytes() + row_bytes,
            Index::Set(set) => set.size(),
            Index::Ordered(index) => index.size(),
        };
        bytes > large_bytes()
    }

    /// Tells `found` the first row with each of `words`, and returns it.
    ///
    /// # Safety
    /// The table is built from rows of `stride` bytes that start with a `W`; each entry
    /// leads to its rows, and a row follows the last of each partition. `hashes` holds
    /// the hash of each word, which only [`Index::Hashed`] needs.
    pub unsafe fn search<W: StoredWord, F: Found>(
        &self,
        tier: Tier,
        words: &[u64],
        hashes: &[u64],
        stride: usize,
        is_large: bool,
        found: F,
    ) -> KernelResult<F> {
        let is_hashed = matches!(self, Index::Hashed(_));
        if is_hashed && hashes.len() != words.len() || found.room() < words.len() {
            return Err(KernelError::invalid("a search over lists of other lengths"));
        }
        Ok(match self {
            // SAFETY: the lengths are checked, the rest is forwarded to the caller, in both
            // arms. Dispatching through `simd::dispatch` compiles the probe loops with the
            // active tier's target features (notably BMI1/BMI2 `shrx` on AVX2/AVX-512).
            Index::Hashed(index) => {
                if is_large {
                    dispatch(
                        tier,
                        HashedFind::<W, F, LARGE_CHUNK, true> {
                            index,
                            words,
                            hashes,
                            stride,
                            found,
                            word: PhantomData,
                        },
                    )
                } else {
                    dispatch(
                        tier,
                        HashedFind::<W, F, SMALL_CHUNK, false> {
                            index,
                            words,
                            hashes,
                            stride,
                            found,
                            word: PhantomData,
                        },
                    )
                }
            }
            Index::Set(set) => set.search(tier, words, is_large, found),
            Index::Ordered(index) => index.search(tier, words, is_large, found),
        })
    }
}

/// Asks for the lines of the row at `row`, which must be an address of the process: the
/// processor walks the page table for each prefetch of one without a page.
#[inline(always)]
pub fn prefetch_row(row: u64, stride: usize) {
    prefetch_read(row as *const u8);
    if stride > 32 {
        prefetch_read((row as usize + stride - 8) as *const u8);
    }
}

struct HashedFind<'a, W, F, const N: usize, const IS_LARGE: bool> {
    index: &'a Hashed,
    words: &'a [u64],
    hashes: &'a [u64],
    stride: usize,
    found: F,
    word: PhantomData<W>,
}

impl<W: StoredWord, F: Found, const N: usize, const IS_LARGE: bool> SimdTask
    for HashedFind<'_, W, F, N, IS_LARGE>
{
    type Output = F;

    #[inline(always)]
    fn run<S: Simd>(self, _simd: S) -> F {
        // SAFETY: constructed only by `Index::search`, which enforces `Hashed::find`'s contract.
        unsafe {
            self.index
                .find::<W, F, N, IS_LARGE>(self.words, self.hashes, self.stride, self.found)
        }
    }
}

impl Hashed {
    /// See [`Index::search`]: with `IS_LARGE` each step asks for the memory of the next
    /// one.
    ///
    /// # Safety
    /// As for [`Index::search`], whose lengths are checked.
    #[inline(always)]
    unsafe fn find<W: StoredWord, F: Found, const N: usize, const IS_LARGE: bool>(
        &self,
        words: &[u64],
        hashes: &[u64],
        stride: usize,
        mut found: F,
    ) -> F {
        let slots = self.slots();
        // the rows of a chunk whose slot may have their key, with its entry
        let mut at = [0u32; N];
        let mut entries = [0u64; N];
        // those of them whose key the first rows of the slot lack, though there are more
        let mut left_at = [0u32; N];
        // the row found for each row of the chunk, or 0
        let mut rows = [0u64; N];
        let takes_all = found.taken().is_none();
        let mut base = 0;
        for (words, hashes) in words.chunks(N).zip(hashes.chunks(N)) {
            let count = words.len();
            // SAFETY: `i` is a row of the chunk, of which there are at most `N`; `kept` and
            // `left` are below `N`, as at most the rows before this one count. A slot is below
            // the number of slots by its mask, and an entry that is not 0 leads to a row,
            // which another one follows.
            unsafe {
                if IS_LARGE {
                    for &hash in hashes {
                        prefetch_read(slots.entry(slots.of(hash)));
                    }
                }
                let mut kept = 0;
                for i in 0..count {
                    let hash = *hashes.get_unchecked(i);
                    let entry = *slots.entry(slots.of(hash));
                    *at.get_unchecked_mut(kept) = i as u32;
                    *entries.get_unchecked_mut(kept) = entry;
                    kept += (tag_of(hash) & !(entry as u16) == 0) as usize;
                }
                if IS_LARGE {
                    for entry in entries.get_unchecked(..kept) {
                        prefetch_row(address_of(*entry), stride);
                    }
                }
                let mut left = 0;
                for j in 0..kept {
                    let i = *at.get_unchecked(j);
                    let entry = *entries.get_unchecked(j);
                    let word = W::of(*words.get_unchecked(i as usize));
                    let first = address_of(entry);
                    let is_first = W::read(first) == word;
                    let (row, compared) = if IS_LARGE {
                        (select_unpredictable(is_first, first, 0), 1)
                    } else {
                        let second = first + stride as u64;
                        let is_second = (W::read(second) == word) & (rows_of(entry) > 1);
                        let second = select_unpredictable(is_second, second, 0);
                        (select_unpredictable(is_first, first, second), 2)
                    };
                    *rows.get_unchecked_mut(i as usize) = row;
                    *left_at.get_unchecked_mut(left) = j as u32;
                    left += ((row == 0) & (rows_of(entry) > compared)) as usize;
                }
                for &j in left_at.get_unchecked(..left) {
                    let j = j as usize;
                    let i = *at.get_unchecked(j) as usize;
                    let word = W::of(*words.get_unchecked(i));
                    let slot = slots.of(*hashes.get_unchecked(i));
                    *rows.get_unchecked_mut(i) =
                        self.search_slot(*entries.get_unchecked(j), slot, word, stride);
                }
                if takes_all {
                    let rows = rows.get_unchecked_mut(..count);
                    for (i, &row) in rows.iter().enumerate() {
                        found.put((base + i) as u32, row, row != 0);
                    }
                    rows.fill(0);
                } else {
                    // the others have no key
                    for &i in at.get_unchecked(..kept) {
                        let row = *rows.get_unchecked(i as usize);
                        found.put(base as u32 + i, row, row != 0);
                    }
                }
            }
            base += count;
        }
        found
    }

    /// The first row of `slot` with the word `word` after the first row of the slot, or
    /// 0.
    ///
    /// # Safety
    /// As for [`Index::search`], for the entry of the slot.
    #[inline(always)]
    unsafe fn search_slot<W: StoredWord>(
        &self,
        entry: u64,
        slot: usize,
        word: W,
        stride: usize,
    ) -> u64 {
        let first = address_of(entry);
        if rows_of(entry) == MANY {
            // SAFETY: forwarded to the caller.
            return unsafe { self.search_long(first, slot, word, stride) };
        }
        let end = first + rows_of(entry) * stride as u64;
        let mut row = first + stride as u64;
        while row < end {
            // SAFETY: the row lies in the slot.
            if unsafe { W::read(row) } == word {
                return row;
            }
            row += stride as u64;
        }
        0
    }

    /// As [`Hashed::search_slot`] in a slot of [`MANY`] rows or more, which are in the order of
    /// their words: most have several rows of a key, and a walk over those of another key
    /// could be long.
    ///
    /// # Safety
    /// As for [`Hashed::search_slot`].
    #[inline(never)]
    unsafe fn search_long<W: StoredWord>(
        &self,
        first: u64,
        slot: usize,
        word: W,
        stride: usize,
    ) -> u64 {
        // SAFETY: the table is built, and the rows from `first` to the end are the slot's.
        unsafe {
            let end = self.slot_end(slot);
            let mut rows = (end - first) as usize / stride;
            let mut row = first;
            // the first row whose word is not below the wanted one is in `rows` rows from
            // `row` on, or behind them
            while rows > 0 {
                let half = rows / 2;
                let middle = row + (half * stride) as u64;
                if W::read(middle).word() < word.word() {
                    row = middle + stride as u64;
                    rows -= half + 1;
                } else {
                    rows = half;
                }
            }
            if row < end && W::read(row) == word {
                row
            } else {
                0
            }
        }
    }
}

#[cfg(test)]
mod tests {
    use super::{head_address, head_count, pack_head, MAX_PACKED_COUNT};

    #[test]
    fn pack_head_handles_bounds_and_non_48_bit_addresses() {
        let addr = 0x0000_7FFF_1234_5678u64;
        assert_eq!(head_address(pack_head(addr, 1)), addr);
        assert_eq!(head_count(pack_head(addr, 1)), 1);
        assert_eq!(
            head_count(pack_head(addr, MAX_PACKED_COUNT)),
            MAX_PACKED_COUNT as usize
        );
        // Zero and overflowing counts stay unpacked (`head_count == 0`).
        assert_eq!(pack_head(addr, 0), addr);
        assert_eq!(pack_head(addr, MAX_PACKED_COUNT + 1), addr);
        // Addresses using upper bits (LA57 / ARM64 TBI/MTE) stay unmodified without panicking.
        let wide_addr = 0xAB00_7FFF_1234_5678u64;
        assert_eq!(pack_head(wide_addr, 7), wide_addr);
    }
}
