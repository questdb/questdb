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

//! The sets and maps of the groups: tables of open addressing in the heap of the
//! aggregation, one per group.
//!
//! A search starts at the first slot of the bucket that the low bits of the hash name and
//! moves on one slot at a time. A table fills up to three quarters and then grows to four
//! times its size, from [`SMALL`] slots on to twice its size. A set of one element that
//! fits in a word has no table.
//!
//! A set of small numbers, such as the keys of a SYMBOL, has a byte for each number from 0 on
//! as soon as those take no more memory than its next table, see [`Slot::IS_NUMBERED`]. A row
//! then stores its byte and compares nothing.
//!
//! [`add_elements`] works on 32 rows at a time, but for texts in the caches: it hashes them,
//! prefetches their buckets, and their states if those are not in the caches, compares each
//! element with its bucket without a branch, and adds the few that are left one by one. A
//! bucket of LONG or INT has four slots, which one SIMD comparison covers. Every other slot is
//! a bucket of its own.
//!
//! # Instructions
//!
//! Per row of `count_distinct(LONG)`, counted in the compiled loops, those for x86 in a copy
//! of them. Nobody measured x86.
//!
//! | loop | SSE2 | AVX2 | AVX-512 | NEON |
//! |---|---|---|---|---|
//! | hash | 9.9 | 4.1 | 2.2 | 5.5 |
//! | state, bucket and hint | 25 | 23 | 23 | 22 |
//! | is the element in the bucket | 15 | 10.5 | 10.5 | 16 |
//! | hint for a state out of the caches | 2.4 | 2.4 | 2.4 | 3.4 |
//! | search of a row that is left, a bucket, or a slot on ARM | 23 | 9 | 10 | 7 |
//!
//! The state of a row needs 18 at least: the loads of its address, its two words and the hash,
//! four for the mask of the table, three for the address of the bucket, a comparison and two
//! choices for a set without a table, two stores, the hint and the end of the loop. To read
//! the state again in the comparison, for sets of one element or with bytes, took 10 more.
//!
//! # Measurements
//!
//! Nanoseconds per row of `count_distinct(LONG)` by prototypes, on an Apple M4 Pro with one
//! thread, for `groups x values per group`. The first line of the header has the slots of a
//! bucket, the second how full a table gets, "x4" for growth to four times. The last column
//! is the one before it row by row instead of by 32 rows.
//!
//! ```text
//!                 1      1      1      4      4      4      8     4 by row
//!               3/4  3/4 x4 1/2 x4   7/8    3/4  3/4 x4   7/8      3/4 x4
//!      1x100   1.60    1.60   1.60   2.10   1.01   1.02   1.53       0.95
//!      1x180   4.52    4.53   1.36   2.35   2.33   2.34   1.69       4.02
//!     1x100K   3.49    3.06   3.01   4.34   2.92   2.57   3.86       2.37
//!       1x1M  11.10    9.55   9.07  10.35   9.84  10.32  11.13       9.71
//!      100x4   2.62    2.26   2.21   1.98   1.97   1.97   2.16       1.47
//!    100x10K  12.80   11.21  10.55  11.19  11.45  10.73  11.90       9.92
//!     10Kx16   6.49    5.19   4.81   5.10   4.94   4.82   4.77       5.20
//!    10Kx100  11.11    9.15   9.19   8.74   9.99   8.45   7.89      12.76
//!     100Kx8  11.06    9.29   8.86   9.15   9.30   7.93   8.05      13.20
//!    100Kx50  21.53   17.18  18.66  21.16  19.74  15.97  18.95
//!      5Mx2   15.66   15.93  16.12  16.05  16.35  15.49  19.17
//! ```
//!
//! Four slots, three quarters and growth to four times win or come close everywhere. Half
//! full tables take twice the memory, and from [`SMALL`] slots on a table doubles to save
//! memory: growth to four times would gain up to 0.4 ns there.
//!
//! What else lost:
//! * One table of (group, value) pairs for the whole aggregation, as DuckDB has it: 35 ns
//!   for 5Mx1, where a set of one in its state takes 9 ns, and 55 ns for 5Mx2.
//! * Slots inside of the state, as the 16 of ClickHouse: each group would take 128 bytes
//!   more, whatever it has.
//! * Buckets of two and four UUIDs were within 10% of single ones, and those of LONG256 up
//!   to twice as slow.
//! * Batches of texts whose sets are in the caches: 14 ns per row for 100 texts of 1 to 16
//!   bytes, and 9 ns row by row. UUIDs in turn take 2.8 ns, and 5 ns row by row.
//! * An instance for columns without a selection saved 0.1 to 0.2 ns.
//! * One multiplication as the hash: values that are multiples of 1,000 then take 4.5 steps
//!   per search instead of 2.7.
//!
//! Nanoseconds per row of a set of SYMBOL keys in one group, as a table, and as bytes: with a
//! store alone after a look at the largest key, and with a count of the new ones.
//!
//! ```text
//! symbols     table   store   and look   and count
//!       5      0.81    0.15       0.23        0.40
//!   1,000      0.83    0.16       0.24        0.34
//! 100,000      2.10    0.18       0.26        0.37
//!      1M      4.53    0.71       0.79        0.76
//! ```
//!
//! A bit for each number instead of a byte took 1.59 ns at 100 symbols, as each row waits for
//! the last one that changed the same word.
//!
//! Small batches pay from about [`NEAR_BYTES`] on, by the heap up to which rows go one by one,
//! for groups of 100 texts and for histograms of 1,000 slots:
//!
//! ```text
//!                                  groups    512 KiB  4 MiB  16 MiB
//! count_distinct(VARCHAR)             100       12.2    9.0     9.1
//!                                     400       12.6    9.5     9.4
//!                                   1,000       13.6   13.5    11.1
//!                                   4,000       21.1   21.6    21.3
//! approx_percentile(LONG, 0.5, 1)     100        3.3    1.6     1.6
//!                                     400        3.2    1.9     1.9
//!                                   1,000        3.8    3.7     2.4
//!                                   4,000        4.9    5.0     5.0
//! ```
//!
//! The L2 cache of that CPU has 16 MiB. Those of x86 servers have 1 to 2 MiB in front of a
//! large L3, whose latency the rows that the CPU works on at the same time hide in part, so
//! the limit is in between.

use crate::kernel::agg::fold::each_pair;
use crate::kernel::agg::heap::Heap;
use crate::kernel::agg::union::Union;
use crate::kernel::agg::{Groups, SharedStates, State, States};
use crate::kernel::error::{KernelError, KernelResult};
use crate::kernel::expr::vector::Sel;
use crate::kernel::hash::hash_word;
use crate::kernel::prefetch::prefetch_read;
use crate::kernel::simd::{dispatch, Simd as IsaSimd, SimdTask, Tier};
use std::hint::select_unpredictable;
use std::marker::PhantomData;
use std::mem::MaybeUninit;
use std::ptr::NonNull;
use std::simd::cmp::{SimdOrd, SimdPartialEq, SimdPartialOrd};
use std::simd::num::{SimdInt, SimdUint};
use std::simd::{Mask, Select, Simd};

/// What a slot holds: an element with what the aggregate keeps of its rows, or nothing.
pub trait Slot: Copy + Send + Sync + 'static {
    /// The slot of no element. A row without a value has it as its element.
    const FREE: Self;

    /// The slots that a search compares at once, a power of two.
    const BUCKET: usize = 1;

    /// Whether an element fits in a word, which a set of one then has instead of a table.
    const FITS: bool = false;

    /// Whether the elements are numbers, for which a set may have bytes instead of a table.
    const IS_NUMBERED: bool = false;

    /// Whether elements go one by one while everything is in the caches, see
    /// [`add_elements`].
    const ONE_BY_ONE: bool = false;

    /// With how many elements a table of `capacity` slots grows.
    #[inline(always)]
    fn limit(capacity: usize) -> usize {
        capacity / 4 * 3 + 1
    }

    /// The slots of the table that takes the place of one of `capacity` slots.
    #[inline(always)]
    fn grown(capacity: usize) -> usize {
        let factor = if capacity < SMALL { 4 } else { 2 };
        (factor * capacity).max(MIN_SLOTS).max(Self::BUCKET)
    }

    fn is_free(&self) -> bool;

    fn hash(&self) -> u64;

    /// Seeded hash of this element for open-addressed set table placement.
    #[inline(always)]
    fn hash_seeded(&self, seed: u64) -> u64 {
        hash_word(self.hash() ^ seed)
    }

    /// The hashes of up to [`AHEAD`] `elements`. Those after them may hold anything.
    #[inline(always)]
    fn hash_all(elements: &[Self], hashes: &mut [u64; AHEAD]) {
        for (hash, element) in hashes.iter_mut().zip(elements) {
            *hash = element.hash();
        }
    }

    /// Seeded hashes of up to [`AHEAD`] `elements` for open-addressed set table placement.
    #[inline(always)]
    fn hash_all_seeded(elements: &[Self], seed: u64, hashes: &mut [u64; AHEAD]) {
        Self::hash_all(elements, hashes);
        for hash in &mut hashes[..elements.len().min(AHEAD)] {
            *hash = hash_word(*hash ^ seed);
        }
    }

    /// Whether both slots have the same element, or both have none.
    fn is_same(&self, other: &Self) -> bool;

    /// Whether one of the slots of `bucket`, of which there are [`Slot::BUCKET`], has the
    /// element.
    #[inline(always)]
    fn is_in(&self, bucket: &[Self]) -> bool {
        bucket
            .iter()
            .fold(false, |found, slot| found | slot.is_same(self))
    }

    /// The first slot of `bucket` that has the element or none.
    #[inline(always)]
    fn first_in(&self, bucket: &[Self]) -> Option<usize> {
        bucket
            .iter()
            .position(|slot| slot.is_free() || slot.is_same(self))
    }

    /// The place of the byte of a number: 0 for a free slot, one more than the number, or
    /// [`MAX_BYTES`] and more for a number that is negative or too large.
    #[inline(always)]
    fn place(&self) -> usize {
        MAX_BYTES
    }

    /// Whether the place is below `bytes`, which is at most [`MAX_BYTES`].
    #[inline(always)]
    fn is_below(&self, bytes: usize) -> bool {
        self.place() < bytes
    }

    /// The number whose byte is at `place`, which is not 0.
    fn of_place(_place: usize) -> Self {
        Self::FREE
    }

    fn word(self) -> u64 {
        0
    }

    fn of_word(_word: u64) -> Self {
        Self::FREE
    }

    /// Adds what `other` keeps of its rows, a slot of the same element. A free slot stays
    /// free.
    #[inline(always)]
    fn combine(&mut self, _other: &Self) {}

    /// The element of a row of the batch as a set keeps it.
    #[inline(always)]
    fn own(&self, _heap: &mut Heap) -> KernelResult<Self> {
        Ok(*self)
    }
}

/// The bits of an address of the process, which leave the high byte of a word free.
pub const ADDRESS_BITS: u32 = 56;

/// A block of the heap with a power of two of values of type `S`: its address, and in
/// the high byte one more than the power, or nothing for no block.
#[repr(transparent)]
pub struct Block<S>(u64, PhantomData<S>);

impl<S> Copy for Block<S> {}

impl<S> Clone for Block<S> {
    fn clone(&self) -> Self {
        *self
    }
}

impl<S> Block<S> {
    pub const NONE: Self = Self(0, PhantomData);

    /// The word that stands for the block, which a set without a block has for other
    /// uses.
    pub fn word(self) -> u64 {
        self.0
    }

    pub fn of_word(word: u64) -> Self {
        Self(word, PhantomData)
    }

    #[inline(always)]
    pub fn values(self) -> *mut S {
        (self.0 & ((1 << ADDRESS_BITS) - 1)) as *mut S
    }

    #[inline(always)]
    pub fn capacity(self) -> usize {
        // no block has the power 0, half a value
        1usize.wrapping_shl((self.0 >> ADDRESS_BITS) as u32) >> 1
    }

    pub fn size(self) -> usize {
        self.capacity() * size_of::<S>()
    }

    /// A block of `capacity` values, a power of two, which hold anything.
    pub fn allocate(capacity: usize, heap: &mut Heap) -> KernelResult<Self> {
        let address = heap.allocate(capacity.saturating_mul(size_of::<S>()))? as u64;
        Ok(Self::of(address, capacity))
    }

    /// The block of `capacity` values at `address`.
    pub fn of(address: u64, capacity: usize) -> Self {
        debug_assert!(capacity.is_power_of_two());
        let power = capacity.trailing_zeros() as u64 + 1;
        Self::of_word(address | power << ADDRESS_BITS)
    }

    /// This block when it has room for `count` values, else a larger one that begins with
    /// its values and takes its place.
    #[inline(always)]
    pub fn with_room(self, count: usize, heap: &mut Heap) -> KernelResult<Self> {
        if count <= self.capacity() {
            return Ok(self);
        }
        self.grow(count, heap)
    }

    #[cold]
    fn grow(self, count: usize, heap: &mut Heap) -> KernelResult<Self> {
        const MIN_SIZE: usize = 16;
        let least = (MIN_SIZE / size_of::<S>()).max(1);
        let capacity = count.max(least).next_power_of_two();
        if self.0 == 0 {
            return Self::allocate(capacity, heap);
        }
        let size = capacity.saturating_mul(size_of::<S>());
        // SAFETY: the block came from a heap of the aggregation, and its owner has the
        // new one from here on.
        let address = unsafe { heap.grow(self.values() as *mut u8, self.size(), size) }?;
        Ok(Self::of(address as u64, capacity))
    }

    /// Gives the block back.
    pub fn free(self, heap: &mut Heap) {
        if self.0 != 0 {
            // SAFETY: the block came from a heap of the aggregation, and its owner has
            // another one from here on.
            unsafe { heap.free(self.values() as *mut u8, self.size()) };
        }
    }
}

/// The elements of a group: their number and their table.
///
/// A set of one element that fits in a word has the element in the place of the table. A set
/// with bytes has a [`Block`] of them in that place, and [`BYTES`] more than its number of
/// elements as the count, or [`UNCOUNTED`]. A set that stands for a [`Union`] has the address
/// of that in the place of the table, and [`UNION`] as the count.
#[repr(C)]
pub struct Set<S> {
    pub count: usize,
    pub table: Block<S>,
}

impl<S> Copy for Set<S> {}

impl<S> Clone for Set<S> {
    fn clone(&self) -> Self {
        *self
    }
}

/// The slots of the first table of a group.
const MIN_SLOTS: usize = 4;

/// The least and the most bytes of a set of numbers.
const MIN_BYTES: usize = 16;
const MAX_BYTES: usize = 1 << 31;

/// What the count of a set with bytes has beside the elements, and the count of one that has
/// not counted them. Only the bytes tell then.
const BYTES: usize = 1 << 63;
const UNCOUNTED: usize = usize::MAX;
const UNION: usize = 1 << 62;
const COUNTED: usize = 1 << 61;

/// The bytes that a set counts in the time of a row, see [`add_run`].
const COUNTED_BYTES: usize = 512;

/// Maximum byte-array size eagerly allocated for a SYMBOL set in a single or few-group run,
/// and the per-driver heap cap so high-cardinality GROUP BY never over-allocates.
pub const EAGER_SYMBOL_MAX_BYTES: usize = 1 << 20;
const EAGER_HEAP_BUDGET: usize = 4 << 20;
const EAGER_MIN_ROWS: usize = 32;

/// Whether a search compares the slots of a bucket at once, where x86 needs 9 instructions a
/// bucket with AVX2 and 7 a slot. On ARM the answer of a comparison takes 5 more to become an
/// index: as many instructions as slot by slot, and 3 cycles more per row.
const SEEKS_BUCKETS: bool = cfg!(target_arch = "x86_64");

/// The slots up to which a table grows to four times its size, and then to twice.
const SMALL: usize = 1 << 12;

/// Counts set bytes in `flags` where every byte is 0 or 1.
#[inline(always)]
pub fn count_flags<I: IsaSimd>(_simd: I, flags: &[u8]) -> usize {
    // 255 vectors of u8x64 never overflow a u8 lane (max 255).
    const CHUNK: usize = 255 * 64;
    let mut total = 0usize;
    for part in flags.chunks(CHUNK) {
        let (vectors, tail) = part.as_chunks::<64>();
        let mut acc = Simd::<u8, 64>::splat(0);
        for chunk in vectors {
            acc += Simd::from_array(*chunk);
        }
        total += acc.cast::<u16>().reduce_sum() as usize;
        for &flag in tail {
            total += flag as usize;
        }
    }
    total
}

/// Bitwise-ORs `from` into `into` using SIMD vectors.
#[inline(always)]
pub fn or_flags<I: IsaSimd>(_simd: I, into: &mut [u8], from: &[u8]) {
    let len = into.len().min(from.len());
    let (dst_chunks, dst_tail) = into[..len].as_chunks_mut::<64>();
    let (src_chunks, src_tail) = from[..len].as_chunks::<64>();
    for (dst, src) in dst_chunks.iter_mut().zip(src_chunks) {
        *dst = (Simd::from_array(*dst) | Simd::from_array(*src)).to_array();
    }
    for (dst, &src) in dst_tail.iter_mut().zip(src_tail) {
        *dst |= src;
    }
}

struct CountFlags<'a>(&'a [u8]);

impl SimdTask for CountFlags<'_> {
    type Output = usize;

    #[inline(always)]
    fn run<I: IsaSimd>(self, simd: I) -> usize {
        count_flags(simd, self.0)
    }
}

struct OrFlags<'a>(&'a mut [u8], &'a [u8]);

impl SimdTask for OrFlags<'_> {
    type Output = ();

    #[inline(always)]
    fn run<I: IsaSimd>(self, simd: I) {
        or_flags(simd, self.0, self.1);
    }
}

impl<S: Slot> Set<S> {
    pub const EMPTY: Self = Self { count: 0, table: Block::NONE };

    /// A set whose distinct elements were already counted by partitioned distinct merging.
    #[inline(always)]
    pub const fn of_counted(count: usize) -> Self {
        Self { count: COUNTED | count, table: Block::NONE }
    }

    /// Whether this set stores a pre-counted distinct tally with no heap allocation.
    #[inline(always)]
    pub const fn is_counted(self) -> bool {
        (self.count & (BYTES | UNION | COUNTED)) == COUNTED
    }

    /// The count stored in a [`Set::of_counted`] set.
    #[inline(always)]
    pub const fn counted_value(self) -> usize {
        self.count & !COUNTED
    }

    /// The set that stands for `union`.
    pub fn of_union(union: NonNull<Union<S>>) -> Self {
        Self {
            count: UNION,
            table: Block::of_word(union.as_ptr() as u64),
        }
    }

    /// The union that the set stands for. Only merges make such a set.
    #[inline(always)]
    pub fn union(self) -> Option<NonNull<Union<S>>> {
        match self.count {
            UNION => NonNull::new(self.table.values() as *mut Union<S>),
            _ => None,
        }
    }

    /// The number of elements of a set that is no union.
    pub fn elements(self) -> usize {
        if self.is_counted() {
            return self.counted_value();
        }
        match self.has_bytes() {
            false => self.count,
            // the byte of no number is always set
            true if self.count == UNCOUNTED => {
                let mut total = 0usize;
                for part in self.flags().chunks(255 * 64) {
                    let (vectors, tail) = part.as_chunks::<64>();
                    let mut acc = Simd::<u8, 64>::splat(0);
                    for chunk in vectors {
                        acc += Simd::from_array(*chunk);
                    }
                    total += acc.cast::<u16>().reduce_sum() as usize;
                    for &flag in tail {
                        total += flag as usize;
                    }
                }
                total - 1
            }
            true => self.count - BYTES,
        }
    }

    /// [`Set::elements`] compiled for `tier`.
    pub fn elements_with(self, tier: Tier) -> usize {
        if self.is_counted() {
            return self.counted_value();
        }
        match self.has_bytes() {
            false => self.count,
            true if self.count == UNCOUNTED => dispatch(tier, CountFlags(self.flags())) - 1,
            true => self.count - BYTES,
        }
    }

    /// Visits every distinct element currently stored in a non-union, non-counted set.
    pub fn for_each_element(
        self,
        mut visit: impl FnMut(S) -> KernelResult<()>,
    ) -> KernelResult<()> {
        debug_assert!(self.union().is_none() && !self.is_counted());
        if self.count == 0 {
            return Ok(());
        }
        if let Some(only) = self.single() {
            return visit(only);
        }
        if self.has_bytes() {
            for number in self.numbers() {
                visit(number)?;
            }
            return Ok(());
        }
        for &slot in self.iter() {
            visit(slot)?;
        }
        Ok(())
    }

    /// Whether the set has a byte for each number in place of a table.
    #[inline(always)]
    pub fn has_bytes(self) -> bool {
        S::IS_NUMBERED && self.count >= BYTES
    }

    #[inline(always)]
    pub fn bytes(self) -> Block<u8> {
        Block::of_word(self.table.word())
    }

    /// The bytes of a set that has them.
    fn flags<'a>(self) -> &'a mut [u8] {
        let bytes = self.bytes();
        // SAFETY: all of them are written, and the owner of the set is the only one to
        // change them.
        unsafe { std::slice::from_raw_parts_mut(bytes.values(), bytes.capacity()) }
    }

    /// The elements of a set with bytes.
    fn numbers(self) -> impl Iterator<Item = S> {
        let places = self.flags().iter().enumerate().skip(1);
        places
            .filter(|(_, &flag)| flag != 0)
            .map(|(place, _)| S::of_place(place))
    }

    /// The bytes of a set with an element at `place`, unless they take more memory than a
    /// table of `capacity` slots.
    fn bytes_up_to(place: usize, capacity: usize) -> Option<usize> {
        let most = capacity.saturating_mul(size_of::<S>()).min(MAX_BYTES);
        let bytes = (place < most).then(|| (place + 1).next_power_of_two().max(MIN_BYTES));
        bytes.filter(|&bytes| bytes <= most)
    }

    /// The bytes of a SYMBOL set with an element at `place` when eager byte arrays fit the
    /// per-group, per-heap, and query memory budgets.
    fn eager_bytes(place: usize, old_bytes: usize, heap: &Heap) -> Option<usize> {
        if place >= EAGER_SYMBOL_MAX_BYTES {
            return None;
        }
        let needed = (place + 1).next_power_of_two().max(MIN_BYTES);
        let extra = needed.saturating_sub(old_bytes);
        let fits = needed <= EAGER_SYMBOL_MAX_BYTES
            && heap.allocated().saturating_add(extra) <= EAGER_HEAP_BUDGET
            && extra <= heap.allocator().free_share(8);
        fits.then_some(needed)
    }

    /// Grows an existing byte-array set in place to `new_bytes` (zeroing only the new tail).
    #[cold]
    #[inline(never)]
    fn grow_bytes(&mut self, new_bytes: usize, heap: &mut Heap) -> KernelResult<()> {
        let old = self.bytes();
        let old_cap = old.capacity();
        debug_assert!(new_bytes > old_cap && new_bytes.is_power_of_two());
        let grown = old.with_room(new_bytes, heap)?;
        // SAFETY: `grown` has `new_bytes` bytes with `0..old_cap` preserved.
        unsafe {
            grown
                .values()
                .add(old_cap)
                .write_bytes(0, new_bytes - old_cap)
        };
        self.table = Block::of_word(grown.word());
        Ok(())
    }

    /// A set with bytes for the `count` numbers `elements`.
    fn of_numbers(
        elements: impl Iterator<Item = S>,
        count: usize,
        bytes: usize,
        heap: &mut Heap,
    ) -> KernelResult<Self> {
        let block = Block::<u8>::allocate(bytes, heap)?;
        // SAFETY: the block has as many bytes.
        unsafe { block.values().write_bytes(0, bytes) };
        let set = Self {
            count: BYTES + count,
            table: Block::of_word(block.word()),
        };
        let flags = set.flags();
        for place in std::iter::once(0).chain(elements.map(|element| element.place())) {
            if let Some(flag) = flags.get_mut(place) {
                *flag = 1;
            }
        }
        Ok(set)
    }

    /// Sets the byte of `element` in a set that has bytes. Returns whether the set did not
    /// have the element, or `None` when there is no byte for it.
    #[inline(always)]
    fn mark(&mut self, element: &S) -> Option<bool> {
        let bytes = self.bytes();
        if !element.is_below(bytes.capacity()) {
            return None;
        }
        // SAFETY: the set has a byte at the place.
        let flag = unsafe { &mut *bytes.values().add(element.place()) };
        let is_new = *flag == 0;
        if is_new {
            *flag = 1;
            if self.count != UNCOUNTED {
                self.count += 1;
            }
        }
        Some(is_new)
    }

    /// Adds an element for which a set with bytes has none.
    #[cold]
    #[inline(never)]
    fn add_outside<const IS_SYMBOL: bool>(
        &mut self,
        element: &S,
        heap: &mut Heap,
    ) -> KernelResult<bool> {
        let (bytes, count) = (self.bytes(), self.elements());
        let mut capacity = S::grown(0);
        while count + 1 >= S::limit(capacity) {
            capacity = S::grown(capacity);
        }
        if let Some(new_bytes) = Self::bytes_up_to(element.place(), capacity) {
            self.grow_bytes(new_bytes, heap)?;
            let _ = self.mark(element);
            return Ok(true);
        }
        if IS_SYMBOL {
            let limit = count.saturating_add(1).saturating_mul(4_096).max(2_048);
            if let Some(new_bytes) =
                Self::eager_bytes(element.place(), bytes.capacity(), heap).filter(|&b| b <= limit)
            {
                match self.grow_bytes(new_bytes, heap) {
                    Ok(()) => {
                        let _ = self.mark(element);
                        return Ok(true);
                    }
                    Err(err) if err.is_out_of_memory() => {}
                    Err(err) => return Err(err),
                }
            }
        }
        if S::FITS && count == 0 {
            *self = Self { count: 1, table: Block::of_word(element.word()) };
            bytes.free(heap);
            return Ok(true);
        }
        let numbers = self.numbers();
        let seed = heap.hash_seed();
        let mut set = Self::EMPTY.with_room(count + 1, heap)?;
        for number in numbers {
            // SAFETY: the set has a table with room for all distinct numbers.
            unsafe { *set.find_free(number.hash_seeded(seed)) = number };
        }
        // SAFETY: `element` lies outside `self.bytes()`, so it is distinct from `numbers`.
        unsafe { *set.find_free(element.hash_seeded(seed)) = *element };
        set.count = count + 1;
        *self = set;
        bytes.free(heap);
        Ok(true)
    }

    /// The element of a set that has no table for it.
    #[inline(always)]
    fn single(self) -> Option<S> {
        (S::FITS && self.count == 1).then(|| S::of_word(self.table.word()))
    }

    /// The slots of the table.
    pub fn slots<'a>(self) -> &'a [S] {
        if self.single().is_some() {
            return &[];
        }
        match self.table.capacity() {
            0 => &[],
            // SAFETY: a table has as many slots, all written; nobody changes it while
            // a caller goes through it.
            capacity => unsafe { std::slice::from_raw_parts(self.table.values(), capacity) },
        }
    }

    /// The elements that the table has, in the order of the slots.
    pub fn iter<'a>(self) -> impl Iterator<Item = &'a S> {
        self.slots().iter().filter(|slot| !slot.is_free())
    }

    /// Calls `f` with the elements that the table has, up to [`AHEAD`] at a time in the order
    /// of the slots, and their seeded hashes.
    #[inline(always)]
    fn each_batch(
        self,
        seed: u64,
        mut f: impl FnMut(&[S], &[u64]) -> KernelResult<()>,
    ) -> KernelResult<()> {
        let mut elements = [S::FREE; AHEAD];
        let mut hashes = [0; AHEAD];
        for slots in self.slots().chunks(AHEAD) {
            let count = pack(slots, &mut elements, |slot| !slot.is_free());
            S::hash_all_seeded(&elements[..count], seed, &mut hashes);
            f(&elements[..count], &hashes[..count])?;
        }
        Ok(())
    }

    /// The first slot of the bucket where the search for `hash` begins, or no slot at all for
    /// a set without a table.
    #[inline(always)]
    pub fn bucket(self, hash: u64) -> *mut S {
        // a table has a power of two of buckets
        let mask = self.table.capacity().wrapping_sub(S::BUCKET);
        self.table.values().wrapping_add(hash as usize & mask)
    }

    /// Whether the table has no room for `added` more elements.
    #[inline(always)]
    pub fn is_full(self, added: usize) -> bool {
        self.count + added >= S::limit(self.table.capacity())
    }

    /// This set with room for `added` more elements. It has a table, unless it is empty.
    #[inline(always)]
    pub fn with_room(self, added: usize, heap: &mut Heap) -> KernelResult<Self> {
        self.with_room_as::<false>(added, heap)
    }

    #[inline(always)]
    fn with_room_as<const IS_SYMBOL: bool>(
        self,
        added: usize,
        heap: &mut Heap,
    ) -> KernelResult<Self> {
        match self.is_full(added) {
            true => self.grow::<IS_SYMBOL>(added, heap),
            false => Ok(self),
        }
    }

    /// The slots of the table that takes the place of this one for `added` more elements.
    pub fn grown_for(self, added: usize) -> usize {
        let mut capacity = S::grown(self.table.capacity());
        while self.count + added >= S::limit(capacity) {
            capacity *= 2;
        }
        capacity
    }

    #[cold]
    #[inline(never)]
    fn grow<const IS_SYMBOL: bool>(self, added: usize, heap: &mut Heap) -> KernelResult<Self> {
        let capacity = self.grown_for(added);
        if S::IS_NUMBERED && self.count > 0 {
            let max_place = self
                .iter()
                .map(|element| element.place())
                .max()
                .unwrap_or(0);
            if let Some(bytes) = Self::bytes_up_to(max_place, capacity) {
                let new = Self::of_numbers(self.iter().copied(), self.count, bytes, heap)?;
                self.table.free(heap);
                return Ok(new);
            }
            if IS_SYMBOL {
                let limit = self.count.saturating_mul(4_096).max(2_048);
                if let Some(bytes) = Self::eager_bytes(max_place, 0, heap).filter(|&b| b <= limit) {
                    match Self::of_numbers(self.iter().copied(), self.count, bytes, heap) {
                        Ok(new) => {
                            self.table.free(heap);
                            return Ok(new);
                        }
                        Err(err) if err.is_out_of_memory() => {}
                        Err(err) => return Err(err),
                    }
                }
            }
        }
        let table = Block::<S>::allocate(capacity, heap)?;
        for index in 0..table.capacity() {
            // SAFETY: the table has as many slots.
            unsafe { table.values().add(index).write(S::FREE) };
        }
        let new = Self { count: self.count, table };
        let seed = heap.hash_seed();
        self.each_batch(seed, |elements, hashes| {
            for (element, &hash) in elements.iter().zip(hashes) {
                // SAFETY: the set has room for its distinct elements, and `find_free` returns a
                // slot of it.
                unsafe { *new.find_free(hash) = *element };
            }
            Ok(())
        })?;
        self.table.free(heap);
        Ok(new)
    }

    /// The first free slot from `hash` on. The set has a table with a free slot.
    #[inline(always)]
    pub fn find_free(self, hash: u64) -> *mut S {
        let mask = self.table.capacity().wrapping_sub(1);
        let mut index = hash as usize & mask & !(S::BUCKET - 1);
        loop {
            // SAFETY: the mask keeps the index in the table.
            let slot = unsafe { self.table.values().add(index) };
            // SAFETY: every slot of a table is written.
            if unsafe { &*slot }.is_free() {
                return slot;
            }
            index = (index + 1) & mask;
        }
    }

    /// The slot of `element`, whose hash is `hash`, or the free slot it goes to. The set
    /// has a table with a free slot.
    #[inline(always)]
    pub fn find(self, element: &S, hash: u64) -> *mut S {
        if S::BUCKET > 1 && SEEKS_BUCKETS {
            return self.find_in_buckets(element, hash);
        }
        let mask = self.table.capacity().wrapping_sub(1);
        let mut index = hash as usize & mask & !(S::BUCKET - 1);
        loop {
            // SAFETY: the mask keeps the index in the table.
            let slot = unsafe { self.table.values().add(index) };
            // SAFETY: every slot of a table is written.
            let held = unsafe { &*slot };
            if held.is_free() || held.is_same(element) {
                return slot;
            }
            index = (index + 1) & mask;
        }
    }

    /// [`Set::find`], a bucket at a time. Elements go to the first free slot from the start of
    /// a bucket on, so the free slots of a bucket are its last ones.
    #[inline(always)]
    pub(super) fn find_in_buckets(self, element: &S, hash: u64) -> *mut S {
        let mask = self.table.capacity().wrapping_sub(S::BUCKET);
        let mut from = hash as usize & mask;
        loop {
            // SAFETY: the mask keeps the bucket in the table, whose slots are all written.
            let bucket =
                unsafe { std::slice::from_raw_parts_mut(self.table.values().add(from), S::BUCKET) };
            if let Some(index) = element.first_in(bucket) {
                return bucket.as_mut_ptr().wrapping_add(index);
            }
            from = (from + S::BUCKET) & mask;
        }
    }

    /// Adds `element`, which is none for a row without a value, and returns whether the
    /// set did not have it. `IS_OWN` tells that it is already as a set keeps it.
    #[inline(always)]
    pub fn add<const IS_OWN: bool>(
        &mut self,
        element: &S,
        hash: u64,
        heap: &mut Heap,
    ) -> KernelResult<bool> {
        self.add_with::<IS_OWN, false>(element, hash, heap)
    }

    #[inline(always)]
    fn add_with<const IS_OWN: bool, const IS_SYMBOL: bool>(
        &mut self,
        element: &S,
        hash: u64,
        heap: &mut Heap,
    ) -> KernelResult<bool> {
        if element.is_free() {
            return Ok(false);
        }
        if S::FITS && self.count < 2 {
            return self.add_second(element, hash, heap);
        }
        if self.has_bytes() {
            return match self.mark(element) {
                Some(is_new) => Ok(is_new),
                None => self.add_outside::<IS_SYMBOL>(element, heap),
            };
        }
        if self.table.capacity() == 0 {
            *self = self.with_room(1, heap)?;
        }
        // SAFETY: `find` returns a slot of the set, which has a table with a free slot.
        let slot = unsafe { &mut *self.find(element, hash) };
        if !slot.is_free() {
            slot.combine(element);
            return Ok(false);
        }
        *slot = if IS_OWN { *element } else { element.own(heap)? };
        self.count += 1;
        *self = self.with_room_as::<IS_SYMBOL>(0, heap)?;
        Ok(true)
    }

    /// [`Set::add`] to a set of no element or of one that has no table.
    #[inline(always)]
    fn add_second(&mut self, element: &S, hash: u64, heap: &mut Heap) -> KernelResult<bool> {
        let Some(first) = self.single() else {
            *self = Self { count: 1, table: Block::of_word(element.word()) };
            return Ok(true);
        };
        if first.is_same(element) {
            return Ok(false);
        }
        if S::IS_NUMBERED {
            let largest = first.place().max(element.place());
            if let Some(bytes) = Self::bytes_up_to(largest, S::grown(0)) {
                *self = Self::of_numbers([first, *element].into_iter(), 2, bytes, heap)?;
                return Ok(true);
            }
        }
        let seed = heap.hash_seed();
        let mut set = Self::EMPTY.with_room(2, heap)?;
        for (element, hash) in [(&first, first.hash_seeded(seed)), (element, hash)] {
            // SAFETY: the set has a table with room for both.
            unsafe { *set.find(element, hash) = *element };
        }
        set.count = 2;
        *self = set;
        Ok(true)
    }

    /// Adds the elements of `other`.
    pub fn merge(self, other: Self, heap: &mut Heap) -> KernelResult<Self> {
        self.merge_with(other, Tier::detect(), heap)
    }

    /// Prepares an incremental bounded merge of `self` and `other`. Returns `Ok(Ok(merged))`
    /// when the merge completed immediately (bytes set, empty, or single element), or
    /// `Ok(Err(step))` whose [`SetMergeStep::advance`] grows (if needed) and merges in bounded
    /// slot chunks so cancellation stays responsive even on multi-million-element sets.
    pub fn prepare_merge_step(
        self,
        other: Self,
        heap: &mut Heap,
    ) -> KernelResult<Result<Self, SetMergeStep<S>>> {
        if self.is_counted() || other.is_counted() {
            return Ok(Ok(self.merge_counted(other)?));
        }
        if self.has_bytes() || other.has_bytes() {
            return Ok(Ok(self.merge_with(other, Tier::detect(), heap)?));
        }
        let (mut into, less) = match self.count < other.count {
            true => (other, self),
            false => (self, other),
        };
        if less.count == 0 {
            return Ok(Ok(into));
        }
        if let Some(element) = less.single() {
            if into.single().is_some() || !into.is_full(1) {
                into.add::<true>(&element, element.hash_seeded(heap.hash_seed()), heap)?;
                return Ok(Ok(into));
            }
        }
        let phase = if into.is_full(less.count) {
            let capacity = into.grown_for(less.count);
            let new_table = Block::<S>::allocate(capacity, heap)?;
            SetMergePhase::InitTable { old_into: into, new_table, init_idx: 0 }
        } else {
            SetMergePhase::MergeLess { into, slot_offset: 0 }
        };
        Ok(Err(SetMergeStep { less, phase }))
    }

    /// Merges elements from `self.slots()[from..(from + max_slots).min(len)]` into `into`
    /// and returns the next slot offset.
    pub fn merge_slots_step(
        self,
        into: &mut Self,
        from: usize,
        max_slots: usize,
        heap: &mut Heap,
    ) -> KernelResult<usize> {
        let slots = self.slots();
        let end = from.saturating_add(max_slots).min(slots.len());
        let seed = heap.hash_seed();
        let mut elements = [S::FREE; AHEAD];
        let mut hashes = [0; AHEAD];
        for chunk in slots[from..end].chunks(AHEAD) {
            let count = pack(chunk, &mut elements, |slot| !slot.is_free());
            S::hash_all_seeded(&elements[..count], seed, &mut hashes);
            for &hash in &hashes[..count] {
                prefetch_read(into.bucket(hash));
            }
            for (element, &hash) in elements[..count].iter().zip(&hashes[..count]) {
                into.add::<true>(element, hash, heap)?;
            }
        }
        Ok(end)
    }

    #[inline(always)]
    fn merge_counted(self, other: Self) -> KernelResult<Self> {
        match (self.is_counted(), other.is_counted()) {
            (true, true) => Ok(Self::of_counted(
                self.counted_value() + other.counted_value(),
            )),
            (true, false) if other.count == 0 => Ok(self),
            (false, true) if self.count == 0 => Ok(other),
            (true, false) | (false, true) => Err(KernelError::invalid(
                "cannot merge pre-counted distinct set with non-empty set",
            )),
            (false, false) => unreachable!(),
        }
    }

    /// Adds the elements of `other`, using `tier` for SIMD merges of byte arrays.
    pub fn merge_with(self, other: Self, tier: Tier, heap: &mut Heap) -> KernelResult<Self> {
        if self.is_counted() || other.is_counted() {
            return self.merge_counted(other);
        }
        if self.has_bytes() || other.has_bytes() {
            return self.merge_numbers(other, tier, heap);
        }
        if heap.reown_on_merge {
            return self.merge_reowning(other, tier, heap);
        }
        let (mut into, less) = match self.count < other.count {
            true => (other, self),
            false => (self, other),
        };
        let seed = heap.hash_seed();
        if let Some(element) = less.single() {
            into.add::<true>(&element, element.hash_seeded(seed), heap)?;
            return Ok(into);
        }
        // the slots of `less` come in the order of their hashes, which would pile up in
        // the first slots of a table that is to grow
        if less.count > 0 {
            into = into.with_room(less.count, heap)?;
        }
        less.each_batch(seed, |elements, hashes| {
            for &hash in hashes {
                prefetch_read(into.bucket(hash));
            }
            for (element, &hash) in elements.iter().zip(hashes) {
                into.add::<true>(element, hash, heap)?;
            }
            Ok(())
        })?;
        less.table.free(heap);
        Ok(into)
    }

    /// Inserts `element` directly into an existing hash table that already has free slots,
    /// bypassing `S::FITS` single-element packing and byte-array dispatch.
    #[inline(always)]
    fn insert_in_table<const IS_OWN: bool>(
        &mut self,
        element: &S,
        hash: u64,
        heap: &mut Heap,
    ) -> KernelResult<()> {
        debug_assert!(!self.has_bytes() && self.table.capacity() > 0);
        // SAFETY: caller ensured `self` has a hash table with at least one free slot.
        let slot = unsafe { &mut *self.find(element, hash) };
        if !slot.is_free() {
            slot.combine(element);
            return Ok(());
        }
        *slot = if IS_OWN { *element } else { element.own(heap)? };
        self.count += 1;
        Ok(())
    }

    /// Merges `other` into `self` while ensuring every retained block and variable-length element
    /// is owned by `heap`, so the caller can drop `other`'s heap immediately afterwards.
    fn merge_reowning(self, other: Self, tier: Tier, heap: &mut Heap) -> KernelResult<Self> {
        if other.count == 0 {
            return Ok(self);
        }
        let seed = heap.hash_seed();
        let mut into = self;
        if let Some(element) = other.single() {
            into.add::<false>(&element, element.hash_seeded(seed), heap)?;
            return Ok(into);
        }
        if let Some(first) = into.single() {
            let mut set = Self::EMPTY.with_room(1 + other.count, heap)?;
            // SAFETY: `set` is a brand-new empty table with room for `1 + other.count` elements.
            unsafe { *set.find_free(first.hash_seeded(seed)) = first };
            set.count = 1;
            into = set;
        } else {
            into = into.with_room(other.count, heap)?;
            if into.has_bytes() {
                return into.merge_numbers_reowning(other, tier, heap);
            }
        }
        other.each_batch(seed, |elements, hashes| {
            for &hash in hashes {
                prefetch_read(into.bucket(hash));
            }
            for (element, &hash) in elements.iter().zip(hashes) {
                into.insert_in_table::<false>(element, hash, heap)?;
            }
            Ok(())
        })?;
        other.table.free(heap);
        Ok(into)
    }

    /// [`Set::merge`] when one of the sets has bytes.
    fn merge_numbers(self, other: Self, tier: Tier, heap: &mut Heap) -> KernelResult<Self> {
        if heap.reown_on_merge {
            return self.merge_numbers_reowning(other, tier, heap);
        }
        let is_into =
            self.has_bytes() && (!other.has_bytes() || other.bytes().size() <= self.bytes().size());
        let (mut into, from) = if is_into {
            (self, other)
        } else {
            (other, self)
        };
        if from.has_bytes() {
            dispatch(tier, OrFlags(into.flags(), from.flags()));
            into.count = UNCOUNTED;
            from.bytes().free(heap);
            return Ok(into);
        }
        let seed = heap.hash_seed();
        if from.count < 2 {
            if let Some(element) = from.single() {
                into.add::<true>(&element, element.hash_seeded(seed), heap)?;
            }
            return Ok(into);
        }
        if from.iter().all(|element| into.mark(element).is_some()) {
            from.table.free(heap);
            return Ok(into);
        }
        // the table has a larger number, so whatever it becomes has a place for the others
        let mut result = from.with_room(into.elements(), heap)?;
        for number in into.numbers() {
            result.add::<true>(&number, number.hash_seeded(seed), heap)?;
        }
        into.bytes().free(heap);
        Ok(result)
    }

    /// [`Set::merge_numbers`] keeping all surviving memory inside `heap`.
    fn merge_numbers_reowning(
        self,
        other: Self,
        tier: Tier,
        heap: &mut Heap,
    ) -> KernelResult<Self> {
        match (self.has_bytes(), other.has_bytes()) {
            (true, true) => {
                let mut into = self;
                if other.bytes().size() > into.bytes().size() {
                    let old_size = into.bytes().size();
                    let new_size = other.bytes().size();
                    let new_bytes = Block::<u8>::allocate(new_size, heap)?;
                    // SAFETY: `new_bytes` has `new_size >= old_size` bytes.
                    unsafe {
                        std::ptr::copy_nonoverlapping(
                            into.bytes().values(),
                            new_bytes.values(),
                            old_size,
                        );
                        new_bytes
                            .values()
                            .add(old_size)
                            .write_bytes(0, new_size - old_size);
                    }
                    into.bytes().free(heap);
                    into = Self {
                        count: UNCOUNTED,
                        table: Block::of_word(new_bytes.word()),
                    };
                }
                dispatch(tier, OrFlags(into.flags(), other.flags()));
                into.count = UNCOUNTED;
                other.bytes().free(heap);
                Ok(into)
            }
            (true, false) => {
                let seed = heap.hash_seed();
                let mut into = self;
                if other.count < 2 {
                    if let Some(element) = other.single() {
                        into.add::<false>(&element, element.hash_seeded(seed), heap)?;
                    }
                    return Ok(into);
                }
                if other.iter().all(|element| into.mark(element).is_some()) {
                    other.table.free(heap);
                    return Ok(into);
                }
                let mut result = Self::EMPTY.with_room(into.elements() + other.count, heap)?;
                for number in into.numbers() {
                    result.insert_in_table::<true>(&number, number.hash_seeded(seed), heap)?;
                }
                for element in other.iter() {
                    result.insert_in_table::<false>(element, element.hash_seeded(seed), heap)?;
                }
                into.bytes().free(heap);
                other.table.free(heap);
                Ok(result)
            }
            (false, true) => {
                let seed = heap.hash_seed();
                let size = other.bytes().size();
                let copied = Block::<u8>::allocate(size, heap)?;
                // SAFETY: `copied` has `size` bytes matching `other.bytes()`.
                unsafe {
                    std::ptr::copy_nonoverlapping(other.bytes().values(), copied.values(), size);
                }
                let mut into = Self {
                    count: other.count,
                    table: Block::of_word(copied.word()),
                };
                other.bytes().free(heap);
                if self.count < 2 {
                    if let Some(element) = self.single() {
                        into.add::<true>(&element, element.hash_seeded(seed), heap)?;
                    }
                    return Ok(into);
                }
                if self.iter().all(|element| into.mark(element).is_some()) {
                    self.table.free(heap);
                    return Ok(into);
                }
                let mut result = Self::EMPTY.with_room(self.count + into.elements(), heap)?;
                for element in self.iter() {
                    result.insert_in_table::<true>(element, element.hash_seeded(seed), heap)?;
                }
                for number in into.numbers() {
                    result.insert_in_table::<true>(&number, number.hash_seeded(seed), heap)?;
                }
                self.table.free(heap);
                into.bytes().free(heap);
                Ok(result)
            }
            (false, false) => self.merge_reowning(other, tier, heap),
        }
    }
}

/// Phase of a resumable [`SetMergeStep`].
enum SetMergePhase<S> {
    InitTable {
        old_into: Set<S>,
        new_table: Block<S>,
        init_idx: usize,
    },
    RehashOld {
        old_into: Set<S>,
        new_into: Set<S>,
        rehash_idx: usize,
    },
    MergeLess {
        into: Set<S>,
        slot_offset: usize,
    },
}

/// Resumable state for growing and merging two large [`Set`] tables in bounded slot chunks so
/// cancellation checks run every few milliseconds without losing progress.
pub struct SetMergeStep<S> {
    less: Set<S>,
    phase: SetMergePhase<S>,
}

impl<S: Slot> SetMergeStep<S> {
    /// Advances the merge by up to `max_slots` slots. Returns `Ok(Some(merged))` once complete.
    pub fn advance(&mut self, max_slots: usize, heap: &mut Heap) -> KernelResult<Option<Set<S>>> {
        match &mut self.phase {
            SetMergePhase::InitTable { old_into, new_table, init_idx } => {
                let cap = new_table.capacity();
                let end = init_idx
                    .saturating_add(max_slots.saturating_mul(4))
                    .min(cap);
                for index in *init_idx..end {
                    // SAFETY: `index < new_table.capacity()`.
                    unsafe { new_table.values().add(index).write(S::FREE) };
                }
                *init_idx = end;
                if *init_idx >= cap {
                    let old_into = *old_into;
                    let new_into = Set { count: old_into.count, table: *new_table };
                    self.phase = SetMergePhase::RehashOld { old_into, new_into, rehash_idx: 0 };
                }
                Ok(None)
            }
            SetMergePhase::RehashOld { old_into, new_into, rehash_idx } => {
                debug_assert!(old_into.single().is_none());
                let slots = old_into.slots();
                let end = rehash_idx.saturating_add(max_slots).min(slots.len());
                let seed = heap.hash_seed();
                let mut elements = [S::FREE; AHEAD];
                let mut hashes = [0; AHEAD];
                for chunk in slots[*rehash_idx..end].chunks(AHEAD) {
                    let count = pack(chunk, &mut elements, |slot| !slot.is_free());
                    S::hash_all_seeded(&elements[..count], seed, &mut hashes);
                    for &hash in &hashes[..count] {
                        prefetch_read(new_into.bucket(hash));
                    }
                    for (element, &hash) in elements[..count].iter().zip(&hashes[..count]) {
                        // SAFETY: `new_into` was sized with `grown_for(less.count)`, so it has free
                        // slots for every element in `old_into`.
                        unsafe { *new_into.find_free(hash) = *element };
                    }
                }
                *rehash_idx = end;
                if *rehash_idx >= slots.len() {
                    old_into.table.free(heap);
                    let into = *new_into;
                    self.phase = SetMergePhase::MergeLess { into, slot_offset: 0 };
                }
                Ok(None)
            }
            SetMergePhase::MergeLess { into, slot_offset } => {
                if let Some(element) = self.less.single() {
                    into.add::<true>(&element, element.hash_seeded(heap.hash_seed()), heap)?;
                    return Ok(Some(*into));
                }
                *slot_offset = self
                    .less
                    .merge_slots_step(into, *slot_offset, max_slots, heap)?;
                if *slot_offset >= self.less.slots().len() {
                    self.less.table.free(heap);
                    Ok(Some(*into))
                } else {
                    Ok(None)
                }
            }
        }
    }
}

/// The bytes of a table, or of the blocks of a heap, that the caches near a core hold.
pub const NEAR_BYTES: usize = 1 << 22;

/// The rows whose blocks load at the same time.
pub const AHEAD: usize = 32;

/// The most slots of a bucket.
const MAX_BUCKET: usize = 4;

/// Copies those of up to [`AHEAD`] `slots` that `is_kept` tells to the front of `into`, without
/// a branch that depends on them. Returns how many they are, at most [`AHEAD`].
#[inline(always)]
pub fn pack<S: Slot>(slots: &[S], into: &mut [S; AHEAD], is_kept: impl Fn(&S) -> bool) -> usize {
    let mut count = 0;
    let mut add = |slot: &S| {
        // SAFETY: fewer slots than `into` has came before this one.
        unsafe { *into.get_unchecked_mut(count) = *slot };
        count += is_kept(slot) as usize;
    };
    // 4 instructions a slot in eights, which have no loop, instead of 9
    let (eights, rest) = slots[..slots.len().min(AHEAD)].as_chunks::<8>();
    eights.iter().flatten().for_each(&mut add);
    rest.iter().for_each(add);
    count
}

/// Calls `add` with the state of each row and the element that `element_of` makes of the
/// row, unless it has none.
///
/// Where the states or the blocks of the heap are not in the caches, it goes through the
/// rows in small batches: it loads the states of a batch at once, and then what
/// `prefetch` hints at.
#[inline(always)]
pub fn each_element<T: Copy>(
    states: States,
    sel: Sel,
    heap: &mut Heap,
    element_of: impl Fn(usize) -> KernelResult<Option<T>>,
    prefetch: impl Fn(State, &T),
    mut add: impl FnMut(State, &T, &mut Heap) -> KernelResult<()>,
) -> KernelResult<()> {
    states.check(sel.len())?;
    if !states.is_far() && heap.allocated() <= NEAR_BYTES {
        for (index, state) in states.iter().enumerate() {
            if let Some(element) = element_of(sel.row(index))? {
                add(state, &element, heap)?;
            }
        }
        return Ok(());
    }
    let len = sel.len();
    let mut elements = [None; AHEAD];
    let mut from = 0;
    while from < len {
        let to = (from + AHEAD).min(len);
        let batch = || (from..to).filter_map(|index| Some((index, states.get(index)?)));
        batch().for_each(|(_, state)| state.prefetch());
        for ((index, state), element) in batch().zip(&mut elements) {
            *element = element_of(sel.row(index))?;
            if let Some(element) = element {
                prefetch(state, element);
            }
        }
        for ((_, state), element) in batch().zip(&elements) {
            if let Some(element) = element {
                add(state, element, heap)?;
            }
        }
        from = to;
    }
    Ok(())
}

/// Adds the element that `element_of` makes of each row to the [`Set`] that is the state of
/// its group. `IS_OWN` tells that the elements are already as a set keeps them.
///
/// Most rows have an element that their group has already, in the bucket where its search
/// begins. So a batch of rows looks into those buckets first, without a branch that depends
/// on what is there, and only the rows that did not find their element search and add it.
///
/// While everything is in the caches, texts and values with a count go one by one. The CPU
/// then predicts the branches that compare a text from those of its hash, and an element with
/// a count writes to its slot in any case: `mode` of 100 numbers takes 3.7 ns instead of 4.3.
#[inline(always)]
pub fn add_elements<const IS_OWN: bool, S: Slot>(
    groups: impl Groups,
    sel: Sel,
    heap: &mut Heap,
    element_of: impl Fn(usize) -> KernelResult<S>,
) -> KernelResult<()> {
    add_elements_with::<IS_OWN, false, S>(groups, sel, heap, element_of)
}

#[inline(always)]
pub fn add_elements_with<const IS_OWN: bool, const IS_SYMBOL: bool, S: Slot>(
    groups: impl Groups,
    sel: Sel,
    heap: &mut Heap,
    element_of: impl Fn(usize) -> KernelResult<S>,
) -> KernelResult<()> {
    let len = sel.len();
    groups.check(len)?;
    // SAFETY: the rows of the selection are those of the check.
    let state_of = |index: usize| unsafe { groups.state(index) };
    let is_far = groups.is_far();
    let seed = heap.hash_seed();
    if S::ONE_BY_ONE && !is_far && heap.allocated() <= NEAR_BYTES {
        for index in 0..len {
            let element = element_of(sel.row(index))?;
            add_to::<IS_OWN, IS_SYMBOL, S>(
                state_of(index),
                &element,
                element.hash_seeded(seed),
                heap,
            )?;
        }
        return Ok(());
    }
    let has_bytes = |index: usize| state_of(index).read::<Set<S>>().has_bytes();
    // whether most sets have bytes: at first when three of them do, then as in the last batch
    let mut have_bytes =
        S::IS_NUMBERED && len > 0 && has_bytes(0) && has_bytes(len / 2) && has_bytes(len - 1);
    let mut elements = [S::FREE; AHEAD];
    let mut hashes = [0; AHEAD];
    let mut missed = [0u8; AHEAD];
    let mut homes = Homes::new(len);
    for from in (0..len).step_by(AHEAD) {
        let count = (len - from).min(AHEAD);
        let batch = &mut elements[..count];
        match sel {
            Sel::All(_) => {
                for (row, element) in (from..).zip(batch) {
                    *element = element_of(row)?;
                }
            }
            Sel::Rows(rows) => {
                for (&row, element) in rows[from..from + count].iter().zip(batch) {
                    *element = element_of(row as usize)?;
                }
            }
        }
        if is_far {
            groups.prefetch(from..from + count);
        }
        let batch = &elements[..count];
        if have_bytes {
            let misses = mark_all(groups, from, batch, &mut missed, heap);
            for &index in &missed[..misses.min(AHEAD)] {
                let index = index as usize % AHEAD;
                let element = &elements[index];
                add_to::<IS_OWN, IS_SYMBOL, S>(
                    state_of(from + index),
                    element,
                    element.hash_seeded(seed),
                    heap,
                )?;
            }
            have_bytes = misses <= count / 2;
            continue;
        }
        S::hash_all_seeded(batch, seed, &mut hashes);
        let Found { misses, marks } =
            homes.look_up(groups, from, batch, &hashes, &mut missed, heap);
        for &index in &missed[..misses.min(AHEAD)] {
            let index = index as usize % AHEAD;
            let (element, hash) = (&elements[index], hashes[index]);
            add_to::<IS_OWN, IS_SYMBOL, S>(state_of(from + index), element, hash, heap)?;
        }
        have_bytes = marks > count / 2;
    }
    Ok(())
}

/// The buckets where a batch looks for its elements, for the sets that have no table: one
/// for each row with the only element of its set, or one without an element for all.
///
/// So every row compares its element with one bucket, whatever its set is, and does not read
/// the state again.
struct Homes<S>([MaybeUninit<[S; MAX_BUCKET]>; AHEAD]);

impl<S: Slot> Homes<S> {
    /// The buckets for batches of up to `rows` rows.
    #[inline(always)]
    fn new(rows: usize) -> Self {
        let mut homes = [const { MaybeUninit::uninit() }; AHEAD];
        let count = if S::FITS { rows.min(AHEAD) } else { 1 };
        for home in &mut homes[..count] {
            home.write([S::FREE; MAX_BUCKET]);
        }
        Self(homes)
    }

    /// Looks for each of `elements`, up to [`AHEAD`] rows from `from` on, in the bucket where
    /// its search begins, and combines it with the slot that has it. Sets the byte of an
    /// element instead where the set has bytes. The indexes of the elements that are not there
    /// are then in `missed`.
    #[inline(always)]
    fn look_up(
        &mut self,
        groups: impl Groups,
        from: usize,
        elements: &[S],
        hashes: &[u64; AHEAD],
        missed: &mut [u8; AHEAD],
        heap: &Heap,
    ) -> Found {
        let homes = self.0.as_mut_ptr() as *mut [S; MAX_BUCKET];
        let count = elements.len().min(AHEAD);
        let mut buckets = [std::ptr::null_mut::<S>(); AHEAD];
        let mut counts = 0;
        for index in 0..count {
            // SAFETY: the caller checked that there is a state for each row.
            let set: Set<S> = unsafe { groups.state(from + index) }.read();
            counts |= set.count;
            // SAFETY: `new` wrote the bucket of each row, or the one of all.
            let home = unsafe { homes.add(if S::FITS { index } else { 0 }) } as *mut S;
            if S::FITS {
                let only = S::of_word(set.table.word());
                // SAFETY: see above.
                unsafe { *home = select_unpredictable(set.count == 1, only, S::FREE) };
            }
            // the count of a set with bytes is below 0 as a signed number
            let has_table = set.count as isize > S::FITS as isize;
            let bucket = select_unpredictable(has_table, set.bucket(hashes[index]), home);
            prefetch_read(bucket);
            buckets[index] = bucket;
        }
        if S::IS_NUMBERED && counts >= BYTES {
            prefetch_bytes(groups, from, elements, heap);
            // SAFETY: each bucket has `S::BUCKET` slots, and there is a state for each row.
            return unsafe { compare::<true, S>(groups, from, elements, &buckets, missed) };
        }
        // SAFETY: see above.
        unsafe { compare::<false, S>(groups, from, elements, &buckets, missed) }
    }
}

/// What a batch found.
struct Found {
    /// The elements that are not where the batch looked.
    misses: usize,
    /// The rows whose set has bytes.
    marks: usize,
}

/// Compares each of up to [`AHEAD`] `elements` with its bucket, or sets its byte if
/// `HAVE_BYTES` tells that some sets have them.
///
/// # Safety
/// `buckets` has a pointer to `S::BUCKET` slots for each element, and `groups` a state for each
/// row from `from` on.
#[inline(always)]
unsafe fn compare<const HAVE_BYTES: bool, S: Slot>(
    groups: impl Groups,
    from: usize,
    elements: &[S],
    buckets: &[*mut S; AHEAD],
    missed: &mut [u8; AHEAD],
) -> Found {
    let (mut misses, mut marks) = (0, 0);
    for (index, (element, &bucket)) in elements.iter().zip(buckets).enumerate() {
        // SAFETY: the caller checked that there is a state for each row.
        let mark = || mark_in(unsafe { groups.state(from + index) }, element);
        let is_held = match if HAVE_BYTES { mark() } else { None } {
            Some(is_marked) => {
                marks += 1;
                is_marked
            }
            None => {
                // SAFETY: a bucket has as many slots.
                let slots = unsafe { std::slice::from_raw_parts_mut(bucket, S::BUCKET) };
                let is_held = element.is_in(slots);
                if let ([slot], true) = (slots, is_held) {
                    slot.combine(element);
                }
                is_held
            }
        };
        // SAFETY: there are fewer misses than rows before this one.
        unsafe { *missed.get_unchecked_mut(misses) = index as u8 };
        misses += !is_held as usize;
    }
    Found { misses, marks }
}

/// Sets the byte of `element` in the set of `state`. Returns whether there is one for it, or
/// `None` for a set without bytes.
#[inline(always)]
fn mark_in<S: Slot>(state: State, element: &S) -> Option<bool> {
    let mut set: Set<S> = state.read();
    if !set.has_bytes() {
        return None;
    }
    let is_new = set.mark(element);
    if is_new == Some(true) && set.count != UNCOUNTED {
        state.write(set);
    }
    Some(is_new.is_some())
}

/// Loads the bytes of `elements`, up to [`AHEAD`] rows from `from` on, if the blocks of the
/// heap are not in the caches.
#[inline(always)]
fn prefetch_bytes<S: Slot>(groups: impl Groups, from: usize, elements: &[S], heap: &Heap) {
    if heap.allocated() <= NEAR_BYTES {
        return;
    }
    for (index, element) in elements.iter().enumerate() {
        // SAFETY: the caller checked that there is a state for each row.
        let set: Set<S> = unsafe { groups.state(from + index) }.read();
        if set.has_bytes() {
            prefetch_read(set.bytes().values().wrapping_add(element.place()));
        }
    }
}

/// Sets the bytes of `elements`, up to [`AHEAD`] rows from `from` on. Returns how many have
/// none, in a set that is too small for them or that has no bytes, whose indexes are then in
/// `missed`.
#[inline(always)]
fn mark_all<S: Slot>(
    groups: impl Groups,
    from: usize,
    elements: &[S],
    missed: &mut [u8; AHEAD],
    heap: &Heap,
) -> usize {
    prefetch_bytes(groups, from, elements, heap);
    let mut misses = 0;
    for (index, element) in elements.iter().take(AHEAD).enumerate() {
        // SAFETY: the caller checked that there is a state for each row.
        let state = unsafe { groups.state(from + index) };
        if mark_in(state, element) != Some(true) {
            // SAFETY: there are fewer misses than rows before this one.
            unsafe { *missed.get_unchecked_mut(misses) = index as u8 };
            misses += 1;
        }
    }
    misses
}

/// Whether setting bytes directly without tracking exact `count` pays for a byte array of `cap`
/// bytes across `all` rows of a group.
#[inline(always)]
fn prefers_uncounted<S: Slot>(set: Set<S>, all: usize, cap: usize) -> bool {
    set.count == UNCOUNTED
        || all.saturating_mul(COUNTED_BYTES) >= cap
        || set.count.saturating_sub(BYTES).saturating_mul(64) >= cap
}

/// Adds a few rows of one group, of `all` that follow each other, to its set. A set has their
/// elements as they are.
///
/// Most rows have an element of the set. When all of them have the only element or none, they
/// change nothing; when the set has a byte for each, they need no comparison. The new elements
/// stay uncounted if counting them later takes less time than the rows do.
#[inline(always)]
pub fn add_run<T: Copy, S: Slot>(
    state: State,
    rows: &[T],
    all: usize,
    heap: &mut Heap,
    element_of: impl Fn(T) -> S,
) -> KernelResult<()> {
    let mut set: Set<S> = state.read();
    if set.has_bytes() {
        let bytes = set.bytes();
        let cap = bytes.capacity();
        let is_below = |&row: &T| element_of(row).is_below(cap);
        if rows.iter().fold(true, |all, row| all & is_below(row)) {
            if prefers_uncounted(set, all, cap) {
                for &row in rows {
                    // SAFETY: the set has a byte at each of these places.
                    unsafe { *bytes.values().add(element_of(row).place()) = 1 };
                }
                if set.count != UNCOUNTED {
                    set.count = UNCOUNTED;
                    state.write(set);
                }
            } else {
                let mut added = 0usize;
                for &row in rows {
                    // SAFETY: the set has a byte at each of these places.
                    let flag = unsafe { &mut *bytes.values().add(element_of(row).place()) };
                    added += (*flag == 0) as usize;
                    *flag = 1;
                }
                if added > 0 {
                    set.count += added;
                    state.write(set);
                }
            }
            return Ok(());
        }
    } else if S::FITS && set.count < 2 {
        let only = set.single().unwrap_or(S::FREE);
        let is_known = |element: S| element.is_same(&only) | element.is_free();
        if rows
            .iter()
            .fold(true, |all, &row| all & is_known(element_of(row)))
        {
            return Ok(());
        }
    }
    let element_at = |row: usize| Ok(rows.get(row).map_or(S::FREE, |&row| element_of(row)));
    add_elements::<true, S>(state, Sel::All(rows.len()), heap, element_at)
}

/// Fast SIMD unsigned maximum of `i32` values reinterpreted as `u32`.
/// If the maximum is `< cap - 1`, then every value is non-negative, non-NULL, and in-bounds.
#[inline(always)]
fn max_u32(values: &[i32]) -> u32 {
    let (chunks, tail) = values.as_chunks::<16>();
    let mut a = Simd::<u32, 16>::splat(0);
    let mut b = Simd::<u32, 16>::splat(0);
    let (pairs, rem) = chunks.as_chunks::<2>();
    for [c0, c1] in pairs {
        a = a.simd_max(Simd::from_array(*c0).cast::<u32>());
        b = b.simd_max(Simd::from_array(*c1).cast::<u32>());
    }
    a = a.simd_max(b);
    for c in rem {
        a = a.simd_max(Simd::from_array(*c).cast::<u32>());
    }
    let mut m = a.reduce_max();
    for &v in tail {
        m = m.max(v as u32);
    }
    m
}

/// Scans `values` in SIMD for non-negative range, presence of non-negative keys, and presence of
/// negative keys other than `i32::MIN` (NULL).
#[inline(always)]
fn scan_i32_range(values: &[i32]) -> (bool, bool, u32) {
    let mut max_nonneg = Simd::<u32, 16>::splat(0);
    let mut has_nonneg = Mask::<i32, 16>::splat(false);
    let mut has_neg = Mask::<i32, 16>::splat(false);
    let null = Simd::<i32, 16>::splat(i32::MIN);
    let zero = Simd::<i32, 16>::splat(0);
    let (chunks, tail) = values.as_chunks::<16>();
    for chunk in chunks {
        let v = Simd::from_array(*chunk);
        let is_neg = v.simd_lt(zero);
        has_nonneg |= !is_neg;
        has_neg |= is_neg & v.simd_ne(null);
        let nonneg = is_neg.select(zero, v).cast::<u32>();
        max_nonneg = max_nonneg.simd_max(nonneg);
    }
    let mut max_val = max_nonneg.reduce_max();
    let mut any_nonneg = has_nonneg.any();
    let mut any_neg = has_neg.any();
    for &v in tail {
        if v >= 0 {
            any_nonneg = true;
            max_val = max_val.max(v as u32);
        } else if v != i32::MIN {
            any_neg = true;
        }
    }
    (any_nonneg, any_neg, max_val)
}

/// Stores 1 for every value in `values` where `0 <= v < cap - 1` (no NULLs, no negatives).
#[inline(always)]
unsafe fn mark_i32_nonnull(bytes: Block<u8>, values: &[i32]) {
    // SAFETY: caller proved every v satisfies 0 <= v < bytes.capacity() - 1.
    let base = unsafe { bytes.values().add(1) };
    let (quads, tail) = values.as_chunks::<4>();
    for &[a, b, c, d] in quads {
        // SAFETY: as above.
        unsafe {
            *base.add(a as u32 as usize) = 1;
            *base.add(b as u32 as usize) = 1;
            *base.add(c as u32 as usize) = 1;
            *base.add(d as u32 as usize) = 1;
        }
    }
    for &v in tail {
        // SAFETY: as above.
        unsafe { *base.add(v as u32 as usize) = 1 };
    }
}

/// Stores 1 for every value in `values` where every value is either `i32::MIN` (maps to 0)
/// or `0 <= v < cap - 1` (maps to `v + 1`).
#[inline(always)]
unsafe fn mark_i32_nullable(bytes: Block<u8>, values: &[i32]) {
    let base = bytes.values();
    for &v in values {
        let place = if v == i32::MIN {
            0
        } else {
            (v as u32).wrapping_add(1) as usize
        };
        // SAFETY: caller proved place < bytes.capacity().
        unsafe { *base.add(place) = 1 };
    }
}

/// Specialized SIMD-checked direct byte-array fast path for `i32` (`SYMBOL` and `INT`) runs.
/// When `IS_SYMBOL` is true, eagerly upgrades small/medium/sparse symbol sets into a 1-byte
/// direct array within tight per-group, per-heap, and query-memory budgets.
#[inline(always)]
pub fn add_run_i32<const IS_SYMBOL: bool>(
    state: State,
    rows: &[i32],
    all: usize,
    heap: &mut Heap,
) -> KernelResult<()> {
    if rows.is_empty() {
        return Ok(());
    }
    let mut set: Set<i32> = state.read();
    if set.has_bytes() {
        let bytes = set.bytes();
        let cap = bytes.capacity();
        let limit = (cap - 1) as u32;
        if max_u32(rows) < limit {
            if prefers_uncounted(set, all, cap) {
                // SAFETY: `max_u32(rows) < cap - 1` proves every v satisfies `0 <= v < cap - 1`.
                unsafe { mark_i32_nonnull(bytes, rows) };
                if set.count != UNCOUNTED {
                    set.count = UNCOUNTED;
                    state.write(set);
                }
            } else {
                // SAFETY: every v satisfies `0 <= v < cap - 1`.
                let base = unsafe { bytes.values().add(1) };
                let mut added = 0usize;
                for &v in rows {
                    // SAFETY: as above.
                    let flag = unsafe { &mut *base.add(v as u32 as usize) };
                    added += (*flag == 0) as usize;
                    *flag = 1;
                }
                if added > 0 {
                    set.count += added;
                    state.write(set);
                }
            }
            return Ok(());
        }
        let (any_nonneg, any_neg, max_nonneg) = scan_i32_range(rows);
        if !any_nonneg && !any_neg {
            return Ok(());
        }
        if !any_neg {
            let max_place = (max_nonneg as usize).saturating_add(1);
            if max_place < cap || try_grow_i32_bytes::<IS_SYMBOL>(&mut set, max_place, heap)? {
                let bytes = set.bytes();
                let cap = bytes.capacity();
                if prefers_uncounted(set, all, cap) {
                    // SAFETY: `!any_neg` and `max_place < cap` prove every row maps below `cap`.
                    unsafe { mark_i32_nullable(bytes, rows) };
                    set.count = UNCOUNTED;
                } else {
                    let base = bytes.values();
                    let mut added = 0usize;
                    for &v in rows {
                        let place = if v == i32::MIN {
                            0
                        } else {
                            (v as u32).wrapping_add(1) as usize
                        };
                        // SAFETY: as above.
                        let flag = unsafe { &mut *base.add(place) };
                        added += (*flag == 0) as usize;
                        *flag = 1;
                    }
                    set.count += added;
                }
                state.write(set);
                return Ok(());
            }
        }
    } else if IS_SYMBOL
        && all >= EAGER_MIN_ROWS
        && (set.count < 2 || set.table.capacity() <= 64)
        && heap.allocated() < EAGER_HEAP_BUDGET
    {
        let (any_nonneg, any_neg, max_nonneg) = scan_i32_range(rows);
        if !any_nonneg && !any_neg {
            return Ok(());
        }
        if !any_neg {
            let max_place = (max_nonneg as usize).saturating_add(1);
            if try_upgrade_symbol_bytes(&mut set, max_place, heap)? {
                let bytes = set.bytes();
                let cap = bytes.capacity();
                if prefers_uncounted(set, all, cap) {
                    if max_u32(rows) < (cap - 1) as u32 {
                        // SAFETY: every v satisfies `0 <= v < cap - 1`.
                        unsafe { mark_i32_nonnull(bytes, rows) };
                    } else {
                        // SAFETY: `!any_neg` and `max_place < cap`.
                        unsafe { mark_i32_nullable(bytes, rows) };
                    }
                    set.count = UNCOUNTED;
                } else {
                    let base = bytes.values();
                    let mut added = 0usize;
                    for &v in rows {
                        let place = if v == i32::MIN {
                            0
                        } else {
                            (v as u32).wrapping_add(1) as usize
                        };
                        // SAFETY: as above.
                        let flag = unsafe { &mut *base.add(place) };
                        added += (*flag == 0) as usize;
                        *flag = 1;
                    }
                    set.count += added;
                }
                state.write(set);
                return Ok(());
            }
        }
    } else if set.count < 2 {
        let only = set.single().unwrap_or(i32::MIN);
        if rows
            .iter()
            .fold(true, |all, &v| all & ((v == only) | (v == i32::MIN)))
        {
            return Ok(());
        }
    }
    let element_at = |row: usize| Ok(rows.get(row).copied().unwrap_or(i32::MIN));
    add_elements_with::<true, IS_SYMBOL, i32>(state, Sel::All(rows.len()), heap, element_at)
}

/// Grows an existing `i32` byte-array set in place to cover `max_place` if allowed by the
/// standard hash-size rule or (for SYMBOL) the eager byte budget.
#[cold]
#[inline(never)]
fn try_grow_i32_bytes<const IS_SYMBOL: bool>(
    set: &mut Set<i32>,
    max_place: usize,
    heap: &mut Heap,
) -> KernelResult<bool> {
    let old_cap = set.bytes().capacity();
    let count = set.elements();
    let mut capacity = i32::grown(0);
    while count + 1 >= i32::limit(capacity) {
        capacity = i32::grown(capacity);
    }
    if let Some(new_bytes) = Set::<i32>::bytes_up_to(max_place, capacity) {
        set.grow_bytes(new_bytes, heap)?;
        return Ok(true);
    }
    if IS_SYMBOL {
        if let Some(new_bytes) = Set::<i32>::eager_bytes(max_place, old_cap, heap) {
            return match set.grow_bytes(new_bytes, heap) {
                Ok(()) => Ok(true),
                Err(err) if err.is_out_of_memory() => Ok(false),
                Err(err) => Err(err),
            };
        }
    }
    Ok(false)
}

/// Eagerly upgrades a non-byte SYMBOL set (`EMPTY`, `single`, or hash table) to a 1-byte direct
/// array covering `max_place` and all existing elements, if within eager memory budgets.
#[cold]
#[inline(never)]
fn try_upgrade_symbol_bytes(
    set: &mut Set<i32>,
    max_place: usize,
    heap: &mut Heap,
) -> KernelResult<bool> {
    if max_place >= EAGER_SYMBOL_MAX_BYTES || heap.allocated() >= EAGER_HEAP_BUDGET {
        return Ok(false);
    }
    let mut largest = max_place;
    if let Some(only) = set.single() {
        largest = largest.max(only.place());
    } else if set.count > 0 {
        for &elem in set.iter() {
            largest = largest.max(elem.place());
            if largest >= EAGER_SYMBOL_MAX_BYTES {
                return Ok(false);
            }
        }
    }
    let Some(bytes) = Set::<i32>::eager_bytes(largest, 0, heap) else {
        return Ok(false);
    };
    let old_table = if set.single().is_some() {
        Block::NONE
    } else {
        set.table
    };
    let upgraded = if let Some(only) = set.single() {
        Set::of_numbers(std::iter::once(only), 1, bytes, heap)
    } else {
        Set::of_numbers(set.iter().copied(), set.count, bytes, heap)
    };
    match upgraded {
        Ok(new) => {
            *set = new;
            old_table.free(heap);
            Ok(true)
        }
        Err(err) if err.is_out_of_memory() => Ok(false),
        Err(err) => Err(err),
    }
}

/// [`Set::add`] to the set that is `state`.
#[inline(always)]
fn add_to<const IS_OWN: bool, const IS_SYMBOL: bool, S: Slot>(
    state: State,
    element: &S,
    hash: u64,
    heap: &mut Heap,
) -> KernelResult<()> {
    let mut set: Set<S> = state.read();
    if set.add_with::<IS_OWN, IS_SYMBOL>(element, hash, heap)? {
        state.write(set);
    }
    Ok(())
}

/// Merges the sets of each pair of states.
pub fn merge_sets<S: Slot>(into: States, from: SharedStates, heap: &mut Heap) -> KernelResult<()> {
    each_pair(into, from, |into, from| {
        let (set, other): (Set<S>, Set<S>) = (into.read(), from.read());
        into.write(set.merge(other, heap)?);
        Ok(())
    })
}

/// [`merge_sets`] where only the numbers of the elements count, see [`Union`].
pub fn merge_counts<S: Slot>(
    into: States,
    from: SharedStates,
    tier: Tier,
    heap: &mut Heap,
) -> KernelResult<()> {
    each_pair(into, from, |into, from| {
        let (set, other): (Set<S>, Set<S>) = (into.read(), from.read());
        into.write(match Union::of(set, other, heap)? {
            Some(union) => union,
            None => set.merge_with(other, tier, heap)?,
        });
        Ok(())
    })
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::allocator::TestAllocatorState;
    use std::collections::HashSet;

    #[derive(Copy, Clone, Debug, PartialEq, Eq)]
    struct InlineU64(u64);

    impl Slot for InlineU64 {
        const FREE: Self = Self(u64::MAX);
        const FITS: bool = true;

        fn is_free(&self) -> bool {
            self.0 == u64::MAX
        }

        fn hash(&self) -> u64 {
            self.0.wrapping_mul(0x9E37_79B9_7F4A_7C15)
        }

        fn is_same(&self, other: &Self) -> bool {
            self.0 == other.0
        }

        fn word(self) -> u64 {
            self.0
        }

        fn of_word(word: u64) -> Self {
            Self(word)
        }
    }

    #[test]
    fn prepare_merge_step_handles_inline_single_into_single_and_full_table() {
        let tas = TestAllocatorState::new();
        {
            let mut heap = Heap::new(tas.allocator());

            // 1. Single + single (both inline words with non-zero top byte that would decode as
            // bogus capacity if treated as a Block): must merge immediately without RehashOld.
            let mut a = Set::<InlineU64>::EMPTY;
            let mut b = Set::<InlineU64>::EMPTY;
            let seed = heap.hash_seed();
            let elem_a = InlineU64(0x1234_5678_9ABC_DEF0);
            let elem_b = InlineU64(0x0FED_CBA9_8765_4321);
            a.add::<true>(&elem_a, elem_a.hash_seeded(seed), &mut heap)
                .unwrap();
            b.add::<true>(&elem_b, elem_b.hash_seeded(seed), &mut heap)
                .unwrap();
            assert!(a.single().is_some());
            assert!(b.single().is_some());

            let merged = match a.prepare_merge_step(b, &mut heap).unwrap() {
                Ok(set) => set,
                Err(_) => panic!("single + single inline merge must complete immediately"),
            };
            let got: HashSet<u64> = merged.iter().map(|slot| slot.0).collect();
            assert_eq!(got, HashSet::from([elem_a.0, elem_b.0]));

            // 2. Single + single with identical element must deduplicate cleanly.
            let mut c = Set::<InlineU64>::EMPTY;
            let mut d = Set::<InlineU64>::EMPTY;
            c.add::<true>(&elem_a, elem_a.hash_seeded(seed), &mut heap)
                .unwrap();
            d.add::<true>(&elem_a, elem_a.hash_seeded(seed), &mut heap)
                .unwrap();
            let dup_merged = match c.prepare_merge_step(d, &mut heap).unwrap() {
                Ok(set) => set,
                Err(_) => {
                    panic!("duplicate single + single inline merge must complete immediately")
                }
            };
            assert_eq!(dup_merged.elements(), 1);
            assert_eq!(dup_merged.single(), Some(elem_a));

            // 3. Full table + single inline element (into.is_full(1) == true): must run bounded
            // InitTable -> RehashOld -> MergeLess(single) cleanly without freeing inline word.
            let mut full = Set::<InlineU64>::EMPTY;
            let mut expected = HashSet::new();
            let mut next_val = 1u64;
            while full.table.capacity() == 0 || !full.is_full(1) {
                let elem = InlineU64(next_val);
                full.add::<true>(&elem, elem.hash_seeded(seed), &mut heap)
                    .unwrap();
                expected.insert(next_val);
                next_val += 1;
            }
            assert!(full.single().is_none());
            assert!(full.is_full(1));

            let mut single = Set::<InlineU64>::EMPTY;
            let extra = InlineU64(0x55AA_55AA_0000_7777);
            single
                .add::<true>(&extra, extra.hash_seeded(seed), &mut heap)
                .unwrap();
            expected.insert(extra.0);
            assert!(single.single().is_some());

            let mut step = match full.prepare_merge_step(single, &mut heap).unwrap() {
                Ok(_) => {
                    panic!("full table + single must enter SetMergeStep for bounded grow+rehash")
                }
                Err(step) => step,
            };
            let mut steps = 0usize;
            let grown = loop {
                steps += 1;
                if let Some(done) = step.advance(4, &mut heap).unwrap() {
                    break done;
                }
            };
            assert!(
                steps >= 3,
                "expected multiple bounded rehash steps, got {steps}"
            );
            let actual: HashSet<u64> = grown.iter().map(|slot| slot.0).collect();
            assert_eq!(actual, expected);
        }
        assert_eq!(tas.rss_mem_used(), 0);
    }

    #[test]
    fn merge_counted_rejects_mixing_with_non_empty_set() {
        let tas = TestAllocatorState::new();
        let alloc = tas.allocator();
        {
            let mut heap = Heap::new(alloc);
            let counted_a = Set::<i64>::of_counted(7);
            let counted_b = Set::<i64>::of_counted(5);
            let empty = Set::<i64>::EMPTY;
            let mut non_empty = Set::<i64>::EMPTY;
            non_empty
                .add::<true>(&42i64, 42i64.hash_seeded(heap.hash_seed()), &mut heap)
                .unwrap();

            assert_eq!(
                counted_a.merge(counted_b, &mut heap).unwrap().elements(),
                12
            );
            assert_eq!(counted_a.merge(empty, &mut heap).unwrap().elements(), 7);
            assert_eq!(empty.merge(counted_b, &mut heap).unwrap().elements(), 5);

            assert!(counted_a.merge(non_empty, &mut heap).is_err());
            assert!(non_empty.merge(counted_a, &mut heap).is_err());
            assert!(counted_a.prepare_merge_step(non_empty, &mut heap).is_err());
            assert!(non_empty.prepare_merge_step(counted_a, &mut heap).is_err());
        }
        assert_eq!(tas.rss_mem_used(), 0);
    }
}
