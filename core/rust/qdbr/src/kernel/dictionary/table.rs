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

//! The table that finds the entry of a text, and how it grows. [`super`] has the
//! argument why no text gets two entries.

use super::texts::{Entry, KEY_BLOCK, NO_ENTRY};
use crate::allocator::QdbAllocator;
use crate::kernel::error::KernelResult;
use crate::kernel::prefetch::prefetch_read;
use std::alloc::{Allocator, Layout};
use std::hint::select_unpredictable;
use std::mem::size_of;
use std::ptr::{null_mut, NonNull};
use std::slice;
use std::sync::atomic::{AtomicPtr, AtomicU64, AtomicU8, AtomicUsize, Ordering};

/// A slot no text took yet.
const EMPTY: u64 = 0;
/// A slot no text will ever take: whoever comes to it goes on in the next table. No
/// entry has this word, as the address of an entry is a multiple of 8.
const FROZEN: u64 = 1;
/// The word of an entry: 16 bits of its hash above its address.
const TAG_SHIFT: u32 = 48;

/// The slots of the first table, a power of two.
pub const FIRST_TABLE_BITS: u32 = 10;
/// The slots of the largest table that stays three quarters empty: 32 KB, which the first
/// level of the cache holds. Half full, it would find 500 to 2,000 known texts 1.7 times
/// slower. A larger table would miss the cache more often than a text would miss its first
/// slots less: 20,000 known texts take 6.3 instead of 4.8 ns each, and 100,000 new ones 10.7
/// instead of 7.6.
const MAX_SPARSE_BITS: u32 = 12;
/// A table has four times the slots of the one before it.
const GROWTH_BITS: u32 = 2;
/// The slots a thread moves to the next table at a time.
const BLOCK: usize = 1 << FIRST_TABLE_BITS;
/// The entries whose memory a mover awaits at once.
const GROUP: usize = 64;
/// The slots [`Slots::candidate`] looks at. With the first one only, a table that is half
/// full takes 8.7 instead of 6.9 ns for a known text, as the branch for the texts further on
/// is often wrong. A third and a fourth slot cost as much as they save.
const NEAR: usize = 2;

// Whoever takes a block of keys while a table moves also moves a block of slots, so
// a table that is three quarters full when it starts to move takes few more texts:
// it always keeps free slots, which end a search.
const _: () = assert!(KEY_BLOCK as usize * 8 <= BLOCK);

/// Where a search in one table ends.
pub enum Search {
    Found(*const Entry),
    /// The text is not in the table, and this is the slot it takes.
    Empty(usize),
    /// The text is not in the table and never will be.
    Next,
}

/// A table of open addressing. A slot changes once: from [`EMPTY`] to the word of an
/// entry, or to [`FROZEN`].
pub struct Table {
    /// The slots; behind them empty ones that no text takes, so that [`Slots::candidate`]
    /// finds [`NEAR`] slots from each on; and a byte for each [`BLOCK`]: whether it has
    /// moved.
    memory: NonNull<u8>,
    bits: u32,
    next: AtomicPtr<Table>,
    /// The blocks threads took to move them.
    taken: AtomicUsize,
    /// The blocks that finished moving to `next`.
    moved: AtomicUsize,
}

/// The slots of a table for the loops over many texts, which keep this in registers: they
/// would read the fields of a table again for each text, as no read moves up across a
/// load that acquires.
#[derive(Clone, Copy)]
pub struct Slots<'a> {
    slots: &'a [AtomicU64],
    bits: u32,
}

// SAFETY: `memory` leads to atomics that live as long as the table.
unsafe impl Send for Table {}
unsafe impl Sync for Table {}

impl Table {
    /// A table of `1 << bits` empty slots, `bits` being at least that of [`BLOCK`].
    pub fn new(bits: u32, allocator: &QdbAllocator) -> KernelResult<Box<Table, QdbAllocator>> {
        let mut table = Box::try_new_in(
            Table {
                memory: NonNull::dangling(),
                bits,
                next: AtomicPtr::new(null_mut()),
                taken: AtomicUsize::new(0),
                moved: AtomicUsize::new(0),
            },
            allocator.clone(),
        )?;
        table.memory = allocator.allocate_zeroed(table.layout())?.cast();
        Ok(table)
    }

    /// Frees a table and those after it.
    ///
    /// # Safety
    /// `table` came from [`Table::new`] and [`Box::into_raw_with_allocator`], or is
    /// null, and nobody uses it or those after it any more.
    pub unsafe fn free(mut table: *mut Table, allocator: &QdbAllocator) {
        while !table.is_null() {
            // SAFETY: as the caller promises, for this table and the next.
            let mut owned = unsafe { Box::from_raw_in(table, allocator.clone()) };
            table = *owned.next.get_mut();
            // SAFETY: allocated with this layout.
            unsafe { allocator.deallocate(owned.memory, owned.layout()) };
        }
    }

    fn layout(&self) -> Layout {
        // SAFETY: the size of a table of at most 2^34 slots is far below isize::MAX,
        // and 64 is a power of two.
        unsafe { Layout::from_size_align_unchecked(self.slots_size() + self.len() / BLOCK, 64) }
    }

    fn slots_size(&self) -> usize {
        (self.len() + NEAR - 1) * size_of::<AtomicU64>()
    }

    /// The number of slots.
    #[inline(always)]
    pub fn len(&self) -> usize {
        1 << self.bits
    }

    /// Whether this is the first table, which the first level of the cache holds with its
    /// texts.
    #[inline(always)]
    pub fn is_small(&self) -> bool {
        self.bits == FIRST_TABLE_BITS
    }

    /// The texts the table takes before the next one replaces it: a quarter of its slots, or
    /// half of those of a large table, see [`MAX_SPARSE_BITS`].
    pub fn capacity(&self) -> usize {
        self.len() / if self.bits <= MAX_SPARSE_BITS { 4 } else { 2 }
    }

    #[inline(always)]
    pub fn slots(&self) -> Slots<'_> {
        let first = self.memory.cast().as_ptr();
        // SAFETY: `new` allocated these slots, zeroed, which are atomics.
        let slots = unsafe { slice::from_raw_parts(first, self.len() + NEAR - 1) };
        Slots { slots, bits: self.bits }
    }

    #[inline(always)]
    fn slot(&self, at: usize) -> &AtomicU64 {
        self.slots().slot(at)
    }

    /// Whether a block moved, as a byte that is 1 once it has.
    fn has_moved(&self, block: usize) -> &AtomicU8 {
        debug_assert!(block < self.len() / BLOCK);
        // SAFETY: the bytes follow the slots, one per block.
        unsafe { AtomicU8::from_ptr(self.memory.as_ptr().add(self.slots_size() + block)) }
    }

    #[inline(always)]
    fn after(&self, at: usize) -> usize {
        (at + 1) & (self.len() - 1)
    }

    /// Whether no thread changed the slot `at` yet.
    #[inline(always)]
    pub fn is_empty(&self, at: usize) -> bool {
        self.slot(at).load(Ordering::Relaxed) == EMPTY
    }

    /// Finds the entry of the text whose UTF-16 units are `units`.
    pub fn search(&self, hash: u64, units: &[u8]) -> Search {
        let mut at = self.slots().home(hash);
        loop {
            let word = self.slot(at).load(Ordering::Acquire);
            match (word, tagged(word, hash)) {
                (EMPTY, _) => return Search::Empty(at),
                (FROZEN, _) => return Search::Next,
                // SAFETY: a word read with an acquire leads to an entry its thread wrote
                // before it released the word, and the entries live as long as the tables.
                (_, (true, entry)) if unsafe { Entry::has_text::<8, 4>(entry, units) } => {
                    return Search::Found(entry)
                }
                _ => {}
            }
            at = self.after(at);
        }
    }

    /// Puts a new entry into the slot where the search for its text ended, unless
    /// another thread changed the slot since. The entry is visible to all threads
    /// from then on.
    pub fn put(&self, at: usize, hash: u64, new: *const Entry) -> bool {
        self.slot(at)
            .compare_exchange(EMPTY, word(hash, new), Ordering::Release, Ordering::Relaxed)
            .is_ok()
    }

    /// The table after this one, if there is one already.
    #[inline(always)]
    pub fn next(&self) -> Option<&Table> {
        // SAFETY: a table lives as long as the one before it.
        unsafe { self.next.load(Ordering::Acquire).as_ref() }
    }

    /// The table after this one, which it makes unless another thread does first.
    pub fn grow(&self, allocator: &QdbAllocator) -> KernelResult<&Table> {
        if let Some(next) = self.next() {
            return Ok(next);
        }
        let made = Box::into_raw_with_allocator(Table::new(self.bits + GROWTH_BITS, allocator)?).0;
        let next =
            match self
                .next
                .compare_exchange(null_mut(), made, Ordering::AcqRel, Ordering::Acquire)
            {
                Ok(_) => made,
                Err(next) => {
                    // SAFETY: nobody else knows the table this thread made.
                    unsafe { Table::free(made, allocator) };
                    next
                }
            };
        // SAFETY: as in `next`, and it is not null.
        Ok(unsafe { &*next })
    }

    /// Moves a block of slots that no thread took yet to `next`, the table after this
    /// one. Once all are taken, moves those that have not arrived, as their threads
    /// may have stalled, and returns true: every slot has moved.
    pub fn help_move(&self, next: &Table) -> bool {
        let blocks = self.len() / BLOCK;
        if self.taken.load(Ordering::Relaxed) < blocks {
            let block = self.taken.fetch_add(1, Ordering::Relaxed);
            if block < blocks {
                self.move_block(block, next);
                return self.moved.load(Ordering::Acquire) == blocks;
            }
        }
        for block in 0..blocks {
            if self.has_moved(block).load(Ordering::Acquire) == 0 {
                self.move_block(block, next);
            }
        }
        true
    }

    /// Freezes the empty slots of a block and copies the entries of the others to
    /// `next`. Any number of threads may move the same block, at any time.
    fn move_block(&self, block: usize, next: &Table) {
        let first = block * BLOCK;
        for from in (first..first + BLOCK).step_by(GROUP) {
            let mut words = [0; GROUP];
            let mut count = 0;
            for at in from..from + GROUP {
                let word = self.freeze(at);
                if word != FROZEN {
                    prefetch_read(entry(word));
                    words[count] = word;
                    count += 1;
                }
            }
            let mut hashes = [0; GROUP];
            for (word, hash) in words[..count].iter().zip(&mut hashes) {
                // SAFETY: the word is that of an entry of the dictionary.
                *hash = unsafe { (*entry(*word)).hash };
                next.slots().prefetch(*hash);
            }
            for (word, hash) in words[..count].iter().zip(&hashes) {
                next.copy(*hash, *word);
            }
        }
        if self.has_moved(block).swap(1, Ordering::AcqRel) == 0 {
            self.moved.fetch_add(1, Ordering::AcqRel);
        }
    }

    /// Freezes a slot unless it has an entry, and returns what it holds from now on.
    fn freeze(&self, at: usize) -> u64 {
        let slot = self.slot(at);
        match slot.load(Ordering::Acquire) {
            EMPTY => slot
                .compare_exchange(EMPTY, FROZEN, Ordering::Release, Ordering::Acquire)
                .map_or_else(|word| word, |_| FROZEN),
            word => word,
        }
    }

    /// Copies the word of an entry of the table before this one, unless it is here.
    fn copy(&self, hash: u64, word: u64) {
        let mut at = self.slots().home(hash);
        loop {
            let slot = self.slot(at);
            let mut found = slot.load(Ordering::Acquire);
            if found == EMPTY {
                match slot.compare_exchange(EMPTY, word, Ordering::Release, Ordering::Acquire) {
                    Ok(_) => return,
                    Err(other) => found = other,
                }
            }
            if found == word {
                return;
            }
            // this table does not freeze before all of the one before it is here
            debug_assert_ne!(found, FROZEN);
            at = self.after(at);
        }
    }

    /// Takes a block as a thread does that stalls before it moves it.
    #[cfg(test)]
    pub fn abandon_block(&self) {
        self.taken.fetch_add(1, Ordering::Relaxed);
    }
}

impl Slots<'_> {
    /// The entry that most likely has the text of `hash`: that of the first of the
    /// [`NEAR`] slots from its home on whose tag fits, picked without a branch, or
    /// [`NO_ENTRY`]. Another entry may have the text even so.
    #[inline(always)]
    pub fn candidate(self, hash: u64) -> *const Entry {
        let home = self.home(hash);
        (0..NEAR).rev().fold(&raw const NO_ENTRY, |other, i| {
            let word = self.slot(home + i).load(Ordering::Acquire);
            let (is_entry, entry) = tagged(word, hash);
            select_unpredictable(is_entry, entry, other)
        })
    }

    /// Prefetches the slots of [`Slots::candidate`], which may be on two cache lines.
    #[inline(always)]
    pub fn prefetch(self, hash: u64) {
        let home = self.home(hash);
        prefetch_read(self.slot(home));
        prefetch_read(self.slot(home + NEAR - 1));
    }

    /// The first slot of a hash: its high bits, so that neighbours of a table stay
    /// neighbours in the next.
    #[inline(always)]
    fn home(self, hash: u64) -> usize {
        (hash >> (u64::BITS - self.bits)) as usize
    }
}

impl<'a> Slots<'a> {
    #[inline(always)]
    fn slot(self, at: usize) -> &'a AtomicU64 {
        debug_assert!(at < self.slots.len());
        // SAFETY: callers derive `at` from `home` and `Table::after`, which stay in the
        // table, or read the slots behind it too.
        unsafe { self.slots.get_unchecked(at) }
    }
}

#[inline(always)]
fn word(hash: u64, entry: *const Entry) -> u64 {
    hash << TAG_SHIFT | entry as u64
}

#[inline(always)]
fn entry(word: u64) -> *const Entry {
    (word & ((1 << TAG_SHIFT) - 1)) as *const Entry
}

/// Whether a slot has an entry whose tag is that of `hash`, and that entry: taking the
/// tag off the word tells the one and leaves the other.
#[inline(always)]
fn tagged(word: u64, hash: u64) -> (bool, *const Entry) {
    let address = word ^ hash << TAG_SHIFT;
    // wraps around for a slot without an entry
    let is_entry = address.wrapping_sub(FROZEN + 1) < (1 << TAG_SHIFT) - (FROZEN + 1);
    (is_entry, address as *const Entry)
}
