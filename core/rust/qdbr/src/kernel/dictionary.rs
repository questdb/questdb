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

//! The dictionary of a computed SYMBOL: one per column and execution, which all
//! threads read and extend without a lock.
//!
//! It gives each distinct text a key, an INT, so that everything above it groups,
//! joins and compares numbers. Keys follow the order in which texts arrive, which
//! differs from one execution to the next, and no result shows them.
//!
//! - A [`Dictionary`] is the shared part: the table that finds the entry of a text
//!   (`table`), the entries and the directory that finds the text of a key
//!   (`texts`), and the hash and the comparison of texts ([`text_words`](super::text_words)).
//! - An [`Interner`] is one thread's hand on it: the keys it took and did not give
//!   yet, and the memory it writes its next entries to. It looks up many texts at a
//!   time (`known`), and then adds those it did not find one by one.
//!
//! A thread takes 64 keys at a time, so some keys below [`Directory::count`] may not
//! have a text yet, or never get one. Readers that go through all keys must take a
//! key without a text as one that may still get it, see
//! [`Symbols::has_text`](crate::kernel::expr::symbols::Symbols::has_text).
//!
//! # Adding a text
//!
//! 1. Search the text from the root on, the oldest table that may still lack a move.
//!    The search ends at the entry of the text, whose key is the answer, or at an
//!    empty slot, or at a frozen slot, which sends it to the next table.
//! 2. At an empty slot, write an entry with an own key into own memory, enter its
//!    address in the directory, and then exchange the empty slot for the address of
//!    the entry (one compare-and-swap).
//! 3. When the exchange fails, another thread changed the slot: search again, from
//!    the table of the slot on. When that finds the text, its key is the answer, and
//!    the own entry and key belong to nobody from then on. A key no value has does no
//!    harm, whereas giving it to another text would change a key that readers of all
//!    keys have seen.
//!
//! # Growing
//!
//! A thread that takes keys beyond the capacity of the root, a quarter of the slots of
//! a small table and half of those of a large one, makes the next table, four times as
//! large. From then on every thread that takes keys also moves a block of slots: it
//! freezes the empty ones and copies the addresses of the entries to the next table,
//! where they are not there yet. When no block is left to take, a thread moves the
//! blocks that have not arrived once more itself, instead of waiting for the threads
//! that took them, and then makes the next table the root. Searches and inserts go on
//! meanwhile, in the slots of the old table that are not frozen too. The old tables
//! stay until the dictionary goes, as a slow thread may still search them.
//!
//! # No text gets two keys
//!
//! A slot changes once, from empty to an entry or to frozen, by a compare-and-swap,
//! and keeps its value then. The slots a text may take form one sequence: its probe
//! sequence in the first table up to a frozen slot, on in the second table, and so
//! forth. All threads go through that sequence in the same order, pass a slot only
//! when it holds another text for good, or go on to the next table only when they
//! come to a slot that is frozen for good.
//!
//! - *Within a table.* Suppose two entries of a text took two slots of the sequence.
//!   The thread of the later slot passed the earlier one, so it saw it with the entry
//!   of another text. That never changes, so the slot does not hold the first entry.
//! - *Across tables.* Suppose the entries are in table T and in a later one. The
//!   thread of the second entry left T at a frozen slot of the sequence. If the first
//!   entry is before that slot, the thread passed it, as above. If it is behind, its
//!   thread passed the slot while it held another text, but it is frozen.
//! - *Starting at a later table.* A thread starts at the root, and a table becomes
//!   the root once every slot of the one before it holds an entry or is frozen, and
//!   every entry is copied. The entry of a text in an older table is thus also in the
//!   root, in the slot where the search of the text ends. A copy is of the same
//!   entry, with the same key, and copying twice finds the first copy.
//!
//! The argument names no time: it holds however long a thread stalls between two of
//! its steps. What it read stays true, as slots keep their values, or its exchange
//! fails. A thread that stalls with a block leaves the block to others and copies
//! entries that are there when it wakes. One that stalls with an entry it has not
//! put in a slot leaves a key without values. Reading the newest table again after
//! an insert would not be enough without the frozen slots: a third thread could find
//! the entry in the old table before its thread learns that the text has another
//! entry in the new one.
//!
//! A thread that has a key sees its text: the exchange of the slot releases the
//! entry and the directory, and a search acquires the slot. Keys that go from one
//! thread to another take the same road through the queue that hands over the batch.
//!
//! A lookup may take the entry of a text from any slot that has it, without a search
//! (`known`): there is no other entry of that text in any slot.
//!
//! # Addresses of 48 bits
//!
//! A slot has 16 bits of the hash above 48 bits of an address. x86-64 with four
//! levels of page tables gives programs addresses of 47 bits, ARM64 of 48. With the
//! fifth level of x86 (57 bits) and the large addresses of ARMv8.2 (52 bits), Linux
//! returns an address above those only to a program that asks for one with a hint,
//! which no allocator does. A tag in the top byte, as an allocator with the memory
//! tagging of ARM returns, does not fit. `Chunks::add` checks every address
//! and fails the query rather than cutting one short.

mod known;
mod table;
#[cfg(test)]
mod tests;
mod texts;

use crate::allocator::QdbAllocator;
use crate::kernel::error::{KernelError, KernelResult};
use crate::kernel::text_words::{hash_text, Lengths};
use known::find_known;
use std::ops::Range;
use std::ptr::NonNull;
use std::sync::atomic::{AtomicI64, AtomicPtr, Ordering};
use std::sync::Arc;
use table::{Search, Table, FIRST_TABLE_BITS};
use texts::{segment_len, Apart, Chunks, Entry, Room};
pub use texts::{Directory, KEY_BLOCK};

/// The key of NULL: `SymbolTable.VALUE_IS_NULL`.
pub const NULL_KEY: i32 = i32::MIN;

/// The texts whose slots and entries [`Interner::intern_all`] awaits together, one for
/// each bit of a mask.
pub const GROUP: usize = u64::BITS as usize;

/// The identities of the dictionaries, below those Java counts up from 0.
static NEXT_ID: AtomicI64 = AtomicI64::new(-1);

/// The texts and keys that all threads of an execution share.
pub struct Dictionary {
    directory: Directory,
    /// The first table whose slots may not all have moved.
    root: Apart<AtomicPtr<Table>>,
    /// The first table of all, which leads to the others.
    first: NonNull<Table>,
    chunks: Chunks,
    id: i64,
    allocator: QdbAllocator,
}

// SAFETY: `first` leads to tables that live as long as the dictionary, whose shared
// state is atomic.
unsafe impl Send for Dictionary {}
unsafe impl Sync for Dictionary {}

impl Dictionary {
    /// The memory of one with a few short texts, about.
    pub const MIN_BYTES: usize = size_of::<u64>() * ((1 << FIRST_TABLE_BITS) + segment_len(0));

    pub fn new(allocator: &QdbAllocator) -> KernelResult<Arc<Self, QdbAllocator>> {
        let table = Box::into_raw_with_allocator(Table::new(FIRST_TABLE_BITS, allocator)?).0;
        // the dictionary owns the table from here on, also when its own memory fails
        let dictionary = Self {
            directory: Directory::new(),
            root: Apart(AtomicPtr::new(table)),
            // SAFETY: a box is not null.
            first: unsafe { NonNull::new_unchecked(table) },
            chunks: Chunks::new(),
            id: NEXT_ID.fetch_sub(1, Ordering::Relaxed),
            allocator: allocator.clone(),
        };
        Ok(Arc::try_new_in(dictionary, allocator.clone())?)
    }

    /// The identity: no other dictionary of the process has it.
    pub fn id(&self) -> i64 {
        self.id
    }

    pub fn directory(&self) -> &Directory {
        &self.directory
    }

    #[inline(always)]
    fn root(&self) -> &Table {
        // SAFETY: the tables live as long as the dictionary, and the root is never
        // null.
        unsafe { &*self.root.0.load(Ordering::Acquire) }
    }

    /// Finds the entry of a text from `table` on, or the slot it takes.
    fn search<'a>(
        &'a self,
        mut table: &'a Table,
        hash: u64,
        units: &[u8],
    ) -> KernelResult<Result<i32, (&'a Table, usize)>> {
        loop {
            match table.search(hash, units) {
                // SAFETY: an entry lives as long as the dictionary.
                Search::Found(entry) => return Ok(Ok(unsafe { (*entry).key })),
                Search::Empty(at) => return Ok(Err((table, at))),
                Search::Next => table = table.next().ok_or_else(no_next_table)?,
            }
        }
    }

    /// Takes the next keys for the calling thread, and makes room for their texts.
    fn take_keys(&self) -> KernelResult<Range<u32>> {
        let first = self.directory.take(&self.allocator)?;
        let end = first + KEY_BLOCK;
        self.make_room(end as u64)?;
        Ok(first..end)
    }

    /// Makes room for the keys a thread just took, the last of which `taken` counts:
    /// grows the root, or helps to move it, as long as it is too small for them.
    fn make_room(&self, taken: u64) -> KernelResult<()> {
        loop {
            let table = self.root();
            let capacity = table.capacity() as u64;
            if taken <= capacity {
                return Ok(());
            }
            let next = match table.next() {
                Some(next) => next,
                // the thread that takes the first keys too many makes the next table, and
                // the others go on in the meantime unless this one gets too full
                None if taken - KEY_BLOCK as u64 > capacity && taken <= capacity / 2 * 3 => {
                    return Ok(())
                }
                None => table.grow(&self.allocator)?,
            };
            if !table.help_move(next) {
                return Ok(());
            }
            // another thread may have been faster, and the root only goes forward
            let _ = self.root.0.compare_exchange(
                std::ptr::from_ref(table).cast_mut(),
                std::ptr::from_ref(next).cast_mut(),
                Ordering::Release,
                Ordering::Relaxed,
            );
        }
    }
}

impl Drop for Dictionary {
    fn drop(&mut self) {
        // SAFETY: nobody else has the dictionary any more.
        unsafe { Table::free(self.first.as_ptr(), &self.allocator) };
        self.directory.free(&self.allocator);
        self.chunks.free(&self.allocator);
    }
}

#[cold]
#[inline(never)]
fn no_next_table() -> KernelError {
    KernelError::invalid("a frozen slot in the last table of a dictionary")
}

/// One thread's hand on a [`Dictionary`].
pub struct Interner {
    dictionary: Arc<Dictionary, QdbAllocator>,
    supply: Supply,
    /// The lengths of the last group: those of the next one are most likely alike.
    lengths: Lengths,
}

impl Interner {
    pub fn new(dictionary: Arc<Dictionary, QdbAllocator>) -> Self {
        Self {
            dictionary,
            supply: Supply { keys: 0..0, room: Room::new() },
            lengths: Lengths::default(),
        }
    }

    pub fn dictionary(&self) -> &Dictionary {
        &self.dictionary
    }

    /// The key of the text of the UTF-16 units `units`, which it adds when it is new.
    pub fn intern(&mut self, units: &[u8]) -> KernelResult<i32> {
        let table = self.dictionary.root();
        self.supply
            .intern(&self.dictionary, table, hash_text::<4, 4>(units), units)
    }

    /// Writes the key of each text, given by its UTF-16 units, into `keys`:
    /// [`NULL_KEY`] for NULL, which is no text.
    pub fn intern_all(&mut self, texts: &[Option<&[u8]>], keys: &mut [i32]) -> KernelResult<()> {
        debug_assert_eq!(texts.len(), keys.len());
        for (texts, keys) in texts.chunks(GROUP).zip(keys.chunks_mut(GROUP)) {
            self.intern_group(texts, keys)?;
        }
        Ok(())
    }

    fn intern_group(&mut self, texts: &[Option<&[u8]>], keys: &mut [i32]) -> KernelResult<()> {
        let dictionary = &*self.dictionary;
        let table = dictionary.root();
        let mut hashes = [0u64; GROUP];
        let mut others = find_known(table, texts, &mut self.lengths, &mut hashes, keys);
        while others != 0 {
            let row = others.trailing_zeros() as usize;
            others &= others - 1;
            if let (Some(text), Some(key)) = (texts.get(row), keys.get_mut(row)) {
                *key = match text {
                    Some(units) => self.supply.intern(dictionary, table, hashes[row], units)?,
                    None => NULL_KEY,
                };
            }
        }
        Ok(())
    }
}

/// What one thread takes from a [`Dictionary`] ahead of the texts it adds.
struct Supply {
    /// The keys the thread took and gave no text yet.
    keys: Range<u32>,
    room: Room,
}

impl Supply {
    /// The key of a text, searched from `table` on, which it adds when it is new.
    fn intern(
        &mut self,
        dictionary: &Dictionary,
        table: &Table,
        hash: u64,
        units: &[u8],
    ) -> KernelResult<i32> {
        let (mut table, mut at) = match dictionary.search(table, hash, units)? {
            Ok(key) => return Ok(key),
            Err(slot) => slot,
        };
        if self.keys.start == self.keys.end {
            self.keys = dictionary.take_keys()?;
        }
        // look again after what takes time, so that few entries come too late
        if !table.is_empty(at) {
            (table, at) = match dictionary.search(table, hash, units)? {
                Ok(key) => return Ok(key),
                Err(slot) => slot,
            };
        }
        let key = self.keys.start as i32;
        let entry = self
            .room
            .write(hash, key, units, &dictionary.chunks, &dictionary.allocator)?;
        self.keys.start += 1;
        dictionary
            .directory
            .publish(key, Entry::text_address(entry));
        while !table.put(at, hash, entry) {
            (table, at) = match dictionary.search(table, hash, units)? {
                Ok(key) => return Ok(key),
                Err(slot) => slot,
            };
        }
        Ok(key)
    }
}
