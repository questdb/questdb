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

//! The first build row of each symbol that probing rows had.
//!
//! The two sides of a join by a SYMBOL have a dictionary each, so a probing row finds its key of
//! the build side by its text. The first row with a symbol looks it up, in the build's dictionary
//! and in the index, and notes the build row that both lead to. Each later row of any driver
//! reads this one entry, by its own key, in place of a key of the build and a step through the
//! index. So few probing rows look few symbols up, however many the two dictionaries have.
//!
//! A join by several columns needs the key of the build's dictionary for the word of its key, and
//! a query with little memory has no entry for each symbol. Both translate the keys, see
//! [`SymbolKeys::Indexed`](crate::kernel::key_columns::SymbolKeys::Indexed).

use crate::allocator::{AcVec, QdbAllocator};
use crate::kernel::dictionary::GROUP;
use crate::kernel::error::KernelResult;
use crate::kernel::expr::symbols::Symbols;
use crate::kernel::hash::hash_word;
use crate::kernel::held::shared;
use crate::kernel::join::found::Found;
use crate::kernel::join::index::{prefetch_row, Index};
use crate::kernel::join::table::Table;
use crate::kernel::key_columns::{has_place_for_each, BuildSymbols, Name};
use crate::kernel::lists::{Excess, Renew};
use crate::kernel::row_store::Block;
use crate::kernel::simd::Tier;
use std::hint::select_unpredictable;
use std::slice;
use std::sync::atomic::{AtomicU64, Ordering};
use std::sync::{Arc, Mutex, PoisonError};

/// The entry of a symbol that no row had yet.
const UNKNOWN: u64 = 0;
/// The entry of a symbol that no build row has.
const MISSING: u64 = 1;
/// The entry of one that has a row, in an index that tells no more. Rows have larger addresses.
const PRESENT: u64 = 2;
/// The rows that a search takes through its steps at once.
const CHUNK: usize = 256;

/// The entries for the symbols of one dictionary. Any number of threads read and add them at
/// once, without a lock: whoever looks a symbol up finds the same.
pub struct RowsBySymbol {
    of: Name,
    /// An address, or one of the marks above: first for NULL, then for each key.
    entries: Block,
}

/// The entries of a table, for each dictionary that a probing batch had.
pub struct BySymbol(Mutex<AcVec<Arc<RowsBySymbol, QdbAllocator>>>);

/// What finds the symbols that no row had yet.
#[derive(Copy, Clone)]
pub struct Finder<'a> {
    pub table: &'a Table,
    /// The index or symbol map of the key in the build's dictionary.
    pub keys: &'a BuildSymbols,
    /// The dictionary of the batch.
    pub own: &'a Symbols,
    pub stride: usize,
    pub tier: Tier,
}

/// Notes what a search finds as entries.
struct Entries<'a>(&'a mut [u64]);

impl Found for Entries<'_> {
    fn room(&self) -> usize {
        self.0.len()
    }

    #[inline(always)]
    unsafe fn put(&mut self, at: u32, row: u64, is_found: bool) {
        // SAFETY: forwarded to the caller.
        let entry = unsafe { self.0.get_unchecked_mut(at as usize) };
        *entry = select_unpredictable(is_found, row.max(PRESENT), MISSING);
    }
}

impl Renew for BySymbol {
    fn renew(&mut self, excess: &mut Excess) {
        // a thread that panicked left whole tables
        self.0
            .get_mut()
            .unwrap_or_else(PoisonError::into_inner)
            .renew(excess);
    }
}

impl BySymbol {
    pub fn new(allocator: &QdbAllocator) -> Self {
        Self(Mutex::new(AcVec::new_in(allocator.clone())))
    }

    /// The entries for the symbols of `own`, or `None` when the next batch may have other
    /// texts or the query has too little memory.
    pub fn of(&self, own: &Symbols) -> KernelResult<Option<Arc<RowsBySymbol, QdbAllocator>>> {
        if !own.is_stable() {
            return Ok(None);
        }
        // a thread that panicked left whole tables
        let mut all = self.0.lock().unwrap_or_else(PoisonError::into_inner);
        let allocator = all.allocator().clone();
        let known = all.iter_mut().find(|known| known.of == own.name());
        if let Some(known) = &known {
            if known.is_for(own) {
                return Ok(Some(Arc::clone(known)));
            }
        }
        let count = own.count() as usize;
        if !has_place_for_each(count, &allocator) {
            return Ok(None);
        }
        let former = known.as_deref().map(|known| known.entries());
        let entries = match Block::zeroed((count + 1) * size_of::<AtomicU64>(), &allocator) {
            Ok(entries) => entries,
            Err(error) if error.is_out_of_memory() => return Ok(None),
            Err(error) => return Err(error),
        };
        let rows = RowsBySymbol { of: own.name(), entries };
        for (entry, former) in rows.entries().iter().zip(former.unwrap_or_default()) {
            entry.store(former.load(Ordering::Relaxed), Ordering::Relaxed);
        }
        let rows = match shared(rows, &allocator) {
            Ok(rows) => rows,
            Err(error) if error.is_out_of_memory() => return Ok(None),
            Err(error) => return Err(error),
        };
        match known {
            Some(known) => *known = Arc::clone(&rows),
            None => {
                if all.push(Arc::clone(&rows)).is_err() {
                    let _ = crate::allocator::take_last_alloc_error();
                    return Ok(None);
                }
            }
        }
        Ok(Some(rows))
    }
}

impl RowsBySymbol {
    /// Whether it has an entry for each symbol of `own`.
    pub fn is_for(&self, own: &Symbols) -> bool {
        self.of == own.name() && own.is_stable() && self.entries().len() > own.count() as usize
    }

    /// Tells `found` the first row of the table with each of `words`, the keys of a batch, and
    /// returns it.
    ///
    /// # Safety
    /// As for [`Index::search`]. The entries are for the dictionary of the batch, and those of the
    /// table of the finder.
    pub unsafe fn search<F: Found>(
        &self,
        words: &[u64],
        finder: Finder,
        mut found: F,
    ) -> KernelResult<F> {
        assert!(words.len() <= found.room());
        let Finder { table, stride, .. } = finder;
        let asks_for_rows = table.is_large && !matches!(table.index, Index::Set(_));
        // an address that is there, for a row that is not
        let there = words.as_ptr() as u64;
        let mut entries = [UNKNOWN; CHUNK];
        let mut at = 0;
        let mut pos = 0;
        while pos < words.len() {
            let end = (pos + CHUNK).min(words.len());
            let chunk = &words[pos..end];
            let entries = &mut entries[..chunk.len()];
            if self.read(chunk, entries) {
                // Scan the rest of the batch when translating unknown symbols so sparse misses
                // across chunks coalesce into full GROUP-sized prefetched lookup batches.
                // SAFETY: forwarded to the caller.
                unsafe { self.look_up(&words[pos..], finder) }?;
                self.read(chunk, entries);
            }
            if asks_for_rows {
                for &entry in entries.iter() {
                    prefetch_row(select_unpredictable(entry > MISSING, entry, there), stride);
                }
            }
            for &entry in entries.iter() {
                // SAFETY: the room is checked, and each row comes once.
                unsafe { found.put(at, entry, entry > MISSING) };
                at += 1;
            }
            pos = end;
        }
        Ok(found)
    }

    /// Reads the entry of each of `words`, and returns whether one is unknown.
    fn read(&self, words: &[u64], entries: &mut [u64]) -> bool {
        let all = self.entries();
        let mut has_unknown = false;
        for (entry, &word) in entries.iter_mut().zip(words) {
            *entry = entry_of(all, word).load(Ordering::Relaxed);
            has_unknown |= *entry == UNKNOWN;
        }
        has_unknown
    }

    /// Looks up those of `words` whose entry is unknown.
    ///
    /// # Safety
    /// As for [`RowsBySymbol::search`].
    #[cold]
    unsafe fn look_up(&self, words: &[u64], finder: Finder) -> KernelResult<()> {
        let Finder { table, keys, own, stride, tier } = finder;
        let entries = self.entries();
        let mut words = words.iter();
        loop {
            // one that comes for the first time may be here twice, but in no later group
            let mut own_keys = [0; GROUP];
            let mut count = 0;
            let is_unknown =
                |word: &&u64| entry_of(entries, **word).load(Ordering::Relaxed) == UNKNOWN;
            for (key, &word) in own_keys.iter_mut().zip(words.by_ref().filter(is_unknown)) {
                *key = word as u32;
                count += 1;
            }
            let own_keys = &own_keys[..count];
            if own_keys.is_empty() {
                return Ok(());
            }
            let mut others = [0; GROUP];
            let mut rows = [UNKNOWN; GROUP];
            // SAFETY: forwarded to the caller. The keys are those of one column, whose words the
            // rows keep in 4 bytes.
            unsafe {
                keys.translate(own, own_keys, &mut others[..count])?;
                let words = others.map(|key| key as i64 as u64);
                let hashes = words.map(hash_word);
                table.index.search::<u32, _>(
                    tier,
                    &words[..count],
                    &hashes[..count],
                    stride,
                    table.is_large,
                    Entries(&mut rows[..count]),
                )?;
            }
            for (&key, &row) in own_keys.iter().zip(&rows) {
                entry_of(entries, key as u64).store(row, Ordering::Relaxed);
            }
        }
    }

    pub(super) fn entries(&self) -> &[AtomicU64] {
        let count = self.entries.size() / size_of::<AtomicU64>();
        // SAFETY: the block holds so many of them, from its start, a multiple of 16.
        unsafe { slice::from_raw_parts(self.entries.ptr() as *const _, count) }
    }
}

/// The entry of the key `word`: that of NULL for one that the dictionary lacks.
#[inline(always)]
fn entry_of(entries: &[AtomicU64], word: u64) -> &AtomicU64 {
    let at = word.wrapping_add(1) as usize;
    // SAFETY: the place is one of the entries, of which the first is always there.
    unsafe { entries.get_unchecked(select_unpredictable(at < entries.len(), at, 0)) }
}
