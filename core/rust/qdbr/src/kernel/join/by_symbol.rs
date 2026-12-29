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
use crate::kernel::dictionary::{GROUP, NULL_KEY};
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
use std::sync::{Arc, Mutex, OnceLock, PoisonError};

/// The entry of a symbol that no row had yet.
const UNKNOWN: u64 = 0;
/// The entry of a symbol that no build row has.
const MISSING: u64 = 1;
/// The entry of one that has a row, in an index that tells no more. Rows have larger addresses.
const PRESENT: u64 = 2;
/// The rows that a search takes through its steps at once.
const CHUNK: usize = 256;
/// Minimum probe symbol count before lazy-entry allocation + reverse-lookup checks kick in.
const REVERSE_MIN_PROBE: usize = 4_096;
/// Maximum build symbol count kept in a compact L1/L2-resident hash map instead of a dense array.
const COMPACT_MAX_BUILD: usize = 32_768;

/// L1/L2-resident open-addressed map from probe symbol key to build row entry, built once by
/// looking up the build side's few symbols in the probe side's [`SymbolMap`].
struct CompactRows {
    /// Stored as `probe_key + 1` (`0` = empty slot).
    keys: Block,
    /// Matching build row entry (`>= PRESENT`), parallel to `keys`.
    rows: Block,
    mask: usize,
    null_entry: u64,
    /// Probe symbol count covered when this map was built.
    up_to: u32,
}

impl CompactRows {
    fn new(
        capacity: usize,
        null_entry: u64,
        up_to: u32,
        allocator: &QdbAllocator,
    ) -> KernelResult<Self> {
        let slots = capacity.max(16).next_power_of_two();
        let keys = Block::zeroed(slots * size_of::<u32>(), allocator)?;
        let rows = Block::zeroed(slots * size_of::<u64>(), allocator)?;
        Ok(Self { keys, rows, mask: slots - 1, null_entry, up_to })
    }

    #[inline(always)]
    fn keys_slice(&self) -> &[u32] {
        // SAFETY: `keys` holds `mask + 1` initialized `u32` values.
        unsafe { slice::from_raw_parts(self.keys.ptr() as *const u32, self.mask + 1) }
    }

    #[inline(always)]
    fn keys_mut(&mut self) -> &mut [u32] {
        // SAFETY: `&mut self` grants exclusive access to `keys`.
        unsafe { slice::from_raw_parts_mut(self.keys.ptr() as *mut u32, self.mask + 1) }
    }

    #[inline(always)]
    fn rows_slice(&self) -> &[u64] {
        // SAFETY: every occupied slot in `keys` wrote its corresponding `u64` in `rows`.
        unsafe { slice::from_raw_parts(self.rows.ptr() as *const u64, self.mask + 1) }
    }

    #[inline(always)]
    fn rows_mut(&mut self) -> &mut [u64] {
        // SAFETY: `&mut self` grants exclusive access to `rows`.
        unsafe { slice::from_raw_parts_mut(self.rows.ptr() as *mut u64, self.mask + 1) }
    }

    #[inline(always)]
    fn insert(&mut self, probe_key: u32, row: u64) {
        let needle = probe_key.wrapping_add(1);
        let mask = self.mask;
        let mut slot = mix_symbol_key(probe_key) & mask;
        let keys = self.keys_mut();
        loop {
            let cur = keys[slot];
            if cur == 0 || cur == needle {
                keys[slot] = needle;
                self.rows_mut()[slot] = row;
                return;
            }
            slot = (slot + 1) & mask;
        }
    }

    /// Looks up `word` (a sign-extended probe `i32` key as `u64`). Returns `UNKNOWN` only when
    /// `word` is a brand-new symbol appended after `self.up_to` and within `own_count`.
    #[inline(always)]
    fn get(&self, word: u64, own_count: u32) -> u64 {
        if word >= self.up_to as u64 {
            return if word < own_count as u64 {
                UNKNOWN
            } else {
                self.null_entry
            };
        }
        let key = word as u32;
        let needle = key + 1;
        let mask = self.mask;
        let keys = self.keys_slice();
        let rows = self.rows_slice();
        let mut slot = mix_symbol_key(key) & mask;
        loop {
            // SAFETY: `slot <= mask < keys.len() == rows.len()`.
            let cur = unsafe { *keys.get_unchecked(slot) };
            if cur == 0 {
                return MISSING;
            }
            if cur == needle {
                // SAFETY: occupied slot has a valid entry in `rows`.
                return unsafe { *rows.get_unchecked(slot) };
            }
            slot = (slot + 1) & mask;
        }
    }
}

#[inline(always)]
fn mix_symbol_key(key: u32) -> usize {
    let x = key.wrapping_mul(0x9E37_79B1);
    (x ^ (x >> 16)) as usize
}

/// Optional reverse-lookup state initialized once on first probe when the probe side has a
/// backing [`SymbolMap`] with far more symbols than the build side.
enum ReverseState {
    /// Standard lazy per-probe-key `entries` table.
    Forward,
    /// Compact L1/L2-hot hash map built from the build side's few symbols.
    Compact(CompactRows),
    /// Direct `entries` array pre-populated for all keys `< up_to`; `UNKNOWN` below `up_to`
    /// means `MISSING`.
    Populated { up_to: u32 },
}

/// The entries for the symbols of one dictionary. Any number of threads read and add them at
/// once, without a lock: whoever looks a symbol up finds the same.
pub struct RowsBySymbol {
    of: Name,
    /// Minimum probe symbol count that this instance covers before `BySymbol::of` reallocates.
    covered: usize,
    allocator: QdbAllocator,
    /// An address, or one of the marks above: first for NULL, then for each key.
    /// Populated eagerly for non-mapped/small dictionaries and lazily when reverse lookup may win.
    entries: OnceLock<Option<Block>>,
    reverse: OnceLock<ReverseState>,
    /// Serializes one-time reverse lookup construction across concurrent probe drivers.
    reverse_init: Mutex<()>,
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
        let can_defer_entries = own.has_symbol_map() && count > REVERSE_MIN_PROBE;
        if !can_defer_entries && !has_place_for_each(count, &allocator) {
            return Ok(None);
        }
        let entries_lock = OnceLock::new();
        let covered = if can_defer_entries {
            // Round covered count up to a power-of-two capacity boundary so a growing probe
            // dictionary reuses this instance across batches instead of rebuilding on +1 growth.
            (count + 1).next_power_of_two() - 1
        } else {
            let former = known.as_deref().map(|known| known.entries());
            let target_len = (count + 1).next_power_of_two();
            let target_bytes = target_len.saturating_mul(size_of::<AtomicU64>());
            let alloc_len = if allocator.has_room(target_bytes) {
                target_len
            } else {
                count + 1
            };
            let entries = match Block::zeroed(alloc_len * size_of::<AtomicU64>(), &allocator) {
                Ok(entries) => entries,
                Err(error) if error.is_out_of_memory() => return Ok(None),
                Err(error) => return Err(error),
            };
            if let Some(former) = former {
                let dst_len = entries.size() / size_of::<AtomicU64>();
                // SAFETY: `entries` holds `dst_len` zeroed `AtomicU64` values.
                let dst =
                    unsafe { slice::from_raw_parts(entries.ptr() as *const AtomicU64, dst_len) };
                for (entry, prev) in dst.iter().zip(former) {
                    entry.store(prev.load(Ordering::Relaxed), Ordering::Relaxed);
                }
            }
            let covered = entries.size() / size_of::<AtomicU64>() - 1;
            let _ = entries_lock.set(Some(entries));
            covered
        };
        let rows = RowsBySymbol {
            of: own.name(),
            covered,
            allocator: allocator.clone(),
            entries: entries_lock,
            reverse: OnceLock::new(),
            reverse_init: Mutex::new(()),
        };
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
        self.of == own.name() && own.is_stable() && self.covered >= own.count() as usize
    }

    /// Ensures the dense `entries` array covers `self.covered` keys, returning `None` when the
    /// query memory budget does not allow allocating it.
    fn ensure_entries(&self) -> Option<&[AtomicU64]> {
        let block = self.entries.get_or_init(|| {
            let covered = self.covered;
            if !has_place_for_each(covered, &self.allocator) {
                return None;
            }
            let alloc_len = covered.checked_add(1)?;
            let alloc_bytes = alloc_len.checked_mul(size_of::<AtomicU64>())?;
            match Block::zeroed(alloc_bytes, &self.allocator) {
                Ok(block) => Some(block),
                Err(_) => {
                    let _ = crate::allocator::take_last_alloc_error();
                    None
                }
            }
        });
        block.as_ref().map(|b| {
            let len = b.size() / size_of::<AtomicU64>();
            // SAFETY: `b` holds `len` aligned `AtomicU64` entries.
            unsafe { slice::from_raw_parts(b.ptr() as *const AtomicU64, len) }
        })
    }

    /// Initializes reverse symbol mapping once when the probe side exposes a [`SymbolMap`] with
    /// substantially more symbols than the build side.
    ///
    /// # Safety
    /// As for [`RowsBySymbol::search`].
    #[cold]
    unsafe fn init_reverse(&self, finder: Finder) -> KernelResult<&ReverseState> {
        if let Some(state) = self.reverse.get() {
            return Ok(state);
        }
        let _guard = self
            .reverse_init
            .lock()
            .unwrap_or_else(PoisonError::into_inner);
        if let Some(state) = self.reverse.get() {
            return Ok(state);
        }
        let built = unsafe { self.build_reverse(finder) }?;
        Ok(self.reverse.get_or_init(|| built))
    }

    /// # Safety
    /// As for [`RowsBySymbol::search`].
    #[cold]
    unsafe fn build_reverse(&self, finder: Finder) -> KernelResult<ReverseState> {
        let Finder { table, keys, own, stride, tier } = finder;
        if !own.has_symbol_map() {
            return Ok(ReverseState::Forward);
        }
        let own_count = own.count() as usize;
        let build_count = keys.key_count();
        if own_count == 0 || build_count.saturating_mul(4) >= own_count {
            return Ok(ReverseState::Forward);
        }
        // SAFETY: forwarded to the caller.
        let Some(probe_map) = (unsafe { own.symbol_map() })? else {
            return Ok(ReverseState::Forward);
        };
        // Look up NULL once in the build index.
        let null_word = [NULL_KEY as i64 as u64];
        let null_hash = [hash_word(null_word[0])];
        let mut null_row = [MISSING];
        // SAFETY: forwarded to the caller.
        unsafe {
            table.index.search::<u32, _>(
                tier,
                &null_word,
                &null_hash,
                stride,
                table.is_large,
                Entries(&mut null_row),
            )?;
        }
        let null_entry = null_row[0];
        let up_to = own.count();

        if build_count <= COMPACT_MAX_BUILD {
            let mut compact = match CompactRows::new(
                build_count.saturating_mul(2),
                null_entry,
                up_to,
                &self.allocator,
            ) {
                Ok(map) => map,
                Err(err) if err.is_out_of_memory() => return Ok(ReverseState::Forward),
                Err(err) => return Err(err),
            };
            let mut batch_build = [0u32; GROUP];
            let mut batch_len = 0usize;
            let mut err: Option<KernelResult<()>> = None;
            let flush = |build_keys: &[u32], compact: &mut CompactRows| -> KernelResult<()> {
                let n = build_keys.len();
                let mut texts = [None; GROUP];
                // SAFETY: `keys.symbols()` is valid for the build execution.
                unsafe { keys.symbols().units_of(build_keys, &mut texts[..n]) }?;
                let mut probe_keys = [-1i32; GROUP];
                probe_map.find_all(&texts[..n], &mut probe_keys[..n], -1)?;
                let mut matched_probe = [0u32; GROUP];
                let mut matched_words = [0u64; GROUP];
                let mut matched_hashes = [0u64; GROUP];
                let mut matched_len = 0usize;
                for i in 0..n {
                    let pk = probe_keys[i];
                    if pk >= 0 && (pk as u32) < up_to {
                        let w = build_keys[i] as i32 as i64 as u64;
                        matched_probe[matched_len] = pk as u32;
                        matched_words[matched_len] = w;
                        matched_hashes[matched_len] = hash_word(w);
                        matched_len += 1;
                    }
                }
                if matched_len == 0 {
                    return Ok(());
                }
                let mut rows = [MISSING; GROUP];
                // SAFETY: forwarded to the caller.
                unsafe {
                    table.index.search::<u32, _>(
                        tier,
                        &matched_words[..matched_len],
                        &matched_hashes[..matched_len],
                        stride,
                        table.is_large,
                        Entries(&mut rows[..matched_len]),
                    )?;
                }
                for i in 0..matched_len {
                    if rows[i] > MISSING {
                        compact.insert(matched_probe[i], rows[i]);
                    }
                }
                Ok(())
            };
            keys.for_each_key(|bk| {
                if err.is_some() {
                    return;
                }
                batch_build[batch_len] = bk;
                batch_len += 1;
                if batch_len == GROUP {
                    if let Err(e) = flush(&batch_build[..batch_len], &mut compact) {
                        err = Some(Err(e));
                    }
                    batch_len = 0;
                }
            });
            if let Some(e) = err {
                e?;
            }
            if batch_len > 0 {
                flush(&batch_build[..batch_len], &mut compact)?;
            }
            return Ok(ReverseState::Compact(compact));
        }

        // Larger build side still much smaller than probe dictionary: populate dense `entries`.
        let Some(entries) = self.ensure_entries() else {
            return Ok(ReverseState::Forward);
        };
        entries[0].store(null_entry, Ordering::Relaxed);
        let mut batch_build = [0u32; GROUP];
        let mut batch_len = 0usize;
        let mut err: Option<KernelResult<()>> = None;
        let flush = |build_keys: &[u32]| -> KernelResult<()> {
            let n = build_keys.len();
            let mut texts = [None; GROUP];
            // SAFETY: `keys.symbols()` is valid for the build execution.
            unsafe { keys.symbols().units_of(build_keys, &mut texts[..n]) }?;
            let mut probe_keys = [-1i32; GROUP];
            probe_map.find_all(&texts[..n], &mut probe_keys[..n], -1)?;
            let mut matched_probe = [0u32; GROUP];
            let mut matched_words = [0u64; GROUP];
            let mut matched_hashes = [0u64; GROUP];
            let mut matched_len = 0usize;
            for i in 0..n {
                let pk = probe_keys[i];
                if pk >= 0 && (pk as u32) < up_to {
                    let w = build_keys[i] as i32 as i64 as u64;
                    matched_probe[matched_len] = pk as u32;
                    matched_words[matched_len] = w;
                    matched_hashes[matched_len] = hash_word(w);
                    matched_len += 1;
                }
            }
            if matched_len == 0 {
                return Ok(());
            }
            let mut rows = [MISSING; GROUP];
            // SAFETY: forwarded to the caller.
            unsafe {
                table.index.search::<u32, _>(
                    tier,
                    &matched_words[..matched_len],
                    &matched_hashes[..matched_len],
                    stride,
                    table.is_large,
                    Entries(&mut rows[..matched_len]),
                )?;
            }
            for i in 0..matched_len {
                if rows[i] > MISSING {
                    entry_of(entries, matched_probe[i] as u64).store(rows[i], Ordering::Relaxed);
                }
            }
            Ok(())
        };
        keys.for_each_key(|bk| {
            if err.is_some() {
                return;
            }
            batch_build[batch_len] = bk;
            batch_len += 1;
            if batch_len == GROUP {
                if let Err(e) = flush(&batch_build[..batch_len]) {
                    err = Some(Err(e));
                }
                batch_len = 0;
            }
        });
        if let Some(e) = err {
            e?;
        }
        if batch_len > 0 {
            flush(&batch_build[..batch_len])?;
        }
        Ok(ReverseState::Populated { up_to })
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
        let Finder { table, stride, own, .. } = finder;
        let reverse = match self.reverse.get() {
            Some(state) => state,
            // SAFETY: forwarded to the caller.
            None => unsafe { self.init_reverse(finder) }?,
        };
        let asks_for_rows = table.is_large && !matches!(table.index, Index::Set(_));
        // an address that is there, for a row that is not
        let there = words.as_ptr() as u64;
        let mut entries = [UNKNOWN; CHUNK];
        let mut at = 0;
        let mut pos = 0;
        match reverse {
            ReverseState::Compact(compact) => {
                let own_count = own.count();
                while pos < words.len() {
                    let end = (pos + CHUNK).min(words.len());
                    let chunk = &words[pos..end];
                    let out = &mut entries[..chunk.len()];
                    let mut has_unknown = false;
                    for (entry, &word) in out.iter_mut().zip(chunk) {
                        *entry = compact.get(word, own_count);
                        has_unknown |= *entry == UNKNOWN;
                    }
                    if has_unknown {
                        // SAFETY: forwarded to the caller.
                        unsafe { self.resolve_direct(chunk, out, finder) }?;
                    }
                    if asks_for_rows {
                        for &entry in out.iter() {
                            prefetch_row(
                                select_unpredictable(entry > MISSING, entry, there),
                                stride,
                            );
                        }
                    }
                    for &entry in out.iter() {
                        // SAFETY: the room is checked, and each row comes once.
                        unsafe { found.put(at, entry, entry > MISSING) };
                        at += 1;
                    }
                    pos = end;
                }
                return Ok(found);
            }
            ReverseState::Populated { up_to } => {
                let all = self.entries();
                let up_to = *up_to as u64;
                while pos < words.len() {
                    let end = (pos + CHUNK).min(words.len());
                    let chunk = &words[pos..end];
                    let out = &mut entries[..chunk.len()];
                    let mut has_unknown = false;
                    for (entry, &word) in out.iter_mut().zip(chunk) {
                        let loaded = entry_of(all, word).load(Ordering::Relaxed);
                        // Any key below `up_to` not populated during reverse build is MISSING.
                        *entry = select_unpredictable(
                            loaded == UNKNOWN && word < up_to,
                            MISSING,
                            loaded,
                        );
                        has_unknown |= *entry == UNKNOWN;
                    }
                    if has_unknown {
                        // Only resolve keys `>= up_to` appended after reverse build; keys `< up_to`
                        // with `UNKNOWN` are known MISSING and must not be looked up by text.
                        // SAFETY: forwarded to the caller.
                        unsafe { self.look_up_from(&words[pos..], up_to, finder) }?;
                        for (entry, &word) in out.iter_mut().zip(chunk) {
                            if *entry == UNKNOWN {
                                *entry = entry_of(all, word).load(Ordering::Relaxed);
                            }
                        }
                    }
                    if asks_for_rows {
                        for &entry in out.iter() {
                            prefetch_row(
                                select_unpredictable(entry > MISSING, entry, there),
                                stride,
                            );
                        }
                    }
                    for &entry in out.iter() {
                        // SAFETY: the room is checked, and each row comes once.
                        unsafe { found.put(at, entry, entry > MISSING) };
                        at += 1;
                    }
                    pos = end;
                }
                return Ok(found);
            }
            ReverseState::Forward => {}
        }

        if self.ensure_entries().is_none() {
            // Memory limit prevented allocating a dense array and reverse lookup was not selected:
            // translate each chunk directly in GROUP-sized batches without caching.
            while pos < words.len() {
                let end = (pos + CHUNK).min(words.len());
                let chunk = &words[pos..end];
                let out = &mut entries[..chunk.len()];
                out.fill(UNKNOWN);
                // SAFETY: forwarded to the caller.
                unsafe { self.resolve_direct(chunk, out, finder) }?;
                if asks_for_rows {
                    for &entry in out.iter() {
                        prefetch_row(select_unpredictable(entry > MISSING, entry, there), stride);
                    }
                }
                for &entry in out.iter() {
                    // SAFETY: the room is checked, and each row comes once.
                    unsafe { found.put(at, entry, entry > MISSING) };
                    at += 1;
                }
                pos = end;
            }
            return Ok(found);
        }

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

    /// Translates `UNKNOWN` entries directly into `out` without needing a dense `entries` table.
    ///
    /// # Safety
    /// As for [`RowsBySymbol::search`].
    #[cold]
    unsafe fn resolve_direct(
        &self,
        chunk: &[u64],
        out: &mut [u64],
        finder: Finder,
    ) -> KernelResult<()> {
        let Finder { table, keys, own, stride, tier } = finder;
        let mut own_keys = [0u32; GROUP];
        let mut positions = [0usize; GROUP];
        let mut i = 0;
        while i < chunk.len() {
            let mut count = 0;
            while i < chunk.len() && count < GROUP {
                if out[i] == UNKNOWN {
                    own_keys[count] = chunk[i] as u32;
                    positions[count] = i;
                    count += 1;
                }
                i += 1;
            }
            if count == 0 {
                break;
            }
            let mut others = [0i32; GROUP];
            let mut rows = [MISSING; GROUP];
            // SAFETY: forwarded to the caller.
            unsafe {
                keys.translate(own, &own_keys[..count], &mut others[..count])?;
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
            for j in 0..count {
                out[positions[j]] = rows[j];
            }
        }
        Ok(())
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
        // SAFETY: forwarded to the caller.
        unsafe { self.look_up_from(words, 0, finder) }
    }

    /// Looks up those of `words` with `word >= min_key` whose entry is unknown.
    ///
    /// # Safety
    /// As for [`RowsBySymbol::search`].
    #[cold]
    unsafe fn look_up_from(&self, words: &[u64], min_key: u64, finder: Finder) -> KernelResult<()> {
        let Finder { table, keys, own, stride, tier } = finder;
        let entries = self.entries();
        let mut words = words.iter();
        loop {
            // one that comes for the first time may be here twice, but in no later group
            let mut own_keys = [0; GROUP];
            let mut count = 0;
            let is_unknown = |word: &&u64| {
                **word >= min_key && entry_of(entries, **word).load(Ordering::Relaxed) == UNKNOWN
            };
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
        let Some(Some(block)) = self.entries.get() else {
            return &[];
        };
        let count = block.size() / size_of::<AtomicU64>();
        // SAFETY: the block holds so many of them, from its start, a multiple of 16.
        unsafe { slice::from_raw_parts(block.ptr() as *const _, count) }
    }
}

/// The entry of the key `word`: that of NULL for one that the dictionary lacks.
#[inline(always)]
fn entry_of(entries: &[AtomicU64], word: u64) -> &AtomicU64 {
    let at = word.wrapping_add(1) as usize;
    // SAFETY: the place is one of the entries, of which the first is always there.
    unsafe { entries.get_unchecked(select_unpredictable(at < entries.len(), at, 0)) }
}
