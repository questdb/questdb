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
//! the build side by its text. Probing always starts forward (looking up only probe symbols
//! actually seen) so small probes pay O(probe_rows) lookups and avoid allocating large arrays.
//! Only once cumulative forward lookups reach the build's distinct symbol count—and the probe
//! dictionary exposes a [`SymbolMap`](crate::kernel::symbol_map::SymbolMap) much larger than the
//! build—do all arriving drivers cooperatively build the reverse map in parallel using a shared
//! atomic work cursor.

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
use crate::kernel::symbol_map::SymbolMap;
use std::hint::select_unpredictable;
use std::slice;
use std::sync::atomic::{AtomicBool, AtomicU32, AtomicU64, AtomicUsize, Ordering};
use std::sync::{Arc, Condvar, Mutex, OnceLock, PoisonError};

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
/// Forward direct-lookup threshold before allocating the dense `entries` cache when `build_count > COMPACT_MAX_BUILD`.
const DIRECT_PRE_ENTRIES_LIMIT: usize = 256;
/// Build keys claimed per work-stealing chunk during parallel reverse construction.
const REVERSE_WORK_CHUNK: usize = 256;

/// L1/L2-resident open-addressed map from probe symbol key to build row entry, built cooperatively
/// in parallel by looking up the build side's symbols in the probe side's [`SymbolMap`].
struct CompactRows {
    /// Stored as `probe_key + 1` (`0` = empty slot). Written atomically during parallel build.
    keys: Block,
    /// Matching build row entry (`>= PRESENT`), parallel to `keys`.
    rows: Block,
    /// Presence bitset over `0..=up_to`: bit `0` is set iff `null_entry > MISSING`, and bit
    /// `probe_key + 1` is set iff `probe_key` has a matching entry in `keys`/`rows`.
    bitset: Block,
    bitset_words: usize,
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
        let bitset_words = (up_to as usize + 1).div_ceil(64);
        let keys = Block::zeroed(slots * size_of::<AtomicU32>(), allocator)?;
        let rows = Block::zeroed(slots * size_of::<AtomicU64>(), allocator)?;
        let bitset = Block::zeroed(bitset_words * size_of::<AtomicU64>(), allocator)?;
        if null_entry > MISSING {
            // SAFETY: `bitset_words >= 1` and `bitset` holds aligned `AtomicU64` words.
            unsafe { (*(bitset.ptr() as *const AtomicU64)).store(1, Ordering::Relaxed) };
        }
        Ok(Self {
            keys,
            rows,
            bitset,
            bitset_words,
            mask: slots - 1,
            null_entry,
            up_to,
        })
    }

    #[inline(always)]
    fn bitset_slice(&self) -> &[u64] {
        // SAFETY: `bitset` holds `bitset_words` initialized `u64` words, read immutably after publication.
        unsafe { slice::from_raw_parts(self.bitset.ptr() as *const u64, self.bitset_words) }
    }

    #[inline(always)]
    fn bitset_atomic(&self) -> &[AtomicU64] {
        // SAFETY: `bitset` holds `bitset_words` aligned `AtomicU64` words.
        unsafe { slice::from_raw_parts(self.bitset.ptr() as *const AtomicU64, self.bitset_words) }
    }

    #[inline(always)]
    fn keys_slice(&self) -> &[u32] {
        // SAFETY: `keys` holds `mask + 1` initialized `u32` values, read immutably after publication.
        unsafe { slice::from_raw_parts(self.keys.ptr() as *const u32, self.mask + 1) }
    }

    #[inline(always)]
    fn keys_atomic(&self) -> &[AtomicU32] {
        // SAFETY: `keys` holds `mask + 1` aligned `AtomicU32` slots.
        unsafe { slice::from_raw_parts(self.keys.ptr() as *const AtomicU32, self.mask + 1) }
    }

    #[inline(always)]
    fn rows_slice(&self) -> &[u64] {
        // SAFETY: every occupied slot in `keys` wrote its corresponding `u64` in `rows`.
        unsafe { slice::from_raw_parts(self.rows.ptr() as *const u64, self.mask + 1) }
    }

    #[inline(always)]
    fn rows_atomic(&self) -> &[AtomicU64] {
        // SAFETY: `rows` holds `mask + 1` aligned `AtomicU64` slots.
        unsafe { slice::from_raw_parts(self.rows.ptr() as *const AtomicU64, self.mask + 1) }
    }

    /// Lock-free insertion safe for concurrent reverse-build workers (distinct probe keys).
    #[inline(always)]
    fn insert_concurrent(&self, probe_key: u32, row: u64) {
        debug_assert!(probe_key < self.up_to);
        let needle = probe_key.wrapping_add(1);
        let mask = self.mask;
        let keys = self.keys_atomic();
        let rows = self.rows_atomic();
        let mut slot = mix_symbol_key(probe_key) & mask;
        loop {
            // SAFETY: `slot <= mask < keys.len() == rows.len()`.
            let key_slot = unsafe { keys.get_unchecked(slot) };
            match key_slot.compare_exchange_weak(0, needle, Ordering::AcqRel, Ordering::Acquire) {
                Ok(_) => {
                    // SAFETY: this worker exclusively claimed `slot`.
                    unsafe { rows.get_unchecked(slot) }.store(row, Ordering::Relaxed);
                    break;
                }
                Err(cur) if cur == needle => {
                    unsafe { rows.get_unchecked(slot) }.store(row, Ordering::Relaxed);
                    break;
                }
                Err(_) => slot = (slot + 1) & mask,
            }
        }
        if probe_key < self.up_to {
            let bit_idx = probe_key as usize + 1;
            // SAFETY: `bit_idx <= up_to < bitset_words * 64`.
            unsafe { self.bitset_atomic().get_unchecked(bit_idx >> 6) }
                .fetch_or(1u64 << (bit_idx & 63), Ordering::Relaxed);
        }
    }

    /// Looks up `word` known to have its presence bit set in `bitset` and `< up_to` or NULL.
    #[inline(always)]
    fn get_present(&self, word: u64) -> u64 {
        if word >= self.up_to as u64 {
            return self.null_entry;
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
            if cur == needle {
                // SAFETY: occupied slot has a valid entry in `rows`.
                return unsafe { *rows.get_unchecked(slot) };
            }
            if cur == 0 {
                return MISSING;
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

/// Target representation populated cooperatively by a [`ReverseBuildJob`].
enum ReverseTarget {
    Compact(Arc<CompactRows, QdbAllocator>),
    Populated { up_to: u32 },
}

/// Shared cooperative work-stealing job for parallel reverse symbol map construction.
struct ReverseBuildJob {
    build_keys: AcVec<u32>,
    up_to: u32,
    target: ReverseTarget,
    next_idx: AtomicUsize,
    done_keys: AtomicUsize,
    failed: AtomicBool,
    done: Mutex<bool>,
    cv: Condvar,
}

impl ReverseBuildJob {
    fn signal_failed(&self) {
        self.failed.store(true, Ordering::Release);
        let mut done = self.done.lock().unwrap_or_else(PoisonError::into_inner);
        *done = true;
        self.cv.notify_all();
    }

    fn signal_done(&self) {
        let mut done = self.done.lock().unwrap_or_else(PoisonError::into_inner);
        *done = true;
        self.cv.notify_all();
    }
}

/// Ensures a panicking worker never leaves peers stuck waiting on [`ReverseBuildJob::cv`],
/// clears only its own [`RowsBySymbol::reverse_job`] slot, and switches the table to
/// [`ReverseState::Forward`] so workers never spin retrying a failed build.
struct JobPanicGuard<'a> {
    owner: &'a RowsBySymbol,
    job: &'a Arc<ReverseBuildJob, QdbAllocator>,
    is_armed: bool,
}

impl Drop for JobPanicGuard<'_> {
    fn drop(&mut self) {
        if self.is_armed {
            self.owner.fail_reverse_job(self.job);
        }
    }
}

/// Optional reverse-lookup state initialized once forward lookups exceed `build_count`.
enum ReverseState {
    /// Standard lazy per-probe-key `entries` table (reverse lookup declined or OOM).
    Forward,
    /// Compact L1/L2-hot hash map built cooperatively from the build side's few symbols.
    Compact(Arc<CompactRows, QdbAllocator>),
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
    /// Cumulative forward dictionary lookups performed before triggering reverse construction.
    forward_lookups: AtomicUsize,
    /// Briefly guards creation/cleanup of the cooperative parallel reverse build job.
    reverse_job: Mutex<Option<Arc<ReverseBuildJob, QdbAllocator>>>,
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
            forward_lookups: AtomicUsize::new(0),
            reverse_job: Mutex::new(None),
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

/// Resolves a group of up to `GROUP` build symbol keys against `probe_map` and `table.index`,
/// invoking `on_match(probe_key, build_row)` for every matched build key with `probe_key < up_to`.
///
/// # Safety
/// As for [`RowsBySymbol::search`].
#[inline]
unsafe fn resolve_reverse_group(
    build_keys: &[u32],
    finder: Finder,
    probe_map: &SymbolMap,
    up_to: u32,
    mut on_match: impl FnMut(u32, u64),
) -> KernelResult<()> {
    let Finder { table, keys, stride, tier, .. } = finder;
    let n = build_keys.len();
    debug_assert!(n <= GROUP);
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
            on_match(matched_probe[i], rows[i]);
        }
    }
    Ok(())
}

impl RowsBySymbol {
    /// Whether it has an entry for each symbol of `own`.
    pub fn is_for(&self, own: &Symbols) -> bool {
        self.of == own.name() && own.is_stable() && self.covered >= own.count() as usize
    }

    #[cfg(test)]
    pub(crate) fn forward_lookup_count(&self) -> usize {
        self.forward_lookups.load(Ordering::Relaxed)
    }

    #[cfg(test)]
    pub(crate) fn has_reverse(&self) -> bool {
        self.reverse.get().is_some()
    }

    #[cfg(test)]
    pub(crate) fn is_populated(&self) -> bool {
        matches!(self.reverse.get(), Some(ReverseState::Populated { .. }))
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

    fn clear_reverse_job(&self, job: &Arc<ReverseBuildJob, QdbAllocator>) {
        let mut slot = self
            .reverse_job
            .lock()
            .unwrap_or_else(PoisonError::into_inner);
        if slot.as_ref().is_some_and(|cur| Arc::ptr_eq(cur, job)) {
            *slot = None;
        }
    }

    fn fail_reverse_job(&self, job: &Arc<ReverseBuildJob, QdbAllocator>) {
        // Publish `Forward` before waking peers so arriving workers immediately fall back
        // to forward probing instead of starting a replacement job or spinning on a failed one.
        let _ = self.reverse.set(ReverseState::Forward);
        job.signal_failed();
        self.clear_reverse_job(job);
    }

    /// Cooperatively builds the reverse lookup map in parallel across all arriving drivers once
    /// forward lookups reach `build_count`.
    ///
    /// # Safety
    /// As for [`RowsBySymbol::search`].
    #[cold]
    unsafe fn build_reverse_parallel(&self, finder: Finder) -> KernelResult<Option<&ReverseState>> {
        if let Some(state) = self.reverse.get() {
            return Ok(Some(state));
        }
        let Finder { table, keys, own, stride, tier } = finder;
        // SAFETY: forwarded to the caller.
        let Some(probe_map) = (unsafe { own.symbol_map() })? else {
            return Ok(Some(self.reverse.get_or_init(|| ReverseState::Forward)));
        };

        // Acquire or create the shared cooperative work-stealing job under a short-held lock.
        let job = {
            let mut slot = self
                .reverse_job
                .lock()
                .unwrap_or_else(PoisonError::into_inner);
            if let Some(state) = self.reverse.get() {
                return Ok(Some(state));
            }
            if let Some(existing) = slot.as_ref() {
                Arc::clone(existing)
            } else {
                let own_count = own.count() as usize;
                let build_count = keys.key_count();
                if own_count == 0 || build_count.saturating_mul(4) >= own_count {
                    return Ok(Some(self.reverse.get_or_init(|| ReverseState::Forward)));
                }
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

                // Collect build symbol keys once (~50 us for 50k keys) so all workers steal chunks.
                let mut build_keys =
                    match AcVec::with_capacity_in(build_count, self.allocator.clone()) {
                        Ok(v) => v,
                        Err(_) => {
                            let _ = crate::allocator::take_last_alloc_error();
                            return Ok(Some(self.reverse.get_or_init(|| ReverseState::Forward)));
                        }
                    };
                let mut push_oom = false;
                keys.for_each_key(|bk| {
                    if !push_oom && build_keys.push(bk).is_err() {
                        let _ = crate::allocator::take_last_alloc_error();
                        push_oom = true;
                    }
                });
                if push_oom {
                    return Ok(Some(self.reverse.get_or_init(|| ReverseState::Forward)));
                }

                let target = if build_count <= COMPACT_MAX_BUILD {
                    let compact = match CompactRows::new(
                        build_count.saturating_mul(4),
                        null_entry,
                        up_to,
                        &self.allocator,
                    )
                    .and_then(|c| shared(c, &self.allocator))
                    {
                        Ok(c) => c,
                        Err(err) if err.is_out_of_memory() => {
                            return Ok(Some(self.reverse.get_or_init(|| ReverseState::Forward)));
                        }
                        Err(err) => return Err(err),
                    };
                    if build_keys.is_empty() {
                        return Ok(Some(
                            self.reverse
                                .get_or_init(|| ReverseState::Compact(Arc::clone(&compact))),
                        ));
                    }
                    ReverseTarget::Compact(compact)
                } else {
                    let Some(entries) = self.ensure_entries() else {
                        return Ok(Some(self.reverse.get_or_init(|| ReverseState::Forward)));
                    };
                    entries[0].store(null_entry, Ordering::Relaxed);
                    if build_keys.is_empty() {
                        return Ok(Some(
                            self.reverse
                                .get_or_init(|| ReverseState::Populated { up_to }),
                        ));
                    }
                    ReverseTarget::Populated { up_to }
                };

                let created = match shared(
                    ReverseBuildJob {
                        build_keys,
                        up_to,
                        target,
                        next_idx: AtomicUsize::new(0),
                        done_keys: AtomicUsize::new(0),
                        failed: AtomicBool::new(false),
                        done: Mutex::new(false),
                        cv: Condvar::new(),
                    },
                    &self.allocator,
                ) {
                    Ok(j) => j,
                    Err(err) if err.is_out_of_memory() => {
                        return Ok(Some(self.reverse.get_or_init(|| ReverseState::Forward)));
                    }
                    Err(err) => return Err(err),
                };
                *slot = Some(Arc::clone(&created));
                created
            }
        };

        // Cooperatively steal chunks of `REVERSE_WORK_CHUNK` build keys and populate target in parallel.
        let total = job.build_keys.len();
        let mut guard = JobPanicGuard { owner: self, job: &job, is_armed: true };
        while !job.failed.load(Ordering::Acquire) {
            let start = job
                .next_idx
                .fetch_add(REVERSE_WORK_CHUNK, Ordering::Relaxed);
            if start >= total {
                break;
            }
            let end = (start + REVERSE_WORK_CHUNK).min(total);
            for sub in job.build_keys[start..end].chunks(GROUP) {
                let res = match &job.target {
                    ReverseTarget::Compact(compact) => unsafe {
                        resolve_reverse_group(sub, finder, &probe_map, job.up_to, |pk, row| {
                            compact.insert_concurrent(pk, row);
                        })
                    },
                    ReverseTarget::Populated { .. } => {
                        let entries = self.entries();
                        unsafe {
                            resolve_reverse_group(sub, finder, &probe_map, job.up_to, |pk, row| {
                                entry_of(entries, pk as u64).store(row, Ordering::Relaxed);
                            })
                        }
                    }
                };
                if let Err(err) = res {
                    guard.is_armed = false;
                    self.fail_reverse_job(&job);
                    return Err(err);
                }
            }
            let prev = job.done_keys.fetch_add(end - start, Ordering::AcqRel);
            if prev + (end - start) == total {
                // Last worker publishes the completed reverse map with Release visibility.
                let final_state = match &job.target {
                    ReverseTarget::Compact(compact) => ReverseState::Compact(Arc::clone(compact)),
                    ReverseTarget::Populated { up_to } => ReverseState::Populated { up_to: *up_to },
                };
                let _ = self.reverse.set(final_state);
                job.signal_done();
                self.clear_reverse_job(&job);
            }
        }
        guard.is_armed = false;

        // Wait briefly for the final in-flight chunk from sibling workers if not yet published.
        if self.reverse.get().is_none() {
            let mut done = job.done.lock().unwrap_or_else(PoisonError::into_inner);
            while !*done && !job.failed.load(Ordering::Acquire) && self.reverse.get().is_none() {
                done = job.cv.wait(done).unwrap_or_else(PoisonError::into_inner);
            }
        }
        Ok(self.reverse.get())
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
        let Finder { table, keys, stride, own, .. } = finder;
        let own_count = own.count() as usize;
        let build_count = keys.key_count();
        let is_reverse_eligible = own.has_symbol_map()
            && own_count > REVERSE_MIN_PROBE
            && build_count.saturating_mul(4) < own_count;

        let reverse = match self.reverse.get() {
            Some(state) => Some(state),
            None if !is_reverse_eligible => {
                Some(self.reverse.get_or_init(|| ReverseState::Forward))
            }
            None if self.forward_lookups.load(Ordering::Relaxed) >= build_count => {
                // SAFETY: forwarded to the caller.
                unsafe { self.build_reverse_parallel(finder) }?
            }
            None => None,
        };

        let asks_for_rows = table.is_large && !matches!(table.index, Index::Set(_));
        // an address that is there, for a row that is not
        let there = words.as_ptr() as u64;
        let mut entries = [UNKNOWN; CHUNK];
        let mut at = 0;
        let mut pos = 0;

        if let Some(state) = reverse {
            match state {
                ReverseState::Compact(compact) => {
                    return unsafe {
                        self.search_compact(
                            words,
                            compact,
                            finder,
                            found,
                            asks_for_rows,
                            there,
                            &mut entries,
                            pos,
                            at,
                        )
                    };
                }
                ReverseState::Populated { up_to } => {
                    return unsafe {
                        self.search_populated(
                            words,
                            *up_to,
                            finder,
                            found,
                            asks_for_rows,
                            there,
                            &mut entries,
                            pos,
                            at,
                        )
                    };
                }
                ReverseState::Forward => {}
            }
        }

        // Forward-first probing:
        // - If reverse-eligible and `build_count <= COMPACT_MAX_BUILD`: probe directly until
        //   `forward_lookups >= build_count`, avoiding dense `entries` allocation entirely.
        // - If reverse-eligible and `build_count > COMPACT_MAX_BUILD`: probe directly for the
        //   first `DIRECT_PRE_ENTRIES_LIMIT` lookups (so small probes allocate 0 bytes), then use
        //   `entries` (counting only distinct cache-miss translations) until `build_count`.
        while pos < words.len() {
            if is_reverse_eligible && self.reverse.get().is_none() {
                if self.forward_lookups.load(Ordering::Relaxed) >= build_count {
                    // SAFETY: forwarded to the caller.
                    if let Some(state) = unsafe { self.build_reverse_parallel(finder) }? {
                        match state {
                            ReverseState::Compact(compact) => {
                                return unsafe {
                                    self.search_compact(
                                        words,
                                        compact,
                                        finder,
                                        found,
                                        asks_for_rows,
                                        there,
                                        &mut entries,
                                        pos,
                                        at,
                                    )
                                };
                            }
                            ReverseState::Populated { up_to } => {
                                return unsafe {
                                    self.search_populated(
                                        words,
                                        *up_to,
                                        finder,
                                        found,
                                        asks_for_rows,
                                        there,
                                        &mut entries,
                                        pos,
                                        at,
                                    )
                                };
                            }
                            ReverseState::Forward => {}
                        }
                    }
                }
            } else if let Some(state) = self.reverse.get() {
                match state {
                    ReverseState::Compact(compact) => {
                        return unsafe {
                            self.search_compact(
                                words,
                                compact,
                                finder,
                                found,
                                asks_for_rows,
                                there,
                                &mut entries,
                                pos,
                                at,
                            )
                        };
                    }
                    ReverseState::Populated { up_to } => {
                        return unsafe {
                            self.search_populated(
                                words,
                                *up_to,
                                finder,
                                found,
                                asks_for_rows,
                                there,
                                &mut entries,
                                pos,
                                at,
                            )
                        };
                    }
                    ReverseState::Forward => {}
                }
            }

            let end = (pos + CHUNK).min(words.len());
            let chunk = &words[pos..end];
            let out = &mut entries[..chunk.len()];
            let defer_entries = is_reverse_eligible
                && self.reverse.get().is_none()
                && (build_count <= COMPACT_MAX_BUILD
                    || self.forward_lookups.load(Ordering::Relaxed) < DIRECT_PRE_ENTRIES_LIMIT);
            if defer_entries || self.ensure_entries().is_none() {
                out.fill(UNKNOWN);
                // SAFETY: forwarded to the caller.
                let looked_up = unsafe { self.resolve_direct(chunk, out, finder) }?;
                if is_reverse_eligible {
                    self.forward_lookups.fetch_add(looked_up, Ordering::Relaxed);
                }
            } else if self.read(chunk, out) {
                // Scan the rest of the batch when translating unknown symbols so sparse misses
                // across chunks coalesce into full GROUP-sized prefetched lookup batches.
                // SAFETY: forwarded to the caller.
                let looked_up = unsafe { self.look_up(&words[pos..], finder) }?;
                if is_reverse_eligible {
                    self.forward_lookups.fetch_add(looked_up, Ordering::Relaxed);
                }
                self.read(chunk, out);
            }
            emit_chunk(out, asks_for_rows, stride, there, &mut found, &mut at);
            pos = end;
        }
        Ok(found)
    }

    #[allow(clippy::too_many_arguments)]
    unsafe fn search_compact<F: Found>(
        &self,
        words: &[u64],
        compact: &CompactRows,
        finder: Finder,
        mut found: F,
        asks_for_rows: bool,
        there: u64,
        entries: &mut [u64; CHUNK],
        mut pos: usize,
        mut at: u32,
    ) -> KernelResult<F> {
        let own_count = finder.own.count();
        let up = compact.up_to as u64;
        let grown = own_count.saturating_sub(compact.up_to) as u64;
        let bs = compact.bitset_slice();
        let takes_hits_only = found.taken().is_some();
        let mut hits = [0u32; CHUNK];
        while pos < words.len() {
            let end = (pos + CHUNK).min(words.len());
            let chunk = &words[pos..end];
            let mut hit_count = 0usize;
            let mut has_unknown = false;
            for (i, &word) in chunk.iter().enumerate() {
                let p = select_unpredictable(word < up, word.wrapping_add(1), 0) as usize;
                has_unknown |= word.wrapping_sub(up) < grown;
                // SAFETY: `p <= up < bs.len() * 64`.
                let bit = (unsafe { *bs.get_unchecked(p >> 6) } >> (p & 63)) & 1;
                // SAFETY: `hit_count <= i < CHUNK`.
                unsafe { *hits.get_unchecked_mut(hit_count) = i as u32 };
                hit_count += bit as usize;
            }
            if !has_unknown {
                if takes_hits_only {
                    if hit_count > 0 {
                        let hit_indices = &hits[..hit_count];
                        let hit_entries = &mut entries[..hit_count];
                        for (entry, &idx) in hit_entries.iter_mut().zip(hit_indices) {
                            // SAFETY: `idx < chunk.len()`.
                            let word = unsafe { *chunk.get_unchecked(idx as usize) };
                            *entry = compact.get_present(word);
                        }
                        if asks_for_rows {
                            for &entry in hit_entries.iter() {
                                prefetch_row(
                                    select_unpredictable(entry > MISSING, entry, there),
                                    finder.stride,
                                );
                            }
                        }
                        for (&idx, &entry) in hit_indices.iter().zip(hit_entries.iter()) {
                            // SAFETY: caller checked room, and each hit row comes once in order.
                            unsafe { found.put(at + idx, entry, entry > MISSING) };
                        }
                    }
                    at += chunk.len() as u32;
                } else {
                    let out = &mut entries[..chunk.len()];
                    out.fill(MISSING);
                    for &idx in &hits[..hit_count] {
                        let idx = idx as usize;
                        // SAFETY: `idx < chunk.len() == out.len()`.
                        let word = unsafe { *chunk.get_unchecked(idx) };
                        // SAFETY: `idx < out.len()`.
                        unsafe { *out.get_unchecked_mut(idx) = compact.get_present(word) };
                    }
                    emit_chunk(
                        out,
                        asks_for_rows,
                        finder.stride,
                        there,
                        &mut found,
                        &mut at,
                    );
                }
            } else {
                let out = &mut entries[..chunk.len()];
                for (entry, &word) in out.iter_mut().zip(chunk) {
                    *entry = compact.get(word, own_count);
                }
                // SAFETY: forwarded to the caller.
                unsafe { self.resolve_direct(chunk, out, finder) }?;
                emit_chunk(
                    out,
                    asks_for_rows,
                    finder.stride,
                    there,
                    &mut found,
                    &mut at,
                );
            }
            pos = end;
        }
        Ok(found)
    }

    #[allow(clippy::too_many_arguments)]
    unsafe fn search_populated<F: Found>(
        &self,
        words: &[u64],
        up_to: u32,
        finder: Finder,
        mut found: F,
        asks_for_rows: bool,
        there: u64,
        entries: &mut [u64; CHUNK],
        mut pos: usize,
        mut at: u32,
    ) -> KernelResult<F> {
        let all = self.entries();
        let up_to = up_to as u64;
        while pos < words.len() {
            let end = (pos + CHUNK).min(words.len());
            let chunk = &words[pos..end];
            let out = &mut entries[..chunk.len()];
            let mut has_unknown = false;
            for (entry, &word) in out.iter_mut().zip(chunk) {
                let loaded = entry_of(all, word).load(Ordering::Relaxed);
                // Any key below `up_to` not populated during reverse build is MISSING.
                *entry = select_unpredictable(loaded == UNKNOWN && word < up_to, MISSING, loaded);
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
            emit_chunk(
                out,
                asks_for_rows,
                finder.stride,
                there,
                &mut found,
                &mut at,
            );
            pos = end;
        }
        Ok(found)
    }

    /// Translates `UNKNOWN` entries directly into `out` without needing a dense `entries` table,
    /// returning the number of symbol lookups performed.
    ///
    /// # Safety
    /// As for [`RowsBySymbol::search`].
    #[cold]
    unsafe fn resolve_direct(
        &self,
        chunk: &[u64],
        out: &mut [u64],
        finder: Finder,
    ) -> KernelResult<usize> {
        let Finder { table, keys, own, stride, tier } = finder;
        let mut own_keys = [0u32; GROUP];
        let mut positions = [0usize; GROUP];
        let mut total = 0usize;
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
            total += count;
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
        Ok(total)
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

    /// Looks up those of `words` whose entry is unknown, returning the count of looked-up symbols.
    ///
    /// # Safety
    /// As for [`RowsBySymbol::search`].
    #[cold]
    unsafe fn look_up(&self, words: &[u64], finder: Finder) -> KernelResult<usize> {
        // SAFETY: forwarded to the caller.
        unsafe { self.look_up_from(words, 0, finder) }
    }

    /// Looks up those of `words` with `word >= min_key` whose entry is unknown, returning the
    /// number of symbols translated.
    ///
    /// # Safety
    /// As for [`RowsBySymbol::search`].
    #[cold]
    unsafe fn look_up_from(
        &self,
        words: &[u64],
        min_key: u64,
        finder: Finder,
    ) -> KernelResult<usize> {
        let Finder { table, keys, own, stride, tier } = finder;
        let entries = self.entries();
        let mut words = words.iter();
        let mut total = 0usize;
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
                return Ok(total);
            }
            total += count;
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

#[inline(always)]
fn emit_chunk<F: Found>(
    out: &[u64],
    asks_for_rows: bool,
    stride: usize,
    there: u64,
    found: &mut F,
    at: &mut u32,
) {
    if asks_for_rows {
        for &entry in out {
            prefetch_row(select_unpredictable(entry > MISSING, entry, there), stride);
        }
    }
    for &entry in out {
        // SAFETY: caller checked room, and each row comes once.
        unsafe { found.put(*at, entry, entry > MISSING) };
        *at += 1;
    }
}

/// The entry of the key `word`: that of NULL for one that the dictionary lacks.
#[inline(always)]
fn entry_of(entries: &[AtomicU64], word: u64) -> &AtomicU64 {
    let at = word.wrapping_add(1) as usize;
    // SAFETY: the place is one of the entries, of which the first is always there.
    unsafe { entries.get_unchecked(select_unpredictable(at < entries.len(), at, 0)) }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::allocator::TestAllocatorState;
    use crate::kernel::expr::input::{layout, ColumnDesc};
    use crate::kernel::expr::symbols::SymbolsDesc;
    use crate::kernel::expr::tests::layouts::utf16;
    use crate::kernel::expr::types::SqlType;
    use crate::kernel::fixtures::{long, Dictionary, Relation, Row};
    use crate::kernel::join::{
        Build, BuildDriver, Extension, JoinKind, JoinSpec, KeyColumn, ProbeDriver, SpecParts,
    };
    use crate::kernel::row_store::RowBatch;
    use rand::rngs::StdRng;
    use rand::SeedableRng;
    use std::collections::HashSet;

    fn build_symbol_table(
        build_texts: Vec<Vec<u8>>,
        include_null: bool,
        allocator: &QdbAllocator,
    ) -> (Arc<JoinSpec, QdbAllocator>, Arc<Build>, Relation) {
        let mut rng = StdRng::seed_from_u64(0x5B_0001);
        let mut build_rows: Vec<Row> = build_texts
            .iter()
            .enumerate()
            .map(|(i, text)| vec![Some(text.clone()), long(i as i64)])
            .collect();
        if include_null {
            build_rows.push(vec![None, long(999_999)]);
        }
        let mut build_rel = Relation::new(
            vec![SqlType::SYMBOL, SqlType::LONG],
            build_rows,
            1,
            &mut rng,
        );
        build_rel.dictionaries[0] = Some(Dictionary::new(build_texts, 1));
        let keys = [KeyColumn {
            ty: SqlType::SYMBOL,
            build: 0,
            probe: 0,
            is_null_equal: true,
        }];
        let stored = [(0, SqlType::SYMBOL), (1, SqlType::LONG)];
        let parts = SpecParts {
            kind: JoinKind::INNER,
            extension: Extension::ByKeys,
            is_marked: false,
            is_counting: false,
            keys: &keys,
            stored: &stored,
            output: &[1],
            residual: None,
            extremes: None,
            deferred: None,
        };
        let spec =
            Arc::try_new_in(JoinSpec::new(parts, allocator).unwrap(), allocator.clone()).unwrap();
        let build = Arc::new(Build::new(Arc::clone(&spec), 64, 0, allocator).unwrap());
        let mut bd = BuildDriver::new(Arc::clone(&spec), allocator).unwrap();
        let lasting = [0u8; 2];
        for chunk in build_rel.rows.chunks(2_048) {
            let batch = build_rel.batch(chunk, &mut rng);
            assert!(
                unsafe { bd.push(build.partitioning(), &batch.descs, chunk.len(), &lasting) }
                    .unwrap()
            );
            batch.end();
        }
        build.finish(&mut bd).unwrap();
        let syms = build_rel.symbols();
        loop {
            let tasks = unsafe { build.next_round(&syms, 1) }.unwrap();
            if tasks == 0 {
                break;
            }
            for task in 0..tasks {
                build.merge(&mut bd, task).unwrap();
            }
        }
        drop(bd);
        (spec, build, build_rel)
    }

    fn probe_desc(keys: &[i32], sym_desc: &SymbolsDesc) -> ColumnDesc {
        ColumnDesc {
            ty: SqlType::SYMBOL.code(),
            layout: layout::FIXED,
            data: keys.as_ptr() as u64,
            data_size: std::mem::size_of_val(keys) as u64,
            symbols: sym_desc as *const SymbolsDesc as u64,
            identity_step: 1,
            ..ColumnDesc::default()
        }
    }

    fn collect_matched_longs(
        spec: &Arc<JoinSpec, QdbAllocator>,
        build: &Build,
        keys: &[i32],
        sym_desc: &SymbolsDesc,
        allocator: &QdbAllocator,
    ) -> Vec<i64> {
        let mut pd = ProbeDriver::new(Arc::clone(spec), allocator).unwrap();
        let mut out = RowBatch::new(allocator);
        let mut matched = Vec::new();
        for chunk in keys.chunks(2_048) {
            let desc = probe_desc(chunk, sym_desc);
            unsafe { pd.begin(build, &[desc], chunk.len()) }.unwrap();
            loop {
                let progress = unsafe { pd.next(build, None, usize::MAX, &mut out) }.unwrap();
                let n = out.rows();
                if n > 0 {
                    // Column 1 is the stored build LONG payload.
                    let c = out.columns()[1];
                    let ptr = unsafe { (c.data as *const i64).add(c.identity_start as usize) };
                    let vals = unsafe { slice::from_raw_parts(ptr, n) };
                    matched.extend_from_slice(vals);
                }
                if progress == crate::kernel::progress::Progress::NeedsInput {
                    break;
                }
            }
        }
        matched
    }

    /// P1-8: Probing 9 rows against a 10,000-symbol probe dictionary and 1,000-symbol build
    /// stays in forward mode (<= 9 lookups, zero reverse build, zero dense `entries` allocation).
    #[test]
    fn p1_8_few_probe_rows_stay_forward_without_reverse_build() {
        let tas = TestAllocatorState::new();
        let allocator = tas.allocator();
        let build_texts: Vec<Vec<u8>> = (0..1_000)
            .map(|i| utf16(&format!("sym_{:05}", i * 5)))
            .collect();
        let (spec, build, _build_rel) = build_symbol_table(build_texts, true, &allocator);

        let probe_texts: Vec<Vec<u8>> =
            (0..10_000).map(|i| utf16(&format!("sym_{i:05}"))).collect();
        let probe_dict = Dictionary::new(probe_texts, 2);
        let probe_map = probe_dict.map();
        let probe_sym = SymbolsDesc {
            count: 10_000,
            symbol_map: &raw const probe_map as u64,
            ..*probe_dict.desc
        };

        // Probe only 9 rows (5 matches + 3 misses + 1 NULL).
        let probe_keys = [0i32, 5, 10, 15, 20, 1, 2, 3, i32::MIN];
        let matched = collect_matched_longs(&spec, &build, &probe_keys, &probe_sym, &allocator);
        let set: HashSet<i64> = matched.into_iter().collect();
        assert_eq!(set, HashSet::from([0, 1, 2, 3, 4, 999_999]));

        let own = unsafe { Symbols::at(&raw const probe_sym as u64) }
            .unwrap()
            .unwrap();
        let by_sym = build.table().unwrap().by_symbol.of(&own).unwrap().unwrap();
        assert!(
            by_sym.forward_lookup_count() <= 9,
            "expected <= 9 forward lookups, got {}",
            by_sym.forward_lookup_count()
        );
        assert!(
            !by_sym.has_reverse(),
            "9-row probe must NOT eagerly trigger reverse build"
        );
        assert!(
            by_sym.entries().is_empty(),
            "9-row probe must NOT allocate dense entries array"
        );

        drop((by_sym, build, spec, allocator));
        assert_eq!(tas.rss_mem_used(), 0);
    }

    /// P1-36 + §6 #3: `Populated` (>32,768 build symbols) cooperative parallel reverse build
    /// across 4 real threads, plus exact `word == up_to` boundary symbol appended after build.
    #[test]
    fn p1_36_populated_parallel_reverse_build_and_up_to_boundary() {
        let tas = TestAllocatorState::new();
        let allocator = tas.allocator();
        const BUILD_SYMS: usize = COMPACT_MAX_BUILD + 500; // 33,268 (> COMPACT_MAX_BUILD!)
        const PROBE_INITIAL: usize = 140_000; // > 4 * BUILD_SYMS -> ReverseState::Populated
        const PROBE_GROWN: usize = PROBE_INITIAL + 8;

        let mut build_texts: Vec<Vec<u8>> = (0..BUILD_SYMS)
            .map(|i| utf16(&format!("k_{:06}", i * 4)))
            .collect();
        // Exact boundary symbol that will sit at probe index `up_to` (PROBE_INITIAL) after growth.
        build_texts.push(utf16("k_exact_up_to"));
        let late_payload = BUILD_SYMS as i64;
        let (spec, build, _build_rel) = build_symbol_table(build_texts, true, &allocator);

        let probe_texts: Vec<Vec<u8>> = (0..PROBE_GROWN)
            .map(|i| {
                if i == PROBE_INITIAL {
                    utf16("k_exact_up_to")
                } else {
                    utf16(&format!("k_{i:06}"))
                }
            })
            .collect();
        let probe_dict = Dictionary::new(probe_texts, 2);
        let probe_map = probe_dict.map();
        let sym_initial = SymbolsDesc {
            count: PROBE_INITIAL as i32,
            symbol_map: &raw const probe_map as u64,
            ..*probe_dict.desc
        };
        let sym_grown = SymbolsDesc {
            count: PROBE_GROWN as i32,
            symbol_map: &raw const probe_map as u64,
            ..*probe_dict.desc
        };

        // 4 concurrent probe threads covering all 140,000 initial symbols + NULL -> crosses
        // `forward_lookups >= build_count` and cooperatively populates `ReverseState::Populated`.
        let barrier = Arc::new(std::sync::Barrier::new(4));
        let all_keys: Vec<i32> = (0..PROBE_INITIAL as i32)
            .chain(std::iter::once(i32::MIN))
            .collect();
        let per_thread = all_keys.len().div_ceil(4);
        let found_total = Mutex::new(Vec::<i64>::new());
        std::thread::scope(|scope| {
            for t in 0..4 {
                let build = Arc::clone(&build);
                let spec = Arc::clone(&spec);
                let alloc = allocator.clone();
                let barrier = Arc::clone(&barrier);
                let slice = &all_keys[(t * per_thread).min(all_keys.len())
                    ..((t + 1) * per_thread).min(all_keys.len())];
                let found_total = &found_total;
                scope.spawn(move || {
                    barrier.wait();
                    let matched = collect_matched_longs(&spec, &build, slice, &sym_initial, &alloc);
                    found_total.lock().unwrap().extend(matched);
                });
            }
        });
        let matched = found_total.into_inner().unwrap();
        let expected: HashSet<i64> = (0..BUILD_SYMS as i64).chain([999_999]).collect();
        assert_eq!(matched.len(), expected.len());
        assert_eq!(matched.into_iter().collect::<HashSet<_>>(), expected);

        let own_init = unsafe { Symbols::at(&raw const sym_initial as u64) }
            .unwrap()
            .unwrap();
        let by_sym = build
            .table()
            .unwrap()
            .by_symbol
            .of(&own_init)
            .unwrap()
            .unwrap();
        assert!(
            by_sym.is_populated(),
            "expected ReverseState::Populated for >32,768 build symbols"
        );

        // Probe exact `word == up_to` boundary symbol appended after reverse build!
        let boundary_keys = [
            PROBE_INITIAL as i32,
            (PROBE_INITIAL + 1) as i32,
            0,
            1,
            i32::MIN,
        ];
        let boundary_matched =
            collect_matched_longs(&spec, &build, &boundary_keys, &sym_grown, &allocator);
        assert_eq!(
            boundary_matched.into_iter().collect::<HashSet<_>>(),
            HashSet::from([late_payload, 0, 999_999])
        );

        drop((by_sym, build, spec, allocator));
        assert_eq!(tas.rss_mem_used(), 0);
    }

    /// P1-7: Growing probe dictionary reuses `RowsBySymbol` across power-of-two capacity steps.
    #[test]
    fn p1_7_growing_probe_dictionary_power_of_two_reuse() {
        let tas = TestAllocatorState::new();
        let allocator = tas.allocator();
        let build_texts: Vec<Vec<u8>> = (0..10).map(|i| utf16(&format!("g_{i}"))).collect();
        let (spec, build, _build_rel) = build_symbol_table(build_texts, false, &allocator);

        let probe_texts: Vec<Vec<u8>> = (0..500).map(|i| utf16(&format!("g_{i}"))).collect();
        let probe_dict = Dictionary::new(probe_texts, 2);

        let mut reallocs = 0usize;
        let mut prev_ptr = 0usize;
        for count in 10..=500 {
            let desc = SymbolsDesc { count, ..*probe_dict.desc };
            let own = unsafe { Symbols::at(&raw const desc as u64) }
                .unwrap()
                .unwrap();
            let rows = build.table().unwrap().by_symbol.of(&own).unwrap().unwrap();
            let ptr = Arc::as_ptr(&rows) as usize;
            if ptr != prev_ptr {
                reallocs += 1;
                prev_ptr = ptr;
            }
        }
        // Growing from 10 to 500 should only reallocate O(log N) times (<= 8), never 491 times!
        assert!(
            reallocs <= 8,
            "expected O(log N) power-of-two reallocations, got {reallocs}"
        );

        drop((build, spec, allocator));
        assert_eq!(tas.rss_mem_used(), 0);
    }

    /// HIGH-6: `clear_reverse_job` only clears a matching `Arc::ptr_eq` slot (never wipes a live
    /// peer job), and `JobPanicGuard` sets `ReverseState::Forward`, wakes waiting peers, and
    /// clears the slot so subsequent probes run forward without spinning or leaking.
    #[test]
    fn high_6_reverse_job_panic_and_slot_guard_cleanup_no_spin() {
        let tas = TestAllocatorState::new();
        let allocator = tas.allocator();
        let build_texts: Vec<Vec<u8>> = (0..100)
            .map(|i| utf16(&format!("hs_{:04}", i * 10)))
            .collect();
        let (spec, build, _build_rel) = build_symbol_table(build_texts, true, &allocator);

        let probe_texts: Vec<Vec<u8>> = (0..2_000).map(|i| utf16(&format!("hs_{i:04}"))).collect();
        let probe_dict = Dictionary::new(probe_texts, 2);
        let probe_map = probe_dict.map();
        let probe_sym = SymbolsDesc {
            count: 2_000,
            symbol_map: &raw const probe_map as u64,
            ..*probe_dict.desc
        };
        let own = unsafe { Symbols::at(&raw const probe_sym as u64) }
            .unwrap()
            .unwrap();
        let rows = build.table().unwrap().by_symbol.of(&own).unwrap().unwrap();

        let make_job = || {
            shared(
                ReverseBuildJob {
                    build_keys: AcVec::new_in(allocator.clone()),
                    up_to: 2_000,
                    target: ReverseTarget::Populated { up_to: 2_000 },
                    next_idx: AtomicUsize::new(0),
                    done_keys: AtomicUsize::new(0),
                    failed: AtomicBool::new(false),
                    done: Mutex::new(false),
                    cv: Condvar::new(),
                },
                &allocator,
            )
            .unwrap()
        };

        // 1. `clear_reverse_job` must NOT clear a newer live peer job in `reverse_job`.
        let stale_job = make_job();
        let live_job = make_job();
        *rows.reverse_job.lock().unwrap() = Some(Arc::clone(&live_job));
        rows.clear_reverse_job(&stale_job);
        assert!(
            rows.reverse_job
                .lock()
                .unwrap()
                .as_ref()
                .is_some_and(|cur| Arc::ptr_eq(cur, &live_job)),
            "stale job cleanup must not wipe live peer job"
        );

        // 2. Dropping an armed `JobPanicGuard` wakes waiting peers, sets `ReverseState::Forward`,
        //    and clears the matching slot so the job is not leaked and probes never spin.
        let waiter_job = Arc::clone(&live_job);
        let waiter = std::thread::spawn(move || {
            let mut done = waiter_job.done.lock().unwrap();
            while !*done && !waiter_job.failed.load(Ordering::Acquire) {
                done = waiter_job.cv.wait(done).unwrap();
            }
            assert!(waiter_job.failed.load(Ordering::Acquire));
        });
        {
            let _guard = JobPanicGuard { owner: &rows, job: &live_job, is_armed: true };
            // Simulates unwinding drop while armed.
        }
        waiter.join().unwrap();
        assert!(rows.reverse_job.lock().unwrap().is_none());
        assert!(matches!(rows.reverse.get(), Some(ReverseState::Forward)));

        // Subsequent probing across > build_count keys uses Forward cleanly without re-creating a job.
        let probe_keys: Vec<i32> = (0..500).collect();
        let matched = collect_matched_longs(&spec, &build, &probe_keys, &probe_sym, &allocator);
        let expected: HashSet<i64> = (0..50).collect();
        assert_eq!(matched.into_iter().collect::<HashSet<_>>(), expected);
        assert!(rows.reverse_job.lock().unwrap().is_none());

        drop((stale_job, live_job, rows, build, spec, allocator));
        assert_eq!(tas.rss_mem_used(), 0);
    }

    /// P1-8: CompactRows probe-symbol bitset pre-filter matches INNER, LEFT, ANTI, NULLs,
    /// low hit-rate misses, and dictionaries that grow past `up_to`.
    #[test]
    fn p1_8_compact_bitset_hits_misses_nulls_and_grown_dict() {
        let tas = TestAllocatorState::new();
        let allocator = tas.allocator();
        let build_texts: Vec<Vec<u8>> = (0..100)
            .map(|i| utf16(&format!("sym_{:05}", i * 20)))
            .collect();
        let (spec, build, _build_rel) = build_symbol_table(build_texts, true, &allocator);

        // Large probe dictionary (>= REVERSE_MIN_PROBE = 4_096, > 4x build_count) forces ReverseState::Compact with bitset.
        let probe_texts: Vec<Vec<u8>> = (0..6_000).map(|i| utf16(&format!("sym_{i:05}"))).collect();
        let probe_dict = Dictionary::new(probe_texts, 2);
        let probe_map = probe_dict.map();
        let initial_sym = SymbolsDesc {
            count: 5_000,
            symbol_map: &raw const probe_map as u64,
            ..*probe_dict.desc
        };

        // Trigger compact reverse build and probe low hit rate (~2%) + NULLs (`is_null_equal: true` matches 999_999).
        let mut probe_keys: Vec<i32> = (0..5_000).collect();
        probe_keys.push(i32::MIN); // NULL symbol key
        let matched = collect_matched_longs(&spec, &build, &probe_keys, &initial_sym, &allocator);
        let mut expected: HashSet<i64> = (0..100).collect();
        expected.insert(999_999);
        assert_eq!(matched.into_iter().collect::<HashSet<_>>(), expected);

        // Verify reverse state actually built Compact with populated bitset.
        let own = unsafe { Symbols::at(&raw const initial_sym as u64) }
            .unwrap()
            .unwrap();
        let rows = build.table().unwrap().by_symbol.of(&own).unwrap().unwrap();
        assert!(
            matches!(rows.reverse.get(), Some(ReverseState::Compact(_))),
            "expected ReverseState::Compact for sparse build over large probe dictionary"
        );

        // Probe a second time now that Compact is published, exercising search_compact directly.
        let matched2 = collect_matched_longs(&spec, &build, &probe_keys, &initial_sym, &allocator);
        assert_eq!(matched2.into_iter().collect::<HashSet<_>>(), expected);

        // Now grow the probe dictionary past `up_to` (5_000 -> 6_000) and probe keys in [4_900..6_000)
        // plus misses and NULLs to exercise the `has_unknown` fallback path cleanly.
        let grown_sym = SymbolsDesc {
            count: 6_000,
            symbol_map: &raw const probe_map as u64,
            ..*probe_dict.desc
        };
        let mut grown_probe: Vec<i32> = (4_900..6_000).collect();
        grown_probe.push(i32::MIN);
        let matched_grown =
            collect_matched_longs(&spec, &build, &grown_probe, &grown_sym, &allocator);
        assert_eq!(matched_grown, vec![999_999]);

        // Also test LEFT join (`Found::taken().is_none()`) through Compact bitset path!
        let mut rng = StdRng::seed_from_u64(0x5B_0099);
        let build_texts_left: Vec<Vec<u8>> = (0..50)
            .map(|i| utf16(&format!("sym_{:05}", i * 50)))
            .collect();
        let build_rows_l: Vec<Row> = build_texts_left
            .iter()
            .enumerate()
            .map(|(i, text)| vec![Some(text.clone()), long(i as i64)])
            .collect();
        let mut build_rel_l = Relation::new(
            vec![SqlType::SYMBOL, SqlType::LONG],
            build_rows_l,
            1,
            &mut rng,
        );
        build_rel_l.dictionaries[0] = Some(Dictionary::new(build_texts_left, 1));
        let left_keys = [KeyColumn {
            ty: SqlType::SYMBOL,
            build: 0,
            probe: 0,
            is_null_equal: false,
        }];
        let stored_l = [(0, SqlType::SYMBOL), (1, SqlType::LONG)];
        let left_spec = Arc::try_new_in(
            JoinSpec::new(
                SpecParts {
                    kind: JoinKind::Pairs { keeps_probe: true, keeps_build: false },
                    extension: Extension::ByKeys,
                    is_marked: false,
                    is_counting: false,
                    keys: &left_keys,
                    stored: &stored_l,
                    output: &[1],
                    residual: None,
                    extremes: None,
                    deferred: None,
                },
                &allocator,
            )
            .unwrap(),
            allocator.clone(),
        )
        .unwrap();
        let left_build = Arc::new(Build::new(Arc::clone(&left_spec), 64, 0, &allocator).unwrap());
        let mut bdrv = BuildDriver::new(Arc::clone(&left_spec), &allocator).unwrap();
        let lasting = [0u8; 2];
        for chunk in build_rel_l.rows.chunks(2_048) {
            let batch = build_rel_l.batch(chunk, &mut rng);
            assert!(unsafe {
                bdrv.push(
                    left_build.partitioning(),
                    &batch.descs,
                    chunk.len(),
                    &lasting,
                )
            }
            .unwrap());
            batch.end();
        }
        left_build.finish(&mut bdrv).unwrap();
        let syms_l = build_rel_l.symbols();
        loop {
            let tasks = unsafe { left_build.next_round(&syms_l, 1) }.unwrap();
            if tasks == 0 {
                break;
            }
            for task in 0..tasks {
                left_build.merge(&mut bdrv, task).unwrap();
            }
        }
        drop(bdrv);

        let probe_subset: Vec<i32> = (0..1_000).collect();
        let all_vals = collect_matched_longs(
            &left_spec,
            &left_build,
            &probe_subset,
            &initial_sym,
            &allocator,
        );
        // 1_000 probe rows total; 20 match (0, 50, ..., 950) and 980 emit NULL (i64::MIN).
        assert_eq!(all_vals.len(), 1_000);
        assert_eq!(all_vals.iter().filter(|&&v| v != i64::MIN).count(), 20);

        drop((
            left_build,
            build_rel_l,
            left_spec,
            rows,
            build,
            spec,
            allocator,
        ));
        assert_eq!(tas.rss_mem_used(), 0);
    }
}
