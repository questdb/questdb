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

//! Two-tier `SYMBOL` acceleration for runtime filters.
//!
//! - **Same dictionary fast path**: if the probe column shares the build dictionary's stable
//!   identity (`Symbols::name()`) and the build's `seen` symbol bitset was captured
//!   (`<= 65_536` symbols = `<= 8 KiB`), probes test `build_seen[sym_id]` directly with 0% FPP
//!   and zero text lookups.
//! - **Tier 1 (eager probe-ID dense bitset)**: for a stable probe dictionary with
//!   `<= TIER1_MAX_SYMBOLS` (`65_536`) entries, translates every probe symbol once into a dense
//!   `probe_sym_id` bitset (`<= 8 KiB`, L1-resident) by checking each symbol's canonical UTF-8
//!   against the filter's exact values (0% FPP!) or prefix Min/Max + Split Bloom. If 0 probe
//!   symbols match, sets `all_miss = true` so probing short-circuits in O(1)!
//! - **Tier 2 (lazy atomic cache)**: for huge stable probe dictionaries (`> 65_536` entries),
//!   allocates a lock-free atomic byte cache (`0 = unknown, 1 = miss, 2 = hit`) populated lazily
//!   on first encounter of each `sym_id` (mirroring `join/by_symbol.rs`).
//! - **OOM & unstable dictionary fallback**: if cache allocation hits OOM or the probe dictionary
//!   is unstable (`NO_GENERATION`), probes each row directly via canonical UTF-8 against Min/Max
//!   and Split Bloom with zero allocation and zero errors!

use crate::allocator::{take_last_alloc_error, AcVec, QdbAllocator};
use crate::kernel::error::KernelResult;
use crate::kernel::expr::symbols::Symbols;
use crate::kernel::expr::view::{Encoding, Utf16};
use crate::kernel::hash::hash_var;
use crate::kernel::held::shared;
use crate::kernel::key_columns::{has_place_for_each, Name};
use crate::kernel::lists::{Excess, Renew};
use crate::kernel::row_store::Block;
use crate::kernel::runtime_filter::bloom::WordBloom;
use crate::kernel::runtime_filter::minmax::{utf16_bytes_to_canonical_utf8, ExactValues, MinMax};
use std::hint::select_unpredictable;
use std::simd::cmp::{SimdPartialEq, SimdPartialOrd};
use std::simd::{i32x16, u32x16};
use std::slice;
use std::sync::atomic::{AtomicU8, Ordering};
use std::sync::{Arc, Mutex, PoisonError};

/// Maximum probe symbol table size for Tier 1 eager dense bitset (`65_536` symbols = `8 KiB`).
pub const TIER1_MAX_SYMBOLS: usize = 65_536;

/// Maximum build symbol count for retaining the owned same-dictionary `seen` bitset (`8 KiB`).
pub const SAME_DICT_MAX_SYMBOLS: usize = 65_536;

const STATE_UNKNOWN: u8 = 0;
const STATE_MISS: u8 = 1;
const STATE_HIT: u8 = 2;

/// Cached probe-dictionary translation shared lock-free across all probe drivers.
pub enum ProbeSymbolCache {
    /// Tier 1: dense bitset over `0..symbol_count` (`<= 8 KiB`), built eagerly once per probe
    /// dictionary. `all_miss` is true when zero probe symbols matched the filter.
    Dense {
        name: Name,
        symbol_count: u32,
        all_miss: bool,
        words: AcVec<u64>,
    },
    /// Tier 2: lazy lock-free atomic per-ID cache (`0 = unknown, 1 = miss, 2 = hit`) for huge
    /// probe dictionaries (`> 65_536` symbols).
    Lazy {
        name: Name,
        symbol_count: u32,
        entries: Block,
    },
}

impl ProbeSymbolCache {
    #[inline(always)]
    fn is_for(&self, probe: &Symbols) -> bool {
        if !probe.is_stable() {
            return false;
        }
        match self {
            Self::Dense { name, symbol_count, .. } => {
                // Shared dictionaries add keys asynchronously and must never use an eager Dense
                // snapshot.
                !probe.is_shared() && *name == probe.name() && *symbol_count >= probe.count()
            }
            Self::Lazy { name, symbol_count, .. } => {
                *name == probe.name() && *symbol_count >= probe.count()
            }
        }
    }

    /// Probes up to 64 `SYMBOL` `i32` keys using a dense bitset of `bitset_count` symbols over a
    /// probe dictionary of `probe_count` symbols, using `u32x16` SIMD range masks and branchless
    /// clamped bitset loads.
    #[inline(always)]
    pub fn probe_dense_word(
        words: &[u64],
        bitset_count: u32,
        probe_count: u32,
        keys: &[i32],
        pass_null: bool,
    ) -> u64 {
        let len = keys.len().min(64);
        let slice = &keys[..len];
        let max_bits = (words.len() as u64).saturating_mul(64).min(u32::MAX as u64) as u32;
        let limit = bitset_count.min(probe_count).min(max_bits);
        let (mut in_range, mut null_mask) = (0u64, 0u64);
        if len == 64 {
            let vlimit = u32x16::splat(limit);
            let vprobe = u32x16::splat(probe_count);
            let vnull = i32x16::splat(i32::MIN);
            for (i, ch) in slice.as_chunks::<16>().0.iter().enumerate() {
                let vi = i32x16::from_array(*ch);
                let vu = u32x16::from_array(ch.map(|k| k as u32));
                // Any negative ID (`k as u32 >= 0x8000_0000 >= probe_count`) or `>= probe_count`
                // reads as NULL in QuestDB; `& !is_null` guards even `probe_count == u32::MAX`.
                let is_null = vi.simd_eq(vnull) | vu.simd_ge(vprobe);
                let ok = vu.simd_lt(vlimit) & !is_null;
                in_range |= ok.to_bitmask() << (i * 16);
                if pass_null {
                    null_mask |= is_null.to_bitmask() << (i * 16);
                }
            }
        } else {
            for (i, &k) in slice.iter().enumerate() {
                let ku = k as u32;
                if k == i32::MIN || ku >= probe_count {
                    if pass_null {
                        null_mask |= 1u64 << i;
                    }
                } else if ku < limit {
                    in_range |= 1u64 << i;
                }
            }
        }
        if in_range == 0 || words.is_empty() {
            return null_mask;
        }
        let words_ptr = words.as_ptr();
        let mut hits = 0u64;
        if in_range.count_ones() <= 16 {
            let mut rem = in_range;
            while rem != 0 {
                let i = rem.trailing_zeros() as usize;
                rem &= rem - 1;
                // SAFETY: `in_range` lanes satisfy `(k as u32) < limit <= bitset_count`, so
                // `(k >> 6) < words.len()`.
                unsafe {
                    let k = *slice.get_unchecked(i) as u32;
                    let w = *words_ptr.add((k >> 6) as usize);
                    hits |= ((w >> (k & 63)) & 1) << i;
                }
            }
            return hits | null_mask;
        }
        let mut i = 0usize;
        while i + 4 <= len {
            // SAFETY: `i + 3 < len <= slice.len()`, `words` is non-empty, and out-of-range lanes
            // clamp to word 0 and are cleared by `& in_range`.
            unsafe {
                let k0 = *slice.get_unchecked(i) as u32;
                let k1 = *slice.get_unchecked(i + 1) as u32;
                let k2 = *slice.get_unchecked(i + 2) as u32;
                let k3 = *slice.get_unchecked(i + 3) as u32;
                let idx0 = select_unpredictable(k0 < limit, (k0 >> 6) as usize, 0);
                let idx1 = select_unpredictable(k1 < limit, (k1 >> 6) as usize, 0);
                let idx2 = select_unpredictable(k2 < limit, (k2 >> 6) as usize, 0);
                let idx3 = select_unpredictable(k3 < limit, (k3 >> 6) as usize, 0);
                let b0 = (*words_ptr.add(idx0) >> (k0 & 63)) & 1;
                let b1 = (*words_ptr.add(idx1) >> (k1 & 63)) & 1;
                let b2 = (*words_ptr.add(idx2) >> (k2 & 63)) & 1;
                let b3 = (*words_ptr.add(idx3) >> (k3 & 63)) & 1;
                hits |= (b0 | (b1 << 1) | (b2 << 2) | (b3 << 3)) << i;
            }
            i += 4;
        }
        while i < len {
            // SAFETY: `i < len <= slice.len()` and `words` is non-empty.
            unsafe {
                let k = *slice.get_unchecked(i) as u32;
                let idx = select_unpredictable(k < limit, (k >> 6) as usize, 0);
                hits |= ((*words_ptr.add(idx) >> (k & 63)) & 1) << i;
            }
            i += 1;
        }
        (hits & in_range) | null_mask
    }

    /// Probes up to 64 `SYMBOL` `i32` keys using a Tier 2 lazy atomic cache, populating unknown
    /// entries on demand from `probe_symbols`.
    ///
    /// # Safety
    /// `probe_symbols` is valid and matches this cache's dictionary.
    #[inline]
    #[allow(clippy::too_many_arguments)]
    pub unsafe fn probe_lazy_word(
        entries: &Block,
        symbol_count: u32,
        probe_symbols: &Symbols,
        keys: &[i32],
        pass_null: bool,
        minmax: &MinMax,
        exact: &ExactValues,
        bloom: Option<&WordBloom>,
        utf8_buf: &mut AcVec<u8>,
    ) -> KernelResult<u64> {
        let len = keys.len().min(64);
        let live_count = probe_symbols.count().min(symbol_count);
        let is_shared = probe_symbols.is_shared();
        // SAFETY: `entries` holds `symbol_count` initialized `AtomicU8` bytes.
        let table = unsafe {
            slice::from_raw_parts(entries.ptr() as *const AtomicU8, symbol_count as usize)
        };
        let mut mask = 0u64;
        for (i, &k) in keys.iter().take(len).enumerate() {
            // Always check live `probe_symbols.count()` first so a shrunk dictionary never reads
            // or poisons stale cache slots.
            let hit = if k == i32::MIN || (k as u32) >= live_count {
                pass_null
            } else {
                let idx = k as usize;
                let slot = &table[idx];
                let mut state = slot.load(Ordering::Relaxed);
                if state == STATE_UNKNOWN {
                    // For FLAG_SHARED dictionaries, an unassigned slot may receive its text later;
                    // never cache a miss/null for a slot without a text yet.
                    // SAFETY: forwarded to the caller; `0 <= k < live_count <= probe_symbols.count()`.
                    if is_shared && !unsafe { probe_symbols.has_text(k) } {
                        if pass_null {
                            mask |= 1u64 << i;
                        }
                        continue;
                    }
                    // SAFETY: forwarded to the caller.
                    let text = unsafe { probe_symbols.text(k) }?;
                    let matched = if text.is_null() {
                        pass_null
                    } else {
                        // SAFETY: `text` is a valid non-NULL UTF-16 view into `probe_symbols`.
                        let units = Utf16::bytes(unsafe { text.units::<Utf16>() });
                        if utf16_bytes_to_canonical_utf8(units, utf8_buf).is_err() {
                            let _ = take_last_alloc_error();
                            // Sound OOM fallback: pass without poisoning the shared cache entry.
                            mask |= 1u64 << i;
                            continue;
                        }
                        match_utf8_bytes(utf8_buf, minmax, exact, bloom)
                    };
                    state = if matched { STATE_HIT } else { STATE_MISS };
                    slot.store(state, Ordering::Relaxed);
                }
                state == STATE_HIT
            };
            mask |= (hit as u64) << i;
        }
        Ok(mask)
    }
}

/// Evaluates a single non-NULL canonical UTF-8 byte slice against exact values / MinMax / Bloom.
#[inline(always)]
pub fn match_utf8_bytes(
    utf8: &[u8],
    minmax: &MinMax,
    exact: &ExactValues,
    bloom: Option<&WordBloom>,
) -> bool {
    if exact.is_valid() && exact.count() > 0 {
        return exact.contains_utf8(utf8);
    }
    if !minmax.contains_utf8(utf8) {
        return false;
    }
    match bloom {
        Some(bloom) if bloom.is_active() => bloom.probe_hash(hash_var(utf8)),
        _ => true,
    }
}

/// Per-filter `SYMBOL` cache state stored inside `RuntimeFilter`.
pub struct SymbolFilterCache {
    /// Stable identity of the build dictionary, if captured.
    build_name: Option<Name>,
    /// Number of symbols covered by `build_seen` (0 if not captured).
    build_count: u32,
    /// Owned copy of build's `seen` symbol ID bitset for O(1) same-dictionary probing.
    build_seen: AcVec<u64>,
    /// Per-probe-dictionary translated caches (`Tier 1` dense bitset or `Tier 2` lazy atomic
    /// cache), shared safely across all concurrent probe drivers.
    probe_caches: Mutex<AcVec<Arc<ProbeSymbolCache, QdbAllocator>>>,
}

impl Renew for SymbolFilterCache {
    fn renew(&mut self, excess: &mut Excess) {
        self.build_name = None;
        self.build_count = 0;
        self.build_seen.renew(excess);
        self.probe_caches
            .get_mut()
            .unwrap_or_else(PoisonError::into_inner)
            .renew(excess);
    }
}

impl SymbolFilterCache {
    pub fn new(allocator: &QdbAllocator) -> Self {
        Self {
            build_name: None,
            build_count: 0,
            build_seen: AcVec::new_in(allocator.clone()),
            probe_caches: Mutex::new(AcVec::new_in(allocator.clone())),
        }
    }

    pub fn clear(&mut self) {
        self.build_name = None;
        self.build_count = 0;
        self.build_seen.clear();
        self.probe_caches
            .get_mut()
            .unwrap_or_else(PoisonError::into_inner)
            .clear();
    }

    pub fn clear_and_free(&mut self) {
        self.build_name = None;
        self.build_count = 0;
        let allocator = self.build_seen.allocator().clone();
        self.build_seen = AcVec::new_in(allocator.clone());
        *self
            .probe_caches
            .get_mut()
            .unwrap_or_else(PoisonError::into_inner) = AcVec::new_in(allocator);
    }

    /// Captures the build dictionary's stable identity and (when unique, non-shared, and
    /// `count <= SAME_DICT_MAX_SYMBOLS`) an owned copy of its `seen` bitset. OOM-safe.
    pub fn capture_build_seen(&mut self, build_symbols: &Symbols, seen: &[u64]) {
        self.clear();
        if !build_symbols.is_stable() || !build_symbols.is_unique() || build_symbols.is_shared() {
            return;
        }
        let count = build_symbols.count() as usize;
        if count == 0 || count > SAME_DICT_MAX_SYMBOLS {
            return;
        }
        let words_needed = count.div_ceil(64);
        let copy_len = words_needed.min(seen.len());
        if self.build_seen.resize(words_needed, 0).is_err() {
            let _ = take_last_alloc_error();
            self.build_seen.clear();
            return;
        }
        self.build_seen[..copy_len].copy_from_slice(&seen[..copy_len]);
        self.build_name = Some(build_symbols.name());
        self.build_count = count as u32;
    }

    /// Returns the owned same-dictionary `(words, count)` if `probe` is unique, non-shared,
    /// `pass_null` is false (so in-range `View::NULL` entries cannot be missed), and `probe` has
    /// the exact same stable dictionary identity as the build side.
    #[inline(always)]
    pub fn same_dict_bitset(&self, probe: &Symbols, pass_null: bool) -> Option<(&[u64], u32)> {
        if self.build_count == 0
            || pass_null
            || !probe.is_stable()
            || !probe.is_unique()
            || probe.is_shared()
        {
            return None;
        }
        if self.build_name == Some(probe.name()) {
            Some((&self.build_seen, self.build_count))
        } else {
            None
        }
    }

    /// Returns (or builds and caches) a [`ProbeSymbolCache`] for `probe`.
    ///
    /// Returns `Ok(None)` when `probe` is unstable (`NO_GENERATION`) or cache allocation hits OOM,
    /// signalling the caller to fall back to direct per-row UTF-8 probing.
    ///
    /// # Safety
    /// `probe` describes a live, valid `Symbols` dictionary for the duration of the call.
    #[allow(clippy::too_many_arguments)]
    pub unsafe fn get_or_build(
        &self,
        probe: &Symbols,
        pass_null: bool,
        minmax: &MinMax,
        exact: &ExactValues,
        bloom: Option<&WordBloom>,
        utf8_buf: &mut AcVec<u8>,
    ) -> KernelResult<Option<Arc<ProbeSymbolCache, QdbAllocator>>> {
        if !probe.is_stable() {
            return Ok(None);
        }
        let mut guard = self
            .probe_caches
            .lock()
            .unwrap_or_else(PoisonError::into_inner);
        if let Some(existing) = guard.iter().find(|c| c.is_for(probe)) {
            return Ok(Some(Arc::clone(existing)));
        }
        let allocator = guard.allocator().clone();
        let count = probe.count() as usize;

        // Tier 1: eager dense bitset (`<= 65_536` non-shared probe symbols -> `<= 8 KiB`).
        // Shared (`FLAG_SHARED`) dictionaries intern keys asynchronously, so they always use
        // Tier 2 `Lazy` with per-slot `has_text` checks instead of an eager snapshot.
        if count <= TIER1_MAX_SYMBOLS && !probe.is_shared() {
            let word_count = count.div_ceil(64).max(1);
            let mut words = AcVec::new_in(allocator.clone());
            if words.resize(word_count, 0u64).is_err() {
                let _ = take_last_alloc_error();
                return Ok(None);
            }
            let mut any_match = false;
            for sym_id in 0..count as i32 {
                // SAFETY: forwarded to the caller.
                let text = unsafe { probe.text(sym_id) }?;
                let matched = if text.is_null() {
                    pass_null
                } else {
                    // SAFETY: `text` is a valid non-NULL UTF-16 view into `probe`.
                    let units = Utf16::bytes(unsafe { text.units::<Utf16>() });
                    if utf16_bytes_to_canonical_utf8(units, utf8_buf).is_err() {
                        let _ = take_last_alloc_error();
                        return Ok(None);
                    }
                    match_utf8_bytes(utf8_buf, minmax, exact, bloom)
                };
                if matched {
                    words[(sym_id as usize) >> 6] |= 1u64 << (sym_id & 63);
                    any_match = true;
                }
            }
            let cache = ProbeSymbolCache::Dense {
                name: probe.name(),
                symbol_count: count as u32,
                all_miss: !any_match,
                words,
            };
            let arc = match shared(cache, &allocator) {
                Ok(arc) => arc,
                Err(e) if e.is_out_of_memory() => return Ok(None),
                Err(e) => return Err(e),
            };
            if let Some(slot) = guard.iter_mut().find(|c| match &***c {
                ProbeSymbolCache::Dense { name, .. } | ProbeSymbolCache::Lazy { name, .. } => {
                    *name == probe.name()
                }
            }) {
                *slot = Arc::clone(&arc);
            } else if guard.push(Arc::clone(&arc)).is_err() {
                let _ = take_last_alloc_error();
                return Ok(None);
            }
            return Ok(Some(arc));
        }

        // Tier 2: huge or `FLAG_SHARED` probe dictionary -> lazy atomic byte cache.
        let alloc_entries = count.max(1);
        if !has_place_for_each(alloc_entries, &allocator) {
            return Ok(None);
        }
        let entries = match Block::zeroed(alloc_entries, &allocator) {
            Ok(b) => b,
            Err(e) if e.is_out_of_memory() => return Ok(None),
            Err(e) => return Err(e),
        };
        let cache = ProbeSymbolCache::Lazy {
            name: probe.name(),
            symbol_count: count as u32,
            entries,
        };
        let arc = match shared(cache, &allocator) {
            Ok(arc) => arc,
            Err(e) if e.is_out_of_memory() => return Ok(None),
            Err(e) => return Err(e),
        };
        if let Some(slot) = guard.iter_mut().find(|c| match &***c {
            ProbeSymbolCache::Dense { name, .. } | ProbeSymbolCache::Lazy { name, .. } => {
                *name == probe.name()
            }
        }) {
            *slot = Arc::clone(&arc);
        } else if guard.push(Arc::clone(&arc)).is_err() {
            let _ = take_last_alloc_error();
            return Ok(None);
        }
        Ok(Some(arc))
    }
}
