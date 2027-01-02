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

//! Two-tier `SYMBOL` acceleration: same-dict bitset, Tier 1 dense bitset (`<= 65_536` non-shared),
//! Tier 2 lazy lock-free atomic cache (`> 65_536` or `FLAG_SHARED`), and direct UTF-8 fallback.

use crate::allocator::{take_last_alloc_error, AcVec, QdbAllocator};
use crate::kernel::error::{KernelError, KernelResult};
use crate::kernel::expr::symbols::Symbols;
use crate::kernel::expr::view::{Encoding, Utf16};
use crate::kernel::held::shared;
use crate::kernel::key_columns::{has_place_for_each, hash_utf8, Name};
use crate::kernel::lists::{Excess, Renew};
use crate::kernel::row_store::Block;
use crate::kernel::runtime_filter::bloom::{lookup_chunk, WordBloom};
use crate::kernel::runtime_filter::minmax::{utf16_bytes_to_canonical_utf8, ExactValues, MinMax};
use std::cell::UnsafeCell;
use std::ptr;
use std::simd::cmp::SimdPartialOrd;
use std::simd::num::SimdInt;
use std::simd::{i32x16, u32x16, Select};
use std::slice;
use std::sync::atomic::{AtomicBool, AtomicPtr, AtomicU8, AtomicUsize, Ordering};
use std::sync::{Arc, Condvar, Mutex, PoisonError, RwLock};

pub const TIER1_MAX_SYMBOLS: usize = 65_536;
/// Maximum dictionary size eligible for zero-cost same-dictionary SIMD bitset probing
/// (4M symbols = 512 KiB bitset, gated by query memory budget).
pub const SAME_DICT_MAX_SYMBOLS: usize = 4_194_304;
/// Minimum probe dictionary size for cooperative parallel Tier-1 `Dense` building across
/// contending drivers (smaller dictionaries build directly outside the cache lock in one pass).
const PARALLEL_DENSE_MIN_SYMBOLS: usize = 1_024;
/// Cache-line-aligned chunk size (16 u64 words = 128 bytes = 1,024 symbols) per work-stealing
/// slice in cooperative Tier-1 `Dense` building, preventing false sharing across cores.
const DENSE_BUILD_CHUNK_WORDS: usize = 16;
const STATE_UNKNOWN: u8 = 0;
const STATE_MISS: u8 = 1;
const STATE_HIT: u8 = 2;

pub enum ProbeSymbolCache {
    Dense {
        name: Name,
        symbol_count: u32,
        all_miss: bool,
        words: AcVec<u64>,
    },
    Lazy {
        name: Name,
        symbol_count: u32,
        entries: Block,
    },
}

impl ProbeSymbolCache {
    #[inline(always)]
    fn name(&self) -> Name {
        match self {
            Self::Dense { name, .. } | Self::Lazy { name, .. } => *name,
        }
    }

    #[inline(always)]
    fn symbol_count(&self) -> u32 {
        match self {
            Self::Dense { symbol_count, .. } | Self::Lazy { symbol_count, .. } => *symbol_count,
        }
    }

    #[inline(always)]
    fn is_for(&self, probe: &Symbols) -> bool {
        probe.is_stable()
            && match self {
                Self::Dense { name, symbol_count, .. } => {
                    !probe.is_shared() && *name == probe.name() && *symbol_count >= probe.count()
                }
                Self::Lazy { name, symbol_count, .. } => {
                    *name == probe.name() && *symbol_count >= probe.count()
                }
            }
    }

    #[inline(always)]
    pub fn probe_dense_word(
        words: &[u64],
        bitset_count: u32,
        probe_count: u32,
        keys: &[i32],
        pass_null: bool,
    ) -> u64 {
        let slice = &keys[..keys.len().min(64)];
        let max_bits = (words.len() as u64).saturating_mul(64).min(u32::MAX as u64) as u32;
        let limit = bitset_count.min(probe_count).min(max_bits);
        let mut hits = 0u64;
        if slice.len() == 64 {
            let (vlimit, vprobe, vzero_i, vzero) = (
                u32x16::splat(limit),
                u32x16::splat(probe_count),
                i32x16::splat(0),
                u32x16::splat(0),
            );
            for (i, ch) in slice.as_chunks::<16>().0.iter().enumerate() {
                let vi = i32x16::from_array(*ch);
                let vu = vi.cast::<u32>();
                let is_null = vi.simd_lt(vzero_i) | vu.simd_ge(vprobe);
                if pass_null {
                    hits |= is_null.to_bitmask() << (i * 16);
                }
                let ok = vu.simd_lt(vlimit) & !is_null;
                let ok_mask = ok.to_bitmask();
                if ok_mask != 0 {
                    // SAFETY: `ok_mask != 0` implies `limit > 0` (`words` non-empty) and every
                    // lane of `ok.select(vu, vzero)` is `< limit <= max_bits`.
                    hits |= unsafe {
                        lookup_chunk(words.as_ptr(), 0, ok.select(vu, vzero).to_array(), ok_mask)
                    } << (i * 16);
                }
            }
            return hits;
        }
        for (i, &k) in slice.iter().enumerate() {
            let ku = k as u32;
            let hit = if k < 0 || ku >= probe_count {
                pass_null
            } else {
                ku < limit && ((words[(ku >> 6) as usize] >> (ku & 63)) & 1) != 0
            };
            hits |= (hit as u64) << i;
        }
        hits
    }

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
        let (live_count, is_shared) = (
            probe_symbols.count().min(symbol_count),
            probe_symbols.is_shared(),
        );
        // SAFETY: `entries` holds `symbol_count` initialized `AtomicU8` bytes.
        let table = unsafe {
            slice::from_raw_parts(entries.ptr() as *const AtomicU8, symbol_count as usize)
        };
        let mut mask = 0u64;
        for (i, &k) in keys.iter().take(64).enumerate() {
            let hit = if k == i32::MIN || (k as u32) >= live_count {
                pass_null
            } else {
                let slot = &table[k as usize];
                let mut state = slot.load(Ordering::Relaxed);
                if state == STATE_UNKNOWN {
                    // SAFETY: forwarded to caller; `0 <= k < live_count`.
                    if is_shared && !unsafe { probe_symbols.has_text(k) } {
                        if pass_null {
                            mask |= 1u64 << i;
                        }
                        continue;
                    }
                    // SAFETY: forwarded to caller.
                    let text = unsafe { probe_symbols.text(k) }?;
                    let matched = if text.is_null() {
                        pass_null
                    } else {
                        // SAFETY: `text` is a valid non-NULL UTF-16 view.
                        if utf16_bytes_to_canonical_utf8(
                            Utf16::bytes(unsafe { text.units::<Utf16>() }),
                            utf8_buf,
                        )
                        .is_err()
                        {
                            let _ = take_last_alloc_error();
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
        Some(b) if b.is_active() => b.probe_hash(hash_utf8(utf8)),
        _ => true,
    }
}

struct DenseBuilderState {
    active_helpers: usize,
    finished: bool,
    error: Option<KernelError>,
    result: Option<KernelResult<Option<Arc<ProbeSymbolCache, QdbAllocator>>>>,
}

/// Cooperative work-stealing builder for Tier-1 `ProbeSymbolCache::Dense`.
///
/// Peer drivers arriving on the same probe dictionary claim disjoint 16-word (128-byte,
/// 1,024-symbol) chunks via `next_word` and write directly into `words_buf` without holding any
/// lock or contending on cache lines; drivers probing *different* dictionaries build concurrently
/// in completely independent `DenseBuilder`s.
struct DenseBuilder {
    name: Name,
    symbol_count: u32,
    pass_null: bool,
    words_len: usize,
    next_word: AtomicUsize,
    any_match: AtomicBool,
    failed: AtomicBool,
    /// Stable raw data pointer to the heap allocation inside `words_buf`, initialized once by the
    /// creator before publishing this builder to `in_flight` so helpers never form concurrent
    /// `&mut` references to `words_buf`.
    words_ptr: AtomicPtr<u64>,
    words_buf: UnsafeCell<Option<AcVec<u64>>>,
    state: Mutex<DenseBuilderState>,
    done: Condvar,
}

// SAFETY: `words_ptr` points to the heap allocation owned by `words_buf`, written strictly to
// disjoint claimed ranges `[start_word..end_word)` while `active_helpers > 0`, and `words_buf`
// is taken exclusively by the last helper after `active_helpers` drops to 0 under `state` sync.
unsafe impl Send for DenseBuilder {}
// SAFETY: as above.
unsafe impl Sync for DenseBuilder {}

impl DenseBuilder {
    fn new(name: Name, symbol_count: u32, pass_null: bool, words: AcVec<u64>) -> Self {
        let words_len = words.len();
        Self {
            name,
            symbol_count,
            pass_null,
            words_len,
            next_word: AtomicUsize::new(0),
            any_match: AtomicBool::new(false),
            failed: AtomicBool::new(false),
            words_ptr: AtomicPtr::new(ptr::null_mut()),
            words_buf: UnsafeCell::new(Some(words)),
            state: Mutex::new(DenseBuilderState {
                active_helpers: 1,
                finished: false,
                error: None,
                result: None,
            }),
            done: Condvar::new(),
        }
    }

    /// Publishes the stable heap pointer of `words_buf` once before this builder is visible to
    /// peer threads.
    ///
    /// # Safety
    /// Caller holds exclusive access to `self` before any other thread can observe it.
    unsafe fn publish_words_ptr(&self) {
        // SAFETY: sole owner before publishing into `in_flight`.
        let ptr = unsafe {
            (*self.words_buf.get())
                .as_mut()
                .map_or(ptr::null_mut(), AcVec::as_mut_ptr)
        };
        self.words_ptr.store(ptr, Ordering::Release);
    }

    #[inline(always)]
    fn words_ptr(&self) -> *mut u64 {
        self.words_ptr.load(Ordering::Acquire)
    }

    fn record_error(&self, err: KernelError) {
        let mut st = self.state.lock().unwrap_or_else(PoisonError::into_inner);
        if st.error.is_none() {
            st.error = Some(err);
        }
        self.failed.store(true, Ordering::Release);
    }

    fn record_oom(&self) {
        self.failed.store(true, Ordering::Release);
    }
}

#[derive(Copy, Clone, PartialEq, Eq)]
enum BuilderGuardState {
    Working,
    Finalizing,
    Disarmed,
}

/// Ensures a panicking cooperative helper (during work or finalization) decrements
/// `active_helpers` as needed, removes `builder` from `in_flight`, and wakes peers so
/// `Condvar::wait_while` can never hang.
struct BuilderPanicGuard<'a> {
    cache: &'a SymbolFilterCache,
    builder: &'a Arc<DenseBuilder, QdbAllocator>,
    state: BuilderGuardState,
}

impl Drop for BuilderPanicGuard<'_> {
    fn drop(&mut self) {
        let is_last = match self.state {
            BuilderGuardState::Disarmed => return,
            BuilderGuardState::Finalizing => true,
            BuilderGuardState::Working => {
                self.builder.failed.store(true, Ordering::Release);
                let mut st = self
                    .builder
                    .state
                    .lock()
                    .unwrap_or_else(PoisonError::into_inner);
                st.active_helpers = st.active_helpers.saturating_sub(1);
                st.active_helpers == 0
            }
        };
        if is_last {
            self.builder.failed.store(true, Ordering::Release);
            // SAFETY: last helper; no other thread accesses `words_buf`.
            let _ = unsafe { (*self.builder.words_buf.get()).take() };
            self.cache.remove_in_flight(self.builder);
            let mut st = self
                .builder
                .state
                .lock()
                .unwrap_or_else(PoisonError::into_inner);
            if !st.finished {
                st.result = Some(Ok(None));
                st.finished = true;
                self.builder.done.notify_all();
            }
        }
    }
}

pub struct SymbolFilterCache {
    allocator: QdbAllocator,
    build_name: Option<Name>,
    build_count: u32,
    build_null_safe: bool,
    build_seen: AcVec<u64>,
    probe_caches: RwLock<AcVec<Arc<ProbeSymbolCache, QdbAllocator>>>,
    in_flight: Mutex<AcVec<Arc<DenseBuilder, QdbAllocator>>>,
}

impl Renew for SymbolFilterCache {
    fn renew(&mut self, excess: &mut Excess) {
        (self.build_name, self.build_count, self.build_null_safe) = (None, 0, false);
        self.build_seen.renew(excess);
        self.probe_caches
            .get_mut()
            .unwrap_or_else(PoisonError::into_inner)
            .renew(excess);
        self.in_flight
            .get_mut()
            .unwrap_or_else(PoisonError::into_inner)
            .renew(excess);
    }
}

impl SymbolFilterCache {
    pub fn new(allocator: &QdbAllocator) -> Self {
        Self {
            allocator: allocator.clone(),
            build_name: None,
            build_count: 0,
            build_null_safe: false,
            build_seen: AcVec::new_in(allocator.clone()),
            probe_caches: RwLock::new(AcVec::new_in(allocator.clone())),
            in_flight: Mutex::new(AcVec::new_in(allocator.clone())),
        }
    }

    pub fn clear(&mut self) {
        (self.build_name, self.build_count, self.build_null_safe) = (None, 0, false);
        self.build_seen.clear();
        self.probe_caches
            .get_mut()
            .unwrap_or_else(PoisonError::into_inner)
            .clear();
        self.in_flight
            .get_mut()
            .unwrap_or_else(PoisonError::into_inner)
            .clear();
    }

    pub fn clear_and_free(&mut self) {
        (self.build_name, self.build_count, self.build_null_safe) = (None, 0, false);
        let alloc = self.allocator.clone();
        self.build_seen = AcVec::new_in(alloc.clone());
        *self
            .probe_caches
            .get_mut()
            .unwrap_or_else(PoisonError::into_inner) = AcVec::new_in(alloc.clone());
        *self
            .in_flight
            .get_mut()
            .unwrap_or_else(PoisonError::into_inner) = AcVec::new_in(alloc);
    }

    /// Captures the build-side seen symbol bitset for zero-cost same-dictionary SIMD probing.
    ///
    /// When `pass_null` is `true`, also sets bits for any in-range `0..count` dictionary slot
    /// whose text is `View::NULL` (`len < 0`) so `same_dict_bitset` stays exact under NULL-equal
    /// self-joins without falling back to Tier 1/2 caches.
    ///
    /// # Safety
    /// When `pass_null` is `true`, `build_symbols` must point to live, valid dictionary memory.
    pub unsafe fn capture_build_seen_with_budget(
        &mut self,
        build_symbols: &Symbols,
        seen: &[u64],
        pass_null: bool,
        max_bytes: usize,
    ) {
        self.clear();
        let count = build_symbols.count() as usize;
        if !build_symbols.is_stable()
            || !build_symbols.is_unique()
            || build_symbols.is_shared()
            || count == 0
            || count > SAME_DICT_MAX_SYMBOLS
        {
            return;
        }
        let words_needed = count.div_ceil(64);
        let bytes_needed = words_needed.saturating_mul(size_of::<u64>());
        if bytes_needed > max_bytes || !self.allocator.has_room(bytes_needed) {
            return;
        }
        if self.build_seen.resize(words_needed, 0).is_err() {
            let _ = take_last_alloc_error();
            self.build_seen.clear();
            return;
        }
        let copy_len = words_needed.min(seen.len());
        self.build_seen[..copy_len].copy_from_slice(&seen[..copy_len]);
        let mut null_safe = false;
        if pass_null {
            null_safe = true;
            for (w_idx, word) in self.build_seen.iter_mut().enumerate() {
                let rem = count - w_idx * 64;
                let valid_mask = if rem >= 64 {
                    u64::MAX
                } else {
                    (1u64 << rem) - 1
                };
                let mut unseen = (!*word) & valid_mask;
                while unseen != 0 {
                    let bit = unseen.trailing_zeros() as usize;
                    unseen &= unseen - 1;
                    let sym_id = (w_idx * 64 + bit) as i32;
                    // SAFETY: forwarded to caller; `0 <= sym_id < count`.
                    match unsafe { build_symbols.text(sym_id) } {
                        Ok(view) if view.is_null() => *word |= 1u64 << bit,
                        Ok(_) => {}
                        Err(_) => {
                            null_safe = false;
                            break;
                        }
                    }
                }
                if !null_safe {
                    break;
                }
            }
        }
        (self.build_name, self.build_count, self.build_null_safe) =
            (Some(build_symbols.name()), count as u32, null_safe);
    }

    #[inline(always)]
    pub fn same_dict_bitset(&self, probe: &Symbols, pass_null: bool) -> Option<(&[u64], u32)> {
        (self.build_count > 0
            && (!pass_null || (self.build_null_safe && probe.count() <= self.build_count))
            && probe.is_stable()
            && probe.is_unique()
            && !probe.is_shared()
            && self.build_name == Some(probe.name()))
        .then_some((&self.build_seen, self.build_count))
    }

    fn insert_cache(
        &self,
        probe: &Symbols,
        arc: Arc<ProbeSymbolCache, QdbAllocator>,
    ) -> Option<Arc<ProbeSymbolCache, QdbAllocator>> {
        let mut guard = self
            .probe_caches
            .write()
            .unwrap_or_else(PoisonError::into_inner);
        if let Some(existing) = guard.iter().find(|c| c.is_for(probe)) {
            return Some(Arc::clone(existing));
        }
        if let Some(slot) = guard.iter_mut().find(|c| c.name() == probe.name()) {
            if slot.symbol_count() < arc.symbol_count() {
                *slot = Arc::clone(&arc);
            }
            return Some(Arc::clone(slot));
        }
        if guard.push(Arc::clone(&arc)).is_err() {
            let _ = take_last_alloc_error();
            return None;
        }
        Some(arc)
    }

    fn remove_in_flight(&self, builder: &Arc<DenseBuilder, QdbAllocator>) {
        let mut active = self
            .in_flight
            .lock()
            .unwrap_or_else(PoisonError::into_inner);
        if let Some(pos) = active.iter().position(|b| Arc::ptr_eq(b, builder)) {
            let last = active.len() - 1;
            active.swap(pos, last);
            active.truncate(last);
        }
    }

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
        // Lock-free read fast path: zero write-lock contention once cached.
        {
            let guard = self
                .probe_caches
                .read()
                .unwrap_or_else(PoisonError::into_inner);
            if let Some(existing) = guard.iter().find(|c| c.is_for(probe)) {
                return Ok(Some(Arc::clone(existing)));
            }
        }

        let count = probe.count() as usize;
        if count <= TIER1_MAX_SYMBOLS && !probe.is_shared() {
            if count <= PARALLEL_DENSE_MIN_SYMBOLS {
                // Small dictionary: build directly outside any lock, then double-check insert.
                let mut words = AcVec::new_in(self.allocator.clone());
                if words.resize(count.div_ceil(64).max(1), 0u64).is_err() {
                    let _ = take_last_alloc_error();
                    return Ok(None);
                }
                let mut any_match = false;
                for sym_id in 0..count as i32 {
                    // SAFETY: forwarded to caller.
                    let text = unsafe { probe.text(sym_id) }?;
                    let matched = if text.is_null() {
                        pass_null
                    } else {
                        // SAFETY: `text` is a valid non-NULL UTF-16 view.
                        if utf16_bytes_to_canonical_utf8(
                            Utf16::bytes(unsafe { text.units::<Utf16>() }),
                            utf8_buf,
                        )
                        .is_err()
                        {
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
                let arc = match shared(cache, &self.allocator) {
                    Ok(arc) => arc,
                    Err(e) if e.is_out_of_memory() => return Ok(None),
                    Err(e) => return Err(e),
                };
                return Ok(self.insert_cache(probe, arc));
            }

            // Large Tier-1 dictionary: cooperative lock-free parallel build across contending drivers.
            // Lock order is strictly: in_flight -> probe_caches -> builder.state.
            let builder = {
                let mut active = self
                    .in_flight
                    .lock()
                    .unwrap_or_else(PoisonError::into_inner);
                {
                    let guard = self
                        .probe_caches
                        .read()
                        .unwrap_or_else(PoisonError::into_inner);
                    if let Some(existing) = guard.iter().find(|c| c.is_for(probe)) {
                        return Ok(Some(Arc::clone(existing)));
                    }
                }
                let mut joined = None;
                for candidate in active.iter() {
                    if candidate.name == probe.name()
                        && candidate.symbol_count == count as u32
                        && candidate.pass_null == pass_null
                    {
                        let mut st = candidate
                            .state
                            .lock()
                            .unwrap_or_else(PoisonError::into_inner);
                        if !st.finished && st.active_helpers > 0 {
                            st.active_helpers += 1;
                            joined = Some(Arc::clone(candidate));
                            break;
                        }
                    }
                }
                match joined {
                    Some(b) => b,
                    None => {
                        let mut words = AcVec::new_in(self.allocator.clone());
                        if words.resize(count.div_ceil(64).max(1), 0u64).is_err() {
                            let _ = take_last_alloc_error();
                            return Ok(None);
                        }
                        let b = match shared(
                            DenseBuilder::new(probe.name(), count as u32, pass_null, words),
                            &self.allocator,
                        ) {
                            Ok(b) => b,
                            Err(e) if e.is_out_of_memory() => return Ok(None),
                            Err(e) => return Err(e),
                        };
                        // SAFETY: `b` is not yet published into `in_flight`.
                        unsafe { b.publish_words_ptr() };
                        if active.push(Arc::clone(&b)).is_err() {
                            let _ = take_last_alloc_error();
                            return Ok(None);
                        }
                        b
                    }
                }
            };

            let mut guard = BuilderPanicGuard {
                cache: self,
                builder: &builder,
                state: BuilderGuardState::Working,
            };
            let words_ptr = builder.words_ptr();
            let target_count = builder.symbol_count as usize;
            let mut local_any = false;
            while !builder.failed.load(Ordering::Relaxed) {
                let start_word = builder
                    .next_word
                    .fetch_add(DENSE_BUILD_CHUNK_WORDS, Ordering::Relaxed);
                if start_word >= builder.words_len {
                    break;
                }
                let end_word = (start_word + DENSE_BUILD_CHUNK_WORDS).min(builder.words_len);
                for w in start_word..end_word {
                    let first_sym = w * 64;
                    let end_sym = (first_sym + 64).min(target_count);
                    let mut mask = 0u64;
                    for sym_id in first_sym..end_sym {
                        // SAFETY: forwarded to caller; `sym_id < target_count`.
                        let text = match unsafe { probe.text(sym_id as i32) } {
                            Ok(t) => t,
                            Err(e) => {
                                builder.record_error(e);
                                break;
                            }
                        };
                        let matched = if text.is_null() {
                            pass_null
                        } else {
                            // SAFETY: `text` is a valid non-NULL UTF-16 view.
                            if utf16_bytes_to_canonical_utf8(
                                Utf16::bytes(unsafe { text.units::<Utf16>() }),
                                utf8_buf,
                            )
                            .is_err()
                            {
                                let _ = take_last_alloc_error();
                                builder.record_oom();
                                break;
                            }
                            match_utf8_bytes(utf8_buf, minmax, exact, bloom)
                        };
                        if matched {
                            mask |= 1u64 << (sym_id - first_sym);
                        }
                    }
                    if builder.failed.load(Ordering::Relaxed) {
                        break;
                    }
                    // SAFETY: `w` belongs exclusively to this thread's claimed chunk.
                    unsafe { words_ptr.add(w).write(mask) };
                    local_any |= mask != 0;
                }
            }
            if local_any {
                builder.any_match.store(true, Ordering::Relaxed);
            }

            // Transition panic guard for normal completion handoff: non-last helpers disarm after
            // decrementing `active_helpers`, while the last helper stays guarded in `Finalizing`
            // until `st.finished = true` wakes all peer waiters.
            let (is_last, taken_error) = {
                let mut st = builder.state.lock().unwrap_or_else(PoisonError::into_inner);
                st.active_helpers -= 1;
                if st.active_helpers == 0 {
                    guard.state = BuilderGuardState::Finalizing;
                    (true, st.error.take())
                } else {
                    guard.state = BuilderGuardState::Disarmed;
                    let st = builder
                        .done
                        .wait_while(st, |s| !s.finished)
                        .unwrap_or_else(PoisonError::into_inner);
                    return match st.result.as_ref() {
                        Some(Ok(Some(arc))) => Ok(Some(Arc::clone(arc))),
                        Some(Ok(None)) | None => Ok(None),
                        Some(Err(e)) => Err(e.clone()),
                    };
                }
            };
            debug_assert!(is_last);
            // SAFETY: last helper; all peers exited the chunk loop and synchronized through `state`.
            let words = unsafe { (*builder.words_buf.get()).take() };
            let final_res: KernelResult<Option<Arc<ProbeSymbolCache, QdbAllocator>>> =
                if let Some(err) = taken_error {
                    Err(err)
                } else if builder.failed.load(Ordering::Acquire) {
                    Ok(None)
                } else if let Some(words) = words {
                    let cache = ProbeSymbolCache::Dense {
                        name: builder.name,
                        symbol_count: builder.symbol_count,
                        all_miss: !builder.any_match.load(Ordering::Relaxed),
                        words,
                    };
                    match shared(cache, &self.allocator) {
                        Ok(arc) => {
                            // Publish into `probe_caches` and remove from `in_flight` atomically
                            // in strict lock order (in_flight -> probe_caches).
                            let mut active = self
                                .in_flight
                                .lock()
                                .unwrap_or_else(PoisonError::into_inner);
                            let published = self.insert_cache(probe, arc);
                            if let Some(pos) = active.iter().position(|b| Arc::ptr_eq(b, &builder))
                            {
                                let last = active.len() - 1;
                                active.swap(pos, last);
                                active.truncate(last);
                            }
                            Ok(published)
                        }
                        Err(e) if e.is_out_of_memory() => {
                            self.remove_in_flight(&builder);
                            Ok(None)
                        }
                        Err(e) => {
                            self.remove_in_flight(&builder);
                            Err(e)
                        }
                    }
                } else {
                    self.remove_in_flight(&builder);
                    Ok(None)
                };
            if final_res.is_err() || matches!(final_res, Ok(None)) {
                self.remove_in_flight(&builder);
            }
            let out = match &final_res {
                Ok(Some(arc)) => Ok(Some(Arc::clone(arc))),
                Ok(None) => Ok(None),
                Err(e) => Err(e.clone()),
            };
            {
                let mut st = builder.state.lock().unwrap_or_else(PoisonError::into_inner);
                st.result = Some(final_res);
                st.finished = true;
                builder.done.notify_all();
                guard.state = BuilderGuardState::Disarmed;
            }
            return out;
        }

        // Tier-2 Lazy cache: allocate zeroed atomic table outside the cache lock.
        let alloc_entries = count.max(1);
        if !has_place_for_each(alloc_entries, &self.allocator) {
            return Ok(None);
        }
        let entries = match Block::zeroed(alloc_entries, &self.allocator) {
            Ok(b) => b,
            Err(e) if e.is_out_of_memory() => return Ok(None),
            Err(e) => return Err(e),
        };
        let cache = ProbeSymbolCache::Lazy {
            name: probe.name(),
            symbol_count: count as u32,
            entries,
        };
        let arc = match shared(cache, &self.allocator) {
            Ok(arc) => arc,
            Err(e) if e.is_out_of_memory() => return Ok(None),
            Err(e) => return Err(e),
        };
        Ok(self.insert_cache(probe, arc))
    }
}

#[cfg(test)]
mod scaling_tests {
    use super::*;
    use crate::allocator::TestAllocatorState;
    use crate::kernel::expr::input::{layout, ColumnDesc};
    use crate::kernel::expr::tests::layouts::utf16;
    use crate::kernel::expr::types::SqlType;
    use crate::kernel::fixtures::Dictionary;
    use crate::kernel::runtime_filter::{
        ProbeScratch, RuntimeFilter, RuntimeFilterKeySpec, RuntimeFilterSpec,
    };
    use std::sync::Barrier;
    use std::thread;

    #[test]
    fn same_dict_above_65k_uses_exact_bitset_and_respects_budget() {
        let tas = TestAllocatorState::new();
        {
            let alloc = tas.allocator();
            let n_syms = 72_000usize;
            let texts: Vec<Vec<u8>> = (0..n_syms).map(|i| utf16(&format!("s_{i:06}"))).collect();
            let dict = Dictionary::new(texts, 7001);
            let syms = Symbols::new(*dict.desc).unwrap();
            let mut seen = vec![0u64; n_syms.div_ceil(64)];
            for i in (0..n_syms).step_by(37) {
                seen[i / 64] |= 1u64 << (i % 64);
            }
            let spec = RuntimeFilterSpec::new(
                &[RuntimeFilterKeySpec { ty: SqlType::SYMBOL, is_null_equal: false }],
                &alloc,
            )
            .unwrap();
            let rf = RuntimeFilter::new(spec, &alloc);
            unsafe {
                rf.populate_from_seen_symbols_with_budget(
                    n_syms.div_ceil(37),
                    false,
                    Some(&syms),
                    &seen,
                    usize::MAX,
                )
                .unwrap();
            }
            let data = unsafe { rf.published_data() };
            assert!(
                data.symbol_cache.same_dict_bitset(&syms, false).is_some(),
                "72K symbol dict must keep same-dictionary SIMD bitset"
            );

            // Probe every symbol once: same-dict bitset has ZERO false positives.
            let probe_keys: Vec<i32> = (0..n_syms as i32).collect();
            let mut scratch = ProbeScratch::new(&alloc);
            let mut out = vec![0u32; 2048];
            let mut matched = Vec::new();
            for off in (0..n_syms).step_by(2048) {
                let take = (n_syms - off).min(2048);
                let desc = ColumnDesc {
                    layout: layout::FIXED,
                    ty: SqlType::SYMBOL.code(),
                    data: probe_keys.as_ptr() as u64,
                    data_size: std::mem::size_of_val(probe_keys.as_slice()) as u64,
                    symbols: dict.address(),
                    identity_start: off as i32,
                    identity_step: 1,
                    ..ColumnDesc::default()
                };
                let n = unsafe {
                    rf.probe_batch(&[desc], &[0], take, None, &mut out, &mut scratch)
                        .unwrap()
                };
                for &idx in &out[..n] {
                    matched.push(off + idx as usize);
                }
            }
            let expected: Vec<usize> = (0..n_syms).step_by(37).collect();
            assert_eq!(matched, expected);

            // Tight budget (< 9 KiB needed for 72K bitset) skips same-dict bitset gracefully.
            let tight_spec = RuntimeFilterSpec::new(
                &[RuntimeFilterKeySpec { ty: SqlType::SYMBOL, is_null_equal: false }],
                &alloc,
            )
            .unwrap();
            let rf_tight = RuntimeFilter::new(tight_spec, &alloc);
            unsafe {
                rf_tight
                    .populate_from_seen_symbols_with_budget(
                        n_syms.div_ceil(37),
                        false,
                        Some(&syms),
                        &seen,
                        4_096,
                    )
                    .unwrap();
            }
            let tight_data = unsafe { rf_tight.published_data() };
            assert!(tight_data
                .symbol_cache
                .same_dict_bitset(&syms, false)
                .is_none());
        }
        assert_eq!(tas.rss_mem_used(), 0);
    }

    #[test]
    fn concurrent_tier1_dense_same_and_distinct_dicts_match_oracle() {
        let tas = TestAllocatorState::new();
        {
            let alloc = tas.allocator();
            let build_syms = 2_048usize;
            let build_texts: Vec<Vec<u8>> = (0..build_syms)
                .map(|i| utf16(&format!("k_{i:05}")))
                .collect();
            let build_dict = Dictionary::new(build_texts, 7101);
            let bsyms = Symbols::new(*build_dict.desc).unwrap();
            let mut seen = vec![0u64; build_syms.div_ceil(64)];
            for i in (0..build_syms).step_by(5) {
                seen[i / 64] |= 1u64 << (i % 64);
            }
            let spec = RuntimeFilterSpec::new(
                &[RuntimeFilterKeySpec { ty: SqlType::SYMBOL, is_null_equal: false }],
                &alloc,
            )
            .unwrap();
            let rf = RuntimeFilter::new(spec, &alloc);
            unsafe {
                rf.populate_from_seen_symbols_with_budget(
                    build_syms.div_ceil(5),
                    false,
                    Some(&bsyms),
                    &seen,
                    usize::MAX,
                )
                .unwrap();
            }
            let data = unsafe { rf.published_data() };

            // 1. 8 threads cooperatively build the same 4,096-symbol Tier-1 probe dictionary.
            let probe_syms = 4_096usize;
            let probe_texts: Vec<Vec<u8>> = (0..probe_syms)
                .map(|i| utf16(&format!("k_{i:05}")))
                .collect();
            let pdict = Dictionary::new(probe_texts, 7102);
            let psyms = Symbols::new(*pdict.desc).unwrap();

            let cache = SymbolFilterCache::new(&alloc);
            let bar = Barrier::new(8);
            let caches: Vec<Arc<ProbeSymbolCache, QdbAllocator>> = thread::scope(|s| {
                let mut hs = Vec::new();
                for _ in 0..8 {
                    let cache = &cache;
                    let bar = &bar;
                    let alloc = alloc.clone();
                    hs.push(s.spawn(move || {
                        let mut buf = AcVec::new_in(alloc);
                        bar.wait();
                        unsafe {
                            cache
                                .get_or_build(
                                    &psyms,
                                    false,
                                    &data.minmax,
                                    &data.exact_values,
                                    Some(&data.bloom),
                                    &mut buf,
                                )
                                .unwrap()
                                .unwrap()
                        }
                    }));
                }
                hs.into_iter().map(|h| h.join().unwrap()).collect()
            });
            // All 8 threads receive the exact same Arc and every bit matches scalar oracle.
            for c in &caches[1..] {
                assert!(Arc::ptr_eq(&caches[0], c));
            }
            let mut oracle_buf = AcVec::new_in(alloc.clone());
            for id in 0..probe_syms as i32 {
                let view = unsafe { psyms.text(id).unwrap() };
                utf16_bytes_to_canonical_utf8(
                    Utf16::bytes(unsafe { view.units::<Utf16>() }),
                    &mut oracle_buf,
                )
                .unwrap();
                let exp = match_utf8_bytes(
                    &oracle_buf,
                    &data.minmax,
                    &data.exact_values,
                    Some(&data.bloom),
                );
                let got = match &*caches[0] {
                    ProbeSymbolCache::Dense { words, .. } => {
                        (words[(id as usize) >> 6] & (1u64 << (id & 63))) != 0
                    }
                    _ => panic!("expected Dense Tier-1 cache"),
                };
                assert_eq!(got, exp, "mismatch at symbol {id}");
            }

            // 2. 8 threads build 8 distinct Tier-1 dictionaries concurrently without serializing.
            let distinct_dicts: Vec<Dictionary> = (0..8)
                .map(|d| {
                    let ts: Vec<Vec<u8>> = (0..2_048usize)
                        .map(|i| utf16(&format!("k_{:05}", (i + d * 17) % probe_syms)))
                        .collect();
                    Dictionary::new(ts, 7200 + d as i64)
                })
                .collect();
            let cache2 = SymbolFilterCache::new(&alloc);
            let bar2 = Barrier::new(8);
            thread::scope(|s| {
                for dict in &distinct_dicts {
                    let cache2 = &cache2;
                    let bar2 = &bar2;
                    let alloc = alloc.clone();
                    let ps = Symbols::new(*dict.desc).unwrap();
                    s.spawn(move || {
                        let mut buf = AcVec::new_in(alloc);
                        bar2.wait();
                        let built = unsafe {
                            cache2
                                .get_or_build(
                                    &ps,
                                    false,
                                    &data.minmax,
                                    &data.exact_values,
                                    Some(&data.bloom),
                                    &mut buf,
                                )
                                .unwrap()
                                .unwrap()
                        };
                        assert!(built.is_for(&ps));
                    });
                }
            });
        }
        assert_eq!(tas.rss_mem_used(), 0);
    }
}
