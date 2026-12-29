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
use crate::kernel::error::KernelResult;
use crate::kernel::expr::symbols::Symbols;
use crate::kernel::expr::view::{Encoding, Utf16};
use crate::kernel::held::shared;
use crate::kernel::key_columns::{has_place_for_each, hash_utf8, Name};
use crate::kernel::lists::{Excess, Renew};
use crate::kernel::row_store::Block;
use crate::kernel::runtime_filter::bloom::{lookup_chunk, WordBloom};
use crate::kernel::runtime_filter::minmax::{utf16_bytes_to_canonical_utf8, ExactValues, MinMax};
use std::simd::cmp::{SimdPartialEq, SimdPartialOrd};
use std::simd::num::SimdInt;
use std::simd::{i32x16, u32x16, Select};
use std::slice;
use std::sync::atomic::{AtomicU8, Ordering};
use std::sync::{Arc, Mutex, PoisonError};

pub const TIER1_MAX_SYMBOLS: usize = 65_536;
pub const SAME_DICT_MAX_SYMBOLS: usize = 65_536;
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
            let (vlimit, vprobe, vnull, vzero) = (
                u32x16::splat(limit),
                u32x16::splat(probe_count),
                i32x16::splat(i32::MIN),
                u32x16::splat(0),
            );
            for (i, ch) in slice.as_chunks::<16>().0.iter().enumerate() {
                let vi = i32x16::from_array(*ch);
                let vu = vi.cast::<u32>();
                let is_null = vi.simd_eq(vnull) | vu.simd_ge(vprobe);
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
            let hit = if k == i32::MIN || ku >= probe_count {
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

pub struct SymbolFilterCache {
    build_name: Option<Name>,
    build_count: u32,
    build_seen: AcVec<u64>,
    probe_caches: Mutex<AcVec<Arc<ProbeSymbolCache, QdbAllocator>>>,
}

impl Renew for SymbolFilterCache {
    fn renew(&mut self, excess: &mut Excess) {
        (self.build_name, self.build_count) = (None, 0);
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
        (self.build_name, self.build_count) = (None, 0);
        self.build_seen.clear();
        self.probe_caches
            .get_mut()
            .unwrap_or_else(PoisonError::into_inner)
            .clear();
    }

    pub fn clear_and_free(&mut self) {
        (self.build_name, self.build_count) = (None, 0);
        let alloc = self.build_seen.allocator().clone();
        self.build_seen = AcVec::new_in(alloc.clone());
        *self
            .probe_caches
            .get_mut()
            .unwrap_or_else(PoisonError::into_inner) = AcVec::new_in(alloc);
    }

    pub fn capture_build_seen(&mut self, build_symbols: &Symbols, seen: &[u64]) {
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
        if self.build_seen.resize(words_needed, 0).is_err() {
            let _ = take_last_alloc_error();
            self.build_seen.clear();
            return;
        }
        let copy_len = words_needed.min(seen.len());
        self.build_seen[..copy_len].copy_from_slice(&seen[..copy_len]);
        (self.build_name, self.build_count) = (Some(build_symbols.name()), count as u32);
    }

    #[inline(always)]
    pub fn same_dict_bitset(&self, probe: &Symbols, pass_null: bool) -> Option<(&[u64], u32)> {
        (self.build_count > 0
            && !pass_null
            && probe.is_stable()
            && probe.is_unique()
            && !probe.is_shared()
            && self.build_name == Some(probe.name()))
        .then_some((&self.build_seen, self.build_count))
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
        let mut guard = self
            .probe_caches
            .lock()
            .unwrap_or_else(PoisonError::into_inner);
        if let Some(existing) = guard.iter().find(|c| c.is_for(probe)) {
            return Ok(Some(Arc::clone(existing)));
        }
        let (allocator, count) = (guard.allocator().clone(), probe.count() as usize);
        let cache = if count <= TIER1_MAX_SYMBOLS && !probe.is_shared() {
            let mut words = AcVec::new_in(allocator.clone());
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
            ProbeSymbolCache::Dense {
                name: probe.name(),
                symbol_count: count as u32,
                all_miss: !any_match,
                words,
            }
        } else {
            let alloc_entries = count.max(1);
            if !has_place_for_each(alloc_entries, &allocator) {
                return Ok(None);
            }
            let entries = match Block::zeroed(alloc_entries, &allocator) {
                Ok(b) => b,
                Err(e) if e.is_out_of_memory() => return Ok(None),
                Err(e) => return Err(e),
            };
            ProbeSymbolCache::Lazy {
                name: probe.name(),
                symbol_count: count as u32,
                entries,
            }
        };
        let arc = match shared(cache, &allocator) {
            Ok(arc) => arc,
            Err(e) if e.is_out_of_memory() => return Ok(None),
            Err(e) => return Err(e),
        };
        if let Some(slot) = guard.iter_mut().find(|c| c.name() == probe.name()) {
            *slot = Arc::clone(&arc);
        } else if guard.push(Arc::clone(&arc)).is_err() {
            let _ = take_last_alloc_error();
            return Ok(None);
        }
        Ok(Some(arc))
    }
}
