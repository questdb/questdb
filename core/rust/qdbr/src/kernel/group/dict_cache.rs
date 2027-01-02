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

//! Per-driver row-group dictionary execution caches for [`layout::DICT`] columns.
//!
//! Every cache lives in `QdbAllocator`-backed [`AcVec`]s charged to the query's
//! `MemoryTracker`, resets on row-group `dict_id` rotation, shrinks on [`Renew::renew`],
//! and is hard-capped at [`MAX_DICT_CACHE_ENTRIES`] so oversized dictionaries fall back
//! cleanly to the materialized execution path.

use crate::allocator::{AcVec, QdbAllocator};
use crate::kernel::agg::heap::Heap;
use crate::kernel::agg::sets::Slot;
use crate::kernel::agg::words::Word;
use crate::kernel::error::KernelResult;
use crate::kernel::expr::input::{layout, ColumnDesc, DictInput, Mapping};
use crate::kernel::expr::view::Utf8;
use crate::kernel::lists::{room_for, Excess, Renew};
use alloc_checked::claim::Claim;

/// Hard cap on cached dictionary entries per row group (1 MiB for `DictGroupCache`'s `u32`
/// table, 32 KiB for `DictSeenBits`). Larger dictionaries fall back to materialized reads.
pub use crate::parquet_read::decoders::rle_dict_codes::MAX_DICT_CACHE_ENTRIES;

/// Sentinel in [`DictGroupCache::code_to_group`]: code has not yet been resolved in `KeyMap`.
pub const UNMAPPED: u32 = u32::MAX;

/// Sentinel in [`DictGroupCache::code_to_group`]: code missed in Pass 1 and is queued in
/// `missed_codes` for Pass 2 resolution.
pub const PENDING: u32 = u32::MAX - 1;

// `KeyMap::check` rejects any map reaching `NO_NUMBER` (`u32::MAX`), so every valid 0-based
// group number is at most `u32::MAX - 2 < PENDING < UNMAPPED`.
const _: () = assert!(PENDING < UNMAPPED);

/// Builds a unit-stride synthetic [`layout::DICT`] descriptor over `codes` sharing the
/// dictionary entries (`aux`, `aux_size`, `symbols`, `ty`) of `orig`.
#[inline]
pub fn synthetic_dict_desc(orig: &ColumnDesc, codes: &[i32]) -> ColumnDesc {
    ColumnDesc {
        layout: layout::DICT,
        ty: orig.ty,
        data: if codes.is_empty() {
            0
        } else {
            codes.as_ptr() as u64
        },
        data_size: std::mem::size_of_val(codes) as u64,
        aux: orig.aux,
        aux_size: orig.aux_size,
        index: 0,
        identity_start: 0,
        identity_step: 1,
        errors: 0,
        error_count: 0,
        symbols: orig.symbols,
        slice_pages: 0,
        slice_pages_count: 0,
    }
}

/// Outcome of [`DictGroupCache::probe_pass1`].
#[derive(Copy, Clone, Debug, PartialEq, Eq)]
pub struct Pass1Outcome {
    /// Whether any row in the batch hit an unmapped code (or unmapped NULL).
    pub has_misses: bool,
    /// Whether SQL NULL (`code == -1`) missed and must be resolved in Pass 2.
    pub null_missed: bool,
}

/// Per-driver row-group `code -> group_id` cache for single-key hash `GROUP BY`.
pub struct DictGroupCache {
    dict_id: u64,
    dict_len: u32,
    null_group: u32,
    code_to_group: AcVec<u32>,
    missed_codes: AcVec<u32>,
    missed_i32: AcVec<i32>,
    missed_groups: AcVec<u32>,
}

impl Renew for DictGroupCache {
    fn renew(&mut self, excess: &mut Excess) {
        self.dict_id = 0;
        self.dict_len = 0;
        self.null_group = UNMAPPED;
        self.code_to_group.renew(excess);
        self.missed_codes.renew(excess);
        self.missed_i32.renew(excess);
        self.missed_groups.renew(excess);
    }
}

impl DictGroupCache {
    pub fn new(allocator: &QdbAllocator) -> Self {
        Self {
            dict_id: 0,
            dict_len: 0,
            null_group: UNMAPPED,
            code_to_group: AcVec::new_in(allocator.clone()),
            missed_codes: AcVec::new_in(allocator.clone()),
            missed_i32: AcVec::new_in(allocator.clone()),
            missed_groups: AcVec::new_in(allocator.clone()),
        }
    }

    /// Invalidates cached group numbers (for example after `KeyMap` is cleared or spilled).
    pub fn invalidate(&mut self) {
        self.dict_id = 0;
        self.dict_len = 0;
        self.null_group = UNMAPPED;
        self.missed_codes.clear();
        self.missed_i32.clear();
    }

    /// Drops transient batch scratch buffers when the owning table waits between phases.
    pub fn rest(&mut self) {
        let allocator = self.missed_codes.allocator().clone();
        self.missed_codes = AcVec::new_in(allocator.clone());
        self.missed_i32 = AcVec::new_in(allocator.clone());
        self.missed_groups = AcVec::new_in(allocator);
    }

    /// Ensures the cache matches `(dict_id, dict_len)`, resetting entries on dictionary change.
    pub fn prepare(&mut self, dict_id: u64, dict_len: u32) -> KernelResult<()> {
        debug_assert!(dict_id != 0 && dict_len <= MAX_DICT_CACHE_ENTRIES);
        if self.dict_id != dict_id || self.dict_len != dict_len {
            // Reset metadata before allocation so OOM never leaves a half-initialized cache.
            self.dict_id = 0;
            self.dict_len = 0;
            self.null_group = UNMAPPED;
            self.code_to_group.clear();
            self.code_to_group.resize(dict_len as usize, UNMAPPED)?;
            self.dict_id = dict_id;
            self.dict_len = dict_len;
        }
        self.missed_codes.clear();
        self.missed_i32.clear();
        Ok(())
    }

    /// Resets every [`PENDING`] slot queued during Pass 1 back to [`UNMAPPED`].
    pub fn clear_pending(&mut self) {
        clear_pending_slice(&mut self.code_to_group, &mut self.missed_codes);
        self.missed_i32.clear();
    }

    /// Pass 1: validates every accessed code, writes cached group numbers directly into
    /// `numbers`, and deduplicates unmapped codes into `missed_codes`.
    ///
    /// When [`Pass1Outcome::has_misses`] is `false`, `numbers[..rows]` is already complete.
    /// On any error (out-of-range code or OOM), all [`PENDING`] marks are rolled back.
    pub fn probe_pass1(
        &mut self,
        dict: &DictInput,
        column: u32,
        rows: usize,
        numbers: &mut [u32],
    ) -> KernelResult<Pass1Outcome> {
        debug_assert_eq!(self.dict_id, dict.dict_id);
        debug_assert_eq!(self.dict_len, dict.dict_len);
        debug_assert!(numbers.len() >= rows);

        let dict_len = self.dict_len;
        let Self { code_to_group, missed_codes, null_group, .. } = self;
        let c2g = &mut code_to_group[..];
        let numbers = &mut numbers[..rows];

        match &dict.mapping {
            Mapping::Empty => Ok(Pass1Outcome { has_misses: false, null_missed: false }),
            &Mapping::Shared(physical) => {
                let code = dict.code_at_physical(physical);
                if (code as u32) < dict_len {
                    // SAFETY: `(code as u32) < dict_len == c2g.len()`.
                    let slot = unsafe { c2g.get_unchecked_mut(code as usize) };
                    let g = *slot;
                    if g < PENDING {
                        numbers.fill(g);
                        Ok(Pass1Outcome { has_misses: false, null_missed: false })
                    } else {
                        missed_codes.push(code as u32)?;
                        *slot = PENDING;
                        Ok(Pass1Outcome { has_misses: true, null_missed: false })
                    }
                } else if code == -1 {
                    if *null_group != UNMAPPED {
                        numbers.fill(*null_group);
                        Ok(Pass1Outcome { has_misses: false, null_missed: false })
                    } else {
                        Ok(Pass1Outcome { has_misses: true, null_missed: true })
                    }
                } else {
                    Err(DictInput::invalid_code(column, physical, code, dict_len))
                }
            }
            &Mapping::Run { start, step: 1 } => {
                let start = start as usize;
                let codes = dict.codes_slice(start, rows);
                let mut has_misses = false;
                let mut null_missed = false;
                for (i, (out, &code)) in numbers.iter_mut().zip(codes).enumerate() {
                    if (code as u32) < dict_len {
                        // SAFETY: `(code as u32) < dict_len == c2g.len()`.
                        let slot = unsafe { c2g.get_unchecked_mut(code as usize) };
                        let g = *slot;
                        *out = g;
                        if g >= PENDING {
                            if g == UNMAPPED {
                                if let Err(err) = missed_codes.push(code as u32) {
                                    clear_pending_slice(c2g, missed_codes);
                                    return Err(err.into());
                                }
                                *slot = PENDING;
                            }
                            has_misses = true;
                        }
                    } else if code == -1 {
                        let g = *null_group;
                        *out = g;
                        if g == UNMAPPED {
                            null_missed = true;
                            has_misses = true;
                        }
                    } else {
                        clear_pending_slice(c2g, missed_codes);
                        return Err(DictInput::invalid_code(column, start + i, code, dict_len));
                    }
                }
                Ok(Pass1Outcome { has_misses, null_missed })
            }
            &Mapping::Index(index) => {
                let mut has_misses = false;
                let mut null_missed = false;
                for (out, &phys) in numbers.iter_mut().zip(&index[..rows]) {
                    let physical = phys as usize;
                    let code = dict.code_at_physical(physical);
                    if (code as u32) < dict_len {
                        // SAFETY: `(code as u32) < dict_len == c2g.len()`.
                        let slot = unsafe { c2g.get_unchecked_mut(code as usize) };
                        let g = *slot;
                        *out = g;
                        if g >= PENDING {
                            if g == UNMAPPED {
                                if let Err(err) = missed_codes.push(code as u32) {
                                    clear_pending_slice(c2g, missed_codes);
                                    return Err(err.into());
                                }
                                *slot = PENDING;
                            }
                            has_misses = true;
                        }
                    } else if code == -1 {
                        let g = *null_group;
                        *out = g;
                        if g == UNMAPPED {
                            null_missed = true;
                            has_misses = true;
                        }
                    } else {
                        clear_pending_slice(c2g, missed_codes);
                        return Err(DictInput::invalid_code(column, physical, code, dict_len));
                    }
                }
                Ok(Pass1Outcome { has_misses, null_missed })
            }
            &Mapping::Run { start, step } => {
                let mut has_misses = false;
                let mut null_missed = false;
                for (row, out) in numbers.iter_mut().enumerate() {
                    let physical = (start + step * row as i64) as usize;
                    let code = dict.code_at_physical(physical);
                    if (code as u32) < dict_len {
                        // SAFETY: `(code as u32) < dict_len == c2g.len()`.
                        let slot = unsafe { c2g.get_unchecked_mut(code as usize) };
                        let g = *slot;
                        *out = g;
                        if g >= PENDING {
                            if g == UNMAPPED {
                                if let Err(err) = missed_codes.push(code as u32) {
                                    clear_pending_slice(c2g, missed_codes);
                                    return Err(err.into());
                                }
                                *slot = PENDING;
                            }
                            has_misses = true;
                        }
                    } else if code == -1 {
                        let g = *null_group;
                        *out = g;
                        if g == UNMAPPED {
                            null_missed = true;
                            has_misses = true;
                        }
                    } else {
                        clear_pending_slice(c2g, missed_codes);
                        return Err(DictInput::invalid_code(column, physical, code, dict_len));
                    }
                }
                Ok(Pass1Outcome { has_misses, null_missed })
            }
        }
    }

    /// Populates `missed_i32` with the unique missed codes plus an optional trailing `-1` for NULL.
    pub fn build_missed_i32(&mut self, null_missed: bool) -> KernelResult<&[i32]> {
        let count = self.missed_codes.len() + usize::from(null_missed);
        self.missed_i32.clear();
        self.missed_i32.reserve(count)?;
        for &code in self.missed_codes.iter() {
            self.missed_i32.push(code as i32)?;
        }
        if null_missed {
            self.missed_i32.push(-1)?;
        }
        Ok(&self.missed_i32)
    }

    /// Returns a scratch buffer of length `count` for Pass 2 group numbers.
    pub fn missed_groups_mut(&mut self, count: usize) -> KernelResult<&mut [u32]> {
        room_for(count, &mut self.missed_groups)
    }

    /// Commits resolved Pass 2 group numbers from `self.missed_groups` into `code_to_group` and
    /// `null_group`.
    pub fn commit_misses(&mut self, null_missed: bool) {
        let count = self.missed_codes.len();
        debug_assert!(self.missed_groups.len() >= count + usize::from(null_missed));
        for (&code, &group) in self.missed_codes.iter().zip(self.missed_groups.iter()) {
            debug_assert!(group < PENDING);
            // SAFETY: every missed code was validated `< dict_len == code_to_group.len()`.
            unsafe { *self.code_to_group.get_unchecked_mut(code as usize) = group };
        }
        if null_missed {
            let group = self.missed_groups[count];
            debug_assert!(group < PENDING);
            self.null_group = group;
        }
        self.missed_codes.clear();
        self.missed_i32.clear();
    }

    /// Pass 3: fills `numbers[..rows]` from the now-complete `code_to_group` and `null_group`.
    pub fn gather_pass3(&self, dict: &DictInput, rows: usize, numbers: &mut [u32]) {
        let c2g = &self.code_to_group[..];
        let null_group = self.null_group;
        let numbers = &mut numbers[..rows];
        match &dict.mapping {
            Mapping::Empty => {}
            &Mapping::Shared(physical) => {
                let code = dict.code_at_physical(physical);
                let g = if code < 0 {
                    null_group
                } else {
                    // SAFETY: Pass 1 validated `(code as u32) < dict_len == c2g.len()`.
                    unsafe { *c2g.get_unchecked(code as usize) }
                };
                numbers.fill(g);
            }
            &Mapping::Run { start, step: 1 } => {
                let start = start as usize;
                let codes = dict.codes_slice(start, rows);
                for (out, &code) in numbers.iter_mut().zip(codes) {
                    *out = if code < 0 {
                        null_group
                    } else {
                        // SAFETY: Pass 1 validated `(code as u32) < dict_len == c2g.len()`.
                        unsafe { *c2g.get_unchecked(code as usize) }
                    };
                }
            }
            &Mapping::Index(index) => {
                for (out, &phys) in numbers.iter_mut().zip(&index[..rows]) {
                    let code = dict.code_at_physical(phys as usize);
                    *out = if code < 0 {
                        null_group
                    } else {
                        // SAFETY: Pass 1 validated `(code as u32) < dict_len == c2g.len()`.
                        unsafe { *c2g.get_unchecked(code as usize) }
                    };
                }
            }
            &Mapping::Run { start, step } => {
                for (row, out) in numbers.iter_mut().enumerate() {
                    let physical = (start + step * row as i64) as usize;
                    let code = dict.code_at_physical(physical);
                    *out = if code < 0 {
                        null_group
                    } else {
                        // SAFETY: Pass 1 validated `(code as u32) < dict_len == c2g.len()`.
                        unsafe { *c2g.get_unchecked(code as usize) }
                    };
                }
            }
        }
    }
}

fn clear_pending_slice(c2g: &mut [u32], missed_codes: &mut AcVec<u32>) {
    for &code in missed_codes.iter() {
        if let Some(slot) = c2g.get_mut(code as usize) {
            if *slot == PENDING {
                *slot = UNMAPPED;
            }
        }
    }
    missed_codes.clear();
}

/// Per-RG 1-bit seen bitset for `SELECT DISTINCT` and ungrouped `COUNT(DISTINCT)`.
pub struct DictSeenBits {
    dict_id: u64,
    dict_len: u32,
    seen_null: bool,
    /// Optional single-group state address guard (for ungrouped `COUNT(DISTINCT)`).
    state_addr: u64,
    seen: AcVec<u64>,
}

impl Renew for DictSeenBits {
    fn renew(&mut self, excess: &mut Excess) {
        self.dict_id = 0;
        self.dict_len = 0;
        self.seen_null = false;
        self.state_addr = 0;
        self.seen.renew(excess);
    }
}

impl DictSeenBits {
    pub fn new(allocator: &QdbAllocator) -> Self {
        Self {
            dict_id: 0,
            dict_len: 0,
            seen_null: false,
            state_addr: 0,
            seen: AcVec::new_in(allocator.clone()),
        }
    }

    pub fn invalidate(&mut self) {
        self.dict_id = 0;
        self.dict_len = 0;
        self.seen_null = false;
        self.state_addr = 0;
    }

    /// Ensures the bitset matches `(dict_id, dict_len, state_addr)`, resetting bits on change.
    pub fn prepare(&mut self, dict_id: u64, dict_len: u32, state_addr: u64) -> KernelResult<()> {
        debug_assert!(dict_id != 0 && dict_len <= MAX_DICT_CACHE_ENTRIES);
        if self.dict_id != dict_id || self.dict_len != dict_len || self.state_addr != state_addr {
            self.dict_id = 0;
            self.dict_len = 0;
            self.seen_null = false;
            self.state_addr = 0;
            let words = (dict_len as usize).div_ceil(64);
            self.seen.clear();
            self.seen.resize(words, 0)?;
            self.dict_id = dict_id;
            self.dict_len = dict_len;
            self.state_addr = state_addr;
        }
        Ok(())
    }

    #[inline(always)]
    pub fn test(&self, code: u32) -> bool {
        debug_assert!(code < self.dict_len);
        // SAFETY: `code < dict_len` implies `(code >> 6) < seen.len()`.
        let word = unsafe { *self.seen.get_unchecked((code >> 6) as usize) };
        (word & (1u64 << (code & 63))) != 0
    }

    #[inline(always)]
    pub fn set(&mut self, code: u32) {
        debug_assert!(code < self.dict_len);
        // SAFETY: `code < dict_len` implies `(code >> 6) < seen.len()`.
        unsafe { *self.seen.get_unchecked_mut((code >> 6) as usize) |= 1u64 << (code & 63) };
    }

    #[inline(always)]
    pub fn clear_bit(&mut self, code: u32) {
        debug_assert!(code < self.dict_len);
        // SAFETY: `code < dict_len` implies `(code >> 6) < seen.len()`.
        unsafe { *self.seen.get_unchecked_mut((code >> 6) as usize) &= !(1u64 << (code & 63)) };
    }

    #[inline(always)]
    pub fn has_seen_null(&self) -> bool {
        self.seen_null
    }

    #[inline(always)]
    pub fn set_null(&mut self) {
        self.seen_null = true;
    }

    /// Rolls back bits newly set for signed codes (`-1` rolls back `seen_null`).
    pub fn rollback_codes(&mut self, codes: &[i32]) {
        for &code in codes {
            if code < 0 {
                self.seen_null = false;
            } else if (code as u32) < self.dict_len {
                self.clear_bit(code as u32);
            }
        }
    }

    /// Rolls back bits newly set for non-null `u32` codes.
    pub fn rollback_u32(&mut self, codes: &[u32]) {
        for &code in codes {
            if code < self.dict_len {
                self.clear_bit(code);
            }
        }
    }
}

/// Per-RG lazy 64-bit hash cache for multi-key `GROUP BY` / `DISTINCT` / `JOIN`.
///
/// Uses a separate 1-bit `computed` bitset so a real hash value of `0` (for example the empty
/// `VARCHAR` string `""`) is cached accurately and produces bit-for-bit identical hashes to
/// materialized columns.
pub struct DictHashCache {
    dict_id: u64,
    dict_len: u32,
    hashes: AcVec<u64>,
    computed: AcVec<u64>,
}

impl Renew for DictHashCache {
    fn renew(&mut self, excess: &mut Excess) {
        self.dict_id = 0;
        self.dict_len = 0;
        self.hashes.renew(excess);
        self.computed.renew(excess);
    }
}

impl DictHashCache {
    pub fn new(allocator: &QdbAllocator) -> Self {
        Self {
            dict_id: 0,
            dict_len: 0,
            hashes: AcVec::new_in(allocator.clone()),
            computed: AcVec::new_in(allocator.clone()),
        }
    }

    pub fn prepare(&mut self, dict_id: u64, dict_len: u32) -> KernelResult<()> {
        debug_assert!(dict_id != 0 && dict_len <= MAX_DICT_CACHE_ENTRIES);
        if self.dict_id != dict_id || self.dict_len != dict_len {
            self.dict_id = 0;
            self.dict_len = 0;
            self.hashes.clear();
            self.hashes.resize(dict_len as usize, 0)?;
            let words = (dict_len as usize).div_ceil(64);
            self.computed.clear();
            self.computed.resize(words, 0)?;
            self.dict_id = dict_id;
            self.dict_len = dict_len;
        }
        Ok(())
    }

    #[inline(always)]
    pub fn get_or_compute(&mut self, code: u32, compute: impl FnOnce() -> u64) -> u64 {
        debug_assert!(code < self.dict_len);
        let word_idx = (code >> 6) as usize;
        let bit = 1u64 << (code & 63);
        // SAFETY: `code < dict_len` guarantees `word_idx < computed.len()` and `code < hashes.len()`.
        let word = unsafe { self.computed.get_unchecked_mut(word_idx) };
        if (*word & bit) != 0 {
            return unsafe { *self.hashes.get_unchecked(code as usize) };
        }
        let hash = compute();
        unsafe { *self.hashes.get_unchecked_mut(code as usize) = hash };
        *word |= bit;
        hash
    }
}

#[derive(Copy, Clone)]
struct CachedWord(Word<()>);

impl Claim for CachedWord {}

/// Per-RG lazy `Word<()>` cache for grouped `COUNT(DISTINCT varchar_col)`.
///
/// Each distinct dictionary entry is hashed and copied into the aggregate [`Heap`] at most
/// once per row group. Recording `(heap.owner(), heap.generation())` detects heap replacement
/// or clearing (such as `StreamDriver::change_heaps` or `Heap::clear`) without touching
/// `heap.texts` or allocating heap memory on all-NULL batches, so cached `Word<()>` pointers
/// never outlive their backing `Heap`.
pub struct DictWordCache {
    dict_id: u64,
    dict_len: u32,
    heap_owner: u64,
    heap_generation: u64,
    words: AcVec<CachedWord>,
    computed: AcVec<u64>,
}

impl Renew for DictWordCache {
    fn renew(&mut self, excess: &mut Excess) {
        self.dict_id = 0;
        self.dict_len = 0;
        self.heap_owner = 0;
        self.heap_generation = 0;
        self.words.renew(excess);
        self.computed.renew(excess);
    }
}

impl DictWordCache {
    pub fn new(allocator: &QdbAllocator) -> Self {
        Self {
            dict_id: 0,
            dict_len: 0,
            heap_owner: 0,
            heap_generation: 0,
            words: AcVec::new_in(allocator.clone()),
            computed: AcVec::new_in(allocator.clone()),
        }
    }

    pub fn prepare(&mut self, dict_id: u64, dict_len: u32, heap: &Heap) -> KernelResult<()> {
        debug_assert!(dict_id != 0 && dict_len <= MAX_DICT_CACHE_ENTRIES);
        if dict_len == 0 {
            self.dict_id = dict_id;
            self.dict_len = 0;
            self.heap_owner = 0;
            self.heap_generation = 0;
            return Ok(());
        }
        let owner = heap.owner();
        let generation = heap.generation();
        let is_live = self.dict_id == dict_id
            && self.dict_len == dict_len
            && self.heap_owner == owner
            && self.heap_generation == generation;
        if is_live {
            return Ok(());
        }
        // Reset metadata before allocating so OOM leaves the cache invalidated.
        self.dict_id = 0;
        self.dict_len = 0;
        self.heap_owner = 0;
        self.heap_generation = 0;
        self.words.clear();
        self.words
            .resize(dict_len as usize, CachedWord(Word::FREE))?;
        let words = (dict_len as usize).div_ceil(64);
        self.computed.clear();
        self.computed.resize(words, 0)?;
        self.dict_id = dict_id;
        self.dict_len = dict_len;
        self.heap_owner = owner;
        self.heap_generation = generation;
        Ok(())
    }

    #[inline(always)]
    pub fn is_computed(&self, code: u32) -> bool {
        debug_assert!(code < self.dict_len);
        // SAFETY: `code < dict_len` implies `(code >> 6) < computed.len()`.
        let word = unsafe { *self.computed.get_unchecked((code >> 6) as usize) };
        (word & (1u64 << (code & 63))) != 0
    }

    /// Populates `code` in the cache by hashing its `VARCHAR` dictionary entry and copying its
    /// bytes once into `heap`.
    ///
    /// # Safety
    /// `dict` describes a valid `VARCHAR` dictionary column whose memory stays readable for this
    /// call, and `code < self.dict_len`.
    pub unsafe fn populate(
        &mut self,
        code: u32,
        dict: &DictInput,
        column: u32,
        physical: usize,
        heap: &mut Heap,
    ) -> KernelResult<()> {
        debug_assert!(code < self.dict_len);
        // SAFETY: forwarded to the caller.
        let view = unsafe { dict.view_of_code(code, column, physical) }?;
        // SAFETY: `view` points at readable bytes of `dict` for this call.
        let word = unsafe { Word::of::<Utf8>(view, ()) }?;
        let owned = if word.is_free() {
            Word::FREE
        } else {
            word.own(heap)?
        };
        // SAFETY: `code < dict_len == words.len()`.
        unsafe {
            *self.words.get_unchecked_mut(code as usize) = CachedWord(owned);
            *self.computed.get_unchecked_mut((code >> 6) as usize) |= 1u64 << (code & 63);
        }
        Ok(())
    }

    /// Returns the already-populated `Word<()>` for `code`.
    ///
    /// # Safety
    /// `code < self.dict_len` and [`DictWordCache::is_computed`] is `true` for `code`.
    #[inline(always)]
    pub unsafe fn get_unchecked(&self, code: u32) -> Word<()> {
        debug_assert!(self.is_computed(code));
        // SAFETY: forwarded to the caller.
        unsafe { self.words.get_unchecked(code as usize).0 }
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::allocator::TestAllocatorState;
    use crate::kernel::expr::input::VARCHAR_ASCII;
    use crate::kernel::expr::types::SqlType;
    use crate::kernel::expr::vector::Sel;

    fn make_varchar_dict_entries(strings: &[&str]) -> Vec<[u64; 2]> {
        strings
            .iter()
            .map(|s| {
                let len = s.len() as u32;
                let flags = if s.is_ascii() || len == 0 {
                    VARCHAR_ASCII as u32 | 1
                } else {
                    1
                };
                [((len << 4) | flags) as u64, s.as_ptr() as u64]
            })
            .collect()
    }

    #[test]
    fn dict_group_cache_hits_misses_rotation_and_renew() {
        let tas = TestAllocatorState::new();
        let alloc = tas.allocator();
        let mut cache = DictGroupCache::new(&alloc);

        let strings = ["alpha", "beta", "gamma"];
        let aux = make_varchar_dict_entries(&strings);
        let codes: Vec<i32> = vec![0, 2, -1, 0, 2, -1, 1];
        let desc = ColumnDesc {
            layout: layout::DICT,
            ty: SqlType::VARCHAR.code(),
            data: codes.as_ptr() as u64,
            data_size: (codes.len() * 4) as u64,
            aux: aux.as_ptr() as u64,
            aux_size: (aux.len() * 16) as u64,
            identity_step: 1,
            symbols: 101,
            ..ColumnDesc::default()
        };
        let dict = unsafe {
            DictInput::parse(
                &desc,
                0,
                SqlType::VARCHAR,
                codes.len(),
                Sel::All(codes.len()),
            )
        }
        .unwrap();
        cache.prepare(dict.dict_id, dict.dict_len).unwrap();

        let mut numbers = vec![0u32; codes.len()];
        let out = cache
            .probe_pass1(&dict, 0, codes.len(), &mut numbers)
            .unwrap();
        assert_eq!(out, Pass1Outcome { has_misses: true, null_missed: true });
        let missed = cache.build_missed_i32(out.null_missed).unwrap().to_vec();
        assert_eq!(missed, vec![0, 2, 1, -1]);
        {
            let mg = cache.missed_groups_mut(missed.len()).unwrap();
            mg.copy_from_slice(&[10, 20, 30, 40]);
        }
        cache.commit_misses(out.null_missed);
        cache.gather_pass3(&dict, codes.len(), &mut numbers);
        assert_eq!(numbers, vec![10, 20, 40, 10, 20, 40, 30]);

        // Second pass on same dict_id: 100% cache hit in Pass 1!
        numbers.fill(999);
        let out2 = cache
            .probe_pass1(&dict, 0, codes.len(), &mut numbers)
            .unwrap();
        assert_eq!(out2, Pass1Outcome { has_misses: false, null_missed: false });
        assert_eq!(numbers, vec![10, 20, 40, 10, 20, 40, 30]);

        // Rotation to dict_id = 202 clears cached mappings.
        cache.prepare(202, 3).unwrap();
        let desc2 = ColumnDesc { symbols: 202, ..desc };
        let dict2 = unsafe {
            DictInput::parse(
                &desc2,
                0,
                SqlType::VARCHAR,
                codes.len(),
                Sel::All(codes.len()),
            )
        }
        .unwrap();
        let out3 = cache
            .probe_pass1(&dict2, 0, codes.len(), &mut numbers)
            .unwrap();
        assert_eq!(out3, Pass1Outcome { has_misses: true, null_missed: true });
        cache.clear_pending();

        // Renew frees memory under Excess::new(usize::MAX).
        let before = tas.rss_mem_used();
        assert!(before > 0);
        cache.renew(&mut Excess::new(usize::MAX));
        assert_eq!(tas.rss_mem_used(), 0);
    }

    #[test]
    fn dict_seen_bits_rollback_and_rotation() {
        let tas = TestAllocatorState::new();
        let mut seen = DictSeenBits::new(&tas.allocator());
        seen.prepare(1, 130, 0x1000).unwrap();
        assert!(!seen.test(0));
        assert!(!seen.test(64));
        assert!(!seen.test(129));
        seen.set(0);
        seen.set(64);
        seen.set(129);
        seen.set_null();
        assert!(seen.test(0) && seen.test(64) && seen.test(129) && seen.has_seen_null());

        seen.rollback_codes(&[64, -1]);
        assert!(seen.test(0));
        assert!(!seen.test(64));
        assert!(seen.test(129));
        assert!(!seen.has_seen_null());

        // Rotating state_addr or dict_id clears all bits.
        seen.prepare(1, 130, 0x2000).unwrap();
        assert!(!seen.test(0) && !seen.test(129));

        seen.renew(&mut Excess::new(usize::MAX));
        assert_eq!(tas.rss_mem_used(), 0);
    }

    #[test]
    fn dict_hash_cache_handles_zero_hash_accurately() {
        let tas = TestAllocatorState::new();
        let mut cache = DictHashCache::new(&tas.allocator());
        cache.prepare(7, 10).unwrap();
        let mut calls = 0;
        let h1 = cache.get_or_compute(3, || {
            calls += 1;
            0
        });
        let h2 = cache.get_or_compute(3, || {
            calls += 1;
            12345
        });
        assert_eq!(h1, 0);
        assert_eq!(h2, 0);
        assert_eq!(calls, 1, "hash value 0 must remain cached");

        cache.renew(&mut Excess::new(usize::MAX));
        assert_eq!(tas.rss_mem_used(), 0);
    }

    #[test]
    fn dict_word_cache_resets_on_heap_clear() {
        let tas = TestAllocatorState::new();
        let alloc = tas.allocator();
        let mut heap = Heap::new(alloc.clone());
        let mut cache = DictWordCache::new(&alloc);

        let strings = ["hello", ""];
        let aux = make_varchar_dict_entries(&strings);
        let codes = [0i32, 1];
        let desc = ColumnDesc {
            layout: layout::DICT,
            ty: SqlType::VARCHAR.code(),
            data: codes.as_ptr() as u64,
            data_size: 8,
            aux: aux.as_ptr() as u64,
            aux_size: 32,
            identity_step: 1,
            symbols: 55,
            ..ColumnDesc::default()
        };
        let dict = unsafe { DictInput::parse(&desc, 0, SqlType::VARCHAR, 2, Sel::All(2)) }.unwrap();
        cache.prepare(dict.dict_id, dict.dict_len, &heap).unwrap();
        // `prepare` must not allocate inside `heap` or touch `heap.texts`.
        assert!(heap.texts.is_empty());
        assert_eq!(heap.allocated(), 0);
        unsafe {
            cache.populate(0, &dict, 0, 0, &mut heap).unwrap();
            cache.populate(1, &dict, 0, 1, &mut heap).unwrap();
            assert_eq!(cache.get_unchecked(0).bytes(), b"hello");
            assert_eq!(cache.get_unchecked(1).bytes(), b"");
        }

        // Clearing the heap increments `heap.generation()`, so `prepare` resets the cache.
        heap.clear(false);
        cache.prepare(dict.dict_id, dict.dict_len, &heap).unwrap();
        assert!(!cache.is_computed(0));
        assert!(!cache.is_computed(1));

        // Swapping to another heap changes `heap.owner()`, also resetting the cache.
        unsafe { cache.populate(0, &dict, 0, 0, &mut heap).unwrap() };
        assert!(cache.is_computed(0));
        let other_heap = Heap::new(alloc);
        cache
            .prepare(dict.dict_id, dict.dict_len, &other_heap)
            .unwrap();
        assert!(!cache.is_computed(0));

        cache.renew(&mut Excess::new(usize::MAX));
        heap.renew(&mut Excess::new(usize::MAX));
        assert_eq!(tas.rss_mem_used(), 0);
    }
}
