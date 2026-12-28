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

//! Per-driver row-group dictionary probe cache for single-key [`layout::DICT`] hash joins.
//!
//! Caches build-table lookup results keyed by Parquet row-group dictionary code (`0..dict_len`
//! plus SQL NULL `-1`) so repeated codes within a row group resolve in a single array load
//! without string decoding, hashing, hash-table probing, or key comparison.
//!
//! Safety invariants:
//! - Validated against `(build_id, dict_id, dict_len, aux_size, mode)` and explicitly invalidated
//!   on build replacement (`build_id` change) and [`Renew::renew`], so stale build row addresses
//!   can never be read.
//! - Capped at [`MAX_DICT_CACHE_ENTRIES`] and backed by `QdbAllocator` [`AcVec`]s.
//! - Only used when `!table.has_collisions` and `spec.extension == Extension::ByKeys`. For
//!   `KeyForm::Hash`, Pass 2 verifies exact key equality once per unique missed code so
//!   probe-vs-build 64-bit hash collisions cache as `NO_MATCH` / `NOT_FOUND`.

use crate::allocator::{AcVec, QdbAllocator};
use crate::kernel::error::KernelResult;
use crate::kernel::expr::input::{DictInput, Mapping};
use crate::kernel::group::dict_cache::MAX_DICT_CACHE_ENTRIES;
use crate::kernel::lists::{renew_all, room_for, Excess, Renew};
use std::hint::select_unpredictable;

/// Presence-mode sentinels (`code -> u8`).
const P_UNMAPPED: u8 = 0;
const P_PENDING: u8 = 1;
const P_NOT_FOUND: u8 = 2;
const P_FOUND: u8 = 3;

/// Address-mode sentinels (`code -> u64`). Valid build row addresses are heap-allocated and
/// aligned to at least 8 bytes, so every real build row satisfies `addr >= A_MIN_ROW`.
const A_UNMAPPED: u64 = 0;
const A_PENDING: u64 = 1;
const A_NO_MATCH: u64 = 2;
const A_MIN_ROW: u64 = 4;

/// Which cached representation matches the join's build index and kind.
#[derive(Copy, Clone, Debug, PartialEq, Eq)]
pub(super) enum CacheMode {
    /// `u8` presence (`SEMI`/`ANTI` without residual, or any join over `Index::Set`).
    Presence,
    /// `u64` build head row address (`INNER`/`LEFT`/`RIGHT`/`FULL`/`MARK`/`BuildSemi`/`BuildAnti`,
    /// or `SEMI`/`ANTI` with residual, over `Index::Hashed` or `Index::Ordered`).
    Address,
}

/// Result of a Pass 1 cache probe over a batch of `rows` rows.
#[derive(Copy, Clone, Debug, PartialEq, Eq)]
pub(super) struct Pass1Result {
    /// Number of entries written (or matched count for counting joins) when `!has_misses`.
    pub written: usize,
    /// Whether any row hit an unmapped code (or unmapped NULL) and needs Pass 2 + Pass 3.
    pub has_misses: bool,
    /// Whether `code == -1` missed and must be resolved in Pass 2.
    pub null_missed: bool,
}

/// Per-`ProbeDriver` row-group dictionary probe cache.
pub(super) struct DictJoinProbeCache {
    build_id: u64,
    dict_id: u64,
    dict_len: u32,
    aux_size: u64,
    mode: CacheMode,
    code_to_presence: AcVec<u8>,
    null_presence: u8,
    code_to_row: AcVec<u64>,
    null_row_addr: u64,
    missed_codes: AcVec<u32>,
    missed_i32: AcVec<i32>,
    missed_rows: AcVec<u64>,
    cmp_at: AcVec<u32>,
    cmp_build: AcVec<u64>,
}

impl Renew for DictJoinProbeCache {
    fn renew(&mut self, excess: &mut Excess) {
        self.invalidate();
        let Self {
            code_to_presence,
            code_to_row,
            missed_codes,
            missed_i32,
            missed_rows,
            cmp_at,
            cmp_build,
            ..
        } = self;
        renew_all(
            &mut [
                code_to_presence,
                code_to_row,
                missed_codes,
                missed_i32,
                missed_rows,
                cmp_at,
                cmp_build,
            ],
            excess,
        );
    }
}

impl DictJoinProbeCache {
    pub(super) fn new(allocator: &QdbAllocator) -> Self {
        Self {
            build_id: 0,
            dict_id: 0,
            dict_len: 0,
            aux_size: 0,
            mode: CacheMode::Presence,
            code_to_presence: AcVec::new_in(allocator.clone()),
            null_presence: P_UNMAPPED,
            code_to_row: AcVec::new_in(allocator.clone()),
            null_row_addr: A_UNMAPPED,
            missed_codes: AcVec::new_in(allocator.clone()),
            missed_i32: AcVec::new_in(allocator.clone()),
            missed_rows: AcVec::new_in(allocator.clone()),
            cmp_at: AcVec::new_in(allocator.clone()),
            cmp_build: AcVec::new_in(allocator.clone()),
        }
    }

    /// Invalidates all cached build-table mappings (for example on build change or renewal).
    pub(super) fn invalidate(&mut self) {
        self.build_id = 0;
        self.dict_id = 0;
        self.dict_len = 0;
        self.aux_size = 0;
        self.null_presence = P_UNMAPPED;
        self.null_row_addr = A_UNMAPPED;
        self.missed_codes.clear();
        self.missed_i32.clear();
    }

    /// Ensures the cache matches `(build_id, dict_id, dict_len, aux_size, mode)`, resetting
    /// entries whenever the build table, row-group dictionary, or mode changes.
    ///
    /// Pass `null_may_match = true` when `code == -1` can match a build row (either
    /// `is_null_equal` or a key type without a SQL NULL such as `BOOLEAN`, `BYTE`, or `SHORT`,
    /// where `code == -1` decodes to zero).
    pub(super) fn prepare(
        &mut self,
        build_id: u64,
        dict_id: u64,
        dict_len: u32,
        aux_size: u64,
        mode: CacheMode,
        null_may_match: bool,
    ) -> KernelResult<()> {
        debug_assert!(build_id != 0 && dict_id != 0 && dict_len <= MAX_DICT_CACHE_ENTRIES);
        if self.build_id != build_id
            || self.dict_id != dict_id
            || self.dict_len != dict_len
            || self.aux_size != aux_size
            || self.mode != mode
        {
            // Invalidate metadata before allocating so OOM never leaves a half-initialized cache.
            self.invalidate();
            match mode {
                CacheMode::Presence => {
                    self.code_to_presence.clear();
                    self.code_to_presence
                        .resize(dict_len as usize, P_UNMAPPED)?;
                    self.null_presence = if null_may_match {
                        P_UNMAPPED
                    } else {
                        P_NOT_FOUND
                    };
                }
                CacheMode::Address => {
                    self.code_to_row.clear();
                    self.code_to_row.resize(dict_len as usize, A_UNMAPPED)?;
                    self.null_row_addr = if null_may_match {
                        A_UNMAPPED
                    } else {
                        A_NO_MATCH
                    };
                }
            }
            self.build_id = build_id;
            self.dict_id = dict_id;
            self.dict_len = dict_len;
            self.aux_size = aux_size;
            self.mode = mode;
        }
        self.missed_codes.clear();
        self.missed_i32.clear();
        Ok(())
    }

    /// Rolls back every `PENDING` slot queued during Pass 1 back to `UNMAPPED`.
    pub(super) fn clear_pending(&mut self) {
        match self.mode {
            CacheMode::Presence => {
                clear_pending_presence(&mut self.code_to_presence, &mut self.missed_codes);
            }
            CacheMode::Address => {
                clear_pending_address(&mut self.code_to_row, &mut self.missed_codes);
            }
        }
        self.missed_i32.clear();
    }

    /// Populates `missed_i32` with the unique missed non-null codes plus an optional trailing `-1`.
    pub(super) fn build_missed_i32(&mut self, null_missed: bool) -> KernelResult<&[i32]> {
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

    /// Returns a scratch buffer of length `count` for Pass 2 build row addresses.
    pub(super) fn missed_rows_mut(&mut self, count: usize) -> KernelResult<&mut [u64]> {
        room_for(count, &mut self.missed_rows)
    }

    /// Scratch buffers for `KeyForm::Hash` key-equality comparison in Pass 2.
    pub(super) fn cmp_scratch(&mut self) -> (&mut AcVec<u64>, &mut AcVec<u32>, &mut AcVec<u64>) {
        (&mut self.missed_rows, &mut self.cmp_at, &mut self.cmp_build)
    }

    /// Commits Pass 2 results from `self.missed_rows` into the active mode's cache array.
    pub(super) fn commit_misses(&mut self, null_missed: bool) {
        let count = self.missed_codes.len();
        debug_assert!(self.missed_rows.len() >= count + usize::from(null_missed));
        match self.mode {
            CacheMode::Presence => {
                for (&code, &row) in self.missed_codes.iter().zip(self.missed_rows.iter()) {
                    let val = if row != 0 { P_FOUND } else { P_NOT_FOUND };
                    // SAFETY: Pass 1 validated `code < code_to_presence.len()`.
                    unsafe { *self.code_to_presence.get_unchecked_mut(code as usize) = val };
                }
                if null_missed {
                    self.null_presence = if self.missed_rows[count] != 0 {
                        P_FOUND
                    } else {
                        P_NOT_FOUND
                    };
                }
            }
            CacheMode::Address => {
                for (&code, &row) in self.missed_codes.iter().zip(self.missed_rows.iter()) {
                    debug_assert!(row == 0 || row >= A_MIN_ROW);
                    let val = if row != 0 { row } else { A_NO_MATCH };
                    // SAFETY: Pass 1 validated `code < code_to_row.len()`.
                    unsafe { *self.code_to_row.get_unchecked_mut(code as usize) = val };
                }
                if null_missed {
                    let row = self.missed_rows[count];
                    debug_assert!(row == 0 || row >= A_MIN_ROW);
                    self.null_row_addr = if row != 0 { row } else { A_NO_MATCH };
                }
            }
        }
        self.missed_codes.clear();
        self.missed_i32.clear();
    }

    /// Pass 1 (Presence, `SEMI`/`ANTI` filter): validates every code, deduplicates misses, and
    /// writes row indices matching `WANT_FOUND` directly into `probe_out[..rows]`.
    pub(super) fn probe_presence_filter_pass1<const WANT_FOUND: bool>(
        &mut self,
        dict: &DictInput,
        column: u32,
        rows: usize,
        probe_out: &mut [u32],
    ) -> KernelResult<Pass1Result> {
        debug_assert_eq!(self.mode, CacheMode::Presence);
        let probe_out = &mut probe_out[..rows];
        let want = if WANT_FOUND { P_FOUND } else { P_NOT_FOUND };
        let Self { code_to_presence, missed_codes, null_presence, .. } = self;
        let c2p = &mut code_to_presence[..];
        let mut written = 0usize;
        let mut has_misses = false;
        let mut null_missed = false;

        match &dict.mapping {
            Mapping::Empty => {}
            &Mapping::Shared(physical) => {
                let code = dict.code_at_physical(physical);
                let p = lookup_presence_pass1(
                    code,
                    column,
                    physical,
                    c2p,
                    missed_codes,
                    *null_presence,
                    &mut has_misses,
                    &mut null_missed,
                )?;
                if !has_misses && p == want {
                    for (i, dst) in probe_out.iter_mut().enumerate() {
                        *dst = i as u32;
                    }
                    written = rows;
                }
            }
            _ => for_each_non_shared_fallible(dict, rows, |i, physical, code| {
                let p = lookup_presence_pass1(
                    code,
                    column,
                    physical,
                    c2p,
                    missed_codes,
                    *null_presence,
                    &mut has_misses,
                    &mut null_missed,
                )?;
                // SAFETY: `written <= i < rows == probe_out.len()`.
                unsafe { *probe_out.get_unchecked_mut(written) = i as u32 };
                written += (p == want) as usize;
                Ok(())
            })?,
        }
        Ok(Pass1Result { written, has_misses, null_missed })
    }

    /// Pass 3 (Presence, `SEMI`/`ANTI` filter): fills `probe_out[..rows]` from the complete cache.
    ///
    /// # Safety
    /// Pass 1 validated every code in `dict` over `rows` against `self` (`code == -1` or
    /// `(code as u32) < self.code_to_presence.len()`) and Pass 2 resolved all missed entries.
    pub(super) unsafe fn gather_presence_filter_pass3<const WANT_FOUND: bool>(
        &self,
        dict: &DictInput,
        rows: usize,
        probe_out: &mut [u32],
    ) -> usize {
        debug_assert_eq!(self.mode, CacheMode::Presence);
        let probe_out = &mut probe_out[..rows];
        let want = if WANT_FOUND { P_FOUND } else { P_NOT_FOUND };
        let c2p = &self.code_to_presence[..];
        let null_presence = self.null_presence;
        let mut written = 0usize;

        match &dict.mapping {
            Mapping::Empty => {}
            &Mapping::Shared(physical) => {
                // SAFETY: forwarded to the caller.
                let p = unsafe {
                    read_presence_validated(dict.code_at_physical(physical), c2p, null_presence)
                };
                if p == want {
                    for (i, dst) in probe_out.iter_mut().enumerate() {
                        *dst = i as u32;
                    }
                    written = rows;
                }
            }
            _ => for_each_non_shared(dict, rows, |i, code| {
                // SAFETY: forwarded to the caller; `written <= i < rows == probe_out.len()`.
                unsafe {
                    let p = read_presence_validated(code, c2p, null_presence);
                    *probe_out.get_unchecked_mut(written) = i as u32;
                    written += (p == want) as usize;
                }
            }),
        }
        written
    }

    /// Pass 1 (Presence, `COUNT` over `Index::Set`): validates codes, deduplicates misses, and
    /// counts matching rows.
    pub(super) fn probe_presence_count_pass1(
        &mut self,
        dict: &DictInput,
        column: u32,
        rows: usize,
    ) -> KernelResult<Pass1Result> {
        debug_assert_eq!(self.mode, CacheMode::Presence);
        let Self { code_to_presence, missed_codes, null_presence, .. } = self;
        let c2p = &mut code_to_presence[..];
        let mut found = 0usize;
        let mut has_misses = false;
        let mut null_missed = false;

        match &dict.mapping {
            Mapping::Empty => {}
            &Mapping::Shared(physical) => {
                let code = dict.code_at_physical(physical);
                let p = lookup_presence_pass1(
                    code,
                    column,
                    physical,
                    c2p,
                    missed_codes,
                    *null_presence,
                    &mut has_misses,
                    &mut null_missed,
                )?;
                if !has_misses && p == P_FOUND {
                    found = rows;
                }
            }
            _ => for_each_non_shared_fallible(dict, rows, |_i, physical, code| {
                let p = lookup_presence_pass1(
                    code,
                    column,
                    physical,
                    c2p,
                    missed_codes,
                    *null_presence,
                    &mut has_misses,
                    &mut null_missed,
                )?;
                found += (p == P_FOUND) as usize;
                Ok(())
            })?,
        }
        Ok(Pass1Result { written: found, has_misses, null_missed })
    }

    /// Pass 3 (Presence, `COUNT` over `Index::Set`): counts matching rows from the complete cache.
    ///
    /// # Safety
    /// Pass 1 validated every code in `dict` over `rows` against `self` (`code == -1` or
    /// `(code as u32) < self.code_to_presence.len()`) and Pass 2 resolved all missed entries.
    pub(super) unsafe fn gather_presence_count_pass3(
        &self,
        dict: &DictInput,
        rows: usize,
    ) -> usize {
        debug_assert_eq!(self.mode, CacheMode::Presence);
        let c2p = &self.code_to_presence[..];
        let null_presence = self.null_presence;
        let mut found = 0usize;

        match &dict.mapping {
            Mapping::Empty => {}
            &Mapping::Shared(physical) => {
                // SAFETY: forwarded to the caller.
                let p = unsafe {
                    read_presence_validated(dict.code_at_physical(physical), c2p, null_presence)
                };
                if p == P_FOUND {
                    found = rows;
                }
            }
            _ => for_each_non_shared(dict, rows, |_i, code| {
                // SAFETY: forwarded to the caller.
                let p = unsafe { read_presence_validated(code, c2p, null_presence) };
                found += (p == P_FOUND) as usize;
            }),
        }
        found
    }

    /// Pass 1 (Presence, heads over `Index::Set` -- e.g. empty table or `RowUse::Repeated` pairs).
    pub(super) fn probe_presence_heads_pass1<const KEEPS_OTHERS: bool>(
        &mut self,
        dict: &DictInput,
        column: u32,
        rows: usize,
        other: u64,
        probe_out: &mut [u32],
        build_out: &mut [u64],
    ) -> KernelResult<Pass1Result> {
        debug_assert_eq!(self.mode, CacheMode::Presence);
        let probe_out = &mut probe_out[..rows];
        let build_out = &mut build_out[..rows];
        let Self { code_to_presence, missed_codes, null_presence, .. } = self;
        let c2p = &mut code_to_presence[..];
        let mut written = 0usize;
        let mut has_misses = false;
        let mut null_missed = false;

        match &dict.mapping {
            Mapping::Empty => {}
            &Mapping::Shared(physical) => {
                let code = dict.code_at_physical(physical);
                let p = lookup_presence_pass1(
                    code,
                    column,
                    physical,
                    c2p,
                    missed_codes,
                    *null_presence,
                    &mut has_misses,
                    &mut null_missed,
                )?;
                if !has_misses {
                    let is_found = p == P_FOUND;
                    if KEEPS_OTHERS || is_found {
                        let build = if is_found { 1 } else { other };
                        for (i, dst) in probe_out.iter_mut().enumerate() {
                            *dst = i as u32;
                        }
                        build_out.fill(build);
                        written = rows;
                    }
                }
            }
            _ => for_each_non_shared_fallible(dict, rows, |i, physical, code| {
                let p = lookup_presence_pass1(
                    code,
                    column,
                    physical,
                    c2p,
                    missed_codes,
                    *null_presence,
                    &mut has_misses,
                    &mut null_missed,
                )?;
                let is_found = p == P_FOUND;
                // SAFETY: `written <= i < rows == probe_out.len() == build_out.len()`.
                unsafe {
                    *probe_out.get_unchecked_mut(written) = i as u32;
                    *build_out.get_unchecked_mut(written) = if KEEPS_OTHERS {
                        select_unpredictable(is_found, 1, other)
                    } else {
                        1
                    };
                }
                written += (KEEPS_OTHERS | is_found) as usize;
                Ok(())
            })?,
        }
        Ok(Pass1Result { written, has_misses, null_missed })
    }

    /// Pass 3 (Presence, heads over `Index::Set`).
    ///
    /// # Safety
    /// Pass 1 validated every code in `dict` over `rows` against `self` (`code == -1` or
    /// `(code as u32) < self.code_to_presence.len()`) and Pass 2 resolved all missed entries.
    pub(super) unsafe fn gather_presence_heads_pass3<const KEEPS_OTHERS: bool>(
        &self,
        dict: &DictInput,
        rows: usize,
        other: u64,
        probe_out: &mut [u32],
        build_out: &mut [u64],
    ) -> usize {
        debug_assert_eq!(self.mode, CacheMode::Presence);
        let probe_out = &mut probe_out[..rows];
        let build_out = &mut build_out[..rows];
        let c2p = &self.code_to_presence[..];
        let null_presence = self.null_presence;
        let mut written = 0usize;

        match &dict.mapping {
            Mapping::Empty => {}
            &Mapping::Shared(physical) => {
                // SAFETY: forwarded to the caller.
                let is_found = unsafe {
                    read_presence_validated(dict.code_at_physical(physical), c2p, null_presence)
                } == P_FOUND;
                if KEEPS_OTHERS || is_found {
                    let build = if is_found { 1 } else { other };
                    for (i, dst) in probe_out.iter_mut().enumerate() {
                        *dst = i as u32;
                    }
                    build_out.fill(build);
                    written = rows;
                }
            }
            _ => for_each_non_shared(dict, rows, |i, code| {
                // SAFETY: forwarded to the caller; `written <= i < rows == probe_out.len() == build_out.len()`.
                unsafe {
                    let is_found = read_presence_validated(code, c2p, null_presence) == P_FOUND;
                    *probe_out.get_unchecked_mut(written) = i as u32;
                    *build_out.get_unchecked_mut(written) = if KEEPS_OTHERS {
                        select_unpredictable(is_found, 1, other)
                    } else {
                        1
                    };
                    written += (KEEPS_OTHERS | is_found) as usize;
                }
            }),
        }
        written
    }

    /// Pass 1 (Address): validates every code, deduplicates misses, and writes matched
    /// `(probe_row, build_head_addr)` pairs (and `(probe_row, other)` for unmatched rows when
    /// `KEEPS_OTHERS`) directly into `(probe_out[..rows], build_out[..rows])`.
    pub(super) fn probe_address_pass1<const KEEPS_OTHERS: bool>(
        &mut self,
        dict: &DictInput,
        column: u32,
        rows: usize,
        other: u64,
        probe_out: &mut [u32],
        build_out: &mut [u64],
    ) -> KernelResult<Pass1Result> {
        debug_assert_eq!(self.mode, CacheMode::Address);
        let probe_out = &mut probe_out[..rows];
        let build_out = &mut build_out[..rows];
        let Self { code_to_row, missed_codes, null_row_addr, .. } = self;
        let c2r = &mut code_to_row[..];
        let mut written = 0usize;
        let mut has_misses = false;
        let mut null_missed = false;

        match &dict.mapping {
            Mapping::Empty => {}
            &Mapping::Shared(physical) => {
                let code = dict.code_at_physical(physical);
                let addr = lookup_address_pass1(
                    code,
                    column,
                    physical,
                    c2r,
                    missed_codes,
                    *null_row_addr,
                    &mut has_misses,
                    &mut null_missed,
                )?;
                if !has_misses {
                    let is_found = addr >= A_MIN_ROW;
                    if KEEPS_OTHERS || is_found {
                        let build = if is_found { addr } else { other };
                        for (i, dst) in probe_out.iter_mut().enumerate() {
                            *dst = i as u32;
                        }
                        build_out.fill(build);
                        written = rows;
                    }
                }
            }
            _ => for_each_non_shared_fallible(dict, rows, |i, physical, code| {
                let addr = lookup_address_pass1(
                    code,
                    column,
                    physical,
                    c2r,
                    missed_codes,
                    *null_row_addr,
                    &mut has_misses,
                    &mut null_missed,
                )?;
                let is_found = addr >= A_MIN_ROW;
                // SAFETY: `written <= i < rows == probe_out.len() == build_out.len()`.
                unsafe {
                    *probe_out.get_unchecked_mut(written) = i as u32;
                    *build_out.get_unchecked_mut(written) = if KEEPS_OTHERS {
                        select_unpredictable(is_found, addr, other)
                    } else {
                        addr
                    };
                }
                written += (KEEPS_OTHERS | is_found) as usize;
                Ok(())
            })?,
        }
        Ok(Pass1Result { written, has_misses, null_missed })
    }

    /// Pass 3 (Address): gathers `(probe_row, build_head_addr)` from the complete cache.
    ///
    /// # Safety
    /// Pass 1 validated every code in `dict` over `rows` against `self` (`code == -1` or
    /// `(code as u32) < self.code_to_row.len()`) and Pass 2 resolved all missed entries.
    pub(super) unsafe fn gather_address_pass3<const KEEPS_OTHERS: bool>(
        &self,
        dict: &DictInput,
        rows: usize,
        other: u64,
        probe_out: &mut [u32],
        build_out: &mut [u64],
    ) -> usize {
        debug_assert_eq!(self.mode, CacheMode::Address);
        let probe_out = &mut probe_out[..rows];
        let build_out = &mut build_out[..rows];
        let c2r = &self.code_to_row[..];
        let null_row_addr = self.null_row_addr;
        let mut written = 0usize;

        match &dict.mapping {
            Mapping::Empty => {}
            &Mapping::Shared(physical) => {
                // SAFETY: forwarded to the caller.
                let addr = unsafe {
                    read_address_validated(dict.code_at_physical(physical), c2r, null_row_addr)
                };
                let is_found = addr >= A_MIN_ROW;
                if KEEPS_OTHERS || is_found {
                    let build = if is_found { addr } else { other };
                    for (i, dst) in probe_out.iter_mut().enumerate() {
                        *dst = i as u32;
                    }
                    build_out.fill(build);
                    written = rows;
                }
            }
            _ => for_each_non_shared(dict, rows, |i, code| {
                // SAFETY: forwarded to the caller; `written <= i < rows == probe_out.len() == build_out.len()`.
                unsafe {
                    let addr = read_address_validated(code, c2r, null_row_addr);
                    let is_found = addr >= A_MIN_ROW;
                    *probe_out.get_unchecked_mut(written) = i as u32;
                    *build_out.get_unchecked_mut(written) = if KEEPS_OTHERS {
                        select_unpredictable(is_found, addr, other)
                    } else {
                        addr
                    };
                    written += (KEEPS_OTHERS | is_found) as usize;
                }
            }),
        }
        written
    }
}

/// Iterates non-`Shared`, non-`Empty` mappings fallibly, yielding `(logical_row, physical_row, code)`.
#[inline(always)]
fn for_each_non_shared_fallible(
    dict: &DictInput,
    rows: usize,
    mut f: impl FnMut(usize, usize, i32) -> KernelResult<()>,
) -> KernelResult<()> {
    match &dict.mapping {
        Mapping::Empty | Mapping::Shared(_) => {}
        &Mapping::Run { start, step: 1 } => {
            let start = start as usize;
            for (i, &code) in dict.codes_slice(start, rows).iter().enumerate() {
                f(i, start + i, code)?;
            }
        }
        &Mapping::Index(index) => {
            for (i, &phys) in index[..rows].iter().enumerate() {
                let physical = phys as usize;
                f(i, physical, dict.code_at_physical(physical))?;
            }
        }
        &Mapping::Run { start, step } => {
            for i in 0..rows {
                let physical = (start + step * i as i64) as usize;
                f(i, physical, dict.code_at_physical(physical))?;
            }
        }
    }
    Ok(())
}

/// Iterates non-`Shared`, non-`Empty` mappings infallibly, yielding `(logical_row, code)`.
#[inline(always)]
fn for_each_non_shared(dict: &DictInput, rows: usize, mut f: impl FnMut(usize, i32)) {
    match &dict.mapping {
        Mapping::Empty | Mapping::Shared(_) => {}
        &Mapping::Run { start, step: 1 } => {
            for (i, &code) in dict.codes_slice(start as usize, rows).iter().enumerate() {
                f(i, code);
            }
        }
        &Mapping::Index(index) => {
            for (i, &phys) in index[..rows].iter().enumerate() {
                f(i, dict.code_at_physical(phys as usize));
            }
        }
        &Mapping::Run { start, step } => {
            for i in 0..rows {
                let physical = (start + step * i as i64) as usize;
                f(i, dict.code_at_physical(physical));
            }
        }
    }
}

#[inline(always)]
#[allow(clippy::too_many_arguments)]
fn lookup_presence_pass1(
    code: i32,
    column: u32,
    physical: usize,
    c2p: &mut [u8],
    missed_codes: &mut AcVec<u32>,
    null_presence: u8,
    has_misses: &mut bool,
    null_missed: &mut bool,
) -> KernelResult<u8> {
    let dict_len = c2p.len() as u32;
    if (code as u32) < dict_len {
        // SAFETY: `(code as u32) < dict_len == c2p.len()`.
        let val = unsafe { *c2p.get_unchecked(code as usize) };
        if val < P_NOT_FOUND {
            record_miss_presence(code as u32, val, c2p, missed_codes, has_misses)?;
        }
        Ok(val)
    } else if code == -1 {
        if null_presence == P_UNMAPPED {
            *null_missed = true;
            *has_misses = true;
        }
        Ok(null_presence)
    } else {
        invalid_code_presence(c2p, missed_codes, column, physical, code, dict_len)
    }
}

/// Reads a presence entry for `code` already validated in Pass 1.
///
/// # Safety
/// Either `code < 0` or `(code as usize) < c2p.len()`.
#[inline(always)]
unsafe fn read_presence_validated(code: i32, c2p: &[u8], null_presence: u8) -> u8 {
    if code < 0 {
        null_presence
    } else {
        // SAFETY: forwarded to the caller.
        unsafe { *c2p.get_unchecked(code as usize) }
    }
}

#[inline(always)]
#[allow(clippy::too_many_arguments)]
fn lookup_address_pass1(
    code: i32,
    column: u32,
    physical: usize,
    c2r: &mut [u64],
    missed_codes: &mut AcVec<u32>,
    null_row_addr: u64,
    has_misses: &mut bool,
    null_missed: &mut bool,
) -> KernelResult<u64> {
    let dict_len = c2r.len() as u32;
    if (code as u32) < dict_len {
        // SAFETY: `(code as u32) < dict_len == c2r.len()`.
        let val = unsafe { *c2r.get_unchecked(code as usize) };
        if val < A_NO_MATCH {
            record_miss_address(code as u32, val, c2r, missed_codes, has_misses)?;
        }
        Ok(val)
    } else if code == -1 {
        if null_row_addr == A_UNMAPPED {
            *null_missed = true;
            *has_misses = true;
        }
        Ok(null_row_addr)
    } else {
        invalid_code_address(c2r, missed_codes, column, physical, code, dict_len)
    }
}

/// Reads a build row address for `code` already validated in Pass 1.
///
/// # Safety
/// Either `code < 0` or `(code as usize) < c2r.len()`.
#[inline(always)]
unsafe fn read_address_validated(code: i32, c2r: &[u64], null_row_addr: u64) -> u64 {
    if code < 0 {
        null_row_addr
    } else {
        // SAFETY: forwarded to the caller.
        unsafe { *c2r.get_unchecked(code as usize) }
    }
}

#[cold]
#[inline(never)]
fn record_miss_presence(
    code: u32,
    val: u8,
    c2p: &mut [u8],
    missed_codes: &mut AcVec<u32>,
    has_misses: &mut bool,
) -> KernelResult<()> {
    if val == P_UNMAPPED {
        if let Err(err) = missed_codes.push(code) {
            clear_pending_presence(c2p, missed_codes);
            return Err(err.into());
        }
        if let Some(slot) = c2p.get_mut(code as usize) {
            *slot = P_PENDING;
        }
    }
    *has_misses = true;
    Ok(())
}

#[cold]
#[inline(never)]
fn record_miss_address(
    code: u32,
    val: u64,
    c2r: &mut [u64],
    missed_codes: &mut AcVec<u32>,
    has_misses: &mut bool,
) -> KernelResult<()> {
    if val == A_UNMAPPED {
        if let Err(err) = missed_codes.push(code) {
            clear_pending_address(c2r, missed_codes);
            return Err(err.into());
        }
        if let Some(slot) = c2r.get_mut(code as usize) {
            *slot = A_PENDING;
        }
    }
    *has_misses = true;
    Ok(())
}

#[cold]
#[inline(never)]
fn invalid_code_presence(
    c2p: &mut [u8],
    missed_codes: &mut AcVec<u32>,
    column: u32,
    physical: usize,
    code: i32,
    dict_len: u32,
) -> KernelResult<u8> {
    clear_pending_presence(c2p, missed_codes);
    Err(DictInput::invalid_code(column, physical, code, dict_len))
}

#[cold]
#[inline(never)]
fn invalid_code_address(
    c2r: &mut [u64],
    missed_codes: &mut AcVec<u32>,
    column: u32,
    physical: usize,
    code: i32,
    dict_len: u32,
) -> KernelResult<u64> {
    clear_pending_address(c2r, missed_codes);
    Err(DictInput::invalid_code(column, physical, code, dict_len))
}

#[cold]
#[inline(never)]
fn clear_pending_presence(c2p: &mut [u8], missed_codes: &mut AcVec<u32>) {
    for &code in missed_codes.iter() {
        if let Some(slot) = c2p.get_mut(code as usize) {
            if *slot == P_PENDING {
                *slot = P_UNMAPPED;
            }
        }
    }
    missed_codes.clear();
}

#[cold]
#[inline(never)]
fn clear_pending_address(c2r: &mut [u64], missed_codes: &mut AcVec<u32>) {
    for &code in missed_codes.iter() {
        if let Some(slot) = c2r.get_mut(code as usize) {
            if *slot == A_PENDING {
                *slot = A_UNMAPPED;
            }
        }
    }
    missed_codes.clear();
}
