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

use crate::allocator::{AcVec, QdbAllocator};
use crate::kernel::error::KernelResult;
use crate::kernel::expr::input::{DictInput, Mapping};
use crate::kernel::group::dict_cache::MAX_DICT_CACHE_ENTRIES;
use crate::kernel::lists::{renew_all, room_for, Excess, Renew};
use std::hint::select_unpredictable;

const P_UNMAPPED: u8 = 0;
const P_PENDING: u8 = 1;
const P_NOT_FOUND: u8 = 2;
const P_FOUND: u8 = 3;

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
    pub written: usize,
    pub has_misses: bool,
    pub null_missed: bool,
}

trait CacheSlot: Copy + PartialEq {
    const UNMAPPED: Self;
    const PENDING: Self;
    fn is_unresolved(self) -> bool;
    fn is_found(self) -> bool;
    fn build_value(self) -> u64;
    fn from_row(row: u64) -> Self;
}

impl CacheSlot for u8 {
    const UNMAPPED: Self = P_UNMAPPED;
    const PENDING: Self = P_PENDING;
    #[inline(always)]
    fn is_unresolved(self) -> bool {
        self < P_NOT_FOUND
    }
    #[inline(always)]
    fn is_found(self) -> bool {
        self == P_FOUND
    }
    #[inline(always)]
    fn build_value(self) -> u64 {
        1
    }
    #[inline(always)]
    fn from_row(row: u64) -> Self {
        if row != 0 {
            P_FOUND
        } else {
            P_NOT_FOUND
        }
    }
}

impl CacheSlot for u64 {
    const UNMAPPED: Self = A_UNMAPPED;
    const PENDING: Self = A_PENDING;
    #[inline(always)]
    fn is_unresolved(self) -> bool {
        self < A_NO_MATCH
    }
    #[inline(always)]
    fn is_found(self) -> bool {
        self >= A_MIN_ROW
    }
    #[inline(always)]
    fn build_value(self) -> u64 {
        self
    }
    #[inline(always)]
    fn from_row(row: u64) -> Self {
        debug_assert!(row == 0 || row >= A_MIN_ROW);
        if row != 0 {
            row
        } else {
            A_NO_MATCH
        }
    }
}

trait ScanOut<T> {
    fn on_shared(&mut self, v: T, rows: usize);
    fn on_row(&mut self, i: usize, v: T);
}

struct FilterOut<'a, const WANT_FOUND: bool> {
    probe_out: &'a mut [u32],
    written: usize,
}

impl<const WANT_FOUND: bool> ScanOut<u8> for FilterOut<'_, WANT_FOUND> {
    #[inline(always)]
    fn on_shared(&mut self, p: u8, rows: usize) {
        let want = if WANT_FOUND { P_FOUND } else { P_NOT_FOUND };
        if p == want {
            for (i, dst) in self.probe_out.iter_mut().enumerate() {
                *dst = i as u32;
            }
            self.written = rows;
        }
    }

    #[inline(always)]
    fn on_row(&mut self, i: usize, p: u8) {
        let want = if WANT_FOUND { P_FOUND } else { P_NOT_FOUND };
        // SAFETY: `self.written <= i < self.probe_out.len()`.
        unsafe { *self.probe_out.get_unchecked_mut(self.written) = i as u32 };
        self.written += (p == want) as usize;
    }
}

struct CountOut {
    found: usize,
}

impl ScanOut<u8> for CountOut {
    #[inline(always)]
    fn on_shared(&mut self, p: u8, rows: usize) {
        if p == P_FOUND {
            self.found = rows;
        }
    }

    #[inline(always)]
    fn on_row(&mut self, _i: usize, p: u8) {
        self.found += (p == P_FOUND) as usize;
    }
}

struct HeadsOut<'a, const KEEPS_OTHERS: bool> {
    other: u64,
    probe_out: &'a mut [u32],
    build_out: &'a mut [u64],
    written: usize,
}

impl<T: CacheSlot, const KEEPS_OTHERS: bool> ScanOut<T> for HeadsOut<'_, KEEPS_OTHERS> {
    #[inline(always)]
    fn on_shared(&mut self, v: T, rows: usize) {
        let is_found = v.is_found();
        if KEEPS_OTHERS || is_found {
            for (i, dst) in self.probe_out.iter_mut().enumerate() {
                *dst = i as u32;
            }
            self.build_out.fill(if is_found {
                v.build_value()
            } else {
                self.other
            });
            self.written = rows;
        }
    }

    #[inline(always)]
    fn on_row(&mut self, i: usize, v: T) {
        let (is_found, bval) = (v.is_found(), v.build_value());
        // SAFETY: `self.written <= i < self.probe_out.len() == self.build_out.len()`.
        unsafe {
            *self.probe_out.get_unchecked_mut(self.written) = i as u32;
            *self.build_out.get_unchecked_mut(self.written) = if KEEPS_OTHERS {
                select_unpredictable(is_found, bval, self.other)
            } else {
                bval
            };
        }
        self.written += (KEEPS_OTHERS | is_found) as usize;
    }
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

    pub(super) fn invalidate(&mut self) {
        (self.build_id, self.dict_id, self.dict_len, self.aux_size) = (0, 0, 0, 0);
        (self.null_presence, self.null_row_addr) = (P_UNMAPPED, A_UNMAPPED);
        self.missed_codes.clear();
        self.missed_i32.clear();
    }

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
            (
                self.build_id,
                self.dict_id,
                self.dict_len,
                self.aux_size,
                self.mode,
            ) = (build_id, dict_id, dict_len, aux_size, mode);
        }
        self.missed_codes.clear();
        self.missed_i32.clear();
        Ok(())
    }

    pub(super) fn clear_pending(&mut self) {
        match self.mode {
            CacheMode::Presence => {
                clear_pending_slice(&mut self.code_to_presence, &mut self.missed_codes);
            }
            CacheMode::Address => {
                clear_pending_slice(&mut self.code_to_row, &mut self.missed_codes);
            }
        }
        self.missed_i32.clear();
    }

    pub(super) fn build_missed_i32(&mut self, null_missed: bool) -> KernelResult<&[i32]> {
        self.missed_i32.clear();
        self.missed_i32
            .reserve(self.missed_codes.len() + usize::from(null_missed))?;
        for &code in self.missed_codes.iter() {
            self.missed_i32.push(code as i32)?;
        }
        if null_missed {
            self.missed_i32.push(-1)?;
        }
        Ok(&self.missed_i32)
    }

    pub(super) fn missed_rows_mut(&mut self, count: usize) -> KernelResult<&mut [u64]> {
        room_for(count, &mut self.missed_rows)
    }

    pub(super) fn cmp_scratch(&mut self) -> (&mut AcVec<u64>, &mut AcVec<u32>, &mut AcVec<u64>) {
        (&mut self.missed_rows, &mut self.cmp_at, &mut self.cmp_build)
    }

    pub(super) fn commit_misses(&mut self, null_missed: bool) {
        match self.mode {
            CacheMode::Presence => commit_slice(
                &mut self.code_to_presence,
                &mut self.null_presence,
                &self.missed_codes,
                &self.missed_rows,
                null_missed,
            ),
            CacheMode::Address => commit_slice(
                &mut self.code_to_row,
                &mut self.null_row_addr,
                &self.missed_codes,
                &self.missed_rows,
                null_missed,
            ),
        }
        self.missed_codes.clear();
        self.missed_i32.clear();
    }

    pub(super) fn probe_presence_filter_pass1<const WANT_FOUND: bool>(
        &mut self,
        dict: &DictInput,
        column: u32,
        rows: usize,
        probe_out: &mut [u32],
    ) -> KernelResult<Pass1Result> {
        debug_assert_eq!(self.mode, CacheMode::Presence);
        let mut out = FilterOut::<WANT_FOUND> { probe_out: &mut probe_out[..rows], written: 0 };
        let (has_misses, null_missed) = scan_pass1(
            dict,
            column,
            rows,
            &mut self.code_to_presence,
            &mut self.missed_codes,
            self.null_presence,
            &mut out,
        )?;
        Ok(Pass1Result { written: out.written, has_misses, null_missed })
    }

    /// # Safety
    /// Pass 1 validated every code in `dict` over `rows` against `self` and Pass 2 resolved misses.
    pub(super) unsafe fn gather_presence_filter_pass3<const WANT_FOUND: bool>(
        &self,
        dict: &DictInput,
        rows: usize,
        probe_out: &mut [u32],
    ) -> usize {
        debug_assert_eq!(self.mode, CacheMode::Presence);
        let mut out = FilterOut::<WANT_FOUND> { probe_out: &mut probe_out[..rows], written: 0 };
        // SAFETY: forwarded to caller.
        unsafe {
            scan_pass3(
                dict,
                rows,
                &self.code_to_presence,
                self.null_presence,
                &mut out,
            )
        };
        out.written
    }

    pub(super) fn probe_presence_count_pass1(
        &mut self,
        dict: &DictInput,
        column: u32,
        rows: usize,
    ) -> KernelResult<Pass1Result> {
        debug_assert_eq!(self.mode, CacheMode::Presence);
        let mut out = CountOut { found: 0 };
        let (has_misses, null_missed) = scan_pass1(
            dict,
            column,
            rows,
            &mut self.code_to_presence,
            &mut self.missed_codes,
            self.null_presence,
            &mut out,
        )?;
        Ok(Pass1Result { written: out.found, has_misses, null_missed })
    }

    /// # Safety
    /// Pass 1 validated every code in `dict` over `rows` against `self` and Pass 2 resolved misses.
    pub(super) unsafe fn gather_presence_count_pass3(
        &self,
        dict: &DictInput,
        rows: usize,
    ) -> usize {
        debug_assert_eq!(self.mode, CacheMode::Presence);
        let mut out = CountOut { found: 0 };
        // SAFETY: forwarded to caller.
        unsafe {
            scan_pass3(
                dict,
                rows,
                &self.code_to_presence,
                self.null_presence,
                &mut out,
            )
        };
        out.found
    }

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
        let mut out = HeadsOut::<KEEPS_OTHERS> {
            other,
            probe_out: &mut probe_out[..rows],
            build_out: &mut build_out[..rows],
            written: 0,
        };
        let (has_misses, null_missed) = scan_pass1(
            dict,
            column,
            rows,
            &mut self.code_to_presence,
            &mut self.missed_codes,
            self.null_presence,
            &mut out,
        )?;
        Ok(Pass1Result { written: out.written, has_misses, null_missed })
    }

    /// # Safety
    /// Pass 1 validated every code in `dict` over `rows` against `self` and Pass 2 resolved misses.
    pub(super) unsafe fn gather_presence_heads_pass3<const KEEPS_OTHERS: bool>(
        &self,
        dict: &DictInput,
        rows: usize,
        other: u64,
        probe_out: &mut [u32],
        build_out: &mut [u64],
    ) -> usize {
        debug_assert_eq!(self.mode, CacheMode::Presence);
        let mut out = HeadsOut::<KEEPS_OTHERS> {
            other,
            probe_out: &mut probe_out[..rows],
            build_out: &mut build_out[..rows],
            written: 0,
        };
        // SAFETY: forwarded to caller.
        unsafe {
            scan_pass3(
                dict,
                rows,
                &self.code_to_presence,
                self.null_presence,
                &mut out,
            )
        };
        out.written
    }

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
        let mut out = HeadsOut::<KEEPS_OTHERS> {
            other,
            probe_out: &mut probe_out[..rows],
            build_out: &mut build_out[..rows],
            written: 0,
        };
        let (has_misses, null_missed) = scan_pass1(
            dict,
            column,
            rows,
            &mut self.code_to_row,
            &mut self.missed_codes,
            self.null_row_addr,
            &mut out,
        )?;
        Ok(Pass1Result { written: out.written, has_misses, null_missed })
    }

    /// # Safety
    /// Pass 1 validated every code in `dict` over `rows` against `self` and Pass 2 resolved misses.
    pub(super) unsafe fn gather_address_pass3<const KEEPS_OTHERS: bool>(
        &self,
        dict: &DictInput,
        rows: usize,
        other: u64,
        probe_out: &mut [u32],
        build_out: &mut [u64],
    ) -> usize {
        debug_assert_eq!(self.mode, CacheMode::Address);
        let mut out = HeadsOut::<KEEPS_OTHERS> {
            other,
            probe_out: &mut probe_out[..rows],
            build_out: &mut build_out[..rows],
            written: 0,
        };
        // SAFETY: forwarded to caller.
        unsafe { scan_pass3(dict, rows, &self.code_to_row, self.null_row_addr, &mut out) };
        out.written
    }
}

#[inline(always)]
fn commit_slice<T: CacheSlot>(
    slots: &mut [T],
    null_slot: &mut T,
    missed_codes: &[u32],
    missed_rows: &[u64],
    null_missed: bool,
) {
    let count = missed_codes.len();
    debug_assert!(missed_rows.len() >= count + usize::from(null_missed));
    for (&code, &row) in missed_codes.iter().zip(missed_rows.iter()) {
        // SAFETY: Pass 1 validated `code < slots.len()`.
        unsafe { *slots.get_unchecked_mut(code as usize) = T::from_row(row) };
    }
    if null_missed {
        *null_slot = T::from_row(missed_rows[count]);
    }
}

#[inline(always)]
#[allow(clippy::too_many_arguments)]
fn scan_pass1<T: CacheSlot, O: ScanOut<T>>(
    dict: &DictInput,
    column: u32,
    rows: usize,
    slots: &mut [T],
    missed_codes: &mut AcVec<u32>,
    null_slot: T,
    out: &mut O,
) -> KernelResult<(bool, bool)> {
    let (mut has_misses, mut null_missed) = (false, false);
    match &dict.mapping {
        Mapping::Empty => {}
        &Mapping::Shared(physical) => {
            let v = lookup_pass1(
                dict.code_at_physical(physical),
                column,
                physical,
                slots,
                missed_codes,
                null_slot,
                &mut has_misses,
                &mut null_missed,
            )?;
            if !has_misses {
                out.on_shared(v, rows);
            }
        }
        &Mapping::Run { start, step: 1 } => {
            let start = start as usize;
            for (i, &code) in dict.codes_slice(start, rows).iter().enumerate() {
                let v = lookup_pass1(
                    code,
                    column,
                    start + i,
                    slots,
                    missed_codes,
                    null_slot,
                    &mut has_misses,
                    &mut null_missed,
                )?;
                out.on_row(i, v);
            }
        }
        &Mapping::Index(index) => {
            for (i, &phys) in index[..rows].iter().enumerate() {
                let physical = phys as usize;
                let v = lookup_pass1(
                    dict.code_at_physical(physical),
                    column,
                    physical,
                    slots,
                    missed_codes,
                    null_slot,
                    &mut has_misses,
                    &mut null_missed,
                )?;
                out.on_row(i, v);
            }
        }
        &Mapping::Run { start, step } => {
            for i in 0..rows {
                let physical = (start + step * i as i64) as usize;
                let v = lookup_pass1(
                    dict.code_at_physical(physical),
                    column,
                    physical,
                    slots,
                    missed_codes,
                    null_slot,
                    &mut has_misses,
                    &mut null_missed,
                )?;
                out.on_row(i, v);
            }
        }
    }
    Ok((has_misses, null_missed))
}

#[inline(always)]
unsafe fn scan_pass3<T: CacheSlot, O: ScanOut<T>>(
    dict: &DictInput,
    rows: usize,
    slots: &[T],
    null_slot: T,
    out: &mut O,
) {
    // SAFETY: forwarded to caller.
    unsafe {
        match &dict.mapping {
            Mapping::Empty => {}
            &Mapping::Shared(physical) => {
                out.on_shared(
                    read_validated(dict.code_at_physical(physical), slots, null_slot),
                    rows,
                );
            }
            &Mapping::Run { start, step: 1 } => {
                for (i, &code) in dict.codes_slice(start as usize, rows).iter().enumerate() {
                    out.on_row(i, read_validated(code, slots, null_slot));
                }
            }
            &Mapping::Index(index) => {
                for (i, &phys) in index[..rows].iter().enumerate() {
                    out.on_row(
                        i,
                        read_validated(dict.code_at_physical(phys as usize), slots, null_slot),
                    );
                }
            }
            &Mapping::Run { start, step } => {
                for i in 0..rows {
                    let physical = (start + step * i as i64) as usize;
                    out.on_row(
                        i,
                        read_validated(dict.code_at_physical(physical), slots, null_slot),
                    );
                }
            }
        }
    }
}

#[inline(always)]
#[allow(clippy::too_many_arguments)]
fn lookup_pass1<T: CacheSlot>(
    code: i32,
    column: u32,
    physical: usize,
    slots: &mut [T],
    missed_codes: &mut AcVec<u32>,
    null_slot: T,
    has_misses: &mut bool,
    null_missed: &mut bool,
) -> KernelResult<T> {
    let dict_len = slots.len() as u32;
    if (code as u32) < dict_len {
        // SAFETY: `(code as u32) < dict_len == slots.len()`.
        let val = unsafe { *slots.get_unchecked(code as usize) };
        if val.is_unresolved() {
            record_miss(code as u32, val, slots, missed_codes, has_misses)?;
        }
        Ok(val)
    } else if code == -1 {
        if null_slot == T::UNMAPPED {
            *null_missed = true;
            *has_misses = true;
        }
        Ok(null_slot)
    } else {
        invalid_code(slots, missed_codes, column, physical, code, dict_len)
    }
}

#[inline(always)]
unsafe fn read_validated<T: CacheSlot>(code: i32, slots: &[T], null_slot: T) -> T {
    if code < 0 {
        null_slot
    } else {
        // SAFETY: forwarded to caller.
        unsafe { *slots.get_unchecked(code as usize) }
    }
}

#[cold]
#[inline(never)]
fn record_miss<T: CacheSlot>(
    code: u32,
    val: T,
    slots: &mut [T],
    missed_codes: &mut AcVec<u32>,
    has_misses: &mut bool,
) -> KernelResult<()> {
    if val == T::UNMAPPED {
        if let Err(err) = missed_codes.push(code) {
            clear_pending_slice(slots, missed_codes);
            return Err(err.into());
        }
        if let Some(slot) = slots.get_mut(code as usize) {
            *slot = T::PENDING;
        }
    }
    *has_misses = true;
    Ok(())
}

#[cold]
#[inline(never)]
fn invalid_code<T: CacheSlot>(
    slots: &mut [T],
    missed_codes: &mut AcVec<u32>,
    column: u32,
    physical: usize,
    code: i32,
    dict_len: u32,
) -> KernelResult<T> {
    clear_pending_slice(slots, missed_codes);
    Err(DictInput::invalid_code(column, physical, code, dict_len))
}

#[cold]
#[inline(never)]
fn clear_pending_slice<T: CacheSlot>(slots: &mut [T], missed_codes: &mut AcVec<u32>) {
    for &code in missed_codes.iter() {
        if let Some(slot) = slots.get_mut(code as usize) {
            if *slot == T::PENDING {
                *slot = T::UNMAPPED;
            }
        }
    }
    missed_codes.clear();
}
