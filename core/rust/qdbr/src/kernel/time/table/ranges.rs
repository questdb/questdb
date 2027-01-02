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

//! Time-range-partitioned keyed ASOF and LT JOIN over a table or finalized [`SpliceStore`].
//!
//! Each driver owns one contiguous time range of the left side and the matching disjoint time
//! range of the right side.
//!
//! - **Phase 0 (parallel across `W` drivers, zero locks):** driver `me` sweeps its right range
//!   once in time order while streaming (unordered or Range 0) or buffering (ordered Ranges `1..W`)
//!   its left batches. Single `SYMBOL` keys write into a flat `latest[code]` array; fixed 1..8-byte
//!   keys write into a per-driver 16-byte Fibonacci hash table with 24-ahead right and 12-ahead
//!   left prefetch; 2-column fixed/UUID keys use a 24-byte `u128` hash table; wider or
//!   variable-size keys use a bump-arena byte hash table. Surviving frame rows are snapshotted
//!   once into per-driver [`KeptRows`] before any frame close or memory-limit eviction so Phase 1
//!   never reopens right frames (skipped completely for [`SpliceStore`]).
//! - **Phase 1 (after a non-blocking fiber phase barrier, zero locks):** driver `me` resolves its
//!   unresolved (`open`) left rows lock-free against immutable predecessor tables `me - 1 .. 0`
//!   with 16-ahead prefetch, then `carry` (for multi-round queries), and if Range 0 skipped a
//!   prefix (`has_prefix`) via a deduplicated backward scan strictly before `join.prefix_end`.

use crate::allocator::{take_last_alloc_error, AcVec, QdbAllocator};
use crate::kernel::error::{KernelError, KernelResult};
use crate::kernel::expr::errors::{CellError, CellErrors};
use crate::kernel::expr::input::{layout, ColumnDesc};
use crate::kernel::expr::pieces::column_from;
use crate::kernel::expr::symbols::Symbols;
use crate::kernel::expr::types::{tag, SqlType};
use crate::kernel::expr::view::View;
use crate::kernel::key_columns::{KeyPart, SymbolKeys, Translation, Translator};
use crate::kernel::lists::{copied, renew_all, Excess, Renew};
use crate::kernel::row_store::{ColumnReader, RowBatch};
use crate::kernel::simd::{dispatch, Simd, SimdTask, Tier};
use crate::kernel::symbol_map::SymbolMap;
#[cfg(test)]
use crate::kernel::time::asof::Nearest;
use crate::kernel::time::asof::{AsofParts, Bounds};
use crate::kernel::time::clocks::{Clocks, NULL_TIME};
use crate::kernel::time::kept::{dense_fixed_src, KeptRows, Others, NO_ROW};
use crate::kernel::time::lookup::{first_error, RowCheck};
use crate::kernel::time::search::count_through_tiered;
use crate::kernel::time::splice::store::SpliceStore;
use crate::kernel::time::table::frames::{Frame, FrameRows, Place, Table};
use crate::kernel::time::table::keys::{
    dense_symbol_slice, MAX_DIRECT_SYMBOLS, NULL_SYMBOL_CODE, READ_ROWS,
};
use crate::kernel::time::table::search::TableSpec;
use crate::kernel::BATCH_ROWS;
use alloc_checked::claim::Claim;
use std::cell::UnsafeCell;
use std::mem::align_of;
use std::ptr;
use std::simd::cmp::SimdPartialEq;
use std::simd::{i64x8, u64x8, Select};
use std::slice;
use std::sync::atomic::{AtomicBool, AtomicPtr, AtomicU8, AtomicUsize, Ordering};
use std::sync::{Arc, Condvar, Mutex, PoisonError};

/// Sentinel right-row location meaning no match (NULL right columns).
const LOC_NONE: u64 = u64::MAX;
/// Bit 63 set: row lives in a `KeptRows` store `(slot << 32) | row`.
/// Bit 63 clear: for `Table` right, live row index in open `Frame`; for `SpliceStore` right,
/// `(chunk_idx << 32) | local_row` in the immutable store.
const LOC_KEPT_BIT: u64 = 1u64 << 63;
/// Marker in ordered `buf_right` indicating an unresolved left row at `open_req_idx`.
const LOC_OPEN_BIT: u64 = 1u64 << 62;

const SLOT_LOCAL: u32 = 0x3FFF;
const SLOT_BATCH: u32 = 0x3FFE;
const SLOT_PREFIX: u32 = 0x3FFD;
/// Base owner ID for partitioned carry tables (`0x3000..0x303F`, disjoint from `0..256` and
/// `SLOT_PREFIX`/`SLOT_BATCH`/`SLOT_LOCAL`).
const SLOT_CARRY_BASE: u32 = 0x3000;
const MAX_CARRY_PARTS: usize = 64;
const MAX_ROUND_SLOTS: usize = 256;

/// Encoded `slot_idx` base passed to `begin_phase1` to execute parallel carry-fold partition
/// `slot_idx - FOLD_TASK_BASE` without adding new JNI entry points.
pub const FOLD_TASK_BASE: usize = 1 << 20;

const FOLD_IDLE: u8 = 0;
const FOLD_RUNNING: u8 = 1;
const FOLD_DONE: u8 = 2;
const FOLD_FAILED: u8 = 3;

/// Minimum total open requests across predecessor-dependent slots before building the shared
/// round prefix index (below this, direct predecessor probing finishes in < 1 us).
const ROUND_INDEX_MIN_OPEN_REQS: usize = 64;

/// Maximum `round_width` that fits in a `u64` slot bitmask (`0..63`, never equals `LOC_NONE`).
const MAX_ROUND_INDEX_SLOTS: usize = 63;

#[inline(always)]
fn fold_part_count(initial_width: usize) -> usize {
    if initial_width <= 1 {
        1
    } else {
        initial_width.next_power_of_two().min(MAX_CARRY_PARTS)
    }
}

#[inline(always)]
fn part_of_hash(h: u64, part_bits: u32) -> usize {
    if part_bits == 0 {
        0
    } else {
        (h >> (64 - part_bits)) as usize
    }
}

const SLOT_IDLE: u8 = 0;
const SLOT_WRITING: u8 = 1;
const SLOT_PUBLISHED: u8 = 2;

const FIB_MULT: u64 = 0x9E37_79B9_7F4A_7C15;
const FIB_MULT_2: u64 = 0xBF58_476D_1CE4_E5B9;
const INITIAL_TABLE_CAP: usize = 1_024;
const PREFETCH_RIGHT: usize = 24;
const PREFETCH_LEFT: usize = 12;
const PREFETCH_RESOLVE: usize = 16;

/// Step return codes shared with Java (`NativeTimeJoins.RANGE_STEP_*`).
pub const STEP_DONE: i64 = 0;
pub const STEP_NEED_FRAME: i64 = 1;
/// Phase 0 streaming batch where ALL left rows resolved: left columns stay in Java's input
/// `BatchView`, and `out_batch` holds ONLY right columns at `0..right_out_count`.
pub const STEP_HAS_DIRECT_OUTPUT: i64 = 2;
/// Output batch where `out_batch` owns BOTH left columns (`0..master_count`) and right columns
/// (`master_count..master_count + right_out_count`) in its own buffers (Phase 1 or empty error).
pub const STEP_HAS_PACKED_OUTPUT: i64 = 3;
/// Phase 0 unordered streaming batch where a proper subset of left rows resolved: `out_batch`
/// holds picked left descriptors (`0..master_count`, referencing Java's `leftBatch` with a
/// `RowBatch`-owned index mapping) and gathered right columns (`master_count..`).
pub const STEP_HAS_PARTIAL_OUTPUT: i64 = 4;

#[inline(always)]
fn pack_kept(slot: u32, row: u32) -> u64 {
    LOC_KEPT_BIT | ((slot as u64) << 32) | (row as u64)
}

#[inline(always)]
fn unpack_kept(loc: u64) -> (u32, u32) {
    let payload = loc & !(LOC_KEPT_BIT | LOC_OPEN_BIT);
    ((payload >> 32) as u32, payload as u32)
}

#[inline(always)]
fn pack_open(req_idx: u32) -> u64 {
    LOC_OPEN_BIT | (req_idx as u64)
}

#[inline(always)]
fn pack_store(chunk_idx: usize, local_row: usize) -> u64 {
    ((chunk_idx as u64) << 32) | (local_row as u64)
}

#[inline(always)]
fn unpack_store(loc: u64) -> (usize, u32) {
    ((loc >> 32) as usize, loc as u32)
}

#[inline(always)]
fn find_row(rows: &[u32], row: u32) -> KernelResult<u32> {
    rows.binary_search(&row)
        .map(|i| i as u32)
        .map_err(|_| KernelError::invalid("missing snapshotted row"))
}

fn dedup_sorted_u32(rows: &mut AcVec<u32>) {
    rows.sort_unstable();
    let mut unique = 0usize;
    for i in 0..rows.len() {
        if unique == 0 || rows[unique - 1] != rows[i] {
            rows[unique] = rows[i];
            unique += 1;
        }
    }
    rows.truncate(unique);
}

#[inline(always)]
fn prefetch_ptr<T>(ptr: *const T) {
    #[cfg(target_arch = "aarch64")]
    unsafe {
        std::arch::asm!("prfm pldl1keep, [{0}]", in(reg) ptr, options(nostack, readonly));
    }
    #[cfg(target_arch = "x86_64")]
    unsafe {
        std::arch::x86_64::_mm_prefetch::<{ std::arch::x86_64::_MM_HINT_T0 }>(ptr.cast::<i8>());
    }
    #[cfg(not(any(target_arch = "aarch64", target_arch = "x86_64")))]
    let _ = ptr;
}

#[inline(always)]
fn hash_u64(k: u64) -> u64 {
    k.wrapping_mul(FIB_MULT)
}

#[inline(always)]
fn hash_u128(k0: u64, k1: u64) -> u64 {
    k0.wrapping_mul(FIB_MULT) ^ k1.wrapping_mul(FIB_MULT_2)
}

#[inline(always)]
fn hash_bytes(bytes: &[u8]) -> u64 {
    let mut h = (bytes.len() as u64).wrapping_mul(FIB_MULT);
    let (chunks, rem) = bytes.as_chunks::<8>();
    for c in chunks {
        let w = u64::from_le_bytes(*c);
        h = (h ^ w).wrapping_mul(FIB_MULT);
        h ^= h >> 32;
    }
    if !rem.is_empty() {
        let mut w = 0u64;
        for (i, &b) in rem.iter().enumerate() {
            w |= (b as u64) << (i * 8);
        }
        h = (h ^ w).wrapping_mul(FIB_MULT_2);
    }
    h ^= h >> 33;
    h = h.wrapping_mul(0xff51_afd7_ed55_8ccd);
    h ^ (h >> 33)
}

/// How join keys are represented in `RangeTable` and `OpenReq`.
#[derive(Copy, Clone, Debug, PartialEq, Eq)]
enum KeyMode {
    /// Single `SYMBOL` key backed by a flat array of `sym_count + is_null_equal` slots.
    Symbol { sym_count: u32, is_null_equal: bool },
    /// Single `SYMBOL` key with `sym_count > MAX_DIRECT_SYMBOLS`, stored in `RangeTable::U64`.
    U64Symbol { sym_count: u32, is_null_equal: bool },
    /// Single fixed 1..8-byte non-float key stored in `RangeTable::U64`.
    U64 { ty: SqlType, is_null_equal: bool },
    /// Single 16-byte (`UUID`/`LONG128`) or 2-column fixed/SYMBOL key stored in `RangeTable::U128`.
    U128 {
        is_pair: bool,
        ty0: SqlType,
        null_eq0: bool,
        sym_count0: u32,
        ty1: SqlType,
        null_eq1: bool,
        sym_count1: u32,
    },
    /// General variable-width / float / decimal / 3+ column composite key stored in `RangeTable::Bytes`.
    Bytes,
}

fn is_u64_fixed_type(ty: SqlType) -> bool {
    matches!(
        ty.tag(),
        tag::BOOLEAN
            | tag::BYTE
            | tag::SHORT
            | tag::CHAR
            | tag::INT
            | tag::LONG
            | tag::DATE
            | tag::TIMESTAMP
            | tag::IPV4
            | tag::GEOBYTE
            | tag::GEOSHORT
            | tag::GEOINT
            | tag::GEOLONG
    )
}

fn choose_key_mode(parts: &[KeyPart], symbols: &[Option<Translator<SymbolMap>>]) -> KeyMode {
    if parts.len() == 1 {
        let p = parts[0];
        if p.ty == SqlType::SYMBOL {
            if let Some(Some(tr)) = symbols.first() {
                let sym_count = tr.symbols().count();
                return if sym_count as usize <= MAX_DIRECT_SYMBOLS {
                    KeyMode::Symbol { sym_count, is_null_equal: p.is_null_equal }
                } else {
                    KeyMode::U64Symbol { sym_count, is_null_equal: p.is_null_equal }
                };
            }
            return KeyMode::Bytes;
        }
        if is_u64_fixed_type(p.ty) {
            return KeyMode::U64 { ty: p.ty, is_null_equal: p.is_null_equal };
        }
        if matches!(p.ty.tag(), tag::UUID | tag::LONG128) {
            return KeyMode::U128 {
                is_pair: false,
                ty0: p.ty,
                null_eq0: p.is_null_equal,
                sym_count0: 0,
                ty1: p.ty,
                null_eq1: p.is_null_equal,
                sym_count1: 0,
            };
        }
        return KeyMode::Bytes;
    }
    if parts.len() == 2 {
        let (p0, p1) = (parts[0], parts[1]);
        let ok0 = is_u64_fixed_type(p0.ty)
            || (p0.ty == SqlType::SYMBOL && symbols.first().is_some_and(Option::is_some));
        let ok1 = is_u64_fixed_type(p1.ty)
            || (p1.ty == SqlType::SYMBOL && symbols.get(1).is_some_and(Option::is_some));
        if ok0 && ok1 {
            let sym_count = |idx: usize, ty: SqlType| -> u32 {
                if ty == SqlType::SYMBOL {
                    symbols
                        .get(idx)
                        .and_then(Option::as_ref)
                        .map_or(0, |t| t.symbols().count())
                } else {
                    0
                }
            };
            return KeyMode::U128 {
                is_pair: true,
                ty0: p0.ty,
                null_eq0: p0.is_null_equal,
                sym_count0: sym_count(0, p0.ty),
                ty1: p1.ty,
                null_eq1: p1.is_null_equal,
                sym_count1: sym_count(1, p1.ty),
            };
        }
    }
    KeyMode::Bytes
}

// ---- RangeTable (SymbolTab + generic OpenHashTab) ----

trait HashEntry: Copy + Claim {
    fn empty() -> Self;
    fn val(&self) -> u64;
    fn val_mut(&mut self) -> &mut u64;
    fn rehash(&self) -> u64;
}

#[repr(C)]
#[derive(Copy, Clone)]
struct Entry64 {
    key: u64,
    val: u64,
}
impl Claim for Entry64 {}
impl HashEntry for Entry64 {
    #[inline(always)]
    fn empty() -> Self {
        Self { key: 0, val: LOC_NONE }
    }
    #[inline(always)]
    fn val(&self) -> u64 {
        self.val
    }
    #[inline(always)]
    fn val_mut(&mut self) -> &mut u64 {
        &mut self.val
    }
    #[inline(always)]
    fn rehash(&self) -> u64 {
        hash_u64(self.key)
    }
}

#[repr(C)]
#[derive(Copy, Clone)]
struct Entry128 {
    k0: u64,
    k1: u64,
    val: u64,
}
impl Claim for Entry128 {}
impl HashEntry for Entry128 {
    #[inline(always)]
    fn empty() -> Self {
        Self { k0: 0, k1: 0, val: LOC_NONE }
    }
    #[inline(always)]
    fn val(&self) -> u64 {
        self.val
    }
    #[inline(always)]
    fn val_mut(&mut self) -> &mut u64 {
        &mut self.val
    }
    #[inline(always)]
    fn rehash(&self) -> u64 {
        hash_u128(self.k0, self.k1)
    }
}

#[repr(C)]
#[derive(Copy, Clone)]
struct EntryBytes {
    hash: u64,
    off: u32,
    len: u32,
    val: u64,
}
impl Claim for EntryBytes {}
impl HashEntry for EntryBytes {
    #[inline(always)]
    fn empty() -> Self {
        Self { hash: 0, off: 0, len: 0, val: LOC_NONE }
    }
    #[inline(always)]
    fn val(&self) -> u64 {
        self.val
    }
    #[inline(always)]
    fn val_mut(&mut self) -> &mut u64 {
        &mut self.val
    }
    #[inline(always)]
    fn rehash(&self) -> u64 {
        hash_u64(self.hash)
    }
}

struct OpenHashTab<E: HashEntry> {
    entries: AcVec<E>,
    ts: AcVec<i64>,
    /// Slot indices holding live raw frame rows written since the last `snapshot_open_frame`
    /// Cleared after each frame snapshot so `visit_live_vals_mut` is O(|frame_keys|)
    /// instead of scanning the entire hash table twice per frame.
    dirty: AcVec<u32>,
    dirty_overflow: bool,
    mask: usize,
    shift: u32,
    /// Top hash bits already fixed by hash partitioning (`0` for unpartitioned slot tables,
    /// `join.part_bits` for `carry_parts` / `round_parts` so `slot_of` shifts past constant bits).
    part_bits: u32,
    len: usize,
    has_ts: bool,
}

impl<E: HashEntry> Renew for OpenHashTab<E> {
    fn renew(&mut self, excess: &mut Excess) {
        self.entries.renew(excess);
        self.ts.renew(excess);
        self.dirty.renew(excess);
        self.dirty_overflow = false;
        self.mask = 0;
        self.shift = 0;
        self.part_bits = 0;
        self.len = 0;
    }
}

impl<E: HashEntry> OpenHashTab<E> {
    fn new(allocator: &QdbAllocator) -> Self {
        Self {
            entries: AcVec::new_in(allocator.clone()),
            ts: AcVec::new_in(allocator.clone()),
            dirty: AcVec::new_in(allocator.clone()),
            dirty_overflow: false,
            mask: 0,
            shift: 0,
            part_bits: 0,
            len: 0,
            has_ts: false,
        }
    }

    fn reset(&mut self, has_ts: bool) -> KernelResult<()> {
        self.reset_with_part_bits(has_ts, 0)
    }

    fn reset_with_part_bits(&mut self, has_ts: bool, part_bits: u32) -> KernelResult<()> {
        self.has_ts = has_ts;
        self.part_bits = part_bits;
        self.len = 0;
        self.dirty.clear();
        self.dirty_overflow = false;
        let cap = if self.entries.len().is_power_of_two() && self.entries.len() >= INITIAL_TABLE_CAP
        {
            self.entries.len()
        } else {
            INITIAL_TABLE_CAP
        };
        self.entries.clear();
        self.entries.resize(cap, E::empty())?;
        self.ts.clear();
        if has_ts {
            self.ts.resize(cap, NULL_TIME)?;
        }
        self.mask = cap - 1;
        self.shift = 64 - cap.trailing_zeros();
        Ok(())
    }

    #[inline(always)]
    fn slot_of(&self, h: u64) -> usize {
        h.wrapping_shl(self.part_bits).wrapping_shr(self.shift) as usize
    }

    #[inline(always)]
    fn prefetch_hash(&self, h: u64) {
        if !self.entries.is_empty() {
            prefetch_ptr(unsafe { self.entries.as_ptr().add(self.slot_of(h)) });
        }
    }

    #[inline(always)]
    fn maybe_grow(&mut self) -> KernelResult<()> {
        if (self.len + 1) * 2 > self.entries.len() {
            self.grow()?;
        }
        Ok(())
    }

    #[cold]
    fn grow(&mut self) -> KernelResult<()> {
        let new_cap = (self.entries.len().max(INITIAL_TABLE_CAP / 2))
            .checked_mul(2)
            .ok_or_else(|| KernelError::query("ASOF range hash table capacity overflow"))?;
        let alloc = self.entries.allocator().clone();
        let mut new_entries = AcVec::with_capacity_in(new_cap, alloc.clone())?;
        new_entries.resize(new_cap, E::empty())?;
        let mut new_ts = AcVec::new_in(alloc.clone());
        if self.has_ts {
            new_ts.resize(new_cap, NULL_TIME)?;
        }
        let track_dirty = !self.dirty_overflow && !self.dirty.is_empty();
        let mut new_dirty = AcVec::new_in(alloc);
        let mut new_overflow = self.dirty_overflow;
        let mask = new_cap - 1;
        let shift = 64 - new_cap.trailing_zeros();
        for (idx, e) in self.entries.iter().enumerate() {
            let v = e.val();
            if v == LOC_NONE {
                continue;
            }
            let mut s = e.rehash().wrapping_shl(self.part_bits).wrapping_shr(shift) as usize;
            while new_entries[s].val() != LOC_NONE {
                s = (s + 1) & mask;
            }
            new_entries[s] = *e;
            if self.has_ts {
                new_ts[s] = self.ts[idx];
            }
            if track_dirty
                && !new_overflow
                && (v & (LOC_KEPT_BIT | LOC_OPEN_BIT)) == 0
                && (new_dirty.len() * 4 >= new_cap || new_dirty.push(s as u32).is_err())
            {
                let _ = take_last_alloc_error();
                new_overflow = true;
                new_dirty.clear();
            }
        }
        self.entries = new_entries;
        self.ts = new_ts;
        self.dirty = new_dirty;
        self.dirty_overflow = new_overflow;
        self.mask = mask;
        self.shift = shift;
        Ok(())
    }

    #[inline(always)]
    fn record_dirty(&mut self, slot: usize) {
        if !self.dirty_overflow
            && (self.dirty.len() * 4 >= self.entries.len() || self.dirty.push(slot as u32).is_err())
        {
            let _ = take_last_alloc_error();
            self.dirty_overflow = true;
            self.dirty.clear();
        }
    }

    #[inline(always)]
    fn clear_dirty(&mut self) {
        self.dirty.clear();
        self.dirty_overflow = false;
    }

    fn visit_live_vals_mut(
        &mut self,
        mut f: impl FnMut(&mut u64) -> KernelResult<()>,
    ) -> KernelResult<()> {
        if !self.dirty_overflow {
            for &idx in self.dirty.iter() {
                // SAFETY: `dirty` records valid indices `< self.entries.len()`.
                let v = unsafe { self.entries.get_unchecked_mut(idx as usize).val_mut() };
                if *v != LOC_NONE && (*v & LOC_KEPT_BIT) == 0 {
                    f(v)?;
                }
            }
            return Ok(());
        }
        for e in self.entries.iter_mut() {
            let v = e.val_mut();
            if *v != LOC_NONE && (*v & LOC_KEPT_BIT) == 0 {
                f(v)?;
            }
        }
        Ok(())
    }

    /// Visits every occupied entry belonging to hash partition `part` (`0..1 << part_bits`) in
    /// `O(cap / P)` time using `OpenHashTab`'s top-bit layout plus linear-probe overflow walk.
    fn visit_partition_entries(
        &self,
        part: usize,
        part_bits: u32,
        mut f: impl FnMut(&E, i64) -> KernelResult<()>,
    ) -> KernelResult<()> {
        debug_assert_eq!(self.part_bits, 0);
        if self.len == 0 {
            return Ok(());
        }
        let cap = self.entries.len();
        if part_bits == 0 || cap < (1usize << part_bits) {
            for (i, e) in self.entries.iter().enumerate() {
                if e.val() != LOC_NONE
                    && (part_bits == 0 || part_of_hash(e.rehash(), part_bits) == part)
                {
                    let ts = if self.has_ts { self.ts[i] } else { NULL_TIME };
                    f(e, ts)?;
                }
            }
            return Ok(());
        }
        let slice_len = cap >> part_bits;
        let start = part * slice_len;
        let end = start + slice_len;
        for i in start..end {
            // SAFETY: `end <= cap == self.entries.len()`.
            let e = unsafe { self.entries.get_unchecked(i) };
            if e.val() != LOC_NONE && part_of_hash(e.rehash(), part_bits) == part {
                let ts = if self.has_ts {
                    unsafe { *self.ts.get_unchecked(i) }
                } else {
                    NULL_TIME
                };
                f(e, ts)?;
            }
        }
        let mut s = end & self.mask;
        while s != start {
            // SAFETY: `s <= self.mask < cap`.
            let e = unsafe { self.entries.get_unchecked(s) };
            if e.val() == LOC_NONE {
                break;
            }
            if part_of_hash(e.rehash(), part_bits) == part {
                let ts = if self.has_ts {
                    unsafe { *self.ts.get_unchecked(s) }
                } else {
                    NULL_TIME
                };
                f(e, ts)?;
            }
            s = (s + 1) & self.mask;
        }
        Ok(())
    }

    fn visit_kept_rows(&mut self, owner_slot: u32, visit: &mut dyn FnMut(&mut u32)) {
        for e in self.entries.iter_mut() {
            let v = e.val_mut();
            if *v != LOC_NONE && (*v & LOC_KEPT_BIT) != 0 {
                let (owner, mut r) = unpack_kept(*v);
                if owner == owner_slot {
                    visit(&mut r);
                    *v = pack_kept(owner_slot, r);
                }
            }
        }
    }
    #[inline(always)]
    fn get_by(&self, hash: u64, mut eq: impl FnMut(&E) -> bool) -> (u64, i64) {
        if self.len == 0 {
            return (LOC_NONE, NULL_TIME);
        }
        let mut s = self.slot_of(hash);
        loop {
            // SAFETY: `s <= self.mask < self.entries.len()`.
            let e = unsafe { self.entries.get_unchecked(s) };
            let val = e.val();
            if val == LOC_NONE {
                return (LOC_NONE, NULL_TIME);
            }
            if eq(e) {
                let time = if self.has_ts {
                    unsafe { *self.ts.get_unchecked(s) }
                } else {
                    NULL_TIME
                };
                return (val, time);
            }
            s = (s + 1) & self.mask;
        }
    }

    #[inline(always)]
    fn put_by<C>(
        &mut self,
        hash: u64,
        val: u64,
        time: i64,
        ctx: &mut C,
        mut eq: impl FnMut(&E, &C) -> bool,
        make: impl FnOnce(&mut C) -> KernelResult<E>,
    ) -> KernelResult<()> {
        self.maybe_grow()?;
        let is_live = val != LOC_NONE && (val & (LOC_KEPT_BIT | LOC_OPEN_BIT)) == 0;
        let mut s = self.slot_of(hash);
        loop {
            // SAFETY: `s <= self.mask < self.entries.len()`.
            let cur_val = unsafe { self.entries.get_unchecked(s).val() };
            if cur_val == LOC_NONE {
                let entry = make(ctx)?;
                unsafe { *self.entries.get_unchecked_mut(s) = entry };
                if self.has_ts {
                    unsafe { *self.ts.get_unchecked_mut(s) = time };
                }
                self.len += 1;
                if is_live {
                    self.record_dirty(s);
                }
                return Ok(());
            }
            if eq(unsafe { self.entries.get_unchecked(s) }, ctx) {
                unsafe { *self.entries.get_unchecked_mut(s).val_mut() = val };
                if self.has_ts {
                    unsafe { *self.ts.get_unchecked_mut(s) = time };
                }
                if is_live && (cur_val & LOC_KEPT_BIT) != 0 {
                    self.record_dirty(s);
                }
                return Ok(());
            }
            s = (s + 1) & self.mask;
        }
    }

    #[inline(always)]
    fn put_or_mask_by<C>(
        &mut self,
        hash: u64,
        bit: u64,
        ctx: &mut C,
        mut eq: impl FnMut(&E, &C) -> bool,
        make: impl FnOnce(&mut C) -> KernelResult<E>,
    ) -> KernelResult<()> {
        self.maybe_grow()?;
        let mut s = self.slot_of(hash);
        loop {
            // SAFETY: `s <= self.mask < self.entries.len()`.
            let cur_val = unsafe { self.entries.get_unchecked(s).val() };
            if cur_val == LOC_NONE {
                let entry = make(ctx)?;
                unsafe { *self.entries.get_unchecked_mut(s) = entry };
                self.len += 1;
                return Ok(());
            }
            if eq(unsafe { self.entries.get_unchecked(s) }, ctx) {
                unsafe { *self.entries.get_unchecked_mut(s).val_mut() |= bit };
                return Ok(());
            }
            s = (s + 1) & self.mask;
        }
    }
}

type Hash64Tab = OpenHashTab<Entry64>;
type Hash128Tab = OpenHashTab<Entry128>;

impl Hash64Tab {
    #[inline(always)]
    fn prefetch(&self, k: u64) {
        self.prefetch_hash(hash_u64(k));
    }

    #[inline(always)]
    fn put(&mut self, k: u64, val: u64, time: i64) -> KernelResult<()> {
        self.put_by(
            hash_u64(k),
            val,
            time,
            &mut (),
            |e, _| e.key == k,
            |_| Ok(Entry64 { key: k, val }),
        )
    }

    #[inline(always)]
    fn put_or_mask(&mut self, k: u64, bit: u64) -> KernelResult<()> {
        self.put_or_mask_by(
            hash_u64(k),
            bit,
            &mut (),
            |e, _| e.key == k,
            |_| Ok(Entry64 { key: k, val: bit }),
        )
    }

    #[inline(always)]
    fn get(&self, k: u64) -> (u64, i64) {
        self.get_by(hash_u64(k), |e| e.key == k)
    }
}

impl Hash128Tab {
    #[inline(always)]
    fn prefetch(&self, k0: u64, k1: u64) {
        self.prefetch_hash(hash_u128(k0, k1));
    }

    #[inline(always)]
    fn put(&mut self, k0: u64, k1: u64, val: u64, time: i64) -> KernelResult<()> {
        self.put_by(
            hash_u128(k0, k1),
            val,
            time,
            &mut (),
            |e, _| e.k0 == k0 && e.k1 == k1,
            |_| Ok(Entry128 { k0, k1, val }),
        )
    }

    #[inline(always)]
    fn put_or_mask(&mut self, k0: u64, k1: u64, bit: u64) -> KernelResult<()> {
        self.put_or_mask_by(
            hash_u128(k0, k1),
            bit,
            &mut (),
            |e, _| e.k0 == k0 && e.k1 == k1,
            |_| Ok(Entry128 { k0, k1, val: bit }),
        )
    }

    #[inline(always)]
    fn get(&self, k0: u64, k1: u64) -> (u64, i64) {
        self.get_by(hash_u128(k0, k1), |e| e.k0 == k0 && e.k1 == k1)
    }
}

struct HashBytesTab {
    arena: AcVec<u8>,
    tab: OpenHashTab<EntryBytes>,
}

impl Renew for HashBytesTab {
    fn renew(&mut self, excess: &mut Excess) {
        self.arena.renew(excess);
        self.tab.renew(excess);
    }
}

impl HashBytesTab {
    fn new(allocator: &QdbAllocator) -> Self {
        Self {
            arena: AcVec::new_in(allocator.clone()),
            tab: OpenHashTab::new(allocator),
        }
    }

    fn reset(&mut self, has_ts: bool) -> KernelResult<()> {
        self.reset_with_part_bits(has_ts, 0)
    }

    fn reset_with_part_bits(&mut self, has_ts: bool, part_bits: u32) -> KernelResult<()> {
        self.arena.clear();
        self.tab.reset_with_part_bits(has_ts, part_bits)
    }

    #[inline(always)]
    fn prefetch(&self, hash: u64) {
        self.tab.prefetch_hash(hash_u64(hash));
    }

    fn put(&mut self, key: &[u8], hash: u64, val: u64, time: i64) -> KernelResult<()> {
        self.tab.put_by(
            hash_u64(hash),
            val,
            time,
            &mut self.arena,
            |e, arena| {
                e.hash == hash
                    && e.len as usize == key.len()
                    && &arena[e.off as usize..e.off as usize + e.len as usize] == key
            },
            |arena| {
                let off = u32::try_from(arena.len())
                    .map_err(|_| KernelError::query("ASOF range key arena overflow"))?;
                let len = u32::try_from(key.len())
                    .map_err(|_| KernelError::query("ASOF range key too large"))?;
                arena.extend_from_slice(key)?;
                Ok(EntryBytes { hash, off, len, val })
            },
        )
    }

    fn put_or_mask(&mut self, key: &[u8], hash: u64, bit: u64) -> KernelResult<()> {
        self.tab.put_or_mask_by(
            hash_u64(hash),
            bit,
            &mut self.arena,
            |e, arena| {
                e.hash == hash
                    && e.len as usize == key.len()
                    && &arena[e.off as usize..e.off as usize + e.len as usize] == key
            },
            |arena| {
                let off = u32::try_from(arena.len())
                    .map_err(|_| KernelError::query("ASOF range key arena overflow"))?;
                let len = u32::try_from(key.len())
                    .map_err(|_| KernelError::query("ASOF range key too large"))?;
                arena.extend_from_slice(key)?;
                Ok(EntryBytes { hash, off, len, val: bit })
            },
        )
    }

    #[inline(always)]
    fn get(&self, key: &[u8], hash: u64) -> (u64, i64) {
        let arena = &self.arena;
        self.tab.get_by(hash_u64(hash), |e| {
            e.hash == hash
                && e.len as usize == key.len()
                && &arena[e.off as usize..e.off as usize + e.len as usize] == key
        })
    }
}

struct SymbolTab {
    latest: AcVec<u64>,
    ts: AcVec<i64>,
    has_ts: bool,
    touched: AcVec<u32>,
    track_touched: bool,
    /// Per-frame live-row dirty list: cleared at end of `snapshot_open_frame`.
    frame_dirty: AcVec<u32>,
    frame_dirty_overflow: bool,
    live_count: usize,
}

impl Renew for SymbolTab {
    fn renew(&mut self, excess: &mut Excess) {
        self.latest.renew(excess);
        self.ts.renew(excess);
        self.touched.renew(excess);
        self.frame_dirty.renew(excess);
        self.track_touched = true;
        self.frame_dirty_overflow = false;
        self.live_count = 0;
    }
}

impl SymbolTab {
    fn new(allocator: &QdbAllocator) -> Self {
        Self {
            latest: AcVec::new_in(allocator.clone()),
            ts: AcVec::new_in(allocator.clone()),
            has_ts: false,
            touched: AcVec::new_in(allocator.clone()),
            track_touched: true,
            frame_dirty: AcVec::new_in(allocator.clone()),
            frame_dirty_overflow: false,
            live_count: 0,
        }
    }

    fn reset(&mut self, len: usize, has_ts: bool) -> KernelResult<()> {
        self.has_ts = has_ts;
        self.latest.clear();
        self.latest.resize(len, LOC_NONE)?;
        self.ts.clear();
        if has_ts {
            self.ts.resize(len, NULL_TIME)?;
        }
        self.touched.clear();
        self.track_touched = len > 256;
        self.frame_dirty.clear();
        self.frame_dirty_overflow = false;
        self.live_count = 0;
        Ok(())
    }

    #[inline(always)]
    fn put(&mut self, code: usize, val: u64, time: i64) -> KernelResult<()> {
        let latest_len = self.latest.len();
        debug_assert!(code < latest_len);
        // SAFETY: callers validate `code < latest_len`.
        let slot = unsafe { self.latest.get_unchecked_mut(code) };
        let prev = *slot;
        if prev == LOC_NONE {
            self.live_count += 1;
            if self.track_touched {
                if self.touched.len() * 4 >= latest_len {
                    self.track_touched = false;
                    self.touched.clear();
                } else {
                    self.touched.push(code as u32)?;
                }
            }
        }
        if val != LOC_NONE
            && (val & (LOC_KEPT_BIT | LOC_OPEN_BIT)) == 0
            && (prev == LOC_NONE || (prev & LOC_KEPT_BIT) != 0)
            && !self.frame_dirty_overflow
            && (self.frame_dirty.len() * 4 >= latest_len
                || self.frame_dirty.push(code as u32).is_err())
        {
            let _ = take_last_alloc_error();
            self.frame_dirty_overflow = true;
            self.frame_dirty.clear();
        }
        *slot = val;
        if self.has_ts {
            unsafe { *self.ts.get_unchecked_mut(code) = time };
        }
        Ok(())
    }

    #[inline(always)]
    fn clear_frame_dirty(&mut self) {
        self.frame_dirty.clear();
        self.frame_dirty_overflow = false;
    }

    #[inline(always)]
    fn get(&self, code: usize) -> (u64, i64) {
        if code >= self.latest.len() {
            return (LOC_NONE, NULL_TIME);
        }
        // SAFETY: bounds checked above.
        let val = unsafe { *self.latest.get_unchecked(code) };
        let time = if self.has_ts {
            unsafe { *self.ts.get_unchecked(code) }
        } else {
            NULL_TIME
        };
        (val, time)
    }

    #[inline(always)]
    fn prefetch(&self, code: usize) {
        if code < self.latest.len() {
            prefetch_ptr(unsafe { self.latest.as_ptr().add(code) });
        }
    }
}

enum RangeTable {
    Empty,
    Symbol(SymbolTab),
    U64(Hash64Tab),
    U128(Hash128Tab),
    Bytes(HashBytesTab),
}

impl Renew for RangeTable {
    fn renew(&mut self, excess: &mut Excess) {
        match self {
            Self::Empty => {}
            Self::Symbol(t) => t.renew(excess),
            Self::U64(t) => t.renew(excess),
            Self::U128(t) => t.renew(excess),
            Self::Bytes(t) => t.renew(excess),
        }
    }
}

impl RangeTable {
    fn reset(&mut self, mode: KeyMode, has_ts: bool, allocator: &QdbAllocator) -> KernelResult<()> {
        match mode {
            KeyMode::Symbol { sym_count, is_null_equal } => {
                let len = sym_count as usize + usize::from(is_null_equal);
                if !matches!(self, Self::Symbol(_)) {
                    *self = Self::Symbol(SymbolTab::new(allocator));
                }
                if let Self::Symbol(t) = self {
                    t.reset(len, has_ts)?;
                }
            }
            KeyMode::U64Symbol { .. } | KeyMode::U64 { .. } => {
                if !matches!(self, Self::U64(_)) {
                    *self = Self::U64(Hash64Tab::new(allocator));
                }
                if let Self::U64(t) = self {
                    t.reset(has_ts)?;
                }
            }
            KeyMode::U128 { .. } => {
                if !matches!(self, Self::U128(_)) {
                    *self = Self::U128(Hash128Tab::new(allocator));
                }
                if let Self::U128(t) = self {
                    t.reset(has_ts)?;
                }
            }
            KeyMode::Bytes => {
                if !matches!(self, Self::Bytes(_)) {
                    *self = Self::Bytes(HashBytesTab::new(allocator));
                }
                if let Self::Bytes(t) = self {
                    t.reset(has_ts)?;
                }
            }
        }
        Ok(())
    }

    fn reset_partitioned(
        &mut self,
        mode: KeyMode,
        sym_stripe_len: usize,
        part_bits: u32,
        has_ts: bool,
        allocator: &QdbAllocator,
    ) -> KernelResult<()> {
        match mode {
            KeyMode::Symbol { .. } => {
                if !matches!(self, Self::Symbol(_)) {
                    *self = Self::Symbol(SymbolTab::new(allocator));
                }
                if let Self::Symbol(t) = self {
                    t.reset(sym_stripe_len, has_ts)?;
                }
            }
            KeyMode::U64Symbol { .. } | KeyMode::U64 { .. } => {
                if !matches!(self, Self::U64(_)) {
                    *self = Self::U64(Hash64Tab::new(allocator));
                }
                if let Self::U64(t) = self {
                    t.reset_with_part_bits(has_ts, part_bits)?;
                }
            }
            KeyMode::U128 { .. } => {
                if !matches!(self, Self::U128(_)) {
                    *self = Self::U128(Hash128Tab::new(allocator));
                }
                if let Self::U128(t) = self {
                    t.reset_with_part_bits(has_ts, part_bits)?;
                }
            }
            KeyMode::Bytes => {
                if !matches!(self, Self::Bytes(_)) {
                    *self = Self::Bytes(HashBytesTab::new(allocator));
                }
                if let Self::Bytes(t) = self {
                    t.reset_with_part_bits(has_ts, part_bits)?;
                }
            }
        }
        Ok(())
    }

    #[inline(always)]
    fn live_count(&self) -> usize {
        match self {
            Self::Empty => 0,
            Self::Symbol(t) => t.live_count,
            Self::U64(t) => t.len,
            Self::U128(t) => t.len,
            Self::Bytes(t) => t.tab.len,
        }
    }

    #[inline(always)]
    fn clear_frame_dirty(&mut self) {
        match self {
            Self::Empty => {}
            Self::Symbol(t) => t.clear_frame_dirty(),
            Self::U64(t) => t.clear_dirty(),
            Self::U128(t) => t.clear_dirty(),
            Self::Bytes(t) => t.tab.clear_dirty(),
        }
    }

    fn visit_kept_rows(&mut self, owner_slot: u32, visit: &mut dyn FnMut(&mut u32)) {
        match self {
            Self::Empty => {}
            Self::Symbol(t) => {
                if t.track_touched {
                    for &code in t.touched.iter() {
                        let v = &mut t.latest[code as usize];
                        if *v != LOC_NONE && (*v & LOC_KEPT_BIT) != 0 {
                            let (owner, mut r) = unpack_kept(*v);
                            if owner == owner_slot {
                                visit(&mut r);
                                *v = pack_kept(owner_slot, r);
                            }
                        }
                    }
                } else {
                    for v in t.latest.iter_mut() {
                        if *v != LOC_NONE && (*v & LOC_KEPT_BIT) != 0 {
                            let (owner, mut r) = unpack_kept(*v);
                            if owner == owner_slot {
                                visit(&mut r);
                                *v = pack_kept(owner_slot, r);
                            }
                        }
                    }
                }
            }
            Self::U64(t) => t.visit_kept_rows(owner_slot, visit),
            Self::U128(t) => t.visit_kept_rows(owner_slot, visit),
            Self::Bytes(t) => t.tab.visit_kept_rows(owner_slot, visit),
        }
    }

    fn visit_live_vals_mut(
        &mut self,
        mut f: impl FnMut(&mut u64) -> KernelResult<()>,
    ) -> KernelResult<()> {
        match self {
            Self::Empty => Ok(()),
            Self::Symbol(t) => {
                if !t.frame_dirty_overflow {
                    for &code in t.frame_dirty.iter() {
                        let v = &mut t.latest[code as usize];
                        if *v != LOC_NONE && (*v & LOC_KEPT_BIT) == 0 {
                            f(v)?;
                        }
                    }
                } else if t.track_touched {
                    for &code in t.touched.iter() {
                        let v = &mut t.latest[code as usize];
                        if *v != LOC_NONE && (*v & LOC_KEPT_BIT) == 0 {
                            f(v)?;
                        }
                    }
                } else {
                    for v in t.latest.iter_mut() {
                        if *v != LOC_NONE && (*v & LOC_KEPT_BIT) == 0 {
                            f(v)?;
                        }
                    }
                }
                Ok(())
            }
            Self::U64(t) => t.visit_live_vals_mut(f),
            Self::U128(t) => t.visit_live_vals_mut(f),
            Self::Bytes(t) => t.tab.visit_live_vals_mut(f),
        }
    }

    #[inline(always)]
    fn lookup_open_in_stripe(
        &self,
        my_slot: &RangeSlot,
        req: OpenReq,
        sym_base: usize,
    ) -> (u64, i64) {
        match self {
            Self::Symbol(t) => {
                let code = my_slot.open_keys_u64[req.key_idx as usize] as usize;
                if code >= sym_base {
                    t.get(code - sym_base)
                } else {
                    (LOC_NONE, NULL_TIME)
                }
            }
            _ => self.lookup_open(my_slot, req),
        }
    }

    #[inline(always)]
    fn prefetch_open_in_stripe(&self, my_slot: &RangeSlot, req: OpenReq, sym_base: usize) {
        match self {
            Self::Symbol(t) => {
                let code = my_slot.open_keys_u64[req.key_idx as usize] as usize;
                if code >= sym_base {
                    t.prefetch(code - sym_base);
                }
            }
            _ => self.prefetch_open(my_slot, req),
        }
    }

    fn lookup_open(&self, my_slot: &RangeSlot, req: OpenReq) -> (u64, i64) {
        match self {
            Self::Symbol(t) => t.get(my_slot.open_keys_u64[req.key_idx as usize] as usize),
            Self::U64(t) => t.get(my_slot.open_keys_u64[req.key_idx as usize]),
            Self::U128(t) => {
                let (k0, k1) = my_slot.open_keys_u128[req.key_idx as usize];
                t.get(k0, k1)
            }
            Self::Bytes(t) => {
                let m = my_slot.open_keys_meta[req.key_idx as usize];
                let bytes =
                    &my_slot.open_keys_bytes[m.off as usize..m.off as usize + m.len as usize];
                t.get(bytes, m.hash)
            }
            Self::Empty => (LOC_NONE, NULL_TIME),
        }
    }

    fn prefetch_open(&self, my_slot: &RangeSlot, req: OpenReq) {
        match self {
            Self::Symbol(t) => t.prefetch(my_slot.open_keys_u64[req.key_idx as usize] as usize),
            Self::U64(t) => t.prefetch(my_slot.open_keys_u64[req.key_idx as usize]),
            Self::U128(t) => {
                let (k0, k1) = my_slot.open_keys_u128[req.key_idx as usize];
                t.prefetch(k0, k1);
            }
            Self::Bytes(t) => t.prefetch(my_slot.open_keys_meta[req.key_idx as usize].hash),
            Self::Empty => {}
        }
    }
}

// ---- Per-range slot & shared RangeJoin ----

#[derive(Copy, Clone)]
struct OpenReq {
    key_idx: u32,
    after: i64,
}

#[derive(Copy, Clone)]
struct BytesKeyRef {
    hash: u64,
    off: u32,
    len: u32,
}
impl Claim for BytesKeyRef {}

struct RangeSlot {
    state: AtomicU8,
    tab: RangeTable,
    kept: KeptRows,
    /// `kept.len()` right after the most recent amortized compaction (0 before first compaction).
    kept_at_last_compact: usize,
    open_left: KeptRows,
    buf_right: AcVec<u64>,
    open_reqs: AcVec<OpenReq>,
    open_keys_u64: AcVec<u64>,
    open_keys_u128: AcVec<(u64, u64)>,
    open_keys_bytes: AcVec<u8>,
    open_keys_meta: AcVec<BytesKeyRef>,
    left_failure: Option<CellError>,
    right_failure: Option<CellError>,
    right_errors: CellErrors,
    had_non_null_left: bool,
    is_streaming_range0: bool,
}

impl Renew for RangeSlot {
    fn renew(&mut self, excess: &mut Excess) {
        self.state.store(SLOT_IDLE, Ordering::Relaxed);
        self.kept_at_last_compact = 0;
        self.left_failure = None;
        self.right_failure = None;
        self.had_non_null_left = false;
        self.is_streaming_range0 = false;
        let Self {
            tab,
            kept,
            open_left,
            buf_right,
            open_reqs,
            open_keys_u64,
            open_keys_u128,
            open_keys_bytes,
            open_keys_meta,
            right_errors,
            ..
        } = self;
        renew_all(
            &mut [
                tab,
                kept,
                open_left,
                buf_right,
                open_reqs,
                open_keys_u64,
                open_keys_u128,
                open_keys_bytes,
                open_keys_meta,
                right_errors,
            ],
            excess,
        );
    }
}

impl RangeSlot {
    fn new(
        right_output: &[(u32, SqlType)],
        master_cols: &[(u32, SqlType)],
        allocator: &QdbAllocator,
    ) -> KernelResult<Self> {
        Ok(Self {
            state: AtomicU8::new(SLOT_IDLE),
            tab: RangeTable::Empty,
            kept: KeptRows::new(right_output, &[], allocator)?,
            kept_at_last_compact: 0,
            open_left: KeptRows::new(master_cols, &[], allocator)?,
            buf_right: AcVec::new_in(allocator.clone()),
            open_reqs: AcVec::new_in(allocator.clone()),
            open_keys_u64: AcVec::new_in(allocator.clone()),
            open_keys_u128: AcVec::new_in(allocator.clone()),
            open_keys_bytes: AcVec::new_in(allocator.clone()),
            open_keys_meta: AcVec::new_in(allocator.clone()),
            left_failure: None,
            right_failure: None,
            right_errors: CellErrors::new(allocator.clone()),
            had_non_null_left: false,
            is_streaming_range0: false,
        })
    }

    fn reset_for_phase0(
        &mut self,
        mode: KeyMode,
        has_ts: bool,
        is_streaming_range0: bool,
        allocator: &QdbAllocator,
    ) -> KernelResult<()> {
        self.tab.reset(mode, has_ts, allocator)?;
        self.kept.clear()?;
        self.kept_at_last_compact = 0;
        self.open_left.clear()?;
        self.buf_right.clear();
        self.open_reqs.clear();
        self.open_keys_u64.clear();
        self.open_keys_u128.clear();
        self.open_keys_bytes.clear();
        self.open_keys_meta.clear();
        self.left_failure = None;
        self.right_failure = None;
        self.right_errors.clear();
        self.had_non_null_left = false;
        self.is_streaming_range0 = is_streaming_range0;
        Ok(())
    }
}

/// One hash/symbol partition of the cross-round carry state.
struct CarryPart {
    tab: RangeTable,
    kept: KeptRows,
    initialized: bool,
}

impl Renew for CarryPart {
    fn renew(&mut self, excess: &mut Excess) {
        self.initialized = false;
        self.tab.renew(excess);
        self.kept.renew(excess);
    }
}

/// One partition of the intra-round predecessor slot-mask index (`O(1)` Phase-1 lookup instead of
/// `O(W^2)` predecessor walks across `slots[s - 1 .. 0]`).
struct RoundIndexPart {
    tab: RangeTable,
}

impl Renew for RoundIndexPart {
    fn renew(&mut self, excess: &mut Excess) {
        self.tab.renew(excess);
    }
}

/// Shared state for a time-range-partitioned keyed ASOF/LT join across `W` drivers.
///
/// Zero locks are taken during Phase 0 or Phase 1: each slot is owned exclusively by one driver
/// in Phase 0 (guarded by an `AtomicU8` state machine), separated by the engine's non-blocking
/// phase barrier, and read lock-free in Phase 1.
pub struct RangeJoin {
    spec: Arc<TableSpec, QdbAllocator>,
    asof: AsofParts,
    clocks: Clocks,
    master_cols: AcVec<(u32, SqlType)>,
    carry_cols: AcVec<(u32, SqlType)>,
    is_ordered: bool,
    has_prefix: bool,
    /// Inclusive upper right timestamp of the skipped prefix before Round 0 Range 0, preserved
    /// intact across multi-round executions (`NULL_TIME` when `!has_prefix`).
    prefix_end: i64,
    is_store_right: bool,
    key_mode: KeyMode,
    /// Optional symbol translators extracted from a `SpliceStore`'s dictionaries when `is_store_right`.
    store_symbols: AcVec<Option<Translator<SymbolMap>>>,
    /// Mapping from `spec.output()` index to `SpliceStore` field index when `is_store_right`.
    store_out_fields: AcVec<u32>,
    /// Mapping from `spec.right_keys()` index to `SpliceStore` field index when `is_store_right`.
    store_key_fields: AcVec<u32>,
    /// Actual stored `SqlType` of each key field in `SpliceStore` (for TIMESTAMP/TIMESTAMP_NS conversion).
    store_key_types: AcVec<SqlType>,
    slots: AcVec<UnsafeCell<RangeSlot>>,
    /// Fixed partition count (`1..=64`, power of 2) for parallel carry fold & Phase-1 round index.
    part_count: usize,
    part_bits: u32,
    /// Power-of-two shift mapping a `KeyMode::Symbol` code to its partition `code >> sym_stripe_shift`.
    sym_stripe_shift: u32,
    /// Carry-over across multi-round executions, partitioned for parallel fold (`SLOT_CARRY_BASE + p`).
    has_carry: bool,
    carry_failure: Option<CellError>,
    carry_errors: CellErrors,
    carry_parts: AcVec<UnsafeCell<CarryPart>>,
    fold_done: AcVec<AtomicU8>,
    /// Cooperative intra-round predecessor slot-mask index built once at the start of Phase 1.
    round_parts: AcVec<UnsafeCell<RoundIndexPart>>,
    round_sym_mask: UnsafeCell<AcVec<u64>>,
    /// Published raw base pointer to `round_sym_mask`'s buffer after one-time initialization under
    /// `round_idx_init`, avoiding concurrent `&mut AcVec<u64>` aliasing across worker threads.
    round_sym_mask_ptr: AtomicPtr<u64>,
    round_idx_next: AtomicUsize,
    round_idx_done: AtomicUsize,
    round_idx_ready: AtomicBool,
    round_idx_failed: AtomicBool,
    round_idx_init: Mutex<()>,
    round_idx_cv: Condvar,
    round_width: usize,
    round_base: usize,
    tier: Tier,
    allocator: QdbAllocator,
}

// SAFETY: Phase 0 writes disjoint `slots[slot]` guarded by `AtomicU8::compare_exchange(IDLE, WRITING)`;
// Phase 1 builds disjoint `round_parts[p]` / `round_sym_mask[stripe]` cooperatively synchronized by
// `round_idx_ready` (`Release`/`Acquire`), then reads `slots[..]`, `round_parts[..]`, and
// `carry_parts[..]` strictly read-only. Parallel carry fold writes disjoint `carry_parts[p]` guarded
// by `fold_done[p]` CAS (`FOLD_IDLE -> FOLD_RUNNING -> FOLD_DONE`). `reset_*` and `advance_round`
// run single-threaded between phases/executions.
unsafe impl Send for RangeJoin {}
unsafe impl Sync for RangeJoin {}

impl Renew for RangeJoin {
    fn renew(&mut self, excess: &mut Excess) {
        self.has_carry = false;
        self.carry_failure = None;
        self.carry_errors.renew(excess);
        self.prefix_end = NULL_TIME;
        self.round_width = 0;
        self.round_base = 0;
        self.reset_round_index_state();
        self.store_symbols.renew(excess);
        self.store_out_fields.renew(excess);
        self.store_key_fields.renew(excess);
        self.store_key_types.renew(excess);
        for part in self.carry_parts.iter_mut() {
            part.get_mut().renew(excess);
        }
        for flag in self.fold_done.iter_mut() {
            flag.store(FOLD_IDLE, Ordering::Relaxed);
        }
        for part in self.round_parts.iter_mut() {
            part.get_mut().renew(excess);
        }
        self.round_sym_mask.get_mut().renew(excess);
        for slot in self.slots.iter_mut() {
            slot.get_mut().renew(excess);
        }
    }
}

impl RangeJoin {
    /// Creates a reusable time-range ASOF/LT join coordinator.
    #[allow(clippy::too_many_arguments)]
    pub fn new(
        spec: &Arc<TableSpec, QdbAllocator>,
        asof: AsofParts,
        master_cols: &[(u32, SqlType)],
        max_width: usize,
        is_ordered: bool,
        has_prefix: bool,
        is_store_right: bool,
        allocator: &QdbAllocator,
    ) -> KernelResult<Self> {
        if !spec.is_keyed() {
            return Err(KernelError::invalid("time-range ASOF requires keys"));
        }
        if max_width == 0 || max_width > MAX_ROUND_SLOTS {
            return Err(KernelError::invalid("invalid time-range width"));
        }
        let clocks = Clocks::new(asof.time.1, spec.time_type())?;
        let mut slots = AcVec::with_capacity_in(max_width, allocator.clone())?;
        for _ in 0..max_width {
            slots.push(UnsafeCell::new(RangeSlot::new(
                spec.output(),
                master_cols,
                allocator,
            )?))?;
        }
        let mut carry_cols = AcVec::with_capacity_in(spec.output().len(), allocator.clone())?;
        for (idx, &(_, ty)) in spec.output().iter().enumerate() {
            carry_cols.push((idx as u32, ty))?;
        }
        let part_count = fold_part_count(max_width);
        let mut carry_parts = AcVec::with_capacity_in(part_count, allocator.clone())?;
        let mut fold_done = AcVec::with_capacity_in(part_count, allocator.clone())?;
        let mut round_parts = AcVec::with_capacity_in(part_count, allocator.clone())?;
        for _ in 0..part_count {
            carry_parts.push(UnsafeCell::new(CarryPart {
                tab: RangeTable::Empty,
                kept: KeptRows::new(&carry_cols, &[], allocator)?,
                initialized: false,
            }))?;
            fold_done.push(AtomicU8::new(FOLD_IDLE))?;
            round_parts.push(UnsafeCell::new(RoundIndexPart { tab: RangeTable::Empty }))?;
        }
        Ok(Self {
            spec: Arc::clone(spec),
            asof,
            clocks,
            master_cols: copied(master_cols, allocator)?,
            carry_cols,
            is_ordered,
            has_prefix,
            prefix_end: NULL_TIME,
            is_store_right,
            key_mode: KeyMode::Bytes,
            store_symbols: AcVec::new_in(allocator.clone()),
            store_out_fields: AcVec::new_in(allocator.clone()),
            store_key_fields: AcVec::new_in(allocator.clone()),
            store_key_types: AcVec::new_in(allocator.clone()),
            slots,
            part_count,
            part_bits: part_count.trailing_zeros(),
            sym_stripe_shift: 0,
            has_carry: false,
            carry_failure: None,
            carry_errors: CellErrors::new(allocator.clone()),
            carry_parts,
            fold_done,
            round_parts,
            round_sym_mask: UnsafeCell::new(AcVec::new_in(allocator.clone())),
            round_sym_mask_ptr: AtomicPtr::new(ptr::null_mut()),
            round_idx_next: AtomicUsize::new(0),
            round_idx_done: AtomicUsize::new(0),
            round_idx_ready: AtomicBool::new(false),
            round_idx_failed: AtomicBool::new(false),
            round_idx_init: Mutex::new(()),
            round_idx_cv: Condvar::new(),
            round_width: 0,
            round_base: 0,
            tier: Tier::detect(),
            allocator: allocator.clone(),
        })
    }

    fn reset_round_index_state(&self) {
        self.round_sym_mask_ptr
            .store(ptr::null_mut(), Ordering::Relaxed);
        self.round_idx_next.store(0, Ordering::Relaxed);
        self.round_idx_done.store(0, Ordering::Relaxed);
        self.round_idx_ready.store(false, Ordering::Relaxed);
        self.round_idx_failed.store(false, Ordering::Relaxed);
    }

    fn configure_sym_stripe(&mut self) {
        if let KeyMode::Symbol { sym_count, is_null_equal } = self.key_mode {
            let sym_len = sym_count as usize + usize::from(is_null_equal);
            let stripe = sym_len
                .div_ceil(self.part_count.max(1))
                .max(1)
                .next_power_of_two();
            self.sym_stripe_shift = stripe.trailing_zeros();
        } else {
            self.sym_stripe_shift = 0;
        }
    }

    #[inline(always)]
    fn sym_len(&self) -> usize {
        match self.key_mode {
            KeyMode::Symbol { sym_count, is_null_equal } => {
                sym_count as usize + usize::from(is_null_equal)
            }
            _ => 0,
        }
    }

    #[inline(always)]
    fn sym_part_range(&self, part: usize) -> (usize, usize) {
        let len = self.sym_len();
        let start = (part << self.sym_stripe_shift).min(len);
        let end = ((part + 1) << self.sym_stripe_shift).min(len);
        (start, end)
    }

    #[inline(always)]
    fn part_of_open_req(&self, my_slot: &RangeSlot, req: OpenReq) -> usize {
        match self.key_mode {
            KeyMode::Symbol { .. } => {
                let code = my_slot.open_keys_u64[req.key_idx as usize] as usize;
                (code >> self.sym_stripe_shift).min(self.part_count - 1)
            }
            KeyMode::U64Symbol { .. } | KeyMode::U64 { .. } => part_of_hash(
                hash_u64(my_slot.open_keys_u64[req.key_idx as usize]),
                self.part_bits,
            ),
            KeyMode::U128 { .. } => {
                let (k0, k1) = my_slot.open_keys_u128[req.key_idx as usize];
                part_of_hash(hash_u128(k0, k1), self.part_bits)
            }
            KeyMode::Bytes => {
                let h = my_slot.open_keys_meta[req.key_idx as usize].hash;
                part_of_hash(hash_u64(h), self.part_bits)
            }
        }
    }

    fn reset_common(
        &mut self,
        is_ordered: bool,
        has_prefix: bool,
        prefix_end: i64,
        round_width: usize,
    ) -> KernelResult<()> {
        if round_width == 0 || round_width > self.slots.len() {
            return Err(KernelError::invalid("round width exceeds capacity"));
        }
        self.is_ordered = is_ordered;
        self.has_prefix = has_prefix;
        self.prefix_end = if has_prefix { prefix_end } else { NULL_TIME };
        self.round_width = round_width;
        self.round_base = 0;
        self.has_carry = false;
        self.carry_failure = None;
        self.carry_errors.clear();
        self.part_count = fold_part_count(round_width);
        self.part_bits = self.part_count.trailing_zeros();
        while self.carry_parts.len() < self.part_count {
            self.carry_parts.push(UnsafeCell::new(CarryPart {
                tab: RangeTable::Empty,
                kept: KeptRows::new(&self.carry_cols, &[], &self.allocator)?,
                initialized: false,
            }))?;
            self.fold_done.push(AtomicU8::new(FOLD_IDLE))?;
            self.round_parts
                .push(UnsafeCell::new(RoundIndexPart { tab: RangeTable::Empty }))?;
        }
        for (idx, part) in self.carry_parts.iter_mut().enumerate() {
            let excess = if idx < self.part_count { 0 } else { usize::MAX };
            part.get_mut().renew(&mut Excess::new(excess));
        }
        for flag in self.fold_done.iter_mut() {
            flag.store(FOLD_IDLE, Ordering::Relaxed);
        }
        for (idx, part) in self.round_parts.iter_mut().enumerate() {
            let excess = if idx < self.part_count { 0 } else { usize::MAX };
            part.get_mut().renew(&mut Excess::new(excess));
        }
        self.round_sym_mask.get_mut().clear();
        self.reset_round_index_state();
        // Reset ALL slots so shrinking `round_width` on a reused join never leaves stale state or
        // retained memory in unused slots.
        for (idx, slot) in self.slots.iter_mut().enumerate() {
            let excess = if idx < round_width { 0 } else { usize::MAX };
            slot.get_mut().renew(&mut Excess::new(excess));
        }
        Ok(())
    }

    /// Configures `self` for a new execution over a right [`Table`].
    pub fn reset_table(
        &mut self,
        table: &Table,
        is_ordered: bool,
        has_prefix: bool,
        prefix_end: i64,
        round_width: usize,
    ) -> KernelResult<()> {
        if self.is_store_right {
            return Err(KernelError::invalid("range join expects a SpliceStore"));
        }
        self.reset_common(is_ordered, has_prefix, prefix_end, round_width)?;
        self.key_mode = choose_key_mode(self.spec.keys().parts(), table.symbols());
        self.configure_sym_stripe();
        Ok(())
    }

    /// Configures `self` for a new execution over a finalized right [`SpliceStore`].
    ///
    /// # Safety
    /// The dictionaries recorded in `store` outlive this execution.
    pub unsafe fn reset_store(
        &mut self,
        store: &SpliceStore,
        is_ordered: bool,
        has_prefix: bool,
        prefix_end: i64,
        round_width: usize,
    ) -> KernelResult<()> {
        if !self.is_store_right {
            return Err(KernelError::invalid("range join expects a Table"));
        }
        if !store.is_finalized() {
            return Err(KernelError::invalid("splice store is not finalized"));
        }
        self.reset_common(is_ordered, has_prefix, prefix_end, round_width)?;

        self.store_out_fields.clear();
        for &(col, _) in self.spec.output() {
            let field = store
                .field_of(col)
                .ok_or_else(|| KernelError::invalid("output column missing from splice store"))?;
            self.store_out_fields.push(field as u32)?;
        }

        self.store_key_fields.clear();
        self.store_key_types.clear();
        self.store_symbols.clear();
        let first_layout = (store.chunk_count() > 0).then(|| store.chunk_rows(0).layout());
        for (&col, part) in self.spec.right_keys().iter().zip(self.spec.keys().parts()) {
            let field = store
                .field_of(col)
                .ok_or_else(|| KernelError::invalid("key column missing from splice store"))?;
            self.store_key_fields.push(field as u32)?;
            let actual_ty = match first_layout {
                Some(layout) => layout.field(field)?.ty,
                None => part.ty,
            };
            self.store_key_types.push(actual_ty)?;
            let tr = if part.ty == SqlType::SYMBOL {
                let dict = store.dictionaries().get(field).copied().unwrap_or(0);
                // SAFETY: forwarded to caller; dictionaries outlive execution.
                let sym = unsafe { Symbols::at(dict) }?;
                let map = sym
                    .and_then(|s| unsafe { s.symbol_map() }.transpose())
                    .transpose()?;
                map.map(|m| Translator::new(m, &self.allocator))
            } else {
                None
            };
            self.store_symbols.push(tr)?;
        }
        self.key_mode = choose_key_mode(self.spec.keys().parts(), &self.store_symbols);
        self.configure_sym_stripe();
        Ok(())
    }

    /// Folds one carry partition `part` (`0..self.part_count`) from `slots[0..round_width]` into
    /// `carry_parts[part]` lock-free in parallel across workers (`TASK_RANGE_FOLD`).
    ///
    /// # Safety
    /// All slots in `0..self.round_width` are `SLOT_PUBLISHED`, Phase 1 has finished reading
    /// `carry_parts`, and no concurrent call operates on the same `part`.
    unsafe fn fold_carry_partition(&self, part: usize) -> KernelResult<()> {
        if part >= self.part_count {
            return Err(KernelError::invalid("carry fold partition out of bounds"));
        }
        match self.fold_done[part].compare_exchange(
            FOLD_IDLE,
            FOLD_RUNNING,
            Ordering::AcqRel,
            Ordering::Acquire,
        ) {
            Ok(_) => {}
            Err(FOLD_FAILED) => {
                return Err(KernelError::invalid(
                    "carry fold partition previously failed",
                ));
            }
            Err(_) => return Ok(()),
        }
        let has_ts = self.asof.tolerance.is_some();
        let owner_id = SLOT_CARRY_BASE + part as u32;
        let (sym_start, sym_end) = self.sym_part_range(part);
        let sym_stripe_len = sym_end - sym_start;
        // SAFETY: CAS `FOLD_IDLE -> FOLD_RUNNING` grants exclusive ownership of `carry_parts[part]`.
        let cp = unsafe { &mut *self.carry_parts[part].get() };
        let res = (|| -> KernelResult<()> {
            if !cp.initialized {
                cp.tab.reset_partitioned(
                    self.key_mode,
                    sym_stripe_len,
                    self.part_bits,
                    has_ts,
                    &self.allocator,
                )?;
                cp.kept.clear()?;
                cp.initialized = true;
            }
            for s in 0..self.round_width {
                // SAFETY: all slots in `0..round_width` are immutable `SLOT_PUBLISHED`.
                let slot = unsafe { &*self.slots[s].get() };
                if slot.state.load(Ordering::Acquire) != SLOT_PUBLISHED {
                    return Err(KernelError::invalid("folding round with unpublished slot"));
                }
                if self.is_store_right {
                    fold_table_partition_direct(
                        &slot.tab,
                        &mut cp.tab,
                        part,
                        self.part_bits,
                        sym_start,
                        sym_end,
                        self.tier,
                    )?;
                } else {
                    fold_table_partition_with_kept(
                        &slot.tab,
                        &slot.kept,
                        &mut cp.tab,
                        &mut cp.kept,
                        part,
                        self.part_bits,
                        sym_start,
                        sym_end,
                        owner_id,
                        self.tier,
                        &self.allocator,
                    )?;
                }
            }
            if !self.is_store_right && cp.kept.len() > 2 * BATCH_ROWS {
                compact_carry_part_kept(&mut cp.tab, &mut cp.kept, owner_id)?;
            }
            Ok(())
        })();
        match res {
            Ok(()) => {
                self.fold_done[part].store(FOLD_DONE, Ordering::Release);
                Ok(())
            }
            Err(e) => {
                // Never reset to `FOLD_IDLE` after mutating `cp.tab`/`cp.kept` in place; mark
                // failed and free partial state so retries cannot corrupt carry state.
                cp.initialized = false;
                cp.tab = RangeTable::Empty;
                cp.kept.renew(&mut Excess::new(usize::MAX));
                self.fold_done[part].store(FOLD_FAILED, Ordering::Release);
                Err(e)
            }
        }
    }

    /// Releases partially constructed round-index buffers after OOM or panic degradation.
    ///
    /// # Safety
    /// Caller holds `round_idx_init`, all `part_count` build tasks have finished, and
    /// `round_idx_ready` has not yet been set to `true`.
    unsafe fn free_round_index_locked(&self) {
        self.round_sym_mask_ptr
            .store(ptr::null_mut(), Ordering::Release);
        let mut free_all = Excess::new(usize::MAX);
        unsafe { (*self.round_sym_mask.get()).renew(&mut free_all) };
        for part in self.round_parts.iter() {
            unsafe { (*part.get()).tab = RangeTable::Empty };
        }
    }

    /// Cooperatively builds the intra-round predecessor slot-mask index across all Phase-1
    /// workers (`O(W)` work total, `O(1)` Phase-1 lookup per open request). Returns `true` if the
    /// index is ready to query, or `false` if skipped (tiny/wide round) or degraded on OOM.
    fn ensure_round_index(&self) -> bool {
        if self.round_width < 3 || self.round_width > MAX_ROUND_INDEX_SLOTS {
            return false;
        }
        if self.round_idx_ready.load(Ordering::Acquire) {
            return !self.round_idx_failed.load(Ordering::Acquire);
        }
        // Fast check: if total open requests across slots 1..round_width is tiny, skip index build.
        let mut total_open = 0usize;
        for s in 1..self.round_width {
            // SAFETY: all slots are `SLOT_PUBLISHED`.
            total_open += unsafe { (*self.slots[s].get()).open_reqs.len() };
            if total_open >= ROUND_INDEX_MIN_OPEN_REQS {
                break;
            }
        }
        if total_open < ROUND_INDEX_MIN_OPEN_REQS {
            return false;
        }

        // One-time symbol mask array initialization when `KeyMode::Symbol`.
        if let KeyMode::Symbol { .. } = self.key_mode {
            let sym_len = self.sym_len();
            if sym_len > 0 && self.round_sym_mask_ptr.load(Ordering::Acquire).is_null() {
                let _g = self
                    .round_idx_init
                    .lock()
                    .unwrap_or_else(PoisonError::into_inner);
                if self.round_idx_ready.load(Ordering::Acquire) {
                    return !self.round_idx_failed.load(Ordering::Acquire);
                }
                if self.round_sym_mask_ptr.load(Ordering::Acquire).is_null() {
                    // SAFETY: `round_sym_mask_ptr` is null and guarded by `round_idx_init`, so no
                    // worker has accessed `round_sym_mask` yet.
                    let mask_vec = unsafe { &mut *self.round_sym_mask.get() };
                    if mask_vec.len() != sym_len {
                        mask_vec.clear();
                        if mask_vec.resize(sym_len, 0u64).is_err() {
                            let _ = take_last_alloc_error();
                            mask_vec.renew(&mut Excess::new(usize::MAX));
                            self.round_idx_failed.store(true, Ordering::Release);
                            self.round_idx_ready.store(true, Ordering::Release);
                            self.round_idx_cv.notify_all();
                            return false;
                        }
                    }
                    self.round_sym_mask_ptr
                        .store(mask_vec.as_mut_ptr(), Ordering::Release);
                }
            }
        }

        /// Ensures a panicking worker releases `round_idx_done` and notifies `round_idx_cv` so
        /// peer Phase-1 threads waiting in `wait_while` can never hang.
        struct RoundIndexPartGuard<'a> {
            join: &'a RangeJoin,
            parts: usize,
            armed: bool,
        }

        impl Drop for RoundIndexPartGuard<'_> {
            fn drop(&mut self) {
                if !self.armed {
                    return;
                }
                self.join.round_idx_failed.store(true, Ordering::Release);
                if self.join.round_idx_done.fetch_add(1, Ordering::AcqRel) + 1 == self.parts {
                    let _g = self
                        .join
                        .round_idx_init
                        .lock()
                        .unwrap_or_else(PoisonError::into_inner);
                    // SAFETY: all `self.parts` workers completed and `round_idx_ready` is false.
                    unsafe { self.join.free_round_index_locked() };
                    self.join.round_idx_ready.store(true, Ordering::Release);
                    self.join.round_idx_cv.notify_all();
                }
            }
        }

        let parts = self.part_count;
        let pred_slots = self.round_width - 1;
        loop {
            let p = self.round_idx_next.fetch_add(1, Ordering::Relaxed);
            if p >= parts {
                break;
            }
            let mut guard = RoundIndexPartGuard { join: self, parts, armed: true };
            let res = if !self.round_idx_failed.load(Ordering::Acquire) {
                self.build_round_index_partition(p, pred_slots)
            } else {
                Ok(())
            };
            if res.is_err() {
                let _ = take_last_alloc_error();
                self.round_idx_failed.store(true, Ordering::Release);
            }
            guard.armed = false;
            if self.round_idx_done.fetch_add(1, Ordering::AcqRel) + 1 == parts {
                let _g = self
                    .round_idx_init
                    .lock()
                    .unwrap_or_else(PoisonError::into_inner);
                if self.round_idx_failed.load(Ordering::Acquire) {
                    // SAFETY: all `parts` workers completed and `round_idx_ready` is false.
                    unsafe { self.free_round_index_locked() };
                }
                self.round_idx_ready.store(true, Ordering::Release);
                self.round_idx_cv.notify_all();
            }
        }

        if !self.round_idx_ready.load(Ordering::Acquire) {
            let guard = self
                .round_idx_init
                .lock()
                .unwrap_or_else(PoisonError::into_inner);
            drop(
                self.round_idx_cv
                    .wait_while(guard, |_| !self.round_idx_ready.load(Ordering::Acquire))
                    .unwrap_or_else(PoisonError::into_inner),
            );
        }
        !self.round_idx_failed.load(Ordering::Acquire)
    }

    fn build_round_index_partition(&self, part: usize, pred_slots: usize) -> KernelResult<()> {
        match self.key_mode {
            KeyMode::Symbol { .. } => {
                let (start, end) = self.sym_part_range(part);
                if start >= end {
                    return Ok(());
                }
                let base = self.round_sym_mask_ptr.load(Ordering::Acquire);
                if base.is_null() {
                    return Ok(());
                }
                // SAFETY: `base` was published once under `round_idx_init` with length `sym_len >= end`,
                // and each partition `part` writes strictly to its disjoint slice `[start..end)`.
                let slice = unsafe { slice::from_raw_parts_mut(base.add(start), end - start) };
                slice.fill(0);
                for s in 0..pred_slots {
                    let bit = 1u64 << s;
                    // SAFETY: all slots are `SLOT_PUBLISHED`.
                    let slot = unsafe { &*self.slots[s].get() };
                    if let RangeTable::Symbol(t) = &slot.tab {
                        let tab_end = end.min(t.latest.len());
                        if start < tab_end {
                            dispatch(
                                self.tier,
                                OrPresentSymbolBits {
                                    latest: &t.latest[start..tab_end],
                                    mask: &mut slice[..tab_end - start],
                                    bit,
                                },
                            );
                        }
                    }
                }
                Ok(())
            }
            _ => {
                // SAFETY: partition `part` is uniquely claimed via `round_idx_next`.
                let rp = unsafe { &mut *self.round_parts[part].get() };
                rp.tab.reset_partitioned(
                    self.key_mode,
                    0,
                    self.part_bits,
                    false,
                    &self.allocator,
                )?;
                for s in 0..pred_slots {
                    let bit = 1u64 << s;
                    // SAFETY: all slots are `SLOT_PUBLISHED`.
                    let slot = unsafe { &*self.slots[s].get() };
                    match (&slot.tab, &mut rp.tab) {
                        (RangeTable::U64(src), RangeTable::U64(dst)) => {
                            src.visit_partition_entries(part, self.part_bits, |e, _| {
                                dst.put_or_mask(e.key, bit)
                            })?;
                        }
                        (RangeTable::U128(src), RangeTable::U128(dst)) => {
                            src.visit_partition_entries(part, self.part_bits, |e, _| {
                                dst.put_or_mask(e.k0, e.k1, bit)
                            })?;
                        }
                        (RangeTable::Bytes(src), RangeTable::Bytes(dst)) => {
                            src.tab
                                .visit_partition_entries(part, self.part_bits, |e, _| {
                                    let bytes =
                                        &src.arena[e.off as usize..e.off as usize + e.len as usize];
                                    dst.put_or_mask(bytes, e.hash, bit)
                                })?;
                        }
                        _ => {}
                    }
                }
                Ok(())
            }
        }
    }

    /// Completes the round flip and prepares the next round of `next_round_width` ranges.
    /// When `TASK_RANGE_FOLD` already folded all partitions in parallel, this is an `O(W)`
    /// metadata flip; direct Rust callers without `TASK_RANGE_FOLD` cleanly fold any remaining
    /// partitions inline as fallback.
    pub fn advance_round(&mut self, next_round_width: usize) -> KernelResult<()> {
        if next_round_width == 0 || next_round_width > self.slots.len() {
            return Err(KernelError::invalid("next round width exceeds capacity"));
        }
        let prev_width = self.round_width;
        for s in 0..prev_width {
            let slot = self.slots[s].get_mut();
            if slot.state.load(Ordering::Acquire) != SLOT_PUBLISHED {
                return Err(KernelError::invalid(
                    "advancing round with unpublished slot",
                ));
            }
        }
        for p in 0..self.part_count {
            match self.fold_done[p].load(Ordering::Acquire) {
                FOLD_DONE => {}
                FOLD_FAILED => {
                    return Err(KernelError::invalid("carry fold partition failed"));
                }
                _ => {
                    // SAFETY: `&mut self` grants exclusive access; all slots verified `SLOT_PUBLISHED`.
                    unsafe { self.fold_carry_partition(p) }?;
                }
            }
        }
        for p in 0..self.part_count {
            self.fold_done[p].store(FOLD_IDLE, Ordering::Relaxed);
        }
        for s in 0..prev_width {
            let slot = self.slots[s].get_mut();
            if self.carry_failure.is_none() {
                if let Some(err) = slot.right_failure {
                    // SAFETY: `err.data` is owned by `slot.right_errors` for the duration of this copy.
                    let owned = unsafe { own_cell_error(&mut self.carry_errors, err)? };
                    self.carry_failure = Some(owned);
                }
            }
        }
        self.has_carry = true;
        let mut free_all = Excess::new(usize::MAX);
        for part in self.round_parts.iter_mut() {
            part.get_mut().tab = RangeTable::Empty;
        }
        self.round_sym_mask.get_mut().renew(&mut free_all);
        self.reset_round_index_state();
        for s in 0..prev_width {
            self.slots[s]
                .get_mut()
                .state
                .store(SLOT_IDLE, Ordering::Relaxed);
        }
        self.round_base += prev_width;
        self.round_width = next_round_width;
        for s in 0..next_round_width {
            self.slots[s]
                .get_mut()
                .state
                .store(SLOT_IDLE, Ordering::Relaxed);
        }
        Ok(())
    }

    pub fn spec(&self) -> &Arc<TableSpec, QdbAllocator> {
        &self.spec
    }

    pub fn asof(&self) -> &AsofParts {
        &self.asof
    }

    pub fn clocks(&self) -> Clocks {
        self.clocks
    }

    fn right_symbols<'a>(
        &'a self,
        table: Option<&'a Table>,
    ) -> &'a [Option<Translator<SymbolMap>>] {
        match table {
            Some(t) => t.symbols(),
            None => &self.store_symbols,
        }
    }
}

/// ORs `bit` into `mask[i]` wherever `latest[i] != LOC_NONE` using 8-wide branchless `u64x8` SIMD.
struct OrPresentSymbolBits<'a> {
    latest: &'a [u64],
    mask: &'a mut [u64],
    bit: u64,
}

impl SimdTask for OrPresentSymbolBits<'_> {
    type Output = ();

    #[inline(always)]
    fn run<S: Simd>(self, _simd: S) {
        let Self { latest, mask, bit } = self;
        let none_v = u64x8::splat(LOC_NONE);
        let bit_v = u64x8::splat(bit);
        let zero_v = u64x8::splat(0);
        let (l_chunks, l_tail) = latest.as_chunks::<8>();
        let (m_chunks, m_tail) = mask.as_chunks_mut::<8>();
        for (l, m) in l_chunks.iter().zip(m_chunks.iter_mut()) {
            let present = u64x8::from_array(*l).simd_ne(none_v);
            let cur = u64x8::from_array(*m);
            *m = (cur | present.select(bit_v, zero_v)).to_array();
        }
        for (&v, m) in l_tail.iter().zip(m_tail.iter_mut()) {
            if v != LOC_NONE {
                *m |= bit;
            }
        }
    }
}

/// Branchlessly folds `src_latest` (and optional `src_ts`) into `dst_latest` (and `dst_ts`)
/// wherever `src_latest[i] != LOC_NONE` using 8-wide `u64x8`/`i64x8` SIMD, returning the count of
/// newly populated slots.
struct FoldSymbolDirect<'a> {
    src_latest: &'a [u64],
    src_ts: Option<&'a [i64]>,
    dst_latest: &'a mut [u64],
    dst_ts: Option<&'a mut [i64]>,
}

impl SimdTask for FoldSymbolDirect<'_> {
    type Output = usize;

    #[inline(always)]
    fn run<S: Simd>(self, _simd: S) -> usize {
        let Self { src_latest, src_ts, dst_latest, dst_ts } = self;
        let none_v = u64x8::splat(LOC_NONE);
        let mut added = 0usize;
        match (src_ts, dst_ts) {
            (Some(sts), Some(dts)) => {
                let (sl_chunks, sl_tail) = src_latest.as_chunks::<8>();
                let (dl_chunks, dl_tail) = dst_latest.as_chunks_mut::<8>();
                let (st_chunks, st_tail) = sts.as_chunks::<8>();
                let (dt_chunks, dt_tail) = dts.as_chunks_mut::<8>();
                for (((sl, dl), st), dt) in sl_chunks
                    .iter()
                    .zip(dl_chunks.iter_mut())
                    .zip(st_chunks.iter())
                    .zip(dt_chunks.iter_mut())
                {
                    let sv = u64x8::from_array(*sl);
                    let dv = u64x8::from_array(*dl);
                    let present = sv.simd_ne(none_v);
                    let newly = present & dv.simd_eq(none_v);
                    added += (newly.to_bitmask() as u32).count_ones() as usize;
                    *dl = present.select(sv, dv).to_array();
                    let st_v = i64x8::from_array(*st);
                    let dt_v = i64x8::from_array(*dt);
                    *dt = present.select(st_v, dt_v).to_array();
                }
                for (((&v, dl), &ts), dt) in sl_tail
                    .iter()
                    .zip(dl_tail.iter_mut())
                    .zip(st_tail.iter())
                    .zip(dt_tail.iter_mut())
                {
                    if v != LOC_NONE {
                        if *dl == LOC_NONE {
                            added += 1;
                        }
                        *dl = v;
                        *dt = ts;
                    }
                }
            }
            _ => {
                let (sl_chunks, sl_tail) = src_latest.as_chunks::<8>();
                let (dl_chunks, dl_tail) = dst_latest.as_chunks_mut::<8>();
                for (sl, dl) in sl_chunks.iter().zip(dl_chunks.iter_mut()) {
                    let sv = u64x8::from_array(*sl);
                    let dv = u64x8::from_array(*dl);
                    let present = sv.simd_ne(none_v);
                    let newly = present & dv.simd_eq(none_v);
                    added += (newly.to_bitmask() as u32).count_ones() as usize;
                    *dl = present.select(sv, dv).to_array();
                }
                for (&v, dl) in sl_tail.iter().zip(dl_tail.iter_mut()) {
                    if v != LOC_NONE {
                        if *dl == LOC_NONE {
                            added += 1;
                        }
                        *dl = v;
                    }
                }
            }
        }
        added
    }
}

/// Scans `latest` 8 entries at a time via `u64x8` SIMD and writes each index `i` with
/// `latest[i] != LOC_NONE` into `out`, returning the number of present entries written.
struct CollectPresentOffsets<'a> {
    latest: &'a [u64],
    out: &'a mut [u32],
}

impl SimdTask for CollectPresentOffsets<'_> {
    type Output = usize;

    #[inline(always)]
    fn run<S: Simd>(self, _simd: S) -> usize {
        let Self { latest, out } = self;
        let none_v = u64x8::splat(LOC_NONE);
        let (chunks, tail) = latest.as_chunks::<8>();
        let mut written = 0usize;
        for (c_idx, chunk) in chunks.iter().enumerate() {
            let mut mask = u64x8::from_array(*chunk).simd_ne(none_v).to_bitmask() as u32;
            let base = (c_idx * 8) as u32;
            while mask != 0 {
                let tz = mask.trailing_zeros();
                out[written] = base + tz;
                written += 1;
                mask &= mask - 1;
            }
        }
        let tail_base = (chunks.len() * 8) as u32;
        for (i, &v) in tail.iter().enumerate() {
            if v != LOC_NONE {
                out[written] = tail_base + i as u32;
                written += 1;
            }
        }
        written
    }
}

#[allow(clippy::too_many_arguments)]
fn fold_table_partition_direct(
    src: &RangeTable,
    dst: &mut RangeTable,
    part: usize,
    part_bits: u32,
    sym_start: usize,
    sym_end: usize,
    tier: Tier,
) -> KernelResult<()> {
    if let (RangeTable::Symbol(s), RangeTable::Symbol(d)) = (src, &mut *dst) {
        let end = sym_end.min(s.latest.len());
        if sym_start < end {
            let len = end - sym_start;
            let (src_ts, dst_ts) = if s.has_ts && d.has_ts {
                (Some(&s.ts[sym_start..end]), Some(&mut d.ts[..len]))
            } else {
                (None, None)
            };
            let added = dispatch(
                tier,
                FoldSymbolDirect {
                    src_latest: &s.latest[sym_start..end],
                    src_ts,
                    dst_latest: &mut d.latest[..len],
                    dst_ts,
                },
            );
            d.live_count += added;
            if d.track_touched && added > 0 {
                d.track_touched = false;
                d.touched.clear();
            }
        }
        return Ok(());
    }
    fold_table_partition(src, dst, part, part_bits, sym_start, sym_end, tier, Ok)
}

#[allow(clippy::too_many_arguments)]
fn fold_table_partition(
    src: &RangeTable,
    dst: &mut RangeTable,
    part: usize,
    part_bits: u32,
    sym_start: usize,
    sym_end: usize,
    tier: Tier,
    mut remap: impl FnMut(u64) -> KernelResult<u64>,
) -> KernelResult<()> {
    match (src, dst) {
        (RangeTable::Symbol(s), RangeTable::Symbol(d)) => {
            let end = sym_end.min(s.latest.len());
            let mut offsets = [0u32; 256];
            let mut base = sym_start;
            while base < end {
                let take = (end - base).min(offsets.len());
                let n = dispatch(
                    tier,
                    CollectPresentOffsets {
                        latest: &s.latest[base..base + take],
                        out: &mut offsets[..take],
                    },
                );
                for &rel in &offsets[..n] {
                    let c = base + rel as usize;
                    let v = s.latest[c];
                    let ts = if s.has_ts { s.ts[c] } else { NULL_TIME };
                    d.put(c - sym_start, remap(v)?, ts)?;
                }
                base += take;
            }
        }
        (RangeTable::U64(s), RangeTable::U64(d)) => {
            s.visit_partition_entries(part, part_bits, |e, ts| d.put(e.key, remap(e.val)?, ts))?;
        }
        (RangeTable::U128(s), RangeTable::U128(d)) => {
            s.visit_partition_entries(part, part_bits, |e, ts| {
                d.put(e.k0, e.k1, remap(e.val)?, ts)
            })?;
        }
        (RangeTable::Bytes(s), RangeTable::Bytes(d)) => {
            s.tab.visit_partition_entries(part, part_bits, |e, ts| {
                let key = &s.arena[e.off as usize..e.off as usize + e.len as usize];
                d.put(key, e.hash, remap(e.val)?, ts)
            })?;
        }
        (RangeTable::Empty, _) => {}
        _ => return Err(KernelError::invalid("mismatched carry table kinds")),
    }
    Ok(())
}

#[allow(clippy::too_many_arguments)]
fn fold_table_partition_with_kept(
    src: &RangeTable,
    src_kept: &KeptRows,
    dst: &mut RangeTable,
    dst_kept: &mut KeptRows,
    part: usize,
    part_bits: u32,
    sym_start: usize,
    sym_end: usize,
    owner_id: u32,
    tier: Tier,
    allocator: &QdbAllocator,
) -> KernelResult<()> {
    let mut rows = AcVec::new_in(allocator.clone());
    match src {
        RangeTable::Empty => return Ok(()),
        RangeTable::Symbol(s) => {
            let end = sym_end.min(s.latest.len());
            let mut offsets = [0u32; 256];
            let mut base = sym_start;
            while base < end {
                let take = (end - base).min(offsets.len());
                let n = dispatch(
                    tier,
                    CollectPresentOffsets {
                        latest: &s.latest[base..base + take],
                        out: &mut offsets[..take],
                    },
                );
                rows.reserve(n)?;
                for &rel in &offsets[..n] {
                    let v = s.latest[base + rel as usize];
                    rows.push(unpack_kept(v).1)?;
                }
                base += take;
            }
        }
        RangeTable::U64(s) => {
            s.visit_partition_entries(part, part_bits, |e, _| {
                rows.push(unpack_kept(e.val).1)?;
                Ok(())
            })?;
        }
        RangeTable::U128(s) => {
            s.visit_partition_entries(part, part_bits, |e, _| {
                rows.push(unpack_kept(e.val).1)?;
                Ok(())
            })?;
        }
        RangeTable::Bytes(s) => {
            s.tab.visit_partition_entries(part, part_bits, |e, _| {
                rows.push(unpack_kept(e.val).1)?;
                Ok(())
            })?;
        }
    }
    if rows.is_empty() {
        return Ok(());
    }
    dedup_sorted_u32(&mut rows);

    let dst_base = dst_kept.len() as u32;
    let mut addrs = AcVec::new_in(allocator.clone());
    let mut tmp_batch = RowBatch::new(allocator);
    let mut chunk_start = 0usize;
    while chunk_start < rows.len() {
        let take = (rows.len() - chunk_start).min(BATCH_ROWS);
        tmp_batch.clear();
        // SAFETY: `src_kept` holds all rows in `rows`.
        unsafe {
            src_kept.gather(
                rows[chunk_start..chunk_start + take].iter().copied(),
                &mut addrs,
                &mut tmp_batch,
            )?;
        }
        tmp_batch.end(take, None)?;
        // SAFETY: `tmp_batch` holds `take` rows matching `dst_kept`'s sequential layout.
        unsafe {
            dst_kept.push(tmp_batch.columns(), std::iter::repeat_n(0i64, take), &[])?;
        }
        chunk_start += take;
    }

    fold_table_partition(
        src,
        dst,
        part,
        part_bits,
        sym_start,
        sym_end,
        tier,
        |old_val| {
            let idx = find_row(&rows, unpack_kept(old_val).1)?;
            Ok(pack_kept(owner_id, dst_base + idx))
        },
    )
}

fn compact_carry_part_kept(
    tab: &mut RangeTable,
    kept: &mut KeptRows,
    owner_id: u32,
) -> KernelResult<()> {
    let needed = tab.live_count();
    let total = kept.len();
    kept.forget(total, needed, |visit| tab.visit_kept_rows(owner_id, visit))?;
    Ok(())
}

// ---- Key Reading & Serialization ----

#[inline(always)]
fn is_u64_null(ty: SqlType, val: u64) -> bool {
    match ty.tag() {
        tag::CHAR => val as u16 == 0,
        tag::INT => val as i32 == i32::MIN,
        tag::SYMBOL => val as u32 == NULL_SYMBOL_CODE,
        tag::LONG | tag::DATE | tag::TIMESTAMP => val as i64 == i64::MIN,
        tag::IPV4 => val as u32 == 0,
        tag::GEOBYTE => val as i8 == -1,
        tag::GEOSHORT => val as i16 == -1,
        tag::GEOINT => val as i32 == -1,
        tag::GEOLONG => val as i64 == -1,
        _ => false,
    }
}

/// Reads a key column with `reader`, allowing `TIMESTAMP_MICRO`/`TIMESTAMP_NANO` pairs to be
/// loaded via the same 8-byte layout while returning the original column `SqlType`.
#[inline(always)]
unsafe fn read_key_col(
    reader: &mut ColumnReader,
    desc: &ColumnDesc,
    col: u32,
    rows: usize,
    tier: Tier,
) -> KernelResult<SqlType> {
    let src_ty = SqlType::of(desc.ty);
    if reader.ty().is_timestamp() && src_ty.is_timestamp() && src_ty != reader.ty() {
        let mut local = *desc;
        local.ty = reader.ty().code();
        unsafe { reader.read(&local, col, rows, tier)? };
    } else {
        unsafe { reader.read(desc, col, rows, tier)? };
    }
    Ok(src_ty)
}

/// Reads a single fixed-width non-SYMBOL key from a dense column descriptor without allocation.
#[inline(always)]
fn dense_u64_slice(
    desc: &ColumnDesc,
    ty: SqlType,
    rows: usize,
) -> Option<(*const u8, usize, usize)> {
    let width = ty.vector_width()?;
    if desc.layout != layout::FIXED
        || desc.ty != ty.code()
        || desc.error_count != 0
        || desc.index != 0
        || desc.identity_step != 1
        || desc.identity_start < 0
        || desc.data == 0
    {
        return None;
    }
    let start_bytes = (desc.identity_start as u64).checked_mul(width as u64)?;
    let need_bytes = (rows as u64).checked_mul(width as u64)?;
    let total = start_bytes.checked_add(need_bytes)?;
    if total > desc.data_size || total > isize::MAX as u64 {
        return None;
    }
    let ptr = unsafe { (desc.data as *const u8).add(start_bytes as usize) };
    if !(ptr as usize).is_multiple_of(width.min(align_of::<u64>())) {
        return None;
    }
    Some((ptr, width, width))
}

#[inline(always)]
unsafe fn read_u64_at(ptr: *const u8, ty: SqlType) -> u64 {
    match ty.tag() {
        tag::BOOLEAN | tag::BYTE | tag::GEOBYTE => unsafe { *ptr as i8 as i64 as u64 },
        tag::SHORT | tag::GEOSHORT => unsafe { *(ptr as *const i16) as i64 as u64 },
        tag::CHAR => unsafe { *(ptr as *const u16) as u64 },
        tag::INT | tag::GEOINT => unsafe { *(ptr as *const i32) as i64 as u64 },
        tag::IPV4 | tag::SYMBOL => unsafe { *(ptr as *const u32) as u64 },
        tag::LONG | tag::DATE | tag::TIMESTAMP | tag::GEOLONG => unsafe { *(ptr as *const u64) },
        _ => 0,
    }
}

/// Converts a timestamp column value from `src_ty` into `target_ty` (exact; returns `None` if
/// converting nano -> micro with a non-zero sub-microsecond remainder).
#[inline(always)]
fn convert_timestamp_key(val: i64, src_ty: SqlType, target_ty: SqlType) -> Option<i64> {
    if src_ty == target_ty || val == NULL_TIME {
        return Some(val);
    }
    if src_ty == SqlType::TIMESTAMP_MICRO && target_ty == SqlType::TIMESTAMP_NANO {
        val.checked_mul(1_000).filter(|&v| v != NULL_TIME)
    } else if src_ty == SqlType::TIMESTAMP_NANO && target_ty == SqlType::TIMESTAMP_MICRO {
        if val.rem_euclid(1_000) == 0 {
            Some(val.div_euclid(1_000))
        } else {
            None
        }
    } else {
        None
    }
}

/// Reads and normalizes one fixed/SYMBOL key part from a `SpliceStore` row, applying
/// `TIMESTAMP`/`TIMESTAMP_NS` conversion when `src_ty != target_ty`.
#[inline(always)]
unsafe fn read_store_part(
    ptr: *const u8,
    src_ty: SqlType,
    target_ty: SqlType,
    is_null_equal: bool,
    sym_count: u32,
) -> Option<u64> {
    if target_ty == SqlType::SYMBOL {
        let c = unsafe { *(ptr as *const u32) };
        return if c < sym_count {
            Some(c as u64)
        } else if is_null_equal && c == NULL_SYMBOL_CODE {
            Some(sym_count as u64)
        } else {
            None
        };
    }
    let raw = unsafe { read_u64_at(ptr, src_ty) };
    if target_ty.tag() == tag::TIMESTAMP {
        let ts = raw as i64;
        if ts == NULL_TIME {
            return is_null_equal.then_some(NULL_TIME as u64);
        }
        return convert_timestamp_key(ts, src_ty, target_ty).map(|c| c as u64);
    }
    if !is_null_equal && is_u64_null(target_ty, raw) {
        None
    } else {
        Some(raw)
    }
}

/// Serializes one column's value at `row` into `out`, returning `false` when the key is invalid
/// (non-matching NULL, unmapped SYMBOL, or sub-microsecond mismatch).
unsafe fn append_column_key_bytes(
    reader: &ColumnReader,
    row: usize,
    part: KeyPart,
    src_ty: SqlType,
    translated_sym: Option<&[u32]>,
    sym_count: Option<u32>,
    out: &mut AcVec<u8>,
) -> KernelResult<bool> {
    let vec = reader.vector();
    macro_rules! push_null {
        () => {{
            if !part.is_null_equal {
                return Ok(false);
            }
            out.push(0)?;
            return Ok(true);
        }};
    }
    match part.ty.tag() {
        tag::SYMBOL => {
            let code = translated_sym
                .map_or_else(|| vec.values::<u32>().map(|v| v[row]), |tr| Ok(tr[row]))?;
            if code == NULL_SYMBOL_CODE {
                push_null!();
            }
            if let Some(limit) = sym_count {
                if code >= limit {
                    return Ok(false);
                }
                out.push(1)?;
                out.extend_from_slice(&code.to_le_bytes())?;
                return Ok(true);
            }
            let Some(dict) = vec.symbols() else {
                return Ok(false);
            };
            let view = unsafe { dict.text(code as i32) }?;
            if view.is_null() {
                push_null!();
            }
            let bytes = unsafe { view.bytes(SqlType::STRING) };
            out.push(1)?;
            out.extend_from_slice(&(bytes.len() as u32).to_le_bytes())?;
            out.extend_from_slice(bytes)?;
            Ok(true)
        }
        tag::VARCHAR | tag::STRING | tag::BINARY => {
            let view = vec.values::<View>()?[row];
            if view.is_null() {
                push_null!();
            }
            let bytes = unsafe { view.bytes(part.ty) };
            out.push(1)?;
            out.extend_from_slice(&(bytes.len() as u32).to_le_bytes())?;
            out.extend_from_slice(bytes)?;
            Ok(true)
        }
        tag::FLOAT => {
            let v = vec.values::<f32>()?[row];
            if v.is_nan() {
                push_null!();
            }
            let canon = if v == 0.0 {
                0.0f32.to_bits()
            } else {
                v.to_bits()
            };
            out.push(1)?;
            out.extend_from_slice(&canon.to_le_bytes())?;
            Ok(true)
        }
        tag::DOUBLE => {
            let v = vec.values::<f64>()?[row];
            if v.is_nan() {
                push_null!();
            }
            let canon = if v == 0.0 {
                0.0f64.to_bits()
            } else {
                v.to_bits()
            };
            out.push(1)?;
            out.extend_from_slice(&canon.to_le_bytes())?;
            Ok(true)
        }
        tag::UUID | tag::LONG128 | tag::INTERVAL => {
            let v = vec.values::<[u64; 2]>()?[row];
            if v == [i64::MIN as u64; 2] {
                push_null!();
            }
            out.push(1)?;
            out.extend_from_slice(&v[0].to_le_bytes())?;
            out.extend_from_slice(&v[1].to_le_bytes())?;
            Ok(true)
        }
        tag::LONG256 => {
            let v = vec.values::<[u64; 4]>()?[row];
            if v == [i64::MIN as u64; 4] {
                push_null!();
            }
            out.push(1)?;
            for w in v {
                out.extend_from_slice(&w.to_le_bytes())?;
            }
            Ok(true)
        }
        tag::DECIMAL8 => {
            let v = vec.values::<i8>()?[row];
            if v == i8::MIN {
                push_null!();
            }
            out.push(1)?;
            out.push(v as u8)?;
            Ok(true)
        }
        tag::DECIMAL16 => {
            let v = vec.values::<i16>()?[row];
            if v == i16::MIN {
                push_null!();
            }
            out.push(1)?;
            out.extend_from_slice(&v.to_le_bytes())?;
            Ok(true)
        }
        tag::DECIMAL32 => {
            let v = vec.values::<i32>()?[row];
            if v == i32::MIN {
                push_null!();
            }
            out.push(1)?;
            out.extend_from_slice(&v.to_le_bytes())?;
            Ok(true)
        }
        tag::DECIMAL64 => {
            let v = vec.values::<i64>()?[row];
            if v == i64::MIN {
                push_null!();
            }
            out.push(1)?;
            out.extend_from_slice(&v.to_le_bytes())?;
            Ok(true)
        }
        tag::DECIMAL128 => {
            let v = vec.values::<[u64; 2]>()?[row];
            if v == [i64::MIN as u64, 0] {
                push_null!();
            }
            out.push(1)?;
            out.extend_from_slice(&v[0].to_le_bytes())?;
            out.extend_from_slice(&v[1].to_le_bytes())?;
            Ok(true)
        }
        tag::DECIMAL256 => {
            let v = vec.values::<[u64; 4]>()?[row];
            if v == [i64::MIN as u64, 0, 0, 0] {
                push_null!();
            }
            out.push(1)?;
            for w in v {
                out.extend_from_slice(&w.to_le_bytes())?;
            }
            Ok(true)
        }
        tag::TIMESTAMP => {
            let raw = vec.values::<i64>()?[row];
            if raw == NULL_TIME {
                push_null!();
            }
            let Some(conv) = convert_timestamp_key(raw, src_ty, part.ty) else {
                return Ok(false);
            };
            out.push(1)?;
            out.extend_from_slice(&conv.to_le_bytes())?;
            Ok(true)
        }
        _ => {
            let v = match part.ty.tag() {
                tag::BOOLEAN | tag::BYTE | tag::GEOBYTE => vec.values::<i8>()?[row] as i64 as u64,
                tag::SHORT | tag::GEOSHORT => vec.values::<i16>()?[row] as i64 as u64,
                tag::CHAR => vec.values::<u16>()?[row] as u64,
                tag::INT | tag::GEOINT => vec.values::<i32>()?[row] as i64 as u64,
                tag::IPV4 => vec.values::<u32>()?[row] as u64,
                tag::LONG | tag::DATE | tag::GEOLONG => vec.values::<u64>()?[row],
                _ => {
                    return Err(KernelError::invalid(format!(
                        "unsupported ASOF range key type {}",
                        part.ty
                    )));
                }
            };
            if is_u64_null(part.ty, v) {
                push_null!();
            }
            out.push(1)?;
            out.extend_from_slice(&v.to_le_bytes())?;
            Ok(true)
        }
    }
}

// ---- RangeDriver ----

#[derive(Copy, Clone, Debug, PartialEq, Eq)]
enum RightCursorState {
    Seeking,
    Sweeping,
    Done,
}

#[derive(Copy, Clone, Debug, PartialEq, Eq)]
enum Phase1State {
    Idle,
    Resolving,
    PrefixSeeking,
    PrefixScanning,
    Emitting,
    Done,
}

/// Per-driver state for time-range-partitioned keyed ASOF/LT join.
pub struct RangeDriver {
    bounds: Bounds,
    check: Option<Box<RowCheck, QdbAllocator>>,
    key_readers: AcVec<ColumnReader>,
    sym_translations: AcVec<Translation>,
    tier: Tier,

    // Active Phase 0 range metadata
    slot_idx: usize,
    right_from_excl: i64,
    right_to_incl: i64,
    is_last_range: bool,
    is_ordered: bool,
    has_prefix: bool,
    has_tolerance: bool,
    key_mode: KeyMode,
    right_state: RightCursorState,
    cur_frame: usize,
    cur_row: usize,
    /// For `SpliceStore` right: current `(chunk_idx, local_row)` and exclusive end.
    store_chunk: usize,
    store_row: usize,
    store_end_chunk: usize,
    store_end_row: usize,
    store_batch: RowBatch,

    // Open right `Table` frame
    frame: Frame,
    wanted_frame: usize,
    /// Row index in `slot.buf_right` where the currently open frame started (for ordered snapshot).
    buf_frame_start: usize,

    // Current Phase 0 left batch state
    left_cols: AcVec<ColumnDesc>,
    left_rows: usize,
    left_pos: usize,
    left_failure: Option<CellError>,
    right_errors: CellErrors,
    through: AcVec<i64>,
    after: AcVec<i64>,
    l_u64: AcVec<u64>,
    l_u128: AcVec<(u64, u64)>,
    l_bytes: AcVec<u8>,
    l_bytes_meta: AcVec<BytesKeyRef>,
    l_valid: AcVec<u8>,
    r_u64: AcVec<u64>,
    r_u128: AcVec<(u64, u64)>,
    r_valid: AcVec<u8>,
    r_valid_saved: AcVec<u8>,
    key_scratch: AcVec<u8>,

    // Per-batch streaming & snapshot scratch
    batch_kept: KeptRows,
    emit_left_rows: AcVec<u32>,
    emit_right_locs: AcVec<u64>,
    open_left_rows: AcVec<u32>,
    store_locs_scratch: AcVec<u64>,
    direct_frame_rows: AcVec<u32>,
    snap_rows: AcVec<u32>,
    snap_bitset: AcVec<u64>,
    snap_places: AcVec<u32>,
    snap_remap: AcVec<u32>,
    snap_selected: Option<Box<RowBatch, QdbAllocator>>,
    addresses: AcVec<u64>,
    others: Others,

    // Phase 1 resolution & emission state (or parallel carry-fold task when `p1_fold_part.is_some()`)
    p1_fold_part: Option<usize>,
    p1_state: Phase1State,
    p1_emit_pos: usize,
    p1_resolved: AcVec<u64>,
    p1_active: AcVec<u32>,
    prefix_kept: KeptRows,
    prefix_tab: RangeTable,
    prefix_remaining: usize,
    prefix_min_after: i64,
    prefix_frame: usize,
    prefix_row_end: usize,

    rows_read: u64,
    allocator: QdbAllocator,
}

impl Renew for RangeDriver {
    fn renew(&mut self, excess: &mut Excess) {
        self.frame.close();
        self.right_state = RightCursorState::Done;
        self.p1_fold_part = None;
        self.p1_state = Phase1State::Idle;
        self.rows_read = 0;
        self.left_rows = 0;
        self.left_pos = 0;
        self.left_failure = None;
        let Self {
            bounds,
            check,
            key_readers,
            sym_translations,
            store_batch,
            frame,
            left_cols,
            right_errors,
            through,
            after,
            l_u64,
            l_u128,
            l_bytes,
            l_bytes_meta,
            l_valid,
            r_u64,
            r_u128,
            r_valid,
            r_valid_saved,
            key_scratch,
            batch_kept,
            emit_left_rows,
            emit_right_locs,
            open_left_rows,
            store_locs_scratch,
            direct_frame_rows,
            snap_rows,
            snap_bitset,
            snap_places,
            snap_remap,
            snap_selected,
            addresses,
            others,
            p1_resolved,
            p1_active,
            prefix_kept,
            prefix_tab,
            ..
        } = self;
        others.clear();
        renew_all(
            &mut [
                bounds,
                check,
                store_batch,
                frame,
                left_cols,
                right_errors,
                through,
                after,
                l_u64,
                l_u128,
                l_bytes,
                l_bytes_meta,
                l_valid,
                r_u64,
                r_u128,
                r_valid,
                r_valid_saved,
                key_scratch,
                batch_kept,
                emit_left_rows,
                emit_right_locs,
                open_left_rows,
                store_locs_scratch,
                direct_frame_rows,
                snap_rows,
                snap_bitset,
                snap_places,
                snap_remap,
                snap_selected,
                addresses,
                p1_resolved,
                p1_active,
                prefix_kept,
                prefix_tab,
            ],
            excess,
        );
        for kr in key_readers.iter_mut() {
            kr.renew(excess);
        }
        for tr in sym_translations.iter_mut() {
            tr.renew(excess);
        }
    }
}

impl RangeDriver {
    pub fn new(join: &RangeJoin, allocator: &QdbAllocator) -> KernelResult<Self> {
        let spec = join.spec();
        let parts = spec.keys().parts();
        let mut key_readers = AcVec::with_capacity_in(parts.len(), allocator.clone())?;
        let mut sym_translations = AcVec::with_capacity_in(parts.len(), allocator.clone())?;
        for part in parts {
            key_readers.push(ColumnReader::new(part.ty, allocator)?)?;
            sym_translations.push(Translation::new(allocator))?;
        }
        let check = spec
            .check()
            .or(join.asof().check)
            .map(|col| {
                let rc = RowCheck::new(col, allocator)?;
                Ok::<_, KernelError>(Box::try_new_in(rc, allocator.clone())?)
            })
            .transpose()?;
        Ok(Self {
            bounds: Bounds::new(join.asof(), spec.time_type(), allocator)?,
            check,
            key_readers,
            sym_translations,
            tier: Tier::detect(),
            slot_idx: 0,
            right_from_excl: NULL_TIME,
            right_to_incl: i64::MAX,
            is_last_range: false,
            is_ordered: false,
            has_prefix: false,
            has_tolerance: join.asof().tolerance.is_some(),
            key_mode: KeyMode::Bytes,
            right_state: RightCursorState::Done,
            cur_frame: 0,
            cur_row: 0,
            store_chunk: 0,
            store_row: 0,
            store_end_chunk: 0,
            store_end_row: 0,
            store_batch: RowBatch::new(allocator),
            frame: Frame::new(allocator),
            wanted_frame: 0,
            buf_frame_start: 0,
            left_cols: AcVec::new_in(allocator.clone()),
            left_rows: 0,
            left_pos: 0,
            left_failure: None,
            right_errors: CellErrors::new(allocator.clone()),
            through: AcVec::new_in(allocator.clone()),
            after: AcVec::new_in(allocator.clone()),
            l_u64: AcVec::new_in(allocator.clone()),
            l_u128: AcVec::new_in(allocator.clone()),
            l_bytes: AcVec::new_in(allocator.clone()),
            l_bytes_meta: AcVec::new_in(allocator.clone()),
            l_valid: AcVec::new_in(allocator.clone()),
            r_u64: AcVec::new_in(allocator.clone()),
            r_u128: AcVec::new_in(allocator.clone()),
            r_valid: AcVec::new_in(allocator.clone()),
            r_valid_saved: AcVec::new_in(allocator.clone()),
            key_scratch: AcVec::new_in(allocator.clone()),
            batch_kept: KeptRows::new(spec.output(), &[], allocator)?,
            emit_left_rows: AcVec::new_in(allocator.clone()),
            emit_right_locs: AcVec::new_in(allocator.clone()),
            open_left_rows: AcVec::new_in(allocator.clone()),
            store_locs_scratch: AcVec::new_in(allocator.clone()),
            direct_frame_rows: AcVec::new_in(allocator.clone()),
            snap_rows: AcVec::new_in(allocator.clone()),
            snap_bitset: AcVec::new_in(allocator.clone()),
            snap_places: AcVec::new_in(allocator.clone()),
            snap_remap: AcVec::new_in(allocator.clone()),
            snap_selected: None,
            addresses: AcVec::new_in(allocator.clone()),
            others: Others::new(allocator),
            p1_fold_part: None,
            p1_state: Phase1State::Idle,
            p1_emit_pos: 0,
            p1_resolved: AcVec::new_in(allocator.clone()),
            p1_active: AcVec::new_in(allocator.clone()),
            prefix_kept: KeptRows::new(spec.output(), &[], allocator)?,
            prefix_tab: RangeTable::Empty,
            prefix_remaining: 0,
            prefix_min_after: NULL_TIME,
            prefix_frame: 0,
            prefix_row_end: 0,
            rows_read: 0,
            allocator: allocator.clone(),
        })
    }

    #[inline(always)]
    fn is_streaming_phase0(&self, join: &RangeJoin) -> bool {
        !self.is_ordered || (join.round_base == 0 && self.slot_idx == 0 && !self.has_prefix)
    }

    pub fn wanted_frame(&self) -> usize {
        self.wanted_frame
    }

    pub fn rows_read(&self) -> u64 {
        self.rows_read
    }

    pub fn close_frame(&mut self) {
        self.frame.close();
    }

    /// Snapshots any live raw frame indices in `slot.tab` / `slot.buf_right` into `slot.kept` and
    /// closes `self.frame`. Called before `FrameReader.exitStep()` whenever memory-limit frame
    /// eviction could release `self.frame` between calls.
    ///
    /// # Safety
    /// Open frame (if any) is currently readable and `slots[self.slot_idx]` is exclusively owned
    /// by this driver in Phase 0.
    pub unsafe fn flush_open_frame(&mut self, join: &RangeJoin) -> KernelResult<()> {
        if self.frame.number().is_none() || self.slot_idx >= join.round_width {
            self.frame.close();
            return Ok(());
        }
        // SAFETY: `state` atomic lives inside the slot; only snapshot if we still hold `SLOT_WRITING`.
        let st = unsafe {
            (*join.slots[self.slot_idx].get())
                .state
                .load(Ordering::Acquire)
        };
        if st == SLOT_WRITING {
            let is_streaming = self.is_streaming_phase0(join);
            let slot = unsafe { &mut *join.slots[self.slot_idx].get() };
            unsafe {
                self.snapshot_open_frame(join, slot, is_streaming, false)?;
            }
        }
        self.frame.close();
        Ok(())
    }

    /// Opens the frame requested by [`STEP_NEED_FRAME`].
    ///
    /// # Safety
    /// As for [`Frame::open`].
    pub unsafe fn open_frame(
        &mut self,
        join: &RangeJoin,
        table: &Table,
        frame: FrameRows,
    ) -> KernelResult<()> {
        let time_col = join.spec().time().0;
        // SAFETY: forwarded to caller.
        unsafe { self.frame.open(table, self.wanted_frame, time_col, frame) }
    }

    /// Begins Phase 0 for `slot` (`0..join.round_width`).
    #[allow(clippy::too_many_arguments)]
    pub fn begin_phase0(
        &mut self,
        join: &RangeJoin,
        table: Option<&Table>,
        store: Option<&SpliceStore>,
        slot_idx: usize,
        right_from_excl: i64,
        right_to_incl: i64,
        is_first_no_prefix: bool,
        is_last_range: bool,
    ) -> KernelResult<()> {
        if slot_idx >= join.round_width {
            return Err(KernelError::invalid("range slot out of bounds"));
        }
        // SAFETY: `state` atomic lives inside the slot; only we mutate after CAS succeeds.
        let state_ref = unsafe { &(*join.slots[slot_idx].get()).state };
        if state_ref
            .compare_exchange(SLOT_IDLE, SLOT_WRITING, Ordering::AcqRel, Ordering::Acquire)
            .is_err()
        {
            return Err(KernelError::invalid("range slot already claimed"));
        }
        self.slot_idx = slot_idx;
        self.right_from_excl = right_from_excl;
        self.right_to_incl = right_to_incl;
        self.is_last_range = is_last_range;
        self.is_ordered = join.is_ordered;
        self.has_prefix = join.has_prefix;
        self.has_tolerance = join.asof.tolerance.is_some();
        self.key_mode = join.key_mode;
        self.frame.close();
        self.buf_frame_start = 0;
        self.left_rows = 0;
        self.left_pos = 0;
        self.left_failure = None;
        self.right_errors.clear();
        self.batch_kept.renew(&mut Excess::new(0));
        self.others = Others::new(&self.allocator);
        self.emit_left_rows.clear();
        self.emit_right_locs.clear();
        self.open_left_rows.clear();

        let is_streaming_range0 =
            self.is_ordered && join.round_base == 0 && slot_idx == 0 && !self.has_prefix;
        // SAFETY: we hold exclusive `SLOT_WRITING` ownership of `slots[slot_idx]`.
        let slot = unsafe { &mut *join.slots[slot_idx].get() };
        slot.reset_for_phase0(
            self.key_mode,
            self.has_tolerance,
            is_streaming_range0,
            &join.allocator,
        )?;

        if let Some(store) = store {
            if !store.is_finalized() {
                return Err(KernelError::invalid("splice store is not finalized"));
            }
            if store.chunk_count() == 0 || (!is_first_no_prefix && right_from_excl >= right_to_incl)
            {
                self.right_state = RightCursorState::Done;
            } else {
                let (sc, sr) = if is_first_no_prefix {
                    if store.has_time_error_through(NULL_TIME) {
                        let last = store.chunk_count() - 1;
                        (last, store.chunk_rows(last).len().saturating_sub(1))
                    } else {
                        store.upper_bound_pub(NULL_TIME)
                    }
                } else {
                    store.upper_bound_pub(right_from_excl)
                };
                let (ec, er) = store.upper_bound_pub(right_to_incl);
                if (sc, sr) >= (ec, er) {
                    self.right_state = RightCursorState::Done;
                } else {
                    self.store_chunk = sc;
                    self.store_row = sr;
                    self.store_end_chunk = ec;
                    self.store_end_row = er;
                    self.right_state = RightCursorState::Sweeping;
                }
            }
        } else if let Some(table) = table {
            if table.frames() == 0 || (!is_first_no_prefix && right_from_excl >= right_to_incl) {
                self.right_state = RightCursorState::Done;
            } else if is_first_no_prefix {
                self.cur_frame = 0;
                self.cur_row = 0;
                self.right_state = RightCursorState::Sweeping;
            } else {
                self.right_state = RightCursorState::Seeking;
            }
        } else {
            return Err(KernelError::invalid("missing right table and splice store"));
        }
        Ok(())
    }

    /// Begins a new left batch in Phase 0: computes ASOF/LT bounds, checks, and decodes left keys.
    ///
    /// # Safety
    /// `columns` holds valid descriptions of `rows` rows that remain readable until `step_batch`
    /// completes this batch.
    pub unsafe fn begin_batch(
        &mut self,
        join: &RangeJoin,
        table: Option<&Table>,
        columns: &[ColumnDesc],
        rows: usize,
    ) -> KernelResult<()> {
        self.left_cols.clear();
        self.left_cols.extend_from_slice(columns)?;
        self.left_rows = rows;
        self.left_pos = 0;
        self.left_failure = None;
        self.right_errors.clear();
        self.emit_left_rows.clear();
        self.emit_right_locs.clear();
        self.open_left_rows.clear();
        self.batch_kept.clear()?;
        if rows == 0 {
            return Ok(());
        }
        // In ordered buffered Phase 0, once an earlier batch recorded a row error we must never
        // append post-error rows or overwrite `slot.left_failure`.
        if !self.is_streaming_phase0(join) {
            let slot = unsafe { &*join.slots[self.slot_idx].get() };
            if slot.left_failure.is_some() {
                self.left_rows = 0;
                return Ok(());
            }
        }
        // 1. Compute bounds (`through` & optional `after`).
        let mut failure = unsafe {
            self.bounds
                .read(columns, rows, &mut self.through, &mut self.after)?
        };
        // 2. Optional row check column.
        if let Some(check) = &mut self.check {
            let check_err = unsafe { check.read(columns, rows)? };
            failure = first_error(failure, check_err.as_slice());
        }
        // 3. Decode left keys up to the first failing row.
        let valid_rows = failure.map_or(rows, |e| e.row as usize);
        let key_err = unsafe { self.decode_left_keys(join, table, columns, valid_rows) }?;
        failure = first_error(failure, key_err.as_slice());
        if let Some(err) = failure {
            self.left_rows = err.row as usize;
            self.left_failure = Some(err);
        }
        if let Some(check) = &self.check {
            let checks = check.values()?;
            for (v, &c) in self.l_valid[..self.left_rows].iter_mut().zip(checks) {
                if c != 1 {
                    *v = 0;
                }
            }
        }
        Ok(())
    }

    /// Advances the current left batch in Phase 0.
    ///
    /// # Safety
    /// Open frame (if any) and left batch columns are readable.
    pub unsafe fn step_batch(
        &mut self,
        join: &RangeJoin,
        table: Option<&Table>,
        store: Option<&SpliceStore>,
        batch: &mut RowBatch,
    ) -> KernelResult<i64> {
        let is_streaming = self.is_streaming_phase0(join);
        // SAFETY: we exclusively own `slots[self.slot_idx]` in Phase 0.
        let slot = unsafe { &mut *join.slots[self.slot_idx].get() };

        // Ordered buffered mode: never append rows or overwrite `slot.left_failure` after an error.
        if !is_streaming && slot.left_failure.is_some() {
            self.left_rows = 0;
            self.left_pos = 0;
            self.left_failure = None;
            return Ok(STEP_DONE);
        }

        if self.left_rows == 0 {
            if let Some(err) = self.left_failure.take() {
                if is_streaming {
                    emit_empty_error(batch, join.spec.output(), &err)?;
                    return Ok(STEP_HAS_DIRECT_OUTPUT);
                } else if slot.left_failure.is_none() {
                    slot.left_failure = Some(err);
                }
            }
            return Ok(STEP_DONE);
        }

        while self.left_pos < self.left_rows {
            let cur_th = self.through[self.left_pos];
            if cur_th == NULL_TIME || self.l_valid[self.left_pos] == 0 {
                self.record_resolved_row(slot, is_streaming, self.left_pos, LOC_NONE)?;
                self.left_pos += 1;
                continue;
            }
            slot.had_non_null_left = true;
            if let Some(store) = store {
                unsafe {
                    self.process_batch_store(join, store, slot, is_streaming)?;
                }
                break;
            }
            let table = table.ok_or_else(|| KernelError::invalid("missing right table"))?;
            match self.right_state {
                RightCursorState::Seeking => {
                    if let Some(need) = self.step_seek_table(table)? {
                        self.wanted_frame = need;
                        return Ok(STEP_NEED_FRAME);
                    }
                    continue;
                }
                RightCursorState::Done => {
                    self.process_remaining_without_right(join, slot, is_streaming)?;
                    break;
                }
                RightCursorState::Sweeping => {
                    while self.cur_frame < table.frames() && table.is_empty(self.cur_frame) {
                        self.cur_frame += 1;
                        self.cur_row = 0;
                    }
                    if self.cur_frame >= table.frames() {
                        self.right_state = RightCursorState::Done;
                        continue;
                    }
                    let frame_first = table.time_before(self.cur_frame);
                    if frame_first > cur_th {
                        self.process_rows_before_time(join, slot, is_streaming, frame_first)?;
                        continue;
                    }
                    if self.frame.number() != Some(self.cur_frame) {
                        if self.frame.number().is_some() {
                            unsafe {
                                self.snapshot_open_frame(join, slot, is_streaming, true)?;
                            }
                            self.frame.close();
                        }
                        self.wanted_frame = self.cur_frame;
                        return Ok(STEP_NEED_FRAME);
                    }
                    let frame_rows = self.frame.row_count();
                    if self.cur_row >= frame_rows {
                        unsafe {
                            self.snapshot_open_frame(join, slot, is_streaming, true)?;
                        }
                        self.frame.close();
                        self.cur_frame += 1;
                        self.cur_row = 0;
                        continue;
                    }
                    unsafe {
                        self.process_batch_in_open_frame(join, table, slot, is_streaming)?;
                    }
                }
            }
        }

        if is_streaming {
            self.flush_streaming_open_left(slot)?;
            let err = self.left_failure.take();
            let emitted = self.emit_left_rows.len();
            if emitted == 0 && err.is_none() {
                return Ok(STEP_DONE);
            }
            if emitted == 0 {
                if let Some(err) = err {
                    emit_empty_error(batch, join.spec.output(), &err)?;
                    return Ok(STEP_HAS_DIRECT_OUTPUT);
                }
                return Ok(STEP_DONE);
            }
            if emitted == self.left_rows {
                unsafe {
                    self.gather_right_output(join, store, slot, batch, false)?;
                }
                batch.end(emitted, err.as_ref())?;
                return Ok(STEP_HAS_DIRECT_OUTPUT);
            }
            unsafe {
                self.gather_partial_streaming_output(join, store, slot, batch, err.as_ref())?;
            }
            return Ok(STEP_HAS_PARTIAL_OUTPUT);
        }

        if slot.left_failure.is_none() {
            if self.left_rows > 0 {
                let times = self.through.iter().take(self.left_rows).copied();
                unsafe {
                    slot.open_left.push(&self.left_cols, times, &[])?;
                }
            }
            if let Some(err) = self.left_failure.take() {
                slot.left_failure = Some(err);
            }
        } else {
            self.left_failure = None;
        }
        Ok(STEP_DONE)
    }

    /// Finishes Phase 0: sweeps remaining right rows up to `right_to_incl` (for non-last ranges),
    /// snapshots surviving frame rows into `slot.kept`, closes the frame, and publishes the slot.
    ///
    /// # Safety
    /// Open frame (if any) is readable.
    pub unsafe fn finish_phase0(
        &mut self,
        join: &RangeJoin,
        table: Option<&Table>,
        store: Option<&SpliceStore>,
    ) -> KernelResult<i64> {
        let is_streaming = self.is_streaming_phase0(join);
        // SAFETY: we exclusively own `slots[self.slot_idx]` until we store `SLOT_PUBLISHED`.
        let slot = unsafe { &mut *join.slots[self.slot_idx].get() };

        if !self.is_last_range && self.right_state != RightCursorState::Done {
            if let Some(store) = store {
                if let Some(err) =
                    unsafe { self.sweep_store_until(join, store, slot, self.right_to_incl)? }
                {
                    if slot.right_failure.is_none() {
                        // SAFETY: `err.data` is owned by `store` or `self.key_readers` during copy.
                        let owned = unsafe { own_cell_error(&mut slot.right_errors, err)? };
                        slot.right_failure = Some(owned);
                    }
                }
                self.right_state = RightCursorState::Done;
            } else if let Some(table) = table {
                loop {
                    match self.right_state {
                        RightCursorState::Seeking => {
                            if let Some(need) = self.step_seek_table(table)? {
                                self.wanted_frame = need;
                                return Ok(STEP_NEED_FRAME);
                            }
                        }
                        RightCursorState::Done => break,
                        RightCursorState::Sweeping => {
                            while self.cur_frame < table.frames() && table.is_empty(self.cur_frame)
                            {
                                self.cur_frame += 1;
                                self.cur_row = 0;
                            }
                            if self.cur_frame >= table.frames()
                                || table.time_before(self.cur_frame) > self.right_to_incl
                            {
                                self.right_state = RightCursorState::Done;
                                break;
                            }
                            if self.frame.number() != Some(self.cur_frame) {
                                if self.frame.number().is_some() {
                                    unsafe {
                                        self.snapshot_open_frame(join, slot, is_streaming, false)?;
                                    }
                                    self.frame.close();
                                }
                                self.wanted_frame = self.cur_frame;
                                return Ok(STEP_NEED_FRAME);
                            }
                            let finished = unsafe {
                                self.sweep_open_frame_until(join, table, slot, self.right_to_incl)?
                            };
                            if finished {
                                unsafe {
                                    self.snapshot_open_frame(join, slot, is_streaming, false)?;
                                }
                                self.frame.close();
                                self.cur_frame += 1;
                                self.cur_row = 0;
                            } else {
                                self.right_state = RightCursorState::Done;
                                break;
                            }
                        }
                    }
                }
            }
        }

        if self.frame.number().is_some() {
            if !self.is_last_range || !is_streaming {
                unsafe {
                    self.snapshot_open_frame(join, slot, is_streaming, false)?;
                }
            }
            self.frame.close();
        }
        self.batch_kept.clear()?;
        slot.state.store(SLOT_PUBLISHED, Ordering::Release);
        Ok(STEP_DONE)
    }

    // ---- Phase 1 (Lock-free resolution & emission) ----

    /// Begins Phase 1 for `slot_idx` (`0..join.round_width`), or a parallel carry-fold task when
    /// `slot_idx >= FOLD_TASK_BASE` (`part = slot_idx - FOLD_TASK_BASE < join.part_count`).
    pub fn begin_phase1(&mut self, join: &RangeJoin, slot_idx: usize) -> KernelResult<()> {
        if slot_idx >= FOLD_TASK_BASE {
            let part = slot_idx - FOLD_TASK_BASE;
            if part >= join.part_count {
                return Err(KernelError::invalid("carry fold partition out of bounds"));
            }
            for s in 0..join.round_width {
                let st = unsafe { (*join.slots[s].get()).state.load(Ordering::Acquire) };
                if st != SLOT_PUBLISHED {
                    return Err(KernelError::invalid(
                        "carry fold started before phase 0 published",
                    ));
                }
            }
            self.p1_fold_part = Some(part);
            self.p1_state = Phase1State::Resolving;
            return Ok(());
        }
        if slot_idx >= join.round_width {
            return Err(KernelError::invalid("phase 1 slot out of bounds"));
        }
        for s in 0..join.round_width {
            let st = unsafe { (*join.slots[s].get()).state.load(Ordering::Acquire) };
            if st != SLOT_PUBLISHED {
                return Err(KernelError::invalid(
                    "phase 1 started before phase 0 published",
                ));
            }
        }
        self.p1_fold_part = None;
        self.slot_idx = slot_idx;
        self.is_ordered = join.is_ordered;
        self.has_prefix = join.has_prefix;
        self.has_tolerance = join.asof.tolerance.is_some();
        self.key_mode = join.key_mode;
        self.frame.close();
        self.p1_emit_pos = 0;
        self.p1_resolved.clear();
        self.p1_active.clear();
        self.prefix_kept.renew(&mut Excess::new(0));
        self.others = Others::new(&self.allocator);
        self.prefix_remaining = 0;
        self.p1_state = Phase1State::Resolving;
        Ok(())
    }

    /// Advances Phase 1: resolves `open_reqs` lock-free against the cooperative round prefix index
    /// (or predecessor slots `slot_idx - 1 .. 0`), partitioned `carry`, and (if `has_prefix`)
    /// backward prefix scan, then emits batches of `BATCH_ROWS`. Also executes parallel carry fold
    /// when initiated with `FOLD_TASK_BASE + part`.
    ///
    /// # Safety
    /// All slots in `0..join.round_width` are immutable (`SLOT_PUBLISHED`) and `table`/`store` is live.
    pub unsafe fn step_phase1(
        &mut self,
        join: &RangeJoin,
        table: Option<&Table>,
        store: Option<&SpliceStore>,
        batch: &mut RowBatch,
    ) -> KernelResult<i64> {
        if let Some(part) = self.p1_fold_part.take() {
            // SAFETY: caller runs carry fold after Phase 1 barrier with disjoint `part` indices.
            unsafe { join.fold_carry_partition(part) }?;
            self.p1_state = Phase1State::Done;
            return Ok(STEP_DONE);
        }
        let my_slot = unsafe { &*join.slots[self.slot_idx].get() };
        if my_slot.is_streaming_range0 {
            self.p1_state = Phase1State::Done;
            return Ok(STEP_DONE);
        }

        loop {
            match self.p1_state {
                Phase1State::Idle | Phase1State::Done => return Ok(STEP_DONE),
                Phase1State::Resolving => {
                    // If a predecessor range or carry round hit a right-side `CellError`, its
                    // lookup table is incomplete; report that failure immediately rather than
                    // emitting rows resolved against partial predecessor state.
                    let pred_right_failure = if my_slot.had_non_null_left {
                        if join.has_carry && join.carry_failure.is_some() {
                            join.carry_failure
                        } else {
                            (0..self.slot_idx).find_map(|p| {
                                // SAFETY: all slots in `0..join.round_width` are `SLOT_PUBLISHED`.
                                unsafe { (*join.slots[p].get()).right_failure }
                            })
                        }
                    } else {
                        None
                    };
                    if let Some(err) = pred_right_failure {
                        emit_packed_error(batch, join, &err)?;
                        self.p1_state = Phase1State::Done;
                        return Ok(STEP_HAS_PACKED_OUTPUT);
                    }
                    // Cooperatively help build the shared round prefix index BEFORE checking if
                    // our own slot has open requests so all workers contribute equally.
                    let has_round_idx = join.ensure_round_index();
                    let req_count = my_slot.open_reqs.len();
                    self.p1_resolved.clear();
                    self.p1_resolved.resize(req_count, LOC_NONE)?;
                    self.p1_active.clear();
                    if req_count > 0 {
                        self.p1_active.reserve(req_count)?;
                        for i in 0..req_count as u32 {
                            self.p1_active.push(i)?;
                        }
                        if self.slot_idx > 0 {
                            if has_round_idx {
                                self.resolve_against_round_index(join, my_slot);
                            } else {
                                for pred_idx in (0..self.slot_idx).rev() {
                                    if self.p1_active.is_empty() {
                                        break;
                                    }
                                    let pred = unsafe { &*join.slots[pred_idx].get() };
                                    self.resolve_against_table(
                                        my_slot,
                                        &pred.tab,
                                        pred_idx as u32,
                                        join.is_store_right,
                                    );
                                }
                            }
                        }
                        if !self.p1_active.is_empty() && join.has_carry {
                            self.resolve_against_carry(join, my_slot);
                        }
                    }
                    if !self.p1_active.is_empty() && self.has_prefix && join.prefix_end > NULL_TIME
                    {
                        self.prepare_prefix_scan(my_slot, join.prefix_end)?;
                        if self.prefix_remaining == 0 {
                            if let Some(err) = store
                                .filter(|s| s.has_time_error_through(join.prefix_end))
                                .and_then(|s| s.chunk_count().checked_sub(1).map(|last| (s, last)))
                                .and_then(|(s, last)| {
                                    let kept = s.chunk_rows(last);
                                    let r = kept.len().checked_sub(1)?;
                                    kept.failed()
                                        .find(kept.row(r as u32), s.time_field())
                                        .copied()
                                })
                            {
                                // SAFETY: `err.data` lives in `store`.
                                let owned = unsafe { own_cell_error(&mut self.right_errors, err)? };
                                emit_packed_error(batch, join, &owned)?;
                                self.p1_state = Phase1State::Done;
                                return Ok(STEP_HAS_PACKED_OUTPUT);
                            }
                            self.p1_active.clear();
                            self.p1_state = Phase1State::Emitting;
                            continue;
                        }
                        if let Some(store) = store {
                            if let Some(err) = unsafe {
                                self.scan_store_prefix_backward(join, store, join.prefix_end)?
                            } {
                                // SAFETY: `err.data` lives in `store` or `self.key_readers`.
                                let owned = unsafe { own_cell_error(&mut self.right_errors, err)? };
                                emit_packed_error(batch, join, &owned)?;
                                self.p1_state = Phase1State::Done;
                                return Ok(STEP_HAS_PACKED_OUTPUT);
                            }
                            self.apply_prefix_results(my_slot);
                            self.p1_state = Phase1State::Emitting;
                        } else {
                            self.p1_state = Phase1State::PrefixSeeking;
                        }
                        continue;
                    }
                    self.p1_state = Phase1State::Emitting;
                }
                Phase1State::PrefixSeeking => {
                    let table = table.ok_or_else(|| KernelError::invalid("missing right table"))?;
                    match table.find(join.prefix_end) {
                        Place::Nowhere => {
                            self.apply_prefix_results(my_slot);
                            self.p1_state = Phase1State::Emitting;
                        }
                        Place::Ask(f) => {
                            self.wanted_frame = f;
                            return Ok(STEP_NEED_FRAME);
                        }
                        Place::Frame(f) => {
                            self.prefix_frame = f;
                            self.prefix_row_end = usize::MAX;
                            self.p1_state = Phase1State::PrefixScanning;
                        }
                    }
                }
                Phase1State::PrefixScanning => {
                    let table = table.ok_or_else(|| KernelError::invalid("missing right table"))?;
                    while self.prefix_remaining > 0 {
                        if self.has_tolerance
                            && table.time_after(self.prefix_frame) <= self.prefix_min_after
                        {
                            self.prefix_remaining = 0;
                            break;
                        }
                        if table.is_empty(self.prefix_frame) {
                            if self.prefix_frame == 0 {
                                self.prefix_remaining = 0;
                                break;
                            }
                            self.prefix_frame -= 1;
                            self.prefix_row_end = usize::MAX;
                            continue;
                        }
                        if self.frame.number() != Some(self.prefix_frame) {
                            self.frame.close();
                            self.wanted_frame = self.prefix_frame;
                            return Ok(STEP_NEED_FRAME);
                        }
                        unsafe {
                            self.scan_open_frame_prefix_backward(join, table, join.prefix_end)?;
                        }
                        self.frame.close();
                        if self.prefix_frame == 0 || self.prefix_remaining == 0 {
                            break;
                        }
                        self.prefix_frame -= 1;
                        self.prefix_row_end = usize::MAX;
                    }
                    self.frame.close();
                    self.apply_prefix_results(my_slot);
                    self.p1_state = Phase1State::Emitting;
                }
                Phase1State::Emitting => {
                    let total_left = my_slot.open_left.len();
                    if self.p1_emit_pos >= total_left {
                        if let Some(err) = my_slot.left_failure {
                            if self.p1_emit_pos == total_left {
                                self.p1_emit_pos = total_left + 1;
                                emit_packed_error(batch, join, &err)?;
                                return Ok(STEP_HAS_PACKED_OUTPUT);
                            }
                        }
                        self.p1_state = Phase1State::Done;
                        return Ok(STEP_DONE);
                    }
                    let take = (total_left - self.p1_emit_pos).min(BATCH_ROWS);
                    let start = self.p1_emit_pos;
                    let end = start + take;
                    self.p1_emit_pos = end;
                    let err = if end == total_left {
                        self.p1_emit_pos = total_left + 1;
                        my_slot.left_failure.as_ref()
                    } else {
                        None
                    };
                    unsafe {
                        self.emit_phase1_batch(join, store, my_slot, start, end, batch, err)?;
                    }
                    return Ok(STEP_HAS_PACKED_OUTPUT);
                }
            }
        }
    }

    // ---- Internal Phase 0 helpers ----

    fn step_seek_table(&mut self, table: &Table) -> KernelResult<Option<usize>> {
        match table.find(self.right_from_excl) {
            Place::Nowhere => {
                self.cur_frame = 0;
                self.cur_row = 0;
                self.right_state = RightCursorState::Sweeping;
                Ok(None)
            }
            Place::Ask(f) => Ok(Some(f)),
            Place::Frame(f) => {
                if self.frame.number() != Some(f) {
                    self.frame.close();
                    return Ok(Some(f));
                }
                let times = unsafe { self.frame.times() };
                let pos = count_through_tiered(self.tier, times, self.right_from_excl, 0);
                if pos < times.len() {
                    self.cur_frame = f;
                    self.cur_row = pos;
                } else {
                    self.frame.close();
                    self.cur_frame = f + 1;
                    self.cur_row = 0;
                }
                self.right_state = RightCursorState::Sweeping;
                Ok(None)
            }
        }
    }

    #[inline(always)]
    fn record_resolved_row(
        &mut self,
        slot: &mut RangeSlot,
        is_streaming: bool,
        left_row: usize,
        loc: u64,
    ) -> KernelResult<()> {
        if is_streaming {
            self.emit_left_rows.push(left_row as u32)?;
            self.emit_right_locs.push(loc)?;
        } else {
            slot.buf_right.push(loc)?;
        }
        Ok(())
    }

    #[inline(always)]
    fn record_lookup_result(
        &mut self,
        slot: &mut RangeSlot,
        is_streaming: bool,
        is_range0_closed: bool,
        left_row: usize,
        val: u64,
        ts: i64,
    ) -> KernelResult<()> {
        if val != LOC_NONE {
            let loc = if self.has_tolerance && ts <= self.after[left_row] {
                LOC_NONE
            } else {
                val
            };
            self.record_resolved_row(slot, is_streaming, left_row, loc)
        } else if is_range0_closed {
            self.record_resolved_row(slot, is_streaming, left_row, LOC_NONE)
        } else {
            self.record_open_row(slot, is_streaming, left_row)
        }
    }

    fn flush_streaming_open_left(&mut self, slot: &mut RangeSlot) -> KernelResult<()> {
        if self.open_left_rows.is_empty() {
            return Ok(());
        }
        let base = slot.open_left.len() as u32;
        put_rows_into_kept(
            &mut slot.open_left,
            &self.left_cols,
            &[],
            &self.open_left_rows,
            base,
            &mut self.snap_places,
            &mut self.snap_selected,
        )?;
        self.open_left_rows.clear();
        Ok(())
    }

    fn record_open_row(
        &mut self,
        slot: &mut RangeSlot,
        is_streaming: bool,
        left_row: usize,
    ) -> KernelResult<()> {
        let req_idx = slot.open_reqs.len() as u32;
        if is_streaming {
            self.open_left_rows.push(left_row as u32)?;
        } else {
            slot.buf_right.push(pack_open(req_idx))?;
        }
        let after = if self.has_tolerance {
            self.after[left_row]
        } else {
            NULL_TIME
        };
        let key_idx = match self.key_mode {
            KeyMode::Symbol { .. } | KeyMode::U64Symbol { .. } | KeyMode::U64 { .. } => {
                let idx = slot.open_keys_u64.len() as u32;
                slot.open_keys_u64.push(self.l_u64[left_row])?;
                idx
            }
            KeyMode::U128 { .. } => {
                let idx = slot.open_keys_u128.len() as u32;
                slot.open_keys_u128.push(self.l_u128[left_row])?;
                idx
            }
            KeyMode::Bytes => {
                let meta = self.l_bytes_meta[left_row];
                let off = u32::try_from(slot.open_keys_bytes.len())
                    .map_err(|_| KernelError::query("open key arena overflow"))?;
                let bytes = &self.l_bytes[meta.off as usize..meta.off as usize + meta.len as usize];
                slot.open_keys_bytes.extend_from_slice(bytes)?;
                let idx = slot.open_keys_meta.len() as u32;
                slot.open_keys_meta
                    .push(BytesKeyRef { hash: meta.hash, off, len: meta.len })?;
                idx
            }
        };
        slot.open_reqs.push(OpenReq { key_idx, after })?;
        Ok(())
    }

    fn match_left_row(
        &mut self,
        join: &RangeJoin,
        slot: &mut RangeSlot,
        is_streaming: bool,
        i: usize,
    ) -> KernelResult<()> {
        if self.through[i] == NULL_TIME || self.l_valid[i] == 0 {
            return self.record_resolved_row(slot, is_streaming, i, LOC_NONE);
        }
        let (val, ts) = match &slot.tab {
            RangeTable::Symbol(t) => t.get(self.l_u64[i] as usize),
            RangeTable::U64(t) => t.get(self.l_u64[i]),
            RangeTable::U128(t) => {
                let (k0, k1) = self.l_u128[i];
                t.get(k0, k1)
            }
            RangeTable::Bytes(t) => {
                let m = self.l_bytes_meta[i];
                let bytes = &self.l_bytes[m.off as usize..m.off as usize + m.len as usize];
                t.get(bytes, m.hash)
            }
            RangeTable::Empty => (LOC_NONE, NULL_TIME),
        };
        let is_range0_closed = join.round_base == 0 && self.slot_idx == 0 && !self.has_prefix;
        self.record_lookup_result(slot, is_streaming, is_range0_closed, i, val, ts)
    }

    fn process_remaining_without_right(
        &mut self,
        join: &RangeJoin,
        slot: &mut RangeSlot,
        is_streaming: bool,
    ) -> KernelResult<()> {
        while self.left_pos < self.left_rows {
            let i = self.left_pos;
            self.prefetch_left_key(&slot.tab, i + PREFETCH_LEFT);
            self.match_left_row(join, slot, is_streaming, i)?;
            self.left_pos += 1;
        }
        Ok(())
    }

    fn process_rows_before_time(
        &mut self,
        join: &RangeJoin,
        slot: &mut RangeSlot,
        is_streaming: bool,
        limit_ts: i64,
    ) -> KernelResult<()> {
        while self.left_pos < self.left_rows {
            let i = self.left_pos;
            let th = self.through[i];
            if th != NULL_TIME && self.l_valid[i] != 0 && th >= limit_ts {
                break;
            }
            self.prefetch_left_key(&slot.tab, i + PREFETCH_LEFT);
            self.match_left_row(join, slot, is_streaming, i)?;
            self.left_pos += 1;
        }
        Ok(())
    }

    #[inline(always)]
    fn prefetch_left_key(&self, tab: &RangeTable, idx: usize) {
        if idx >= self.left_rows || self.l_valid[idx] == 0 {
            return;
        }
        match tab {
            RangeTable::Symbol(t) => t.prefetch(self.l_u64[idx] as usize),
            RangeTable::U64(t) => t.prefetch(self.l_u64[idx]),
            RangeTable::U128(t) => {
                let (k0, k1) = self.l_u128[idx];
                t.prefetch(k0, k1);
            }
            RangeTable::Bytes(t) => t.prefetch(self.l_bytes_meta[idx].hash),
            RangeTable::Empty => {}
        }
    }

    /// Hot inner loop for `Table` right inside an already-open frame: sweeps right rows in
    /// lockstep per batch with 24-ahead right prefetch and 12-ahead left prefetch.
    unsafe fn process_batch_in_open_frame(
        &mut self,
        join: &RangeJoin,
        table: &Table,
        slot: &mut RangeSlot,
        is_streaming: bool,
    ) -> KernelResult<()> {
        let (rt_ptr, frame_rows, cols_ptr, cols_len) = {
            let rt = unsafe { self.frame.times() };
            let cols = self.frame.columns();
            (rt.as_ptr(), rt.len(), cols.as_ptr(), cols.len())
        };
        let rt = unsafe { slice::from_raw_parts(rt_ptr, frame_rows) };
        let frame_cols = unsafe { slice::from_raw_parts(cols_ptr, cols_len) };
        let right_keys = join.spec.right_keys();
        let frame_last_ts = rt[frame_rows - 1];
        let range_to = self.right_to_incl;
        let is_range0_closed = join.round_base == 0 && self.slot_idx == 0 && !self.has_prefix;

        // Specialized ultra-hot loop for single `SYMBOL` dense frame column!
        if let KeyMode::Symbol { sym_count, is_null_equal } = self.key_mode {
            let desc = &frame_cols[right_keys[0] as usize];
            if let Some(rk) = dense_symbol_slice(desc, frame_rows) {
                let mut pos = self.cur_row;
                let start_pos = pos;
                let null_slot = sym_count as usize;
                while self.left_pos < self.left_rows {
                    let i = self.left_pos;
                    let th = self.through[i];
                    if th == NULL_TIME || self.l_valid[i] == 0 {
                        self.record_resolved_row(slot, is_streaming, i, LOC_NONE)?;
                        self.left_pos += 1;
                        continue;
                    }
                    let target = th.min(range_to);
                    let (val, ts) = {
                        let RangeTable::Symbol(tab) = &mut slot.tab else {
                            return Err(KernelError::invalid("range table mode mismatch"));
                        };
                        while pos < frame_rows {
                            let r_time = unsafe { *rt.get_unchecked(pos) };
                            if r_time > target {
                                break;
                            }
                            if r_time != NULL_TIME {
                                let c = unsafe { *rk.get_unchecked(pos) };
                                if c < sym_count {
                                    tab.put(c as usize, pos as u64, r_time)?;
                                } else if is_null_equal && c == NULL_SYMBOL_CODE {
                                    tab.put(null_slot, pos as u64, r_time)?;
                                }
                            }
                            pos += 1;
                        }
                        if pos == frame_rows && frame_last_ts <= target && target <= range_to {
                            break;
                        }
                        if i + PREFETCH_LEFT < self.left_rows
                            && self.l_valid[i + PREFETCH_LEFT] != 0
                        {
                            tab.prefetch(self.l_u64[i + PREFETCH_LEFT] as usize);
                        }
                        tab.get(self.l_u64[i] as usize)
                    };
                    self.record_lookup_result(slot, is_streaming, is_range0_closed, i, val, ts)?;
                    self.left_pos += 1;
                }
                self.rows_read += (pos - start_pos) as u64;
                self.cur_row = pos;
                if pos == frame_rows && self.cur_frame + 1 >= table.frames() {
                    self.right_state = RightCursorState::Done;
                }
                return Ok(());
            }
        }

        // Specialized ultra-hot loop for single dense `U64` fixed column (INT/LONG/etc.)!
        if let KeyMode::U64 { ty, is_null_equal } = self.key_mode {
            let desc = &frame_cols[right_keys[0] as usize];
            if let Some((ptr, width, _)) = dense_u64_slice(desc, ty, frame_rows) {
                let mut pos = self.cur_row;
                let start_pos = pos;
                while self.left_pos < self.left_rows {
                    let i = self.left_pos;
                    let th = self.through[i];
                    if th == NULL_TIME || self.l_valid[i] == 0 {
                        self.record_resolved_row(slot, is_streaming, i, LOC_NONE)?;
                        self.left_pos += 1;
                        continue;
                    }
                    let target = th.min(range_to);
                    let (val, ts) = {
                        let RangeTable::U64(tab) = &mut slot.tab else {
                            return Err(KernelError::invalid("range table mode mismatch"));
                        };
                        while pos < frame_rows {
                            let r_time = unsafe { *rt.get_unchecked(pos) };
                            if r_time > target {
                                break;
                            }
                            if pos + PREFETCH_RIGHT < frame_rows {
                                let pf_k = unsafe {
                                    read_u64_at(ptr.add((pos + PREFETCH_RIGHT) * width), ty)
                                };
                                tab.prefetch(pf_k);
                            }
                            if r_time != NULL_TIME {
                                let k = unsafe { read_u64_at(ptr.add(pos * width), ty) };
                                if is_null_equal || !is_u64_null(ty, k) {
                                    tab.put(k, pos as u64, r_time)?;
                                }
                            }
                            pos += 1;
                        }
                        if pos == frame_rows && frame_last_ts <= target && target <= range_to {
                            break;
                        }
                        if i + PREFETCH_LEFT < self.left_rows
                            && self.l_valid[i + PREFETCH_LEFT] != 0
                        {
                            tab.prefetch(self.l_u64[i + PREFETCH_LEFT]);
                        }
                        tab.get(self.l_u64[i])
                    };
                    self.record_lookup_result(slot, is_streaming, is_range0_closed, i, val, ts)?;
                    self.left_pos += 1;
                }
                self.rows_read += (pos - start_pos) as u64;
                self.cur_row = pos;
                if pos == frame_rows && self.cur_frame + 1 >= table.frames() {
                    self.right_state = RightCursorState::Done;
                }
                return Ok(());
            }
        }

        // General path inside open frame (U64Symbol, U128, Bytes, or non-dense right column).
        let mut pos = self.cur_row;
        while self.left_pos < self.left_rows {
            let i = self.left_pos;
            let th = self.through[i];
            if th == NULL_TIME || self.l_valid[i] == 0 {
                self.record_resolved_row(slot, is_streaming, i, LOC_NONE)?;
                self.left_pos += 1;
                continue;
            }
            let target = th.min(range_to);
            if pos < frame_rows && rt[pos] <= target {
                let stop = pos + count_through_tiered(self.tier, &rt[pos..frame_rows], target, 0);
                if stop > pos {
                    unsafe { self.ingest_frame_slice(join, table, slot, pos, stop)? };
                    self.rows_read += (stop - pos) as u64;
                    pos = stop;
                    self.cur_row = pos;
                }
            }
            if pos == frame_rows && frame_last_ts <= target && target <= range_to {
                break;
            }
            self.prefetch_left_key(&slot.tab, i + PREFETCH_LEFT);
            self.match_left_row(join, slot, is_streaming, i)?;
            self.left_pos += 1;
        }
        if pos == frame_rows && self.cur_frame + 1 >= table.frames() {
            self.right_state = RightCursorState::Done;
        }
        Ok(())
    }

    /// Sweeps open frame up to `target_ts`. Returns `true` if the entire frame was consumed.
    unsafe fn sweep_open_frame_until(
        &mut self,
        join: &RangeJoin,
        table: &Table,
        slot: &mut RangeSlot,
        target_ts: i64,
    ) -> KernelResult<bool> {
        let rt = unsafe { self.frame.times() };
        let frame_rows = rt.len();
        let start = self.cur_row;
        let stop = start + count_through_tiered(self.tier, &rt[start..frame_rows], target_ts, 0);
        if stop > start {
            unsafe { self.ingest_frame_slice(join, table, slot, start, stop)? };
            self.rows_read += (stop - start) as u64;
            self.cur_row = stop;
        }
        Ok(stop == frame_rows)
    }

    // ---- Unified Frame Ingest & Backward Prefix Scan ----

    unsafe fn ingest_frame_slice(
        &mut self,
        join: &RangeJoin,
        table: &Table,
        slot: &mut RangeSlot,
        start: usize,
        stop: usize,
    ) -> KernelResult<()> {
        let mut no_found = AcVec::new_in(self.allocator.clone());
        let mut dummy_rem = usize::MAX;
        unsafe {
            self.scan_frame_rows::<true>(
                join,
                table,
                &mut slot.tab,
                start,
                stop,
                &mut no_found,
                &mut dummy_rem,
            )
        }
    }

    unsafe fn scan_open_frame_prefix_backward(
        &mut self,
        join: &RangeJoin,
        table: &Table,
        prefix_end: i64,
    ) -> KernelResult<()> {
        let end = {
            let rt = unsafe { self.frame.times() };
            if rt.is_empty() {
                return Ok(());
            }
            if self.prefix_row_end == usize::MAX {
                count_through_tiered(self.tier, rt, prefix_end, rt.len())
            } else {
                self.prefix_row_end.min(rt.len())
            }
        };
        if end == 0 {
            return Ok(());
        }
        let mut found_rows =
            std::mem::replace(&mut self.snap_rows, AcVec::new_in(self.allocator.clone()));
        found_rows.clear();
        let mut prefix_tab = std::mem::replace(&mut self.prefix_tab, RangeTable::Empty);
        let mut rem = self.prefix_remaining;
        let res = unsafe {
            self.scan_frame_rows::<false>(
                join,
                table,
                &mut prefix_tab,
                0,
                end,
                &mut found_rows,
                &mut rem,
            )
        };
        self.prefix_tab = prefix_tab;
        self.prefix_remaining = rem;
        self.snap_rows = found_rows;
        res?;

        if !self.snap_rows.is_empty() {
            let base = self.prefix_kept.len() as u32;
            let cols = self.frame.columns();
            let lasting = self.frame.lasting();
            put_rows_into_kept(
                &mut self.prefix_kept,
                cols,
                lasting,
                &self.snap_rows,
                base,
                &mut self.snap_places,
                &mut self.snap_selected,
            )?;
        }
        Ok(())
    }

    /// Unified chunked frame scanner:
    /// - `FORWARD = true`: sweeps `start..stop` forward, inserting every valid right row into `tab`.
    /// - `FORWARD = false`: sweeps `(start..stop).rev()` backward, matching only `LOC_OPEN_BIT`
    ///   keys in `tab`, pushing matched frame rows into `found_rows`, and stopping once
    ///   `*remaining == 0` or `r_time <= self.prefix_min_after`.
    #[allow(clippy::too_many_arguments)]
    unsafe fn scan_frame_rows<const FORWARD: bool>(
        &mut self,
        join: &RangeJoin,
        table: &Table,
        tab: &mut RangeTable,
        start: usize,
        stop: usize,
        found_rows: &mut AcVec<u32>,
        remaining: &mut usize,
    ) -> KernelResult<()> {
        let (rt_ptr, rt_len, cols_ptr, cols_len) = {
            let rt = unsafe { self.frame.times() };
            let cols = self.frame.columns();
            (rt.as_ptr(), rt.len(), cols.as_ptr(), cols.len())
        };
        let rt = unsafe { slice::from_raw_parts(rt_ptr, rt_len) };
        let cols = unsafe { slice::from_raw_parts(cols_ptr, cols_len) };
        let right_keys = join.spec.right_keys();
        let parts = join.spec.keys().parts();
        let prefix_base = self.prefix_kept.len() as u32;

        macro_rules! for_frame_chunk_rows {
            ($chunk:expr, $take:expr, $idx:ident, $pos:ident, $r_time:ident, $body:block) => {
                if FORWARD {
                    for $idx in 0..$take {
                        let $pos = $chunk + $idx;
                        let $r_time = rt[$pos];
                        if $r_time == NULL_TIME {
                            continue;
                        }
                        $body
                    }
                } else {
                    for $idx in (0..$take).rev() {
                        let $pos = $chunk + $idx;
                        let $r_time = rt[$pos];
                        self.rows_read += 1;
                        if self.has_tolerance && $r_time <= self.prefix_min_after {
                            *remaining = 0;
                            break;
                        }
                        if $r_time == NULL_TIME {
                            continue;
                        }
                        $body
                        if *remaining == 0 {
                            break;
                        }
                    }
                }
            };
        }

        let mut cursor = if FORWARD { start } else { stop };
        while (FORWARD && cursor < stop) || (!FORWARD && cursor > start && *remaining > 0) {
            let (chunk, end) = if FORWARD {
                let take = (stop - cursor).min(READ_ROWS);
                (cursor, cursor + take)
            } else {
                let lo = cursor.saturating_sub(READ_ROWS).max(start);
                (lo, cursor)
            };
            let take = end - chunk;
            if !FORWARD && self.has_tolerance && rt[end - 1] <= self.prefix_min_after {
                *remaining = 0;
                break;
            }
            match (self.key_mode, &mut *tab) {
                (KeyMode::Symbol { sym_count, is_null_equal }, RangeTable::Symbol(t)) => {
                    let desc = &cols[right_keys[0] as usize];
                    let null_slot = sym_count as usize;
                    let raw = if let Some(s) = dense_symbol_slice(desc, stop) {
                        &s[chunk..end]
                    } else {
                        let sub = column_from(desc, chunk)?;
                        unsafe { self.key_readers[0].read(&sub, 0, take, self.tier)? };
                        &self.key_readers[0].vector().values::<u32>()?[..take]
                    };
                    for_frame_chunk_rows!(chunk, take, idx, pos, r_time, {
                        let c = raw[idx];
                        let slot_k = if c < sym_count {
                            c as usize
                        } else if is_null_equal && c == NULL_SYMBOL_CODE {
                            null_slot
                        } else {
                            continue;
                        };
                        if FORWARD {
                            t.put(slot_k, pos as u64, r_time)?;
                        } else if t.get(slot_k).0 == LOC_OPEN_BIT {
                            let kept_id = prefix_base + found_rows.len() as u32;
                            found_rows.push(pos as u32)?;
                            t.put(slot_k, pack_kept(SLOT_PREFIX, kept_id), r_time)?;
                            *remaining -= 1;
                        }
                    });
                }
                (KeyMode::U64Symbol { sym_count, is_null_equal }, RangeTable::U64(t)) => {
                    let desc = &cols[right_keys[0] as usize];
                    let null_key = sym_count as u64;
                    let raw = if let Some(s) = dense_symbol_slice(desc, stop) {
                        &s[chunk..end]
                    } else {
                        let sub = column_from(desc, chunk)?;
                        unsafe { self.key_readers[0].read(&sub, 0, take, self.tier)? };
                        &self.key_readers[0].vector().values::<u32>()?[..take]
                    };
                    for_frame_chunk_rows!(chunk, take, idx, pos, r_time, {
                        if FORWARD && idx + PREFETCH_RIGHT < take {
                            let pf_c = raw[idx + PREFETCH_RIGHT];
                            if pf_c < sym_count {
                                t.prefetch(pf_c as u64);
                            }
                        }
                        let c = raw[idx];
                        let k = if c < sym_count {
                            c as u64
                        } else if is_null_equal && c == NULL_SYMBOL_CODE {
                            null_key
                        } else {
                            continue;
                        };
                        if FORWARD {
                            t.put(k, pos as u64, r_time)?;
                        } else if t.get(k).0 == LOC_OPEN_BIT {
                            let kept_id = prefix_base + found_rows.len() as u32;
                            found_rows.push(pos as u32)?;
                            t.put(k, pack_kept(SLOT_PREFIX, kept_id), r_time)?;
                            *remaining -= 1;
                        }
                    });
                }
                (KeyMode::U64 { ty, is_null_equal }, RangeTable::U64(t)) => {
                    let desc = &cols[right_keys[0] as usize];
                    let dense = dense_u64_slice(desc, ty, stop);
                    if dense.is_none() {
                        let sub = column_from(desc, chunk)?;
                        let src_ty = unsafe {
                            read_key_col(&mut self.key_readers[0], &sub, 0, take, self.tier)?
                        };
                        self.decode_u64_from_reader(0, ty, src_ty, is_null_equal, take, true)?;
                    }
                    for_frame_chunk_rows!(chunk, take, idx, pos, r_time, {
                        let k = if let Some((ptr, width, _)) = dense {
                            if FORWARD && pos + PREFETCH_RIGHT < end {
                                let pf_k = unsafe {
                                    read_u64_at(ptr.add((pos + PREFETCH_RIGHT) * width), ty)
                                };
                                t.prefetch(pf_k);
                            }
                            let v = unsafe { read_u64_at(ptr.add(pos * width), ty) };
                            if !is_null_equal && is_u64_null(ty, v) {
                                continue;
                            }
                            v
                        } else {
                            if self.r_valid[idx] == 0 {
                                continue;
                            }
                            self.r_u64[idx]
                        };
                        if FORWARD {
                            t.put(k, pos as u64, r_time)?;
                        } else if t.get(k).0 == LOC_OPEN_BIT {
                            let kept_id = prefix_base + found_rows.len() as u32;
                            found_rows.push(pos as u32)?;
                            t.put(k, pack_kept(SLOT_PREFIX, kept_id), r_time)?;
                            *remaining -= 1;
                        }
                    });
                }
                (
                    KeyMode::U128 {
                        is_pair,
                        ty0,
                        null_eq0,
                        sym_count0,
                        ty1,
                        null_eq1,
                        sym_count1,
                    },
                    RangeTable::U128(t),
                ) => {
                    unsafe {
                        self.decode_right_u128_chunk(
                            cols,
                            right_keys,
                            chunk,
                            take,
                            is_pair,
                            (ty0, null_eq0, sym_count0),
                            (ty1, null_eq1, sym_count1),
                        )?;
                    }
                    for_frame_chunk_rows!(chunk, take, idx, pos, r_time, {
                        if self.r_valid[idx] == 0 {
                            continue;
                        }
                        let (k0, k1) = self.r_u128[idx];
                        if FORWARD {
                            t.put(k0, k1, pos as u64, r_time)?;
                        } else if t.get(k0, k1).0 == LOC_OPEN_BIT {
                            let kept_id = prefix_base + found_rows.len() as u32;
                            found_rows.push(pos as u32)?;
                            t.put(k0, k1, pack_kept(SLOT_PREFIX, kept_id), r_time)?;
                            *remaining -= 1;
                        }
                    });
                }
                (KeyMode::Bytes, RangeTable::Bytes(t)) => {
                    for (k, &col) in right_keys.iter().enumerate() {
                        let sub = column_from(&cols[col as usize], chunk)?;
                        unsafe {
                            read_key_col(
                                &mut self.key_readers[k],
                                &sub,
                                k as u32,
                                take,
                                self.tier,
                            )?;
                        }
                    }
                    let right_syms = join.right_symbols(Some(table));
                    for_frame_chunk_rows!(chunk, take, idx, pos, r_time, {
                        if unsafe {
                            self.encode_right_bytes_row(
                                parts,
                                right_syms,
                                |k| SqlType::of(cols[right_keys[k] as usize].ty),
                                idx,
                            )?
                        } {
                            let hash = hash_bytes(&self.key_scratch);
                            if FORWARD {
                                t.put(&self.key_scratch, hash, pos as u64, r_time)?;
                            } else if t.get(&self.key_scratch, hash).0 == LOC_OPEN_BIT {
                                let kept_id = prefix_base + found_rows.len() as u32;
                                found_rows.push(pos as u32)?;
                                t.put(
                                    &self.key_scratch,
                                    hash,
                                    pack_kept(SLOT_PREFIX, kept_id),
                                    r_time,
                                )?;
                                *remaining -= 1;
                            }
                        }
                    });
                }
                _ => return Err(KernelError::invalid("range table mode mismatch")),
            }
            cursor = if FORWARD { end } else { chunk };
        }
        Ok(())
    }

    #[inline(always)]
    unsafe fn encode_right_bytes_row(
        &mut self,
        parts: &[KeyPart],
        right_syms: &[Option<Translator<SymbolMap>>],
        src_ty_at: impl Fn(usize) -> SqlType,
        row: usize,
    ) -> KernelResult<bool> {
        self.key_scratch.clear();
        for (k, &part) in parts.iter().enumerate() {
            let sym_count = right_syms
                .get(k)
                .and_then(Option::as_ref)
                .map(|t| t.symbols().count());
            if !unsafe {
                append_column_key_bytes(
                    &self.key_readers[k],
                    row,
                    part,
                    src_ty_at(k),
                    None,
                    sym_count,
                    &mut self.key_scratch,
                )?
            } {
                return Ok(false);
            }
        }
        Ok(true)
    }

    // ---- Unified SpliceStore Right Sweeping & Backward Prefix Scan (P1-31 / M5) ----

    unsafe fn process_batch_store(
        &mut self,
        join: &RangeJoin,
        store: &SpliceStore,
        slot: &mut RangeSlot,
        is_streaming: bool,
    ) -> KernelResult<()> {
        let range_to = self.right_to_incl;
        while self.left_pos < self.left_rows {
            let i = self.left_pos;
            let th = self.through[i];
            if th == NULL_TIME || self.l_valid[i] == 0 {
                self.record_resolved_row(slot, is_streaming, i, LOC_NONE)?;
                self.left_pos += 1;
                continue;
            }
            let target = th.min(range_to);
            if let Some(err) = unsafe { self.sweep_store_until(join, store, slot, target)? } {
                if is_streaming {
                    // SAFETY: `err.data` is owned by `store` or `self.key_readers`.
                    let owned = unsafe { own_cell_error(&mut self.right_errors, err)? };
                    self.left_failure = Some(owned);
                    if slot.right_failure.is_none() {
                        let slot_owned = unsafe { own_cell_error(&mut slot.right_errors, err)? };
                        slot.right_failure = Some(slot_owned);
                    }
                } else if slot.left_failure.is_none() {
                    // Store owned copy inside `slot.right_errors` so `slot.left_failure` outlives
                    // driver reuse between Phase 0 and Phase 1.
                    // SAFETY: `err.data` is owned by `store` or `self.key_readers`.
                    let slot_owned = unsafe { own_cell_error(&mut slot.right_errors, err)? };
                    self.left_failure = Some(slot_owned);
                    if slot.right_failure.is_none() {
                        slot.right_failure = Some(slot_owned);
                    }
                }
                self.left_rows = i;
                return Ok(());
            }
            self.prefetch_left_key(&slot.tab, i + PREFETCH_LEFT);
            self.match_left_row(join, slot, is_streaming, i)?;
            self.left_pos += 1;
        }
        Ok(())
    }

    unsafe fn sweep_store_until(
        &mut self,
        join: &RangeJoin,
        store: &SpliceStore,
        slot: &mut RangeSlot,
        target_ts: i64,
    ) -> KernelResult<Option<CellError>> {
        if self.right_state == RightCursorState::Done {
            return Ok(None);
        }
        loop {
            if (self.store_chunk, self.store_row) >= (self.store_end_chunk, self.store_end_row) {
                self.right_state = RightCursorState::Done;
                return Ok(None);
            }
            let chunk_idx = self.store_chunk;
            let kept = store.chunk_rows(chunk_idx);
            let chunk_end = if chunk_idx == self.store_end_chunk {
                self.store_end_row
            } else {
                kept.len()
            };
            if self.store_row >= chunk_end {
                self.store_chunk += 1;
                self.store_row = 0;
                continue;
            }
            let times = kept.times();
            let start = self.store_row;
            if times[start] > target_ts {
                return Ok(None);
            }
            let stop =
                start + count_through_tiered(self.tier, &times[start..chunk_end], target_ts, 0);
            if stop > start {
                let mut dummy_rem = usize::MAX;
                if let Some(err) = unsafe {
                    self.scan_store_chunk::<true>(
                        join,
                        store,
                        &mut slot.tab,
                        chunk_idx,
                        start,
                        stop,
                        &mut dummy_rem,
                    )?
                } {
                    self.right_state = RightCursorState::Done;
                    return Ok(Some(err));
                }
                self.rows_read += (stop - start) as u64;
                self.store_row = stop;
            }
            if self.store_row < chunk_end {
                return Ok(None);
            }
            if chunk_idx == self.store_end_chunk {
                self.right_state = RightCursorState::Done;
                return Ok(None);
            }
            self.store_chunk += 1;
            self.store_row = 0;
        }
    }

    unsafe fn scan_store_prefix_backward(
        &mut self,
        join: &RangeJoin,
        store: &SpliceStore,
        prefix_end: i64,
    ) -> KernelResult<Option<CellError>> {
        if store.chunk_count() == 0 || self.prefix_remaining == 0 {
            return Ok(None);
        }
        let (end_chunk, end_row) = store.upper_bound_pub(prefix_end);
        let mut c = if end_chunk == store.chunk_count() {
            store.chunk_count() - 1
        } else if end_row > 0 {
            end_chunk
        } else if end_chunk > 0 {
            end_chunk - 1
        } else {
            return Ok(None);
        };
        let mut cur_end = if end_chunk == store.chunk_count() || end_row == 0 {
            store.chunk_rows(c).len()
        } else {
            end_row
        };
        let mut prefix_tab = std::mem::replace(&mut self.prefix_tab, RangeTable::Empty);
        let mut rem = self.prefix_remaining;
        let mut res = Ok(None);
        loop {
            if cur_end > 0 {
                res = unsafe {
                    self.scan_store_chunk::<false>(
                        join,
                        store,
                        &mut prefix_tab,
                        c,
                        0,
                        cur_end,
                        &mut rem,
                    )
                };
                match res {
                    Ok(None) => {}
                    Ok(Some(_)) | Err(_) => break,
                }
            }
            if c == 0 || rem == 0 {
                break;
            }
            c -= 1;
            cur_end = store.chunk_rows(c).len();
        }
        self.prefix_tab = prefix_tab;
        self.prefix_remaining = rem;
        res
    }

    /// Unified `SpliceStore` chunk scanner (forward ingest & backward prefix resolution), sharing
    /// exact `TIMESTAMP`/`TIMESTAMP_NS` key conversion across `U64`, `U128`, and `Bytes` modes.
    ///
    /// Returns `Ok(Some(err))` when a scanned right row has a timestamp or join-key `CellError`
    /// recorded in `kept.failed()` (or `key_readers[k].errors()` for `Bytes` keys).
    #[allow(clippy::too_many_arguments)]
    unsafe fn scan_store_chunk<const FORWARD: bool>(
        &mut self,
        join: &RangeJoin,
        store: &SpliceStore,
        tab: &mut RangeTable,
        chunk_idx: usize,
        start: usize,
        stop: usize,
        remaining: &mut usize,
    ) -> KernelResult<Option<CellError>> {
        let kept = store.chunk_rows(chunk_idx);
        let times = kept.times();
        let layout = kept.layout();
        let failed = kept.failed();
        let has_failed = !failed.is_empty();
        let time_field = store.time_field();
        let key_fields = &join.store_key_fields;
        let key_types = &join.store_key_types;

        if !FORWARD
            && self.has_tolerance
            && times[stop - 1] <= self.prefix_min_after
            && !(has_failed
                && failed
                    .find(kept.row((stop - 1) as u32), time_field)
                    .is_some())
        {
            *remaining = 0;
            return Ok(None);
        }

        macro_rules! for_store_rows {
            ($r:ident, $r_time:ident, $row_addr:ident, $body:block) => {
                if FORWARD {
                    for ($r, &$r_time) in (start..stop).zip(&times[start..stop]) {
                        let $row_addr = kept.row($r as u32);
                        if has_failed {
                            if let Some(&err) = failed.find($row_addr, time_field) {
                                return Ok(Some(err));
                            }
                        }
                        if $r_time == NULL_TIME {
                            continue;
                        }
                        $body
                    }
                } else {
                    for $r in (start..stop).rev() {
                        let $r_time = times[$r];
                        let $row_addr = kept.row($r as u32);
                        self.rows_read += 1;
                        if has_failed {
                            if let Some(&err) = failed.find($row_addr, time_field) {
                                return Ok(Some(err));
                            }
                        }
                        if self.has_tolerance && $r_time <= self.prefix_min_after {
                            *remaining = 0;
                            break;
                        }
                        if $r_time == NULL_TIME {
                            continue;
                        }
                        $body
                        if *remaining == 0 {
                            break;
                        }
                    }
                }
            };
        }

        match (self.key_mode, &mut *tab) {
            (KeyMode::Symbol { sym_count, is_null_equal }, RangeTable::Symbol(t)) => {
                let off = layout.field(key_fields[0] as usize)?.offset;
                let null_slot = sym_count as usize;
                for_store_rows!(r, r_time, row_addr, {
                    if has_failed {
                        if let Some(&err) = failed.find(row_addr, key_fields[0]) {
                            return Ok(Some(err));
                        }
                    }
                    let c = unsafe { *((row_addr as *const u8).add(off) as *const u32) };
                    let slot_k = if c < sym_count {
                        c as usize
                    } else if is_null_equal && c == NULL_SYMBOL_CODE {
                        null_slot
                    } else {
                        continue;
                    };
                    if FORWARD {
                        t.put(slot_k, pack_store(chunk_idx, r), r_time)?;
                    } else if t.get(slot_k).0 == LOC_OPEN_BIT {
                        t.put(slot_k, pack_store(chunk_idx, r), r_time)?;
                        *remaining -= 1;
                    }
                });
            }
            (KeyMode::U64Symbol { sym_count, is_null_equal }, RangeTable::U64(t)) => {
                let off = layout.field(key_fields[0] as usize)?.offset;
                let null_key = sym_count as u64;
                for_store_rows!(r, r_time, row_addr, {
                    if has_failed {
                        if let Some(&err) = failed.find(row_addr, key_fields[0]) {
                            return Ok(Some(err));
                        }
                    }
                    let c = unsafe { *((row_addr as *const u8).add(off) as *const u32) };
                    let k = if c < sym_count {
                        c as u64
                    } else if is_null_equal && c == NULL_SYMBOL_CODE {
                        null_key
                    } else {
                        continue;
                    };
                    if FORWARD {
                        t.put(k, pack_store(chunk_idx, r), r_time)?;
                    } else if t.get(k).0 == LOC_OPEN_BIT {
                        t.put(k, pack_store(chunk_idx, r), r_time)?;
                        *remaining -= 1;
                    }
                });
            }
            (KeyMode::U64 { ty, is_null_equal }, RangeTable::U64(t)) => {
                let off = layout.field(key_fields[0] as usize)?.offset;
                let src_ty = key_types[0];
                for_store_rows!(r, r_time, row_addr, {
                    if has_failed {
                        if let Some(&err) = failed.find(row_addr, key_fields[0]) {
                            return Ok(Some(err));
                        }
                    }
                    if FORWARD && r + PREFETCH_RIGHT < stop && src_ty == ty {
                        let pf_ptr = unsafe {
                            (kept.row((r + PREFETCH_RIGHT) as u32) as *const u8).add(off)
                        };
                        t.prefetch(unsafe { read_u64_at(pf_ptr, src_ty) });
                    }
                    let ptr = unsafe { (row_addr as *const u8).add(off) };
                    let Some(k) = (unsafe { read_store_part(ptr, src_ty, ty, is_null_equal, 0) })
                    else {
                        continue;
                    };
                    if FORWARD {
                        t.put(k, pack_store(chunk_idx, r), r_time)?;
                    } else if t.get(k).0 == LOC_OPEN_BIT {
                        t.put(k, pack_store(chunk_idx, r), r_time)?;
                        *remaining -= 1;
                    }
                });
            }
            (
                KeyMode::U128 {
                    is_pair,
                    ty0,
                    null_eq0,
                    sym_count0,
                    ty1,
                    null_eq1,
                    sym_count1,
                },
                RangeTable::U128(t),
            ) => {
                let off0 = layout.field(key_fields[0] as usize)?.offset;
                let off1 = if is_pair {
                    layout.field(key_fields[1] as usize)?.offset
                } else {
                    0
                };
                let src_ty0 = key_types[0];
                let src_ty1 = if is_pair { key_types[1] } else { src_ty0 };
                for_store_rows!(r, r_time, row_addr, {
                    if has_failed {
                        if let Some(&err) = failed.find(row_addr, key_fields[0]) {
                            return Ok(Some(err));
                        }
                        if is_pair {
                            if let Some(&err) = failed.find(row_addr, key_fields[1]) {
                                return Ok(Some(err));
                            }
                        }
                    }
                    let base = row_addr as *const u8;
                    let (k0, k1) = if !is_pair {
                        let ptr = unsafe { base.add(off0) as *const u64 };
                        let pair = unsafe { (*ptr, *ptr.add(1)) };
                        if !null_eq0 && pair.0 == i64::MIN as u64 && pair.1 == i64::MIN as u64 {
                            continue;
                        }
                        pair
                    } else {
                        let Some(a) = (unsafe {
                            read_store_part(base.add(off0), src_ty0, ty0, null_eq0, sym_count0)
                        }) else {
                            continue;
                        };
                        let Some(b) = (unsafe {
                            read_store_part(base.add(off1), src_ty1, ty1, null_eq1, sym_count1)
                        }) else {
                            continue;
                        };
                        (a, b)
                    };
                    if FORWARD {
                        t.put(k0, k1, pack_store(chunk_idx, r), r_time)?;
                    } else if t.get(k0, k1).0 == LOC_OPEN_BIT {
                        t.put(k0, k1, pack_store(chunk_idx, r), r_time)?;
                        *remaining -= 1;
                    }
                });
            }
            (KeyMode::Bytes, RangeTable::Bytes(t)) => {
                let parts = join.spec.keys().parts();
                let mut cursor = if FORWARD { start } else { stop };
                while (FORWARD && cursor < stop) || (!FORWARD && cursor > start && *remaining > 0) {
                    let (lo, hi) = if FORWARD {
                        let take = (stop - cursor).min(BATCH_ROWS);
                        (cursor, cursor + take)
                    } else {
                        let lo = cursor.saturating_sub(BATCH_ROWS).max(start);
                        (lo, cursor)
                    };
                    let take = hi - lo;
                    self.addresses.clear();
                    self.addresses.reserve(take)?;
                    for r in lo..hi {
                        self.addresses.push(kept.row(r as u32))?;
                    }
                    self.store_batch.clear();
                    unsafe {
                        self.store_batch.gather(
                            layout,
                            key_fields,
                            &self.addresses,
                            store.dictionaries(),
                            failed,
                            false,
                        )?;
                    }
                    self.store_batch.end(take, None)?;
                    let mut has_key_err = false;
                    for k in 0..parts.len() {
                        let col = self.store_batch.columns()[k];
                        unsafe {
                            read_key_col(
                                &mut self.key_readers[k],
                                &col,
                                k as u32,
                                take,
                                self.tier,
                            )?;
                        }
                        has_key_err |= !self.key_readers[k].errors().is_empty();
                    }
                    if FORWARD {
                        for idx in 0..take {
                            let r = lo + idx;
                            let r_time = times[r];
                            let row_addr = kept.row(r as u32);
                            if has_failed {
                                if let Some(&err) = failed.find(row_addr, time_field) {
                                    return Ok(Some(err));
                                }
                            }
                            if r_time == NULL_TIME {
                                continue;
                            }
                            if has_failed {
                                for &kf in key_fields.iter() {
                                    if let Some(&err) = failed.find(row_addr, kf) {
                                        return Ok(Some(err));
                                    }
                                }
                            }
                            if has_key_err {
                                for kr in self.key_readers.iter().take(parts.len()) {
                                    if let Some(&err) =
                                        kr.errors().iter().find(|e| e.row == idx as u32)
                                    {
                                        return Ok(Some(err));
                                    }
                                }
                            }
                            if unsafe {
                                self.encode_right_bytes_row(
                                    parts,
                                    &join.store_symbols,
                                    |k| key_types[k],
                                    idx,
                                )?
                            } {
                                let hash = hash_bytes(&self.key_scratch);
                                t.put(&self.key_scratch, hash, pack_store(chunk_idx, r), r_time)?;
                            }
                        }
                    } else {
                        for idx in (0..take).rev() {
                            let r = lo + idx;
                            let r_time = times[r];
                            let row_addr = kept.row(r as u32);
                            self.rows_read += 1;
                            if has_failed {
                                if let Some(&err) = failed.find(row_addr, time_field) {
                                    return Ok(Some(err));
                                }
                            }
                            if self.has_tolerance && r_time <= self.prefix_min_after {
                                *remaining = 0;
                                break;
                            }
                            if r_time == NULL_TIME {
                                continue;
                            }
                            if has_failed {
                                for &kf in key_fields.iter() {
                                    if let Some(&err) = failed.find(row_addr, kf) {
                                        return Ok(Some(err));
                                    }
                                }
                            }
                            if has_key_err {
                                for kr in self.key_readers.iter().take(parts.len()) {
                                    if let Some(&err) =
                                        kr.errors().iter().find(|e| e.row == idx as u32)
                                    {
                                        return Ok(Some(err));
                                    }
                                }
                            }
                            if unsafe {
                                self.encode_right_bytes_row(
                                    parts,
                                    &join.store_symbols,
                                    |k| key_types[k],
                                    idx,
                                )?
                            } {
                                let hash = hash_bytes(&self.key_scratch);
                                if t.get(&self.key_scratch, hash).0 == LOC_OPEN_BIT {
                                    t.put(
                                        &self.key_scratch,
                                        hash,
                                        pack_store(chunk_idx, r),
                                        r_time,
                                    )?;
                                    *remaining -= 1;
                                    if *remaining == 0 {
                                        break;
                                    }
                                }
                            }
                        }
                    }
                    cursor = if FORWARD { hi } else { lo };
                }
            }
            _ => return Err(KernelError::invalid("range table mode mismatch")),
        }
        Ok(None)
    }

    // ---- Frame-close snapshotting (ZERO right frame reopens in Phase 1!) ----

    unsafe fn snapshot_open_frame(
        &mut self,
        join: &RangeJoin,
        slot: &mut RangeSlot,
        is_streaming: bool,
        is_mid_batch: bool,
    ) -> KernelResult<()> {
        let frame_rows = self.frame.row_count();
        if frame_rows == 0 {
            return Ok(());
        }
        let (cols_ptr, cols_len, lasting_ptr, lasting_len) = {
            let c = self.frame.columns();
            let l = self.frame.lasting();
            (c.as_ptr(), c.len(), l.as_ptr(), l.len())
        };
        let cols = unsafe { slice::from_raw_parts(cols_ptr, cols_len) };
        let lasting = unsafe { slice::from_raw_parts(lasting_ptr, lasting_len) };

        // 1. Mid-batch streaming: preserve live hits in `self.emit_right_locs` into `self.batch_kept`.
        if is_streaming && is_mid_batch && !self.emit_right_locs.is_empty() {
            self.snapshot_locs_into_batch_kept(cols, lasting)?;
        }

        // 2. Collect live frame rows referenced by `slot.tab` AND (when ordered) `slot.buf_right[buf_frame_start..]`.
        self.snap_rows.clear();
        slot.tab.visit_live_vals_mut(|v| {
            self.snap_rows.push(*v as u32)?;
            Ok(())
        })?;
        let buf_start = self.buf_frame_start.min(slot.buf_right.len());
        if !is_streaming {
            for &loc in slot.buf_right[buf_start..].iter() {
                if loc != LOC_NONE && (loc & (LOC_KEPT_BIT | LOC_OPEN_BIT)) == 0 {
                    self.snap_rows.push(loc as u32)?;
                }
            }
        }
        if self.snap_rows.is_empty() {
            slot.tab.clear_frame_dirty();
            self.buf_frame_start = slot.buf_right.len();
            return Ok(());
        }
        self.dedup_snap_rows(frame_rows)?;

        let base = slot.kept.len() as u32;
        put_rows_into_kept(
            &mut slot.kept,
            cols,
            lasting,
            &self.snap_rows,
            base,
            &mut self.snap_places,
            &mut self.snap_selected,
        )?;

        let unique = self.snap_rows.len();
        if unique > 64 && frame_rows <= (1 << 20) {
            if self.snap_remap.len() < frame_rows {
                self.snap_remap.resize(frame_rows, 0)?;
            }
            for (idx, &row) in self.snap_rows.iter().enumerate() {
                self.snap_remap[row as usize] = base + idx as u32;
            }
            let remap = &self.snap_remap[..frame_rows];
            slot.tab.visit_live_vals_mut(|v| {
                let row = *v as usize;
                let kept_id = *remap
                    .get(row)
                    .ok_or_else(|| KernelError::invalid("frame row out of bounds"))?;
                *v = pack_kept(SLOT_LOCAL, kept_id);
                Ok(())
            })?;
            if !is_streaming {
                for loc in slot.buf_right[buf_start..].iter_mut() {
                    if *loc != LOC_NONE && (*loc & (LOC_KEPT_BIT | LOC_OPEN_BIT)) == 0 {
                        let kept_id = *remap
                            .get(*loc as usize)
                            .ok_or_else(|| KernelError::invalid("frame row out of bounds"))?;
                        *loc = pack_kept(SLOT_LOCAL, kept_id);
                    }
                }
            }
        } else {
            let rows = &self.snap_rows[..unique];
            slot.tab.visit_live_vals_mut(|v| {
                let idx = find_row(rows, *v as u32)?;
                *v = pack_kept(SLOT_LOCAL, base + idx);
                Ok(())
            })?;
            if !is_streaming {
                for loc in slot.buf_right[buf_start..].iter_mut() {
                    if *loc != LOC_NONE && (*loc & (LOC_KEPT_BIT | LOC_OPEN_BIT)) == 0 {
                        let idx = find_row(rows, *loc as u32)?;
                        *loc = pack_kept(SLOT_LOCAL, base + idx);
                    }
                }
            }
        }
        slot.tab.clear_frame_dirty();
        self.buf_frame_start = slot.buf_right.len();

        // Amortized compaction of `slot.kept`: prevents dead overwritten rows and
        // text arenas from accumulating across hundreds of right frames into O(|right|) memory.
        let kept_len = slot.kept.len();
        if !join.spec.output().is_empty() && kept_len >= 2 * BATCH_ROWS {
            let tab_live = slot.tab.live_count();
            let mid_live = if is_streaming && is_mid_batch {
                self.emit_right_locs.len()
            } else {
                0
            };
            let baseline = if is_streaming {
                tab_live + mid_live
            } else {
                slot.kept_at_last_compact.max(tab_live)
            };
            let trigger = baseline.saturating_add((baseline / 2).max(2 * BATCH_ROWS));
            if kept_len > trigger {
                unsafe {
                    self.compact_slot_kept(join, slot, is_streaming, is_mid_batch);
                }
            }
        }
        Ok(())
    }

    /// Rebuilds `slot.kept` with only live `SLOT_LOCAL` rows (compacting both row storage and text
    /// arenas). Because compaction is an optimization, any transient allocation failure under a
    /// tight query memory limit leaves `slot.kept` intact and advances `kept_at_last_compact`.
    unsafe fn compact_slot_kept(
        &mut self,
        join: &RangeJoin,
        slot: &mut RangeSlot,
        is_streaming: bool,
        is_mid_batch: bool,
    ) {
        let kept_len = slot.kept.len();
        let kept_u32 = kept_len as u32;
        self.snap_rows.clear();
        let mut collect_oom = false;
        let snap_rows = &mut self.snap_rows;
        slot.tab.visit_kept_rows(SLOT_LOCAL, &mut |r| {
            if !collect_oom && *r < kept_u32 && snap_rows.push(*r).is_err() {
                let _ = take_last_alloc_error();
                collect_oom = true;
            }
        });
        if !collect_oom && !is_streaming {
            for &loc in slot.buf_right.iter() {
                if loc != LOC_NONE && (loc & LOC_KEPT_BIT) != 0 && (loc & LOC_OPEN_BIT) == 0 {
                    let (owner, r) = unpack_kept(loc);
                    if owner == SLOT_LOCAL && r < kept_u32 && snap_rows.push(r).is_err() {
                        let _ = take_last_alloc_error();
                        collect_oom = true;
                        break;
                    }
                }
            }
        } else if !collect_oom && is_streaming && is_mid_batch {
            for &loc in self.emit_right_locs.iter() {
                if loc != LOC_NONE && (loc & LOC_KEPT_BIT) != 0 {
                    let (owner, r) = unpack_kept(loc);
                    if owner == SLOT_LOCAL && r < kept_u32 && snap_rows.push(r).is_err() {
                        let _ = take_last_alloc_error();
                        collect_oom = true;
                        break;
                    }
                }
            }
        }
        if collect_oom {
            slot.kept_at_last_compact = kept_len;
            return;
        }
        if self.dedup_snap_rows(kept_len).is_err() {
            let _ = take_last_alloc_error();
            slot.kept_at_last_compact = kept_len;
            return;
        }
        let unique = self.snap_rows.len();
        if unique == 0 {
            if slot.kept.clear().is_err() {
                let _ = take_last_alloc_error();
            }
            slot.kept_at_last_compact = 0;
            return;
        }
        // Skip copying when < 25% of rows are dead.
        if unique * 4 >= kept_len * 3 {
            slot.kept_at_last_compact = kept_len;
            return;
        }
        let out_cols = join.spec.output();
        let max_col = out_cols.iter().map(|&(c, _)| c as usize).max().unwrap_or(0);
        let build_res = (|| -> KernelResult<KeptRows> {
            // Allocate replacement `slot.kept` on `join.allocator` so kept execution reuse
            // never pins driver-tracker bytes inside `RangeJoin`.
            let mut new_kept = KeptRows::new(out_cols, &[], &join.allocator)?;
            let mut col_map = AcVec::new_in(self.allocator.clone());
            col_map.resize(max_col + 1, ColumnDesc::default())?;
            let mut seq_rows = AcVec::new_in(self.allocator.clone());
            let first_chunk = unique.min(BATCH_ROWS);
            seq_rows.reserve(first_chunk)?;
            for i in 0..first_chunk as u32 {
                seq_rows.push(i)?;
            }
            let mut tmp_batch = RowBatch::new(&self.allocator);
            let mut off = 0usize;
            while off < unique {
                let take = (unique - off).min(BATCH_ROWS);
                tmp_batch.clear();
                // SAFETY: all row indices in `self.snap_rows` are `< kept_len`.
                unsafe {
                    slot.kept.gather(
                        self.snap_rows[off..off + take].iter().copied(),
                        &mut self.addresses,
                        &mut tmp_batch,
                    )?;
                }
                tmp_batch.end(take, None)?;
                let gathered = tmp_batch.columns();
                for (at, &(col, _)) in out_cols.iter().enumerate() {
                    col_map[col as usize] = gathered[at];
                }
                put_rows_into_kept(
                    &mut new_kept,
                    &col_map,
                    &[],
                    &seq_rows[..take],
                    off as u32,
                    &mut self.snap_places,
                    &mut self.snap_selected,
                )?;
                off += take;
            }
            Ok(new_kept)
        })();
        let new_kept = match build_res {
            Ok(k) => k,
            Err(_) => {
                let _ = take_last_alloc_error();
                slot.kept_at_last_compact = kept_len;
                return;
            }
        };
        slot.kept = new_kept;

        let use_direct = unique > 64 && kept_len <= (1 << 20) && {
            if self.snap_remap.len() < kept_len {
                if self.snap_remap.resize(kept_len, 0).is_err() {
                    let _ = take_last_alloc_error();
                    false
                } else {
                    true
                }
            } else {
                true
            }
        };
        if use_direct {
            for (new_idx, &old_row) in self.snap_rows.iter().enumerate() {
                self.snap_remap[old_row as usize] = new_idx as u32;
            }
            let remap = &self.snap_remap[..kept_len];
            slot.tab.visit_kept_rows(SLOT_LOCAL, &mut |r| {
                *r = remap[*r as usize];
            });
            if !is_streaming {
                for loc in slot.buf_right.iter_mut() {
                    if *loc != LOC_NONE && (*loc & LOC_KEPT_BIT) != 0 && (*loc & LOC_OPEN_BIT) == 0
                    {
                        let (owner, r) = unpack_kept(*loc);
                        if owner == SLOT_LOCAL {
                            *loc = pack_kept(SLOT_LOCAL, remap[r as usize]);
                        }
                    }
                }
            } else if is_mid_batch {
                for loc in self.emit_right_locs.iter_mut() {
                    if *loc != LOC_NONE && (*loc & LOC_KEPT_BIT) != 0 {
                        let (owner, r) = unpack_kept(*loc);
                        if owner == SLOT_LOCAL {
                            *loc = pack_kept(SLOT_LOCAL, remap[r as usize]);
                        }
                    }
                }
            }
        } else {
            let live = &self.snap_rows[..unique];
            slot.tab.visit_kept_rows(SLOT_LOCAL, &mut |r| {
                if let Ok(new_idx) = live.binary_search(r) {
                    *r = new_idx as u32;
                }
            });
            if !is_streaming {
                for loc in slot.buf_right.iter_mut() {
                    if *loc != LOC_NONE && (*loc & LOC_KEPT_BIT) != 0 && (*loc & LOC_OPEN_BIT) == 0
                    {
                        let (owner, r) = unpack_kept(*loc);
                        if owner == SLOT_LOCAL {
                            if let Ok(new_idx) = live.binary_search(&r) {
                                *loc = pack_kept(SLOT_LOCAL, new_idx as u32);
                            }
                        }
                    }
                }
            } else if is_mid_batch {
                for loc in self.emit_right_locs.iter_mut() {
                    if *loc != LOC_NONE && (*loc & LOC_KEPT_BIT) != 0 {
                        let (owner, r) = unpack_kept(*loc);
                        if owner == SLOT_LOCAL {
                            if let Ok(new_idx) = live.binary_search(&r) {
                                *loc = pack_kept(SLOT_LOCAL, new_idx as u32);
                            }
                        }
                    }
                }
            }
        }
        slot.kept_at_last_compact = unique;
    }

    /// Deduplicates and sorts `self.snap_rows`, using a reusable dense bitset when `snap_rows`
    /// is large enough and dense within the frame to avoid O(N log N) sorting.
    fn dedup_snap_rows(&mut self, frame_rows: usize) -> KernelResult<()> {
        let len = self.snap_rows.len();
        if len > 256 && frame_rows <= (1 << 20) {
            let mut min_r = u32::MAX;
            let mut max_r = 0u32;
            for &r in self.snap_rows.iter() {
                min_r = min_r.min(r);
                max_r = max_r.max(r);
            }
            let span_words = ((max_r - min_r) as usize / 64) + 1;
            if span_words <= len * 4 && span_words <= 16_384 {
                if self.snap_bitset.len() < span_words {
                    self.snap_bitset.resize(span_words, 0u64)?;
                }
                let bits = &mut self.snap_bitset[..span_words];
                bits.fill(0);
                for &r in self.snap_rows.iter() {
                    let rel = (r - min_r) as usize;
                    bits[rel >> 6] |= 1u64 << (rel & 63);
                }
                self.snap_rows.clear();
                for (w_idx, &word) in bits.iter().enumerate() {
                    let mut w = word;
                    let base = min_r + (w_idx * 64) as u32;
                    while w != 0 {
                        let tz = w.trailing_zeros();
                        self.snap_rows.push(base + tz)?;
                        w &= w - 1;
                    }
                }
                return Ok(());
            }
        }
        dedup_sorted_u32(&mut self.snap_rows);
        Ok(())
    }

    unsafe fn snapshot_locs_into_batch_kept(
        &mut self,
        cols: &[ColumnDesc],
        lasting: &[u8],
    ) -> KernelResult<()> {
        self.snap_rows.clear();
        for &loc in self.emit_right_locs.iter() {
            if loc != LOC_NONE && (loc & LOC_KEPT_BIT) == 0 {
                self.snap_rows.push(loc as u32)?;
            }
        }
        if self.snap_rows.is_empty() {
            return Ok(());
        }
        dedup_sorted_u32(&mut self.snap_rows);
        let base = self.batch_kept.len() as u32;
        put_rows_into_kept(
            &mut self.batch_kept,
            cols,
            lasting,
            &self.snap_rows,
            base,
            &mut self.snap_places,
            &mut self.snap_selected,
        )?;
        for loc in self.emit_right_locs.iter_mut() {
            if *loc != LOC_NONE && (*loc & LOC_KEPT_BIT) == 0 {
                let idx = find_row(&self.snap_rows, *loc as u32)?;
                *loc = pack_kept(SLOT_BATCH, base + idx);
            }
        }
        Ok(())
    }

    // ---- Output Gathering (Phase 0 & Phase 1) ----

    unsafe fn gather_right_output(
        &mut self,
        join: &RangeJoin,
        store: Option<&SpliceStore>,
        slot: &RangeSlot,
        batch: &mut RowBatch,
        append_to_existing: bool,
    ) -> KernelResult<()> {
        if !append_to_existing {
            batch.clear();
        }
        let n = self.emit_right_locs.len();
        if n == 0 {
            add_absent_cols(batch, join.spec.output())?;
            return Ok(());
        }
        if let Some(store) = store {
            std::mem::swap(&mut self.store_locs_scratch, &mut self.emit_right_locs);
            let res = unsafe {
                let ptr = self.store_locs_scratch.as_ptr();
                let len = self.store_locs_scratch.len();
                self.gather_store_locs(join, store, slice::from_raw_parts(ptr, len), batch)
            };
            std::mem::swap(&mut self.store_locs_scratch, &mut self.emit_right_locs);
            return res;
        }

        let all_live = self
            .emit_right_locs
            .iter()
            .all(|&loc| loc == LOC_NONE || (loc & LOC_KEPT_BIT) == 0);
        if all_live
            && self.frame.number().is_some()
            && self.frame.row_count() > 0
            && self.can_gather_frame_direct(join)
        {
            self.direct_frame_rows.clear();
            self.direct_frame_rows.reserve(n)?;
            for &loc in self.emit_right_locs.iter() {
                self.direct_frame_rows
                    .push(if loc == LOC_NONE { NO_ROW } else { loc as u32 })?;
            }
            return unsafe { self.gather_frame_direct(join, slot, batch) };
        }

        if self.frame.number().is_some() {
            let (cols_ptr, cols_len, lasting_ptr, lasting_len) = {
                let c = self.frame.columns();
                let l = self.frame.lasting();
                (c.as_ptr(), c.len(), l.as_ptr(), l.len())
            };
            let cols = unsafe { slice::from_raw_parts(cols_ptr, cols_len) };
            let lasting = unsafe { slice::from_raw_parts(lasting_ptr, lasting_len) };
            unsafe { self.snapshot_locs_into_batch_kept(cols, lasting)? };
        }

        let null_addr = slot.kept.null_row() as u64;
        self.others.clear();
        self.others.add(&slot.kept)?;
        self.others.add(&self.batch_kept)?;
        self.others.end();
        let rows = self.emit_right_locs.iter().map(|&loc| {
            if loc == LOC_NONE {
                null_addr
            } else {
                let (owner, r) = unpack_kept(loc);
                match owner {
                    SLOT_LOCAL => slot.kept.row(r),
                    SLOT_BATCH => self.batch_kept.row(r),
                    _ => null_addr,
                }
            }
        });
        unsafe {
            slot.kept
                .gather_with(rows, &self.others, &mut self.addresses, batch)
        }
    }

    unsafe fn gather_partial_streaming_output(
        &mut self,
        join: &RangeJoin,
        store: Option<&SpliceStore>,
        slot: &RangeSlot,
        batch: &mut RowBatch,
        err: Option<&CellError>,
    ) -> KernelResult<()> {
        let emitted = self.emit_left_rows.len();
        batch.clear();
        batch.copy_rows(&self.emit_left_rows)?;
        for &(col, _) in join.master_cols.iter() {
            let desc = &self.left_cols[col as usize];
            // SAFETY: Java publishes left columns via `ColumnView.ofPicked` / pooled copy, keeping
            // each column's true owner intact while `batch` owns only the picked index array.
            unsafe { batch.select(desc)? };
        }
        unsafe {
            self.gather_right_output(join, store, slot, batch, true)?;
        }
        batch.end(emitted, err)
    }

    fn can_gather_frame_direct(&self, join: &RangeJoin) -> bool {
        let max_row = self.frame.row_count().saturating_sub(1);
        let cols = self.frame.columns();
        let layout = self.batch_kept.layout();
        for (at, &(col, ty)) in join.spec.output().iter().enumerate() {
            let Ok(field) = layout.field(at) else {
                return false;
            };
            if !matches!(field.width, 1 | 2 | 4 | 8)
                || dense_fixed_src(&cols[col as usize], ty, field.width, max_row).is_none()
            {
                return false;
            }
        }
        true
    }

    unsafe fn gather_frame_direct(
        &self,
        join: &RangeJoin,
        slot: &RangeSlot,
        batch: &mut RowBatch,
    ) -> KernelResult<()> {
        let max_row = self.frame.row_count().saturating_sub(1);
        let cols = self.frame.columns();
        let layout = slot.kept.layout();
        let null_row = slot.kept.null_row();
        let rows = &self.direct_frame_rows[..];
        for (at, &(col, ty)) in join.spec.output().iter().enumerate() {
            let desc = &cols[col as usize];
            let field = layout.field(at)?;
            let width = field.width;
            let symbols = if ty == SqlType::SYMBOL {
                desc.symbols
            } else {
                0
            };
            let (src, step_bytes) = dense_fixed_src(desc, ty, width, max_row)
                .ok_or_else(|| KernelError::invalid("non-dense direct frame column"))?;
            let null_ptr = unsafe { null_row.add(field.offset) };
            batch.compute(ty, symbols, |values, _| {
                macro_rules! copy_direct {
                    ($T:ty) => {{
                        let null_v = unsafe { *(null_ptr as *const $T) };
                        let dst_s = values.dense::<$T>(rows.len())?;
                        for (out, &r) in dst_s.iter_mut().zip(rows) {
                            *out = if r == NO_ROW {
                                null_v
                            } else {
                                unsafe { *(src.add(r as usize * step_bytes) as *const $T) }
                            };
                        }
                    }};
                }
                match width {
                    8 => copy_direct!(u64),
                    4 => copy_direct!(u32),
                    2 => copy_direct!(u16),
                    1 => copy_direct!(u8),
                    _ => {
                        return Err(KernelError::invalid(
                            "unsupported direct frame column width",
                        ))
                    }
                }
                Ok(())
            })?;
        }
        Ok(())
    }

    unsafe fn gather_store_locs(
        &mut self,
        join: &RangeJoin,
        store: &SpliceStore,
        locs: &[u64],
        batch: &mut RowBatch,
    ) -> KernelResult<()> {
        if store.chunk_count() == 0 {
            return add_absent_cols(batch, join.spec.output());
        }
        let first_chunk = store.chunk_rows(0);
        let layout = first_chunk.layout();
        let null_addr = first_chunk.null_row() as u64;
        self.addresses.clear();
        self.addresses.reserve(locs.len())?;
        let mut any_failed = false;
        let mut any_texts = false;
        self.others.clear();
        for &loc in locs {
            if loc == LOC_NONE {
                self.addresses.push(null_addr)?;
            } else {
                let (c, r) = unpack_store(loc);
                let chunk = store.chunk_rows(c);
                any_failed |= !chunk.failed().is_empty();
                any_texts |= chunk.text_bytes() > 0;
                self.addresses.push(chunk.row(r))?;
            }
        }
        if any_failed {
            for c in 0..store.chunk_count() {
                let chunk = store.chunk_rows(c);
                if !chunk.failed().is_empty() {
                    self.others.failed.append(chunk.failed())?;
                }
            }
            self.others.end();
        }
        unsafe {
            batch.gather(
                layout,
                &join.store_out_fields,
                &self.addresses,
                store.dictionaries(),
                &self.others.failed,
                false,
            )?;
        }
        if any_texts {
            unsafe { batch.keep_texts()? };
        }
        Ok(())
    }

    // ---- Phase 1 resolution & emission helpers ----

    /// Resolves `p1_active` against ALL predecessor slots `0..self.slot_idx` in O(1) per request
    /// via the cooperative round slot-mask index (eliminating `O(W^2)` predecessor probing).
    fn resolve_against_round_index(&mut self, join: &RangeJoin, my_slot: &RangeSlot) {
        let has_tol = self.has_tolerance;
        let is_store_right = join.is_store_right;
        let pred_mask = (1u64 << self.slot_idx) - 1;
        let mut write = 0usize;
        let len = self.p1_active.len();

        if let KeyMode::Symbol { .. } = self.key_mode {
            // SAFETY: `ensure_round_index()` returned true with `Release`/`Acquire` sync.
            let sym_masks = unsafe { &*join.round_sym_mask.get() };
            for i in 0..len {
                let req_idx = self.p1_active[i] as usize;
                let req = my_slot.open_reqs[req_idx];
                if i + PREFETCH_RESOLVE < len {
                    let pf_req = my_slot.open_reqs[self.p1_active[i + PREFETCH_RESOLVE] as usize];
                    let pf_code = my_slot.open_keys_u64[pf_req.key_idx as usize] as usize;
                    if pf_code < sym_masks.len() {
                        prefetch_ptr(unsafe { sym_masks.as_ptr().add(pf_code) });
                    }
                }
                let code = my_slot.open_keys_u64[req.key_idx as usize] as usize;
                let hit_mask = sym_masks.get(code).copied().unwrap_or(0) & pred_mask;
                if hit_mask != 0 {
                    let pred_idx = (63 - hit_mask.leading_zeros()) as usize;
                    let pred = unsafe { &*join.slots[pred_idx].get() };
                    let (val, ts) = pred.tab.lookup_open(my_slot, req);
                    if val != LOC_NONE && (!has_tol || ts > req.after) {
                        self.p1_resolved[req_idx] = if is_store_right {
                            val
                        } else {
                            pack_kept(pred_idx as u32, unpack_kept(val).1)
                        };
                    }
                } else {
                    self.p1_active[write] = req_idx as u32;
                    write += 1;
                }
            }
            self.p1_active.truncate(write);
            return;
        }

        for i in 0..len {
            let req_idx = self.p1_active[i] as usize;
            let req = my_slot.open_reqs[req_idx];
            if i + PREFETCH_RESOLVE < len {
                let pf_req = my_slot.open_reqs[self.p1_active[i + PREFETCH_RESOLVE] as usize];
                let pf_part = join.part_of_open_req(my_slot, pf_req);
                let pf_rp = unsafe { &*join.round_parts[pf_part].get() };
                pf_rp.tab.prefetch_open(my_slot, pf_req);
            }
            let part = join.part_of_open_req(my_slot, req);
            let rp = unsafe { &*join.round_parts[part].get() };
            let (raw_mask, _) = rp.tab.lookup_open(my_slot, req);
            let hit_mask = if raw_mask == LOC_NONE {
                0
            } else {
                raw_mask & pred_mask
            };
            if hit_mask != 0 {
                let pred_idx = (63 - hit_mask.leading_zeros()) as usize;
                let pred = unsafe { &*join.slots[pred_idx].get() };
                let (val, ts) = pred.tab.lookup_open(my_slot, req);
                if val != LOC_NONE && (!has_tol || ts > req.after) {
                    self.p1_resolved[req_idx] = if is_store_right {
                        val
                    } else {
                        pack_kept(pred_idx as u32, unpack_kept(val).1)
                    };
                }
            } else {
                self.p1_active[write] = req_idx as u32;
                write += 1;
            }
        }
        self.p1_active.truncate(write);
    }

    /// Resolves `p1_active` against the partitioned cross-round carry tables (`carry_parts[0..P]`).
    fn resolve_against_carry(&mut self, join: &RangeJoin, my_slot: &RangeSlot) {
        let has_tol = self.has_tolerance;
        let is_store_right = join.is_store_right;
        let mut write = 0usize;
        let len = self.p1_active.len();
        for i in 0..len {
            let req_idx = self.p1_active[i] as usize;
            let req = my_slot.open_reqs[req_idx];
            if i + PREFETCH_RESOLVE < len {
                let pf_req = my_slot.open_reqs[self.p1_active[i + PREFETCH_RESOLVE] as usize];
                let pf_part = join.part_of_open_req(my_slot, pf_req);
                let pf_cp = unsafe { &*join.carry_parts[pf_part].get() };
                let pf_base = join.sym_part_range(pf_part).0;
                pf_cp.tab.prefetch_open_in_stripe(my_slot, pf_req, pf_base);
            }
            let part = join.part_of_open_req(my_slot, req);
            let cp = unsafe { &*join.carry_parts[part].get() };
            let sym_base = join.sym_part_range(part).0;
            let (val, ts) = cp.tab.lookup_open_in_stripe(my_slot, req, sym_base);
            if val != LOC_NONE {
                if !has_tol || ts > req.after {
                    self.p1_resolved[req_idx] = if is_store_right {
                        val
                    } else {
                        pack_kept(SLOT_CARRY_BASE + part as u32, unpack_kept(val).1)
                    };
                }
            } else {
                self.p1_active[write] = req_idx as u32;
                write += 1;
            }
        }
        self.p1_active.truncate(write);
    }

    fn resolve_against_table(
        &mut self,
        my_slot: &RangeSlot,
        pred_tab: &RangeTable,
        pred_owner: u32,
        is_store_right: bool,
    ) {
        let has_tol = self.has_tolerance;
        let mut write = 0usize;
        let len = self.p1_active.len();
        for i in 0..len {
            let req_idx = self.p1_active[i] as usize;
            let req = my_slot.open_reqs[req_idx];
            if i + PREFETCH_RESOLVE < len {
                let pf_req = my_slot.open_reqs[self.p1_active[i + PREFETCH_RESOLVE] as usize];
                pred_tab.prefetch_open(my_slot, pf_req);
            }
            let (val, ts) = pred_tab.lookup_open(my_slot, req);
            if val != LOC_NONE {
                if !has_tol || ts > req.after {
                    self.p1_resolved[req_idx] = if is_store_right {
                        val
                    } else {
                        pack_kept(pred_owner, unpack_kept(val).1)
                    };
                }
            } else {
                self.p1_active[write] = req_idx as u32;
                write += 1;
            }
        }
        self.p1_active.truncate(write);
    }

    fn prepare_prefix_scan(&mut self, my_slot: &RangeSlot, prefix_end: i64) -> KernelResult<()> {
        self.prefix_tab
            .reset(self.key_mode, self.has_tolerance, &self.allocator)?;
        self.prefix_remaining = 0;
        self.prefix_min_after = i64::MAX;
        for &req_u32 in self.p1_active.iter() {
            let req = my_slot.open_reqs[req_u32 as usize];
            if self.has_tolerance && req.after >= prefix_end {
                continue;
            }
            if self.has_tolerance && req.after < self.prefix_min_after {
                self.prefix_min_after = req.after;
            }
            match &mut self.prefix_tab {
                RangeTable::Symbol(t) => {
                    let c = my_slot.open_keys_u64[req.key_idx as usize] as usize;
                    if t.get(c).0 == LOC_NONE {
                        t.put(c, LOC_OPEN_BIT, NULL_TIME)?;
                        self.prefix_remaining += 1;
                    }
                }
                RangeTable::U64(t) => {
                    let k = my_slot.open_keys_u64[req.key_idx as usize];
                    if t.get(k).0 == LOC_NONE {
                        t.put(k, LOC_OPEN_BIT, NULL_TIME)?;
                        self.prefix_remaining += 1;
                    }
                }
                RangeTable::U128(t) => {
                    let (k0, k1) = my_slot.open_keys_u128[req.key_idx as usize];
                    if t.get(k0, k1).0 == LOC_NONE {
                        t.put(k0, k1, LOC_OPEN_BIT, NULL_TIME)?;
                        self.prefix_remaining += 1;
                    }
                }
                RangeTable::Bytes(t) => {
                    let m = my_slot.open_keys_meta[req.key_idx as usize];
                    let bytes =
                        &my_slot.open_keys_bytes[m.off as usize..m.off as usize + m.len as usize];
                    if t.get(bytes, m.hash).0 == LOC_NONE {
                        t.put(bytes, m.hash, LOC_OPEN_BIT, NULL_TIME)?;
                        self.prefix_remaining += 1;
                    }
                }
                RangeTable::Empty => {}
            }
        }
        Ok(())
    }

    fn apply_prefix_results(&mut self, my_slot: &RangeSlot) {
        let has_tol = self.has_tolerance;
        for &req_u32 in self.p1_active.iter() {
            let req_idx = req_u32 as usize;
            let req = my_slot.open_reqs[req_idx];
            let (val, ts) = self.prefix_tab.lookup_open(my_slot, req);
            if val != LOC_NONE && val != LOC_OPEN_BIT && (!has_tol || ts > req.after) {
                self.p1_resolved[req_idx] = val;
            }
        }
        self.p1_active.clear();
    }

    #[allow(clippy::too_many_arguments)]
    unsafe fn emit_phase1_batch(
        &mut self,
        join: &RangeJoin,
        store: Option<&SpliceStore>,
        my_slot: &RangeSlot,
        start: usize,
        end: usize,
        batch: &mut RowBatch,
        err: Option<&CellError>,
    ) -> KernelResult<()> {
        let take = end - start;
        batch.clear();
        unsafe {
            my_slot
                .open_left
                .gather((start as u32)..(end as u32), &mut self.addresses, batch)?;
        }
        if let Some(store) = store {
            self.emit_right_locs.clear();
            self.emit_right_locs.reserve(take)?;
            for r in start..end {
                let resolved = if !self.is_ordered {
                    self.p1_resolved[r]
                } else {
                    let loc = my_slot.buf_right[r];
                    if loc != LOC_NONE && (loc & LOC_OPEN_BIT) != 0 {
                        self.p1_resolved[(loc & !LOC_OPEN_BIT) as usize]
                    } else {
                        loc
                    }
                };
                self.emit_right_locs.push(resolved)?;
            }
            std::mem::swap(&mut self.store_locs_scratch, &mut self.emit_right_locs);
            let res = unsafe {
                let ptr = self.store_locs_scratch.as_ptr();
                let len = self.store_locs_scratch.len();
                self.gather_store_locs(join, store, slice::from_raw_parts(ptr, len), batch)
            };
            std::mem::swap(&mut self.store_locs_scratch, &mut self.emit_right_locs);
            res?;
            return batch.end(take, err);
        }

        let null_addr = my_slot.kept.null_row() as u64;
        self.others.clear();
        for p in 0..=self.slot_idx {
            let s = unsafe { &*join.slots[p].get() };
            self.others.add(&s.kept)?;
        }
        if join.has_carry {
            for p in 0..join.part_count {
                let cp = unsafe { &*join.carry_parts[p].get() };
                if !cp.kept.is_empty() {
                    self.others.add(&cp.kept)?;
                }
            }
        }
        if !self.prefix_kept.is_empty() {
            self.others.add(&self.prefix_kept)?;
        }
        self.others.end();

        self.emit_right_locs.clear();
        self.emit_right_locs.reserve(take)?;
        for r in start..end {
            let loc = if !self.is_ordered {
                self.p1_resolved[r]
            } else {
                let raw = my_slot.buf_right[r];
                if raw != LOC_NONE && (raw & LOC_OPEN_BIT) != 0 {
                    self.p1_resolved[(raw & !LOC_OPEN_BIT) as usize]
                } else {
                    raw
                }
            };
            let addr = if loc == LOC_NONE {
                null_addr
            } else {
                let (owner, row) = unpack_kept(loc);
                match owner {
                    SLOT_LOCAL => my_slot.kept.row(row),
                    SLOT_PREFIX => self.prefix_kept.row(row),
                    carry_owner
                        if carry_owner >= SLOT_CARRY_BASE
                            && ((carry_owner - SLOT_CARRY_BASE) as usize) < join.part_count =>
                    {
                        let p = (carry_owner - SLOT_CARRY_BASE) as usize;
                        let cp = unsafe { &*join.carry_parts[p].get() };
                        cp.kept.row(row)
                    }
                    slot_id if (slot_id as usize) < join.round_width => {
                        let s = unsafe { &*join.slots[slot_id as usize].get() };
                        s.kept.row(row)
                    }
                    _ => null_addr,
                }
            };
            self.emit_right_locs.push(addr)?;
        }
        let rows = self.emit_right_locs.iter().copied();
        unsafe {
            my_slot
                .kept
                .gather_with(rows, &self.others, &mut self.addresses, batch)?;
        }
        batch.end(take, err)
    }

    // ---- Left / Right key decoding ----

    unsafe fn decode_left_keys(
        &mut self,
        join: &RangeJoin,
        table: Option<&Table>,
        columns: &[ColumnDesc],
        rows: usize,
    ) -> KernelResult<Option<CellError>> {
        let left_keys = join.spec.keys().left();
        let parts = join.spec.keys().parts();
        let right_syms = join.right_symbols(table);
        self.l_valid.clear();
        self.l_valid.resize(rows, 1)?;

        match self.key_mode {
            KeyMode::Symbol { sym_count, is_null_equal }
            | KeyMode::U64Symbol { sym_count, is_null_equal } => {
                self.l_u64.clear();
                self.l_u64.resize(rows, 0)?;
                let desc = &columns[left_keys[0] as usize];
                let null_key = sym_count as u64;
                if let Some(raw) = dense_symbol_slice(desc, rows) {
                    if desc.symbols != 0 {
                        if let Some(own) = unsafe { Symbols::at(desc.symbols) }? {
                            self.sym_translations[0].begin();
                            let mut syms = SymbolKeys::Mapped(right_syms);
                            unsafe { self.sym_translations[0].read(0, raw, &own, &mut syms)? };
                            let codes = self.sym_translations[0].keys().unwrap_or(raw);
                            for (i, &c) in codes.iter().enumerate() {
                                if c < sym_count {
                                    self.l_u64[i] = c as u64;
                                } else if is_null_equal && c == NULL_SYMBOL_CODE {
                                    self.l_u64[i] = null_key;
                                } else {
                                    self.l_valid[i] = 0;
                                }
                            }
                            return Ok(None);
                        }
                    }
                }
                unsafe { self.key_readers[0].read(desc, 0, rows, self.tier)? };
                let failure = self.key_readers[0]
                    .errors()
                    .iter()
                    .min_by_key(|e| e.row)
                    .copied();
                let valid = failure.map_or(rows, |e| e.row as usize);
                let raw = &self.key_readers[0].vector().values::<u32>()?[..valid];
                self.sym_translations[0].begin();
                if let Some(own) = self.key_readers[0].vector().symbols() {
                    let mut syms = SymbolKeys::Mapped(right_syms);
                    unsafe { self.sym_translations[0].read(0, raw, own, &mut syms)? };
                }
                let codes = self.sym_translations[0].keys().unwrap_or(raw);
                for (i, &c) in codes.iter().enumerate() {
                    if c < sym_count {
                        self.l_u64[i] = c as u64;
                    } else if is_null_equal && c == NULL_SYMBOL_CODE {
                        self.l_u64[i] = null_key;
                    } else {
                        self.l_valid[i] = 0;
                    }
                }
                Ok(failure)
            }
            KeyMode::U64 { ty, is_null_equal } => {
                self.l_u64.clear();
                self.l_u64.resize(rows, 0)?;
                let desc = &columns[left_keys[0] as usize];
                if let Some((ptr, width, _)) = dense_u64_slice(desc, ty, rows) {
                    for i in 0..rows {
                        let k = unsafe { read_u64_at(ptr.add(i * width), ty) };
                        self.l_u64[i] = k;
                        if !is_null_equal && is_u64_null(ty, k) {
                            self.l_valid[i] = 0;
                        }
                    }
                    return Ok(None);
                }
                let src_ty =
                    unsafe { read_key_col(&mut self.key_readers[0], desc, 0, rows, self.tier)? };
                let failure = self.key_readers[0]
                    .errors()
                    .iter()
                    .min_by_key(|e| e.row)
                    .copied();
                let valid = failure.map_or(rows, |e| e.row as usize);
                self.decode_u64_from_reader(0, ty, src_ty, is_null_equal, valid, false)?;
                Ok(failure)
            }
            KeyMode::U128 {
                is_pair,
                ty0,
                null_eq0,
                sym_count0,
                ty1,
                null_eq1,
                sym_count1,
            } => {
                self.l_u128.clear();
                self.l_u128.resize_with(rows, || (0, 0))?;
                if !is_pair {
                    let desc = &columns[left_keys[0] as usize];
                    unsafe { self.key_readers[0].read(desc, 0, rows, self.tier)? };
                    let failure = self.key_readers[0]
                        .errors()
                        .iter()
                        .min_by_key(|e| e.row)
                        .copied();
                    let valid = failure.map_or(rows, |e| e.row as usize);
                    let vals = self.key_readers[0].vector().values::<[u64; 2]>()?;
                    for i in 0..valid {
                        let v = vals[i];
                        self.l_u128[i] = (v[0], v[1]);
                        if !null_eq0 && v == [i64::MIN as u64; 2] {
                            self.l_valid[i] = 0;
                        }
                    }
                    return Ok(failure);
                }
                let mut failure: Option<CellError> = None;
                for (k, (&col, (ty, null_eq, sym_count))) in left_keys
                    .iter()
                    .zip([(ty0, null_eq0, sym_count0), (ty1, null_eq1, sym_count1)])
                    .enumerate()
                {
                    let desc = &columns[col as usize];
                    let src_ty = unsafe {
                        read_key_col(&mut self.key_readers[k], desc, k as u32, rows, self.tier)?
                    };
                    failure = first_error(failure, self.key_readers[k].errors());
                    let valid = failure.map_or(rows, |e| e.row as usize);
                    if ty == SqlType::SYMBOL {
                        let raw = &self.key_readers[k].vector().values::<u32>()?[..valid];
                        self.sym_translations[k].begin();
                        if let Some(own) = self.key_readers[k].vector().symbols() {
                            let mut syms = SymbolKeys::Mapped(right_syms);
                            unsafe { self.sym_translations[k].read(k, raw, own, &mut syms)? };
                        }
                        let codes = self.sym_translations[k].keys().unwrap_or(raw);
                        for (i, &c) in codes.iter().enumerate() {
                            let mapped = if c < sym_count {
                                c as u64
                            } else if null_eq && c == NULL_SYMBOL_CODE {
                                sym_count as u64
                            } else {
                                self.l_valid[i] = 0;
                                0
                            };
                            if k == 0 {
                                self.l_u128[i].0 = mapped;
                            } else {
                                self.l_u128[i].1 = mapped;
                            }
                        }
                    } else {
                        self.decode_u64_from_reader(k, ty, src_ty, null_eq, valid, true)?;
                        for i in 0..valid {
                            if self.r_valid[i] == 0 {
                                self.l_valid[i] = 0;
                            } else if k == 0 {
                                self.l_u128[i].0 = self.r_u64[i];
                            } else {
                                self.l_u128[i].1 = self.r_u64[i];
                            }
                        }
                    }
                }
                Ok(failure)
            }
            KeyMode::Bytes => {
                self.l_bytes.clear();
                self.l_bytes_meta.clear();
                self.l_bytes_meta
                    .resize(rows, BytesKeyRef { hash: 0, off: 0, len: 0 })?;
                let mut failure: Option<CellError> = None;
                for (k, &col) in left_keys.iter().enumerate() {
                    let desc = &columns[col as usize];
                    unsafe {
                        read_key_col(&mut self.key_readers[k], desc, k as u32, rows, self.tier)?;
                    }
                    failure = first_error(failure, self.key_readers[k].errors());
                }
                let valid_rows = failure.map_or(rows, |e| e.row as usize);
                for (k, &part) in parts.iter().enumerate() {
                    if part.ty == SqlType::SYMBOL && right_syms.get(k).is_some_and(Option::is_some)
                    {
                        let raw = &self.key_readers[k].vector().values::<u32>()?[..valid_rows];
                        self.sym_translations[k].begin();
                        if let Some(own) = self.key_readers[k].vector().symbols() {
                            let mut syms = SymbolKeys::Mapped(right_syms);
                            unsafe { self.sym_translations[k].read(k, raw, own, &mut syms)? };
                        }
                    }
                }
                for i in 0..valid_rows {
                    let start = self.l_bytes.len();
                    let mut ok = true;
                    for (k, &part) in parts.iter().enumerate() {
                        let src_ty = SqlType::of(columns[left_keys[k] as usize].ty);
                        let sym_count = right_syms
                            .get(k)
                            .and_then(Option::as_ref)
                            .map(|t| t.symbols().count());
                        let translated = sym_count.and_then(|_| self.sym_translations[k].keys());
                        if !unsafe {
                            append_column_key_bytes(
                                &self.key_readers[k],
                                i,
                                part,
                                src_ty,
                                translated,
                                sym_count,
                                &mut self.l_bytes,
                            )?
                        } {
                            ok = false;
                            break;
                        }
                    }
                    if ok {
                        let len = u32::try_from(self.l_bytes.len() - start)
                            .map_err(|_| KernelError::query("left key too large"))?;
                        let off = u32::try_from(start)
                            .map_err(|_| KernelError::query("left key arena overflow"))?;
                        let hash = hash_bytes(&self.l_bytes[start..]);
                        self.l_bytes_meta[i] = BytesKeyRef { hash, off, len };
                    } else {
                        self.l_bytes.truncate(start);
                        self.l_valid[i] = 0;
                    }
                }
                Ok(failure)
            }
        }
    }

    fn decode_u64_from_reader(
        &mut self,
        reader_idx: usize,
        ty: SqlType,
        src_ty: SqlType,
        is_null_equal: bool,
        rows: usize,
        into_r: bool,
    ) -> KernelResult<()> {
        let (dst, valid) = if into_r {
            self.r_u64.clear();
            self.r_u64.resize(rows, 0)?;
            self.r_valid.clear();
            self.r_valid.resize(rows, 1)?;
            (&mut self.r_u64, &mut self.r_valid)
        } else {
            (&mut self.l_u64, &mut self.l_valid)
        };
        let vec = self.key_readers[reader_idx].vector();
        macro_rules! read_cast {
            ($T:ty, $conv:expr) => {{
                let vals = vec.values::<$T>()?;
                for i in 0..rows {
                    let v: u64 = $conv(vals[i]);
                    dst[i] = v;
                    if !is_null_equal && is_u64_null(ty, v) {
                        valid[i] = 0;
                    }
                }
            }};
        }
        match ty.tag() {
            tag::BOOLEAN | tag::BYTE | tag::GEOBYTE => read_cast!(i8, |v: i8| v as i64 as u64),
            tag::SHORT | tag::GEOSHORT => read_cast!(i16, |v: i16| v as i64 as u64),
            tag::CHAR => read_cast!(u16, |v: u16| v as u64),
            tag::INT | tag::GEOINT => read_cast!(i32, |v: i32| v as i64 as u64),
            tag::IPV4 => read_cast!(u32, |v: u32| v as u64),
            tag::TIMESTAMP => {
                let vals = vec.values::<i64>()?;
                for i in 0..rows {
                    let raw = vals[i];
                    if raw == NULL_TIME {
                        dst[i] = NULL_TIME as u64;
                        if !is_null_equal {
                            valid[i] = 0;
                        }
                    } else if let Some(c) = convert_timestamp_key(raw, src_ty, ty) {
                        dst[i] = c as u64;
                    } else {
                        valid[i] = 0;
                    }
                }
            }
            tag::LONG | tag::DATE | tag::GEOLONG => read_cast!(u64, |v: u64| v),
            _ => {
                return Err(KernelError::invalid(format!(
                    "unexpected U64 key type {ty}"
                )));
            }
        }
        Ok(())
    }

    #[allow(clippy::too_many_arguments)]
    unsafe fn decode_right_u128_chunk(
        &mut self,
        cols: &[ColumnDesc],
        right_keys: &[u32],
        chunk: usize,
        take: usize,
        is_pair: bool,
        p0: (SqlType, bool, u32),
        p1: (SqlType, bool, u32),
    ) -> KernelResult<()> {
        self.r_u128.clear();
        self.r_u128.resize_with(take, || (0, 0))?;
        self.r_valid.clear();
        self.r_valid.resize(take, 1)?;
        if !is_pair {
            let sub = column_from(&cols[right_keys[0] as usize], chunk)?;
            unsafe { self.key_readers[0].read(&sub, 0, take, self.tier)? };
            let vals = self.key_readers[0].vector().values::<[u64; 2]>()?;
            for i in 0..take {
                let v = vals[i];
                self.r_u128[i] = (v[0], v[1]);
                if !p0.1 && v == [i64::MIN as u64; 2] {
                    self.r_valid[i] = 0;
                }
            }
            return Ok(());
        }
        for (k, (&col, (ty, null_eq, sym_count))) in right_keys.iter().zip([p0, p1]).enumerate() {
            let sub = column_from(&cols[col as usize], chunk)?;
            let src_ty =
                unsafe { read_key_col(&mut self.key_readers[k], &sub, k as u32, take, self.tier)? };
            if ty == SqlType::SYMBOL {
                let raw = self.key_readers[k].vector().values::<u32>()?;
                for i in 0..take {
                    let c = raw[i];
                    let mapped = if c < sym_count {
                        c as u64
                    } else if null_eq && c == NULL_SYMBOL_CODE {
                        sym_count as u64
                    } else {
                        self.r_valid[i] = 0;
                        0
                    };
                    if k == 0 {
                        self.r_u128[i].0 = mapped;
                    } else {
                        self.r_u128[i].1 = mapped;
                    }
                }
            } else {
                if k == 1 {
                    self.r_valid_saved.clear();
                    self.r_valid_saved
                        .extend_from_slice(&self.r_valid[..take])?;
                }
                self.decode_u64_from_reader(k, ty, src_ty, null_eq, take, true)?;
                for i in 0..take {
                    if k == 1 && self.r_valid_saved[i] == 0 {
                        self.r_valid[i] = 0;
                    }
                    if self.r_valid[i] != 0 {
                        if k == 0 {
                            self.r_u128[i].0 = self.r_u64[i];
                        } else {
                            self.r_u128[i].1 = self.r_u64[i];
                        }
                    }
                }
            }
        }
        Ok(())
    }
}

fn add_absent_cols(batch: &mut RowBatch, cols: &[(u32, SqlType)]) -> KernelResult<()> {
    for &(_, ty) in cols {
        batch.add(ColumnDesc {
            layout: layout::ABSENT,
            ty: ty.code(),
            ..ColumnDesc::default()
        })?;
    }
    Ok(())
}

/// Copies `err` (including any out-of-line payload bytes) into `dst` so its `data` pointer
/// remains valid independently of the source `ColumnReader` or `SpliceStore`.
unsafe fn own_cell_error(dst: &mut CellErrors, err: CellError) -> KernelResult<CellError> {
    dst.clear();
    // SAFETY: forwarded to caller.
    unsafe { dst.push(err)? };
    Ok(dst.records()[0])
}

fn emit_empty_error(
    batch: &mut RowBatch,
    cols: &[(u32, SqlType)],
    err: &CellError,
) -> KernelResult<()> {
    batch.clear();
    add_absent_cols(batch, cols)?;
    batch.end(0, Some(err))
}

fn emit_packed_error(batch: &mut RowBatch, join: &RangeJoin, err: &CellError) -> KernelResult<()> {
    batch.clear();
    add_absent_cols(batch, &join.master_cols)?;
    add_absent_cols(batch, join.spec.output())?;
    batch.end(0, Some(err))
}

fn put_rows_into_kept(
    kept: &mut KeptRows,
    cols: &[ColumnDesc],
    lasting: &[u8],
    rows: &[u32],
    base: u32,
    places: &mut AcVec<u32>,
    selected: &mut Option<Box<RowBatch, QdbAllocator>>,
) -> KernelResult<()> {
    places.clear();
    places.reserve(rows.len())?;
    for i in 0..rows.len() as u32 {
        places.push(base + i)?;
    }
    let new_len = base as usize + rows.len();
    unsafe {
        kept.put(cols, rows, selected, (places, new_len), lasting)?;
    }
    kept.keep_texts(places.iter().copied())
}

/// Helper for tests: converts a left-unit timestamp border into the exact right-unit
/// inclusive upper bound for ASOF (`NotAfter`) or LT (`Before`).
#[cfg(test)]
#[inline(always)]
pub fn right_bound_of(clocks: Clocks, nearest: Nearest, left_border: i64) -> i64 {
    let fine = clocks.fine(left_border);
    match nearest {
        Nearest::NotAfter => clocks.through(fine),
        Nearest::Before => clocks.before(fine),
    }
}

#[cfg(test)]
mod scaling_tests {
    use super::*;
    use crate::allocator::TestAllocatorState;
    use crate::kernel::key_columns::KeyPart;
    use crate::kernel::progress::Progress;
    use crate::kernel::time::reach::Reach;
    use crate::kernel::time::table::frames::FrameDesc;
    use crate::kernel::time::table::search::TableParts;
    use crate::kernel::time::table::TableAsofDriver;
    use std::collections::HashMap;
    use std::thread;

    const MICRO: SqlType = SqlType::TIMESTAMP_MICRO;

    fn dense_col<T>(ty: SqlType, slice: &[T]) -> ColumnDesc {
        ColumnDesc {
            layout: layout::FIXED,
            ty: ty.code(),
            data: slice.as_ptr() as u64,
            data_size: std::mem::size_of_val(slice) as u64,
            identity_start: 0,
            identity_step: 1,
            ..ColumnDesc::default()
        }
    }

    #[test]
    fn phase1_round_index_and_parallel_carry_fold_match_exact_oracle() {
        // Exercises 2 rounds x 8 slots (total 16 ranges) with cooperative round-index Phase 1
        // (`OpenHashTab::part_bits` + `build_round_index_partition`), parallel carry fold
        // (`FOLD_TASK_BASE + p`), and `advance_round` across 4 real OS threads.
        let tas = TestAllocatorState::new();
        {
            let alloc = tas.allocator();
            let total_ranges = 16usize;
            let round_w = 8usize;
            let rows_per_range = 600usize;
            let r_rows = total_ranges * rows_per_range;
            let n_keys = 400usize;
            let r_ts: Vec<i64> = (0..r_rows as i64).map(|i| 1_000 + i).collect();
            let r_keys: Vec<i64> = (0..r_rows)
                .map(|i| {
                    let s = i / rows_per_range;
                    let j = i % rows_per_range;
                    if s == 0 {
                        (j % n_keys) as i64
                    } else if j.is_multiple_of(5) {
                        ((s * 31 + j) % n_keys) as i64
                    } else {
                        100_000 + (s * rows_per_range + j) as i64
                    }
                })
                .collect();
            let r_vals: Vec<i64> = (0..r_rows as i64).map(|i| i * 7 + 3).collect();

            let frames = [FrameDesc {
                first_time: 1_000,
                last_time: 1_000 + r_rows as i64 - 1,
                rows: r_rows as u64,
                is_exact: 1,
            }];
            let table = unsafe { Table::new(&frames, &[], &alloc) }.unwrap();
            let tspec = Arc::try_new_in(
                TableSpec::new(
                    TableParts {
                        output: &[(2, SqlType::LONG)],
                        time: (0, MICRO),
                        keys: &[KeyPart { ty: SqlType::LONG, is_null_equal: false }],
                        left_keys: &[1],
                        right_keys: &[1],
                        check: None,
                        is_filtered: false,
                    },
                    &alloc,
                )
                .unwrap(),
                alloc.clone(),
            )
            .unwrap();
            let asof = AsofParts {
                nearest: Nearest::NotAfter,
                time: (0, MICRO),
                before: Reach::Constant(0),
                tolerance: Some(5_000),
                check: None,
            };
            let mut join = RangeJoin::new(
                &tspec,
                asof,
                &[(0, MICRO), (1, SqlType::LONG)],
                round_w,
                true,
                false,
                false,
                &alloc,
            )
            .unwrap();
            join.reset_table(&table, true, false, NULL_TIME, round_w)
                .unwrap();

            let l_per_range = 400usize;
            let mut l_ts = Vec::with_capacity(total_ranges);
            let mut l_keys = Vec::with_capacity(total_ranges);
            for r_idx in 0..total_ranges {
                let base = 1_000 + (r_idx * rows_per_range) as i64;
                let ts_v: Vec<i64> = (0..l_per_range)
                    .map(|j| base + (j * rows_per_range / l_per_range) as i64)
                    .collect();
                let k_v: Vec<i64> = (0..l_per_range)
                    .map(|j| {
                        if j.is_multiple_of(50) {
                            i64::MIN
                        } else {
                            ((j * 13 + r_idx) % (n_keys + 50)) as i64
                        }
                    })
                    .collect();
                l_ts.push(ts_v);
                l_keys.push(k_v);
            }

            // Build exact scalar oracle in O(r_rows + l_rows) with a HashMap.
            let mut oracle_map: HashMap<i64, (i64, i64)> = HashMap::new();
            let mut r_pos = 0usize;
            let mut expected: Vec<Vec<i64>> = Vec::with_capacity(total_ranges);
            for r_idx in 0..total_ranges {
                let mut exp_range = Vec::with_capacity(l_per_range);
                for j in 0..l_per_range {
                    let lt = l_ts[r_idx][j];
                    let lk = l_keys[r_idx][j];
                    while r_pos < r_rows && r_ts[r_pos] <= lt {
                        oracle_map.insert(r_keys[r_pos], (r_ts[r_pos], r_vals[r_pos]));
                        r_pos += 1;
                    }
                    let rv = if lk == i64::MIN {
                        i64::MIN
                    } else if let Some(&(rt, val)) = oracle_map.get(&lk) {
                        if lt - rt <= 5_000 {
                            val
                        } else {
                            i64::MIN
                        }
                    } else {
                        i64::MIN
                    };
                    exp_range.push(rv);
                }
                expected.push(exp_range);
            }

            let r_descs = [
                dense_col(MICRO, &r_ts),
                dense_col(SqlType::LONG, &r_keys),
                dense_col(SqlType::LONG, &r_vals),
            ];
            let lasting = [1u8; 3];
            let mut actual: Vec<Vec<i64>> = vec![Vec::new(); total_ranges];

            for round in 0..2 {
                let base = round * round_w;
                if round > 0 {
                    // Parallel carry fold (`FOLD_TASK_BASE + p`) on 4 threads!
                    let p_count = join.part_count;
                    thread::scope(|sc| {
                        let join = &join;
                        let table = &table;
                        let alloc = &alloc;
                        for t in 0..4 {
                            sc.spawn(move || {
                                let mut drv = RangeDriver::new(join, alloc).unwrap();
                                let mut out = RowBatch::new(alloc);
                                for p in (t..p_count).step_by(4) {
                                    drv.begin_phase1(join, FOLD_TASK_BASE + p).unwrap();
                                    let st = unsafe {
                                        drv.step_phase1(join, Some(table), None, &mut out).unwrap()
                                    };
                                    assert_eq!(st, STEP_DONE);
                                }
                            });
                        }
                    });
                    join.advance_round(round_w).unwrap();
                }

                // Phase 0 on 4 threads
                let phase0_out: Vec<(usize, Vec<i64>)> = thread::scope(|sc| {
                    let join = &join;
                    let table = &table;
                    let r_descs = &r_descs;
                    let l_ts = &l_ts;
                    let l_keys = &l_keys;
                    let alloc = &alloc;
                    let mut hs = Vec::new();
                    for t in 0..4 {
                        hs.push(sc.spawn(move || {
                            let mut drv = RangeDriver::new(join, alloc).unwrap();
                            let mut out = RowBatch::new(alloc);
                            let mut collected = Vec::new();
                            for s in (t..round_w).step_by(4) {
                                let r_idx = base + s;
                                let r_from = if r_idx == 0 {
                                    i64::MIN
                                } else {
                                    1_000 + (r_idx * rows_per_range) as i64 - 1
                                };
                                let r_to = 1_000 + ((r_idx + 1) * rows_per_range) as i64 - 1;
                                drv.begin_phase0(
                                    join,
                                    Some(table),
                                    None,
                                    s,
                                    r_from,
                                    r_to,
                                    r_idx == 0,
                                    r_idx + 1 == total_ranges,
                                )
                                .unwrap();
                                let mut vals = Vec::new();
                                let ld = [
                                    dense_col(MICRO, &l_ts[r_idx]),
                                    dense_col(SqlType::LONG, &l_keys[r_idx]),
                                ];
                                unsafe {
                                    drv.begin_batch(join, Some(table), &ld, l_per_range)
                                        .unwrap()
                                };
                                loop {
                                    let st = unsafe {
                                        drv.step_batch(join, Some(table), None, &mut out).unwrap()
                                    };
                                    if st == STEP_NEED_FRAME {
                                        unsafe {
                                            drv.open_frame(
                                                join,
                                                table,
                                                FrameRows {
                                                    columns: r_descs,
                                                    rows: r_rows,
                                                    lasting: &lasting,
                                                    passing: None,
                                                    is_decided: true,
                                                },
                                            )
                                            .unwrap();
                                        }
                                    } else {
                                        if st == STEP_HAS_DIRECT_OUTPUT {
                                            let c = out.columns()[0];
                                            let slice = unsafe {
                                                std::slice::from_raw_parts(
                                                    c.data as *const i64,
                                                    out.rows(),
                                                )
                                            };
                                            vals.extend_from_slice(slice);
                                        }
                                        break;
                                    }
                                }
                                loop {
                                    let st = unsafe {
                                        drv.finish_phase0(join, Some(table), None).unwrap()
                                    };
                                    if st == STEP_NEED_FRAME {
                                        unsafe {
                                            drv.open_frame(
                                                join,
                                                table,
                                                FrameRows {
                                                    columns: r_descs,
                                                    rows: r_rows,
                                                    lasting: &lasting,
                                                    passing: None,
                                                    is_decided: true,
                                                },
                                            )
                                            .unwrap();
                                        }
                                    } else {
                                        break;
                                    }
                                }
                                if !vals.is_empty() {
                                    collected.push((r_idx, vals));
                                }
                            }
                            collected
                        }));
                    }
                    hs.into_iter().flat_map(|h| h.join().unwrap()).collect()
                });
                for (r_idx, vals) in phase0_out {
                    actual[r_idx] = vals;
                }

                // Phase 1 on 4 threads (uses cooperative round_parts + partitioned carry_parts)
                let phase1_out: Vec<(usize, Vec<i64>)> = thread::scope(|sc| {
                    let join = &join;
                    let table = &table;
                    let alloc = &alloc;
                    let mut hs = Vec::new();
                    for t in 0..4 {
                        hs.push(sc.spawn(move || {
                            let mut drv = RangeDriver::new(join, alloc).unwrap();
                            let mut out = RowBatch::new(alloc);
                            let mut collected = Vec::new();
                            for s in (t..round_w).step_by(4) {
                                let r_idx = base + s;
                                drv.begin_phase1(join, s).unwrap();
                                let mut vals = Vec::new();
                                loop {
                                    let st = unsafe {
                                        drv.step_phase1(join, Some(table), None, &mut out).unwrap()
                                    };
                                    if st == STEP_HAS_PACKED_OUTPUT {
                                        // Columns: 2 master cols + 1 right output col (index 2).
                                        let c = out.columns()[2];
                                        let slice = unsafe {
                                            std::slice::from_raw_parts(
                                                c.data as *const i64,
                                                out.rows(),
                                            )
                                        };
                                        vals.extend_from_slice(slice);
                                    } else if st == STEP_DONE {
                                        break;
                                    } else {
                                        panic!("unexpected step {st}");
                                    }
                                }
                                if !vals.is_empty() {
                                    collected.push((r_idx, vals));
                                }
                            }
                            collected
                        }));
                    }
                    hs.into_iter().flat_map(|h| h.join().unwrap()).collect()
                });
                for (r_idx, vals) in phase1_out {
                    actual[r_idx] = vals;
                }
            }
            for r_idx in 0..total_ranges {
                assert_eq!(actual[r_idx], expected[r_idx], "mismatch at range {r_idx}");
            }
        }
        assert_eq!(tas.rss_mem_used(), 0);
    }

    #[test]
    fn slot_kept_compaction_dirty_snapshot_hash_avalanche_and_h4_limit() {
        // 1. L4: `hash_bytes` last-byte avalanche across 256 single-byte differences has > 200 distinct top-16 prefixes.
        let mut prefixes = std::collections::HashSet::new();
        let mut key = [0u8; 24];
        for b in 0..=255u8 {
            key[7] = b;
            key[15] = b.wrapping_mul(3);
            key[23] = b ^ 0x5A;
            prefixes.insert(hash_bytes(&key) >> 48);
        }
        assert!(
            prefixes.len() > 240,
            "weak avalanche: only {}",
            prefixes.len()
        );

        // 2. H1 + H2: 80 frames x 300 rows = 24,000 right rows over 4,000 keys -> compaction keeps
        //    `slot.kept.len()` bounded well below `24,000` and matches exact oracle.
        let tas = TestAllocatorState::new();
        {
            let alloc = tas.allocator();
            let n_frames = 80usize;
            let per_frame = 300usize;
            let n_keys = 4_000usize;
            let mut f_ts = Vec::with_capacity(n_frames);
            let mut f_keys = Vec::with_capacity(n_frames);
            let mut f_vals = Vec::with_capacity(n_frames);
            let mut frames = Vec::with_capacity(n_frames);
            for f in 0..n_frames {
                let base = (f * per_frame) as i64;
                let ts: Vec<i64> = (0..per_frame as i64).map(|j| base + j).collect();
                let keys: Vec<i64> = (0..per_frame)
                    .map(|j| ((f * per_frame + j) % n_keys) as i64)
                    .collect();
                let vals: Vec<i64> = (0..per_frame as i64).map(|j| (base + j) * 11).collect();
                frames.push(FrameDesc {
                    first_time: base,
                    last_time: base + per_frame as i64 - 1,
                    rows: per_frame as u64,
                    is_exact: 1,
                });
                f_ts.push(ts);
                f_keys.push(keys);
                f_vals.push(vals);
            }
            let table = unsafe { Table::new(&frames, &[], &alloc) }.unwrap();
            let tspec = Arc::try_new_in(
                TableSpec::new(
                    TableParts {
                        output: &[(2, SqlType::LONG)],
                        time: (0, MICRO),
                        keys: &[KeyPart { ty: SqlType::LONG, is_null_equal: false }],
                        left_keys: &[1],
                        right_keys: &[1],
                        check: None,
                        is_filtered: false,
                    },
                    &alloc,
                )
                .unwrap(),
                alloc.clone(),
            )
            .unwrap();
            let asof = AsofParts {
                nearest: Nearest::NotAfter,
                time: (0, MICRO),
                before: Reach::Constant(0),
                tolerance: None,
                check: None,
            };
            let mut join = RangeJoin::new(
                &tspec,
                asof,
                &[(0, MICRO), (1, SqlType::LONG)],
                1,
                false,
                false,
                false,
                &alloc,
            )
            .unwrap();
            join.reset_table(&table, false, false, NULL_TIME, 1)
                .unwrap();
            let mut drv = RangeDriver::new(&join, &alloc).unwrap();
            let mut out = RowBatch::new(&alloc);
            let lasting = [1u8; 3];
            let l_ts: Vec<i64> = (0..2_000).map(|i| (i * 12) as i64).collect();
            let l_keys: Vec<i64> = (0..2_000).map(|i| ((i * 17) % n_keys) as i64).collect();
            drv.begin_phase0(&join, Some(&table), None, 0, i64::MIN, i64::MAX, true, true)
                .unwrap();
            let ld = [dense_col(MICRO, &l_ts), dense_col(SqlType::LONG, &l_keys)];
            unsafe {
                drv.begin_batch(&join, Some(&table), &ld, l_ts.len())
                    .unwrap()
            };
            let mut got_vals = Vec::new();
            loop {
                let st = unsafe { drv.step_batch(&join, Some(&table), None, &mut out).unwrap() };
                if st == STEP_NEED_FRAME {
                    let f = drv.wanted_frame();
                    let rd = [
                        dense_col(MICRO, &f_ts[f]),
                        dense_col(SqlType::LONG, &f_keys[f]),
                        dense_col(SqlType::LONG, &f_vals[f]),
                    ];
                    unsafe {
                        drv.open_frame(
                            &join,
                            &table,
                            FrameRows {
                                columns: &rd,
                                rows: per_frame,
                                lasting: &lasting,
                                passing: None,
                                is_decided: true,
                            },
                        )
                        .unwrap();
                    }
                } else {
                    assert_eq!(st, STEP_HAS_DIRECT_OUTPUT);
                    let c = out.columns()[0];
                    let slice =
                        unsafe { std::slice::from_raw_parts(c.data as *const i64, out.rows()) };
                    got_vals.extend_from_slice(slice);
                    break;
                }
            }
            let _ = unsafe { drv.finish_phase0(&join, Some(&table), None).unwrap() };
            let kept_len = unsafe { (*join.slots[0].get()).kept.len() };
            assert!(
                kept_len < 12_000,
                "expected compacted slot.kept.len() < 12,000, got {kept_len}"
            );
            // Verify every row matches the exact latest right row <= lt.
            for (i, (&lt, &lk)) in l_ts.iter().zip(&l_keys).enumerate() {
                let expected = if lt < lk {
                    i64::MIN
                } else {
                    let last_r = lk + ((lt - lk) / n_keys as i64) * n_keys as i64;
                    last_r * 11
                };
                assert_eq!(got_vals[i], expected, "row {i} mismatch");
            }
        }
        assert_eq!(tas.rss_mem_used(), 0);

        // 3. H4 (P1-120): 50,000 keys under 32 MiB limit (previously limit/1024 = 32K keys forgot!).
        let tas_h4 = TestAllocatorState::new();
        tas_h4.set_mem_rss_limit(32 << 20);
        {
            let alloc = tas_h4.allocator();
            let n_keys = 50_000usize;
            let r_rows = 100_000usize;
            let r_ts: Vec<i64> = (0..r_rows as i64).map(|i| 1_000 + i).collect();
            let r_keys: Vec<i32> = (0..r_rows).map(|i| (i % n_keys) as i32).collect();
            let r_vals: Vec<i64> = (0..r_rows as i64).collect();
            let frames = [FrameDesc {
                first_time: 1_000,
                last_time: 1_000 + r_rows as i64 - 1,
                rows: r_rows as u64,
                is_exact: 1,
            }];
            let table = unsafe { Table::new(&frames, &[], &alloc) }.unwrap();
            let tspec = Arc::try_new_in(
                TableSpec::new(
                    TableParts {
                        output: &[(2, SqlType::LONG)],
                        time: (0, MICRO),
                        keys: &[KeyPart { ty: SqlType::INT, is_null_equal: false }],
                        left_keys: &[1],
                        right_keys: &[1],
                        check: None,
                        is_filtered: false,
                    },
                    &alloc,
                )
                .unwrap(),
                alloc.clone(),
            )
            .unwrap();
            let asof = AsofParts {
                nearest: Nearest::NotAfter,
                time: (0, MICRO),
                before: Reach::Constant(0),
                tolerance: None,
                check: None,
            };
            let mut drv = TableAsofDriver::new(&tspec, &asof, None, &alloc).unwrap();
            let mut out = RowBatch::new(&alloc);
            let rd = [
                dense_col(MICRO, &r_ts),
                dense_col(SqlType::INT, &r_keys),
                dense_col(SqlType::LONG, &r_vals),
            ];
            let lasting = [1u8; 3];
            let l_rows = 50_000usize;
            let l_ts: Vec<i64> = (0..l_rows as i64).map(|i| 51_000 + i).collect();
            let l_keys: Vec<i32> = (0..l_rows).map(|i| (i % n_keys) as i32).collect();
            for off in (0..l_rows).step_by(2048) {
                let take = (l_rows - off).min(2048);
                let ld = [
                    dense_col(MICRO, &l_ts[off..off + take]),
                    dense_col(SqlType::INT, &l_keys[off..off + take]),
                ];
                unsafe { drv.begin(&table, &ld, take).unwrap() };
                loop {
                    match unsafe { drv.next(&table, &mut out).unwrap() } {
                        Progress::NeedsInput => unsafe {
                            drv.search()
                                .open_frame(
                                    &table,
                                    FrameRows {
                                        columns: &rd,
                                        rows: r_rows,
                                        lasting: &lasting,
                                        passing: None,
                                        is_decided: true,
                                    },
                                )
                                .unwrap();
                        },
                        Progress::HasOutput => break,
                        other => panic!("unexpected {other:?}"),
                    }
                }
            }
            assert!(
                drv.search().rows_read() <= r_rows as u64 * 2,
                "H4: 50K keys under 32 MiB limit must not forget and rescan ({})",
                drv.search().rows_read()
            );
        }
        assert_eq!(tas_h4.rss_mem_used(), 0);
    }

    #[test]
    fn splice_store_propagates_right_timestamp_and_key_cell_errors() {
        use crate::kernel::expr::errors::ErrorKind;
        use crate::kernel::expr::tests::layouts::{utf16, Column};
        use crate::kernel::fixtures::Dictionary;
        use crate::kernel::time::splice::store::{SpliceStore, SpliceStoreDriver};

        let tas = TestAllocatorState::new();
        {
            let alloc = tas.allocator();
            let make_err = |row: u32, pos: i32| CellError {
                row,
                kind: ErrorKind::InconvertibleLong as u16,
                position: pos,
                ..CellError::default()
            };
            let attach_err = |mut desc: ColumnDesc, errs: &[CellError]| {
                desc.errors = errs.as_ptr() as u64;
                desc.error_count = errs.len() as u64;
                desc
            };

            // Helper: runs a single-range streaming Phase 0 OR a prefix Phase 1 against `store`.
            let run_store_expect_err = |store: &SpliceStore,
                                        keys: &[KeyPart],
                                        left_keys: &[u32],
                                        right_keys: &[u32],
                                        out_col: (u32, SqlType),
                                        master_cols: &[(u32, SqlType)],
                                        left_descs: &[ColumnDesc],
                                        left_rows: usize,
                                        tolerance: Option<i64>,
                                        has_prefix: bool,
                                        prefix_end: i64,
                                        expected_pos: i32| {
                let tspec = Arc::try_new_in(
                    TableSpec::new(
                        TableParts {
                            output: &[out_col],
                            time: (0, MICRO),
                            keys,
                            left_keys,
                            right_keys,
                            check: None,
                            is_filtered: false,
                        },
                        &alloc,
                    )
                    .unwrap(),
                    alloc.clone(),
                )
                .unwrap();
                let asof = AsofParts {
                    nearest: Nearest::NotAfter,
                    time: (0, MICRO),
                    before: Reach::Constant(0),
                    tolerance,
                    check: None,
                };
                let mut join =
                    RangeJoin::new(&tspec, asof, master_cols, 1, true, has_prefix, true, &alloc)
                        .unwrap();
                unsafe {
                    join.reset_store(store, true, has_prefix, prefix_end, 1)
                        .unwrap();
                }
                let mut drv = RangeDriver::new(&join, &alloc).unwrap();
                let mut out = RowBatch::new(&alloc);
                let (from_excl, is_first_no_prefix) = if has_prefix {
                    (prefix_end, false)
                } else {
                    (NULL_TIME, true)
                };
                drv.begin_phase0(
                    &join,
                    None,
                    Some(store),
                    0,
                    from_excl,
                    i64::MAX,
                    is_first_no_prefix,
                    true,
                )
                .unwrap();
                unsafe { drv.begin_batch(&join, None, left_descs, left_rows).unwrap() };
                let st0 = unsafe { drv.step_batch(&join, None, Some(store), &mut out).unwrap() };
                if !has_prefix {
                    assert_eq!(st0, STEP_HAS_DIRECT_OUTPUT);
                    let err = out
                        .failure()
                        .expect("expected direct Phase 0 CellError from SpliceStore");
                    assert_eq!(err.position, expected_pos);
                } else {
                    assert_eq!(st0, STEP_DONE);
                    let stf = unsafe { drv.finish_phase0(&join, None, Some(store)).unwrap() };
                    assert_eq!(stf, STEP_DONE);
                    drv.begin_phase1(&join, 0).unwrap();
                    let st1 =
                        unsafe { drv.step_phase1(&join, None, Some(store), &mut out).unwrap() };
                    assert_eq!(st1, STEP_HAS_PACKED_OUTPUT);
                    let err = out
                        .failure()
                        .expect("expected Phase 1 prefix CellError from SpliceStore");
                    assert_eq!(err.position, expected_pos);
                }
            };

            // 1. Leading failed right timestamp (`times = [NULL_TIME]`) in Phase 0 AND backward prefix
            //    scan WITH tolerance (previously skipped by `upper_bound(NULL_TIME)` and `<= prefix_min_after`).
            {
                let mut store = SpliceStore::new(
                    &[(0, MICRO), (1, SqlType::LONG), (2, SqlType::LONG)],
                    (0, MICRO),
                    3,
                    &alloc,
                )
                .unwrap();
                let mut sdrv = SpliceStoreDriver::new(&store, &alloc).unwrap();
                let r_ts = [NULL_TIME];
                let r_k = [7i64];
                let r_v = [99i64];
                let err = [make_err(0, 101)];
                let r_descs = [
                    attach_err(dense_col(MICRO, &r_ts), &err),
                    dense_col(SqlType::LONG, &r_k),
                    dense_col(SqlType::LONG, &r_v),
                ];
                unsafe { sdrv.push(&store, 0, &r_descs, 1).unwrap() };
                store.finish(&mut sdrv).unwrap();
                store.finalize(&[]).unwrap();

                let l_ts = [500i64];
                let l_k = [7i64];
                let l_descs = [dense_col(MICRO, &l_ts), dense_col(SqlType::LONG, &l_k)];
                let keys = [KeyPart { ty: SqlType::LONG, is_null_equal: false }];
                let master = [(0, MICRO), (1, SqlType::LONG)];
                run_store_expect_err(
                    &store,
                    &keys,
                    &[1],
                    &[1],
                    (2, SqlType::LONG),
                    &master,
                    &l_descs,
                    1,
                    None,
                    false,
                    NULL_TIME,
                    101,
                );
                // 1b. Backward prefix scan WITH tolerance where `req.after (150) < prefix_end (200)`:
                //     exercises `scan_store_chunk::<false>`'s failed-timestamp guard when
                //     `times[stop-1] == NULL_TIME <= prefix_min_after`.
                run_store_expect_err(
                    &store,
                    &keys,
                    &[1],
                    &[1],
                    (2, SqlType::LONG),
                    &master,
                    &l_descs,
                    1,
                    Some(350),
                    true,
                    200,
                    101,
                );
                // 1c. Backward prefix scan WITH tighter tolerance where `req.after (490) >= prefix_end (200)`:
                //     `prepare_prefix_scan` prunes valid prefix rows (`prefix_remaining == 0`), yet
                //     `store.has_time_error_through(join.prefix_end)` must still propagate the failed right timestamp.
                run_store_expect_err(
                    &store,
                    &keys,
                    &[1],
                    &[1],
                    (2, SqlType::LONG),
                    &master,
                    &l_descs,
                    1,
                    Some(10),
                    true,
                    200,
                    101,
                );
            }

            // 2. Mid-chunk forged `prev_ts` timestamp error (`times = [100, 100(err)]`):
            //    (a) Phase 0 streaming hits error directly; (b) 2-slot finish_phase0 -> slot 1 Phase 1.
            {
                let mut store = SpliceStore::new(
                    &[(0, MICRO), (1, SqlType::LONG), (2, SqlType::LONG)],
                    (0, MICRO),
                    3,
                    &alloc,
                )
                .unwrap();
                let mut sdrv = SpliceStoreDriver::new(&store, &alloc).unwrap();
                let r_ts = [100i64, NULL_TIME];
                let r_k = [1i64, 2];
                let r_v = [10i64, 20];
                let err = [make_err(1, 103)];
                let r_descs = [
                    attach_err(dense_col(MICRO, &r_ts), &err),
                    dense_col(SqlType::LONG, &r_k),
                    dense_col(SqlType::LONG, &r_v),
                ];
                unsafe { sdrv.push(&store, 0, &r_descs, 2).unwrap() };
                store.finish(&mut sdrv).unwrap();
                store.finalize(&[]).unwrap();

                let l_ts = [100i64];
                let l_k = [2i64];
                let l_descs = [dense_col(MICRO, &l_ts), dense_col(SqlType::LONG, &l_k)];
                let keys = [KeyPart { ty: SqlType::LONG, is_null_equal: false }];
                let master = [(0, MICRO), (1, SqlType::LONG)];
                run_store_expect_err(
                    &store,
                    &keys,
                    &[1],
                    &[1],
                    (2, SqlType::LONG),
                    &master,
                    &l_descs,
                    1,
                    None,
                    false,
                    NULL_TIME,
                    103,
                );

                // 2c. Backward prefix scan WITH tolerance when right side is `[ts = 100 (valid), ts = ERR]`
                //     (`max_ts = 100 <= prefix_end = 200`), left `ts = 500`, `tolerance = Some(10)`:
                //     `prepare_prefix_scan` prunes all prefix requests (`prefix_remaining == 0`), yet
                //     `store.has_time_error_through(join.prefix_end)` must still surface the timestamp CellError.
                let l500_ts = [500i64];
                let l500_k = [1i64];
                let l500_descs = [
                    dense_col(MICRO, &l500_ts),
                    dense_col(SqlType::LONG, &l500_k),
                ];
                run_store_expect_err(
                    &store,
                    &keys,
                    &[1],
                    &[1],
                    (2, SqlType::LONG),
                    &master,
                    &l500_descs,
                    1,
                    Some(10),
                    true,
                    200,
                    103,
                );
                // Also verify with looser tolerance (`req.after = 150 < prefix_end = 200`,
                // `prefix_remaining > 0`) so `scan_store_chunk::<false>` surfaces the error too.
                run_store_expect_err(
                    &store,
                    &keys,
                    &[1],
                    &[1],
                    (2, SqlType::LONG),
                    &master,
                    &l500_descs,
                    1,
                    Some(350),
                    true,
                    200,
                    103,
                );

                // Slot 0 has left row at t=50 (before t=100), so finish_phase0 hits t=100 error;
                // Slot 1 has left row at t=200 and must report slot 0's right_failure in Phase 1.
                let tspec = Arc::try_new_in(
                    TableSpec::new(
                        TableParts {
                            output: &[(2, SqlType::LONG)],
                            time: (0, MICRO),
                            keys: &keys,
                            left_keys: &[1],
                            right_keys: &[1],
                            check: None,
                            is_filtered: false,
                        },
                        &alloc,
                    )
                    .unwrap(),
                    alloc.clone(),
                )
                .unwrap();
                let asof = AsofParts {
                    nearest: Nearest::NotAfter,
                    time: (0, MICRO),
                    before: Reach::Constant(0),
                    tolerance: None,
                    check: None,
                };
                let mut join =
                    RangeJoin::new(&tspec, asof, &master, 2, true, false, true, &alloc).unwrap();
                unsafe { join.reset_store(&store, true, false, NULL_TIME, 2).unwrap() };
                let mut drv = RangeDriver::new(&join, &alloc).unwrap();
                let mut out = RowBatch::new(&alloc);

                let l0_ts = [50i64];
                let l0_k = [1i64];
                let l0_descs = [dense_col(MICRO, &l0_ts), dense_col(SqlType::LONG, &l0_k)];
                drv.begin_phase0(&join, None, Some(&store), 0, NULL_TIME, 150, true, false)
                    .unwrap();
                unsafe { drv.begin_batch(&join, None, &l0_descs, 1).unwrap() };
                let st = unsafe { drv.step_batch(&join, None, Some(&store), &mut out).unwrap() };
                assert_eq!(st, STEP_HAS_DIRECT_OUTPUT);
                assert!(out.failure().is_none());
                assert_eq!(
                    unsafe { drv.finish_phase0(&join, None, Some(&store)).unwrap() },
                    STEP_DONE
                );

                let l1_ts = [200i64];
                let l1_k = [1i64];
                let l1_descs = [dense_col(MICRO, &l1_ts), dense_col(SqlType::LONG, &l1_k)];
                drv.begin_phase0(&join, None, Some(&store), 1, 150, 300, false, true)
                    .unwrap();
                unsafe { drv.begin_batch(&join, None, &l1_descs, 1).unwrap() };
                assert_eq!(
                    unsafe { drv.step_batch(&join, None, Some(&store), &mut out).unwrap() },
                    STEP_DONE
                );
                assert_eq!(
                    unsafe { drv.finish_phase0(&join, None, Some(&store)).unwrap() },
                    STEP_DONE
                );
                drv.begin_phase1(&join, 1).unwrap();
                let st1 = unsafe {
                    drv.step_phase1(&join, None, Some(&store), &mut out)
                        .unwrap()
                };
                assert_eq!(st1, STEP_HAS_PACKED_OUTPUT);
                assert_eq!(
                    out.failure().expect("expected pred right failure").position,
                    103
                );
            }

            // 3. Join-key CellError across Symbol, U64, U128 (pair), and Bytes (VARCHAR), both
            //    forward Phase 0 and backward prefix Phase 1.
            // 3a. KeyMode::Symbol
            {
                let dict = Dictionary::new(vec![utf16("a"), utf16("b")], 11);
                let mut store = SpliceStore::new(
                    &[(0, MICRO), (1, SqlType::SYMBOL), (2, SqlType::LONG)],
                    (0, MICRO),
                    3,
                    &alloc,
                )
                .unwrap();
                let mut sdrv = SpliceStoreDriver::new(&store, &alloc).unwrap();
                let r_ts = [100i64];
                let r_k = [NULL_SYMBOL_CODE];
                let r_v = [42i64];
                let err = [make_err(0, 201)];
                let mut r_k_desc = attach_err(dense_col(SqlType::SYMBOL, &r_k), &err);
                r_k_desc.symbols = dict.address();
                let r_descs = [
                    dense_col(MICRO, &r_ts),
                    r_k_desc,
                    dense_col(SqlType::LONG, &r_v),
                ];
                unsafe { sdrv.push(&store, 0, &r_descs, 1).unwrap() };
                store.finish(&mut sdrv).unwrap();
                store.finalize(&[0, dict.address(), 0]).unwrap();

                let l_ts = [200i64];
                let l_k = [0u32];
                let mut l_k_desc = dense_col(SqlType::SYMBOL, &l_k);
                l_k_desc.symbols = dict.address();
                let l_descs = [dense_col(MICRO, &l_ts), l_k_desc];
                let keys = [KeyPart { ty: SqlType::SYMBOL, is_null_equal: false }];
                let master = [(0, MICRO), (1, SqlType::SYMBOL)];
                for has_prefix in [false, true] {
                    run_store_expect_err(
                        &store,
                        &keys,
                        &[1],
                        &[1],
                        (2, SqlType::LONG),
                        &master,
                        &l_descs,
                        1,
                        None,
                        has_prefix,
                        150,
                        201,
                    );
                }
            }

            // 3b. KeyMode::U64
            {
                let mut store = SpliceStore::new(
                    &[(0, MICRO), (1, SqlType::LONG), (2, SqlType::LONG)],
                    (0, MICRO),
                    3,
                    &alloc,
                )
                .unwrap();
                let mut sdrv = SpliceStoreDriver::new(&store, &alloc).unwrap();
                let r_ts = [100i64];
                let r_k = [i64::MIN];
                let r_v = [42i64];
                let err = [make_err(0, 202)];
                let r_descs = [
                    dense_col(MICRO, &r_ts),
                    attach_err(dense_col(SqlType::LONG, &r_k), &err),
                    dense_col(SqlType::LONG, &r_v),
                ];
                unsafe { sdrv.push(&store, 0, &r_descs, 1).unwrap() };
                store.finish(&mut sdrv).unwrap();
                store.finalize(&[]).unwrap();

                let l_ts = [200i64];
                let l_k = [5i64];
                let l_descs = [dense_col(MICRO, &l_ts), dense_col(SqlType::LONG, &l_k)];
                let keys = [KeyPart { ty: SqlType::LONG, is_null_equal: false }];
                let master = [(0, MICRO), (1, SqlType::LONG)];
                for has_prefix in [false, true] {
                    run_store_expect_err(
                        &store,
                        &keys,
                        &[1],
                        &[1],
                        (2, SqlType::LONG),
                        &master,
                        &l_descs,
                        1,
                        None,
                        has_prefix,
                        150,
                        202,
                    );
                }
            }

            // 3c. KeyMode::U128 (pair, error on second key column)
            {
                let mut store = SpliceStore::new(
                    &[
                        (0, MICRO),
                        (1, SqlType::LONG),
                        (2, SqlType::INT),
                        (3, SqlType::LONG),
                    ],
                    (0, MICRO),
                    4,
                    &alloc,
                )
                .unwrap();
                let mut sdrv = SpliceStoreDriver::new(&store, &alloc).unwrap();
                let r_ts = [100i64];
                let r_k0 = [5i64];
                let r_k1 = [i32::MIN];
                let r_v = [42i64];
                let err = [make_err(0, 203)];
                let r_descs = [
                    dense_col(MICRO, &r_ts),
                    dense_col(SqlType::LONG, &r_k0),
                    attach_err(dense_col(SqlType::INT, &r_k1), &err),
                    dense_col(SqlType::LONG, &r_v),
                ];
                unsafe { sdrv.push(&store, 0, &r_descs, 1).unwrap() };
                store.finish(&mut sdrv).unwrap();
                store.finalize(&[]).unwrap();

                let l_ts = [200i64];
                let l_k0 = [5i64];
                let l_k1 = [9i32];
                let l_descs = [
                    dense_col(MICRO, &l_ts),
                    dense_col(SqlType::LONG, &l_k0),
                    dense_col(SqlType::INT, &l_k1),
                ];
                let keys = [
                    KeyPart { ty: SqlType::LONG, is_null_equal: false },
                    KeyPart { ty: SqlType::INT, is_null_equal: false },
                ];
                let master = [(0, MICRO), (1, SqlType::LONG), (2, SqlType::INT)];
                for has_prefix in [false, true] {
                    run_store_expect_err(
                        &store,
                        &keys,
                        &[1, 2],
                        &[1, 2],
                        (3, SqlType::LONG),
                        &master,
                        &l_descs,
                        1,
                        None,
                        has_prefix,
                        150,
                        203,
                    );
                }
            }

            // 3d. KeyMode::Bytes (VARCHAR key error)
            {
                let mut store = SpliceStore::new(
                    &[(0, MICRO), (1, SqlType::VARCHAR), (2, SqlType::LONG)],
                    (0, MICRO),
                    3,
                    &alloc,
                )
                .unwrap();
                let mut sdrv = SpliceStoreDriver::new(&store, &alloc).unwrap();
                let r_ts = [100i64];
                let r_k_col = Column::varchar(&[None]);
                let r_v = [42i64];
                let err = [make_err(0, 204)];
                let r_descs = [
                    dense_col(MICRO, &r_ts),
                    attach_err(r_k_col.desc(), &err),
                    dense_col(SqlType::LONG, &r_v),
                ];
                unsafe { sdrv.push(&store, 0, &r_descs, 1).unwrap() };
                store.finish(&mut sdrv).unwrap();
                store.finalize(&[]).unwrap();

                let l_ts = [200i64];
                let l_k_col = Column::varchar(&[Some(b"hello".to_vec())]);
                let l_descs = [dense_col(MICRO, &l_ts), l_k_col.desc()];
                let keys = [KeyPart { ty: SqlType::VARCHAR, is_null_equal: false }];
                let master = [(0, MICRO), (1, SqlType::VARCHAR)];
                for has_prefix in [false, true] {
                    run_store_expect_err(
                        &store,
                        &keys,
                        &[1],
                        &[1],
                        (2, SqlType::LONG),
                        &master,
                        &l_descs,
                        1,
                        None,
                        has_prefix,
                        150,
                        204,
                    );
                }
            }
        }
        assert_eq!(tas.rss_mem_used(), 0);
    }

    #[test]
    fn range_join_bugfixes_char_null_fold_failed_prefix_prune_and_batched_open_left() {
        use crate::kernel::expr::tests::layouts::Column;

        // 1. CHAR null detection in `is_u64_null`.
        assert!(is_u64_null(SqlType::CHAR, 0));
        assert!(!is_u64_null(SqlType::CHAR, 'A' as u64));

        // 2. `prepare_prefix_scan` prunes requests with `req.after >= join.prefix_end`,
        //    skipping prefix frame open and reads completely.
        let tas = TestAllocatorState::new();
        {
            let alloc = tas.allocator();
            let frames = [FrameDesc {
                first_time: 0,
                last_time: 100,
                rows: 10,
                is_exact: 1,
            }];
            let table = unsafe { Table::new(&frames, &[], &alloc) }.unwrap();
            let tspec = Arc::try_new_in(
                TableSpec::new(
                    TableParts {
                        output: &[(2, SqlType::LONG)],
                        time: (0, MICRO),
                        keys: &[KeyPart { ty: SqlType::LONG, is_null_equal: false }],
                        left_keys: &[1],
                        right_keys: &[1],
                        check: None,
                        is_filtered: false,
                    },
                    &alloc,
                )
                .unwrap(),
                alloc.clone(),
            )
            .unwrap();
            let asof = AsofParts {
                nearest: Nearest::NotAfter,
                time: (0, MICRO),
                before: Reach::Constant(0),
                tolerance: Some(10),
                check: None,
            };
            let mut join = RangeJoin::new(
                &tspec,
                asof,
                &[(0, MICRO), (1, SqlType::LONG)],
                1,
                true,
                true,
                false,
                &alloc,
            )
            .unwrap();
            join.reset_table(&table, true, true, 100, 1).unwrap();
            let mut drv = RangeDriver::new(&join, &alloc).unwrap();
            let mut out = RowBatch::new(&alloc);
            // Left row at t=500 with tolerance=10 -> after = 490 >= prefix_end (100).
            let l_ts = [500i64];
            let l_k = [1i64];
            let l_descs = [dense_col(MICRO, &l_ts), dense_col(SqlType::LONG, &l_k)];
            drv.begin_phase0(&join, Some(&table), None, 0, 100, 600, false, true)
                .unwrap();
            unsafe { drv.begin_batch(&join, Some(&table), &l_descs, 1).unwrap() };
            loop {
                let st = unsafe { drv.step_batch(&join, Some(&table), None, &mut out).unwrap() };
                if st == STEP_NEED_FRAME {
                    let r_ts: Vec<i64> = (0..10).map(|i| i * 10).collect();
                    let r_k = vec![1i64; 10];
                    let r_v = vec![77i64; 10];
                    let r_descs = [
                        dense_col(MICRO, &r_ts),
                        dense_col(SqlType::LONG, &r_k),
                        dense_col(SqlType::LONG, &r_v),
                    ];
                    let lasting = [1u8; 3];
                    unsafe {
                        drv.open_frame(
                            &join,
                            &table,
                            FrameRows {
                                columns: &r_descs,
                                rows: 10,
                                lasting: &lasting,
                                passing: None,
                                is_decided: true,
                            },
                        )
                        .unwrap();
                    }
                } else {
                    assert_eq!(st, STEP_DONE);
                    break;
                }
            }
            assert_eq!(
                unsafe { drv.finish_phase0(&join, Some(&table), None).unwrap() },
                STEP_DONE
            );
            let reads_before_p1 = drv.rows_read();
            drv.begin_phase1(&join, 0).unwrap();
            // Must NOT return STEP_NEED_FRAME for the prefix because `req.after >= prefix_end`!
            let st1 = unsafe {
                drv.step_phase1(&join, Some(&table), None, &mut out)
                    .unwrap()
            };
            assert_eq!(st1, STEP_HAS_PACKED_OUTPUT);
            assert_eq!(drv.rows_read(), reads_before_p1);
            let c = out.columns()[2];
            assert_eq!(unsafe { *(c.data as *const i64) }, i64::MIN);
        }
        assert_eq!(tas.rss_mem_used(), 0);

        // 3. Unordered streaming batched `record_open_row` with VARCHAR master column +
        //    `advance_round` freeing `round_parts` / `round_sym_mask` + `FOLD_FAILED` on OOM.
        let tas_u = TestAllocatorState::new();
        {
            let alloc = tas_u.allocator();
            let r_ts: Vec<i64> = (0..64i64).collect();
            let r_k: Vec<i64> = (0..64i64).collect();
            let r_v: Vec<i64> = (0..64i64).map(|i| i * 100).collect();
            let frames = [FrameDesc {
                first_time: 0,
                last_time: 63,
                rows: 64,
                is_exact: 1,
            }];
            let table = unsafe { Table::new(&frames, &[], &alloc) }.unwrap();
            let tspec = Arc::try_new_in(
                TableSpec::new(
                    TableParts {
                        output: &[(2, SqlType::LONG)],
                        time: (0, MICRO),
                        keys: &[KeyPart { ty: SqlType::LONG, is_null_equal: false }],
                        left_keys: &[1],
                        right_keys: &[1],
                        check: None,
                        is_filtered: false,
                    },
                    &alloc,
                )
                .unwrap(),
                alloc.clone(),
            )
            .unwrap();
            let asof = AsofParts {
                nearest: Nearest::NotAfter,
                time: (0, MICRO),
                before: Reach::Constant(0),
                tolerance: None,
                check: None,
            };
            let mut join = RangeJoin::new(
                &tspec,
                asof,
                &[(0, MICRO), (1, SqlType::LONG), (2, SqlType::VARCHAR)],
                4,
                false,
                false,
                false,
                &alloc,
            )
            .unwrap();
            join.reset_table(&table, false, false, NULL_TIME, 4)
                .unwrap();

            let r_descs = [
                dense_col(MICRO, &r_ts),
                dense_col(SqlType::LONG, &r_k),
                dense_col(SqlType::LONG, &r_v),
            ];
            let lasting = [1u8; 3];
            let mut drv = RangeDriver::new(&join, &alloc).unwrap();
            let mut out = RowBatch::new(&alloc);

            // Slot 0 sweeps all 64 right rows [0..63].
            drv.begin_phase0(&join, Some(&table), None, 0, NULL_TIME, 63, true, false)
                .unwrap();
            loop {
                let st = unsafe { drv.finish_phase0(&join, Some(&table), None).unwrap() };
                if st == STEP_NEED_FRAME {
                    unsafe {
                        drv.open_frame(
                            &join,
                            &table,
                            FrameRows {
                                columns: &r_descs,
                                rows: 64,
                                lasting: &lasting,
                                passing: None,
                                is_decided: true,
                            },
                        )
                        .unwrap();
                    }
                } else {
                    break;
                }
            }
            // Slots 1..3 have 256 unresolved unordered-streaming left rows each (triggers round index
            // AND batched `open_left_rows` flush in `step_batch`).
            let l_n = 256usize;
            let l_ts: Vec<i64> = (0..l_n).map(|i| 100 + i as i64).collect();
            let l_k: Vec<i64> = (0..l_n).map(|i| (i % 64) as i64).collect();
            let l_texts: Vec<Option<Vec<u8>>> = (0..l_n)
                .map(|i| Some(format!("row_payload_{i:04}").into_bytes()))
                .collect();
            let l_vc = Column::varchar(&l_texts);
            let l_descs = [
                dense_col(MICRO, &l_ts),
                dense_col(SqlType::LONG, &l_k),
                l_vc.desc(),
            ];
            for s in 1..4 {
                drv.begin_phase0(
                    &join,
                    Some(&table),
                    None,
                    s,
                    63 + (s as i64 - 1) * 100,
                    63 + (s as i64) * 100,
                    false,
                    s == 3,
                )
                .unwrap();
                unsafe { drv.begin_batch(&join, Some(&table), &l_descs, l_n).unwrap() };
                loop {
                    let st =
                        unsafe { drv.step_batch(&join, Some(&table), None, &mut out).unwrap() };
                    if st == STEP_NEED_FRAME {
                        unsafe {
                            drv.open_frame(
                                &join,
                                &table,
                                FrameRows {
                                    columns: &r_descs,
                                    rows: 64,
                                    lasting: &lasting,
                                    passing: None,
                                    is_decided: true,
                                },
                            )
                            .unwrap();
                        }
                    } else {
                        assert_eq!(st, STEP_DONE);
                        break;
                    }
                }
                assert_eq!(
                    unsafe { drv.finish_phase0(&join, Some(&table), None).unwrap() },
                    STEP_DONE
                );
            }

            // Phase 1 on slot 3 resolves all 256 batched open_left rows against slot 0.
            drv.begin_phase1(&join, 3).unwrap();
            let st1 = unsafe {
                drv.step_phase1(&join, Some(&table), None, &mut out)
                    .unwrap()
            };
            assert_eq!(st1, STEP_HAS_PACKED_OUTPUT);
            assert_eq!(out.rows(), l_n);
            let out_vals =
                unsafe { std::slice::from_raw_parts(out.columns()[3].data as *const i64, l_n) };
            for (i, &v) in out_vals.iter().enumerate() {
                assert_eq!(v, ((i % 64) * 100) as i64, "batched open_left row {i}");
            }

            // OOM during `fold_carry_partition(0)` must latch `FOLD_FAILED` (never reset to `FOLD_IDLE`).
            tas_u.set_mem_rss_limit(tas_u.rss_mem_used());
            let fold_err = unsafe { join.fold_carry_partition(0) }
                .expect_err("zero-headroom carry fold must fail with OOM");
            assert!(fold_err.is_out_of_memory(), "expected OOM, got {fold_err}");
            let _ = take_last_alloc_error();
            tas_u.set_mem_rss_limit(usize::MAX);
            assert_eq!(join.fold_done[0].load(Ordering::Acquire), FOLD_FAILED);
            assert!(unsafe { join.fold_carry_partition(0) }.is_err());
            assert!(join.advance_round(4).is_err());

            // After cleanly resetting fold_done (simulating a healthy fold), `advance_round` must
            // explicitly free `round_parts` and `round_sym_mask`.
            join.fold_done[0].store(FOLD_IDLE, Ordering::Release);
            join.advance_round(4).unwrap();
            for part in join.round_parts.iter_mut() {
                assert!(matches!(part.get_mut().tab, RangeTable::Empty));
            }
            assert_eq!(join.round_sym_mask.get_mut().capacity(), 0);
        }
        assert_eq!(tas_u.rss_mem_used(), 0);
    }

    #[test]
    fn symbol_simd_round_index_and_fold_match_scalar_across_tiers() {
        use crate::kernel::simd::Isa;

        for tier in Isa::ALL.iter().filter_map(|&isa| Tier::new(isa).ok()) {
            for len in [0usize, 1, 7, 8, 9, 15, 16, 17, 255, 256, 257, 600] {
                let src: Vec<u64> = (0..len)
                    .map(|i| {
                        if i.is_multiple_of(3) || i == len.saturating_sub(1) {
                            (i as u64) * 17 + 5
                        } else {
                            LOC_NONE
                        }
                    })
                    .collect();
                let src_ts: Vec<i64> = (0..len).map(|i| 1_000 + i as i64 * 10).collect();

                // 1. OrPresentSymbolBits
                let mut mask_simd: Vec<u64> = (0..len).map(|i| (i as u64) & 3).collect();
                let mut mask_ref = mask_simd.clone();
                let bit = 1u64 << 19;
                dispatch(
                    tier,
                    OrPresentSymbolBits { latest: &src, mask: &mut mask_simd, bit },
                );
                for (i, &v) in src.iter().enumerate() {
                    if v != LOC_NONE {
                        mask_ref[i] |= bit;
                    }
                }
                assert_eq!(mask_simd, mask_ref, "OrPresentSymbolBits len={len}");

                // 2. FoldSymbolDirect (with and without timestamps)
                let init_dst: Vec<u64> = (0..len)
                    .map(|i| {
                        if i.is_multiple_of(5) {
                            999 + i as u64
                        } else {
                            LOC_NONE
                        }
                    })
                    .collect();
                let init_dst_ts: Vec<i64> = (0..len).map(|i| 500 + i as i64).collect();
                for with_ts in [false, true] {
                    let mut dst_simd = init_dst.clone();
                    let mut dst_ts_simd = init_dst_ts.clone();
                    let added_simd = dispatch(
                        tier,
                        FoldSymbolDirect {
                            src_latest: &src,
                            src_ts: with_ts.then_some(src_ts.as_slice()),
                            dst_latest: &mut dst_simd,
                            dst_ts: with_ts.then_some(dst_ts_simd.as_mut_slice()),
                        },
                    );
                    let mut dst_ref = init_dst.clone();
                    let mut dst_ts_ref = init_dst_ts.clone();
                    let mut added_ref = 0usize;
                    for i in 0..len {
                        if src[i] != LOC_NONE {
                            if dst_ref[i] == LOC_NONE {
                                added_ref += 1;
                            }
                            dst_ref[i] = src[i];
                            if with_ts {
                                dst_ts_ref[i] = src_ts[i];
                            }
                        }
                    }
                    assert_eq!(added_simd, added_ref, "FoldSymbolDirect added len={len}");
                    assert_eq!(dst_simd, dst_ref, "FoldSymbolDirect latest len={len}");
                    if with_ts {
                        assert_eq!(dst_ts_simd, dst_ts_ref, "FoldSymbolDirect ts len={len}");
                    }
                }

                // 3. CollectPresentOffsets
                let mut out = vec![0u32; len];
                let n = dispatch(tier, CollectPresentOffsets { latest: &src, out: &mut out });
                let expected: Vec<u32> = src
                    .iter()
                    .enumerate()
                    .filter_map(|(i, &v)| (v != LOC_NONE).then_some(i as u32))
                    .collect();
                assert_eq!(&out[..n], &expected[..], "CollectPresentOffsets len={len}");
            }
        }
    }
}
