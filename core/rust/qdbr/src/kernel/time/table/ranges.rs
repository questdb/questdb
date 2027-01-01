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

use crate::allocator::{AcVec, QdbAllocator};
use crate::kernel::error::{KernelError, KernelResult};
use crate::kernel::expr::errors::CellError;
use crate::kernel::expr::input::{layout, ColumnDesc};
use crate::kernel::expr::pieces::column_from;
use crate::kernel::expr::symbols::Symbols;
use crate::kernel::expr::types::{tag, SqlType};
use crate::kernel::expr::view::View;
use crate::kernel::key_columns::{KeyPart, SymbolKeys, Translation, Translator};
use crate::kernel::lists::{copied, renew_all, Excess, Renew};
use crate::kernel::row_store::{ColumnReader, RowBatch};
use crate::kernel::simd::Tier;
use crate::kernel::symbol_map::SymbolMap;
use crate::kernel::time::asof::{AsofParts, Bounds, Nearest};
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
use std::slice;
use std::sync::atomic::{AtomicU8, Ordering};
use std::sync::Arc;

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
const SLOT_CARRY: u32 = 0x3FFC;
const MAX_ROUND_SLOTS: usize = 256;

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
    }
    if !rem.is_empty() {
        let mut w = 0u64;
        for (i, &b) in rem.iter().enumerate() {
            w |= (b as u64) << (i * 8);
        }
        h = (h ^ w).wrapping_mul(FIB_MULT_2);
    }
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
    mask: usize,
    shift: u32,
    len: usize,
    has_ts: bool,
}

impl<E: HashEntry> Renew for OpenHashTab<E> {
    fn renew(&mut self, excess: &mut Excess) {
        self.entries.renew(excess);
        self.ts.renew(excess);
        self.mask = 0;
        self.shift = 0;
        self.len = 0;
    }
}

impl<E: HashEntry> OpenHashTab<E> {
    fn new(allocator: &QdbAllocator) -> Self {
        Self {
            entries: AcVec::new_in(allocator.clone()),
            ts: AcVec::new_in(allocator.clone()),
            mask: 0,
            shift: 0,
            len: 0,
            has_ts: false,
        }
    }

    fn reset(&mut self, has_ts: bool) -> KernelResult<()> {
        self.has_ts = has_ts;
        self.len = 0;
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
        h.wrapping_shr(self.shift) as usize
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
        let mut new_ts = AcVec::new_in(alloc);
        if self.has_ts {
            new_ts.resize(new_cap, NULL_TIME)?;
        }
        let mask = new_cap - 1;
        let shift = 64 - new_cap.trailing_zeros();
        for (idx, e) in self.entries.iter().enumerate() {
            if e.val() == LOC_NONE {
                continue;
            }
            let mut s = e.rehash().wrapping_shr(shift) as usize;
            while new_entries[s].val() != LOC_NONE {
                s = (s + 1) & mask;
            }
            new_entries[s] = *e;
            if self.has_ts {
                new_ts[s] = self.ts[idx];
            }
        }
        self.entries = new_entries;
        self.ts = new_ts;
        self.mask = mask;
        self.shift = shift;
        Ok(())
    }

    fn visit_live_vals_mut(
        &mut self,
        mut f: impl FnMut(&mut u64) -> KernelResult<()>,
    ) -> KernelResult<()> {
        for e in self.entries.iter_mut() {
            let v = e.val_mut();
            if *v != LOC_NONE && (*v & LOC_KEPT_BIT) == 0 {
                f(v)?;
            }
        }
        Ok(())
    }

    fn collect_kept_rows(&self, out: &mut AcVec<u32>) -> KernelResult<()> {
        for e in self.entries.iter() {
            let v = e.val();
            if v != LOC_NONE {
                out.push(unpack_kept(v).1)?;
            }
        }
        Ok(())
    }

    fn visit_carry_rows(&mut self, visit: &mut dyn FnMut(&mut u32)) {
        for e in self.entries.iter_mut() {
            let v = e.val_mut();
            if *v != LOC_NONE {
                let mut r = unpack_kept(*v).1;
                visit(&mut r);
                *v = pack_kept(SLOT_CARRY, r);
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
                return Ok(());
            }
            if eq(unsafe { self.entries.get_unchecked(s) }, ctx) {
                unsafe { *self.entries.get_unchecked_mut(s).val_mut() = val };
                if self.has_ts {
                    unsafe { *self.ts.get_unchecked_mut(s) = time };
                }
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
        self.arena.clear();
        self.tab.reset(has_ts)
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
}

impl Renew for SymbolTab {
    fn renew(&mut self, excess: &mut Excess) {
        self.latest.renew(excess);
        self.ts.renew(excess);
        self.touched.renew(excess);
        self.track_touched = true;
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
        Ok(())
    }

    #[inline(always)]
    fn put(&mut self, code: usize, val: u64, time: i64) -> KernelResult<()> {
        let latest_len = self.latest.len();
        debug_assert!(code < latest_len);
        // SAFETY: callers validate `code < latest_len`.
        let slot = unsafe { self.latest.get_unchecked_mut(code) };
        if self.track_touched && *slot == LOC_NONE {
            if self.touched.len() * 4 >= latest_len {
                self.track_touched = false;
                self.touched.clear();
            } else {
                self.touched.push(code as u32)?;
            }
        }
        *slot = val;
        if self.has_ts {
            unsafe { *self.ts.get_unchecked_mut(code) = time };
        }
        Ok(())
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

    fn visit_live_vals_mut(
        &mut self,
        mut f: impl FnMut(&mut u64) -> KernelResult<()>,
    ) -> KernelResult<()> {
        match self {
            Self::Empty => Ok(()),
            Self::Symbol(t) => {
                if t.track_touched {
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
    open_left: KeptRows,
    buf_right: AcVec<u64>,
    open_reqs: AcVec<OpenReq>,
    open_keys_u64: AcVec<u64>,
    open_keys_u128: AcVec<(u64, u64)>,
    open_keys_bytes: AcVec<u8>,
    open_keys_meta: AcVec<BytesKeyRef>,
    left_failure: Option<CellError>,
    is_streaming_range0: bool,
}

impl Renew for RangeSlot {
    fn renew(&mut self, excess: &mut Excess) {
        self.state.store(SLOT_IDLE, Ordering::Relaxed);
        self.left_failure = None;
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
            open_left: KeptRows::new(master_cols, &[], allocator)?,
            buf_right: AcVec::new_in(allocator.clone()),
            open_reqs: AcVec::new_in(allocator.clone()),
            open_keys_u64: AcVec::new_in(allocator.clone()),
            open_keys_u128: AcVec::new_in(allocator.clone()),
            open_keys_bytes: AcVec::new_in(allocator.clone()),
            open_keys_meta: AcVec::new_in(allocator.clone()),
            left_failure: None,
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
        self.open_left.clear()?;
        self.buf_right.clear();
        self.open_reqs.clear();
        self.open_keys_u64.clear();
        self.open_keys_u128.clear();
        self.open_keys_bytes.clear();
        self.open_keys_meta.clear();
        self.left_failure = None;
        self.is_streaming_range0 = is_streaming_range0;
        Ok(())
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
    /// Carry-over across multi-round executions (unused for single-round queries).
    has_carry: bool,
    carry_tab: RangeTable,
    carry_kept: KeptRows,
    round_width: usize,
    round_base: usize,
    allocator: QdbAllocator,
}

// SAFETY: Phase 0 writes disjoint `slots[slot]` guarded by `AtomicU8::compare_exchange(IDLE, WRITING)`;
// Phase 1 reads `slots[..]` strictly read-only after `DriverSegment`'s phase barrier (`Acquire` on `PUBLISHED`).
// `reset_*` and `advance_round` run single-threaded between phases/executions.
unsafe impl Send for RangeJoin {}
unsafe impl Sync for RangeJoin {}

impl Renew for RangeJoin {
    fn renew(&mut self, excess: &mut Excess) {
        self.has_carry = false;
        self.prefix_end = NULL_TIME;
        self.round_width = 0;
        self.round_base = 0;
        self.store_symbols.renew(excess);
        self.store_out_fields.renew(excess);
        self.store_key_fields.renew(excess);
        self.store_key_types.renew(excess);
        self.carry_tab.renew(excess);
        self.carry_kept.renew(excess);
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
        Ok(Self {
            spec: Arc::clone(spec),
            asof,
            clocks,
            master_cols: copied(master_cols, allocator)?,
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
            has_carry: false,
            carry_tab: RangeTable::Empty,
            carry_kept: KeptRows::new(&carry_cols, &[], allocator)?,
            round_width: 0,
            round_base: 0,
            allocator: allocator.clone(),
        })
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
        self.carry_kept.renew(&mut Excess::new(0));
        self.carry_tab.renew(&mut Excess::new(0));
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
        Ok(())
    }

    /// Folds the finished round's `slots[0..round_width]` into `carry_tab`/`carry_kept` and
    /// prepares the next round of `next_round_width` ranges. Called single-threaded between rounds.
    pub fn advance_round(&mut self, next_round_width: usize) -> KernelResult<()> {
        if next_round_width == 0 || next_round_width > self.slots.len() {
            return Err(KernelError::invalid("next round width exceeds capacity"));
        }
        let has_ts = self.asof.tolerance.is_some();
        if !self.has_carry {
            self.carry_tab
                .reset(self.key_mode, has_ts, &self.allocator)?;
            self.carry_kept.clear()?;
            self.has_carry = true;
        }
        let prev_width = self.round_width;
        for s in 0..prev_width {
            let slot = self.slots[s].get_mut();
            if slot.state.load(Ordering::Acquire) != SLOT_PUBLISHED {
                return Err(KernelError::invalid(
                    "advancing round with unpublished slot",
                ));
            }
            if self.is_store_right {
                fold_table(&slot.tab, &mut self.carry_tab, Ok)?;
            } else {
                fold_table_with_kept(
                    &slot.tab,
                    &slot.kept,
                    &mut self.carry_tab,
                    &mut self.carry_kept,
                    &self.allocator,
                )?;
            }
            slot.state.store(SLOT_IDLE, Ordering::Relaxed);
        }
        if !self.is_store_right && self.carry_kept.len() > 2 * BATCH_ROWS {
            compact_carry_kept(&mut self.carry_tab, &mut self.carry_kept)?;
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

fn fold_table(
    src: &RangeTable,
    dst: &mut RangeTable,
    mut remap: impl FnMut(u64) -> KernelResult<u64>,
) -> KernelResult<()> {
    match (src, dst) {
        (RangeTable::Symbol(s), RangeTable::Symbol(d)) => {
            if s.track_touched {
                for &code in s.touched.iter() {
                    let c = code as usize;
                    let v = s.latest[c];
                    if v != LOC_NONE {
                        let ts = if s.has_ts { s.ts[c] } else { NULL_TIME };
                        d.put(c, remap(v)?, ts)?;
                    }
                }
            } else {
                for (c, &v) in s.latest.iter().enumerate() {
                    if v != LOC_NONE {
                        let ts = if s.has_ts { s.ts[c] } else { NULL_TIME };
                        d.put(c, remap(v)?, ts)?;
                    }
                }
            }
        }
        (RangeTable::U64(s), RangeTable::U64(d)) => {
            for (i, e) in s.entries.iter().enumerate() {
                if e.val != LOC_NONE {
                    let ts = if s.has_ts { s.ts[i] } else { NULL_TIME };
                    d.put(e.key, remap(e.val)?, ts)?;
                }
            }
        }
        (RangeTable::U128(s), RangeTable::U128(d)) => {
            for (i, e) in s.entries.iter().enumerate() {
                if e.val != LOC_NONE {
                    let ts = if s.has_ts { s.ts[i] } else { NULL_TIME };
                    d.put(e.k0, e.k1, remap(e.val)?, ts)?;
                }
            }
        }
        (RangeTable::Bytes(s), RangeTable::Bytes(d)) => {
            for (i, e) in s.tab.entries.iter().enumerate() {
                if e.val != LOC_NONE {
                    let ts = if s.tab.has_ts { s.tab.ts[i] } else { NULL_TIME };
                    let key = &s.arena[e.off as usize..e.off as usize + e.len as usize];
                    d.put(key, e.hash, remap(e.val)?, ts)?;
                }
            }
        }
        (RangeTable::Empty, _) => {}
        _ => return Err(KernelError::invalid("mismatched carry table kinds")),
    }
    Ok(())
}

fn fold_table_with_kept(
    src: &RangeTable,
    src_kept: &KeptRows,
    dst: &mut RangeTable,
    dst_kept: &mut KeptRows,
    allocator: &QdbAllocator,
) -> KernelResult<()> {
    let mut rows = AcVec::new_in(allocator.clone());
    match src {
        RangeTable::Empty => return Ok(()),
        RangeTable::Symbol(s) => {
            for &v in s.latest.iter() {
                if v != LOC_NONE {
                    rows.push(unpack_kept(v).1)?;
                }
            }
        }
        RangeTable::U64(s) => s.collect_kept_rows(&mut rows)?,
        RangeTable::U128(s) => s.collect_kept_rows(&mut rows)?,
        RangeTable::Bytes(s) => s.tab.collect_kept_rows(&mut rows)?,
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

    fold_table(src, dst, |old_val| {
        let idx = find_row(&rows, unpack_kept(old_val).1)?;
        Ok(pack_kept(SLOT_CARRY, dst_base + idx))
    })
}

fn compact_carry_kept(tab: &mut RangeTable, kept: &mut KeptRows) -> KernelResult<()> {
    let needed = match tab {
        RangeTable::Empty => 0,
        RangeTable::Symbol(t) => t.latest.iter().filter(|&&v| v != LOC_NONE).count(),
        RangeTable::U64(t) => t.len,
        RangeTable::U128(t) => t.len,
        RangeTable::Bytes(t) => t.tab.len,
    };
    let total = kept.len();
    kept.forget(total, needed, |visit| match tab {
        RangeTable::Empty => {}
        RangeTable::Symbol(t) => {
            for v in t.latest.iter_mut() {
                if *v != LOC_NONE {
                    let mut r = unpack_kept(*v).1;
                    visit(&mut r);
                    *v = pack_kept(SLOT_CARRY, r);
                }
            }
        }
        RangeTable::U64(t) => t.visit_carry_rows(visit),
        RangeTable::U128(t) => t.visit_carry_rows(visit),
        RangeTable::Bytes(t) => t.tab.visit_carry_rows(visit),
    })?;
    Ok(())
}

// ---- Key Reading & Serialization ----

#[inline(always)]
fn is_u64_null(ty: SqlType, val: u64) -> bool {
    match ty.tag() {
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
    store_locs_scratch: AcVec<u64>,
    direct_frame_rows: AcVec<u32>,
    snap_rows: AcVec<u32>,
    snap_places: AcVec<u32>,
    snap_remap: AcVec<u32>,
    snap_selected: Option<Box<RowBatch, QdbAllocator>>,
    addresses: AcVec<u64>,
    others: Others,

    // Phase 1 resolution & emission state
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
            store_locs_scratch,
            direct_frame_rows,
            snap_rows,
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
                store_locs_scratch,
                direct_frame_rows,
                snap_rows,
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
            store_locs_scratch: AcVec::new_in(allocator.clone()),
            direct_frame_rows: AcVec::new_in(allocator.clone()),
            snap_rows: AcVec::new_in(allocator.clone()),
            snap_places: AcVec::new_in(allocator.clone()),
            snap_remap: AcVec::new_in(allocator.clone()),
            snap_selected: None,
            addresses: AcVec::new_in(allocator.clone()),
            others: Others::new(allocator),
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
                self.snapshot_open_frame(slot, is_streaming, false)?;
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
        self.batch_kept.renew(&mut Excess::new(0));
        self.others = Others::new(&self.allocator);
        self.emit_left_rows.clear();
        self.emit_right_locs.clear();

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
                    store.upper_bound_pub(NULL_TIME)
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
        self.emit_left_rows.clear();
        self.emit_right_locs.clear();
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
                                self.snapshot_open_frame(slot, is_streaming, true)?;
                            }
                            self.frame.close();
                        }
                        self.wanted_frame = self.cur_frame;
                        return Ok(STEP_NEED_FRAME);
                    }
                    let frame_rows = self.frame.row_count();
                    if self.cur_row >= frame_rows {
                        unsafe {
                            self.snapshot_open_frame(slot, is_streaming, true)?;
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
                unsafe { self.sweep_store_until(join, store, slot, self.right_to_incl)? };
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
                                        self.snapshot_open_frame(slot, is_streaming, false)?;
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
                                    self.snapshot_open_frame(slot, is_streaming, false)?;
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
                    self.snapshot_open_frame(slot, is_streaming, false)?;
                }
            }
            self.frame.close();
        }
        self.batch_kept.clear()?;
        slot.state.store(SLOT_PUBLISHED, Ordering::Release);
        Ok(STEP_DONE)
    }

    // ---- Phase 1 (Lock-free resolution & emission) ----

    /// Begins Phase 1 for `slot_idx` (`0..join.round_width`).
    pub fn begin_phase1(&mut self, join: &RangeJoin, slot_idx: usize) -> KernelResult<()> {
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

    /// Advances Phase 1: resolves `open_reqs` lock-free against immutable predecessor slots
    /// (`slot_idx - 1 .. 0`), `carry`, and (if `has_prefix`) backward prefix scan, then emits
    /// batches of `BATCH_ROWS`.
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
        let my_slot = unsafe { &*join.slots[self.slot_idx].get() };
        if my_slot.is_streaming_range0 {
            self.p1_state = Phase1State::Done;
            return Ok(STEP_DONE);
        }

        loop {
            match self.p1_state {
                Phase1State::Idle | Phase1State::Done => return Ok(STEP_DONE),
                Phase1State::Resolving => {
                    let req_count = my_slot.open_reqs.len();
                    self.p1_resolved.clear();
                    self.p1_resolved.resize(req_count, LOC_NONE)?;
                    self.p1_active.clear();
                    if req_count > 0 {
                        self.p1_active.reserve(req_count)?;
                        for i in 0..req_count as u32 {
                            self.p1_active.push(i)?;
                        }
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
                        if !self.p1_active.is_empty() && join.has_carry {
                            self.resolve_against_table(
                                my_slot,
                                &join.carry_tab,
                                SLOT_CARRY,
                                join.is_store_right,
                            );
                        }
                    }
                    if !self.p1_active.is_empty() && self.has_prefix && join.prefix_end > NULL_TIME
                    {
                        self.prepare_prefix_scan(my_slot)?;
                        if let Some(store) = store {
                            unsafe {
                                self.scan_store_prefix_backward(join, store, join.prefix_end)?;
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
                                batch.clear();
                                for &(_, ty) in join.master_cols.iter().chain(join.spec.output()) {
                                    batch.add(ColumnDesc {
                                        layout: layout::ABSENT,
                                        ty: ty.code(),
                                        ..ColumnDesc::default()
                                    })?;
                                }
                                batch.end(0, Some(&err))?;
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

    fn record_open_row(
        &mut self,
        slot: &mut RangeSlot,
        is_streaming: bool,
        left_row: usize,
    ) -> KernelResult<()> {
        let req_idx = slot.open_reqs.len() as u32;
        if is_streaming {
            let idx = slot.open_left.len() as u32;
            let row_u32 = [left_row as u32];
            let place = [idx];
            unsafe {
                slot.open_left.put(
                    &self.left_cols,
                    &row_u32,
                    &mut self.snap_selected,
                    (&place, idx as usize + 1),
                    &[],
                )?;
            }
            slot.open_left.keep_texts(std::iter::once(idx))?;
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
            let mut stop = pos;
            while stop < frame_rows && unsafe { *rt.get_unchecked(stop) } <= target {
                stop += 1;
            }
            if stop > pos {
                unsafe { self.ingest_frame_slice(join, table, slot, pos, stop)? };
                self.rows_read += (stop - pos) as u64;
                pos = stop;
                self.cur_row = pos;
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
        let mut stop = start;
        while stop < frame_rows && unsafe { *rt.get_unchecked(stop) } <= target_ts {
            stop += 1;
        }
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
            unsafe { self.sweep_store_until(join, store, slot, target)? };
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
    ) -> KernelResult<()> {
        if self.right_state == RightCursorState::Done {
            return Ok(());
        }
        loop {
            if (self.store_chunk, self.store_row) >= (self.store_end_chunk, self.store_end_row) {
                self.right_state = RightCursorState::Done;
                return Ok(());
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
                return Ok(());
            }
            let mut stop = start;
            while stop < chunk_end && unsafe { *times.get_unchecked(stop) } <= target_ts {
                stop += 1;
            }
            if stop > start {
                let mut dummy_rem = usize::MAX;
                unsafe {
                    self.scan_store_chunk::<true>(
                        join,
                        store,
                        &mut slot.tab,
                        chunk_idx,
                        start,
                        stop,
                        &mut dummy_rem,
                    )?;
                }
                self.rows_read += (stop - start) as u64;
                self.store_row = stop;
            }
            if self.store_row < chunk_end {
                return Ok(());
            }
            if chunk_idx == self.store_end_chunk {
                self.right_state = RightCursorState::Done;
                return Ok(());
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
    ) -> KernelResult<()> {
        if store.chunk_count() == 0 || self.prefix_remaining == 0 {
            return Ok(());
        }
        let (end_chunk, end_row) = store.upper_bound_pub(prefix_end);
        let mut c = if end_chunk == store.chunk_count() {
            store.chunk_count() - 1
        } else if end_row > 0 {
            end_chunk
        } else if end_chunk > 0 {
            end_chunk - 1
        } else {
            return Ok(());
        };
        let mut cur_end = if end_chunk == store.chunk_count() || end_row == 0 {
            store.chunk_rows(c).len()
        } else {
            end_row
        };
        let mut prefix_tab = std::mem::replace(&mut self.prefix_tab, RangeTable::Empty);
        let mut rem = self.prefix_remaining;
        let mut res = Ok(());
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
                if res.is_err() {
                    break;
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
    ) -> KernelResult<()> {
        let kept = store.chunk_rows(chunk_idx);
        let times = kept.times();
        let layout = kept.layout();
        let key_fields = &join.store_key_fields;
        let key_types = &join.store_key_types;

        if !FORWARD && self.has_tolerance && times[stop - 1] <= self.prefix_min_after {
            *remaining = 0;
            return Ok(());
        }

        macro_rules! for_store_rows {
            ($r:ident, $r_time:ident, $body:block) => {
                if FORWARD {
                    for ($r, &$r_time) in (start..stop).zip(&times[start..stop]) {
                        if $r_time == NULL_TIME {
                            continue;
                        }
                        $body
                    }
                } else {
                    for $r in (start..stop).rev() {
                        let $r_time = times[$r];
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

        match (self.key_mode, &mut *tab) {
            (KeyMode::Symbol { sym_count, is_null_equal }, RangeTable::Symbol(t)) => {
                let off = layout.field(key_fields[0] as usize)?.offset;
                let null_slot = sym_count as usize;
                for_store_rows!(r, r_time, {
                    let c = unsafe { *((kept.row(r as u32) as *const u8).add(off) as *const u32) };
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
                for_store_rows!(r, r_time, {
                    let c = unsafe { *((kept.row(r as u32) as *const u8).add(off) as *const u32) };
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
                for_store_rows!(r, r_time, {
                    if FORWARD && r + PREFETCH_RIGHT < stop && src_ty == ty {
                        let pf_ptr = unsafe {
                            (kept.row((r + PREFETCH_RIGHT) as u32) as *const u8).add(off)
                        };
                        t.prefetch(unsafe { read_u64_at(pf_ptr, src_ty) });
                    }
                    let ptr = unsafe { (kept.row(r as u32) as *const u8).add(off) };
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
                for_store_rows!(r, r_time, {
                    let base = kept.row(r as u32) as *const u8;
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
                            kept.failed(),
                            false,
                        )?;
                    }
                    self.store_batch.end(take, None)?;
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
                    }
                    if FORWARD {
                        for idx in 0..take {
                            let r = lo + idx;
                            let r_time = times[r];
                            if r_time == NULL_TIME {
                                continue;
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
                            self.rows_read += 1;
                            if self.has_tolerance && r_time <= self.prefix_min_after {
                                *remaining = 0;
                                break;
                            }
                            if r_time == NULL_TIME {
                                continue;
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
        Ok(())
    }

    // ---- Frame-close snapshotting (ZERO right frame reopens in Phase 1!) ----

    unsafe fn snapshot_open_frame(
        &mut self,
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
            self.buf_frame_start = slot.buf_right.len();
            return Ok(());
        }
        dedup_sorted_u32(&mut self.snap_rows);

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
        self.buf_frame_start = slot.buf_right.len();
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

    fn prepare_prefix_scan(&mut self, my_slot: &RangeSlot) -> KernelResult<()> {
        self.prefix_tab
            .reset(self.key_mode, self.has_tolerance, &self.allocator)?;
        self.prefix_remaining = 0;
        self.prefix_min_after = i64::MAX;
        for &req_u32 in self.p1_active.iter() {
            let req = my_slot.open_reqs[req_u32 as usize];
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
            self.others.add(&join.carry_kept)?;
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
                    SLOT_CARRY => join.carry_kept.row(row),
                    SLOT_PREFIX => self.prefix_kept.row(row),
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

fn emit_empty_error(
    batch: &mut RowBatch,
    cols: &[(u32, SqlType)],
    err: &CellError,
) -> KernelResult<()> {
    batch.clear();
    add_absent_cols(batch, cols)?;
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

/// Helper for tests / Java: converts a left-unit timestamp border into the exact right-unit
/// inclusive upper bound for ASOF (`NotAfter`) or LT (`Before`).
#[inline(always)]
pub fn right_bound_of(clocks: Clocks, nearest: Nearest, left_border: i64) -> i64 {
    let fine = clocks.fine(left_border);
    match nearest {
        Nearest::NotAfter => clocks.through(fine),
        Nearest::Before => clocks.before(fine),
    }
}
