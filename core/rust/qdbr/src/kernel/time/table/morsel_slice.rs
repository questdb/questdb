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

//! Contiguous morsel-slice coordination for multi-driver ASOF / LT JOIN over a table.
//!
//! Each driver sweeps only its own right-table time slice `[r_start(m), r_end(m))` once into a
//! bounded open-addressed key-to-location table (`SliceTable`), touching only right timestamps and
//! keys during the sweep. Morsel 0 (and any later morsel whose predecessor is already linked)
//! streams output immediately without buffering left rows. Concurrent morsels (`m > 0` whose
//! predecessor is still in flight) defer unresolved left rows until `m - 1` links, sweep the
//! uncovered gap `[prev_end, r_start(m))`, publish `Slice(m)` to wake `m + 1` immediately,
//! resolve unresolved rows against `[gap, slices[prefix..m], prefix]`, and emit in `BATCH_ROWS`
//! chunks with per-frame right-row deduplication.
//!
//! Any non-monotonic input, row error, slice memory/key cap, OOM, or early stop aborts slice mode,
//! wakes waiting drivers, releases slice memory, resolves buffered rows via a backward scan from
//! `r_start(m)`, and hands remaining batches to bounded [`TableSearch`].

use crate::allocator::{take_last_alloc_error, AcVec, QdbAllocator};
use crate::kernel::error::{KernelError, KernelResult};
use crate::kernel::expr::errors::CellError;
use crate::kernel::expr::input::{layout, ColumnDesc};
use crate::kernel::expr::pieces::column_from;
use crate::kernel::expr::symbols::Symbols;
use crate::kernel::expr::types::SqlType;
use crate::kernel::expr::vector::{Value, Vector};
use crate::kernel::key_columns::{SymbolKeys, Translation};
use crate::kernel::lists::{copied, renew_all, Excess, Renew};
use crate::kernel::prefetch::prefetch_read;
use crate::kernel::row_store::{ColumnReader, RowBatch};
use crate::kernel::simd::Tier;
use crate::kernel::time::asof::Bounds;
use crate::kernel::time::clocks::NULL_TIME;
use crate::kernel::time::kept::{KeptRows, NO_ROW};
use crate::kernel::time::lookup::first_error;
use crate::kernel::time::search::count_through_tiered;
use crate::kernel::time::table::frames::{Place, Table};
use crate::kernel::time::table::keys::{dense_slice, NULL_SYMBOL_CODE, READ_ROWS};
use crate::kernel::time::table::search::{TableSearch, TableSpec};
use crate::kernel::BATCH_ROWS;
use alloc_checked::claim::Claim;
use std::mem::{self, size_of};
use std::ops::Range;
use std::sync::atomic::{AtomicBool, AtomicUsize, Ordering};
use std::sync::{Arc, Mutex, MutexGuard, RwLock};

pub const NO_POS: u64 = u64::MAX;
const EMPTY_KEY: u64 = i64::MIN as u64;
const INITIAL_SLICE_CAP: usize = if cfg!(test) { 64 } else { 1024 };
const PREFETCH_DIST: usize = 16;
const DEFAULT_SOFT_BUFFER_BYTES: usize = 32 << 20;
const MAX_SLICE_KEYS: usize = 1 << 21;
const DEFAULT_MAX_SLICE_BYTES: usize = 64 << 20;
const DEFAULT_MAX_COORD_BYTES: usize = 256 << 20;
pub const MORSEL_WAKE_FLAG: i64 = 0x100;

#[inline(always)]
pub const fn pack_pos(frame: usize, row: usize) -> u64 {
    ((frame as u64) << 32) | (row as u32 as u64)
}
#[inline(always)]
pub const fn pos_frame(pos: u64) -> usize {
    (pos >> 32) as usize
}
#[inline(always)]
pub const fn pos_row(pos: u64) -> usize {
    (pos as u32) as usize
}

/// Converts a fallible allocation result to `Option`, consuming any thread-local alloc error.
#[inline(always)]
fn ok_or_clear_oom<T, E>(res: Result<T, E>) -> Option<T> {
    match res {
        Ok(v) => Some(v),
        Err(_) => {
            let _ = take_last_alloc_error();
            None
        }
    }
}

#[repr(i64)]
#[derive(Copy, Clone, Debug, PartialEq, Eq)]
pub enum MorselBatchAction {
    Step = 0,
    Fallback = 1,
    FlushThenFallback = 2,
}

#[repr(i64)]
#[derive(Copy, Clone, Debug, PartialEq, Eq)]
pub enum MorselBatchStep {
    DoneBuffered = 0,
    DoneStreaming = 1,
    NeedFrame = 2,
    FlushOutputMore = 3,
    FlushOutputLast = 4,
    Fallback = 5,
}

#[derive(Copy, Clone, Debug, PartialEq, Eq)]
pub struct MorselOpenStep {
    pub is_active: bool,
    pub needs_wake: bool,
}

impl MorselOpenStep {
    #[inline(always)]
    pub const fn new(is_active: bool, needs_wake: bool) -> Self {
        Self { is_active, needs_wake }
    }

    #[inline(always)]
    pub const fn code(self) -> i64 {
        (self.is_active as i64) | if self.needs_wake { MORSEL_WAKE_FLAG } else { 0 }
    }
}

#[derive(Copy, Clone, Debug, PartialEq, Eq)]
pub struct MorselEndStep {
    pub kind: MorselEndKind,
    pub needs_wake: bool,
}

impl MorselEndStep {
    #[inline(always)]
    const fn new(kind: MorselEndKind, needs_wake: bool) -> Self {
        Self { kind, needs_wake }
    }
    #[inline(always)]
    pub const fn code(self) -> i64 {
        (self.kind as i64) | if self.needs_wake { MORSEL_WAKE_FLAG } else { 0 }
    }
}

#[repr(i64)]
#[derive(Copy, Clone, Debug, PartialEq, Eq)]
pub enum MorselEndKind {
    Done = 0,
    WaitPredecessor = 1,
    NeedFrame = 2,
    OutputMore = 3,
    OutputLast = 4,
    Continue = 5,
}

#[derive(Copy, Clone, Debug, PartialEq, Eq)]
pub enum SliceKeyKind {
    Symbol { sym_count: u32, is_null_equal: bool },
    Int { is_null_equal: bool },
    Long64 { ty: SqlType, is_null_equal: bool },
}

impl SliceKeyKind {
    pub fn from_spec(spec: &TableSpec, table: &Table) -> Option<Self> {
        if spec.is_filtered() || !spec.is_keyed() {
            return None;
        }
        let [part] = spec.keys().parts() else {
            return None;
        };
        match part.ty {
            SqlType::SYMBOL => Some(Self::Symbol {
                sym_count: table.symbols().first()?.as_ref()?.symbols().count(),
                is_null_equal: part.is_null_equal,
            }),
            SqlType::INT => Some(Self::Int { is_null_equal: part.is_null_equal }),
            SqlType::LONG | SqlType::DATE | SqlType::TIMESTAMP_MICRO | SqlType::TIMESTAMP_NANO => {
                Some(Self::Long64 { ty: part.ty, is_null_equal: part.is_null_equal })
            }
            _ => None,
        }
    }

    #[inline(always)]
    fn sql_type(self) -> SqlType {
        match self {
            Self::Symbol { .. } => SqlType::SYMBOL,
            Self::Int { .. } => SqlType::INT,
            Self::Long64 { ty, .. } => ty,
        }
    }

    #[inline(always)]
    fn is_finer_nano(self, desc: &ColumnDesc) -> bool {
        desc.layout != layout::ABSENT
            && matches!(self, Self::Long64 { ty: SqlType::TIMESTAMP_MICRO, .. })
            && SqlType::of(desc.ty) == SqlType::TIMESTAMP_NANO
    }

    #[inline(always)]
    fn is_compatible_desc(self, desc: &ColumnDesc) -> bool {
        desc.layout == layout::ABSENT
            || SqlType::of(desc.ty) == self.sql_type()
            || self.is_finer_nano(desc)
    }
}

/// Converts nanoseconds to exact microseconds (matching `KeyReader::ToMicros`); non-exact or
/// out-of-range values return `None` (match nothing even when `is_null_equal`).
#[inline(always)]
fn nano_to_exact_micro(nanos: i64, is_null_equal: bool) -> Option<u64> {
    const INVERSE: i64 = 0x1CAC_0831_26E9_78D5;
    const _: () = assert!(INVERSE.wrapping_mul(125) == 1);
    const LAST: i64 = i64::MAX / 1_000;
    if nanos == i64::MIN {
        return is_null_equal.then_some(EMPTY_KEY);
    }
    let micros = (nanos >> 3).wrapping_mul(INVERSE);
    ((nanos & 7 == 0) && (-LAST..=LAST).contains(&micros)).then_some(micros as u64)
}

#[inline(always)]
fn decode_symbol(code: u32, sym_count: u32, is_null_equal: bool) -> Option<u64> {
    if code < sym_count {
        Some(code as u64)
    } else if code == NULL_SYMBOL_CODE && is_null_equal {
        Some(EMPTY_KEY)
    } else {
        None
    }
}

#[inline(always)]
fn decode_int(v: i32, is_null_equal: bool) -> Option<u64> {
    if v != i32::MIN {
        Some(v as i64 as u64)
    } else {
        is_null_equal.then_some(EMPTY_KEY)
    }
}

#[inline(always)]
fn decode_i64(v: i64, is_finer_nano: bool, is_null_equal: bool) -> Option<u64> {
    if is_finer_nano {
        nano_to_exact_micro(v, is_null_equal)
    } else if v != i64::MIN {
        Some(v as u64)
    } else {
        is_null_equal.then_some(EMPTY_KEY)
    }
}

#[derive(Copy, Clone, Debug, PartialEq, Eq)]
pub struct RowLoc {
    pub pos: u64,
    pub time: i64,
}

impl RowLoc {
    pub const NONE: Self = Self { pos: NO_POS, time: i64::MIN };
    #[inline(always)]
    pub const fn is_none(self) -> bool {
        self.pos == NO_POS
    }
}

#[repr(C)]
#[derive(Copy, Clone)]
struct SliceEntry {
    key: u64,
    pos: u64,
}
impl Claim for SliceEntry {}
impl SliceEntry {
    const EMPTY: Self = Self { key: EMPTY_KEY, pos: NO_POS };
}

#[inline(always)]
fn fib_slot(key: u64, mask: usize) -> usize {
    let h = key.wrapping_mul(0x9E37_79B9_7F4A_7C15);
    ((h ^ (h >> 32)) as usize) & mask
}

/// Bounded open-addressed hash table mapping `u64` join keys to their latest right-table [`RowLoc`].
pub struct SliceTable {
    entries: AcVec<SliceEntry>,
    times: AcVec<i64>,
    mask: usize,
    len: usize,
    has_times: bool,
    null_loc: RowLoc,
}

impl Renew for SliceTable {
    fn renew(&mut self, excess: &mut Excess) {
        self.entries.clear();
        self.times.clear();
        (self.mask, self.len, self.null_loc) = (0, 0, RowLoc::NONE);
        renew_all(&mut [&mut self.entries, &mut self.times], excess);
    }
}

impl SliceTable {
    pub fn new(has_times: bool, allocator: &QdbAllocator) -> Self {
        Self {
            entries: AcVec::new_in(allocator.clone()),
            times: AcVec::new_in(allocator.clone()),
            mask: 0,
            len: 0,
            has_times,
            null_loc: RowLoc::NONE,
        }
    }

    #[inline(always)]
    pub fn is_empty(&self) -> bool {
        self.len == 0 && self.null_loc.is_none()
    }

    pub fn clear_for_reuse(&mut self) {
        if !self.entries.is_empty() && self.len > 0 {
            self.entries.fill(SliceEntry::EMPTY);
        }
        (self.len, self.null_loc) = (0, RowLoc::NONE);
    }

    pub fn release_memory(&mut self) {
        let alloc = self.entries.allocator().clone();
        self.entries = AcVec::new_in(alloc.clone());
        self.times = AcVec::new_in(alloc);
        (self.mask, self.len, self.null_loc) = (0, 0, RowLoc::NONE);
    }

    #[inline(always)]
    fn byte_len(&self) -> usize {
        self.entries.capacity() * size_of::<SliceEntry>() + self.times.capacity() * size_of::<i64>()
    }

    fn within_grow_budget(&self, new_cap: usize) -> bool {
        if new_cap > MAX_SLICE_KEYS * 2 {
            return false;
        }
        let per_slot = size_of::<SliceEntry>() + if self.has_times { size_of::<i64>() } else { 0 };
        let Some(new_bytes) = new_cap.checked_mul(per_slot) else {
            return false;
        };
        let alloc = self.entries.allocator();
        let cap = alloc.query_limit().map_or(DEFAULT_MAX_SLICE_BYTES, |l| {
            (l / 8).min(DEFAULT_MAX_SLICE_BYTES)
        });
        new_bytes <= cap && alloc.has_room(new_bytes)
    }

    fn try_grow(&mut self, min_cap: usize) -> bool {
        let Some(new_cap) = min_cap.max(INITIAL_SLICE_CAP).checked_next_power_of_two() else {
            return false;
        };
        if !self.within_grow_budget(new_cap) {
            return false;
        }
        let alloc = self.entries.allocator().clone();
        let alloc_vecs = || -> KernelResult<_> {
            let mut entries = AcVec::with_capacity_in(new_cap, alloc.clone())?;
            entries.resize(new_cap, SliceEntry::EMPTY)?;
            let mut times = AcVec::new_in(alloc.clone());
            if self.has_times {
                times.resize(new_cap, i64::MIN)?;
            }
            Ok((entries, times))
        };
        let Some((mut new_entries, mut new_times)) = ok_or_clear_oom(alloc_vecs()) else {
            return false;
        };
        let new_mask = new_cap - 1;
        for (old_idx, entry) in self.entries.iter().enumerate() {
            if entry.key == EMPTY_KEY {
                continue;
            }
            let mut idx = fib_slot(entry.key, new_mask);
            while new_entries[idx].key != EMPTY_KEY {
                idx = (idx + 1) & new_mask;
            }
            new_entries[idx] = *entry;
            if self.has_times {
                new_times[idx] = self.times[old_idx];
            }
        }
        (self.entries, self.times, self.mask) = (new_entries, new_times, new_mask);
        true
    }

    #[inline(always)]
    fn try_ensure_capacity_for(&mut self, extra: usize) -> bool {
        let Some(total) = self.len.checked_add(extra) else {
            return false;
        };
        if total > MAX_SLICE_KEYS {
            return false;
        }
        let need = total.saturating_mul(2);
        need <= self.entries.len() || self.try_grow(need)
    }

    #[inline(always)]
    pub fn try_put(&mut self, key: u64, pos: u64, time: i64) -> bool {
        if key == EMPTY_KEY {
            self.null_loc = RowLoc { pos, time };
            return true;
        }
        if (self.len + 1) * 2 > self.entries.len()
            && !self.try_grow((self.entries.len() * 2).max(INITIAL_SLICE_CAP))
        {
            return false;
        }
        self.put_no_grow(key, pos, time, true);
        true
    }

    #[inline(always)]
    fn put_no_grow(&mut self, key: u64, pos: u64, time: i64, overwrite: bool) {
        let mask = self.mask;
        let mut idx = fib_slot(key, mask);
        loop {
            let entry = &mut self.entries[idx];
            if entry.key == key {
                if overwrite {
                    entry.pos = pos;
                    if self.has_times {
                        self.times[idx] = time;
                    }
                }
                return;
            }
            if entry.key == EMPTY_KEY {
                *entry = SliceEntry { key, pos };
                if self.has_times {
                    self.times[idx] = time;
                }
                self.len += 1;
                return;
            }
            idx = (idx + 1) & mask;
        }
    }

    #[inline(always)]
    pub fn get(&self, key: u64) -> RowLoc {
        if key == EMPTY_KEY {
            return self.null_loc;
        }
        if self.entries.is_empty() {
            return RowLoc::NONE;
        }
        let mask = self.mask;
        let mut idx = fib_slot(key, mask);
        loop {
            let entry = self.entries[idx];
            if entry.key == key {
                return RowLoc {
                    pos: entry.pos,
                    time: if self.has_times { self.times[idx] } else { 0 },
                };
            }
            if entry.key == EMPTY_KEY {
                return RowLoc::NONE;
            }
            idx = (idx + 1) & mask;
        }
    }

    fn try_merge(&mut self, src: &Self, overwrite: bool) -> bool {
        // Reserve BEFORE mutating `self.null_loc` so OOM/cap failure never leaves torn state.
        if src.len > 0 && !self.try_ensure_capacity_for(src.len) {
            return false;
        }
        if !src.null_loc.is_none() && (overwrite || self.null_loc.is_none()) {
            self.null_loc = src.null_loc;
        }
        for (i, entry) in src.entries.iter().enumerate() {
            if entry.key != EMPTY_KEY {
                let t = if src.has_times { src.times[i] } else { 0 };
                self.put_no_grow(entry.key, entry.pos, t, overwrite);
            }
        }
        true
    }

    /// Overwrites entries in `self` with every entry from `newer` (`newer` wins on conflict).
    pub fn try_merge_from(&mut self, newer: &Self) -> bool {
        self.try_merge(newer, true)
    }

    /// Inserts entries from `older` only when the key is not already present in `self`.
    pub fn try_merge_if_absent(&mut self, older: &Self) -> bool {
        self.try_merge(older, false)
    }
}

struct LinkedMorsel {
    slice: Option<Arc<SliceTable, QdbAllocator>>,
    slice_bytes: usize,
    end_pos: u64,
    last_bound: i64,
    is_resolved: bool,
}

#[derive(Copy, Clone, Debug, PartialEq, Eq)]
pub enum PredecessorState {
    Pending,
    Linked { prev_end: u64, prev_last_bound: i64 },
    Aborted,
}

#[derive(Copy, Clone, Debug, PartialEq, Eq)]
pub enum PublishResult {
    Linked,
    AlreadyAborted,
    AbortedNow,
}

impl PublishResult {
    #[inline(always)]
    pub const fn needs_wake(self) -> bool {
        matches!(self, Self::Linked | Self::AbortedNow)
    }
}

struct CoordinatorInner {
    morsels: AcVec<Option<LinkedMorsel>>,
    linked_count: usize,
    prefix_count: usize,
    resolved_count: usize,
    retained_slice_bytes: usize,
    is_aborted: bool,
}

impl CoordinatorInner {
    fn advance_resolved(&mut self) -> bool {
        let prev = self.resolved_count;
        while self.resolved_count < self.linked_count
            && self.morsels[self.resolved_count]
                .as_ref()
                .is_some_and(|m| m.is_resolved)
        {
            self.resolved_count += 1;
        }
        self.resolved_count > prev && self.resolved_count > self.prefix_count
    }
}

/// Execution-scoped coordinator shared by all drivers of a [`Table`].
/// Lock order invariant: `state`, `merge_mutex`, and `prefix` are NEVER nested.
pub struct MorselCoordinator {
    linked_atomic: AtomicUsize,
    aborted_atomic: AtomicBool,
    state: Mutex<CoordinatorInner>,
    merge_mutex: Mutex<()>,
    prefix: RwLock<Option<SliceTable>>,
    allocator: QdbAllocator,
}

impl MorselCoordinator {
    pub fn new(allocator: &QdbAllocator) -> Self {
        Self {
            linked_atomic: AtomicUsize::new(0),
            aborted_atomic: AtomicBool::new(false),
            state: Mutex::new(CoordinatorInner {
                morsels: AcVec::new_in(allocator.clone()),
                linked_count: 0,
                prefix_count: 0,
                resolved_count: 0,
                retained_slice_bytes: 0,
                is_aborted: false,
            }),
            merge_mutex: Mutex::new(()),
            prefix: RwLock::new(None),
            allocator: allocator.clone(),
        }
    }

    #[inline(always)]
    fn lock_state(&self) -> MutexGuard<'_, CoordinatorInner> {
        self.state.lock().unwrap_or_else(|e| e.into_inner())
    }

    pub fn reset(&mut self) {
        self.linked_atomic.store(0, Ordering::Relaxed);
        self.aborted_atomic.store(false, Ordering::Relaxed);
        let inner = self.state.get_mut().unwrap_or_else(|e| e.into_inner());
        inner.morsels.clear();
        (inner.linked_count, inner.prefix_count, inner.resolved_count) = (0, 0, 0);
        (inner.retained_slice_bytes, inner.is_aborted) = (0, false);
        *self.prefix.get_mut().unwrap_or_else(|e| e.into_inner()) = None;
    }

    pub fn renew(&mut self, excess: &mut Excess) {
        self.reset();
        self.state
            .get_mut()
            .unwrap_or_else(|e| e.into_inner())
            .morsels
            .renew(excess);
    }

    #[inline(always)]
    pub fn is_aborted(&self) -> bool {
        self.aborted_atomic.load(Ordering::Acquire)
    }

    #[inline(always)]
    pub fn is_ready_or_aborted(&self, ordinal: usize) -> bool {
        ordinal == 0
            || self.aborted_atomic.load(Ordering::Acquire)
            || self.linked_atomic.load(Ordering::Acquire) >= ordinal
    }

    pub fn abort(&self) -> bool {
        let mut inner = self.lock_state();
        let was_aborted = inner.is_aborted;
        inner.is_aborted = true;
        self.aborted_atomic.store(true, Ordering::SeqCst);
        !was_aborted
    }

    pub fn predecessor_state(&self, ordinal: usize) -> PredecessorState {
        if self.aborted_atomic.load(Ordering::Acquire) {
            return PredecessorState::Aborted;
        }
        if ordinal == 0 {
            return PredecessorState::Linked {
                prev_end: pack_pos(0, 0),
                prev_last_bound: i64::MIN,
            };
        }
        if self.linked_atomic.load(Ordering::Acquire) < ordinal {
            return PredecessorState::Pending;
        }
        let inner = self.lock_state();
        if inner.is_aborted {
            return PredecessorState::Aborted;
        }
        if inner.linked_count < ordinal {
            return PredecessorState::Pending;
        }
        let prev = inner.morsels[ordinal - 1]
            .as_ref()
            .expect("linked predecessor must exist");
        PredecessorState::Linked {
            prev_end: prev.end_pos,
            prev_last_bound: prev.last_bound,
        }
    }

    pub fn publish_link(
        &self,
        ordinal: usize,
        slice: Option<SliceTable>,
        end_pos: u64,
        last_bound: i64,
        is_already_resolved: bool,
    ) -> PublishResult {
        let (arc_slice, slice_bytes) = match slice {
            Some(s) if !s.is_empty() => {
                let bytes = s.byte_len();
                match ok_or_clear_oom(Arc::try_new_in(s, self.allocator.clone())) {
                    Some(arc) => (Some(arc), bytes),
                    None => {
                        return if self.abort() {
                            PublishResult::AbortedNow
                        } else {
                            PublishResult::AlreadyAborted
                        };
                    }
                }
            }
            _ => (None, 0),
        };
        let max_retained = self
            .allocator
            .query_limit()
            .map_or(DEFAULT_MAX_COORD_BYTES, |l| {
                (l / 4).min(DEFAULT_MAX_COORD_BYTES)
            });
        {
            let mut inner = self.lock_state();
            if inner.is_aborted {
                return PublishResult::AlreadyAborted;
            }
            let exceeds_cap = slice_bytes > 0
                && inner.retained_slice_bytes.saturating_add(slice_bytes) > max_retained;
            if inner.linked_count != ordinal
                || exceeds_cap
                || (inner.morsels.len() <= ordinal
                    && ok_or_clear_oom(inner.morsels.resize_with(ordinal + 1, || None)).is_none())
            {
                inner.is_aborted = true;
                self.aborted_atomic.store(true, Ordering::SeqCst);
                return PublishResult::AbortedNow;
            }
            inner.morsels[ordinal] = Some(LinkedMorsel {
                slice: arc_slice,
                slice_bytes,
                end_pos,
                last_bound,
                is_resolved: is_already_resolved,
            });
            inner.retained_slice_bytes = inner.retained_slice_bytes.saturating_add(slice_bytes);
            inner.linked_count = ordinal + 1;
            if is_already_resolved {
                inner.advance_resolved();
            }
            self.linked_atomic
                .store(inner.linked_count, Ordering::SeqCst);
        }
        if is_already_resolved {
            let _ = self.try_compact_prefix();
        }
        PublishResult::Linked
    }

    /// Marks `ordinal` resolved and compacts completed prefix slices. Returns `true` if compaction
    /// newly aborted the coordinator and waiters must wake.
    pub fn mark_resolved(&self, ordinal: usize) -> bool {
        let should_compact = {
            let mut inner = self.lock_state();
            if let Some(Some(m)) = inner.morsels.get_mut(ordinal) {
                m.is_resolved = true;
            }
            inner.advance_resolved()
        };
        should_compact && self.try_compact_prefix()
    }

    fn snapshot_slices_before(
        &self,
        ordinal: usize,
        out: &mut AcVec<Arc<SliceTable, QdbAllocator>>,
    ) -> bool {
        out.clear();
        if ordinal == 0 {
            return true;
        }
        let inner = self.lock_state();
        let (start, end) = (
            inner.prefix_count.min(ordinal),
            ordinal.min(inner.morsels.len()),
        );
        if ok_or_clear_oom(out.reserve(end.saturating_sub(start))).is_none() {
            return false;
        }
        for m in inner.morsels[start..end].iter().flatten() {
            if let Some(arc) = &m.slice {
                if ok_or_clear_oom(out.push(Arc::clone(arc))).is_none() {
                    out.clear();
                    return false;
                }
            }
        }
        true
    }

    fn try_compact_prefix(&self) -> bool {
        let Ok(_merge_guard) = self.merge_mutex.try_lock() else {
            return false;
        };
        loop {
            let next_work = {
                let mut inner = self.lock_state();
                if inner.is_aborted {
                    return false;
                }
                let mut found = None;
                while inner.prefix_count < inner.resolved_count {
                    let p = inner.prefix_count;
                    if let Some(arc) = inner.morsels[p]
                        .as_ref()
                        .and_then(|m| m.slice.as_ref())
                        .cloned()
                    {
                        found = Some((p, arc));
                        break;
                    }
                    inner.prefix_count += 1;
                }
                found
            };
            let Some((p, arc)) = next_work else {
                return false;
            };
            let merged_ok = {
                let mut prefix = self.prefix.write().unwrap_or_else(|e| e.into_inner());
                match prefix.as_mut() {
                    Some(tbl) => tbl.try_merge_from(&arc),
                    None => {
                        let mut tbl = SliceTable::new(arc.has_times, &self.allocator);
                        tbl.try_merge_from(&arc)
                            .then(|| *prefix = Some(tbl))
                            .is_some()
                    }
                }
            };
            if !merged_ok {
                return self.abort();
            }
            let mut inner = self.lock_state();
            debug_assert_eq!(inner.prefix_count, p);
            let released = if let Some(m) = inner.morsels[p].as_mut() {
                m.slice = None;
                mem::replace(&mut m.slice_bytes, 0)
            } else {
                0
            };
            inner.retained_slice_bytes = inner.retained_slice_bytes.saturating_sub(released);
            inner.prefix_count = p + 1;
        }
    }
}

#[derive(Copy, Clone)]
struct UnresolvedRow {
    out_idx: u32,
    key: u64,
    after: i64,
}
impl Claim for UnresolvedRow {}

#[derive(Copy, Clone, Debug, PartialEq, Eq)]
enum DriverPhase {
    Idle,
    Streaming,
    Deferred,
    FlushBeforeFallback,
    Ending,
}

#[derive(Copy, Clone, Debug, PartialEq, Eq)]
enum EndSubPhase {
    WaitPredecessor,
    SweepGap,
    ResolvePrior,
    BackwardResolve,
    Emit,
    Done,
}

#[derive(Copy, Clone, Debug, PartialEq, Eq)]
enum SweepStep {
    Ready,
    NeedFrame,
    CapOrOom,
}

#[derive(Copy, Clone)]
struct WantedEntry {
    key: u64,
    head: u32,
}
impl Claim for WantedEntry {}
impl WantedEntry {
    const EMPTY: Self = Self { key: EMPTY_KEY, head: NO_ROW };
}

/// Per-driver state for contiguous morsel-slice ASOF / LT JOIN.
pub struct MorselDriver {
    kind: SliceKeyKind,
    has_times: bool,
    is_active: bool,
    is_linked: bool,
    pending_wake: bool,
    ordinal: usize,
    phase: DriverPhase,
    end_sub: EndSubPhase,
    first_bound: Option<i64>,
    last_bound: i64,
    start_pos: u64,
    cur_pos: u64,
    gap_cur: u64,
    own_slice: SliceTable,
    gap_slice: SliceTable,
    snap_slices: AcVec<Arc<SliceTable, QdbAllocator>>,
    batch_rows: usize,
    batch_row_cursor: usize,
    left_keys: AcVec<u64>,
    through: AcVec<i64>,
    after: AcVec<i64>,
    key_reader: ColumnReader,
    right_key_reader: ColumnReader,
    translation: Translation,
    master_cols: AcVec<(u32, SqlType)>,
    left_kept: Option<KeptRows>,
    buffered_rows: usize,
    matches: AcVec<u64>,
    unresolved: AcVec<UnresolvedRow>,
    back_pos: u64,
    back_min_after: i64,
    back_remaining: usize,
    back_null_head: u32,
    back_wanted: AcVec<WantedEntry>,
    back_next: AcVec<u32>,
    back_is_init: bool,
    emit_pos: usize,
    emit_end: usize,
    emit_frames: AcVec<usize>,
    emit_frame_cursor: usize,
    emit_places: AcVec<u32>,
    emit_direct_rows: AcVec<u32>,
    emit_dedup: AcVec<u64>,
    emit_is_prepared: bool,
    left_addresses: AcVec<u64>,
    right_addresses: AcVec<u64>,
}

impl Renew for MorselDriver {
    fn renew(&mut self, excess: &mut Excess) {
        self.reset_morsel_state();
        (self.is_active, self.pending_wake) = (false, false);
        self.snap_slices.clear();
        renew_all(
            &mut [
                &mut self.own_slice,
                &mut self.gap_slice,
                &mut self.left_keys,
                &mut self.through,
                &mut self.after,
                &mut self.key_reader,
                &mut self.right_key_reader,
                &mut self.translation,
                &mut self.left_kept,
                &mut self.matches,
                &mut self.unresolved,
                &mut self.back_wanted,
                &mut self.back_next,
                &mut self.emit_frames,
                &mut self.emit_places,
                &mut self.emit_direct_rows,
                &mut self.emit_dedup,
                &mut self.left_addresses,
                &mut self.right_addresses,
            ],
            excess,
        );
    }
}

impl MorselDriver {
    pub fn new(
        kind: SliceKeyKind,
        has_times: bool,
        master_cols: &[(u32, SqlType)],
        allocator: &QdbAllocator,
    ) -> KernelResult<Self> {
        let a = || allocator.clone();
        let left_kept = (!master_cols.is_empty())
            .then(|| KeptRows::new(master_cols, &[], allocator))
            .transpose()?;
        let key_ty = kind.sql_type();
        Ok(Self {
            kind,
            has_times,
            is_active: false,
            is_linked: false,
            pending_wake: false,
            ordinal: 0,
            phase: DriverPhase::Idle,
            end_sub: EndSubPhase::Done,
            first_bound: None,
            last_bound: i64::MIN,
            start_pos: NO_POS,
            cur_pos: NO_POS,
            gap_cur: NO_POS,
            own_slice: SliceTable::new(has_times, allocator),
            gap_slice: SliceTable::new(has_times, allocator),
            snap_slices: AcVec::new_in(a()),
            batch_rows: 0,
            batch_row_cursor: 0,
            left_keys: AcVec::new_in(a()),
            through: AcVec::new_in(a()),
            after: AcVec::new_in(a()),
            key_reader: ColumnReader::new(key_ty, allocator)?,
            right_key_reader: ColumnReader::new(key_ty, allocator)?,
            translation: Translation::new(allocator),
            master_cols: copied(master_cols, allocator)?,
            left_kept,
            buffered_rows: 0,
            matches: AcVec::new_in(a()),
            unresolved: AcVec::new_in(a()),
            back_pos: NO_POS,
            back_min_after: i64::MIN,
            back_remaining: 0,
            back_null_head: NO_ROW,
            back_wanted: AcVec::new_in(a()),
            back_next: AcVec::new_in(a()),
            back_is_init: false,
            emit_pos: 0,
            emit_end: 0,
            emit_frames: AcVec::new_in(a()),
            emit_frame_cursor: 0,
            emit_places: AcVec::new_in(a()),
            emit_direct_rows: AcVec::new_in(a()),
            emit_dedup: AcVec::new_in(a()),
            emit_is_prepared: false,
            left_addresses: AcVec::new_in(a()),
            right_addresses: AcVec::new_in(a()),
        })
    }

    pub fn is_active(&self) -> bool {
        self.is_active
    }
    pub fn take_pending_wake(&mut self) -> bool {
        mem::replace(&mut self.pending_wake, false)
    }
    pub fn set_kind(&mut self, kind: SliceKeyKind) {
        self.kind = kind;
    }
    pub fn matches_config(
        &self,
        kind: SliceKeyKind,
        has_times: bool,
        cols: &[(u32, SqlType)],
    ) -> bool {
        self.kind.sql_type() == kind.sql_type()
            && self.has_times == has_times
            && self.master_cols[..] == cols[..]
    }

    fn reset_morsel_state(&mut self) {
        (self.is_linked, self.phase, self.end_sub) = (false, DriverPhase::Idle, EndSubPhase::Done);
        (self.first_bound, self.last_bound) = (None, i64::MIN);
        (self.start_pos, self.cur_pos, self.gap_cur) = (NO_POS, NO_POS, NO_POS);
        self.own_slice.clear_for_reuse();
        self.gap_slice.clear_for_reuse();
        self.snap_slices.clear();
        (self.batch_rows, self.batch_row_cursor, self.buffered_rows) = (0, 0, 0);
        self.matches.clear();
        self.unresolved.clear();
        if let Some(kept) = &mut self.left_kept {
            // If clearing `SharedTexts` OOMs while a consumer still holds `Arc<Texts>`, drop
            // `left_kept` so subsequent morsels never mutate a shared `UnsafeCell<Arena>`.
            if ok_or_clear_oom(kept.clear()).is_none() {
                self.left_kept = None;
            }
        }
        (
            self.back_pos,
            self.back_remaining,
            self.back_null_head,
            self.back_is_init,
        ) = (NO_POS, 0, NO_ROW, false);
        (
            self.emit_pos,
            self.emit_end,
            self.emit_frame_cursor,
            self.emit_is_prepared,
        ) = (0, 0, 0, false);
        self.emit_frames.clear();
    }

    fn enter_backward(&mut self) {
        self.own_slice.release_memory();
        self.gap_slice.release_memory();
        self.snap_slices.clear();
        self.end_sub = if self.unresolved.is_empty() || self.start_pos == NO_POS {
            EndSubPhase::Emit
        } else {
            EndSubPhase::BackwardResolve
        };
    }

    fn finish_end(&mut self, kind: MorselEndKind, needs_wake: bool) -> MorselEndStep {
        self.reset_morsel_state();
        self.is_active = false;
        MorselEndStep::new(kind, needs_wake)
    }

    pub fn open_morsel(&mut self, table: &Table, ordinal: usize) -> bool {
        self.reset_morsel_state();
        (self.pending_wake, self.ordinal) = (false, ordinal);
        self.is_active = !table.morsels().is_aborted();
        self.is_active
    }

    pub fn leave_morsel(&mut self, table: &Table) -> bool {
        let mut woke = self.take_pending_wake();
        if self.is_active && !self.is_linked {
            woke |= table.morsels().abort();
        }
        self.reset_morsel_state();
        self.is_active = false;
        woke
    }

    fn estimate_incoming_var_bytes(&self, columns: &[ColumnDesc], rows: usize) -> usize {
        let mut total = 0usize;
        for &(col, ty) in self.master_cols.iter() {
            if !ty.is_variable() {
                continue;
            }
            let Some(desc) = columns.get(col as usize) else {
                continue;
            };
            let aux_elem = match desc.layout {
                layout::VARCHAR | layout::ARRAY => 16u64,
                layout::STRING | layout::BINARY => 8u64,
                _ => 0u64,
            };
            if aux_elem > 0 && desc.aux_size >= aux_elem && desc.data_size > 0 {
                let col_rows = (desc.aux_size / aux_elem).max(1);
                let avg = (desc.data_size / col_rows) as usize;
                total = total.saturating_add(avg.saturating_mul(rows));
            }
        }
        total
    }

    fn is_mem_tight(&self, rows: usize) -> bool {
        let alloc = self.matches.allocator();
        alloc.query_limit().is_some_and(|_| {
            let need = (16 << 20).max(rows.saturating_mul(256));
            !alloc.has_room(need)
        })
    }

    fn exceeds_soft_budget(&self, columns: &[ColumnDesc], incoming_rows: usize) -> bool {
        let alloc = self.matches.allocator();
        let kept_bytes = self.left_kept.as_ref().map_or(0, KeptRows::memory_bytes);
        let row_stride = self.left_kept.as_ref().map_or_else(
            || self.master_cols.len().saturating_mul(16).max(8),
            |k| k.layout().stride().max(8),
        );
        let incoming_var = self.estimate_incoming_var_bytes(columns, incoming_rows);
        let meta = size_of::<u64>() + size_of::<UnresolvedRow>();
        let projected = kept_bytes
            .saturating_add(self.buffered_rows.saturating_mul(meta))
            .saturating_add(incoming_rows.saturating_mul(row_stride.saturating_add(meta)))
            .saturating_add(incoming_var)
            .saturating_add(self.own_slice.byte_len());
        match alloc.query_limit() {
            Some(limit) => {
                let headroom = (limit / 4).min(16 << 20);
                projected > (limit / 8).min(DEFAULT_SOFT_BUFFER_BYTES)
                    || !alloc.has_room(
                        incoming_rows
                            .saturating_mul(row_stride.saturating_add(64))
                            .saturating_add(incoming_var)
                            .saturating_add(headroom),
                    )
            }
            None => projected > DEFAULT_SOFT_BUFFER_BYTES,
        }
    }

    /// # Safety
    /// `columns` describes readable memory for `rows` rows.
    pub unsafe fn begin_batch(
        &mut self,
        table: &Table,
        bounds: &mut Bounds,
        search: &mut TableSearch,
        columns: &[ColumnDesc],
        rows: usize,
    ) -> KernelResult<MorselBatchAction> {
        debug_assert!(self.is_active);
        let left_key_col = search.spec().keys().left()[0] as usize;
        let left_key_desc = columns
            .get(left_key_col)
            .ok_or_else(|| KernelError::invalid("a key without its column"))?;
        if !self.kind.is_compatible_desc(left_key_desc) {
            return Ok(self.abort_for_fallback(table, false));
        }
        // SAFETY: forwarded to the caller, here and below.
        let b_err = match unsafe { bounds.read(columns, rows, &mut self.through, &mut self.after) }
        {
            Ok(e) => e,
            Err(err) if err.is_out_of_memory() => {
                let _ = take_last_alloc_error();
                return Ok(self.abort_for_fallback(table, false));
            }
            Err(err) => return Err(err),
        };
        let k_err = match unsafe {
            read_left_keys(
                self.kind,
                left_key_desc,
                table,
                rows,
                search.tier(),
                &mut self.key_reader,
                &mut self.translation,
                &mut self.left_keys,
                &mut self.through,
            )
        } {
            Ok(e) => e,
            Err(err) if err.is_out_of_memory() => {
                let _ = take_last_alloc_error();
                return Ok(self.abort_for_fallback(table, false));
            }
            Err(err) => return Err(err),
        };
        let c_err = match unsafe { search.read_check(columns, rows) } {
            Ok(e) => e,
            Err(err) if err.is_out_of_memory() => {
                let _ = take_last_alloc_error();
                return Ok(self.abort_for_fallback(table, false));
            }
            Err(err) => return Err(err),
        };
        if first_error(first_error(b_err, k_err.as_slice()), c_err.as_slice()).is_some() {
            return Ok(self.abort_for_fallback(table, false));
        }

        let first_time = table.first_time();
        let check = search.check_values()?;
        let (mut first_valid, mut prev_valid) = (None, self.last_bound);
        for i in 0..rows {
            let t = self.through[i];
            if t == NULL_TIME || t < first_time || check.is_some_and(|c| c[i] == 0) {
                self.through[i] = NULL_TIME;
                continue;
            }
            if t < prev_valid {
                return Ok(self.abort_for_fallback(table, false));
            }
            if first_valid.is_none() {
                first_valid = Some(t);
            }
            prev_valid = t;
        }

        if self.phase == DriverPhase::Idle {
            match table.morsels().predecessor_state(self.ordinal) {
                PredecessorState::Aborted => return Ok(self.abort_for_fallback(table, false)),
                PredecessorState::Linked { prev_end, prev_last_bound } => {
                    if let Some(fv) = first_valid {
                        if fv < prev_last_bound {
                            return Ok(self.abort_for_fallback(table, false));
                        }
                        let start = skip_empty_frames(table, prev_end);
                        (
                            self.first_bound,
                            self.start_pos,
                            self.cur_pos,
                            self.last_bound,
                        ) = (Some(fv), start, start, prev_valid);
                        self.phase = DriverPhase::Streaming;
                    } else {
                        self.matches.clear();
                        if ok_or_clear_oom(self.matches.resize(rows, NO_POS)).is_none() {
                            return Ok(self.abort_for_fallback(table, false));
                        }
                        (self.batch_rows, self.batch_row_cursor) = (rows, rows);
                        (self.emit_pos, self.emit_end, self.emit_is_prepared) = (0, rows, false);
                        return Ok(MorselBatchAction::Step);
                    }
                }
                PredecessorState::Pending => {
                    if self.exceeds_soft_budget(columns, rows) {
                        return Ok(self.abort_for_fallback(table, false));
                    }
                    if let Some(fv) = first_valid {
                        (self.first_bound, self.last_bound) = (Some(fv), prev_valid);
                    }
                    self.phase = DriverPhase::Deferred;
                }
            }
        } else {
            if table.morsels().is_aborted()
                || (self.phase == DriverPhase::Deferred && self.exceeds_soft_budget(columns, rows))
            {
                return Ok(self.abort_for_fallback(table, false));
            }
            if let Some(fv) = first_valid {
                self.first_bound.get_or_insert(fv);
                self.last_bound = prev_valid;
            }
        }

        (self.batch_rows, self.batch_row_cursor) = (rows, 0);
        if self.phase == DriverPhase::Streaming {
            if self.is_mem_tight(rows) && search.spec().has_variable_output() {
                return Ok(self.abort_for_fallback(table, false));
            }
            self.matches.clear();
            if ok_or_clear_oom(self.matches.resize(rows, NO_POS)).is_none()
                || !table
                    .morsels()
                    .snapshot_slices_before(self.ordinal, &mut self.snap_slices)
            {
                return Ok(self.abort_for_fallback(table, false));
            }
            (self.emit_pos, self.emit_end, self.emit_is_prepared) = (0, rows, false);
        } else {
            if !self.master_cols.is_empty() && self.left_kept.is_none() {
                match KeptRows::new(&self.master_cols, &[], self.matches.allocator()) {
                    Ok(kept) => self.left_kept = Some(kept),
                    Err(e) if e.is_out_of_memory() => {
                        let _ = take_last_alloc_error();
                        return Ok(self.abort_for_fallback(table, false));
                    }
                    Err(e) => return Err(e),
                }
            }
            if ok_or_clear_oom(self.matches.reserve(rows)).is_none()
                || ok_or_clear_oom(self.unresolved.reserve(rows)).is_none()
            {
                return Ok(self.abort_for_fallback(table, false));
            }
            if let Some(kept) = &mut self.left_kept {
                // SAFETY: `columns` stays valid for this call; `KeptRows::push` rolls back on Err.
                if let Err(err) =
                    unsafe { kept.push(columns, std::iter::repeat_n(0i64, rows), &[]) }
                {
                    if err.is_out_of_memory() {
                        let _ = take_last_alloc_error();
                        return Ok(self.abort_for_fallback(table, false));
                    }
                    return Err(err);
                }
            }
        }
        Ok(MorselBatchAction::Step)
    }

    fn rollback_deferred_batch(&mut self) {
        let kept_len = self.buffered_rows;
        self.matches.truncate(kept_len);
        let mut n = self.unresolved.len();
        while n > 0 && self.unresolved[n - 1].out_idx as usize >= kept_len {
            n -= 1;
        }
        self.unresolved.truncate(n);
        if let Some(kept) = &mut self.left_kept {
            kept.truncate_tail(kept_len);
        }
        (self.batch_rows, self.batch_row_cursor) = (0, 0);
    }

    fn abort_for_fallback(&mut self, table: &Table, record_wake: bool) -> MorselBatchAction {
        if table.morsels().abort() && record_wake {
            self.pending_wake = true;
        }
        if self.buffered_rows == 0 {
            self.reset_morsel_state();
            self.left_kept = None;
            self.own_slice.release_memory();
            self.gap_slice.release_memory();
            self.is_active = false;
            MorselBatchAction::Fallback
        } else {
            self.enter_backward();
            (self.phase, self.emit_pos, self.emit_is_prepared) =
                (DriverPhase::FlushBeforeFallback, 0, false);
            MorselBatchAction::FlushThenFallback
        }
    }

    /// # Safety
    /// The open frame in `search` stays readable for the duration of the call.
    pub unsafe fn step_batch(
        &mut self,
        table: &Table,
        search: &mut TableSearch,
        batch: &mut RowBatch,
    ) -> KernelResult<MorselBatchStep> {
        match self.phase {
            DriverPhase::Idle => {
                batch.clear();
                // SAFETY: forwarded to the caller.
                let done = unsafe { self.emit_chunk(search, batch, false) }?;
                debug_assert!(done);
                Ok(MorselBatchStep::DoneStreaming)
            }
            DriverPhase::Streaming => {
                if self.batch_row_cursor < self.batch_rows {
                    // SAFETY: forwarded to the caller.
                    match unsafe { self.sweep_batch(table, search, true) }? {
                        SweepStep::Ready => {}
                        SweepStep::NeedFrame => return Ok(MorselBatchStep::NeedFrame),
                        SweepStep::CapOrOom => {
                            let act = self.abort_for_fallback(table, true);
                            debug_assert_eq!(act, MorselBatchAction::Fallback);
                            return Ok(MorselBatchStep::Fallback);
                        }
                    }
                }
                batch.clear();
                // SAFETY: forwarded to the caller.
                if !unsafe { self.emit_chunk(search, batch, false) }? {
                    return Ok(MorselBatchStep::NeedFrame);
                }
                Ok(MorselBatchStep::DoneStreaming)
            }
            DriverPhase::Deferred => {
                if self.start_pos == NO_POS {
                    if let Some(first_b) = self.first_bound {
                        // SAFETY: forwarded to the caller.
                        let Some(pos) = (unsafe { find_upper_bound(table, search, first_b) })?
                        else {
                            return Ok(MorselBatchStep::NeedFrame);
                        };
                        (self.start_pos, self.cur_pos) = (pos, pos);
                    } else {
                        let rem = self.batch_rows - self.batch_row_cursor;
                        if ok_or_clear_oom(self.matches.extend_with(rem, NO_POS)).is_none() {
                            // SAFETY: forwarded to the caller.
                            return unsafe { self.abort_deferred_in_step(table, search, batch) };
                        }
                        self.batch_row_cursor = self.batch_rows;
                        self.buffered_rows += self.batch_rows;
                        return Ok(MorselBatchStep::DoneBuffered);
                    }
                }
                if self.batch_row_cursor < self.batch_rows {
                    // SAFETY: forwarded to the caller.
                    match unsafe { self.sweep_batch(table, search, false) }? {
                        SweepStep::Ready => {}
                        SweepStep::NeedFrame => return Ok(MorselBatchStep::NeedFrame),
                        SweepStep::CapOrOom => {
                            // SAFETY: forwarded to the caller.
                            return unsafe { self.abort_deferred_in_step(table, search, batch) };
                        }
                    }
                }
                self.buffered_rows += self.batch_rows;
                Ok(MorselBatchStep::DoneBuffered)
            }
            // SAFETY: forwarded to the caller.
            DriverPhase::FlushBeforeFallback => unsafe {
                self.drive_flush_step(table, search, batch)
            },
            DriverPhase::Ending => Err(KernelError::invalid("step_batch called while ending")),
        }
    }

    /// # Safety
    /// As for [`MorselDriver::step_batch`].
    unsafe fn abort_deferred_in_step(
        &mut self,
        table: &Table,
        search: &mut TableSearch,
        batch: &mut RowBatch,
    ) -> KernelResult<MorselBatchStep> {
        self.rollback_deferred_batch();
        match self.abort_for_fallback(table, true) {
            MorselBatchAction::Fallback => Ok(MorselBatchStep::Fallback),
            MorselBatchAction::FlushThenFallback => unsafe {
                self.drive_flush_step(table, search, batch)
            },
            MorselBatchAction::Step => unreachable!(),
        }
    }

    /// # Safety
    /// As for [`MorselDriver::step_batch`].
    unsafe fn drive_flush_step(
        &mut self,
        table: &Table,
        search: &mut TableSearch,
        batch: &mut RowBatch,
    ) -> KernelResult<MorselBatchStep> {
        match unsafe { self.step_flush_or_emit(table, search, batch) }? {
            FlushProgress::NeedFrame => Ok(MorselBatchStep::NeedFrame),
            FlushProgress::OutputMore => Ok(MorselBatchStep::FlushOutputMore),
            FlushProgress::OutputLast => {
                self.reset_morsel_state();
                self.left_kept = None;
                self.is_active = false;
                Ok(MorselBatchStep::FlushOutputLast)
            }
        }
    }

    /// # Safety
    /// The open frame in `search` stays readable for the duration of the call.
    pub unsafe fn step_end_morsel(
        &mut self,
        table: &Table,
        search: &mut TableSearch,
        batch: &mut RowBatch,
        is_drain: bool,
    ) -> KernelResult<MorselEndStep> {
        if !self.is_active {
            return Ok(MorselEndStep::new(
                MorselEndKind::Done,
                self.take_pending_wake(),
            ));
        }
        let mut needs_wake = self.take_pending_wake();
        if self.phase != DriverPhase::Ending {
            self.phase = DriverPhase::Ending;
            if is_drain {
                if !self.is_linked {
                    needs_wake |= table.morsels().abort();
                }
                if self.buffered_rows == 0 {
                    return Ok(self.finish_end(MorselEndKind::Done, needs_wake));
                }
                self.enter_backward();
                (self.emit_pos, self.emit_is_prepared) = (0, false);
                if needs_wake {
                    return Ok(MorselEndStep::new(MorselEndKind::Continue, true));
                }
            } else if self.buffered_rows == 0 && self.first_bound.is_some() {
                let slice = mem::replace(
                    &mut self.own_slice,
                    SliceTable::new(self.has_times, self.matches.allocator()),
                );
                let res = table.morsels().publish_link(
                    self.ordinal,
                    Some(slice),
                    self.cur_pos,
                    self.last_bound,
                    true,
                );
                self.is_linked = res == PublishResult::Linked;
                return Ok(self.finish_end(MorselEndKind::Done, needs_wake | res.needs_wake()));
            } else {
                (self.end_sub, self.emit_pos, self.emit_is_prepared) =
                    (EndSubPhase::WaitPredecessor, 0, false);
            }
        }

        loop {
            match self.end_sub {
                EndSubPhase::WaitPredecessor => {
                    match table.morsels().predecessor_state(self.ordinal) {
                        PredecessorState::Pending => {
                            return Ok(MorselEndStep::new(
                                MorselEndKind::WaitPredecessor,
                                needs_wake,
                            ));
                        }
                        PredecessorState::Aborted => self.enter_backward(),
                        PredecessorState::Linked { prev_end, prev_last_bound } => {
                            let prev_end = skip_empty_frames(table, prev_end);
                            if let Some(first_b) = self.first_bound {
                                let norm_start = skip_empty_frames(table, self.start_pos);
                                if norm_start > self.start_pos {
                                    self.cur_pos = self.cur_pos.max(norm_start);
                                    self.start_pos = norm_start;
                                }
                                if prev_last_bound > first_b || prev_end > self.start_pos {
                                    needs_wake |= table.morsels().abort();
                                    self.enter_backward();
                                    if needs_wake {
                                        return Ok(MorselEndStep::new(
                                            MorselEndKind::Continue,
                                            true,
                                        ));
                                    }
                                } else {
                                    (self.gap_cur, self.end_sub) =
                                        (prev_end, EndSubPhase::SweepGap);
                                }
                            } else {
                                let res = table.morsels().publish_link(
                                    self.ordinal,
                                    None,
                                    prev_end,
                                    prev_last_bound,
                                    true,
                                );
                                self.is_linked = res == PublishResult::Linked;
                                needs_wake |= res.needs_wake();
                                self.end_sub = EndSubPhase::Emit;
                                if self.buffered_rows > 0 && needs_wake {
                                    return Ok(MorselEndStep::new(MorselEndKind::Continue, true));
                                }
                            }
                        }
                    }
                }
                EndSubPhase::SweepGap => {
                    if self.gap_cur < self.start_pos {
                        if needs_wake {
                            return Ok(MorselEndStep::new(MorselEndKind::Continue, true));
                        }
                        // SAFETY: forwarded to the caller.
                        match unsafe {
                            sweep_into_slice(
                                self.kind,
                                table,
                                search,
                                &mut self.right_key_reader,
                                &mut self.gap_slice,
                                &mut self.gap_cur,
                                self.start_pos,
                            )
                        }? {
                            SweepStep::Ready => {}
                            SweepStep::NeedFrame => {
                                return Ok(MorselEndStep::new(MorselEndKind::NeedFrame, false));
                            }
                            SweepStep::CapOrOom => {
                                needs_wake |= table.morsels().abort();
                                self.enter_backward();
                                if needs_wake {
                                    return Ok(MorselEndStep::new(MorselEndKind::Continue, true));
                                }
                                continue;
                            }
                        }
                    }
                    if !self.gap_slice.is_empty()
                        && !self.own_slice.try_merge_if_absent(&self.gap_slice)
                    {
                        needs_wake |= table.morsels().abort();
                        self.enter_backward();
                        if needs_wake {
                            return Ok(MorselEndStep::new(MorselEndKind::Continue, true));
                        }
                        continue;
                    }
                    let slice = mem::replace(
                        &mut self.own_slice,
                        SliceTable::new(self.has_times, self.matches.allocator()),
                    );
                    let is_already_resolved = self.unresolved.is_empty();
                    let res = table.morsels().publish_link(
                        self.ordinal,
                        Some(slice),
                        self.cur_pos,
                        self.last_bound,
                        is_already_resolved,
                    );
                    self.is_linked = res == PublishResult::Linked;
                    needs_wake |= res.needs_wake();
                    if res == PublishResult::Linked {
                        self.end_sub = if is_already_resolved {
                            self.gap_slice.clear_for_reuse();
                            EndSubPhase::Emit
                        } else {
                            EndSubPhase::ResolvePrior
                        };
                    } else {
                        // Never enter `ResolvePrior` when linking failed or aborted.
                        self.enter_backward();
                    }
                    if needs_wake {
                        return Ok(MorselEndStep::new(MorselEndKind::Continue, true));
                    }
                }
                EndSubPhase::ResolvePrior => {
                    if !self.resolve_unresolved_from_prior(table) {
                        needs_wake |= table.morsels().abort();
                        self.enter_backward();
                        if needs_wake {
                            return Ok(MorselEndStep::new(MorselEndKind::Continue, true));
                        }
                        continue;
                    }
                    needs_wake |= table.morsels().mark_resolved(self.ordinal);
                    self.gap_slice.clear_for_reuse();
                    self.snap_slices.clear();
                    self.end_sub = EndSubPhase::Emit;
                    if needs_wake {
                        return Ok(MorselEndStep::new(MorselEndKind::Continue, true));
                    }
                }
                EndSubPhase::BackwardResolve | EndSubPhase::Emit => {
                    if self.buffered_rows == 0 {
                        return Ok(self.finish_end(MorselEndKind::Done, needs_wake));
                    }
                    if needs_wake {
                        return Ok(MorselEndStep::new(MorselEndKind::Continue, true));
                    }
                    // SAFETY: forwarded to the caller.
                    return Ok(
                        match unsafe { self.step_flush_or_emit(table, search, batch) }? {
                            FlushProgress::NeedFrame => {
                                MorselEndStep::new(MorselEndKind::NeedFrame, false)
                            }
                            FlushProgress::OutputMore => {
                                MorselEndStep::new(MorselEndKind::OutputMore, false)
                            }
                            FlushProgress::OutputLast => {
                                self.finish_end(MorselEndKind::OutputLast, false)
                            }
                        },
                    );
                }
                EndSubPhase::Done => return Ok(self.finish_end(MorselEndKind::Done, needs_wake)),
            }
        }
    }

    #[inline(always)]
    fn lookup_prior(&self, key: u64, prefix: Option<&SliceTable>) -> RowLoc {
        for slice in self.snap_slices.iter().rev() {
            let loc = slice.get(key);
            if !loc.is_none() {
                return loc;
            }
        }
        prefix.map_or(RowLoc::NONE, |p| p.get(key))
    }

    fn resolve_unresolved_from_prior(&mut self, table: &Table) -> bool {
        let coord = table.morsels();
        if !coord.snapshot_slices_before(self.ordinal, &mut self.snap_slices) {
            return false;
        }
        let prefix_guard = coord.prefix.read().unwrap_or_else(|e| e.into_inner());
        let prefix = prefix_guard.as_ref();
        let has_times = self.has_times;
        for row in self.unresolved.iter() {
            let mut loc = self.gap_slice.get(row.key);
            if loc.is_none() {
                loc = self.lookup_prior(row.key, prefix);
            }
            if !loc.is_none() && (!has_times || loc.time > row.after) {
                self.matches[row.out_idx as usize] = loc.pos;
            }
        }
        self.unresolved.clear();
        true
    }

    /// # Safety
    /// The open frame in `search` stays readable for the duration of the call.
    unsafe fn step_flush_or_emit(
        &mut self,
        table: &Table,
        search: &mut TableSearch,
        batch: &mut RowBatch,
    ) -> KernelResult<FlushProgress> {
        if self.end_sub == EndSubPhase::BackwardResolve {
            // SAFETY: forwarded to the caller.
            if !unsafe { self.step_backward_resolve(table, search) }? {
                return Ok(FlushProgress::NeedFrame);
            }
            self.end_sub = EndSubPhase::Emit;
        }
        if !self.emit_is_prepared {
            let chunk_rows = if self.is_mem_tight(BATCH_ROWS) && search.spec().has_variable_output()
            {
                READ_ROWS
            } else {
                BATCH_ROWS
            };
            self.emit_end = (self.emit_pos + chunk_rows).min(self.buffered_rows);
        }
        batch.clear();
        // SAFETY: forwarded to the caller.
        if !unsafe { self.emit_chunk(search, batch, true) }? {
            return Ok(FlushProgress::NeedFrame);
        }
        (self.emit_pos, self.emit_is_prepared) = (self.emit_end, false);
        if self.emit_pos < self.buffered_rows {
            Ok(FlushProgress::OutputMore)
        } else {
            self.end_sub = EndSubPhase::Done;
            Ok(FlushProgress::OutputLast)
        }
    }

    /// Advances `self.cur_pos` up through `target_time`, sweeping right rows into `self.own_slice`.
    ///
    /// # Safety
    /// The open frame in `search` stays readable for the duration of the call.
    unsafe fn advance_sweep_to(
        &mut self,
        table: &Table,
        search: &mut TableSearch,
        target_time: i64,
    ) -> KernelResult<SweepStep> {
        let frames = table.frames();
        loop {
            let cur_f = pos_frame(self.cur_pos);
            if cur_f >= frames || table.time_before(cur_f) > target_time {
                return Ok(SweepStep::Ready);
            }
            if is_frame_known_empty(table, cur_f) {
                self.cur_pos = pack_pos(cur_f + 1, 0);
                continue;
            }
            // SAFETY: forwarded to the caller.
            if !unsafe { ensure_frame(search, cur_f) }? {
                return Ok(SweepStep::NeedFrame);
            }
            let f_rows = search.frame.row_count();
            let mut cur_r = pos_row(self.cur_pos);
            if cur_r >= f_rows {
                self.cur_pos = pack_pos(cur_f + 1, 0);
                continue;
            }
            // SAFETY: `search.frame` is open and readable.
            let times = unsafe { search.frame.times() };
            let end_r = if times[cur_r] > target_time {
                cur_r
            } else {
                cur_r + count_through_tiered(search.tier(), &times[cur_r..], target_time, 0)
            };
            if end_r > cur_r {
                // SAFETY: frame is open and `cur_r..end_r <= f_rows`.
                if !unsafe {
                    sweep_frame_slice(
                        self.kind,
                        search,
                        &mut self.right_key_reader,
                        &mut self.own_slice,
                        cur_f,
                        cur_r..end_r,
                    )?
                } {
                    return Ok(SweepStep::CapOrOom);
                }
                cur_r = end_r;
            }
            if cur_r >= f_rows {
                self.cur_pos = pack_pos(cur_f + 1, 0);
                continue;
            }
            self.cur_pos = pack_pos(cur_f, cur_r);
            return Ok(SweepStep::Ready);
        }
    }

    /// Sweeps right rows forward for either a streaming or deferred batch.
    ///
    /// # Safety
    /// The open frame in `search` stays readable for the duration of the call.
    unsafe fn sweep_batch(
        &mut self,
        table: &Table,
        search: &mut TableSearch,
        is_streaming: bool,
    ) -> KernelResult<SweepStep> {
        let prefix_guard = is_streaming.then(|| {
            table
                .morsels()
                .prefix
                .read()
                .unwrap_or_else(|e| e.into_inner())
        });
        let prefix = prefix_guard.as_deref().and_then(Option::as_ref);
        let has_times = self.has_times;
        while self.batch_row_cursor < self.batch_rows {
            let i = self.batch_row_cursor;
            let t = self.through[i];
            if t == NULL_TIME {
                if is_streaming {
                    self.matches[i] = NO_POS;
                } else if ok_or_clear_oom(self.matches.push(NO_POS)).is_none() {
                    return Ok(SweepStep::CapOrOom);
                }
                self.batch_row_cursor += 1;
                continue;
            }
            // SAFETY: forwarded to the caller.
            match unsafe { self.advance_sweep_to(table, search, t) }? {
                SweepStep::Ready => {}
                other => return Ok(other),
            }
            let key = self.left_keys[i];
            let mut loc = self.own_slice.get(key);
            if is_streaming {
                if loc.is_none() {
                    loc = self.lookup_prior(key, prefix);
                }
                self.matches[i] = if !loc.is_none() && (!has_times || loc.time > self.after[i]) {
                    loc.pos
                } else {
                    NO_POS
                };
            } else if !loc.is_none() {
                let matched = if !has_times || loc.time > self.after[i] {
                    loc.pos
                } else {
                    NO_POS
                };
                if ok_or_clear_oom(self.matches.push(matched)).is_none() {
                    return Ok(SweepStep::CapOrOom);
                }
            } else {
                let out_idx = self.matches.len() as u32;
                let row = UnresolvedRow {
                    out_idx,
                    key,
                    after: if has_times { self.after[i] } else { i64::MIN },
                };
                if ok_or_clear_oom(self.matches.push(NO_POS)).is_none()
                    || ok_or_clear_oom(self.unresolved.push(row)).is_none()
                {
                    return Ok(SweepStep::CapOrOom);
                }
            }
            self.batch_row_cursor += 1;
        }
        Ok(SweepStep::Ready)
    }

    /// # Safety
    /// The open frame in `search` stays readable for the duration of the call.
    unsafe fn step_backward_resolve(
        &mut self,
        table: &Table,
        search: &mut TableSearch,
    ) -> KernelResult<bool> {
        if !self.back_is_init {
            self.init_backward_wanted()?;
            self.back_is_init = true;
        }
        let has_times = self.has_times;
        while self.back_remaining > 0 && self.back_pos > pack_pos(0, 0) {
            let (mut f, mut end_r) = (pos_frame(self.back_pos), pos_row(self.back_pos));
            if end_r == 0 {
                if f == 0 {
                    break;
                }
                f -= 1;
                if has_times && table.time_after(f) <= self.back_min_after {
                    break;
                }
                if is_frame_known_empty(table, f) {
                    self.back_pos = pack_pos(f, 0);
                    continue;
                }
                // SAFETY: forwarded to the caller.
                if !unsafe { ensure_frame(search, f) }? {
                    return Ok(false);
                }
                end_r = search.frame.row_count();
                if end_r == 0 {
                    self.back_pos = pack_pos(f, 0);
                    continue;
                }
            } else if !unsafe { ensure_frame(search, f) }? {
                return Ok(false);
            }
            // SAFETY: `search.frame` is open at `f` and `end_r <= frame.row_count()`.
            if unsafe { self.scan_frame_backward(search, f, end_r) }? {
                break;
            }
            self.back_pos = pack_pos(f, 0);
        }
        self.unresolved.clear();
        self.back_is_init = false;
        Ok(true)
    }

    fn init_backward_wanted(&mut self) -> KernelResult<()> {
        (
            self.back_pos,
            self.back_remaining,
            self.back_null_head,
            self.back_min_after,
        ) = (self.start_pos, 0, NO_ROW, i64::MAX);
        let count = self.unresolved.len();
        if count == 0 {
            return Ok(());
        }
        let cap = (count * 2).max(64).next_power_of_two();
        self.back_wanted.clear();
        self.back_wanted.resize(cap, WantedEntry::EMPTY)?;
        self.back_next.clear();
        self.back_next.resize(count, NO_ROW)?;
        let mask = cap - 1;
        for (idx, row) in self.unresolved.iter().enumerate() {
            if self.has_times {
                self.back_min_after = self.back_min_after.min(row.after);
            }
            if row.key == EMPTY_KEY {
                self.back_remaining += usize::from(self.back_null_head == NO_ROW);
                self.back_next[idx] = mem::replace(&mut self.back_null_head, idx as u32);
                continue;
            }
            let mut slot = fib_slot(row.key, mask);
            loop {
                let e = &mut self.back_wanted[slot];
                if e.key == row.key {
                    self.back_next[idx] = mem::replace(&mut e.head, idx as u32);
                    break;
                }
                if e.key == EMPTY_KEY {
                    *e = WantedEntry { key: row.key, head: idx as u32 };
                    self.back_remaining += 1;
                    break;
                }
                slot = (slot + 1) & mask;
            }
        }
        Ok(())
    }

    /// # Safety
    /// `search.frame` is open at `f` and `end_r <= frame.row_count()`.
    unsafe fn scan_frame_backward(
        &mut self,
        search: &mut TableSearch,
        f: usize,
        end_r: usize,
    ) -> KernelResult<bool> {
        // SAFETY: `search.frame` is open and readable.
        let times = unsafe { search.frame.times() };
        let lo = if self.has_times {
            times[..end_r].partition_point(|&t| t <= self.back_min_after)
        } else {
            0
        };
        let Self {
            kind,
            has_times,
            right_key_reader,
            matches,
            unresolved,
            back_remaining,
            back_null_head,
            back_wanted,
            back_next,
            ..
        } = self;
        let mut scanned = 0u64;
        // SAFETY: `search.frame` is open at `f` and `lo..end_r <= row_count`.
        let res = unsafe {
            visit_right_keys::<true>(
                *kind,
                search,
                right_key_reader,
                lo..end_r,
                |r, key, _, rt| {
                    scanned += 1;
                    if let Some(key) = key {
                        try_match_backward_key(
                            *has_times,
                            unresolved,
                            matches,
                            back_wanted,
                            back_next,
                            back_null_head,
                            back_remaining,
                            key,
                            pack_pos(f, r),
                            rt,
                        );
                    }
                    *back_remaining > 0
                },
            )
        };
        search.rows_read += scanned;
        if res? == VisitResult::Incompatible {
            return Err(KernelError::invalid("incompatible right key column type"));
        }
        Ok(*back_remaining == 0 || (*has_times && lo > 0))
    }

    /// # Safety
    /// `left_kept` holds at least `buffered_rows` rows and `emit_end <= buffered_rows`.
    unsafe fn share_left_kept(
        &mut self,
        batch: &mut RowBatch,
        include_left: bool,
    ) -> KernelResult<()> {
        if include_left {
            if let Some(kept) = &self.left_kept {
                // SAFETY: forwarded to the caller.
                unsafe {
                    kept.share(
                        self.emit_pos as u32..self.emit_end as u32,
                        self.buffered_rows,
                        &mut self.left_addresses,
                        batch,
                    )?;
                }
            }
        }
        Ok(())
    }

    /// Copies distinct matched rows from open `frame` into `search.held`, deduplicating repeated
    /// hits to the same right row.
    ///
    /// # Safety
    /// `search.frame` is open at `frame` and readable.
    unsafe fn take_frame_rows(
        &mut self,
        search: &mut TableSearch,
        frame: usize,
    ) -> KernelResult<()> {
        let chunk = &self.matches[self.emit_pos..self.emit_end];
        self.emit_dedup.clear();
        self.emit_dedup.reserve(chunk.len())?;
        for (idx, &pos) in chunk.iter().enumerate() {
            if pos != NO_POS && pos_frame(pos) == frame {
                self.emit_dedup
                    .push(((pos_row(pos) as u64) << 32) | (idx as u64))?;
            }
        }
        if self.emit_dedup.is_empty() {
            return Ok(());
        }
        self.emit_dedup.sort_unstable();
        let (mut prev_row, mut prev_place) = (usize::MAX, NO_ROW);
        for &packed in self.emit_dedup.iter() {
            let (row, idx) = ((packed >> 32) as usize, (packed as u32) as usize);
            if row != prev_row {
                // SAFETY: frame is open and readable.
                prev_place = unsafe { search.held.take(&search.frame, row) }.inspect_err(|_| {
                    search.held.discard_taken();
                })?;
                prev_row = row;
            }
            self.emit_places[idx] = prev_place;
        }
        // SAFETY: frame is open and readable.
        unsafe { search.held.copy_taken(&search.frame) }.inspect_err(|_| {
            search.held.discard_taken();
        })
    }

    /// # Safety
    /// The open frame in `search` stays readable for the duration of the call.
    unsafe fn emit_chunk(
        &mut self,
        search: &mut TableSearch,
        batch: &mut RowBatch,
        include_left: bool,
    ) -> KernelResult<bool> {
        let count = self.emit_end - self.emit_pos;
        if !self.emit_is_prepared {
            self.emit_frames.clear();
            for &pos in &self.matches[self.emit_pos..self.emit_end] {
                if pos != NO_POS {
                    let f = pos_frame(pos);
                    if !self.emit_frames.contains(&f) {
                        self.emit_frames.push(f)?;
                    }
                }
            }
            if self.emit_frames.len() > 1 {
                self.emit_frames.sort_unstable();
                if let Some(open_f) = search.frame.number() {
                    if let Some(idx) = self.emit_frames.iter().position(|&f| f == open_f) {
                        self.emit_frames.swap(0, idx);
                    }
                }
                search.held.clear()?;
            }
            self.emit_frame_cursor = 0;
            self.emit_places.clear();
            self.emit_places.resize(count, NO_ROW)?;
            self.emit_is_prepared = true;
        }

        if self.emit_frames.is_empty() {
            // SAFETY: `NO_ROW` reads only `KeptRows::null_row`.
            unsafe {
                self.share_left_kept(batch, include_left)?;
                search.held.rows().share(
                    std::iter::repeat_n(NO_ROW, count),
                    count,
                    &mut self.right_addresses,
                    batch,
                )?;
            }
            batch.end(count, None)?;
            self.emit_is_prepared = false;
            return Ok(true);
        }

        if self.emit_frames.len() == 1 && self.emit_frame_cursor == 0 {
            let f = self.emit_frames[0];
            // SAFETY: forwarded to the caller.
            if !unsafe { ensure_frame(search, f) }? {
                return Ok(false);
            }
            if search.frame_can_gather_direct() {
                self.emit_direct_rows.clear();
                self.emit_direct_rows.reserve(count)?;
                for &pos in &self.matches[self.emit_pos..self.emit_end] {
                    self.emit_direct_rows.push(if pos == NO_POS {
                        NO_ROW
                    } else {
                        pos_row(pos) as u32
                    })?;
                }
                // SAFETY: frame `f` is open, dense fixed-width, and every row is in bounds.
                unsafe {
                    self.share_left_kept(batch, include_left)?;
                    search.share_direct_rows(&self.emit_direct_rows, batch)?;
                }
                batch.end(count, None)?;
                self.emit_is_prepared = false;
                return Ok(true);
            }
            search.held.clear()?;
        }

        while self.emit_frame_cursor < self.emit_frames.len() {
            let f = self.emit_frames[self.emit_frame_cursor];
            // SAFETY: forwarded to the caller.
            if !unsafe { ensure_frame(search, f) }? {
                return Ok(false);
            }
            // SAFETY: frame `f` is open and readable.
            unsafe { self.take_frame_rows(search, f) }?;
            self.emit_frame_cursor += 1;
        }
        // SAFETY: all referenced rows were copied into `search.held`.
        unsafe {
            self.share_left_kept(batch, include_left)?;
            search.held.rows().share(
                self.emit_places.iter().copied(),
                count,
                &mut self.right_addresses,
                batch,
            )?;
        }
        batch.end(count, None)?;
        self.emit_is_prepared = false;
        Ok(true)
    }
}

enum FlushProgress {
    NeedFrame,
    OutputMore,
    OutputLast,
}

#[inline(always)]
fn is_frame_known_empty(table: &Table, frame: usize) -> bool {
    table.is_empty(frame) || table.start(frame + 1) == table.start(frame)
}

#[inline]
fn skip_empty_frames(table: &Table, mut pos: u64) -> u64 {
    let frames = table.frames();
    while pos_row(pos) == 0 {
        let f = pos_frame(pos);
        if f >= frames || !is_frame_known_empty(table, f) {
            break;
        }
        pos = pack_pos(f + 1, 0);
    }
    pos
}

/// # Safety
/// The currently open frame in `search` stays readable for the duration of the call.
#[inline]
unsafe fn ensure_frame(search: &mut TableSearch, frame: usize) -> KernelResult<bool> {
    if search.frame.number() == Some(frame) {
        return Ok(true);
    }
    if !search.held.is_copied() {
        // SAFETY: forwarded to the caller.
        unsafe { search.held.copy_taken(&search.frame) }?;
    }
    search.frame.close();
    search.set_wanted(frame);
    Ok(false)
}

/// # Safety
/// The open frame in `search` stays readable for the duration of the call.
unsafe fn find_upper_bound(
    table: &Table,
    search: &mut TableSearch,
    target_time: i64,
) -> KernelResult<Option<u64>> {
    loop {
        match table.find(target_time) {
            Place::Nowhere => return Ok(Some(skip_empty_frames(table, pack_pos(0, 0)))),
            Place::Ask(f) | Place::Frame(f) => {
                // SAFETY: forwarded to the caller.
                if !unsafe { ensure_frame(search, f) }? {
                    return Ok(None);
                }
                let f_rows = search.frame.row_count();
                if f_rows == 0 {
                    continue;
                }
                // SAFETY: frame `f` is open and readable.
                let times = unsafe { search.frame.times() };
                if times[0] > target_time {
                    continue;
                }
                let r = count_through_tiered(search.tier(), times, target_time, 0);
                return Ok(Some(if r >= f_rows {
                    skip_empty_frames(table, pack_pos(f + 1, 0))
                } else {
                    pack_pos(f, r)
                }));
            }
        }
    }
}

/// # Safety
/// The open frame in `search` stays readable for the duration of the call.
unsafe fn sweep_into_slice(
    kind: SliceKeyKind,
    table: &Table,
    search: &mut TableSearch,
    reader: &mut ColumnReader,
    dst: &mut SliceTable,
    cur_pos: &mut u64,
    end_pos: u64,
) -> KernelResult<SweepStep> {
    let frames = table.frames();
    while *cur_pos < end_pos {
        let f = pos_frame(*cur_pos);
        if f >= frames {
            *cur_pos = end_pos;
            return Ok(SweepStep::Ready);
        }
        if is_frame_known_empty(table, f) {
            *cur_pos = pack_pos(f + 1, 0).min(end_pos);
            continue;
        }
        // SAFETY: forwarded to the caller.
        if !unsafe { ensure_frame(search, f) }? {
            return Ok(SweepStep::NeedFrame);
        }
        let f_rows = search.frame.row_count();
        let start_r = pos_row(*cur_pos);
        let target_r = if f == pos_frame(end_pos) {
            pos_row(end_pos).min(f_rows)
        } else {
            f_rows
        };
        if start_r < target_r
            && !unsafe { sweep_frame_slice(kind, search, reader, dst, f, start_r..target_r) }?
        {
            return Ok(SweepStep::CapOrOom);
        }
        *cur_pos = if f == pos_frame(end_pos) {
            end_pos
        } else {
            pack_pos(f + 1, 0)
        };
    }
    Ok(SweepStep::Ready)
}

#[inline(always)]
#[allow(clippy::too_many_arguments)]
fn try_match_backward_key(
    has_times: bool,
    unresolved: &[UnresolvedRow],
    matches: &mut [u64],
    back_wanted: &mut [WantedEntry],
    back_next: &[u32],
    back_null_head: &mut u32,
    back_remaining: &mut usize,
    key: u64,
    pos: u64,
    time: i64,
) {
    let resolve = |mut head: u32, matches: &mut [u64]| {
        while head != NO_ROW {
            let row = unresolved[head as usize];
            if !has_times || time > row.after {
                matches[row.out_idx as usize] = pos;
            }
            head = back_next[head as usize];
        }
    };
    if key == EMPTY_KEY {
        if *back_null_head != NO_ROW {
            let head = mem::replace(back_null_head, NO_ROW);
            resolve(head, matches);
            *back_remaining -= 1;
        }
        return;
    }
    let mask = back_wanted.len() - 1;
    let mut slot = fib_slot(key, mask);
    loop {
        let e = &mut back_wanted[slot];
        if e.key == key {
            if e.head != NO_ROW {
                let head = mem::replace(&mut e.head, NO_ROW);
                resolve(head, matches);
                *back_remaining -= 1;
            }
            return;
        }
        if e.key == EMPTY_KEY {
            return;
        }
        slot = (slot + 1) & mask;
    }
}

#[inline]
fn visit_dense_keys<const REVERSE: bool, T: Copy>(
    raw: &[T],
    times: &[i64],
    range: Range<usize>,
    decode: impl Fn(T) -> Option<u64>,
    mut on_key: impl FnMut(usize, Option<u64>, Option<u64>, i64) -> bool,
) -> bool {
    if REVERSE {
        for r in range.rev() {
            if !on_key(r, decode(raw[r]), None, times[r]) {
                return false;
            }
        }
    } else {
        let end = range.end;
        for r in range {
            let pk = (r + PREFETCH_DIST < end)
                .then(|| decode(raw[r + PREFETCH_DIST]))
                .flatten();
            if !on_key(r, decode(raw[r]), pk, times[r]) {
                return false;
            }
        }
    }
    true
}

#[derive(Copy, Clone, Debug, PartialEq, Eq)]
enum VisitResult {
    Completed,
    Stopped,
    Incompatible,
}

/// Visits every row in `range` of the currently open frame (`REVERSE = false` forward with
/// lookahead prefetch key, `REVERSE = true` backward), calling `on_key(r, key, prefetch_key, time)`.
///
/// # Safety
/// `search.frame` is open and `range.end <= search.frame.row_count()`.
unsafe fn visit_right_keys<const REVERSE: bool>(
    kind: SliceKeyKind,
    search: &TableSearch,
    reader: &mut ColumnReader,
    range: Range<usize>,
    mut on_key: impl FnMut(usize, Option<u64>, Option<u64>, i64) -> bool,
) -> KernelResult<VisitResult> {
    if range.is_empty() {
        return Ok(VisitResult::Completed);
    }
    let desc = *search
        .frame
        .columns()
        .get(search.spec().right_keys()[0] as usize)
        .ok_or_else(|| KernelError::invalid("a frame without a key column"))?;
    if !kind.is_compatible_desc(&desc) {
        return Ok(VisitResult::Incompatible);
    }
    // SAFETY: `search.frame` is open and readable.
    let times = unsafe { search.frame.times() };
    let is_finer_nano = kind.is_finer_nano(&desc);
    let dense = match kind {
        SliceKeyKind::Symbol { sym_count, is_null_equal } => {
            dense_slice::<u32>(&desc, SqlType::SYMBOL, range.end).map(|raw| {
                visit_dense_keys::<REVERSE, _>(
                    raw,
                    times,
                    range.clone(),
                    |c| decode_symbol(c, sym_count, is_null_equal),
                    &mut on_key,
                )
            })
        }
        SliceKeyKind::Int { is_null_equal } => dense_slice::<i32>(&desc, SqlType::INT, range.end)
            .map(|raw| {
                visit_dense_keys::<REVERSE, _>(
                    raw,
                    times,
                    range.clone(),
                    |v| decode_int(v, is_null_equal),
                    &mut on_key,
                )
            }),
        SliceKeyKind::Long64 { ty, is_null_equal } => {
            let raw_ty = if is_finer_nano {
                SqlType::TIMESTAMP_NANO
            } else {
                ty
            };
            dense_slice::<i64>(&desc, raw_ty, range.end).map(|raw| {
                visit_dense_keys::<REVERSE, _>(
                    raw,
                    times,
                    range.clone(),
                    |v| decode_i64(v, is_finer_nano, is_null_equal),
                    &mut on_key,
                )
            })
        }
    };
    if let Some(completed) = dense {
        return Ok(if completed {
            VisitResult::Completed
        } else {
            VisitResult::Stopped
        });
    }

    let (tier, read_desc) = (search.tier(), patch_nano_desc(desc, is_finer_nano));
    let mut chunk_pos = if REVERSE { range.end } else { range.start };
    while if REVERSE {
        chunk_pos > range.start
    } else {
        chunk_pos < range.end
    } {
        let (chunk_start, len) = if REVERSE {
            let s = chunk_pos.saturating_sub(READ_ROWS).max(range.start);
            (s, chunk_pos - s)
        } else {
            (chunk_pos, (range.end - chunk_pos).min(READ_ROWS))
        };
        let chunk_desc = column_from(&read_desc, chunk_start)?;
        // SAFETY: open frame is readable.
        unsafe { reader.read(&chunk_desc, 0, len, tier) }?;
        if !reader.errors().is_empty() {
            return Err(KernelError::invalid("a key of a table that failed"));
        }
        for step in 0..len {
            let offset = if REVERSE { len - 1 - step } else { step };
            let r = chunk_start + offset;
            let key = read_key_from_vector(kind, is_finer_nano, reader.vector(), offset)?;
            if !on_key(r, key, None, times[r]) {
                return Ok(VisitResult::Stopped);
            }
        }
        chunk_pos = if REVERSE {
            chunk_start
        } else {
            chunk_start + len
        };
    }
    Ok(VisitResult::Completed)
}

/// # Safety
/// `search.frame` is open at `f` and `range.end <= search.frame.row_count()`.
unsafe fn sweep_frame_slice(
    kind: SliceKeyKind,
    search: &mut TableSearch,
    reader: &mut ColumnReader,
    dst: &mut SliceTable,
    f: usize,
    range: Range<usize>,
) -> KernelResult<bool> {
    if range.is_empty() {
        return Ok(true);
    }
    let (frame_hi, has_times) = ((f as u64) << 32, dst.has_times);
    search.rows_read += range.len() as u64;
    // SAFETY: forwarded to the caller.
    let res = unsafe {
        visit_right_keys::<false>(kind, search, reader, range, |r, key, pk, rt| {
            if let Some(pk) = pk.filter(|&k| k != EMPTY_KEY) {
                if !dst.entries.is_empty() {
                    prefetch_read(dst.entries.as_ptr().wrapping_add(fib_slot(pk, dst.mask)));
                }
            }
            let Some(key) = key else {
                return true;
            };
            dst.try_put(
                key,
                frame_hi | (r as u32 as u64),
                if has_times { rt } else { 0 },
            )
        })
    }?;
    match res {
        VisitResult::Completed => Ok(true),
        VisitResult::Stopped => Ok(false),
        VisitResult::Incompatible => {
            Err(KernelError::invalid("incompatible right key column type"))
        }
    }
}

#[inline(always)]
fn patch_nano_desc(mut desc: ColumnDesc, is_finer_nano: bool) -> ColumnDesc {
    if is_finer_nano {
        desc.ty = SqlType::TIMESTAMP_MICRO.code();
    }
    desc
}

#[inline(always)]
fn read_key_from_vector(
    kind: SliceKeyKind,
    is_finer_nano: bool,
    vec: &Vector,
    idx: usize,
) -> KernelResult<Option<u64>> {
    Ok(match kind {
        SliceKeyKind::Symbol { sym_count, is_null_equal } => {
            decode_symbol(vec.values::<u32>()?[idx], sym_count, is_null_equal)
        }
        SliceKeyKind::Int { is_null_equal } => decode_int(vec.values::<i32>()?[idx], is_null_equal),
        SliceKeyKind::Long64 { is_null_equal, .. } => {
            decode_i64(vec.values::<i64>()?[idx], is_finer_nano, is_null_equal)
        }
    })
}

#[inline(always)]
fn write_left_keys<T: Copy>(
    raw: &[T],
    out_keys: &mut [u64],
    through: &mut [i64],
    decode: impl Fn(T) -> Option<u64>,
) {
    for (i, &v) in raw.iter().enumerate() {
        match decode(v) {
            Some(key) => out_keys[i] = key,
            None => through[i] = NULL_TIME,
        }
    }
}

#[allow(clippy::too_many_arguments)]
unsafe fn read_left_fixed<T: Copy + Value>(
    desc: &ColumnDesc,
    raw_ty: SqlType,
    is_finer_nano: bool,
    rows: usize,
    tier: Tier,
    reader: &mut ColumnReader,
    out_keys: &mut [u64],
    through: &mut [i64],
    decode: impl Fn(T) -> Option<u64>,
) -> KernelResult<Option<CellError>> {
    if let Some(raw) = dense_slice::<T>(desc, raw_ty, rows) {
        write_left_keys(raw, out_keys, through, &decode);
        return Ok(None);
    }
    let read_desc = patch_nano_desc(*desc, is_finer_nano);
    for chunk_start in (0..rows).step_by(READ_ROWS) {
        let len = (rows - chunk_start).min(READ_ROWS);
        let chunk_desc = if chunk_start == 0 {
            read_desc
        } else {
            column_from(&read_desc, chunk_start)?
        };
        // SAFETY: forwarded to the caller.
        unsafe { reader.read(&chunk_desc, 0, len, tier) }?;
        let failure = reader.errors().iter().min_by_key(|e| e.row).copied();
        let valid = failure.map_or(len, |e| e.row as usize);
        let vals = &reader.vector().values::<T>()?[..valid];
        write_left_keys(
            vals,
            &mut out_keys[chunk_start..chunk_start + valid],
            &mut through[chunk_start..chunk_start + valid],
            &decode,
        );
        if let Some(err) = failure {
            return Ok(Some(CellError { row: chunk_start as u32 + err.row, ..err }));
        }
    }
    Ok(None)
}

/// # Safety
/// `desc` describes readable memory for `rows` rows.
#[allow(clippy::too_many_arguments)]
unsafe fn read_left_keys(
    kind: SliceKeyKind,
    desc: &ColumnDesc,
    table: &Table,
    rows: usize,
    tier: Tier,
    reader: &mut ColumnReader,
    translation: &mut Translation,
    out_keys: &mut AcVec<u64>,
    through: &mut [i64],
) -> KernelResult<Option<CellError>> {
    out_keys.clear();
    out_keys.resize(rows, EMPTY_KEY)?;
    if rows == 0 {
        return Ok(None);
    }
    match kind {
        SliceKeyKind::Symbol { sym_count, is_null_equal } => {
            if let Some(raw) = dense_slice::<u32>(desc, SqlType::SYMBOL, rows) {
                if desc.symbols != 0 {
                    // SAFETY: `desc.symbols` is valid for the current batch.
                    if let Some(own) = unsafe { Symbols::at(desc.symbols) }? {
                        translation.begin();
                        let mut symbols = SymbolKeys::Mapped(table.symbols());
                        // SAFETY: `own` is valid for the current batch.
                        unsafe { translation.read(0, raw, &own, &mut symbols) }?;
                        let codes = translation.keys().unwrap_or(raw);
                        write_left_keys(codes, out_keys, through, |c| {
                            decode_symbol(c, sym_count, is_null_equal)
                        });
                        return Ok(None);
                    }
                }
            }
            for chunk_start in (0..rows).step_by(READ_ROWS) {
                let len = (rows - chunk_start).min(READ_ROWS);
                let chunk_desc = if chunk_start == 0 {
                    *desc
                } else {
                    column_from(desc, chunk_start)?
                };
                // SAFETY: forwarded to the caller, here and below.
                unsafe { reader.read(&chunk_desc, 0, len, tier) }?;
                let failure = reader.errors().iter().min_by_key(|e| e.row).copied();
                let valid = failure.map_or(len, |e| e.row as usize);
                let raw = &reader.vector().values::<u32>()?[..valid];
                translation.begin();
                if let Some(own) = reader.vector().symbols() {
                    let mut symbols = SymbolKeys::Mapped(table.symbols());
                    unsafe { translation.read(0, raw, own, &mut symbols) }?;
                }
                let codes = translation.keys().unwrap_or(raw);
                write_left_keys(
                    &codes[..valid],
                    &mut out_keys[chunk_start..chunk_start + valid],
                    &mut through[chunk_start..chunk_start + valid],
                    |c| decode_symbol(c, sym_count, is_null_equal),
                );
                if let Some(err) = failure {
                    return Ok(Some(CellError { row: chunk_start as u32 + err.row, ..err }));
                }
            }
            Ok(None)
        }
        SliceKeyKind::Int { is_null_equal } => unsafe {
            read_left_fixed::<i32>(
                desc,
                SqlType::INT,
                false,
                rows,
                tier,
                reader,
                out_keys,
                through,
                |v| decode_int(v, is_null_equal),
            )
        },
        SliceKeyKind::Long64 { ty, is_null_equal } => {
            let is_finer_nano = kind.is_finer_nano(desc);
            let raw_ty = if is_finer_nano {
                SqlType::TIMESTAMP_NANO
            } else {
                ty
            };
            unsafe {
                read_left_fixed::<i64>(
                    desc,
                    raw_ty,
                    is_finer_nano,
                    rows,
                    tier,
                    reader,
                    out_keys,
                    through,
                    |v| decode_i64(v, is_finer_nano, is_null_equal),
                )
            }
        }
    }
}
