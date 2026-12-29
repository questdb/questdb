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

//! The rows of a table in time order, in the frames of its scan. The caller opens a frame
//! when a search asks for it.
//!
//! A table may have many partitions that no search needs, and to open one takes time. So the
//! caller describes a frame by what it knows without the rows: a time that no row is before,
//! such as the start of the partition, and the most rows that the frame can have. The first
//! driver that opens a frame tells the others the time of its first row.

use crate::allocator::{AcVec, QdbAllocator};
use crate::kernel::boundary::assert_layout;
use crate::kernel::error::{KernelError, KernelResult};
use crate::kernel::expr::input::{layout, ColumnDesc};
use crate::kernel::expr::pieces::{column_from, column_reverse_from};
use crate::kernel::expr::types::SqlType;
use crate::kernel::key_columns::Translator;
use crate::kernel::lists::{renew_all, Excess, Renew};
use crate::kernel::symbol_map::{SymbolMap, SymbolMapDesc};
use crate::kernel::time::kept::NO_ROW;
use std::mem::{align_of, size_of};
use std::ops::Range;
use std::slice;
use std::sync::atomic::{AtomicBool, AtomicI64, AtomicU64, AtomicU8, AtomicUsize, Ordering};
use std::sync::OnceLock;

/// Row count per shared multi-driver right-table key segment.
pub(crate) const SHARED_SEG_ROWS: usize = if cfg!(test) { 256 } else { 32_768 };

/// Maximum number of shared segments tracked on a single [`Table`].
const MAX_SHARED_SEGMENTS: usize = 65_536;

/// Upper bound on total memory held by shared segments on one [`Table`].
const MAX_SHARED_BYTES: usize = 64 << 20;

/// Physical key representation stored in a [`SegmentSummary`].
#[derive(Copy, Clone, Debug, PartialEq, Eq)]
pub(crate) enum SegmentKeyKind {
    /// 32-bit raw key (`SYMBOL` code or sign-preserved `INT` cast to `u32`).
    U32,
    /// 64-bit raw key (`LONG`, `DATE`, or `TIMESTAMP`).
    I64,
}

enum SegmentKeys {
    U32(AcVec<u32>),
    I64(AcVec<i64>),
}

/// Immutable last-row-per-key summary for one contiguous `[start_row..end_row)` segment of a
/// right-table frame, shared lock-free across all drivers of an unfiltered keyed `ASOF` search.
pub(crate) struct SegmentSummary {
    pub frame: usize,
    pub start_row: u32,
    pub end_row: u32,
    pub first_time: i64,
    pub null_row: u32,
    keys: SegmentKeys,
    rows: AcVec<u32>,
    mask: usize,
    shift: u32,
    bytes: usize,
}

#[inline(always)]
fn fib_hash(key: u64, shift: u32) -> usize {
    (key.wrapping_mul(0x9E37_79B9_7F4A_7C15) >> shift) as usize
}

impl SegmentSummary {
    /// Builds a `U32` segment summary for `raw` covering `[start_row..start_row + raw.len())`.
    pub(crate) fn build_u32(
        frame: usize,
        start_row: u32,
        raw: &[u32],
        null_sentinel: u32,
        first_time: i64,
        allocator: &QdbAllocator,
    ) -> KernelResult<Box<Self, QdbAllocator>> {
        let mut cap = (raw.len().min(2_048).saturating_mul(2))
            .max(16)
            .next_power_of_two();
        let mut mask = cap - 1;
        let mut shift = 64 - cap.trailing_zeros();
        let mut keys = AcVec::new_in(allocator.clone());
        let mut rows = AcVec::new_in(allocator.clone());
        keys.resize(cap, 0)?;
        rows.resize(cap, NO_ROW)?;
        let mut count = 0usize;
        let mut null_row = NO_ROW;
        for (i, &k) in raw.iter().enumerate() {
            let row = start_row + i as u32;
            if k == null_sentinel {
                null_row = row;
                continue;
            }
            if count.saturating_mul(2) >= cap {
                let new_cap = cap.saturating_mul(2);
                let new_mask = new_cap - 1;
                let new_shift = 64 - new_cap.trailing_zeros();
                let mut new_keys = AcVec::new_in(allocator.clone());
                let mut new_rows = AcVec::new_in(allocator.clone());
                new_keys.resize(new_cap, 0)?;
                new_rows.resize(new_cap, NO_ROW)?;
                for (&ok, &orow) in keys.iter().zip(rows.iter()) {
                    if orow != NO_ROW {
                        let mut s = fib_hash(ok as u64, new_shift);
                        while new_rows[s] != NO_ROW {
                            s = (s + 1) & new_mask;
                        }
                        new_keys[s] = ok;
                        new_rows[s] = orow;
                    }
                }
                keys = new_keys;
                rows = new_rows;
                cap = new_cap;
                mask = new_mask;
                shift = new_shift;
            }
            let mut s = fib_hash(k as u64, shift);
            loop {
                let cur = rows[s];
                if cur == NO_ROW {
                    keys[s] = k;
                    rows[s] = row;
                    count += 1;
                    break;
                }
                if keys[s] == k {
                    rows[s] = row;
                    break;
                }
                s = (s + 1) & mask;
            }
        }
        let bytes = cap * (size_of::<u32>() * 2) + size_of::<Self>();
        Ok(Box::try_new_in(
            Self {
                frame,
                start_row,
                end_row: start_row + raw.len() as u32,
                first_time,
                null_row,
                keys: SegmentKeys::U32(keys),
                rows,
                mask,
                shift,
                bytes,
            },
            allocator.clone(),
        )?)
    }

    /// Builds an `I64` segment summary for `raw` covering `[start_row..start_row + raw.len())`.
    pub(crate) fn build_i64(
        frame: usize,
        start_row: u32,
        raw: &[i64],
        null_sentinel: i64,
        first_time: i64,
        allocator: &QdbAllocator,
    ) -> KernelResult<Box<Self, QdbAllocator>> {
        let mut cap = (raw.len().min(2_048).saturating_mul(2))
            .max(16)
            .next_power_of_two();
        let mut mask = cap - 1;
        let mut shift = 64 - cap.trailing_zeros();
        let mut keys = AcVec::new_in(allocator.clone());
        let mut rows = AcVec::new_in(allocator.clone());
        keys.resize(cap, 0)?;
        rows.resize(cap, NO_ROW)?;
        let mut count = 0usize;
        let mut null_row = NO_ROW;
        for (i, &k) in raw.iter().enumerate() {
            let row = start_row + i as u32;
            if k == null_sentinel {
                null_row = row;
                continue;
            }
            if count.saturating_mul(2) >= cap {
                let new_cap = cap.saturating_mul(2);
                let new_mask = new_cap - 1;
                let new_shift = 64 - new_cap.trailing_zeros();
                let mut new_keys = AcVec::new_in(allocator.clone());
                let mut new_rows = AcVec::new_in(allocator.clone());
                new_keys.resize(new_cap, 0)?;
                new_rows.resize(new_cap, NO_ROW)?;
                for (&ok, &orow) in keys.iter().zip(rows.iter()) {
                    if orow != NO_ROW {
                        let mut s = fib_hash(ok as u64, new_shift);
                        while new_rows[s] != NO_ROW {
                            s = (s + 1) & new_mask;
                        }
                        new_keys[s] = ok;
                        new_rows[s] = orow;
                    }
                }
                keys = new_keys;
                rows = new_rows;
                cap = new_cap;
                mask = new_mask;
                shift = new_shift;
            }
            let mut s = fib_hash(k as u64, shift);
            loop {
                let cur = rows[s];
                if cur == NO_ROW {
                    keys[s] = k;
                    rows[s] = row;
                    count += 1;
                    break;
                }
                if keys[s] == k {
                    rows[s] = row;
                    break;
                }
                s = (s + 1) & mask;
            }
        }
        let bytes = cap * (size_of::<i64>() + size_of::<u32>()) + size_of::<Self>();
        Ok(Box::try_new_in(
            Self {
                frame,
                start_row,
                end_row: start_row + raw.len() as u32,
                first_time,
                null_row,
                keys: SegmentKeys::I64(keys),
                rows,
                mask,
                shift,
                bytes,
            },
            allocator.clone(),
        )?)
    }

    #[inline(always)]
    pub(crate) fn find_u32(&self, key: u32) -> u32 {
        let SegmentKeys::U32(keys) = &self.keys else {
            return NO_ROW;
        };
        let mut s = fib_hash(key as u64, self.shift);
        loop {
            // SAFETY: `s <= self.mask < self.rows.len() == keys.len()`.
            let row = unsafe { *self.rows.get_unchecked(s) };
            if row == NO_ROW {
                return NO_ROW;
            }
            if unsafe { *keys.get_unchecked(s) } == key {
                return row;
            }
            s = (s + 1) & self.mask;
        }
    }

    #[inline(always)]
    pub(crate) fn find_i64(&self, key: i64) -> u32 {
        let SegmentKeys::I64(keys) = &self.keys else {
            return NO_ROW;
        };
        let mut s = fib_hash(key as u64, self.shift);
        loop {
            // SAFETY: `s <= self.mask < self.rows.len() == keys.len()`.
            let row = unsafe { *self.rows.get_unchecked(s) };
            if row == NO_ROW {
                return NO_ROW;
            }
            if unsafe { *keys.get_unchecked(s) } == key {
                return row;
            }
            s = (s + 1) & self.mask;
        }
    }

    #[inline(always)]
    pub(crate) fn find_null(&self) -> u32 {
        self.null_row
    }
}

struct SharedSegments {
    key_col: u32,
    key_kind: SegmentKeyKind,
    frame_offsets: AcVec<u32>,
    slots: AcVec<OnceLock<Box<SegmentSummary, QdbAllocator>>>,
    bytes_used: AtomicUsize,
    max_bytes: usize,
}

impl SharedSegments {
    fn try_new(
        starts: &[u64],
        key_col: u32,
        key_kind: SegmentKeyKind,
        allocator: &QdbAllocator,
    ) -> Option<Self> {
        let frames = starts.len().checked_sub(1)?;
        if frames == 0 {
            return None;
        }
        let max_bytes = allocator
            .query_limit()
            .map_or(MAX_SHARED_BYTES, |limit| (limit / 8).min(MAX_SHARED_BYTES));
        if max_bytes < (64 << 10) {
            return None;
        }
        let mut frame_offsets = match AcVec::with_capacity_in(frames + 1, allocator.clone()) {
            Ok(v) => v,
            Err(_) => {
                let _ = crate::allocator::take_last_alloc_error();
                return None;
            }
        };
        let mut total = 0usize;
        for f in 0..frames {
            if frame_offsets.push(total as u32).is_err() {
                let _ = crate::allocator::take_last_alloc_error();
                return None;
            }
            let max_rows = starts[f + 1].saturating_sub(starts[f]) as usize;
            let segs = max_rows.div_ceil(SHARED_SEG_ROWS);
            total = total.checked_add(segs)?;
            if total > MAX_SHARED_SEGMENTS {
                return None;
            }
        }
        if frame_offsets.push(total as u32).is_err() {
            let _ = crate::allocator::take_last_alloc_error();
            return None;
        }
        if total == 0 {
            return None;
        }
        let slot_bytes =
            total.saturating_mul(size_of::<OnceLock<Box<SegmentSummary, QdbAllocator>>>());
        if slot_bytes >= max_bytes || !allocator.has_room(slot_bytes) {
            return None;
        }
        let mut slots = match AcVec::with_capacity_in(total, allocator.clone()) {
            Ok(v) => v,
            Err(_) => {
                let _ = crate::allocator::take_last_alloc_error();
                return None;
            }
        };
        for _ in 0..total {
            if slots.push(OnceLock::new()).is_err() {
                let _ = crate::allocator::take_last_alloc_error();
                return None;
            }
        }
        Some(Self {
            key_col,
            key_kind,
            frame_offsets,
            slots,
            bytes_used: AtomicUsize::new(slot_bytes),
            max_bytes,
        })
    }

    #[inline(always)]
    fn slot_index(&self, frame: usize, seg_idx: usize) -> Option<usize> {
        let start = *self.frame_offsets.get(frame)? as usize;
        let end = *self.frame_offsets.get(frame + 1)? as usize;
        let idx = start.checked_add(seg_idx)?;
        (idx < end).then_some(idx)
    }
}

/// A frame of a table, as the caller describes it.
#[repr(C)]
#[derive(Copy, Clone, Debug)]
pub struct FrameDesc {
    /// A time that no row is before.
    pub first_time: i64,
    /// A time that no row is after, or [`i64::MAX`] when unknown.
    pub last_time: i64,
    /// The most rows that the frame can have.
    pub rows: u64,
    /// Non-zero when `first_time` is the exact time of the frame's first row and the frame has at
    /// least one row (before any table filter).
    pub is_exact: u64,
}

// NativeTimeJoins.java writes or reads it at these places.
assert_layout!(
    FrameDesc,
    32,
    first_time = 0,
    last_time = 8,
    rows = 16,
    is_exact = 24
);

/// What the drivers know of a frame: nothing but its description, or the time of its first
/// row, or that it has no row, or none that passes the filter that they all share.
const UNKNOWN: u8 = 0;
const KNOWN: u8 = 1;
const EMPTY: u8 = 2;

/// Where a table has the last row that is not after a time.
#[derive(Copy, Clone, Debug, PartialEq, Eq)]
pub enum Place {
    /// In this frame.
    Frame(usize),
    /// To tell, a driver has to open this frame.
    Ask(usize),
    Nowhere,
}

/// A table as an execution reads it, which its drivers share. Its rows have places, numbers
/// that rise in time order. A frame has the places of the most rows that it can have.
pub struct Table {
    /// A time that no row of each frame is before, and once the frame is [`KNOWN`] that of its
    /// first row. They never fall from frame to frame, or do so only while a driver that opened
    /// a frame still tells it.
    first_times: AcVec<AtomicI64>,
    /// A time that no row of each frame is after, or [`i64::MAX`] when unknown.
    last_times: AcVec<AtomicI64>,
    states: AcVec<AtomicU8>,
    /// Actual row count observed when each frame was opened, or `u64::MAX` while unknown.
    actual_rows: AcVec<AtomicU64>,
    /// The first place of each frame, and behind them the end of the last one.
    starts: AcVec<u64>,
    /// The symbol map of each key column, `None` for one that is no SYMBOL.
    symbols: AcVec<Option<Translator<SymbolMap>>>,
    /// First driver ID observed searching this table (0 = none yet).
    first_driver: AtomicU64,
    /// Set to `true` once at least two distinct drivers search this table.
    is_multi_driver: AtomicBool,
    /// Lazily allocated shared segment summaries for multi-driver unfiltered keyed searches.
    shared_segments: OnceLock<Option<SharedSegments>>,
}

impl Renew for Table {
    fn renew(&mut self, excess: &mut Excess) {
        self.clear();
        let Self {
            first_times,
            last_times,
            states,
            actual_rows,
            starts,
            symbols,
            ..
        } = self;
        renew_all(
            &mut [
                first_times,
                last_times,
                states,
                actual_rows,
                starts,
                symbols,
            ],
            excess,
        );
    }
}

impl Table {
    /// The table with `frames` in time order, and the symbol map of each key column.
    ///
    /// # Safety
    /// The symbol maps are those of all frames, and last as long as the table.
    pub unsafe fn new(
        frames: &[FrameDesc],
        symbols: &[SymbolMapDesc],
        allocator: &QdbAllocator,
    ) -> KernelResult<Self> {
        let mut table = Self {
            first_times: AcVec::with_capacity_in(frames.len(), allocator.clone())?,
            last_times: AcVec::with_capacity_in(frames.len(), allocator.clone())?,
            states: AcVec::with_capacity_in(frames.len(), allocator.clone())?,
            actual_rows: AcVec::with_capacity_in(frames.len(), allocator.clone())?,
            starts: AcVec::with_capacity_in(frames.len() + 1, allocator.clone())?,
            symbols: AcVec::with_capacity_in(symbols.len(), allocator.clone())?,
            first_driver: AtomicU64::new(0),
            is_multi_driver: AtomicBool::new(false),
            shared_segments: OnceLock::new(),
        };
        // SAFETY: forwarded to the caller.
        unsafe { table.reset(frames, symbols) }?;
        Ok(table)
    }

    /// Drops frame metadata and symbol map pointers while keeping vector capacities.
    pub fn clear(&mut self) {
        self.shared_segments.take();
        self.first_driver.store(0, Ordering::Relaxed);
        self.is_multi_driver.store(false, Ordering::Relaxed);
        self.first_times.clear();
        self.last_times.clear();
        self.states.clear();
        self.actual_rows.clear();
        self.starts.clear();
        self.symbols.clear();
    }

    /// Repopulates `self` for a new execution's `frames` and `symbols`, reusing vector capacities.
    ///
    /// # Safety
    /// As for [`Table::new`]. No other thread reads the table during this call.
    pub unsafe fn reset(
        &mut self,
        frames: &[FrameDesc],
        symbols: &[SymbolMapDesc],
    ) -> KernelResult<()> {
        self.clear();
        let allocator = self.starts.allocator().clone();
        self.first_times.reserve(frames.len())?;
        self.last_times.reserve(frames.len())?;
        self.states.reserve(frames.len())?;
        self.actual_rows.reserve(frames.len())?;
        self.starts.reserve(frames.len() + 1)?;
        self.symbols.reserve(symbols.len())?;
        let (mut rows, mut first_time) = (0, i64::MIN);
        for frame in frames {
            // no row is before those of the frames before it
            let is_exact = frame.is_exact != 0 && frame.rows > 0 && frame.first_time >= first_time;
            first_time = frame.first_time.max(first_time);
            let last_time = if frame.last_time >= first_time {
                frame.last_time
            } else {
                i64::MAX
            };
            self.first_times.push(AtomicI64::new(first_time))?;
            self.last_times.push(AtomicI64::new(last_time))?;
            self.states
                .push(AtomicU8::new(if is_exact { KNOWN } else { UNKNOWN }))?;
            self.actual_rows.push(AtomicU64::new(u64::MAX))?;
            self.starts.push(rows)?;
            rows = rows
                .checked_add(frame.rows)
                .ok_or_else(|| KernelError::invalid("too many rows in table frames"))?;
        }
        self.starts.push(rows)?;
        for desc in symbols {
            // SAFETY: forwarded to the caller.
            let map = unsafe { SymbolMap::at(desc) }?;
            let translator = map.map(|map| Translator::new(map, &allocator));
            self.symbols.push(translator)?;
        }
        Ok(())
    }

    pub fn symbols(&self) -> &[Option<Translator<SymbolMap>>] {
        &self.symbols
    }

    /// A time that no row is before.
    pub fn first_time(&self) -> i64 {
        self.time_before(0)
    }

    /// The number of frames.
    pub fn frames(&self) -> usize {
        self.first_times.len()
    }

    /// A time that no row of the frame `frame` is before, nor one behind it.
    pub fn time_before(&self, frame: usize) -> i64 {
        let time = self.first_times.get(frame);
        time.map_or(i64::MAX, |time| time.load(Ordering::Relaxed))
    }

    /// A time that no row of the frame `frame` is after, or [`i64::MAX`] when unknown.
    pub fn time_after(&self, frame: usize) -> i64 {
        let time = self.last_times.get(frame);
        time.map_or(i64::MIN, |time| time.load(Ordering::Relaxed))
    }

    /// Whether the frame `frame` is known to have no row, or none that passes the table's filter.
    pub fn is_empty(&self, frame: usize) -> bool {
        self.states
            .get(frame)
            .is_some_and(|state| state.load(Ordering::Acquire) == EMPTY)
    }

    /// The first place of a frame.
    pub fn start(&self, frame: usize) -> u64 {
        self.starts.get(frame).copied().unwrap_or(u64::MAX)
    }

    /// Finds the last row that is not after `time`.
    pub fn find(&self, time: i64) -> Place {
        let state = |frame: usize| self.states[frame].load(Ordering::Acquire);
        let least = |frame: usize| self.first_times[frame].load(Ordering::Relaxed);
        // no row from `end` on is through, also while another driver raises the times
        let is_through = |least: &AtomicI64| least.load(Ordering::Relaxed) <= time;
        let end = self.first_times.partition_point(is_through);
        for frame in (0..end).rev() {
            match state(frame) {
                KNOWN if least(frame) <= time => return Place::Frame(frame),
                UNKNOWN => {
                    // the unknown frames of a partition share a time: ask the middle one
                    let shared = least(frame);
                    let alike = (0..=frame)
                        .rev()
                        .take_while(|&at| state(at) != KNOWN && least(at) == shared)
                        .filter(|&at| state(at) == UNKNOWN);
                    let middle = alike.clone().count().saturating_sub(1) / 2;
                    return Place::Ask(alike.clone().nth(middle).unwrap_or(frame));
                }
                _ => {}
            }
        }
        Place::Nowhere
    }

    /// Records that driver `id` is searching this table; enables shared segments once 2+ drivers participate.
    #[inline(always)]
    pub(crate) fn register_driver(&self, id: u64) {
        if self.is_multi_driver.load(Ordering::Relaxed) {
            return;
        }
        let first = self.first_driver.load(Ordering::Relaxed);
        if first == id {
            return;
        }
        if first == 0 {
            if let Err(other) =
                self.first_driver
                    .compare_exchange(0, id, Ordering::Relaxed, Ordering::Relaxed)
            {
                if other != id {
                    self.is_multi_driver.store(true, Ordering::Release);
                }
            }
        } else {
            self.is_multi_driver.store(true, Ordering::Release);
        }
    }

    #[inline(always)]
    pub(crate) fn is_multi_driver(&self) -> bool {
        self.is_multi_driver.load(Ordering::Acquire)
    }

    #[inline(always)]
    pub(crate) fn allocator(&self) -> &QdbAllocator {
        self.starts.allocator()
    }

    #[inline(always)]
    pub(crate) fn actual_rows(&self, frame: usize) -> Option<u64> {
        let rows = self.actual_rows.get(frame)?.load(Ordering::Acquire);
        (rows != u64::MAX).then_some(rows)
    }

    fn shared_for(&self, key_col: u32, key_kind: SegmentKeyKind) -> Option<&SharedSegments> {
        let shared = self
            .shared_segments
            .get_or_init(|| {
                SharedSegments::try_new(&self.starts, key_col, key_kind, self.starts.allocator())
            })
            .as_ref()?;
        (shared.key_col == key_col && shared.key_kind == key_kind).then_some(shared)
    }

    /// Returns whether segment `(frame, seg_idx)` is still unpublished and within memory budget.
    pub(crate) fn needs_segment(
        &self,
        frame: usize,
        seg_idx: usize,
        key_col: u32,
        key_kind: SegmentKeyKind,
    ) -> bool {
        if !self.is_multi_driver() {
            return false;
        }
        let Some(shared) = self.shared_for(key_col, key_kind) else {
            return false;
        };
        let Some(slot_idx) = shared.slot_index(frame, seg_idx) else {
            return false;
        };
        shared.slots[slot_idx].get().is_none()
            && shared.bytes_used.load(Ordering::Relaxed) < shared.max_bytes
    }

    /// Publishes `summary` into segment `(frame, seg_idx)` lock-free if not already present and within budget.
    pub(crate) fn publish_segment(
        &self,
        frame: usize,
        seg_idx: usize,
        key_col: u32,
        key_kind: SegmentKeyKind,
        summary: Box<SegmentSummary, QdbAllocator>,
    ) {
        let Some(shared) = self.shared_for(key_col, key_kind) else {
            return;
        };
        let Some(slot_idx) = shared.slot_index(frame, seg_idx) else {
            return;
        };
        let bytes = summary.bytes;
        let prev = shared.bytes_used.fetch_add(bytes, Ordering::AcqRel);
        if prev.saturating_add(bytes) > shared.max_bytes {
            shared.bytes_used.fetch_sub(bytes, Ordering::AcqRel);
            return;
        }
        if shared.slots[slot_idx].set(summary).is_err() {
            // Another driver won the race; drop our duplicate and restore the counter.
            shared.bytes_used.fetch_sub(bytes, Ordering::AcqRel);
        }
    }

    /// Returns a published segment ending at `cursor` (after snapping empty frame slack when
    /// `actual_rows` is known) whose start is `>= min_start`.
    pub(crate) fn published_segment_ending_at(
        &self,
        cursor: u64,
        min_start: u64,
        key_col: u32,
        key_kind: SegmentKeyKind,
    ) -> Option<(u64, &SegmentSummary)> {
        let shared = self.shared_segments.get()?.as_ref()?;
        if shared.key_col != key_col || shared.key_kind != key_kind || cursor == 0 {
            return None;
        }
        let frame = self.frame_of(cursor - 1);
        let frame_start = self.start(frame);
        let actual = self.actual_rows(frame)?;
        let snapped = cursor.min(frame_start + actual);
        if snapped <= frame_start {
            return None;
        }
        let rel_end = (snapped - frame_start) as usize;
        let seg_idx = (rel_end - 1) / SHARED_SEG_ROWS;
        let slot_idx = shared.slot_index(frame, seg_idx)?;
        let seg = shared.slots[slot_idx].get()?.as_ref();
        let seg_start = frame_start + seg.start_row as u64;
        if seg.frame == frame && seg.end_row as usize == rel_end && seg_start >= min_start {
            Some((snapped, seg))
        } else {
            None
        }
    }

    /// Returns whether any published segment exists strictly before `rel_row` inside `frame`,
    /// or at the end of `frame - 1`.
    pub(crate) fn has_published_before(
        &self,
        frame: usize,
        rel_row: usize,
        key_col: u32,
        key_kind: SegmentKeyKind,
    ) -> bool {
        let Some(Some(shared)) = self.shared_segments.get() else {
            return false;
        };
        if shared.key_col != key_col || shared.key_kind != key_kind {
            return false;
        }
        if let Some(prev_seg) = (rel_row / SHARED_SEG_ROWS).checked_sub(1) {
            if let Some(slot_idx) = shared.slot_index(frame, prev_seg) {
                if shared.slots[slot_idx].get().is_some() {
                    return true;
                }
            }
        }
        if let Some(prev_frame) = frame.checked_sub(1) {
            let start = *shared.frame_offsets.get(prev_frame).unwrap_or(&0) as usize;
            let end = *shared.frame_offsets.get(prev_frame + 1).unwrap_or(&0) as usize;
            if end > start && shared.slots[end - 1].get().is_some() {
                return true;
            }
        }
        false
    }

    /// When `cursor` lies mid-segment inside `frame`, returns the end place of the immediately
    /// preceding published segment within `frame` (if any and its start is `>= min_start`) so
    /// backward scans land cleanly on its boundary.
    pub(crate) fn nearest_published_end_below(
        &self,
        cursor: u64,
        min_start: u64,
        key_col: u32,
        key_kind: SegmentKeyKind,
    ) -> Option<u64> {
        let shared = self.shared_segments.get()?.as_ref()?;
        if shared.key_col != key_col || shared.key_kind != key_kind || cursor == 0 {
            return None;
        }
        let frame = self.frame_of(cursor - 1);
        let frame_start = self.start(frame);
        let rel = (cursor - frame_start) as usize;
        if rel == 0 {
            return None;
        }
        let cur_seg = (rel - 1) / SHARED_SEG_ROWS;
        let prev_seg = cur_seg.checked_sub(1)?;
        let slot_idx = shared.slot_index(frame, prev_seg)?;
        let seg = shared.slots[slot_idx].get()?.as_ref();
        let seg_start = frame_start + seg.start_row as u64;
        let seg_end = frame_start + seg.end_row as u64;
        (seg_end < cursor && seg_start >= min_start).then_some(seg_end)
    }

    /// Tells all drivers that the first and last rows of a frame have times `first` and `last`,
    /// or that they need no row of it, even if one of them opened it before: it had no memory to
    /// test the filter.
    fn learn(
        &self,
        frame: usize,
        first: Option<i64>,
        last: Option<i64>,
        rows: u64,
    ) -> KernelResult<()> {
        self.actual_rows[frame].store(rows, Ordering::Release);
        match self.states[frame].load(Ordering::Relaxed) {
            EMPTY => return Ok(()),
            KNOWN if first.is_some() => {
                if let Some(time) = first {
                    if time < self.first_times[frame].load(Ordering::Relaxed) {
                        return Err(KernelError::invalid("a frame with a row before its time"));
                    }
                    for least in self.first_times.iter().skip(frame) {
                        if least.fetch_max(time, Ordering::Relaxed) >= time {
                            break;
                        }
                    }
                }
                if let Some(last) = last {
                    if last > self.last_times[frame].load(Ordering::Relaxed) {
                        return Err(KernelError::invalid("a frame with a row after its time"));
                    }
                    self.last_times[frame].fetch_min(last, Ordering::Relaxed);
                }
                return Ok(());
            }
            _ => {}
        }
        if let Some(time) = first {
            if time < self.first_times[frame].load(Ordering::Relaxed) {
                return Err(KernelError::invalid("a frame with a row before its time"));
            }
            for least in self.first_times.iter().skip(frame) {
                if least.fetch_max(time, Ordering::Relaxed) >= time {
                    break;
                }
            }
            if let Some(last) = last {
                if last > self.last_times[frame].load(Ordering::Relaxed) {
                    return Err(KernelError::invalid("a frame with a row after its time"));
                }
                self.last_times[frame].fetch_min(last, Ordering::Relaxed);
            }
        }
        let state = if first.is_some() { KNOWN } else { EMPTY };
        self.states[frame].store(state, Ordering::Release);
        Ok(())
    }

    /// The frame of the row at `place`.
    pub fn frame_of(&self, place: u64) -> usize {
        self.starts
            .partition_point(|&start| start <= place)
            .saturating_sub(1)
    }
}

/// The rows of a frame, as the caller gives them to a search.
#[derive(Copy, Clone, Debug, Default)]
pub struct FrameRows<'a> {
    /// The columns, whose rows lie one after the other. A frame without rows, or none of which
    /// passes the filter, needs none.
    pub columns: &'a [ColumnDesc],
    pub rows: usize,
    /// A byte for each column: one that is not 0 promises that the texts of the column last as
    /// long as the search.
    pub lasting: &'a [u8],
    /// A bit for each row, set for those that may pass the filter of the search, or `None` when
    /// all may.
    pub passing: Option<&'a [u64]>,
    /// Whether these rows do pass, so that nobody has to evaluate the filter.
    pub is_decided: bool,
}

/// The frame that a search has open.
pub struct Frame {
    number: Option<usize>,
    columns: AcVec<ColumnDesc>,
    /// See [`FrameRows::lasting`].
    lasting: AcVec<u8>,
    times: *const i64,
    rows: usize,
    /// See [`FrameRows::passing`]: null for `None`.
    passing: *const u64,
    is_decided: bool,
}

/// The rows of a frame that pass its filter as far as the caller knows, see
/// [`FrameRows::passing`]: all of them for `None`.
#[derive(Copy, Clone, Default)]
pub struct Passing<'a>(Option<&'a [u64]>);

impl Passing<'_> {
    /// The bits of the 64 rows from `row` on.
    #[inline(always)]
    pub fn word(self, row: usize) -> u64 {
        let Some(bits) = self.0 else {
            return u64::MAX;
        };
        let bits_of = |word: usize| bits.get(word).copied().unwrap_or(0);
        let shift = row % 64;
        bits_of(row / 64) >> shift | bits_of(row / 64 + 1) << 1 << (63 - shift)
    }

    /// The last one of `rows` that passes.
    #[inline(always)]
    pub fn last(self, rows: Range<usize>) -> Option<usize> {
        let mut end = rows.end;
        while end > rows.start {
            let start = end.saturating_sub(64).max(rows.start);
            let word = self.word(start) << (64 - (end - start));
            if word != 0 {
                return Some(end - 1 - word.leading_zeros() as usize);
            }
            end = start;
        }
        None
    }

    /// Whether one of `rows` passes.
    pub fn has_any(self, rows: Range<usize>) -> bool {
        let end = rows.end;
        let mut words = rows.step_by(64);
        words.any(|row| self.word(row) << (64 - (end - row).min(64)) != 0)
    }
}

impl Renew for Frame {
    fn renew(&mut self, excess: &mut Excess) {
        self.close();
        renew_all(&mut [&mut self.columns, &mut self.lasting], excess);
    }
}

impl Frame {
    pub fn new(allocator: &QdbAllocator) -> Self {
        Self {
            number: None,
            columns: AcVec::new_in(allocator.clone()),
            lasting: AcVec::new_in(allocator.clone()),
            times: std::ptr::null(),
            rows: 0,
            passing: std::ptr::null(),
            is_decided: false,
        }
    }

    /// Opens the frame `number` of `table`, with the times in the column `time`.
    ///
    /// # Safety
    /// What `frame` points at stays readable until the next call, see
    /// [`input::load`](crate::kernel::expr::input::load).
    pub unsafe fn open(
        &mut self,
        table: &Table,
        number: usize,
        time: u32,
        frame: FrameRows,
    ) -> KernelResult<()> {
        let FrameRows { columns, rows, lasting, passing, is_decided } = frame;
        self.close();
        if number >= table.frames() {
            return Err(KernelError::invalid("a frame outside the table"));
        }
        if rows as u64 > table.start(number + 1).wrapping_sub(table.start(number)) {
            return Err(KernelError::invalid(
                "a frame with more rows than it can have",
            ));
        }
        if passing.is_some_and(|bits| bits.len() < rows.div_ceil(64)) {
            return Err(KernelError::invalid("a frame without a bit for each row"));
        }
        if rows == 0 {
            table.learn(number, None, None, 0)?;
            self.number = Some(number);
            return Ok(());
        }
        let times = columns.get(time as usize).filter(|desc| {
            let is_dense = desc.layout == layout::FIXED
                && desc.error_count == 0
                && desc.data != 0
                && desc.data.is_multiple_of(align_of::<i64>() as u64)
                && SqlType::of(desc.ty).vector_width() == Some(size_of::<i64>())
                && desc.index == 0
                && desc.identity_step == 1
                && desc.identity_start >= 0;
            is_dense
                && (desc.identity_start as u64)
                    .checked_add(rows as u64)
                    .is_some_and(|end| end <= desc.data_size / 8 && end <= (isize::MAX as u64) / 8)
        });
        let times = times.ok_or_else(|| KernelError::invalid("a frame without its times"))?;
        // SAFETY: the descriptor passed layout, error, non-null, alignment, width, and bounds
        // checks above, and the caller guarantees readable memory for the lifetime of the open
        // frame.
        let ptr = unsafe { (times.data as *const i64).add(times.identity_start as usize) };
        let values = unsafe { slice::from_raw_parts(ptr, rows) };
        table.learn(
            number,
            values.first().copied(),
            values.last().copied(),
            rows as u64,
        )?;
        self.columns.clear();
        self.columns.extend_from_slice(columns)?;
        self.lasting.clear();
        self.lasting.extend_from_slice(lasting)?;
        self.times = ptr;
        self.rows = rows;
        self.passing = passing.map_or(std::ptr::null(), <[u64]>::as_ptr);
        self.is_decided = is_decided;
        self.number = Some(number);
        Ok(())
    }

    /// Forgets the frame, whose memory the search does not read any more.
    pub fn close(&mut self) {
        (self.number, self.rows) = (None, 0);
    }

    pub fn number(&self) -> Option<usize> {
        self.number
    }

    pub fn row_count(&self) -> usize {
        self.rows
    }

    pub fn lasting(&self) -> &[u8] {
        &self.lasting
    }

    /// The times of the rows.
    ///
    /// # Safety
    /// The memory of the frame is still readable.
    pub unsafe fn times(&self) -> &[i64] {
        if self.rows == 0 {
            return &[];
        }
        // SAFETY: forwarded to the caller.
        unsafe { slice::from_raw_parts(self.times, self.rows) }
    }

    /// See [`FrameRows::passing`].
    ///
    /// # Safety
    /// As for [`Frame::times`].
    pub unsafe fn passing(&self) -> Passing<'_> {
        // SAFETY: forwarded to the caller, for a slice of at least that many words.
        let bits = (!self.passing.is_null())
            .then(|| unsafe { slice::from_raw_parts(self.passing, self.rows.div_ceil(64)) });
        Passing(bits)
    }

    pub fn is_decided(&self) -> bool {
        self.is_decided
    }

    pub fn columns(&self) -> &[ColumnDesc] {
        &self.columns
    }

    /// The column `column` from the row `first` on.
    pub fn column_from(&self, column: u32, first: usize) -> KernelResult<ColumnDesc> {
        let column = self.columns.get(column as usize);
        let column = column.ok_or_else(|| KernelError::invalid("a frame without a key column"))?;
        column_from(column, first)
    }

    /// The column `column` from the row `first` stepping backward by one row per output row.
    pub fn column_reverse_from(&self, column: u32, first: usize) -> KernelResult<ColumnDesc> {
        let column = self.columns.get(column as usize);
        let column = column.ok_or_else(|| KernelError::invalid("a frame without a key column"))?;
        column_reverse_from(column, first)
    }
}
