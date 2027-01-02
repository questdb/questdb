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

//! Exact `O(1)` prefix-sum evaluation on [`Positions`] for invertible count and integer
//! aggregates in `WINDOW JOIN`.
//!
//! Only aggregates whose prefix difference is bit-for-bit exact across every input (including
//! `NULL` sentinels, `i64::MIN + 1`, `i64::MAX`, and two's-complement wrapping) use prefix arrays:
//!
//! - `COUNT(*)` and `COUNT(BOOLEAN | BYTE | SHORT)`: `O(1)` directly from window length with zero
//!   prefix memory.
//! - `COUNT(col)` on nullable types: `u32` non-null prefix count (`prefix[hi] - prefix[lo]`).
//! - `SUM(SHORT | INT | LONG)`: exact wrapping `i64` prefix sum (+ `u32` non-null count for
//!   nullable `INT` and `LONG`, returning `i64::MIN` when all values are `NULL`).
//! - `AVG(BOOLEAN | SHORT | INT | LONG)`: exact integer prefix sum (`i64` for `BOOLEAN`/`SHORT`/
//!   `INT`, `i128` for `LONG`) divided once by non-null count as `f64` (never subtracting floats!).
//!
//! Floating-point (`FLOAT`, `DOUBLE`) and `DECIMAL` sums/averages never use prefix subtraction
//! and stay on monotone segment-tree [`Blocks`](super::blocks::Blocks).

use crate::allocator::{AcVec, QdbAllocator};
use crate::kernel::agg::create::Function;
use crate::kernel::agg::types::{
    Decimal128, Decimal256, GeoByte, GeoInt, GeoLong, GeoShort, Ipv4, Long256, Nullable, Uuid,
    LONG_NULL,
};
use crate::kernel::error::{KernelError, KernelResult};
use crate::kernel::expr::types::{tag, SqlType};
use crate::kernel::expr::vector::OwnedVector;
use crate::kernel::expr::view::View;
use crate::kernel::lists::{Excess, Renew};
use crate::kernel::row_store::Block;
use crate::kernel::simd::{dispatch, Simd, SimdTask, Tier};
use crate::kernel::time::positions::{Arrays, Positions};
use crate::kernel::time::window::prevailing::PrevailingRows;
use std::ops::Range;
use std::simd::cmp::{SimdPartialEq, SimdPartialOrd};
use std::simd::num::{SimdInt, SimdUint};
use std::simd::{
    f64x8, i16x8, i32x8, i64x8, i8x8, mask64x8, simd_swizzle, u16x8, u32x8, u64x8, u8x8, Select,
};

/// Minimum longest-key row count before allocating prefix arrays; shorter keys cost less to scan
/// directly in L1 cache than to build and store prefix arrays over all keys.
pub(crate) const PREFIX_MIN: usize = if cfg!(test) { 4 } else { 16 };

/// How an aggregate call evaluates in `O(1)` over a window range without segment-tree `Blocks`.
#[derive(Copy, Clone, Debug, PartialEq, Eq)]
pub(crate) enum PrefixKind {
    /// `COUNT(*)` or `COUNT(BOOLEAN | BYTE | SHORT)` (never NULL). Requires zero prefix arrays.
    CountAll,
    /// `COUNT(col)` on a nullable column. `entry` indexes [`PrefixPlan::entries`].
    CountNonNull { col: u32, ty: SqlType, entry: usize },
    /// `SUM(SHORT)` (non-nullable).
    SumShort { col: u32, entry: usize },
    /// `SUM(INT)` (nullable `i32::MIN`).
    SumInt { col: u32, entry: usize },
    /// `SUM(LONG)` (nullable `i64::MIN`, wrapping modulo 2^64).
    SumLong { col: u32, entry: usize },
    /// `AVG(BOOLEAN)` (non-nullable, `b == 1`).
    AvgBool { col: u32, entry: usize },
    /// `AVG(SHORT)` (non-nullable).
    AvgShort { col: u32, entry: usize },
    /// `AVG(INT)` (nullable `i32::MIN`, exact `i64` sum rounded once to `f64`).
    AvgInt { col: u32, entry: usize },
    /// `AVG(LONG)` (nullable `i64::MIN`, exact `i128` sum rounded once to `f64`).
    AvgLong { col: u32, entry: usize },
}

impl PrefixKind {
    /// Whether this call needs precomputed prefix arrays on `Positions`.
    #[inline(always)]
    pub(crate) fn needs_arrays(self) -> bool {
        !matches!(self, Self::CountAll)
    }
}

/// One deduplicated prefix-array build unit for a single right-side column.
///
/// Multiple calls on the same column share the widest entry they need (for example,
/// `COUNT(l)`, `SUM(l)`, and `AVG(l)` on the same `LONG` column share one `Sum128CountLong`
/// pass and read `sums128[i] as i64` for wrapping `SUM(l)`).
#[derive(Copy, Clone, Debug, PartialEq, Eq)]
pub(crate) enum EntrySpec {
    Count { col: u32, ty: SqlType },
    AvgBool { col: u32 },
    SumShort { col: u32 },
    SumCountInt { col: u32 },
    SumCountLong { col: u32 },
    Sum128CountLong { col: u32 },
}

impl EntrySpec {
    /// Bytes per position required by this entry's prefix arrays.
    pub(crate) fn bytes_per_row(self) -> usize {
        match self {
            Self::Count { .. } => size_of::<u32>(),
            Self::AvgBool { .. } | Self::SumShort { .. } => size_of::<i64>(),
            Self::SumCountInt { .. } | Self::SumCountLong { .. } => {
                size_of::<i64>() + size_of::<u32>()
            }
            Self::Sum128CountLong { .. } => size_of::<i128>() + size_of::<u32>(),
        }
    }

    fn col(self) -> u32 {
        match self {
            Self::Count { col, .. }
            | Self::AvgBool { col }
            | Self::SumShort { col }
            | Self::SumCountInt { col }
            | Self::SumCountLong { col }
            | Self::Sum128CountLong { col } => col,
        }
    }

    /// Merges another entry requirement on the same column if compatible.
    fn merge_same_col(&mut self, other: Self) -> bool {
        if self.col() != other.col() {
            return false;
        }
        use EntrySpec::*;
        *self = match (*self, other) {
            (Count { col, ty }, Count { .. }) => Count { col, ty },
            (AvgBool { col }, AvgBool { .. }) => AvgBool { col },
            (SumShort { col }, SumShort { .. }) => SumShort { col },
            (SumCountInt { col }, Count { .. } | SumCountInt { .. })
            | (Count { col, .. }, SumCountInt { .. }) => SumCountInt { col },
            (SumCountLong { col }, Count { .. } | SumCountLong { .. })
            | (Count { col, .. }, SumCountLong { .. }) => SumCountLong { col },
            (
                Sum128CountLong { col },
                Count { .. } | SumCountLong { .. } | Sum128CountLong { .. },
            )
            | (Count { col, .. } | SumCountLong { col }, Sum128CountLong { .. }) => {
                Sum128CountLong { col }
            }
            _ => return false,
        };
        true
    }
}

/// Deduplicated prefix build plan shared by all executions of a [`WindowSpec`](super::WindowSpec).
pub(crate) struct PrefixPlan {
    entries: AcVec<EntrySpec>,
    bytes_per_row: usize,
}

impl PrefixPlan {
    pub(crate) fn new(allocator: &QdbAllocator) -> Self {
        Self {
            entries: AcVec::new_in(allocator.clone()),
            bytes_per_row: 0,
        }
    }

    /// Classifies an aggregate call (on a non-paired `WINDOW JOIN`) and registers any needed
    /// deduplicated prefix arrays in this plan.
    pub(crate) fn register(
        &mut self,
        function: Function,
        args: &[u32],
        types: &[SqlType],
        result: SqlType,
    ) -> KernelResult<Option<PrefixKind>> {
        match function {
            Function::CountStar => Ok(Some(PrefixKind::CountAll)),
            Function::Count => {
                let (&[col], &[ty]) = (args, types) else {
                    return Ok(None);
                };
                if result != SqlType::LONG {
                    return Ok(None);
                }
                match ty.tag() {
                    tag::BOOLEAN | tag::BYTE | tag::SHORT => Ok(Some(PrefixKind::CountAll)),
                    tag::CHAR
                    | tag::INT
                    | tag::SYMBOL
                    | tag::DECIMAL32
                    | tag::LONG
                    | tag::DATE
                    | tag::TIMESTAMP
                    | tag::DECIMAL64
                    | tag::FLOAT
                    | tag::DOUBLE
                    | tag::GEOBYTE
                    | tag::GEOSHORT
                    | tag::GEOINT
                    | tag::GEOLONG
                    | tag::IPV4
                    | tag::DECIMAL8
                    | tag::DECIMAL16
                    | tag::UUID
                    | tag::DECIMAL128
                    | tag::LONG256
                    | tag::DECIMAL256
                    | tag::STRING
                    | tag::VARCHAR => {
                        let entry = self.add_entry(EntrySpec::Count { col, ty })?;
                        Ok(Some(PrefixKind::CountNonNull { col, ty, entry }))
                    }
                    _ => Ok(None),
                }
            }
            Function::Sum => {
                let (&[col], &[ty]) = (args, types) else {
                    return Ok(None);
                };
                if result != SqlType::LONG {
                    return Ok(None);
                }
                match ty.tag() {
                    tag::SHORT => {
                        let entry = self.add_entry(EntrySpec::SumShort { col })?;
                        Ok(Some(PrefixKind::SumShort { col, entry }))
                    }
                    tag::INT => {
                        let entry = self.add_entry(EntrySpec::SumCountInt { col })?;
                        Ok(Some(PrefixKind::SumInt { col, entry }))
                    }
                    tag::LONG => {
                        let entry = self.add_entry(EntrySpec::SumCountLong { col })?;
                        Ok(Some(PrefixKind::SumLong { col, entry }))
                    }
                    _ => Ok(None),
                }
            }
            Function::Avg => {
                let (&[col], &[ty]) = (args, types) else {
                    return Ok(None);
                };
                if result != SqlType::DOUBLE {
                    return Ok(None);
                }
                match ty.tag() {
                    tag::BOOLEAN => {
                        let entry = self.add_entry(EntrySpec::AvgBool { col })?;
                        Ok(Some(PrefixKind::AvgBool { col, entry }))
                    }
                    tag::SHORT => {
                        let entry = self.add_entry(EntrySpec::SumShort { col })?;
                        Ok(Some(PrefixKind::AvgShort { col, entry }))
                    }
                    tag::INT => {
                        let entry = self.add_entry(EntrySpec::SumCountInt { col })?;
                        Ok(Some(PrefixKind::AvgInt { col, entry }))
                    }
                    tag::LONG => {
                        let entry = self.add_entry(EntrySpec::Sum128CountLong { col })?;
                        Ok(Some(PrefixKind::AvgLong { col, entry }))
                    }
                    _ => Ok(None),
                }
            }
            _ => Ok(None),
        }
    }

    fn add_entry(&mut self, spec: EntrySpec) -> KernelResult<usize> {
        for (idx, existing) in self.entries.iter_mut().enumerate() {
            let old_bytes = existing.bytes_per_row();
            if existing.merge_same_col(spec) {
                self.bytes_per_row = self.bytes_per_row - old_bytes + existing.bytes_per_row();
                return Ok(idx);
            }
        }
        let idx = self.entries.len();
        self.entries.push(spec)?;
        self.bytes_per_row += spec.bytes_per_row();
        Ok(idx)
    }

    #[inline(always)]
    pub(crate) fn is_empty(&self) -> bool {
        self.entries.is_empty()
    }

    #[inline(always)]
    pub(crate) fn entries(&self) -> &[EntrySpec] {
        &self.entries
    }

    /// Exact bytes needed to store prefix arrays for `positions` rows.
    pub(crate) fn bytes_for(&self, positions: usize) -> usize {
        positions
            .saturating_add(1)
            .saturating_mul(self.bytes_per_row)
    }
}

/// Allocated storage for one [`EntrySpec`].
struct EntryBuffers {
    spec: EntrySpec,
    /// `u32` non-null count prefix (`len + 1` elements) when the entry tracks nulls.
    counts: Block,
    /// `i64` or `i128` prefix sum (`len + 1` elements) when the entry tracks a sum.
    sums: Block,
}

impl EntryBuffers {
    fn new(spec: EntrySpec, allocator: &QdbAllocator) -> Self {
        Self {
            spec,
            counts: Block::empty(allocator),
            sums: Block::empty(allocator),
        }
    }

    fn allocated_bytes(&self) -> usize {
        self.counts.size().saturating_add(self.sums.size())
    }

    fn additional_bytes(&self, positions: usize) -> usize {
        let n = positions.saturating_add(1);
        let (cnt_need, sum_need) = self.needed_sizes(n);
        let add = |need: usize, had: usize| {
            if need > had {
                let spare = if had > 0 { need / 4 } else { 0 };
                need.saturating_add(spare).saturating_sub(had)
            } else {
                0
            }
        };
        add(cnt_need, self.counts.size()).saturating_add(add(sum_need, self.sums.size()))
    }

    fn needed_sizes(&self, n: usize) -> (usize, usize) {
        match self.spec {
            EntrySpec::Count { .. } => (n.saturating_mul(size_of::<u32>()), 0),
            EntrySpec::AvgBool { .. } | EntrySpec::SumShort { .. } => {
                (0, n.saturating_mul(size_of::<i64>()))
            }
            EntrySpec::SumCountInt { .. } | EntrySpec::SumCountLong { .. } => (
                n.saturating_mul(size_of::<u32>()),
                n.saturating_mul(size_of::<i64>()),
            ),
            EntrySpec::Sum128CountLong { .. } => (
                n.saturating_mul(size_of::<u32>()),
                n.saturating_mul(size_of::<i128>()),
            ),
        }
    }

    fn reset(&mut self, positions: usize, allocator: &QdbAllocator) -> KernelResult<()> {
        let n = positions
            .checked_add(1)
            .ok_or_else(|| KernelError::invalid("prefix length overflow"))?;
        let (cnt_need, sum_need) = self.needed_sizes(n);
        ensure_block(&mut self.counts, cnt_need, allocator)?;
        ensure_block(&mut self.sums, sum_need, allocator)?;
        Ok(())
    }

    fn renew(&mut self, excess: &mut Excess) {
        if excess.takes(self.counts.size()) {
            self.counts.free();
        }
        if excess.takes(self.sums.size()) {
            self.sums.free();
        }
    }

    #[inline(always)]
    fn counts_slice(&self, positions: usize) -> &[u32] {
        // SAFETY: `reset(positions)` allocated at least `positions + 1` `u32` elements and
        // `build_entry` initialized all of them.
        unsafe { std::slice::from_raw_parts(self.counts.ptr() as *const u32, positions + 1) }
    }

    #[inline(always)]
    fn sums_i64_slice(&self, positions: usize) -> &[i64] {
        // SAFETY: as above.
        unsafe { std::slice::from_raw_parts(self.sums.ptr() as *const i64, positions + 1) }
    }

    #[inline(always)]
    fn sums_i128_slice(&self, positions: usize) -> &[i128] {
        // SAFETY: `Block` is 64-byte aligned, satisfying `i128`'s 16-byte alignment, and
        // `reset(positions)` allocated at least `positions + 1` `i128` elements.
        unsafe { std::slice::from_raw_parts(self.sums.ptr() as *const i128, positions + 1) }
    }
}

fn ensure_block(block: &mut Block, needed: usize, allocator: &QdbAllocator) -> KernelResult<()> {
    let had = block.size();
    if needed > had {
        block.free();
        let spare = if had > 0 { needed / 4 } else { 0 };
        *block = Block::new(needed.saturating_add(spare), allocator)?;
    }
    Ok(())
}

/// Precomputed prefix arrays over a [`Positions`] instance.
///
/// Each entry owns disjoint [`Block`] buffers so parallel tasks can populate distinct entries
/// concurrently, and once built, any number of left drivers read them lock-free.
pub(crate) struct Prefixes {
    positions: usize,
    entries: AcVec<EntryBuffers>,
    tier: Tier,
}

// SAFETY: `EntryBuffers` owns 64-byte aligned `Block`s; parallel build tasks write disjoint
// entries (`build_entry(idx, ...)`), and readers access them immutably once built.
unsafe impl Send for Prefixes {}
unsafe impl Sync for Prefixes {}

impl Renew for Prefixes {
    fn renew(&mut self, excess: &mut Excess) {
        self.positions = 0;
        for entry in self.entries.iter_mut() {
            entry.renew(excess);
        }
    }
}

impl Prefixes {
    pub(crate) fn new(plan: &PrefixPlan, allocator: &QdbAllocator) -> KernelResult<Self> {
        let mut entries = AcVec::with_capacity_in(plan.entries().len(), allocator.clone())?;
        for &spec in plan.entries() {
            entries.push(EntryBuffers::new(spec, allocator))?;
        }
        Ok(Self { positions: 0, entries, tier: Tier::detect() })
    }

    pub(crate) fn empty(allocator: &QdbAllocator) -> Self {
        Self {
            positions: 0,
            entries: AcVec::new_in(allocator.clone()),
            tier: Tier::detect(),
        }
    }

    #[inline(always)]
    pub(crate) fn entry_count(&self) -> usize {
        self.entries.len()
    }

    pub(crate) fn allocated_bytes(&self) -> usize {
        let entry_mem: usize = self.entries.iter().map(EntryBuffers::allocated_bytes).sum();
        entry_mem.saturating_add(
            self.entries
                .capacity()
                .saturating_mul(size_of::<EntryBuffers>()),
        )
    }

    pub(crate) fn additional_bytes(&self, positions: usize) -> usize {
        self.entries
            .iter()
            .map(|entry| entry.additional_bytes(positions))
            .sum()
    }

    /// Reserves room for prefix arrays over `positions` right-side rows.
    pub(crate) fn reset(&mut self, positions: usize) -> KernelResult<()> {
        if positions > u32::MAX as usize {
            return Err(KernelError::invalid("prefix row count exceeds u32::MAX"));
        }
        let allocator = self.entries.allocator().clone();
        for entry in self.entries.iter_mut() {
            entry.reset(positions, &allocator)?;
        }
        self.positions = positions;
        Ok(())
    }

    /// Populates entry `entry_idx` from `rows`.
    ///
    /// # Safety
    /// No other thread writes entry `entry_idx` concurrently, `reset(rows.times.len())` succeeded
    /// beforehand, and each dense column buffer in `rows` is at least 8-byte aligned (as
    /// guaranteed by `Positions` / `RowArray`).
    pub(crate) unsafe fn build_entry(
        &self,
        entry_idx: usize,
        rows: &Positions,
    ) -> KernelResult<()> {
        let entry = self
            .entries
            .get(entry_idx)
            .ok_or_else(|| KernelError::invalid("no such prefix entry"))?;
        let len = self.positions;
        debug_assert_eq!(len, rows.times.len());
        match entry.spec {
            EntrySpec::Count { col, ty } => {
                let ptr = rows.column(col as usize)?.values;
                // SAFETY: `reset(len)` allocated `len + 1` `u32` slots in `entry.counts`.
                let out = unsafe {
                    std::slice::from_raw_parts_mut(entry.counts.ptr() as *mut u32, len + 1)
                };
                // SAFETY: `ptr` has `len` dense values of type `ty`.
                unsafe { fill_count_prefix(self.tier, ty, ptr, len, out)? };
            }
            EntrySpec::AvgBool { col } => {
                let ptr = rows.column(col as usize)?.values;
                // SAFETY: `ptr` has `len` `u8` values and `entry.sums` has `len + 1` `i64` slots.
                let (vals, out) = unsafe {
                    (
                        std::slice::from_raw_parts(ptr, len),
                        std::slice::from_raw_parts_mut(entry.sums.ptr() as *mut i64, len + 1),
                    )
                };
                dispatch(self.tier, BuildAvgBool { vals, out });
            }
            EntrySpec::SumShort { col } => {
                let ptr = rows.column(col as usize)?.values as *const i16;
                // SAFETY: `ptr` has `len` `i16` values and `entry.sums` has `len + 1` `i64` slots.
                let (vals, out) = unsafe {
                    (
                        std::slice::from_raw_parts(ptr, len),
                        std::slice::from_raw_parts_mut(entry.sums.ptr() as *mut i64, len + 1),
                    )
                };
                dispatch(self.tier, BuildSumShort { vals, out });
            }
            EntrySpec::SumCountInt { col } => {
                let ptr = rows.column(col as usize)?.values as *const i32;
                // SAFETY: `ptr` has `len` `i32` values; buffers have `len + 1` slots each.
                let (vals, counts, sums) = unsafe {
                    (
                        std::slice::from_raw_parts(ptr, len),
                        std::slice::from_raw_parts_mut(entry.counts.ptr() as *mut u32, len + 1),
                        std::slice::from_raw_parts_mut(entry.sums.ptr() as *mut i64, len + 1),
                    )
                };
                dispatch(self.tier, BuildSumCountInt { vals, counts, sums });
            }
            EntrySpec::SumCountLong { col } => {
                let ptr = rows.column(col as usize)?.values as *const i64;
                // SAFETY: `ptr` has `len` `i64` values; buffers have `len + 1` slots each.
                let (vals, counts, sums) = unsafe {
                    (
                        std::slice::from_raw_parts(ptr, len),
                        std::slice::from_raw_parts_mut(entry.counts.ptr() as *mut u32, len + 1),
                        std::slice::from_raw_parts_mut(entry.sums.ptr() as *mut i64, len + 1),
                    )
                };
                dispatch(self.tier, BuildSumCountLong { vals, counts, sums });
            }
            EntrySpec::Sum128CountLong { col } => {
                let ptr = rows.column(col as usize)?.values as *const i64;
                // SAFETY: `ptr` has `len` `i64` values; buffers have `len + 1` slots each.
                let (vals, counts, sums) = unsafe {
                    (
                        std::slice::from_raw_parts(ptr, len),
                        std::slice::from_raw_parts_mut(entry.counts.ptr() as *mut u32, len + 1),
                        std::slice::from_raw_parts_mut(entry.sums.ptr() as *mut i128, len + 1),
                    )
                };
                let (mut cnt, mut sum) = (0u32, 0i128);
                counts[0] = 0;
                sums[0] = 0;
                for (i, &v) in vals.iter().enumerate() {
                    let is_val = v != LONG_NULL;
                    cnt += is_val as u32;
                    sum += if is_val { v as i128 } else { 0 };
                    counts[i + 1] = cnt;
                    sums[i + 1] = sum;
                }
            }
        }
        Ok(())
    }

    /// Evaluates one prefix-backed aggregate call for `rows` left rows directly into `out`.
    pub(crate) fn eval(
        &self,
        kind: PrefixKind,
        windows: &[Range<usize>],
        prevailing: Option<&PrevailingRows>,
        rows: usize,
        out: &mut OwnedVector,
    ) -> KernelResult<()> {
        match kind {
            PrefixKind::CountAll => eval_count_all(windows, prevailing, rows, out),
            PrefixKind::CountNonNull { col, ty, entry } => {
                let counts = self.entries[entry].counts_slice(self.positions);
                let dst = out.dense::<i64>(rows)?;
                dispatch(self.tier, EvalCountNonNull { counts, windows, dst });
                if let Some(prev) = prevailing {
                    let ptr = prev.column(col as usize)?.values;
                    for &row in prev.rows() {
                        let r = row as usize;
                        if r < rows {
                            // SAFETY: `prev.column(col)` has a dense `ty` value at index `r`.
                            if unsafe { !is_null_at(ty, ptr, r)? } {
                                dst[r] += 1;
                            }
                        }
                    }
                }
                Ok(())
            }
            PrefixKind::SumShort { col, entry } => {
                let sums = self.entries[entry].sums_i64_slice(self.positions);
                let dst = out.dense::<i64>(rows)?;
                dispatch(self.tier, EvalSumShort { sums, windows, dst });
                if let Some(prev) = prevailing {
                    let ptr = prev.column(col as usize)?.values as *const i16;
                    for &row in prev.rows() {
                        let r = row as usize;
                        if r < rows {
                            // SAFETY: `prev` holds a valid `i16` at index `r`.
                            let v = unsafe { ptr.add(r).read_unaligned() } as i64;
                            let base = if windows.get(r).is_none_or(Range::is_empty) {
                                0
                            } else {
                                dst[r]
                            };
                            dst[r] = base.wrapping_add(v);
                        }
                    }
                }
                Ok(())
            }
            PrefixKind::SumInt { col, entry } => {
                let entry_buf = &self.entries[entry];
                let counts = entry_buf.counts_slice(self.positions);
                let sums = entry_buf.sums_i64_slice(self.positions);
                let dst = out.dense::<i64>(rows)?;
                dispatch(self.tier, EvalSumNullable { counts, sums, windows, dst });
                if let Some(prev) = prevailing {
                    let ptr = prev.column(col as usize)?.values as *const i32;
                    for &row in prev.rows() {
                        let r = row as usize;
                        if r < rows {
                            // SAFETY: `prev` holds a valid `i32` at index `r`.
                            let v = unsafe { ptr.add(r).read_unaligned() };
                            if v != i32::MIN {
                                let has_win = windows.get(r).is_some_and(|w| {
                                    !w.is_empty() && counts[w.end] > counts[w.start]
                                });
                                let base = if has_win { dst[r] } else { 0 };
                                dst[r] = base.wrapping_add(v as i64);
                            }
                        }
                    }
                }
                Ok(())
            }
            PrefixKind::SumLong { col, entry } => {
                let entry_buf = &self.entries[entry];
                let counts = entry_buf.counts_slice(self.positions);
                let dst = out.dense::<i64>(rows)?;
                match entry_buf.spec {
                    EntrySpec::SumCountLong { .. } => {
                        let sums = entry_buf.sums_i64_slice(self.positions);
                        dispatch(self.tier, EvalSumNullable { counts, sums, windows, dst });
                    }
                    EntrySpec::Sum128CountLong { .. } => {
                        let sums = entry_buf.sums_i128_slice(self.positions);
                        for (row, slot) in dst.iter_mut().enumerate() {
                            *slot = match windows.get(row) {
                                Some(w) if !w.is_empty() && counts[w.end] > counts[w.start] => {
                                    (sums[w.end] - sums[w.start]) as i64
                                }
                                _ => LONG_NULL,
                            };
                        }
                    }
                    _ => {
                        return Err(KernelError::invalid(
                            "mismatched prefix entry for SUM(LONG)",
                        ))
                    }
                }
                if let Some(prev) = prevailing {
                    let ptr = prev.column(col as usize)?.values as *const i64;
                    for &row in prev.rows() {
                        let r = row as usize;
                        if r < rows {
                            // SAFETY: `prev` holds a valid `i64` at index `r`.
                            let v = unsafe { ptr.add(r).read_unaligned() };
                            if v != LONG_NULL {
                                let has_win = windows.get(r).is_some_and(|w| {
                                    !w.is_empty() && counts[w.end] > counts[w.start]
                                });
                                let base = if has_win { dst[r] } else { 0 };
                                dst[r] = base.wrapping_add(v);
                            }
                        }
                    }
                }
                Ok(())
            }
            PrefixKind::AvgBool { col, entry } => {
                let sums = self.entries[entry].sums_i64_slice(self.positions);
                let dst = out.dense::<f64>(rows)?;
                dispatch(self.tier, EvalAvgDense { sums, windows, dst });
                if let Some(prev) = prevailing {
                    let ptr = prev.column(col as usize)?.values;
                    for &row in prev.rows() {
                        let r = row as usize;
                        if r < rows {
                            // SAFETY: `prev` holds a valid `u8` at index `r`.
                            let v = (unsafe { ptr.add(r).read_unaligned() } == 1) as i64;
                            let (s, c) = match windows.get(r) {
                                Some(w) if !w.is_empty() => {
                                    (sums[w.end] - sums[w.start] + v, w.len() as i64 + 1)
                                }
                                _ => (v, 1),
                            };
                            dst[r] = s as f64 / c as f64;
                        }
                    }
                }
                Ok(())
            }
            PrefixKind::AvgShort { col, entry } => {
                let sums = self.entries[entry].sums_i64_slice(self.positions);
                let dst = out.dense::<f64>(rows)?;
                dispatch(self.tier, EvalAvgDense { sums, windows, dst });
                if let Some(prev) = prevailing {
                    let ptr = prev.column(col as usize)?.values as *const i16;
                    for &row in prev.rows() {
                        let r = row as usize;
                        if r < rows {
                            // SAFETY: `prev` holds a valid `i16` at index `r`.
                            let v = unsafe { ptr.add(r).read_unaligned() } as i64;
                            let (s, c) = match windows.get(r) {
                                Some(w) if !w.is_empty() => (
                                    sums[w.end].wrapping_sub(sums[w.start]).wrapping_add(v),
                                    w.len() as i64 + 1,
                                ),
                                _ => (v, 1),
                            };
                            dst[r] = s as f64 / c as f64;
                        }
                    }
                }
                Ok(())
            }
            PrefixKind::AvgInt { col, entry } => {
                let entry_buf = &self.entries[entry];
                let counts = entry_buf.counts_slice(self.positions);
                let sums = entry_buf.sums_i64_slice(self.positions);
                let dst = out.dense::<f64>(rows)?;
                dispatch(self.tier, EvalAvgInt { counts, sums, windows, dst });
                if let Some(prev) = prevailing {
                    let ptr = prev.column(col as usize)?.values as *const i32;
                    for &row in prev.rows() {
                        let r = row as usize;
                        if r < rows {
                            // SAFETY: `prev` holds a valid `i32` at index `r`.
                            let v = unsafe { ptr.add(r).read_unaligned() };
                            if v != i32::MIN {
                                let (s, c) = match windows.get(r) {
                                    Some(w) if !w.is_empty() => (
                                        sums[w.end]
                                            .wrapping_sub(sums[w.start])
                                            .wrapping_add(v as i64),
                                        (counts[w.end] - counts[w.start]) as i64 + 1,
                                    ),
                                    _ => (v as i64, 1),
                                };
                                dst[r] = s as f64 / c as f64;
                            }
                        }
                    }
                }
                Ok(())
            }
            PrefixKind::AvgLong { col, entry } => {
                let entry_buf = &self.entries[entry];
                let counts = entry_buf.counts_slice(self.positions);
                let sums = entry_buf.sums_i128_slice(self.positions);
                let dst = out.dense::<f64>(rows)?;
                for (row, slot) in dst.iter_mut().enumerate() {
                    *slot = match windows.get(row) {
                        Some(w) if !w.is_empty() => {
                            let c = (counts[w.end] - counts[w.start]) as i64;
                            if c > 0 {
                                (sums[w.end] - sums[w.start]) as f64 / c as f64
                            } else {
                                f64::NAN
                            }
                        }
                        _ => f64::NAN,
                    };
                }
                if let Some(prev) = prevailing {
                    let ptr = prev.column(col as usize)?.values as *const i64;
                    for &row in prev.rows() {
                        let r = row as usize;
                        if r < rows {
                            // SAFETY: `prev` holds a valid `i64` at index `r`.
                            let v = unsafe { ptr.add(r).read_unaligned() };
                            if v != LONG_NULL {
                                let (s, c) = match windows.get(r) {
                                    Some(w) if !w.is_empty() => (
                                        (sums[w.end] - sums[w.start]) + v as i128,
                                        (counts[w.end] - counts[w.start]) as i64 + 1,
                                    ),
                                    _ => (v as i128, 1),
                                };
                                dst[r] = s as f64 / c as f64;
                            }
                        }
                    }
                }
                Ok(())
            }
        }
    }
}

/// 8-lane Hillis-Steele inclusive prefix sum on `u32x8`.
/// Must only be called from inside a [`SimdTask::run`].
#[inline(always)]
fn prefix_sum_u32x8(mut v: u32x8) -> u32x8 {
    let z = u32x8::splat(0);
    v += simd_swizzle!(z, v, [0, 8, 9, 10, 11, 12, 13, 14]);
    v += simd_swizzle!(z, v, [0, 0, 8, 9, 10, 11, 12, 13]);
    v += simd_swizzle!(z, v, [0, 0, 0, 0, 8, 9, 10, 11]);
    v
}

/// 8-lane Hillis-Steele inclusive prefix sum on `i64x8`.
/// Must only be called from inside a [`SimdTask::run`].
#[inline(always)]
fn prefix_sum_i64x8(mut v: i64x8) -> i64x8 {
    let z = i64x8::splat(0);
    v += simd_swizzle!(z, v, [0, 8, 9, 10, 11, 12, 13, 14]);
    v += simd_swizzle!(z, v, [0, 0, 8, 9, 10, 11, 12, 13]);
    v += simd_swizzle!(z, v, [0, 0, 0, 0, 8, 9, 10, 11]);
    v
}

struct BuildAvgBool<'a> {
    vals: &'a [u8],
    out: &'a mut [i64],
}

impl SimdTask for BuildAvgBool<'_> {
    type Output = ();

    #[inline(always)]
    fn run<S: Simd>(self, _simd: S) {
        let Self { vals, out } = self;
        out[0] = 0;
        let mut acc = 0i64;
        let ones = i64x8::splat(1);
        let zeros = i64x8::splat(0);
        let one_b = u8x8::splat(1);
        let (v_chunks, v_tail) = vals.as_chunks::<8>();
        let (o_chunks, o_tail) = out[1..].as_chunks_mut::<8>();
        for (src, dst) in v_chunks.iter().zip(o_chunks.iter_mut()) {
            let inc = u8x8::from_array(*src)
                .simd_eq(one_b)
                .cast::<i64>()
                .select(ones, zeros);
            let scanned = prefix_sum_i64x8(inc) + i64x8::splat(acc);
            *dst = scanned.to_array();
            acc = scanned[7];
        }
        for (&b, dst) in v_tail.iter().zip(o_tail.iter_mut()) {
            acc += (b == 1) as i64;
            *dst = acc;
        }
    }
}

struct BuildSumShort<'a> {
    vals: &'a [i16],
    out: &'a mut [i64],
}

impl SimdTask for BuildSumShort<'_> {
    type Output = ();

    #[inline(always)]
    fn run<S: Simd>(self, _simd: S) {
        let Self { vals, out } = self;
        out[0] = 0;
        let mut acc = 0i64;
        let (v_chunks, v_tail) = vals.as_chunks::<8>();
        let (o_chunks, o_tail) = out[1..].as_chunks_mut::<8>();
        for (src, dst) in v_chunks.iter().zip(o_chunks.iter_mut()) {
            let v = i16x8::from_array(*src).cast::<i64>();
            let scanned = prefix_sum_i64x8(v) + i64x8::splat(acc);
            *dst = scanned.to_array();
            acc = scanned[7];
        }
        for (&v, dst) in v_tail.iter().zip(o_tail.iter_mut()) {
            acc = acc.wrapping_add(v as i64);
            *dst = acc;
        }
    }
}

struct BuildSumCountInt<'a> {
    vals: &'a [i32],
    counts: &'a mut [u32],
    sums: &'a mut [i64],
}

impl SimdTask for BuildSumCountInt<'_> {
    type Output = ();

    #[inline(always)]
    fn run<S: Simd>(self, _simd: S) {
        let Self { vals, counts, sums } = self;
        counts[0] = 0;
        sums[0] = 0;
        let (mut cnt, mut sum) = (0u32, 0i64);
        let null_v = i32x8::splat(i32::MIN);
        let zero_i = i32x8::splat(0);
        let one_u = u32x8::splat(1);
        let zero_u = u32x8::splat(0);
        let (v_chunks, v_tail) = vals.as_chunks::<8>();
        let (c_chunks, c_tail) = counts[1..].as_chunks_mut::<8>();
        let (s_chunks, s_tail) = sums[1..].as_chunks_mut::<8>();
        for ((src, c_dst), s_dst) in v_chunks
            .iter()
            .zip(c_chunks.iter_mut())
            .zip(s_chunks.iter_mut())
        {
            let v = i32x8::from_array(*src);
            let is_val = v.simd_ne(null_v);
            let c_inc = is_val.select(one_u, zero_u);
            let s_inc = is_val.select(v, zero_i).cast::<i64>();
            let c_out = prefix_sum_u32x8(c_inc) + u32x8::splat(cnt);
            let s_out = prefix_sum_i64x8(s_inc) + i64x8::splat(sum);
            *c_dst = c_out.to_array();
            *s_dst = s_out.to_array();
            cnt = c_out[7];
            sum = s_out[7];
        }
        for ((&v, c_dst), s_dst) in v_tail.iter().zip(c_tail.iter_mut()).zip(s_tail.iter_mut()) {
            let is_val = v != i32::MIN;
            cnt += is_val as u32;
            sum = sum.wrapping_add(if is_val { v as i64 } else { 0 });
            *c_dst = cnt;
            *s_dst = sum;
        }
    }
}

struct BuildSumCountLong<'a> {
    vals: &'a [i64],
    counts: &'a mut [u32],
    sums: &'a mut [i64],
}

impl SimdTask for BuildSumCountLong<'_> {
    type Output = ();

    #[inline(always)]
    fn run<S: Simd>(self, _simd: S) {
        let Self { vals, counts, sums } = self;
        counts[0] = 0;
        sums[0] = 0;
        let (mut cnt, mut sum) = (0u32, 0i64);
        let null_v = i64x8::splat(LONG_NULL);
        let zero_i = i64x8::splat(0);
        let one_u = u32x8::splat(1);
        let zero_u = u32x8::splat(0);
        let (v_chunks, v_tail) = vals.as_chunks::<8>();
        let (c_chunks, c_tail) = counts[1..].as_chunks_mut::<8>();
        let (s_chunks, s_tail) = sums[1..].as_chunks_mut::<8>();
        for ((src, c_dst), s_dst) in v_chunks
            .iter()
            .zip(c_chunks.iter_mut())
            .zip(s_chunks.iter_mut())
        {
            let v = i64x8::from_array(*src);
            let is_val = v.simd_ne(null_v);
            let c_inc = is_val.cast::<i32>().select(one_u, zero_u);
            let s_inc = is_val.select(v, zero_i);
            let c_out = prefix_sum_u32x8(c_inc) + u32x8::splat(cnt);
            let s_out = prefix_sum_i64x8(s_inc) + i64x8::splat(sum);
            *c_dst = c_out.to_array();
            *s_dst = s_out.to_array();
            cnt = c_out[7];
            sum = s_out[7];
        }
        for ((&v, c_dst), s_dst) in v_tail.iter().zip(c_tail.iter_mut()).zip(s_tail.iter_mut()) {
            let is_val = v != LONG_NULL;
            cnt += is_val as u32;
            sum = sum.wrapping_add(if is_val { v } else { 0 });
            *c_dst = cnt;
            *s_dst = sum;
        }
    }
}

#[derive(Copy, Clone)]
enum CountFixedKind {
    I8NullMin,
    I8NullNeg1,
    U16Null0,
    I16NullMin,
    I16NullNeg1,
    I32NullMin,
    I32NullNeg1,
    U32Null0,
    I64NullMin,
    I64NullNeg1,
    F32,
    F64,
}

struct BuildCountFixed<'a> {
    kind: CountFixedKind,
    values: *const u8,
    len: usize,
    out: &'a mut [u32],
}

impl SimdTask for BuildCountFixed<'_> {
    type Output = ();

    #[inline(always)]
    fn run<S: Simd>(self, _simd: S) {
        let Self { kind, values, len, out } = self;
        out[0] = 0;
        let mut acc = 0u32;
        let one_u = u32x8::splat(1);
        let zero_u = u32x8::splat(0);
        let (o_chunks, o_tail) = out[1..=len].as_chunks_mut::<8>();
        let chunks = o_chunks.len();

        macro_rules! scan_ne {
            ($T:ty, $V:ty, $null:expr) => {{
                let ptr = values as *const $T;
                let null_v = <$V>::splat($null);
                for (c_idx, dst) in o_chunks.iter_mut().enumerate() {
                    // SAFETY: caller guarantees `len` elements at `values`.
                    let raw = unsafe { ptr.add(c_idx * 8).cast::<[$T; 8]>().read_unaligned() };
                    let inc = <$V>::from_array(raw)
                        .simd_ne(null_v)
                        .cast::<i32>()
                        .select(one_u, zero_u);
                    let scanned = prefix_sum_u32x8(inc) + u32x8::splat(acc);
                    *dst = scanned.to_array();
                    acc = scanned[7];
                }
                let base = chunks * 8;
                for (i, dst) in o_tail.iter_mut().enumerate() {
                    // SAFETY: caller guarantees `len` elements at `values`.
                    let v = unsafe { ptr.add(base + i).read_unaligned() };
                    acc += (v != $null) as u32;
                    *dst = acc;
                }
            }};
        }

        match kind {
            CountFixedKind::I8NullMin => scan_ne!(i8, i8x8, i8::MIN),
            CountFixedKind::I8NullNeg1 => scan_ne!(i8, i8x8, -1i8),
            CountFixedKind::U16Null0 => scan_ne!(u16, u16x8, 0u16),
            CountFixedKind::I16NullMin => scan_ne!(i16, i16x8, i16::MIN),
            CountFixedKind::I16NullNeg1 => scan_ne!(i16, i16x8, -1i16),
            CountFixedKind::I32NullMin => scan_ne!(i32, i32x8, i32::MIN),
            CountFixedKind::I32NullNeg1 => scan_ne!(i32, i32x8, -1i32),
            CountFixedKind::U32Null0 => scan_ne!(u32, u32x8, 0u32),
            CountFixedKind::I64NullMin => scan_ne!(i64, i64x8, i64::MIN),
            CountFixedKind::I64NullNeg1 => scan_ne!(i64, i64x8, -1i64),
            CountFixedKind::F32 => {
                // QuestDB treats both NaN and +/-Infinity as NULL (`!is_finite()`).
                let ptr = values as *const u32;
                let exp_mask = u32x8::splat(0x7F80_0000);
                for (c_idx, dst) in o_chunks.iter_mut().enumerate() {
                    // SAFETY: caller guarantees `len` f32 elements at `values`.
                    let raw = unsafe { ptr.add(c_idx * 8).cast::<[u32; 8]>().read_unaligned() };
                    let inc = (u32x8::from_array(raw) & exp_mask)
                        .simd_ne(exp_mask)
                        .select(one_u, zero_u);
                    let scanned = prefix_sum_u32x8(inc) + u32x8::splat(acc);
                    *dst = scanned.to_array();
                    acc = scanned[7];
                }
                let base = chunks * 8;
                for (i, dst) in o_tail.iter_mut().enumerate() {
                    // SAFETY: caller guarantees `len` f32 elements at `values`.
                    let bits = unsafe { ptr.add(base + i).read_unaligned() };
                    acc += ((bits & 0x7F80_0000) != 0x7F80_0000) as u32;
                    *dst = acc;
                }
            }
            CountFixedKind::F64 => {
                // QuestDB treats both NaN and +/-Infinity as NULL (`!is_finite()`).
                let ptr = values as *const u64;
                let exp_mask = u64x8::splat(0x7FF0_0000_0000_0000);
                for (c_idx, dst) in o_chunks.iter_mut().enumerate() {
                    // SAFETY: caller guarantees `len` f64 elements at `values`.
                    let raw = unsafe { ptr.add(c_idx * 8).cast::<[u64; 8]>().read_unaligned() };
                    let inc = (u64x8::from_array(raw) & exp_mask)
                        .simd_ne(exp_mask)
                        .cast::<i32>()
                        .select(one_u, zero_u);
                    let scanned = prefix_sum_u32x8(inc) + u32x8::splat(acc);
                    *dst = scanned.to_array();
                    acc = scanned[7];
                }
                let base = chunks * 8;
                for (i, dst) in o_tail.iter_mut().enumerate() {
                    // SAFETY: caller guarantees `len` f64 elements at `values`.
                    let bits = unsafe { ptr.add(base + i).read_unaligned() };
                    acc += ((bits & 0x7FF0_0000_0000_0000) != 0x7FF0_0000_0000_0000) as u32;
                    *dst = acc;
                }
            }
        }
    }
}

struct EvalCountAll<'a> {
    windows: &'a [Range<usize>],
    dst: &'a mut [i64],
}

impl SimdTask for EvalCountAll<'_> {
    type Output = ();

    #[inline(always)]
    fn run<S: Simd>(self, _simd: S) {
        let Self { windows, dst } = self;
        let n = dst.len().min(windows.len());
        let zero = u64x8::splat(0);
        let (w_chunks, w_tail) = windows[..n].as_chunks::<8>();
        let (d_chunks, d_tail) = dst[..n].as_chunks_mut::<8>();
        for (ws, out) in w_chunks.iter().zip(d_chunks.iter_mut()) {
            let mut starts = [0u64; 8];
            let mut ends = [0u64; 8];
            for k in 0..8 {
                starts[k] = ws[k].start as u64;
                ends[k] = ws[k].end as u64;
            }
            let sv = u64x8::from_array(starts);
            let ev = u64x8::from_array(ends);
            let len_v = ev.simd_gt(sv).select(ev - sv, zero);
            *out = len_v.cast::<i64>().to_array();
        }
        for (w, out) in w_tail.iter().zip(d_tail.iter_mut()) {
            *out = w.len() as i64;
        }
        dst[n..].fill(0);
    }
}

struct EvalCountNonNull<'a> {
    counts: &'a [u32],
    windows: &'a [Range<usize>],
    dst: &'a mut [i64],
}

impl SimdTask for EvalCountNonNull<'_> {
    type Output = ();

    #[inline(always)]
    fn run<S: Simd>(self, _simd: S) {
        let Self { counts, windows, dst } = self;
        let n = dst.len().min(windows.len());
        let (w_chunks, w_tail) = windows[..n].as_chunks::<8>();
        let (d_chunks, d_tail) = dst[..n].as_chunks_mut::<8>();
        for (ws, out) in w_chunks.iter().zip(d_chunks.iter_mut()) {
            let mut cs = [0u32; 8];
            let mut ce = [0u32; 8];
            for k in 0..8 {
                let w = &ws[k];
                if w.start < w.end {
                    cs[k] = counts[w.start];
                    ce[k] = counts[w.end];
                }
            }
            *out = (u32x8::from_array(ce) - u32x8::from_array(cs))
                .cast::<i64>()
                .to_array();
        }
        for (w, out) in w_tail.iter().zip(d_tail.iter_mut()) {
            *out = if !w.is_empty() {
                (counts[w.end] - counts[w.start]) as i64
            } else {
                0
            };
        }
        dst[n..].fill(0);
    }
}

struct EvalSumShort<'a> {
    sums: &'a [i64],
    windows: &'a [Range<usize>],
    dst: &'a mut [i64],
}

impl SimdTask for EvalSumShort<'_> {
    type Output = ();

    #[inline(always)]
    fn run<S: Simd>(self, _simd: S) {
        let Self { sums, windows, dst } = self;
        let n = dst.len().min(windows.len());
        let null_v = i64x8::splat(LONG_NULL);
        let (w_chunks, w_tail) = windows[..n].as_chunks::<8>();
        let (d_chunks, d_tail) = dst[..n].as_chunks_mut::<8>();
        for (ws, out) in w_chunks.iter().zip(d_chunks.iter_mut()) {
            let mut ss = [0i64; 8];
            let mut se = [0i64; 8];
            let mut non_empty = [false; 8];
            for k in 0..8 {
                let w = &ws[k];
                if w.start < w.end {
                    ss[k] = sums[w.start];
                    se[k] = sums[w.end];
                    non_empty[k] = true;
                }
            }
            let diff = i64x8::from_array(se) - i64x8::from_array(ss);
            *out = mask64x8::from_array(non_empty)
                .select(diff, null_v)
                .to_array();
        }
        for (w, out) in w_tail.iter().zip(d_tail.iter_mut()) {
            *out = if !w.is_empty() {
                sums[w.end].wrapping_sub(sums[w.start])
            } else {
                LONG_NULL
            };
        }
        dst[n..].fill(LONG_NULL);
    }
}

struct EvalSumNullable<'a> {
    counts: &'a [u32],
    sums: &'a [i64],
    windows: &'a [Range<usize>],
    dst: &'a mut [i64],
}

impl SimdTask for EvalSumNullable<'_> {
    type Output = ();

    #[inline(always)]
    fn run<S: Simd>(self, _simd: S) {
        let Self { counts, sums, windows, dst } = self;
        let n = dst.len().min(windows.len());
        let null_v = i64x8::splat(LONG_NULL);
        let (w_chunks, w_tail) = windows[..n].as_chunks::<8>();
        let (d_chunks, d_tail) = dst[..n].as_chunks_mut::<8>();
        for (ws, out) in w_chunks.iter().zip(d_chunks.iter_mut()) {
            let mut cs = [0u32; 8];
            let mut ce = [0u32; 8];
            let mut ss = [0i64; 8];
            let mut se = [0i64; 8];
            for k in 0..8 {
                let w = &ws[k];
                if w.start < w.end {
                    cs[k] = counts[w.start];
                    ce[k] = counts[w.end];
                    ss[k] = sums[w.start];
                    se[k] = sums[w.end];
                }
            }
            let has_val = u32x8::from_array(ce).simd_gt(u32x8::from_array(cs));
            let diff = i64x8::from_array(se) - i64x8::from_array(ss);
            *out = has_val.cast::<i64>().select(diff, null_v).to_array();
        }
        for (w, out) in w_tail.iter().zip(d_tail.iter_mut()) {
            *out = if !w.is_empty() && counts[w.end] > counts[w.start] {
                sums[w.end].wrapping_sub(sums[w.start])
            } else {
                LONG_NULL
            };
        }
        dst[n..].fill(LONG_NULL);
    }
}

struct EvalAvgDense<'a> {
    sums: &'a [i64],
    windows: &'a [Range<usize>],
    dst: &'a mut [f64],
}

impl SimdTask for EvalAvgDense<'_> {
    type Output = ();

    #[inline(always)]
    fn run<S: Simd>(self, _simd: S) {
        let Self { sums, windows, dst } = self;
        let n = dst.len().min(windows.len());
        let nan_v = f64x8::splat(f64::NAN);
        let zero_i = i64x8::splat(0);
        let (w_chunks, w_tail) = windows[..n].as_chunks::<8>();
        let (d_chunks, d_tail) = dst[..n].as_chunks_mut::<8>();
        for (ws, out) in w_chunks.iter().zip(d_chunks.iter_mut()) {
            let mut ss = [0i64; 8];
            let mut se = [0i64; 8];
            let mut lens = [0i64; 8];
            for k in 0..8 {
                let w = &ws[k];
                if w.start < w.end {
                    ss[k] = sums[w.start];
                    se[k] = sums[w.end];
                    lens[k] = (w.end - w.start) as i64;
                }
            }
            let len_v = i64x8::from_array(lens);
            let diff = (i64x8::from_array(se) - i64x8::from_array(ss)).cast::<f64>();
            let avg = diff / len_v.cast::<f64>();
            *out = len_v.simd_gt(zero_i).select(avg, nan_v).to_array();
        }
        for (w, out) in w_tail.iter().zip(d_tail.iter_mut()) {
            *out = if !w.is_empty() {
                sums[w.end].wrapping_sub(sums[w.start]) as f64 / w.len() as f64
            } else {
                f64::NAN
            };
        }
        dst[n..].fill(f64::NAN);
    }
}

struct EvalAvgInt<'a> {
    counts: &'a [u32],
    sums: &'a [i64],
    windows: &'a [Range<usize>],
    dst: &'a mut [f64],
}

impl SimdTask for EvalAvgInt<'_> {
    type Output = ();

    #[inline(always)]
    fn run<S: Simd>(self, _simd: S) {
        let Self { counts, sums, windows, dst } = self;
        let n = dst.len().min(windows.len());
        let nan_v = f64x8::splat(f64::NAN);
        let zero_u = u32x8::splat(0);
        let (w_chunks, w_tail) = windows[..n].as_chunks::<8>();
        let (d_chunks, d_tail) = dst[..n].as_chunks_mut::<8>();
        for (ws, out) in w_chunks.iter().zip(d_chunks.iter_mut()) {
            let mut cs = [0u32; 8];
            let mut ce = [0u32; 8];
            let mut ss = [0i64; 8];
            let mut se = [0i64; 8];
            for k in 0..8 {
                let w = &ws[k];
                if w.start < w.end {
                    cs[k] = counts[w.start];
                    ce[k] = counts[w.end];
                    ss[k] = sums[w.start];
                    se[k] = sums[w.end];
                }
            }
            let c_v = u32x8::from_array(ce) - u32x8::from_array(cs);
            let diff = (i64x8::from_array(se) - i64x8::from_array(ss)).cast::<f64>();
            let avg = diff / c_v.cast::<f64>();
            *out = c_v
                .simd_gt(zero_u)
                .cast::<i64>()
                .select(avg, nan_v)
                .to_array();
        }
        for (w, out) in w_tail.iter().zip(d_tail.iter_mut()) {
            *out = if !w.is_empty() {
                let c = (counts[w.end] - counts[w.start]) as i64;
                if c > 0 {
                    sums[w.end].wrapping_sub(sums[w.start]) as f64 / c as f64
                } else {
                    f64::NAN
                }
            } else {
                f64::NAN
            };
        }
        dst[n..].fill(f64::NAN);
    }
}

/// Evaluates `COUNT(*)` / `COUNT(non-nullable)` in `O(1)` per left row with zero prefix memory.
pub(crate) fn eval_count_all(
    windows: &[Range<usize>],
    prevailing: Option<&PrevailingRows>,
    rows: usize,
    out: &mut OwnedVector,
) -> KernelResult<()> {
    let dst = out.dense::<i64>(rows)?;
    dispatch(Tier::detect(), EvalCountAll { windows, dst });
    if let Some(prev) = prevailing {
        for &row in prev.rows() {
            if let Some(slot) = dst.get_mut(row as usize) {
                *slot += 1;
            }
        }
    }
    Ok(())
}

/// Builds a `u32` non-null prefix count array for `len` dense values of type `T`.
///
/// # Safety
/// `values` points to at least `len` valid values of `T`, and `out.len() == len + 1`.
unsafe fn fill_count_typed<T: Nullable>(values: *const u8, len: usize, out: &mut [u32]) {
    let mut acc = 0u32;
    out[0] = 0;
    let ptr = values as *const T;
    for i in 0..len {
        // SAFETY: forwarded to caller; `ptr` may be unaligned for wide types, use read_unaligned.
        let val = unsafe { ptr.add(i).read_unaligned() };
        acc += (!val.is_null()) as u32;
        out[i + 1] = acc;
    }
}

/// Dispatches SIMD [`BuildCountFixed`] for fixed-width nullable types or [`fill_count_typed`] for
/// wide/variable SQL types supported by `COUNT(col)`.
///
/// # Safety
/// As for [`fill_count_typed`].
unsafe fn fill_count_prefix(
    tier: Tier,
    ty: SqlType,
    values: *const u8,
    len: usize,
    out: &mut [u32],
) -> KernelResult<()> {
    let fixed = match ty.tag() {
        tag::CHAR => Some(CountFixedKind::U16Null0),
        tag::INT | tag::SYMBOL | tag::DECIMAL32 => Some(CountFixedKind::I32NullMin),
        tag::LONG | tag::DATE | tag::TIMESTAMP | tag::DECIMAL64 => Some(CountFixedKind::I64NullMin),
        tag::FLOAT => Some(CountFixedKind::F32),
        tag::DOUBLE => Some(CountFixedKind::F64),
        tag::GEOBYTE => Some(CountFixedKind::I8NullNeg1),
        tag::GEOSHORT => Some(CountFixedKind::I16NullNeg1),
        tag::GEOINT => Some(CountFixedKind::I32NullNeg1),
        tag::GEOLONG => Some(CountFixedKind::I64NullNeg1),
        tag::IPV4 => Some(CountFixedKind::U32Null0),
        tag::DECIMAL8 => Some(CountFixedKind::I8NullMin),
        tag::DECIMAL16 => Some(CountFixedKind::I16NullMin),
        _ => None,
    };
    if let Some(kind) = fixed {
        dispatch(tier, BuildCountFixed { kind, values, len, out });
        return Ok(());
    }
    // SAFETY: forwarded to the caller in every arm.
    unsafe {
        match ty.tag() {
            tag::UUID => fill_count_typed::<Uuid>(values, len, out),
            tag::DECIMAL128 => fill_count_typed::<Decimal128>(values, len, out),
            tag::LONG256 => fill_count_typed::<Long256>(values, len, out),
            tag::DECIMAL256 => fill_count_typed::<Decimal256>(values, len, out),
            tag::STRING | tag::VARCHAR => fill_count_typed::<View>(values, len, out),
            _ => {
                return Err(KernelError::invalid(format!(
                    "unsupported COUNT prefix type {ty}"
                )))
            }
        }
    }
    Ok(())
}

/// Checks whether the dense value of type `ty` at `index` is NULL.
///
/// # Safety
/// `values` points to at least `index + 1` valid values of `ty`.
unsafe fn is_null_at(ty: SqlType, values: *const u8, index: usize) -> KernelResult<bool> {
    use crate::kernel::agg::types::Char;
    macro_rules! check {
        ($T:ty) => {
            // SAFETY: forwarded to caller.
            Ok(unsafe { (values as *const $T).add(index).read_unaligned() }.is_null())
        };
    }
    match ty.tag() {
        tag::CHAR => check!(Char),
        tag::INT | tag::SYMBOL | tag::DECIMAL32 => check!(i32),
        tag::LONG | tag::DATE | tag::TIMESTAMP | tag::DECIMAL64 => check!(i64),
        tag::FLOAT => check!(f32),
        tag::DOUBLE => check!(f64),
        tag::GEOBYTE => check!(GeoByte),
        tag::GEOSHORT => check!(GeoShort),
        tag::GEOINT => check!(GeoInt),
        tag::GEOLONG => check!(GeoLong),
        tag::IPV4 => check!(Ipv4),
        tag::DECIMAL8 => check!(i8),
        tag::DECIMAL16 => check!(i16),
        tag::UUID => check!(Uuid),
        tag::DECIMAL128 => check!(Decimal128),
        tag::LONG256 => check!(Long256),
        tag::DECIMAL256 => check!(Decimal256),
        tag::STRING | tag::VARCHAR => check!(View),
        _ => Err(KernelError::invalid(format!(
            "unsupported COUNT prefix type {ty}"
        ))),
    }
}

/// Whether `rows` qualifies for building prefix arrays for `plan`.
#[inline]
pub(crate) fn has_prefixes(plan: &PrefixPlan, rows: &Positions, is_always_empty: bool) -> bool {
    !is_always_empty
        && !plan.is_empty()
        && rows.most_rows >= PREFIX_MIN
        && !rows.times.is_empty()
        && rows.times.len() <= u32::MAX as usize
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::allocator::TestAllocatorState;
    use crate::kernel::agg::types::Char;
    use crate::kernel::expr::input::{layout, ColumnDesc};
    use crate::kernel::expr::view::Utf8;
    use crate::kernel::join::KeyColumn;
    use crate::kernel::progress::Progress;
    use crate::kernel::row_store::RowBatch;
    use crate::kernel::time::positions::Column;
    use crate::kernel::time::reach::Reach;
    use crate::kernel::time::right::{RightParts, RightSpec};
    use crate::kernel::time::side::{Side, SideDriver};
    use crate::kernel::time::window::blocks::BLOCK;
    use crate::kernel::time::window::driver::WindowDriver;
    use crate::kernel::time::window::frames::{FrameParts, Prevailing};
    use crate::kernel::time::window::prevailing::PrevailingParts;
    use crate::kernel::time::window::{Source, WindowCall, WindowSpec};
    use crate::kernel::tokens::Tokens;
    use std::sync::Arc;

    fn fixed_desc<T>(ty: SqlType, slice: &[T]) -> ColumnDesc {
        ColumnDesc {
            ty: ty.code(),
            layout: layout::FIXED,
            data: slice.as_ptr() as u64,
            data_size: std::mem::size_of_val(slice) as u64,
            identity_step: 1,
            ..ColumnDesc::default()
        }
    }

    fn build_side(
        right_spec: &Arc<RightSpec, QdbAllocator>,
        window_spec: &Arc<WindowSpec, QdbAllocator>,
        cols: &[ColumnDesc],
        rows: usize,
        allocator: &QdbAllocator,
    ) -> Side {
        let side = Side::new(right_spec, Some(window_spec), rows as u64, 1, allocator).unwrap();
        let mut sd = SideDriver::new(right_spec, Some(window_spec), 0, allocator).unwrap();
        let lasting = vec![0u8; cols.len()];
        // SAFETY: `cols` outlives `push` and `next_round`.
        unsafe {
            sd.right
                .push(&side.right, cols, rows, Tokens::From(0), &lasting)
                .unwrap();
        }
        side.right.finish(&mut sd.right).unwrap();
        let symbols = vec![0u64; cols.len()];
        loop {
            // SAFETY: no SYMBOL dictionaries referenced.
            let tasks = unsafe { side.next_round(&symbols) }.unwrap();
            if tasks == 0 {
                break;
            }
            for task in 0..tasks {
                side.merge(&mut sd, task).unwrap();
            }
        }
        side
    }

    fn run_driver(
        spec: &Arc<WindowSpec, QdbAllocator>,
        side: &Side,
        left_cols: &[ColumnDesc],
        left_rows: usize,
        allocator: &QdbAllocator,
    ) -> RowBatch {
        let mut driver = WindowDriver::new(Arc::clone(spec), allocator).unwrap();
        let mut out = RowBatch::new(allocator);
        // SAFETY: `side` and `left_cols` outlive the batch.
        unsafe {
            driver.begin(side, left_cols, left_rows).unwrap();
            loop {
                match driver.next(Some(side), &mut out).unwrap() {
                    Progress::NotDone => {}
                    Progress::HasOutput => break,
                    other => panic!("unexpected progress: {other:?}"),
                }
            }
        }
        out
    }

    #[test]
    fn prefix_plan_deduplicates_and_excludes_floats_and_decimals() {
        let tas = TestAllocatorState::new();
        let alloc = tas.allocator();
        let mut plan = PrefixPlan::new(&alloc);

        // CountAll needs no prefix array entries.
        assert_eq!(
            plan.register(Function::CountStar, &[], &[], SqlType::LONG)
                .unwrap(),
            Some(PrefixKind::CountAll)
        );
        assert_eq!(
            plan.register(Function::Count, &[0], &[SqlType::BOOLEAN], SqlType::LONG)
                .unwrap(),
            Some(PrefixKind::CountAll)
        );
        assert_eq!(
            plan.register(Function::Count, &[1], &[SqlType::BYTE], SqlType::LONG)
                .unwrap(),
            Some(PrefixKind::CountAll)
        );
        assert_eq!(
            plan.register(Function::Count, &[2], &[SqlType::SHORT], SqlType::LONG)
                .unwrap(),
            Some(PrefixKind::CountAll)
        );
        assert!(plan.is_empty());

        // COUNT(l) + SUM(l) + AVG(l) on the same LONG column deduplicate to ONE Sum128CountLong entry.
        let c = plan
            .register(Function::Count, &[3], &[SqlType::LONG], SqlType::LONG)
            .unwrap()
            .unwrap();
        let s = plan
            .register(Function::Sum, &[3], &[SqlType::LONG], SqlType::LONG)
            .unwrap()
            .unwrap();
        let a = plan
            .register(Function::Avg, &[3], &[SqlType::LONG], SqlType::DOUBLE)
            .unwrap()
            .unwrap();
        assert_eq!(plan.entries().len(), 1);
        assert_eq!(plan.entries()[0], EntrySpec::Sum128CountLong { col: 3 });
        assert!(matches!(c, PrefixKind::CountNonNull { entry: 0, .. }));
        assert!(matches!(s, PrefixKind::SumLong { entry: 0, .. }));
        assert!(matches!(a, PrefixKind::AvgLong { entry: 0, .. }));

        // FLOAT, DOUBLE, and DECIMAL sums/averages MUST NOT use prefix subtraction.
        assert_eq!(
            plan.register(Function::Sum, &[4], &[SqlType::FLOAT], SqlType::FLOAT)
                .unwrap(),
            None
        );
        assert_eq!(
            plan.register(Function::Sum, &[5], &[SqlType::DOUBLE], SqlType::DOUBLE)
                .unwrap(),
            None
        );
        assert_eq!(
            plan.register(Function::Avg, &[5], &[SqlType::DOUBLE], SqlType::DOUBLE)
                .unwrap(),
            None
        );
        let dec = SqlType::decimal(18, 2);
        assert_eq!(
            plan.register(Function::Sum, &[6], &[dec], dec).unwrap(),
            None
        );
        assert_eq!(
            plan.register(Function::Avg, &[6], &[dec], dec).unwrap(),
            None
        );
        // COUNT(DOUBLE) and COUNT(DECIMAL) DO qualify (integer non-null count).
        assert!(plan
            .register(Function::Count, &[5], &[SqlType::DOUBLE], SqlType::LONG)
            .unwrap()
            .is_some());
        assert!(plan
            .register(Function::Count, &[6], &[dec], SqlType::LONG)
            .unwrap()
            .is_some());
    }

    #[test]
    fn prefix_eval_matches_oracle_across_integer_edge_cases_and_prevailing() {
        let tas = TestAllocatorState::new();
        let alloc = tas.allocator();

        // Columns:
        // 0: BOOLEAN, 1: SHORT, 2: INT, 3: LONG, 4: DOUBLE, 5: FLOAT, 6: CHAR,
        // 7: IPV4, 8: UUID, 9: LONG256, 10: DECIMAL8, 11: DECIMAL128, 12: DECIMAL256,
        // 13: VARCHAR
        let right_bool: Vec<u8> = vec![0, 1, 1, 0, 1, 0, 1, 1];
        let right_short: Vec<i16> = vec![i16::MIN, i16::MAX, -1, 0, 1, 100, -100, 42];
        let right_int: Vec<i32> = vec![
            i32::MIN,
            i32::MIN + 1,
            i32::MAX,
            i32::MIN,
            0,
            -5,
            5,
            i32::MIN,
        ];
        // Include wrapping overflow and exact cancellation [i64::MAX, -i64::MAX, 1] and wrap-to-MIN!
        // Window [0..3] = [LONG_NULL, i64::MAX, 1] -> sum wraps to i64::MIN!
        // Window [3..6] = [i64::MAX, -i64::MAX, 1] -> exact avg = 1.0 / 3.0 (no cancellation!).
        // Window [6..8] = [LONG_NULL, LONG_NULL] -> all-NULL -> sum = LONG_NULL, avg = NaN.
        let right_long: Vec<i64> = vec![
            LONG_NULL,
            i64::MAX,
            1,
            i64::MAX,
            -i64::MAX,
            1,
            LONG_NULL,
            LONG_NULL,
        ];
        let right_double: Vec<f64> = vec![
            f64::NAN,
            f64::INFINITY,
            f64::NEG_INFINITY,
            -0.0,
            0.0,
            1.5,
            -2.5,
            f64::NAN,
        ];
        let right_float: Vec<f32> = vec![
            f32::NAN,
            f32::INFINITY,
            f32::NEG_INFINITY,
            -0.0,
            1.0,
            f32::NAN,
            2.0,
            3.0,
        ];
        let right_char: Vec<Char> = vec![
            Char(0),
            Char(b'a' as u16),
            Char(0),
            Char(b'z' as u16),
            Char(1),
            Char(0),
            Char(b'x' as u16),
            Char(0),
        ];
        let right_ipv4: Vec<Ipv4> = vec![
            Ipv4(0),
            Ipv4(1),
            Ipv4(u32::MAX),
            Ipv4(0),
            Ipv4(42),
            Ipv4(0),
            Ipv4(7),
            Ipv4(0),
        ];
        let right_uuid: Vec<Uuid> = vec![
            Uuid::NULL,
            Uuid([1, 2]),
            Uuid([0, 0]),
            Uuid::NULL,
            Uuid([u64::MAX, u64::MAX]),
            Uuid::NULL,
            Uuid([3, 4]),
            Uuid::NULL,
        ];
        let right_l256: Vec<Long256> = vec![
            Long256::NULL,
            Long256([1, 0, 0, 0]),
            Long256::NULL,
            Long256([0, 0, 0, 0]),
            Long256([1, 2, 3, 4]),
            Long256::NULL,
            Long256::NULL,
            Long256([9, 8, 7, 6]),
        ];
        let right_d8: Vec<i8> = vec![i8::MIN, 0, 1, i8::MIN, -1, 127, i8::MIN, 5];
        let right_d128: Vec<Decimal128> = vec![
            Decimal128::NULL,
            Decimal128([0, 10]),
            Decimal128::NULL,
            Decimal128([0, 0]),
            Decimal128([1, 2]),
            Decimal128::NULL,
            Decimal128::NULL,
            Decimal128([0, 99]),
        ];
        let right_d256: Vec<Decimal256> = vec![
            Decimal256::NULL,
            Decimal256([0, 0, 0, 1]),
            Decimal256::NULL,
            Decimal256([0, 0, 0, 0]),
            Decimal256::NULL,
            Decimal256([0, 0, 0, 5]),
            Decimal256::NULL,
            Decimal256::NULL,
        ];
        let empty_str = b"";
        let hi_str = b"hello";
        let long_str = b"a_longer_utf8_string_value";
        let right_vc: Vec<View> = vec![
            View::NULL,
            View::text::<Utf8>(empty_str, true).unwrap(),
            View::text::<Utf8>(hi_str, true).unwrap(),
            View::NULL,
            View::text::<Utf8>(long_str, true).unwrap(),
            View::NULL,
            View::text::<Utf8>(empty_str, true).unwrap(),
            View::NULL,
        ];

        let times: Vec<i64> = (0..8).map(|i| i * 10).collect();
        let cols = [
            Column { values: right_bool.as_ptr().cast(), symbols: 0 },
            Column { values: right_short.as_ptr().cast(), symbols: 0 },
            Column { values: right_int.as_ptr().cast(), symbols: 0 },
            Column { values: right_long.as_ptr().cast(), symbols: 0 },
            Column { values: right_double.as_ptr().cast(), symbols: 0 },
            Column { values: right_float.as_ptr().cast(), symbols: 0 },
            Column { values: right_char.as_ptr().cast(), symbols: 0 },
            Column { values: right_ipv4.as_ptr().cast(), symbols: 0 },
            Column { values: right_uuid.as_ptr().cast(), symbols: 0 },
            Column { values: right_l256.as_ptr().cast(), symbols: 0 },
            Column { values: right_d8.as_ptr().cast(), symbols: 0 },
            Column { values: right_d128.as_ptr().cast(), symbols: 0 },
            Column { values: right_d256.as_ptr().cast(), symbols: 0 },
            Column { values: right_vc.as_ptr().cast(), symbols: 0 },
        ];
        let pos = Positions {
            times: &times,
            columns: &cols,
            failed: &[],
            most_rows: 8,
        };

        let mut plan = PrefixPlan::new(&alloc);
        let k_count_star = plan
            .register(Function::CountStar, &[], &[], SqlType::LONG)
            .unwrap()
            .unwrap();
        let k_avg_bool = plan
            .register(Function::Avg, &[0], &[SqlType::BOOLEAN], SqlType::DOUBLE)
            .unwrap()
            .unwrap();
        let k_sum_short = plan
            .register(Function::Sum, &[1], &[SqlType::SHORT], SqlType::LONG)
            .unwrap()
            .unwrap();
        let k_avg_short = plan
            .register(Function::Avg, &[1], &[SqlType::SHORT], SqlType::DOUBLE)
            .unwrap()
            .unwrap();
        let k_cnt_int = plan
            .register(Function::Count, &[2], &[SqlType::INT], SqlType::LONG)
            .unwrap()
            .unwrap();
        let k_sum_int = plan
            .register(Function::Sum, &[2], &[SqlType::INT], SqlType::LONG)
            .unwrap()
            .unwrap();
        let k_avg_int = plan
            .register(Function::Avg, &[2], &[SqlType::INT], SqlType::DOUBLE)
            .unwrap()
            .unwrap();
        let k_cnt_long = plan
            .register(Function::Count, &[3], &[SqlType::LONG], SqlType::LONG)
            .unwrap()
            .unwrap();
        let k_sum_long = plan
            .register(Function::Sum, &[3], &[SqlType::LONG], SqlType::LONG)
            .unwrap()
            .unwrap();
        let k_avg_long = plan
            .register(Function::Avg, &[3], &[SqlType::LONG], SqlType::DOUBLE)
            .unwrap()
            .unwrap();
        let k_cnt_double = plan
            .register(Function::Count, &[4], &[SqlType::DOUBLE], SqlType::LONG)
            .unwrap()
            .unwrap();
        let k_cnt_float = plan
            .register(Function::Count, &[5], &[SqlType::FLOAT], SqlType::LONG)
            .unwrap()
            .unwrap();
        let k_cnt_char = plan
            .register(Function::Count, &[6], &[SqlType::CHAR], SqlType::LONG)
            .unwrap()
            .unwrap();
        let k_cnt_ipv4 = plan
            .register(Function::Count, &[7], &[SqlType::IPV4], SqlType::LONG)
            .unwrap()
            .unwrap();
        let k_cnt_uuid = plan
            .register(Function::Count, &[8], &[SqlType::UUID], SqlType::LONG)
            .unwrap()
            .unwrap();
        let k_cnt_l256 = plan
            .register(Function::Count, &[9], &[SqlType::LONG256], SqlType::LONG)
            .unwrap()
            .unwrap();
        let k_cnt_d8 = plan
            .register(
                Function::Count,
                &[10],
                &[SqlType::decimal(2, 0)],
                SqlType::LONG,
            )
            .unwrap()
            .unwrap();
        let k_cnt_d128 = plan
            .register(
                Function::Count,
                &[11],
                &[SqlType::decimal(30, 0)],
                SqlType::LONG,
            )
            .unwrap()
            .unwrap();
        let k_cnt_d256 = plan
            .register(
                Function::Count,
                &[12],
                &[SqlType::decimal(76, 0)],
                SqlType::LONG,
            )
            .unwrap()
            .unwrap();
        let k_cnt_vc = plan
            .register(Function::Count, &[13], &[SqlType::VARCHAR], SqlType::LONG)
            .unwrap()
            .unwrap();

        let mut prefixes = Prefixes::new(&plan, &alloc).unwrap();
        prefixes.reset(8).unwrap();
        for i in 0..prefixes.entry_count() {
            // SAFETY: exclusive build of entry `i`.
            unsafe { prefixes.build_entry(i, &pos).unwrap() };
        }

        let windows = [0..0, 0..3, 3..6, 6..8, 0..8];
        let mut out_i64 = OwnedVector::new(size_of::<i64>(), alloc.clone());
        let mut out_f64 = OwnedVector::new(size_of::<f64>(), alloc.clone());

        // Check COUNT(*)
        prefixes
            .eval(k_count_star, &windows, None, 5, &mut out_i64)
            .unwrap();
        assert_eq!(out_i64.dense::<i64>(5).unwrap(), &[0, 3, 3, 2, 8]);

        // Check SUM(LONG): [0..3] wraps to i64::MIN; [6..8] all-NULL -> LONG_NULL.
        prefixes
            .eval(k_sum_long, &windows, None, 5, &mut out_i64)
            .unwrap();
        let expected_all_long = i64::MAX
            .wrapping_add(1)
            .wrapping_add(i64::MAX)
            .wrapping_add(-i64::MAX)
            .wrapping_add(1);
        assert_eq!(
            out_i64.dense::<i64>(5).unwrap(),
            &[LONG_NULL, i64::MIN, 1, LONG_NULL, expected_all_long]
        );

        // Check AVG(LONG): [3..6] = [i64::MAX, -i64::MAX, 1] -> exact 1.0 / 3.0!
        prefixes
            .eval(k_avg_long, &windows, None, 5, &mut out_f64)
            .unwrap();
        let avg_l = out_f64.dense::<f64>(5).unwrap();
        assert!(avg_l[0].is_nan());
        assert_eq!(avg_l[1], ((i64::MAX as i128 + 1) as f64) / 2.0);
        assert_eq!(avg_l[2], 1.0 / 3.0);
        assert!(avg_l[3].is_nan());
        assert_eq!(avg_l[4], ((i64::MAX as i128 + 2) as f64) / 5.0);

        // Check COUNT(LONG)
        prefixes
            .eval(k_cnt_long, &windows, None, 5, &mut out_i64)
            .unwrap();
        assert_eq!(out_i64.dense::<i64>(5).unwrap(), &[0, 2, 3, 0, 5]);

        // Check INT count/sum/avg
        prefixes
            .eval(k_cnt_int, &windows, None, 5, &mut out_i64)
            .unwrap();
        assert_eq!(out_i64.dense::<i64>(5).unwrap(), &[0, 2, 2, 1, 5]);
        prefixes
            .eval(k_sum_int, &windows, None, 5, &mut out_i64)
            .unwrap();
        assert_eq!(out_i64.dense::<i64>(5).unwrap(), &[LONG_NULL, 0, -5, 5, 0]);
        prefixes
            .eval(k_avg_int, &windows, None, 5, &mut out_f64)
            .unwrap();
        assert!(out_f64.dense::<f64>(5).unwrap()[0].is_nan());
        assert_eq!(out_f64.dense::<f64>(5).unwrap()[1], 0.0);
        assert_eq!(out_f64.dense::<f64>(5).unwrap()[2], -2.5);
        assert_eq!(out_f64.dense::<f64>(5).unwrap()[3], 5.0);

        // Check SHORT sum/avg and BOOL avg
        prefixes
            .eval(k_sum_short, &windows, None, 5, &mut out_i64)
            .unwrap();
        assert_eq!(
            out_i64.dense::<i64>(5).unwrap(),
            &[LONG_NULL, -2, 101, -58, 41]
        );
        prefixes
            .eval(k_avg_short, &windows, None, 5, &mut out_f64)
            .unwrap();
        assert!(out_f64.dense::<f64>(5).unwrap()[0].is_nan());
        assert_eq!(out_f64.dense::<f64>(5).unwrap()[1], -2.0 / 3.0);
        prefixes
            .eval(k_avg_bool, &windows, None, 5, &mut out_f64)
            .unwrap();
        assert!(out_f64.dense::<f64>(5).unwrap()[0].is_nan());
        assert_eq!(out_f64.dense::<f64>(5).unwrap()[1], 2.0 / 3.0);
        assert_eq!(out_f64.dense::<f64>(5).unwrap()[4], 5.0 / 8.0);

        // Check nullable counts on all remaining types over full [0..8] window.
        let full = std::slice::from_ref(&(0..8));
        for (kind, expected) in [
            (k_cnt_double, 4i64), // excludes NaN, +Inf, -Inf; keeps -0.0, 0.0, 1.5, -2.5
            (k_cnt_float, 4i64),  // excludes NaN, +Inf, -Inf; keeps -0.0, 1.0, 2.0, 3.0
            (k_cnt_char, 4i64),
            (k_cnt_ipv4, 4i64),
            (k_cnt_uuid, 4i64),
            (k_cnt_l256, 4i64),
            (k_cnt_d8, 5i64),
            (k_cnt_d128, 4i64),
            (k_cnt_d256, 3i64),
            (k_cnt_vc, 4i64), // empty strings count as non-null!
        ] {
            prefixes.eval(kind, full, None, 1, &mut out_i64).unwrap();
            assert_eq!(
                out_i64.dense::<i64>(1).unwrap()[0],
                expected,
                "mismatch for {kind:?}"
            );
        }

        // Verify wrap-to-i64::MIN + INCLUDE PREVAILING (+1) through full WindowDriver (Prevailing::InLeft):
        // Window rows have [i64::MAX, 1] -> window sum wraps to i64::MIN; adding prevailing +1 must
        // yield i64::MIN + 1 (NOT 0 + 1 = 1!).
        let right_spec = Arc::try_new_in(
            RightSpec::new(
                RightParts {
                    keys: &[],
                    columns: 2,
                    time: (0, SqlType::TIMESTAMP_MICRO),
                    output: &[],
                    dense: &[(1, SqlType::LONG)],
                },
                &alloc,
            )
            .unwrap(),
            alloc.clone(),
        )
        .unwrap();
        let calls = [
            WindowCall {
                function: Function::Sum,
                args: &[0],
                condition: None,
                result: SqlType::LONG,
                params: &[],
                position: 10,
            },
            WindowCall {
                function: Function::Avg,
                args: &[0],
                condition: None,
                result: SqlType::DOUBLE,
                params: &[],
                position: 20,
            },
            WindowCall {
                function: Function::Count,
                args: &[0],
                condition: None,
                result: SqlType::LONG,
                params: &[],
                position: 30,
            },
            WindowCall {
                function: Function::CountStar,
                args: &[],
                condition: None,
                result: SqlType::LONG,
                params: &[],
                position: 40,
            },
        ];
        let spec = Arc::try_new_in(
            WindowSpec::new(
                Source::Collected(Arc::clone(&right_spec)),
                FrameParts {
                    time: (0, SqlType::TIMESTAMP_MICRO),
                    before: Reach::Constant(100),
                    after: Reach::Constant(0),
                    prevailing: Prevailing::InLeft,
                },
                Some(PrevailingParts { time: 2, values: &[1] }),
                None,
                &calls,
                &alloc,
            )
            .unwrap(),
            alloc.clone(),
        )
        .unwrap();
        let r_ts: Vec<i64> = vec![10, 20, 30, 40, 50, 60];
        let r_v: Vec<i64> = vec![i64::MAX, 1, LONG_NULL, LONG_NULL, 10, 20];
        let r_cols = [
            fixed_desc(SqlType::TIMESTAMP_MICRO, &r_ts),
            fixed_desc(SqlType::LONG, &r_v),
        ];
        let side = build_side(&right_spec, &spec, &r_cols, r_ts.len(), &alloc);
        assert!(side.blocks().unwrap().unwrap().prefixes().is_some());
        assert!(!side.blocks().unwrap().unwrap().has_tree());

        // Row 0: ts=25 -> window [10,20] = [i64::MAX, 1] (wraps to i64::MIN), prev = +1 -> i64::MIN + 1!
        // Row 1: ts=5 -> empty window, prev = 77 -> sum=77, avg=77.0, count=1, count*=1.
        // Row 2: ts=5 -> empty window, prev = LONG_NULL -> sum=LONG_NULL, avg=NaN, count=0, count*=1.
        // Row 3: ts=5 -> empty window, prev_time=LONG_NULL -> sum=LONG_NULL, avg=NaN, count=0, count*=0.
        let l_ts: [i64; 4] = [25, 5, 5, 5];
        let l_prev: [i64; 4] = [1, 77, LONG_NULL, 999];
        let l_prev_ts: [i64; 4] = [1, 1, 1, LONG_NULL];
        let l_cols = [
            fixed_desc(SqlType::TIMESTAMP_MICRO, &l_ts),
            fixed_desc(SqlType::LONG, &l_prev),
            fixed_desc(SqlType::TIMESTAMP_MICRO, &l_prev_ts),
        ];
        let out = run_driver(&spec, &side, &l_cols, 4, &alloc);
        // SAFETY: output columns are dense fixed buffers of length 4.
        let (sums, avgs, cnts, stars) = unsafe {
            (
                std::slice::from_raw_parts(out.columns()[3].data as *const i64, 4),
                std::slice::from_raw_parts(out.columns()[4].data as *const f64, 4),
                std::slice::from_raw_parts(out.columns()[5].data as *const i64, 4),
                std::slice::from_raw_parts(out.columns()[6].data as *const i64, 4),
            )
        };
        assert_eq!(sums, &[i64::MIN + 1, 77, LONG_NULL, LONG_NULL]);
        assert_eq!(avgs[0], ((i64::MAX as i128 + 2) as f64) / 3.0);
        assert_eq!(avgs[1], 77.0);
        assert!(avgs[2].is_nan());
        assert!(avgs[3].is_nan());
        assert_eq!(cnts, &[3, 1, 0, 0]);
        assert_eq!(stars, &[3, 1, 1, 0]);
    }

    #[test]
    fn short_key_blocks_skip_and_always_empty_frame() {
        let tas = TestAllocatorState::new();
        let alloc = tas.allocator();

        let right_spec = Arc::try_new_in(
            RightSpec::new(
                RightParts {
                    keys: &[KeyColumn {
                        ty: SqlType::INT,
                        build: 0,
                        probe: 0,
                        is_null_equal: true,
                    }],
                    columns: 4,
                    time: (1, SqlType::TIMESTAMP_MICRO),
                    output: &[],
                    dense: &[(2, SqlType::DOUBLE), (3, SqlType::LONG)],
                },
                &alloc,
            )
            .unwrap(),
            alloc.clone(),
        )
        .unwrap();

        let sum_double_call = [WindowCall {
            function: Function::Sum,
            args: &[0],
            condition: None,
            result: SqlType::DOUBLE,
            params: &[],
            position: 10,
        }];
        let sum_long_call = [WindowCall {
            function: Function::Sum,
            args: &[1],
            condition: None,
            result: SqlType::LONG,
            params: &[],
            position: 10,
        }];

        let spec_double = Arc::try_new_in(
            WindowSpec::new(
                Source::Collected(Arc::clone(&right_spec)),
                FrameParts {
                    time: (1, SqlType::TIMESTAMP_MICRO),
                    before: Reach::Constant(1_000_000),
                    after: Reach::Constant(0),
                    prevailing: Prevailing::Nowhere,
                },
                None,
                None,
                &sum_double_call,
                &alloc,
            )
            .unwrap(),
            alloc.clone(),
        )
        .unwrap();

        let spec_long_only = Arc::try_new_in(
            WindowSpec::new(
                Source::Collected(Arc::clone(&right_spec)),
                FrameParts {
                    time: (1, SqlType::TIMESTAMP_MICRO),
                    before: Reach::Constant(1_000_000),
                    after: Reach::Constant(0),
                    prevailing: Prevailing::Nowhere,
                },
                None,
                None,
                &sum_long_call,
                &alloc,
            )
            .unwrap(),
            alloc.clone(),
        )
        .unwrap();

        // Always-empty constant frame: `RANGE BETWEEN 10 FOLLOWING AND 5 FOLLOWING` (before=-10, after=5).
        let spec_always_empty = Arc::try_new_in(
            WindowSpec::new(
                Source::Collected(Arc::clone(&right_spec)),
                FrameParts {
                    time: (1, SqlType::TIMESTAMP_MICRO),
                    before: Reach::Constant(-10),
                    after: Reach::Constant(5),
                    prevailing: Prevailing::Nowhere,
                },
                None,
                None,
                &[sum_double_call[0], sum_long_call[0]],
                &alloc,
            )
            .unwrap(),
            alloc.clone(),
        )
        .unwrap();

        // Case 1: 10 keys each with `2 * BLOCK - 1` rows -> total rows >> 2*BLOCK, yet `most_rows < 2*BLOCK`
        // so `Blocks` tree MUST be skipped even for `SUM(DOUBLE)`.
        let per_short = 2 * BLOCK - 1;
        let mut keys = Vec::new();
        let mut ts = Vec::new();
        let mut ds = Vec::new();
        let mut ls = Vec::new();
        for k in 0..10i32 {
            for j in 0..per_short {
                keys.push(k);
                ts.push((j as i64 + 1) * 10);
                ds.push((k as f64) * 100.0 + j as f64);
                ls.push(k as i64 * 100 + j as i64);
            }
        }
        let r_cols = [
            fixed_desc(SqlType::INT, &keys),
            fixed_desc(SqlType::TIMESTAMP_MICRO, &ts),
            fixed_desc(SqlType::DOUBLE, &ds),
            fixed_desc(SqlType::LONG, &ls),
        ];
        let side_short = build_side(&right_spec, &spec_double, &r_cols, ts.len(), &alloc);
        let blocks_short = side_short.blocks().unwrap().unwrap();
        assert!(
            !blocks_short.has_tree(),
            "short keys (most_rows = {per_short} < 2*BLOCK) must skip Blocks tree"
        );
        // Verify exact query results on skipped Blocks.
        let l_keys = [0i32, 5, 9];
        let l_ts = [(per_short as i64) * 10; 3];
        let l_cols = [
            fixed_desc(SqlType::INT, &l_keys),
            fixed_desc(SqlType::TIMESTAMP_MICRO, &l_ts),
        ];
        let out = run_driver(&spec_double, &side_short, &l_cols, 3, &alloc);
        let got = unsafe { std::slice::from_raw_parts(out.columns()[2].data as *const f64, 3) };
        for (idx, &k) in l_keys.iter().enumerate() {
            let expected: f64 = (0..per_short).map(|j| k as f64 * 100.0 + j as f64).sum();
            assert!((got[idx] - expected).abs() < 1e-9);
        }

        // Case 2: One key with exactly `2 * BLOCK` rows + one short key with 3 rows.
        // - `spec_double`: builds Blocks tree (`has_tree() == true`).
        // - `spec_long_only`: `block_size() == 0` -> skips Blocks tree, builds Prefixes!
        // - `spec_always_empty`: skips BOTH Blocks tree AND Prefixes!
        keys.clear();
        ts.clear();
        ds.clear();
        ls.clear();
        for j in 0..3usize {
            keys.push(0);
            ts.push((j as i64 + 1) * 10);
            ds.push(j as f64 + 1.0);
            ls.push(j as i64 + 1);
        }
        for j in 0..(2 * BLOCK) {
            keys.push(1);
            ts.push((j as i64 + 1) * 10);
            ds.push(j as f64 + 1.0);
            ls.push(j as i64 + 1);
        }
        let r_cols = [
            fixed_desc(SqlType::INT, &keys),
            fixed_desc(SqlType::TIMESTAMP_MICRO, &ts),
            fixed_desc(SqlType::DOUBLE, &ds),
            fixed_desc(SqlType::LONG, &ls),
        ];
        let side_exact_double = build_side(&right_spec, &spec_double, &r_cols, ts.len(), &alloc);
        assert!(side_exact_double.blocks().unwrap().unwrap().has_tree());

        let side_exact_long = build_side(&right_spec, &spec_long_only, &r_cols, ts.len(), &alloc);
        assert!(!side_exact_long.blocks().unwrap().unwrap().has_tree());
        assert!(side_exact_long
            .blocks()
            .unwrap()
            .unwrap()
            .prefixes()
            .is_some());

        let side_empty_frame =
            build_side(&right_spec, &spec_always_empty, &r_cols, ts.len(), &alloc);
        assert!(!side_empty_frame.blocks().unwrap().unwrap().has_tree());
        assert!(side_empty_frame
            .blocks()
            .unwrap()
            .unwrap()
            .prefixes()
            .is_none());

        // Verify mixed short + long key outputs on both `spec_double` and `spec_long_only`.
        let l_keys = [0i32, 1];
        let l_ts = [(2 * BLOCK as i64) * 10; 2];
        let l_cols = [
            fixed_desc(SqlType::INT, &l_keys),
            fixed_desc(SqlType::TIMESTAMP_MICRO, &l_ts),
        ];
        let out_d = run_driver(&spec_double, &side_exact_double, &l_cols, 2, &alloc);
        let got_d = unsafe { std::slice::from_raw_parts(out_d.columns()[2].data as *const f64, 2) };
        let expected_long_sum = ((2 * BLOCK) * (2 * BLOCK + 1) / 2) as i64;
        assert_eq!(got_d[0], 6.0);
        assert_eq!(got_d[1], expected_long_sum as f64);

        let out_l = run_driver(&spec_long_only, &side_exact_long, &l_cols, 2, &alloc);
        let got_l = unsafe { std::slice::from_raw_parts(out_l.columns()[2].data as *const i64, 2) };
        assert_eq!(got_l, &[6, expected_long_sum]);
    }

    #[test]
    fn mixed_prefix_and_blocks_parallel_drivers_and_oom_zero_leaks() {
        let tas = TestAllocatorState::new();
        let alloc = tas.allocator();

        let right_spec = Arc::try_new_in(
            RightSpec::new(
                RightParts {
                    keys: &[],
                    columns: 3,
                    time: (0, SqlType::TIMESTAMP_MICRO),
                    output: &[],
                    dense: &[(1, SqlType::LONG), (2, SqlType::DOUBLE)],
                },
                &alloc,
            )
            .unwrap(),
            alloc.clone(),
        )
        .unwrap();

        let calls = [
            WindowCall {
                function: Function::CountStar,
                args: &[],
                condition: None,
                result: SqlType::LONG,
                params: &[],
                position: 10,
            },
            WindowCall {
                function: Function::Sum,
                args: &[0],
                condition: None,
                result: SqlType::LONG,
                params: &[],
                position: 20,
            },
            WindowCall {
                function: Function::Avg,
                args: &[0],
                condition: None,
                result: SqlType::DOUBLE,
                params: &[],
                position: 30,
            },
            WindowCall {
                function: Function::Sum,
                args: &[1],
                condition: None,
                result: SqlType::DOUBLE,
                params: &[],
                position: 40,
            },
        ];
        let spec = Arc::try_new_in(
            WindowSpec::new(
                Source::Collected(Arc::clone(&right_spec)),
                FrameParts {
                    time: (0, SqlType::TIMESTAMP_MICRO),
                    before: Reach::Constant(500),
                    after: Reach::Constant(100),
                    prevailing: Prevailing::Nowhere,
                },
                None,
                None,
                &calls,
                &alloc,
            )
            .unwrap(),
            alloc.clone(),
        )
        .unwrap();

        const N: usize = 256;
        let r_ts: Vec<i64> = (1..=N as i64).map(|i| i * 10).collect();
        let r_l: Vec<i64> = (1..=N as i64)
            .map(|i| if i % 7 == 0 { LONG_NULL } else { i * 3 })
            .collect();
        let r_d: Vec<f64> = (1..=N as i64)
            .map(|i| if i % 5 == 0 { f64::NAN } else { i as f64 * 0.5 })
            .collect();
        let r_cols = [
            fixed_desc(SqlType::TIMESTAMP_MICRO, &r_ts),
            fixed_desc(SqlType::LONG, &r_l),
            fixed_desc(SqlType::DOUBLE, &r_d),
        ];
        let side = build_side(&right_spec, &spec, &r_cols, N, &alloc);
        let b = side.blocks().unwrap().unwrap();
        assert!(
            b.has_tree(),
            "mixed query must build Blocks for SUM(DOUBLE)"
        );
        assert!(
            b.prefixes().is_some(),
            "mixed query must build Prefixes for LONG"
        );

        // Drive 4 parallel threads reading the shared `Side` lock-free.
        std::thread::scope(|s| {
            for tid in 0..4usize {
                let spec = Arc::clone(&spec);
                let side = &side;
                let r_ts = &r_ts;
                let r_l = &r_l;
                let r_d = &r_d;
                let alloc = alloc.clone();
                s.spawn(move || {
                    let l_ts: Vec<i64> =
                        (0..64).map(|i| ((tid * 64 + i + 1) as i64) * 10).collect();
                    let l_cols = [fixed_desc(SqlType::TIMESTAMP_MICRO, &l_ts)];
                    let out = run_driver(&spec, side, &l_cols, l_ts.len(), &alloc);
                    let stars = unsafe {
                        std::slice::from_raw_parts(out.columns()[1].data as *const i64, 64)
                    };
                    let lsums = unsafe {
                        std::slice::from_raw_parts(out.columns()[2].data as *const i64, 64)
                    };
                    let lavgs = unsafe {
                        std::slice::from_raw_parts(out.columns()[3].data as *const f64, 64)
                    };
                    let dsums = unsafe {
                        std::slice::from_raw_parts(out.columns()[4].data as *const f64, 64)
                    };
                    for (idx, &t) in l_ts.iter().enumerate() {
                        let lo = r_ts.partition_point(|&x| x < t - 500);
                        let hi = r_ts.partition_point(|&x| x <= t + 100);
                        assert_eq!(stars[idx], (hi - lo) as i64);
                        let (mut lsum, mut lcnt) = (0i128, 0i64);
                        for &v in &r_l[lo..hi] {
                            if v != LONG_NULL {
                                lsum += v as i128;
                                lcnt += 1;
                            }
                        }
                        assert_eq!(lsums[idx], if lcnt > 0 { lsum as i64 } else { LONG_NULL });
                        if lcnt > 0 {
                            assert_eq!(lavgs[idx], lsum as f64 / lcnt as f64);
                        } else {
                            assert!(lavgs[idx].is_nan());
                        }
                        let mut dsum = 0.0;
                        let mut dcnt = 0;
                        for &v in &r_d[lo..hi] {
                            if !v.is_nan() {
                                dsum += v;
                                dcnt += 1;
                            }
                        }
                        if dcnt > 0 {
                            assert!((dsums[idx] - dsum).abs() < 1e-9);
                        } else {
                            assert!(dsums[idx].is_nan());
                        }
                    }
                });
            }
        });

        // OOM breach test on `Prefixes::reset`: must fail cleanly with zero leaks.
        drop(side);
        drop(spec);
        drop(right_spec);
        let oom_tas = TestAllocatorState::new().with_memory_tracker();
        let oom_alloc = oom_tas.allocator();
        let mut plan = PrefixPlan::new(&oom_alloc);
        plan.register(Function::Avg, &[0], &[SqlType::LONG], SqlType::DOUBLE)
            .unwrap();
        let mut prefixes = Prefixes::new(&plan, &oom_alloc).unwrap();
        oom_tas.set_tracker_limit(1024);
        assert!(prefixes.reset(100_000).is_err());
        drop(prefixes);
        drop(plan);
        assert_eq!(oom_tas.rss_mem_used(), 0);
        assert_eq!(oom_tas.tracker_used(), 0);
    }

    #[test]
    fn prevailing_in_side_always_empty_and_cell_errors_with_prefixes() {
        use crate::kernel::expr::errors::CellError;
        use crate::kernel::fixtures::cell_error;

        let tas = TestAllocatorState::new();
        let alloc = tas.allocator();

        let right_spec = Arc::try_new_in(
            RightSpec::new(
                RightParts {
                    keys: &[],
                    columns: 2,
                    time: (0, SqlType::TIMESTAMP_MICRO),
                    output: &[],
                    dense: &[(1, SqlType::LONG)],
                },
                &alloc,
            )
            .unwrap(),
            alloc.clone(),
        )
        .unwrap();

        let calls = [
            WindowCall {
                function: Function::CountStar,
                args: &[],
                condition: None,
                result: SqlType::LONG,
                params: &[],
                position: 10,
            },
            WindowCall {
                function: Function::Count,
                args: &[0],
                condition: None,
                result: SqlType::LONG,
                params: &[],
                position: 20,
            },
            WindowCall {
                function: Function::Sum,
                args: &[0],
                condition: None,
                result: SqlType::LONG,
                params: &[],
                position: 30,
            },
            WindowCall {
                function: Function::Avg,
                args: &[0],
                condition: None,
                result: SqlType::DOUBLE,
                params: &[],
                position: 40,
            },
        ];

        // 1. Prevailing::InSide with Prefixes: open boundary picks preceding row, closed boundary does not.
        let spec_in_side = Arc::try_new_in(
            WindowSpec::new(
                Source::Collected(Arc::clone(&right_spec)),
                FrameParts {
                    time: (0, SqlType::TIMESTAMP_MICRO),
                    before: Reach::Constant(25),
                    after: Reach::Constant(0),
                    prevailing: Prevailing::InSide,
                },
                None,
                None,
                &calls,
                &alloc,
            )
            .unwrap(),
            alloc.clone(),
        )
        .unwrap();
        let r_ts: [i64; 6] = [10, 20, 40, 60, 80, 100];
        let r_v: [i64; 6] = [5, 10, LONG_NULL, 30, 40, 50];
        let r_cols = [
            fixed_desc(SqlType::TIMESTAMP_MICRO, &r_ts),
            fixed_desc(SqlType::LONG, &r_v),
        ];
        let side = build_side(&right_spec, &spec_in_side, &r_cols, r_ts.len(), &alloc);
        assert!(side.blocks().unwrap().unwrap().prefixes().is_some());

        // Row 0 (ts=5): empty, no prevailing -> 0, 0, NULL, NaN
        // Row 1 (ts=35): [10..=35], exact row at 10 -> closed -> [10, 20] -> count*=2, cnt=2, sum=15, avg=7.5
        // Row 2 (ts=50): [25..=50], open (first row is 40 > 25) -> prevailing at 20 (10) + row at 40 (NULL) -> count*=2, cnt=1, sum=10, avg=10.0
        // Row 3 (ts=90): [65..=90], open -> prevailing at 60 (30) + row at 80 (40) -> count*=2, cnt=2, sum=70, avg=35.0
        let l_ts: [i64; 4] = [5, 35, 50, 90];
        let l_cols = [fixed_desc(SqlType::TIMESTAMP_MICRO, &l_ts)];
        let out = run_driver(&spec_in_side, &side, &l_cols, 4, &alloc);
        let stars = unsafe { std::slice::from_raw_parts(out.columns()[1].data as *const i64, 4) };
        let cnts = unsafe { std::slice::from_raw_parts(out.columns()[2].data as *const i64, 4) };
        let sums = unsafe { std::slice::from_raw_parts(out.columns()[3].data as *const i64, 4) };
        let avgs = unsafe { std::slice::from_raw_parts(out.columns()[4].data as *const f64, 4) };
        assert_eq!(stars, &[0, 2, 2, 2]);
        assert_eq!(cnts, &[0, 2, 1, 2]);
        assert_eq!(sums, &[LONG_NULL, 15, 10, 70]);
        assert!(avgs[0].is_nan());
        assert_eq!(avgs[1], 7.5);
        assert_eq!(avgs[2], 10.0);
        assert_eq!(avgs[3], 35.0);

        // 2. Prevailing::InSide + is_always_empty() (before=-10, after=5 -> before+after=-5 < 0):
        //    Skips both Blocks and Prefixes; inverted constant bounds produce NULL_TIME frames,
        //    so every row has an empty window (no prevailing row is attached).
        let spec_empty_in_side = Arc::try_new_in(
            WindowSpec::new(
                Source::Collected(Arc::clone(&right_spec)),
                FrameParts {
                    time: (0, SqlType::TIMESTAMP_MICRO),
                    before: Reach::Constant(-10),
                    after: Reach::Constant(5),
                    prevailing: Prevailing::InSide,
                },
                None,
                None,
                &calls,
                &alloc,
            )
            .unwrap(),
            alloc.clone(),
        )
        .unwrap();
        let side_empty = build_side(
            &right_spec,
            &spec_empty_in_side,
            &r_cols,
            r_ts.len(),
            &alloc,
        );
        assert!(!side_empty.blocks().unwrap().unwrap().has_tree());
        assert!(side_empty.blocks().unwrap().unwrap().prefixes().is_none());
        let l_ts2: [i64; 3] = [5, 10, 15];
        let l_cols2 = [fixed_desc(SqlType::TIMESTAMP_MICRO, &l_ts2)];
        let out2 = run_driver(&spec_empty_in_side, &side_empty, &l_cols2, 3, &alloc);
        let stars2 = unsafe { std::slice::from_raw_parts(out2.columns()[1].data as *const i64, 3) };
        let sums2 = unsafe { std::slice::from_raw_parts(out2.columns()[3].data as *const i64, 3) };
        assert_eq!(stars2, &[0, 0, 0]);
        assert_eq!(sums2, &[LONG_NULL, LONG_NULL, LONG_NULL]);

        // 3. Right-side CellErrors with Prefixes:
        //    Failed cell at pos 0 (outside rows 0..2 windows) does NOT corrupt prefix subtraction;
        //    failed cell at pos 4 (inside row 2's window) emits rows 0..2 and then fails!
        let err_data = 123u64;
        let errs = [
            CellError {
                row: 0,
                data: &raw const err_data as u64,
                data_size: 8,
                ..cell_error(77)
            },
            CellError {
                row: 4,
                data: &raw const err_data as u64,
                data_size: 8,
                ..cell_error(88)
            },
        ];
        let mut r_v_err = fixed_desc(SqlType::LONG, &r_v);
        r_v_err.errors = errs.as_ptr() as u64;
        r_v_err.error_count = errs.len() as u64;
        let r_cols_err = [fixed_desc(SqlType::TIMESTAMP_MICRO, &r_ts), r_v_err];
        let spec_no_prev = Arc::try_new_in(
            WindowSpec::new(
                Source::Collected(Arc::clone(&right_spec)),
                FrameParts {
                    time: (0, SqlType::TIMESTAMP_MICRO),
                    before: Reach::Constant(10),
                    after: Reach::Constant(0),
                    prevailing: Prevailing::Nowhere,
                },
                None,
                None,
                &calls,
                &alloc,
            )
            .unwrap(),
            alloc.clone(),
        )
        .unwrap();
        let side_err = build_side(&right_spec, &spec_no_prev, &r_cols_err, r_ts.len(), &alloc);
        assert!(side_err.blocks().unwrap().unwrap().prefixes().is_some());

        // Row 0 (ts=25): window [15..=25] -> pos 1 (val 10) -> valid!
        // Row 1 (ts=65): window [55..=65] -> pos 3 (val 30) -> valid!
        // Row 2 (ts=85): window [75..=85] -> pos 4 (FAILED!) -> truncates before row 2!
        let l_ts3: [i64; 3] = [25, 65, 85];
        let l_cols3 = [fixed_desc(SqlType::TIMESTAMP_MICRO, &l_ts3)];
        let mut drv = WindowDriver::new(Arc::clone(&spec_no_prev), &alloc).unwrap();
        let mut out3 = RowBatch::new(&alloc);
        unsafe {
            drv.begin(&side_err, &l_cols3, 3).unwrap();
            loop {
                match drv.next(Some(&side_err), &mut out3).unwrap() {
                    Progress::NotDone => {}
                    Progress::HasOutput => break,
                    other => panic!("unexpected progress: {other:?}"),
                }
            }
            assert_eq!(out3.rows(), 2);
            let sums3 = std::slice::from_raw_parts(out3.columns()[3].data as *const i64, 2);
            assert_eq!(sums3, &[10, 30]);
            assert_eq!(
                drv.next(Some(&side_err), &mut out3).unwrap(),
                Progress::Failed
            );
        }
    }

    #[test]
    fn prefix_simd_build_and_eval_match_scalar_oracle_across_tiers() {
        use crate::kernel::simd::Isa;

        for tier in Isa::ALL.iter().filter_map(|&isa| Tier::new(isa).ok()) {
            for len in [0usize, 1, 7, 8, 9, 15, 16, 17, 63, 64, 67] {
                // 1. SumCountInt
                let ints: Vec<i32> = (0..len)
                    .map(|i| match i % 5 {
                        0 => i32::MIN,
                        1 => i32::MIN + 1,
                        2 => i32::MAX,
                        3 => -((i as i32) * 13),
                        _ => (i as i32) * 7,
                    })
                    .collect();
                let mut c_int = vec![0u32; len + 1];
                let mut s_int = vec![0i64; len + 1];
                dispatch(
                    tier,
                    BuildSumCountInt { vals: &ints, counts: &mut c_int, sums: &mut s_int },
                );
                let (mut ec, mut es) = (0u32, 0i64);
                assert_eq!((c_int[0], s_int[0]), (0, 0));
                for (i, &v) in ints.iter().enumerate() {
                    if v != i32::MIN {
                        ec += 1;
                        es = es.wrapping_add(v as i64);
                    }
                    assert_eq!(
                        (c_int[i + 1], s_int[i + 1]),
                        (ec, es),
                        "int len={len} i={i}"
                    );
                }

                // 2. SumCountLong (including wrapping i64::MAX + i64::MAX and LONG_NULL)
                let longs: Vec<i64> = (0..len)
                    .map(|i| match i % 5 {
                        0 => LONG_NULL,
                        1 => i64::MAX,
                        2 => i64::MIN + 1,
                        3 => -((i as i64) * 1_000_003),
                        _ => (i as i64) * 999_983,
                    })
                    .collect();
                let mut c_long = vec![0u32; len + 1];
                let mut s_long = vec![0i64; len + 1];
                dispatch(
                    tier,
                    BuildSumCountLong {
                        vals: &longs,
                        counts: &mut c_long,
                        sums: &mut s_long,
                    },
                );
                let (mut ec, mut es) = (0u32, 0i64);
                for (i, &v) in longs.iter().enumerate() {
                    if v != LONG_NULL {
                        ec += 1;
                        es = es.wrapping_add(v);
                    }
                    assert_eq!(
                        (c_long[i + 1], s_long[i + 1]),
                        (ec, es),
                        "long len={len} i={i}"
                    );
                }

                // 3. SumShort & AvgBool
                let shorts: Vec<i16> = (0..len)
                    .map(|i| {
                        if i.is_multiple_of(3) {
                            i16::MIN
                        } else {
                            (i as i16).wrapping_mul(17)
                        }
                    })
                    .collect();
                let mut s_short = vec![0i64; len + 1];
                dispatch(tier, BuildSumShort { vals: &shorts, out: &mut s_short });
                let mut es = 0i64;
                for (i, &v) in shorts.iter().enumerate() {
                    es = es.wrapping_add(v as i64);
                    assert_eq!(s_short[i + 1], es, "short len={len} i={i}");
                }

                let bools: Vec<u8> = (0..len).map(|i| (i % 3 == 1) as u8).collect();
                let mut s_bool = vec![0i64; len + 1];
                dispatch(tier, BuildAvgBool { vals: &bools, out: &mut s_bool });
                let mut eb = 0i64;
                for (i, &b) in bools.iter().enumerate() {
                    eb += (b == 1) as i64;
                    assert_eq!(s_bool[i + 1], eb, "bool len={len} i={i}");
                }

                // 4. fill_count_prefix for FLOAT & DOUBLE (verifies +/-Inf and NaN are NULL!)
                let floats: Vec<f32> = (0..len)
                    .map(|i| match i % 6 {
                        0 => f32::NAN,
                        1 => f32::INFINITY,
                        2 => f32::NEG_INFINITY,
                        3 => -0.0,
                        4 => f32::MIN_POSITIVE,
                        _ => i as f32,
                    })
                    .collect();
                let mut c_f32 = vec![0u32; len + 1];
                unsafe {
                    fill_count_prefix(
                        tier,
                        SqlType::FLOAT,
                        floats.as_ptr() as *const u8,
                        len,
                        &mut c_f32,
                    )
                    .unwrap();
                }
                let mut ef = 0u32;
                for (i, &v) in floats.iter().enumerate() {
                    ef += v.is_finite() as u32;
                    assert_eq!(c_f32[i + 1], ef, "f32 len={len} i={i}");
                }

                let doubles: Vec<f64> = (0..len)
                    .map(|i| match i % 6 {
                        0 => f64::NAN,
                        1 => f64::INFINITY,
                        2 => f64::NEG_INFINITY,
                        3 => -0.0,
                        4 => f64::MIN_POSITIVE,
                        _ => -(i as f64),
                    })
                    .collect();
                let mut c_f64 = vec![0u32; len + 1];
                unsafe {
                    fill_count_prefix(
                        tier,
                        SqlType::DOUBLE,
                        doubles.as_ptr() as *const u8,
                        len,
                        &mut c_f64,
                    )
                    .unwrap();
                }
                let mut ed = 0u32;
                for (i, &v) in doubles.iter().enumerate() {
                    ed += v.is_finite() as u32;
                    assert_eq!(c_f64[i + 1], ed, "f64 len={len} i={i}");
                }

                // 5. fill_count_prefix for CHAR, IPV4, GEOBYTE, DECIMAL8
                let chars: Vec<u16> = (0..len)
                    .map(|i| {
                        if i.is_multiple_of(4) {
                            0
                        } else {
                            65 + i as u16
                        }
                    })
                    .collect();
                let mut c_char = vec![0u32; len + 1];
                unsafe {
                    fill_count_prefix(
                        tier,
                        SqlType::CHAR,
                        chars.as_ptr() as *const u8,
                        len,
                        &mut c_char,
                    )
                    .unwrap();
                }
                let mut ec = 0u32;
                for (i, &v) in chars.iter().enumerate() {
                    ec += (v != 0) as u32;
                    assert_eq!(c_char[i + 1], ec);
                }

                let geos: Vec<i8> = (0..len)
                    .map(|i| if i.is_multiple_of(3) { -1 } else { i as i8 })
                    .collect();
                let mut c_geo = vec![0u32; len + 1];
                unsafe {
                    fill_count_prefix(
                        tier,
                        SqlType::geohash(5),
                        geos.as_ptr() as *const u8,
                        len,
                        &mut c_geo,
                    )
                    .unwrap();
                }
                let mut eg = 0u32;
                for (i, &v) in geos.iter().enumerate() {
                    eg += (v != -1) as u32;
                    assert_eq!(c_geo[i + 1], eg);
                }

                // 6. Eval tasks (CountAll, CountNonNull, SumShort, SumNullable, AvgDense, AvgInt)
                //    with empty, single-element, full, all-null, and extra tail rows (> windows.len()).
                let windows: Vec<Range<usize>> = (0..21)
                    .map(|k| match k % 5 {
                        0 => 0..0,
                        1 => usize::MAX..usize::MAX, // empty sentinel must never index arrays!
                        2 => 0..len,
                        3 if len >= 2 => (k % len)..((k % len) + 1).min(len),
                        _ => (len / 3)..len.min((len / 3) + 5),
                    })
                    .collect();
                let out_rows = windows.len() + 3;

                let mut got_all = vec![-1i64; out_rows];
                dispatch(tier, EvalCountAll { windows: &windows, dst: &mut got_all });
                for (r, &v) in got_all.iter().enumerate() {
                    let exp = windows.get(r).map_or(0, Range::len) as i64;
                    assert_eq!(v, exp, "EvalCountAll len={len} r={r}");
                }

                let mut got_nn = vec![-1i64; out_rows];
                dispatch(
                    tier,
                    EvalCountNonNull {
                        counts: &c_int,
                        windows: &windows,
                        dst: &mut got_nn,
                    },
                );
                for (r, &v) in got_nn.iter().enumerate() {
                    let exp = match windows.get(r) {
                        Some(w) if !w.is_empty() => (c_int[w.end] - c_int[w.start]) as i64,
                        _ => 0,
                    };
                    assert_eq!(v, exp, "EvalCountNonNull len={len} r={r}");
                }

                let mut got_ss = vec![0i64; out_rows];
                dispatch(
                    tier,
                    EvalSumShort {
                        sums: &s_short,
                        windows: &windows,
                        dst: &mut got_ss,
                    },
                );
                for (r, &v) in got_ss.iter().enumerate() {
                    let exp = match windows.get(r) {
                        Some(w) if !w.is_empty() => s_short[w.end].wrapping_sub(s_short[w.start]),
                        _ => LONG_NULL,
                    };
                    assert_eq!(v, exp, "EvalSumShort len={len} r={r}");
                }

                let mut got_si = vec![0i64; out_rows];
                dispatch(
                    tier,
                    EvalSumNullable {
                        counts: &c_int,
                        sums: &s_int,
                        windows: &windows,
                        dst: &mut got_si,
                    },
                );
                for (r, &v) in got_si.iter().enumerate() {
                    let exp = match windows.get(r) {
                        Some(w) if !w.is_empty() && c_int[w.end] > c_int[w.start] => {
                            s_int[w.end].wrapping_sub(s_int[w.start])
                        }
                        _ => LONG_NULL,
                    };
                    assert_eq!(v, exp, "EvalSumNullable len={len} r={r}");
                }

                let mut got_ad = vec![0.0f64; out_rows];
                dispatch(
                    tier,
                    EvalAvgDense {
                        sums: &s_short,
                        windows: &windows,
                        dst: &mut got_ad,
                    },
                );
                for (r, &v) in got_ad.iter().enumerate() {
                    let exp = match windows.get(r) {
                        Some(w) if !w.is_empty() => {
                            s_short[w.end].wrapping_sub(s_short[w.start]) as f64 / w.len() as f64
                        }
                        _ => f64::NAN,
                    };
                    assert_eq!(v.to_bits(), exp.to_bits(), "EvalAvgDense len={len} r={r}");
                }

                let mut got_ai = vec![0.0f64; out_rows];
                dispatch(
                    tier,
                    EvalAvgInt {
                        counts: &c_int,
                        sums: &s_int,
                        windows: &windows,
                        dst: &mut got_ai,
                    },
                );
                for (r, &v) in got_ai.iter().enumerate() {
                    let exp = match windows.get(r) {
                        Some(w) if !w.is_empty() && c_int[w.end] > c_int[w.start] => {
                            s_int[w.end].wrapping_sub(s_int[w.start]) as f64
                                / (c_int[w.end] - c_int[w.start]) as f64
                        }
                        _ => f64::NAN,
                    };
                    assert_eq!(v.to_bits(), exp.to_bits(), "EvalAvgInt len={len} r={r}");
                }
            }
        }
    }
}
