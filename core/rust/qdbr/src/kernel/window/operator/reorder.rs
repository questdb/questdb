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

//! Order exploitation when the input already delivers all or a prefix of an ORDER BY, either in
//! the requested direction or its reverse:
//!
//! - **Full reverse (`delivered_keys == -keys.len()`)**: marks exact sort-key tie runs in
//!   parallel and reverses run order within each partition while keeping tied rows in input order.
//! - **Prefix delivered (`0 < |delivered_keys| < keys.len()`)**: marks exact sort-key runs on the
//!   leading `n` keys (within each partition) and sorts only multi-row runs on the remaining suffix
//!   keys, using an in-cache fast path for single fixed-width suffix keys and parallel multi-worker
//!   `Sort` for giant runs.

use crate::allocator::{AcVec, QdbAllocator};
use crate::kernel::error::{KernelError, KernelResult};
use crate::kernel::expr::symbols::{Symbols, FLAG_UNIQUE};
use crate::kernel::expr::types::{tag, SqlType};
use crate::kernel::expr::vector::Value;
use crate::kernel::expr::view::View;
use crate::kernel::key_columns::is_same_value;
use crate::kernel::row_store::{FailedCells, RowBatch};
use crate::kernel::simd::{dispatch, Simd as IsaSimd, SimdTask, Tier};
use crate::kernel::sort::driver::Refs;
use crate::kernel::sort::encode::Input;
use crate::kernel::sort::keys::{flags, KeyDesc};
use crate::kernel::sort::{Output, Sort};
use crate::kernel::window::marks::{bits_of, Marks};
use crate::kernel::window::memory::{with_width, Cells, Order, Shared};
use crate::kernel::window::operator::order::{Sorting, Storage};
use crate::kernel::window::operator::spec::WindowSpec;
use crate::kernel::window::{pieces, task_positions, tasks_of, PIECE};
use alloc_checked::claim::Claim;
use std::ops::Range;
use std::simd::cmp::SimdPartialEq;
use std::simd::Simd;
use std::slice;
use std::sync::{Mutex, PoisonError};

/// Runs longer than this are deferred to a parallel multi-worker sort over the suffix keys.
pub(super) const LARGE_RUN: usize = 8_192;
/// Small runs sorted on the stack with stable insertion sort (zero heap/scratch traffic).
const STACK_SORT_LIMIT: usize = 16;

/// A single key compared by exact sort equality, matching [`crate::kernel::sort::encode`].
#[derive(Copy, Clone)]
pub(super) struct SortKey {
    cells: Cells,
    ty: SqlType,
    width: usize,
    symbols: Option<Symbols>,
}

// SAFETY: `Symbols` and `Cells` are read-only pointers valid for the execution.
unsafe impl Send for SortKey {}
unsafe impl Sync for SortKey {}
impl Claim for SortKey {}

impl SortKey {
    pub fn new(cells: Cells, ty: SqlType, width: usize, symbols: Option<Symbols>) -> Self {
        Self { cells, ty, width, symbols }
    }

    /// A bit for each of up to 64 `positions` (lowest bit = `positions.start`): 1 when the row's
    /// sort key differs from the row at `position - 1`.
    ///
    /// # Safety
    /// Every row in `positions.start - 1..positions.end` has a readable value (and text/dictionary).
    #[inline(always)]
    pub unsafe fn borders<S: IsaSimd>(
        &self,
        _simd: S,
        order: Order,
        positions: Range<usize>,
    ) -> u64 {
        let count = positions.len();
        if count == 0 {
            return 0;
        }
        // SAFETY: forwarded to the caller, in all calls.
        unsafe {
            if self.ty.is_variable() {
                return self.borders_as(
                    order,
                    positions,
                    #[inline(always)]
                    |a: View, b: View| is_same_value(a, b, self.ty),
                );
            }
            match (self.ty.tag(), self.symbols) {
                (tag::BOOLEAN, _) => self.borders_as(
                    order,
                    positions,
                    #[inline(always)]
                    |a: u8, b: u8| (a == 1) == (b == 1),
                ),
                (tag::FLOAT, _) => self.borders_as(order, positions, sort_same_f32),
                (tag::DOUBLE, _) => self.borders_as(order, positions, sort_same_f64),
                (tag::SYMBOL, Some(symbols)) => self.borders_as(
                    order,
                    positions,
                    #[inline(always)]
                    |a: i32, b: i32| sort_same_symbol(&symbols, a, b),
                ),
                (tag::SYMBOL, None) => 0,
                _ if self.width == 8 => {
                    if let Some(slice) = self
                        .cells
                        .slice::<u64>(order, positions.start - 1..positions.end)
                    {
                        return borders_u64_simd(slice);
                    }
                    let mut values = [0u64; 65];
                    let values = &mut values[..count + 1];
                    self.cells
                        .gather(order, positions.start - 1..positions.end, values);
                    borders_u64_simd(values)
                }
                _ if self.width == 4 => {
                    if let Some(slice) = self
                        .cells
                        .slice::<u32>(order, positions.start - 1..positions.end)
                    {
                        return borders_u32_simd(slice);
                    }
                    let mut values = [0u32; 65];
                    let values = &mut values[..count + 1];
                    self.cells
                        .gather(order, positions.start - 1..positions.end, values);
                    borders_u32_simd(values)
                }
                _ => with_width!(self.width, T => {
                    self.borders_as::<T>(order, positions, #[inline(always)] |a, b| a == b)
                }),
            }
        }
    }

    #[inline(always)]
    unsafe fn borders_as<T: Value>(
        &self,
        order: Order,
        positions: Range<usize>,
        is_same: impl Fn(T, T) -> bool,
    ) -> u64 {
        let mut values = [T::default(); 65];
        let values = &mut values[..positions.len() + 1];
        // SAFETY: forwarded to the caller.
        unsafe {
            self.cells
                .gather(order, positions.start - 1..positions.end, values)
        };
        bits_of(
            values
                .iter()
                .zip(&values[1..])
                .map(|(&a, &b)| !is_same(a, b)),
        )
    }
}

#[inline(always)]
fn borders_u64_simd(values: &[u64]) -> u64 {
    let count = values.len() - 1;
    let mut bits = 0u64;
    let mut i = 0;
    while i + 8 <= count {
        let prev = Simd::<u64, 8>::from_slice(&values[i..i + 8]);
        let curr = Simd::<u64, 8>::from_slice(&values[i + 1..i + 9]);
        bits |= prev.simd_ne(curr).to_bitmask() << i;
        i += 8;
    }
    while i < count {
        bits |= ((values[i] != values[i + 1]) as u64) << i;
        i += 1;
    }
    bits
}

#[inline(always)]
fn borders_u32_simd(values: &[u32]) -> u64 {
    let count = values.len() - 1;
    let mut bits = 0u64;
    let mut i = 0;
    while i + 8 <= count {
        let prev = Simd::<u32, 8>::from_slice(&values[i..i + 8]);
        let curr = Simd::<u32, 8>::from_slice(&values[i + 1..i + 9]);
        bits |= prev.simd_ne(curr).to_bitmask() << i;
        i += 8;
    }
    while i < count {
        bits |= ((values[i] != values[i + 1]) as u64) << i;
        i += 1;
    }
    bits
}

/// Exact float sort equality matching [`crate::kernel::sort::encode`]: all non-finite values
/// (`NaN`, `+Inf`, `-Inf`) encode to `0` (equal) and `-0.0` canonicalizes to `+0.0`.
#[inline(always)]
fn encode_f32(v: u32) -> u32 {
    const EXP: u32 = 0x7F80_0000;
    const SIGN: u32 = 1 << 31;
    let v = if v == SIGN { 0 } else { v };
    if v & EXP == EXP {
        0
    } else {
        v ^ (((v as i32) >> 31) as u32 | SIGN)
    }
}

#[inline(always)]
fn encode_f64(v: u64) -> u64 {
    const EXP: u64 = 0x7FF0_0000_0000_0000;
    const SIGN: u64 = 1 << 63;
    let v = if v == SIGN { 0 } else { v };
    if v & EXP == EXP {
        0
    } else {
        v ^ (((v as i64) >> 63) as u64 | SIGN)
    }
}

#[inline(always)]
fn sort_same_f32(a: u32, b: u32) -> bool {
    encode_f32(a) == encode_f32(b)
}

#[inline(always)]
fn sort_same_f64(a: u64, b: u64) -> bool {
    encode_f64(a) == encode_f64(b)
}

/// Exact ranked SYMBOL sort equality matching [`crate::kernel::sort::encode`].
///
/// # Safety
/// `symbols` points at a readable symbol dictionary.
#[inline(always)]
unsafe fn sort_same_symbol(symbols: &Symbols, a: i32, b: i32) -> bool {
    if a == b {
        return true;
    }
    let count = symbols.count();
    let mut a_null = a < 0 || a as u32 >= count;
    let mut b_null = b < 0 || b as u32 >= count;
    if !a_null && !b_null && symbols.desc().flags & FLAG_UNIQUE != 0 {
        return false;
    }
    // SAFETY: in-range keys are readable in `symbols`.
    let ta = if a_null {
        View::NULL
    } else {
        match unsafe { symbols.text(a) } {
            Ok(t) => t,
            Err(_) => return false,
        }
    };
    let tb = if b_null {
        View::NULL
    } else {
        match unsafe { symbols.text(b) } {
            Ok(t) => t,
            Err(_) => return false,
        }
    };
    a_null |= ta.is_null();
    b_null |= tb.is_null();
    if a_null || b_null {
        return a_null == b_null;
    }
    is_same_value(ta, tb, SqlType::STRING)
}

/// Marks exact sort-key borders for `keys` (OR'd with `partitions`) across `task`.
///
/// # Safety
/// `base_order` rows are readable for all `keys`, and no other task writes `task`'s words in
/// `borders`.
pub(super) unsafe fn mark_sort_borders(
    tier: Tier,
    base_order: Order,
    partitions: &Marks,
    keys: &[SortKey],
    borders: &Marks,
    task: usize,
) -> KernelResult<()> {
    struct Task<'a> {
        base_order: Order<'a>,
        partitions: &'a Marks,
        keys: &'a [SortKey],
        borders: &'a Marks,
        task: usize,
    }
    impl SimdTask for Task<'_> {
        type Output = KernelResult<()>;

        #[inline(always)]
        fn run<S: IsaSimd>(self, simd: S) -> KernelResult<()> {
            let Self { base_order, partitions, keys, borders, task } = self;
            // SAFETY: forwarded to the caller.
            unsafe {
                borders.mark(
                    task,
                    #[inline(always)]
                    |positions| {
                        let skipped = (positions.start == 0) as usize;
                        let rows = positions.start + skipped..positions.end;
                        let word = positions.start / 64;
                        let mut marks = partitions.word(word);
                        if rows.start < rows.end {
                            for key in keys {
                                marks |= key.borders(simd, base_order, rows.clone()) << skipped;
                            }
                        }
                        marks
                    },
                )
            }
        }
    }
    dispatch(tier, Task { base_order, partitions, keys, borders, task })
}

/// Marks exact peer boundaries in `peers` for a full-reversed order (`T213(a)`) directly from
/// `prefix_borders` without re-reading any key columns.
///
/// In partition `[p_start, p_end)`, position `dst` begins a reversed tie run iff
/// `dst == p_start` or `prefix_borders.is_marked(p_start + p_end - dst)`.
///
/// # Safety
/// `prefix_borders` and `partitions` are linked, and no other task writes `task`'s words in `peers`.
pub(super) unsafe fn mark_reversed_peers(
    partitions: &Marks,
    prefix_borders: &Marks,
    peers: &Marks,
    task: usize,
) -> KernelResult<()> {
    let len = partitions.len();
    // Fast path: if every position is unique, every row is its own peer.
    if prefix_borders.count_before(len) == len {
        // SAFETY: forwarded to the caller.
        return unsafe { peers.mark(task, |_| u64::MAX) };
    }
    let mut cached_p_start = usize::MAX;
    let mut cached_p_end = 0usize;
    // SAFETY: forwarded to the caller.
    unsafe {
        peers.mark(task, |positions| {
            let mut bits = partitions.word(positions.start / 64);
            for (bit, dst) in positions.enumerate() {
                if dst < cached_p_start || dst >= cached_p_end {
                    cached_p_start = partitions.last_before(dst + 1);
                    cached_p_end = partitions.next(dst + 1).min(len);
                }
                if dst > cached_p_start {
                    let mirror = cached_p_start + cached_p_end - dst;
                    if prefix_borders.is_marked(mirror) {
                        bits |= 1u64 << bit;
                    }
                }
            }
            bits
        })
    }
}

/// Output buffer for a computed permutation (narrow `u32` for unpartitioned <= 4B rows, else `u64`).
pub(super) enum PermOut {
    Narrow(Shared<u32>, usize),
    Wide(Shared<u64>, usize),
}

impl PermOut {
    pub fn new(is_narrow: bool, len: usize, allocator: &QdbAllocator) -> KernelResult<Self> {
        if is_narrow {
            Ok(Self::Narrow(Shared::new(len, allocator)?, len))
        } else {
            Ok(Self::Wide(Shared::new(len, allocator)?, len))
        }
    }

    #[inline(always)]
    unsafe fn put(&self, at: usize, row: usize) {
        // SAFETY: caller ensures `at` is uniquely owned and in bounds.
        match self {
            Self::Narrow(buf, _) => unsafe { buf.put(at, row as u32) },
            Self::Wide(buf, _) => unsafe { buf.put(at, row as u64) },
        }
    }

    /// Writes `dst_start..dst_start + src.len()` from `base_order[src]` in forward order.
    #[inline(always)]
    unsafe fn write_forward(
        &self,
        base_order: Order,
        dst_start: usize,
        src: Range<usize>,
    ) -> KernelResult<()> {
        let len = src.len();
        match (self, base_order) {
            (Self::Narrow(buf, _), Order::Same(_)) => {
                // SAFETY: caller ensures disjoint `dst_start..dst_start + len`.
                let dst = unsafe { buf.write(dst_start..dst_start + len) }?;
                let base = src.start as u32;
                for (i, slot) in dst.iter_mut().enumerate() {
                    *slot = base + i as u32;
                }
            }
            (Self::Wide(buf, _), Order::Same(_)) => {
                let dst = unsafe { buf.write(dst_start..dst_start + len) }?;
                let base = src.start as u64;
                for (i, slot) in dst.iter_mut().enumerate() {
                    *slot = base + i as u64;
                }
            }
            (Self::Wide(buf, _), Order::Wide(rows)) => {
                let dst = unsafe { buf.write(dst_start..dst_start + len) }?;
                dst.copy_from_slice(&rows[src]);
            }
            _ => {
                for (i, pos) in src.enumerate() {
                    unsafe { self.put(dst_start + i, base_order.row(pos)) };
                }
            }
        }
        Ok(())
    }

    /// Writes `dst_start..dst_start + src.len()` with `base_order[src]` in strictly reverse order
    /// (used when every element in `src` is a singleton run, no ties).
    #[inline(always)]
    unsafe fn write_reversed(
        &self,
        base_order: Order,
        dst_start: usize,
        src: Range<usize>,
    ) -> KernelResult<()> {
        let len = src.len();
        match (self, base_order) {
            (Self::Narrow(buf, _), Order::Same(_)) => {
                // SAFETY: caller ensures disjoint `dst_start..dst_start + len`.
                let dst = unsafe { buf.write(dst_start..dst_start + len) }?;
                let last = (src.end - 1) as u32;
                for (i, slot) in dst.iter_mut().enumerate() {
                    *slot = last - i as u32;
                }
            }
            (Self::Wide(buf, _), Order::Same(_)) => {
                let dst = unsafe { buf.write(dst_start..dst_start + len) }?;
                let last = (src.end - 1) as u64;
                for (i, slot) in dst.iter_mut().enumerate() {
                    *slot = last - i as u64;
                }
            }
            (Self::Wide(buf, _), Order::Wide(rows)) => {
                let dst = unsafe { buf.write(dst_start..dst_start + len) }?;
                let src_slice = &rows[src];
                for (slot, &val) in dst.iter_mut().zip(src_slice.iter().rev()) {
                    *slot = val;
                }
            }
            _ => {
                for (i, pos) in src.rev().enumerate() {
                    unsafe { self.put(dst_start + i, base_order.row(pos)) };
                }
            }
        }
        Ok(())
    }
}

/// Reverses tie runs within each partition for `task` (`T213(a)` and all-unique reversed `T213(b)`).
///
/// Every position `i` in `task_positions(task, len)` belongs to a run `[a, b)` inside partition
/// `[p_start, p_end)` and maps bijectively to `dst(i) = p_start + (p_end - b) + (i - a)`.
/// Because `dst` is a bijection, parallel tasks never write overlapping destinations even when a
/// single tie run spans multiple tasks.
///
/// # Safety
/// `partitions` and `prefix_borders` are linked, and no other task handles `task`.
pub(super) unsafe fn reverse_runs_task(
    base_order: Order,
    partitions: &Marks,
    prefix_borders: &Marks,
    out: &PermOut,
    task: usize,
) -> KernelResult<()> {
    let len = base_order.len();
    let positions = task_positions(task, len);
    if positions.start >= positions.end {
        return Ok(());
    }
    let mut pos = positions.start;
    let mut p_start = partitions.last_before(pos + 1);
    let mut p_end = partitions.next(pos + 1).min(len);

    // Handle a run that started before `positions.start`
    if !prefix_borders.is_marked(pos) {
        let a = prefix_borders.last_before(pos + 1);
        let b = prefix_borders.next(pos + 1).min(p_end);
        let seg_end = b.min(positions.end);
        let dst = p_start + (p_end - b) + (pos - a);
        // SAFETY: `dst..dst + (seg_end - pos)` is bijective and uniquely owned by this task.
        unsafe { out.write_forward(base_order, dst, pos..seg_end) }?;
        pos = seg_end;
    }

    while pos < positions.end {
        if pos >= p_end {
            p_start = pos;
            p_end = partitions.next(pos + 1).min(len);
        }
        // Fast block path: word-aligned 64-row block completely inside one partition with all
        // unique keys (and the element after the block is also a run start or partition end).
        let block_end = (pos + 64).min(p_end).min(positions.end);
        if pos.is_multiple_of(64)
            && block_end - pos == 64
            && prefix_borders.word(pos / 64) == u64::MAX
            && (block_end == p_end || prefix_borders.is_marked(block_end))
        {
            let dst = p_start + (p_end - block_end);
            // SAFETY: every row in `pos..block_end` is a singleton run inside `[p_start, p_end)`.
            unsafe { out.write_reversed(base_order, dst, pos..block_end) }?;
            pos = block_end;
            continue;
        }
        let a = pos;
        let b = prefix_borders.next(a + 1).min(p_end);
        let seg_end = b.min(positions.end);
        let dst = p_start + (p_end - b);
        // SAFETY: `dst..dst + (seg_end - a)` is uniquely owned by this task.
        unsafe { out.write_forward(base_order, dst, a..seg_end) }?;
        pos = seg_end;
    }
    Ok(())
}

/// Fast single-key suffix encoder matching [`crate::kernel::sort::encode`] bit-for-bit.
#[derive(Copy, Clone)]
pub(super) struct FastSuffix {
    field: usize,
    kind: FastKeyKind,
    is_desc: bool,
}

#[derive(Copy, Clone)]
enum FastKeyKind {
    Bool,
    Signed1,
    Signed2,
    Signed4,
    Signed8,
    Unsigned2,
    Unsigned4,
    Float,
    Double,
}

impl FastSuffix {
    /// Returns a `FastSuffix` if `suffix_keys` is a single fixed-width key without custom NULL
    /// placement or symbol ranking.
    pub fn try_new(spec: &WindowSpec, suffix_keys: &[KeyDesc]) -> KernelResult<Option<Self>> {
        let [key] = suffix_keys else {
            return Ok(None);
        };
        if key.flags & (flags::HAS_NULL_ORDER | flags::IS_RANKED) != 0 {
            return Ok(None);
        }
        let field = spec.field_of_kept(key.column as usize)?;
        let ty = spec.layout.field(field)?.ty;
        let kind = match ty.tag() {
            tag::BOOLEAN => FastKeyKind::Bool,
            tag::BYTE | tag::GEOBYTE | tag::DECIMAL8 => FastKeyKind::Signed1,
            tag::SHORT | tag::GEOSHORT | tag::DECIMAL16 => FastKeyKind::Signed2,
            tag::CHAR => FastKeyKind::Unsigned2,
            tag::INT | tag::GEOINT | tag::DECIMAL32 => FastKeyKind::Signed4,
            tag::IPV4 => FastKeyKind::Unsigned4,
            tag::LONG | tag::DATE | tag::TIMESTAMP | tag::GEOLONG | tag::DECIMAL64 => {
                FastKeyKind::Signed8
            }
            tag::FLOAT => FastKeyKind::Float,
            tag::DOUBLE => FastKeyKind::Double,
            _ => return Ok(None),
        };
        Ok(Some(Self {
            field,
            kind,
            is_desc: key.flags & flags::DESC != 0,
        }))
    }

    #[inline(always)]
    unsafe fn encode_one(&self, cells: Cells, row: usize) -> u64 {
        // SAFETY: caller guarantees `row` has a readable value of the key's type.
        let raw = unsafe {
            match self.kind {
                FastKeyKind::Bool => (cells.read::<u8>(row) == 1) as u64,
                FastKeyKind::Signed1 => (cells.read::<u8>(row) as u64) ^ 0x80,
                FastKeyKind::Signed2 => (cells.read::<u16>(row) as u64) ^ 0x8000,
                FastKeyKind::Signed4 => (cells.read::<u32>(row) as u64) ^ 0x8000_0000,
                FastKeyKind::Signed8 => cells.read::<u64>(row) ^ (1u64 << 63),
                FastKeyKind::Unsigned2 => cells.read::<u16>(row) as u64,
                FastKeyKind::Unsigned4 => cells.read::<u32>(row) as u64,
                FastKeyKind::Float => encode_f32(cells.read::<u32>(row)) as u64,
                FastKeyKind::Double => encode_f64(cells.read::<u64>(row)),
            }
        };
        if self.is_desc {
            !raw
        } else {
            raw
        }
    }
}

#[derive(Copy, Clone, PartialEq, Eq, PartialOrd, Ord)]
struct KeyPos(u64, u32);

impl Claim for KeyPos {}

/// Reusable per-worker scratch for sorting suffix runs within a prefix-delivered order.
pub(super) struct PrefixScratch {
    pairs: AcVec<KeyPos>,
    sort: Option<Sort>,
    sort_order: usize,
}

impl PrefixScratch {
    pub fn new(allocator: &QdbAllocator) -> Self {
        Self {
            pairs: AcVec::new_in(allocator.clone()),
            sort: None,
            sort_order: usize::MAX,
        }
    }

    fn sort_for(&mut self, order: usize, suffix: &Sorting) -> KernelResult<&mut Sort> {
        if self.sort.is_none() || self.sort_order != order {
            let all = crate::kernel::sort::driver::Limit {
                rows: u64::MAX,
                is_first: true,
                is_presorted: false,
            };
            let allocator = self.pairs.allocator().clone();
            self.sort = Some(Sort::new(allocator, suffix.keys(), 1, all, 0)?);
            self.sort_order = order;
        }
        self.sort
            .as_mut()
            .ok_or_else(|| KernelError::invalid("missing suffix sort"))
    }
}

/// A giant run `src_start..src_end` whose destination in `PermOut` starts at `dst_start`.
#[derive(Copy, Clone)]
pub(super) struct LargeRun {
    pub src_start: usize,
    pub src_end: usize,
    pub dst_start: usize,
}

impl LargeRun {
    #[inline(always)]
    fn len(&self) -> usize {
        self.src_end - self.src_start
    }
}

impl Claim for LargeRun {}

/// Processes all prefix runs whose start `a` lies in `task_positions(task, len)` (`T213(b)`).
///
/// Singleton runs copy/reverse directly; runs `2..=LARGE_RUN` are sorted in-thread on the suffix
/// keys (using `FastSuffix` when possible, else a reusable 1-worker `Sort`); runs `> LARGE_RUN`
/// are appended to `large_runs` for parallel multi-worker sorting.
///
/// # Safety
/// `base_order`, `partitions`, and `prefix_borders` are valid and linked, and no other task owns
/// `task`.
#[allow(clippy::too_many_arguments)]
pub(super) unsafe fn reorder_prefix_task(
    spec: &WindowSpec,
    storage: Storage,
    order_index: usize,
    base_order: Order,
    partitions: &Marks,
    prefix_borders: &Marks,
    is_reverse: bool,
    fast_suffix: Option<FastSuffix>,
    suffix: &Sorting,
    out: &PermOut,
    large_runs: &Mutex<AcVec<LargeRun>>,
    scratch: &mut PrefixScratch,
    keys_batch: &mut RowBatch,
    task: usize,
) -> KernelResult<()> {
    let len = base_order.len();
    let positions = task_positions(task, len);
    if positions.start >= positions.end {
        return Ok(());
    }
    let fast_cells = match fast_suffix {
        Some(fast) => Some((fast, storage.cells(spec, fast.field)?)),
        None => None,
    };

    // Start at the first run start `>= positions.start`
    let mut pos = prefix_borders.next(positions.start);
    let mut p_start = usize::MAX;
    let mut p_end = 0usize;

    while pos < positions.end {
        if pos < p_start || pos >= p_end {
            p_start = partitions.last_before(pos + 1);
            p_end = partitions.next(pos + 1).min(len);
        }

        // Fast 64-row singleton block inside one partition
        let block_end = (pos + 64).min(p_end).min(positions.end);
        if pos.is_multiple_of(64)
            && block_end - pos == 64
            && prefix_borders.word(pos / 64) == u64::MAX
            && (block_end == p_end || prefix_borders.is_marked(block_end))
        {
            if is_reverse {
                let dst = p_start + (p_end - block_end);
                // SAFETY: disjoint singleton block inside `[p_start, p_end)`.
                unsafe { out.write_reversed(base_order, dst, pos..block_end) }?;
            } else {
                // SAFETY: disjoint singleton block.
                unsafe { out.write_forward(base_order, pos, pos..block_end) }?;
            }
            pos = block_end;
            continue;
        }

        let a = pos;
        let b = prefix_borders.next(a + 1).min(p_end);
        let run_len = b - a;
        let dst_start = if is_reverse { p_start + (p_end - b) } else { a };

        if run_len == 1 {
            // SAFETY: uniquely owned destination slot.
            unsafe { out.put(dst_start, base_order.row(a)) };
        } else if run_len > LARGE_RUN {
            let mut large = large_runs.lock().unwrap_or_else(PoisonError::into_inner);
            large.push(LargeRun { src_start: a, src_end: b, dst_start })?;
        } else if let Some((fast, cells)) = fast_cells {
            // SAFETY: `a..b` rows are readable for `cells`.
            unsafe {
                sort_run_fast(
                    fast,
                    cells,
                    base_order,
                    a..b,
                    dst_start,
                    out,
                    &mut scratch.pairs,
                )
            }?;
        } else {
            // SAFETY: `a..b` rows are readable for `suffix`.
            unsafe {
                sort_run_general(
                    spec,
                    storage,
                    order_index,
                    base_order,
                    a..b,
                    dst_start,
                    suffix,
                    out,
                    scratch,
                    keys_batch,
                )
            }?;
        }
        pos = b;
    }
    Ok(())
}

/// Sorts a small/medium run `src` on a single fixed-width suffix key and writes to `out`.
///
/// # Safety
/// Every row in `src` has a readable value in `cells`, and `dst_start..dst_start + src.len()` is
/// uniquely owned.
#[inline(always)]
unsafe fn sort_run_fast(
    fast: FastSuffix,
    cells: Cells,
    base_order: Order,
    src: Range<usize>,
    dst_start: usize,
    out: &PermOut,
    scratch: &mut AcVec<KeyPos>,
) -> KernelResult<()> {
    let run_len = src.len();
    if run_len <= STACK_SORT_LIMIT {
        let mut items = [KeyPos(0, 0); STACK_SORT_LIMIT];
        for (i, pos) in src.clone().enumerate() {
            // SAFETY: forwarded to the caller.
            let key = unsafe { fast.encode_one(cells, base_order.row(pos)) };
            items[i] = KeyPos(key, i as u32);
        }
        // Stable insertion sort: keeps equal keys in strictly ascending input order.
        let slice = &mut items[..run_len];
        for i in 1..run_len {
            let cur = slice[i];
            let mut j = i;
            while j > 0 && slice[j - 1].0 > cur.0 {
                slice[j] = slice[j - 1];
                j -= 1;
            }
            slice[j] = cur;
        }
        for (i, &KeyPos(_, local)) in slice.iter().enumerate() {
            // SAFETY: forwarded to the caller.
            unsafe { out.put(dst_start + i, base_order.row(src.start + local as usize)) };
        }
        return Ok(());
    }

    scratch.clear();
    scratch.reserve(run_len)?;
    for (i, pos) in src.clone().enumerate() {
        // SAFETY: forwarded to the caller.
        let key = unsafe { fast.encode_one(cells, base_order.row(pos)) };
        scratch.push(KeyPos(key, i as u32))?;
    }
    // Tuple `(key, local_pos)` makes unstable sort 100% stable with zero allocation.
    scratch.sort_unstable();
    for (i, &KeyPos(_, local)) in scratch.iter().enumerate() {
        // SAFETY: forwarded to the caller.
        unsafe { out.put(dst_start + i, base_order.row(src.start + local as usize)) };
    }
    Ok(())
}

/// Sorts a small/medium run `src` on arbitrary suffix keys using a reusable 1-worker `Sort`.
///
/// # Safety
/// Every row in `src` is readable for `suffix`, and `dst_start..dst_start + src.len()` is uniquely
/// owned.
#[allow(clippy::too_many_arguments)]
unsafe fn sort_run_general(
    spec: &WindowSpec,
    storage: Storage,
    order_index: usize,
    base_order: Order,
    src: Range<usize>,
    dst_start: usize,
    suffix: &Sorting,
    out: &PermOut,
    scratch: &mut PrefixScratch,
    keys_batch: &mut RowBatch,
) -> KernelResult<()> {
    let run_len = src.len();
    let sort = scratch.sort_for(order_index, suffix)?;
    sort.clear();
    let none = FailedCells::new(spec.allocator());
    // SAFETY: forwarded to the caller, in all calls.
    unsafe {
        push_suffix_slice(
            spec,
            storage,
            base_order,
            src.clone(),
            src.start,
            suffix,
            sort,
            0,
            keys_batch,
            &none,
        )?;
        let mut calls = sort.begin(suffix.keys(), 0..run_len, 1, Output::Ints)?;
        while calls > 0 {
            for at in 0..calls {
                sort.run(suffix.keys(), at)?;
            }
            calls = sort.next_round()?;
        }
        let refs = sort.finish()?;
        let sorted = slice::from_raw_parts(refs.cast::<u32>(), run_len);
        for (i, &local) in sorted.iter().enumerate() {
            out.put(dst_start + i, base_order.row(src.start + local as usize));
        }
    }
    Ok(())
}

/// Pushes a sub-range `slice` (within `run_start..`) into `sort` with local row refs
/// `(slice.start - run_start)..(slice.end - run_start)`.
///
/// # Safety
/// Every row in `slice` is readable, and no other thread uses `driver` in `sort`.
#[allow(clippy::too_many_arguments)]
unsafe fn push_suffix_slice(
    spec: &WindowSpec,
    storage: Storage,
    base_order: Order,
    slice: Range<usize>,
    run_start: usize,
    suffix: &Sorting,
    sort: &Sort,
    driver: usize,
    keys_batch: &mut RowBatch,
    none: &FailedCells,
) -> KernelResult<()> {
    let fields = suffix.fields();
    let types = suffix.types();
    let field_symbols = suffix.field_symbols();
    let key_symbols = suffix.key_symbols();
    for piece in pieces(slice) {
        keys_batch.clear();
        match storage {
            Storage::Rows => {
                let mut rows = [0u64; PIECE];
                let rows = &mut rows[..piece.len()];
                for (slot, pos) in rows.iter_mut().zip(piece.clone()) {
                    *slot = base_order.row(pos) as u64;
                }
                // SAFETY: forwarded to the caller.
                unsafe {
                    keys_batch.gather(&spec.layout, fields, rows, field_symbols, none, false)?;
                }
                keys_batch.end(piece.len(), None)?;
            }
            Storage::Columns(table) => {
                for ((&field, &ty), &sym) in fields.iter().zip(types.iter()).zip(key_symbols.iter())
                {
                    let column = field as usize - spec.first_field();
                    // SAFETY: forwarded to the caller.
                    unsafe {
                        table.read(column, piece.clone(), (ty, sym), (none, 0), keys_batch)?;
                    }
                }
                keys_batch.end(piece.len(), None)?;
            }
        }
        let input = Input {
            columns: keys_batch.columns(),
            batch_rows: piece.len(),
            from: 0,
            rows: piece.len(),
            ordinals: None,
            ids: None,
            id_base: 0,
        };
        let refs = Refs::Rows((piece.start - run_start) as u64);
        // SAFETY: forwarded to the caller.
        unsafe { sort.push(suffix.keys(), driver, &input, refs) }?;
    }
    Ok(())
}

/// Parallel multi-worker sort of a single giant prefix run (`> LARGE_RUN`).
pub(super) struct LargeRunSort {
    run: LargeRun,
    sort: Sort,
    phase: LargePhase,
    is_wide: bool,
    refs: *const u8,
}

#[derive(Copy, Clone, PartialEq, Eq)]
enum LargePhase {
    Push,
    Sort,
    Scatter,
    Done,
}

// SAFETY: `refs` points into `sort`, which stays alive for the lifetime of `LargeRunSort`.
unsafe impl Send for LargeRunSort {}
unsafe impl Sync for LargeRunSort {}

impl LargeRunSort {
    pub fn new(
        run: LargeRun,
        suffix: &Sorting,
        workers: usize,
        allocator: &QdbAllocator,
    ) -> KernelResult<Self> {
        let all = crate::kernel::sort::driver::Limit {
            rows: u64::MAX,
            is_first: true,
            is_presorted: false,
        };
        let sort = Sort::new(allocator.clone(), suffix.keys(), workers, all, 0)?;
        let is_wide = run.len() > u32::MAX as usize;
        Ok(Self {
            run,
            sort,
            phase: LargePhase::Push,
            is_wide,
            refs: std::ptr::null(),
        })
    }

    pub fn push_tasks(&self) -> usize {
        tasks_of(self.run.len())
    }

    pub fn advance(&mut self, suffix: &Sorting, workers: usize) -> KernelResult<usize> {
        let len = self.run.len();
        let calls = match self.phase {
            LargePhase::Push => {
                self.phase = LargePhase::Sort;
                let output = if self.is_wide {
                    Output::Longs
                } else {
                    Output::Ints
                };
                self.sort.begin(suffix.keys(), 0..len, workers, output)?
            }
            LargePhase::Sort => self.sort.next_round()?,
            LargePhase::Scatter | LargePhase::Done => 0,
        };
        if calls > 0 {
            return Ok(calls);
        }
        if self.phase == LargePhase::Sort {
            self.refs = self.sort.finish()?;
            self.phase = LargePhase::Scatter;
            return Ok(tasks_of(len));
        }
        self.phase = LargePhase::Done;
        Ok(0)
    }

    /// Runs call `at` of the current phase.
    ///
    /// # Safety
    /// No other call has `driver` or `at`, and rows in `run.src` are readable.
    #[allow(clippy::too_many_arguments)]
    pub unsafe fn run(
        &self,
        spec: &WindowSpec,
        storage: Storage,
        base_order: Order,
        suffix: &Sorting,
        out: &PermOut,
        driver: usize,
        keys_batch: &mut RowBatch,
        at: usize,
    ) -> KernelResult<()> {
        let len = self.run.len();
        match self.phase {
            LargePhase::Push => {
                let local = task_positions(at, len);
                let slice = self.run.src_start + local.start..self.run.src_start + local.end;
                let none = FailedCells::new(spec.allocator());
                // SAFETY: forwarded to the caller.
                unsafe {
                    push_suffix_slice(
                        spec,
                        storage,
                        base_order,
                        slice,
                        self.run.src_start,
                        suffix,
                        &self.sort,
                        driver,
                        keys_batch,
                        &none,
                    )
                }
            }
            LargePhase::Sort => {
                // SAFETY: forwarded to the caller.
                unsafe { self.sort.run(suffix.keys(), at) }
            }
            LargePhase::Scatter => {
                let local = task_positions(at, len);
                let dst_base = self.run.dst_start;
                let src_base = self.run.src_start;
                // SAFETY: `self.refs` holds `len` local indices written by `self.sort`.
                if self.is_wide {
                    let refs = unsafe { slice::from_raw_parts(self.refs.cast::<u64>(), len) };
                    for pos in local {
                        unsafe {
                            out.put(
                                dst_base + pos,
                                base_order.row(src_base + refs[pos] as usize),
                            )
                        };
                    }
                } else {
                    let refs = unsafe { slice::from_raw_parts(self.refs.cast::<u32>(), len) };
                    for pos in local {
                        unsafe {
                            out.put(
                                dst_base + pos,
                                base_order.row(src_base + refs[pos] as usize),
                            )
                        };
                    }
                }
                Ok(())
            }
            LargePhase::Done => Err(KernelError::invalid("a call outside of a round")),
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn float_and_double_canonicalize_signed_zero() {
        // -0.0 and +0.0 encode identically and compare equal under sort_same_f32 / sort_same_f64.
        let neg_zero_f32 = (-0.0f32).to_bits();
        let pos_zero_f32 = 0.0f32.to_bits();
        assert_eq!(encode_f32(neg_zero_f32), encode_f32(pos_zero_f32));
        assert!(sort_same_f32(neg_zero_f32, pos_zero_f32));
        assert!(sort_same_f32(f32::NAN.to_bits(), f32::INFINITY.to_bits()));
        assert!(sort_same_f32(
            f32::NEG_INFINITY.to_bits(),
            f32::NAN.to_bits()
        ));
        let ordered_f32 = [
            f32::NAN,
            -f32::MAX,
            -1.0,
            -f32::MIN_POSITIVE,
            -0.0,
            f32::MIN_POSITIVE,
            1.0,
            f32::MAX,
        ];
        for pair in ordered_f32.windows(2) {
            assert!(
                encode_f32(pair[0].to_bits()) < encode_f32(pair[1].to_bits()),
                "expected {:?} < {:?}",
                pair[0],
                pair[1]
            );
        }

        let neg_zero_f64 = (-0.0f64).to_bits();
        let pos_zero_f64 = 0.0f64.to_bits();
        assert_eq!(encode_f64(neg_zero_f64), encode_f64(pos_zero_f64));
        assert!(sort_same_f64(neg_zero_f64, pos_zero_f64));
        assert!(sort_same_f64(f64::NAN.to_bits(), f64::INFINITY.to_bits()));
        assert!(sort_same_f64(
            f64::NEG_INFINITY.to_bits(),
            f64::NAN.to_bits()
        ));
        let ordered_f64 = [
            f64::NAN,
            -f64::MAX,
            -1.0,
            -f64::MIN_POSITIVE,
            -0.0,
            f64::MIN_POSITIVE,
            1.0,
            f64::MAX,
        ];
        for pair in ordered_f64.windows(2) {
            assert!(
                encode_f64(pair[0].to_bits()) < encode_f64(pair[1].to_bits()),
                "expected {:?} < {:?}",
                pair[0],
                pair[1]
            );
        }

        // FastSuffix::encode_one encodes -0.0 identically to +0.0 for both ASC and DESC.
        let f32_vals = [0.0f32.to_bits(), (-0.0f32).to_bits()];
        let f32_cells = Cells::column(f32_vals.as_ptr() as u64, size_of::<u32>());
        for is_desc in [false, true] {
            let fast = FastSuffix { field: 0, kind: FastKeyKind::Float, is_desc };
            let k0 = unsafe { fast.encode_one(f32_cells, 0) };
            let k1 = unsafe { fast.encode_one(f32_cells, 1) };
            assert_eq!(k0, k1);
        }

        let f64_vals = [0.0f64.to_bits(), (-0.0f64).to_bits()];
        let f64_cells = Cells::column(f64_vals.as_ptr() as u64, size_of::<u64>());
        for is_desc in [false, true] {
            let fast = FastSuffix { field: 0, kind: FastKeyKind::Double, is_desc };
            let k0 = unsafe { fast.encode_one(f64_cells, 0) };
            let k1 = unsafe { fast.encode_one(f64_cells, 1) };
            assert_eq!(k0, k1);
        }
    }
}
