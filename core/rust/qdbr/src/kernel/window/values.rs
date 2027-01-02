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

//! The value of another row: `lag`, `lead`, `first_value`, `last_value`, `nth_value`.
//!
//! A row takes the value of one other row, or a value for want of such a row. Where that
//! row is as far away for every row, a task copies its neighbour's values as they lie and
//! overwrites those at the ends of partitions. Otherwise it finds the row of each result
//! first.
//!
//! `IGNORE NULLS` packs non-NULL presence bits with SIMD (`Simd::non_null_mask_*_64`) into a
//! 3-level O(1) hierarchical [`Marks`] bitset, short-circuits `Frame::WHOLE` in O(1) per
//! partition, and evaluates sliding frames through two fast paths:
//!
//! 1. Contiguous 8-row runs (all `ROWS` frames and regular `RANGE` chunks) via L1-resident
//!    2 KiB `LAST_IN_BYTE` / `FIRST_IN_BYTE` lookup tables and 8-lane SIMD select;
//! 2. Irregular `RANGE` runs via O(1) monotone word-cached [`Marks`] queries.

use crate::allocator::{AcVec, QdbAllocator};
use crate::kernel::agg::types::{Decimal128, Decimal256, Nullable};
use crate::kernel::error::{KernelError, KernelResult};
use crate::kernel::expr::types::{null_bytes, tag, SqlType};
use crate::kernel::expr::vector::Value;
use crate::kernel::row_store::FailedCells;
use crate::kernel::simd::{dispatch, Simd as IsaSimd, SimdTask, Tier};
use crate::kernel::sort::run::Loop;
use crate::kernel::window::failures::Failures;
use crate::kernel::window::frame::{
    clamp_holes, BoundKind, Exclusion, Frame, FrameMode, PeerBounds,
};
use crate::kernel::window::marks::{bits_of, Marks, NONE, SUMMARY_WORDS, TASK_WORDS};
use crate::kernel::window::memory::{with_row_of, with_width, Buffer, Cells};
use crate::kernel::window::{task_positions, Function, Pass, Rows, Run};
use std::hint::select_unpredictable;
use std::ops::Range;
use std::simd::cmp::{SimdPartialEq, SimdPartialOrd};
use std::simd::num::{SimdInt, SimdUint};
use std::simd::{Select, Simd};

/// For 8 consecutive non-null bits `m` (bit `k` = position `base + k` is non-null):
/// `LAST_IN_BYTE[m][j]` is the highest set bit `k <= j` in `m`, or `-1` if none.
const LAST_IN_BYTE: [[i8; 8]; 256] = {
    let mut table = [[-1i8; 8]; 256];
    let mut m = 0usize;
    while m < 256 {
        let mut last = -1i8;
        let mut j = 0usize;
        while j < 8 {
            if (m >> j) & 1 != 0 {
                last = j as i8;
            }
            table[m][j] = last;
            j += 1;
        }
        m += 1;
    }
    table
};

/// For 8 consecutive non-null bits `m` (bit `k` = position `base + k` is non-null):
/// `FIRST_IN_BYTE[m][j]` is the lowest set bit `k >= j` in `m`, or `8` if none.
const FIRST_IN_BYTE: [[i8; 8]; 256] = {
    let mut table = [[8i8; 8]; 256];
    let mut m = 0usize;
    while m < 256 {
        let mut first = 8i8;
        let mut j = 8usize;
        while j > 0 {
            j -= 1;
            if (m >> j) & 1 != 0 {
                first = j as i8;
            }
            table[m][j] = first;
        }
        m += 1;
    }
    table
};

const IOTA8: Simd<usize, 8> = Simd::from_array([0, 1, 2, 3, 4, 5, 6, 7]);

/// The row whose value a row takes.
#[derive(Copy, Clone, Debug, PartialEq, Eq)]
pub enum Pick {
    /// The one so many positions before the row, in the partition: `lag`.
    Before(usize),
    /// The one so many positions after the row: `lead`.
    After(usize),
    /// The one with so many rows of the frame before it: `first_value` and `nth_value`.
    Nth(usize, Frame),
    /// The last one of the frame: `last_value`.
    Last(Frame),
}

/// Steady `ROWS` fast-copy descriptor for `first_value`/`nth_value`/`last_value` without
/// `IGNORE NULLS` or exclusions.
#[derive(Copy, Clone)]
enum SteadyRows {
    /// `Pick::Nth(number, frame)` with `lo <= 0` (`Preceding(d_lo)` / `CurrentRow`),
    /// `hi >= 0` (`CurrentRow` / `Following(d_hi)` / `UnboundedFollowing`).
    Nth {
        number: usize,
        d_lo: usize,
        /// `None` for `UNBOUNDED FOLLOWING`, `Some(d)` for `CURRENT ROW` (`0`) / `d FOLLOWING`.
        d_hi: Option<usize>,
    },
    /// `Pick::Nth(number, frame)` with `lo = f_lo FOLLOWING`, `hi = Following(d_hi)` or
    /// `UnboundedFollowing`.
    NthFollowing {
        number: usize,
        f_lo: usize,
        d_hi: Option<usize>,
    },
    /// `Pick::Last(frame)` with `hi = Following(d_hi)` or `UnboundedFollowing`.
    Last {
        /// `Some(f_lo)` when `lo = f_lo FOLLOWING`, else `None` (`lo <= 0`).
        f_lo: Option<usize>,
        /// `None` for `UNBOUNDED FOLLOWING`, `Some(d_hi)` for `d_hi FOLLOWING`.
        d_hi: Option<usize>,
    },
}
/// What a row gets when no other row has a value for it, unless it has a default.
#[derive(Copy, Clone, Debug, PartialEq, Eq)]
pub enum Missing {
    Null,
    /// Its own value: an infinity, which IGNORE NULLS takes for NULL, shows then.
    Own,
    /// Its own value, but NULL for the first row of a partition.
    OwnAfterFirst,
}

impl Pick {
    /// What a row without another row gets: its own value from `first_value() IGNORE NULLS`
    /// over a non-excluded `ROWS` or legacy `RANGE` frame with a bounded backward start ending
    /// at the current row; `Missing::Null` for all other frames (including exclusions, `GROUPS`,
    /// SQL:2011 `RANGE`, and `lo > 0`).
    pub fn missing(self, is_ignoring_nulls: bool, is_partitioned: bool) -> Missing {
        match self {
            Pick::Nth(0, frame)
                if is_ignoring_nulls
                    && frame.exclusion == Exclusion::NoOthers
                    && matches!(frame.mode, FrameMode::Rows | FrameMode::LegacyTimeRange)
                    && !frame.is_statically_empty()
                    && !frame.lo.is_unbounded_preceding()
                    && !frame.lo.is_following()
                    && frame.hi.is_current_row() =>
            {
                match frame.mode == FrameMode::LegacyTimeRange && is_partitioned {
                    true => Missing::OwnAfterFirst,
                    false => Missing::Own,
                }
            }
            _ => Missing::Null,
        }
    }
}

/// Copies the values of other rows.
pub struct Values {
    pick: Pick,
    values: Cells,
    width: usize,
    results: Cells,
    /// What a row without another row has: its value here, or else what `missing` says.
    default: Option<Cells>,
    missing: Missing,
    null: [u8; 32],
    /// The values that are not NULL, for IGNORE NULLS.
    present: Option<Marks>,
    ty: SqlType,
    /// The results that took a value that failed.
    failures: Failures,
    tier: Tier,
    allocator: QdbAllocator,
}

impl Values {
    /// The function that takes the values of type `ty` in `values` from the rows that
    /// `pick` names, only counting those that are not NULL if `is_ignoring_nulls`. A row
    /// without such a row gets what `missing` says.
    ///
    /// # Safety
    /// The function runs over `rows` alone. Each of them has a readable value in `values`, a
    /// cell for its result, and a timestamp when a frame counts time.
    #[allow(clippy::too_many_arguments)]
    pub unsafe fn new(
        pick: Pick,
        is_ignoring_nulls: bool,
        missing: Missing,
        ty: SqlType,
        values: Cells,
        results: Cells,
        rows: &Rows,
        tier: Tier,
        allocator: &QdbAllocator,
    ) -> KernelResult<Self> {
        let no_value = || KernelError::invalid("no window function takes values of the type");
        // the current row's own value counts, NULL or not
        let is_ignoring_nulls =
            is_ignoring_nulls && !matches!(pick, Pick::Before(0) | Pick::After(0));
        // no row has one as far away
        let near = |offset: usize| offset.min(rows.len());
        Ok(Self {
            pick: match pick {
                Pick::Before(offset) => Pick::Before(near(offset)),
                Pick::After(offset) => Pick::After(near(offset)),
                // the frame has the row it ends at, unless that is before the partition
                Pick::Last(frame)
                    if !is_ignoring_nulls
                        && frame.mode == FrameMode::Rows
                        && frame.exclusion == Exclusion::NoOthers
                        && !frame.is_statically_empty()
                        && frame.hi.is_preceding() =>
                {
                    let offset = usize::try_from(frame.hi.offset.as_u64()).unwrap_or(usize::MAX);
                    Pick::Before(near(offset))
                }
                pick => pick,
            },
            values,
            width: ty.fixed_width().ok_or_else(no_value)?,
            results,
            default: None,
            missing,
            null: null_bytes(ty).ok_or_else(no_value)?,
            present: match is_ignoring_nulls {
                true => Some(Marks::new(rows.len(), allocator)?),
                false => None,
            },
            ty,
            failures: Failures::new(allocator),
            tier,
            allocator: allocator.clone(),
        })
    }

    /// Has a row without a row that `pick` names get its value in `default`.
    ///
    /// # Safety
    /// Each row has a readable value in `default`, of the type of the values.
    pub unsafe fn set_default(&mut self, default: Cells) {
        self.default = Some(default);
    }

    /// The distance of the row that every row takes its value from, when it is the same.
    fn shift(&self) -> Option<isize> {
        match self.pick {
            _ if self.present.is_some() => None,
            Pick::Before(rows) => Some(-(rows as isize)),
            Pick::After(rows) => Some(rows as isize),
            Pick::Last(frame)
                if frame.exclusion == Exclusion::NoOthers
                    && matches!(frame.mode, FrameMode::Rows | FrameMode::LegacyTimeRange)
                    && !frame.is_statically_empty()
                    && frame.hi.is_current_row() =>
            {
                Some(0)
            }
            _ => None,
        }
    }

    /// Returns a steady `ROWS` fast-copy descriptor when `first_value`/`nth_value`/`last_value`
    /// can copy contiguous slices directly without per-row bounds or `finder.sources`.
    #[inline(always)]
    fn steady_rows(&self) -> Option<SteadyRows> {
        if self.present.is_some() {
            return None;
        }
        match self.pick {
            Pick::Nth(number, frame)
                if frame.mode == FrameMode::Rows
                    && frame.exclusion == Exclusion::NoOthers
                    && !frame.is_statically_empty() =>
            {
                let d_hi = match frame.hi.kind {
                    BoundKind::CurrentRow => Some(0usize),
                    BoundKind::Following => Some(usize::try_from(frame.hi.offset.as_u64()).ok()?),
                    BoundKind::UnboundedFollowing => None,
                    _ => return None,
                };
                match frame.lo.kind {
                    BoundKind::Preceding => {
                        let d_lo = usize::try_from(frame.lo.offset.as_u64()).ok()?;
                        Some(SteadyRows::Nth { number, d_lo, d_hi })
                    }
                    BoundKind::CurrentRow => Some(SteadyRows::Nth { number, d_lo: 0, d_hi }),
                    BoundKind::Following => {
                        let f_lo = usize::try_from(frame.lo.offset.as_u64()).ok()?;
                        Some(SteadyRows::NthFollowing { number, f_lo, d_hi })
                    }
                    _ => None,
                }
            }
            Pick::Last(frame)
                if frame.mode == FrameMode::Rows
                    && frame.exclusion == Exclusion::NoOthers
                    && !frame.is_statically_empty() =>
            {
                let d_hi = match frame.hi.kind {
                    BoundKind::Following => Some(usize::try_from(frame.hi.offset.as_u64()).ok()?),
                    BoundKind::UnboundedFollowing => None,
                    _ => return None,
                };
                let f_lo = match frame.lo.kind {
                    BoundKind::Following => Some(usize::try_from(frame.lo.offset.as_u64()).ok()?),
                    _ => None,
                };
                Some(SteadyRows::Last { f_lo, d_hi })
            }
            _ => None,
        }
    }

    /// Writes `first_value`/`nth_value`/`last_value` over steady `ROWS` frames via contiguous
    /// slice copies and fills instead of per-row bounds and branches.
    #[inline(always)]
    fn write_steady_rows<T: Value>(
        &self,
        rows: &Rows,
        piece: &Range<usize>,
        steady: SteadyRows,
        buffer: &mut Buffer,
        out: &mut [T],
    ) -> KernelResult<()> {
        let is_plain_null = self.default.is_none() && self.missing == Missing::Null;
        // SAFETY: a value has at most 32 bytes, and any bits make one.
        let null_val: T = unsafe { (self.null.as_ptr() as *const T).read_unaligned() };
        let fill_missing = #[inline(always)]
        |dst: &mut [T], start: usize, range: Range<usize>| {
            if range.is_empty() {
                return;
            }
            if is_plain_null {
                dst.fill(null_val);
            } else {
                for (pos, slot) in range.zip(dst.iter_mut()) {
                    *slot = self.missing(rows, start, pos);
                }
            }
        };
        rows.partitions.for_each_run(
            piece.clone(),
            #[inline(always)]
            |run| {
                let dst = &mut out[run.lo - piece.start..run.hi - piece.start];
                match steady {
                    SteadyRows::Nth { number, d_lo, d_hi } => {
                        let clamp_end = run.start.saturating_add(d_lo).clamp(run.lo, run.hi);
                        if run.lo < clamp_end {
                            let pre_dst = &mut dst[..clamp_end - run.lo];
                            if let Some(nth) =
                                run.start.checked_add(number).filter(|&n| n < run.end)
                            {
                                let valid_start = match d_hi {
                                    Some(dh) => nth.saturating_sub(dh).clamp(run.lo, clamp_end),
                                    None => run.lo,
                                };
                                fill_missing(
                                    &mut pre_dst[..valid_start - run.lo],
                                    run.start,
                                    run.lo..valid_start,
                                );
                                if valid_start < clamp_end {
                                    // SAFETY: `new` asked for readable values for all rows.
                                    let val: T = unsafe { self.values.read(rows.order.row(nth)) };
                                    pre_dst[valid_start - run.lo..].fill(val);
                                }
                            } else {
                                fill_missing(pre_dst, run.start, run.lo..clamp_end);
                            }
                        }
                        if clamp_end < run.hi {
                            let body_dst = &mut dst[clamp_end - run.lo..];
                            let exceeds_width =
                                d_hi.is_some_and(|dh| number > d_lo.saturating_add(dh));
                            if exceeds_width {
                                fill_missing(body_dst, run.start, clamp_end..run.hi);
                            } else if number <= d_lo {
                                let shift_back = d_lo - number;
                                let src = (clamp_end - shift_back)..(run.hi - shift_back);
                                // SAFETY: `new` asked for readable values.
                                let vals =
                                    unsafe { self.values.values::<T>(rows.order, src, buffer) }?;
                                body_dst.copy_from_slice(vals);
                            } else {
                                let shift_fwd = number - d_lo;
                                let copy_end =
                                    run.end.saturating_sub(shift_fwd).clamp(clamp_end, run.hi);
                                if clamp_end < copy_end {
                                    let src = (clamp_end + shift_fwd)..(copy_end + shift_fwd);
                                    // SAFETY: `new` asked for readable values.
                                    let vals = unsafe {
                                        self.values.values::<T>(rows.order, src, buffer)
                                    }?;
                                    body_dst[..copy_end - clamp_end].copy_from_slice(vals);
                                }
                                fill_missing(
                                    &mut body_dst[copy_end - clamp_end..],
                                    run.start,
                                    copy_end..run.hi,
                                );
                            }
                        }
                    }
                    SteadyRows::NthFollowing { number, f_lo, d_hi } => {
                        let exceeds_width = d_hi.is_some_and(|dh| number > dh - f_lo);
                        if exceeds_width {
                            fill_missing(dst, run.start, run.lo..run.hi);
                        } else {
                            let shift_fwd = f_lo.saturating_add(number);
                            let copy_end = run.end.saturating_sub(shift_fwd).clamp(run.lo, run.hi);
                            if run.lo < copy_end {
                                let src = (run.lo + shift_fwd)..(copy_end + shift_fwd);
                                // SAFETY: `new` asked for readable values.
                                let vals =
                                    unsafe { self.values.values::<T>(rows.order, src, buffer) }?;
                                dst[..copy_end - run.lo].copy_from_slice(vals);
                            }
                            fill_missing(
                                &mut dst[copy_end - run.lo..],
                                run.start,
                                copy_end..run.hi,
                            );
                        }
                    }
                    SteadyRows::Last { f_lo, d_hi } => {
                        let valid_end = match f_lo {
                            Some(skip) => run.end.saturating_sub(skip).clamp(run.lo, run.hi),
                            None => run.hi,
                        };
                        let copy_end = match d_hi {
                            Some(dh) => run.end.saturating_sub(dh).clamp(run.lo, valid_end),
                            None => run.lo,
                        };
                        if let Some(dh) = d_hi {
                            if run.lo < copy_end {
                                let src = (run.lo + dh)..(copy_end + dh);
                                // SAFETY: `new` asked for readable values.
                                let vals =
                                    unsafe { self.values.values::<T>(rows.order, src, buffer) }?;
                                dst[..copy_end - run.lo].copy_from_slice(vals);
                            }
                        }
                        if copy_end < valid_end {
                            // SAFETY: `valid_end > copy_end >= run.lo >= run.start`, so `run.end > 0`.
                            let val: T = unsafe { self.values.read(rows.order.row(run.end - 1)) };
                            dst[copy_end - run.lo..valid_end - run.lo].fill(val);
                        }
                        fill_missing(&mut dst[valid_end - run.lo..], run.start, valid_end..run.hi);
                    }
                }
                Ok(())
            },
        )
    }

    /// Returns `Some((is_last, exclusion))` for `first_value`/`last_value IGNORE NULLS` over
    /// `Frame::WHOLE`, which resolves in O(1) per partition without building frame bounds.
    #[inline(always)]
    fn whole_ignoring_nulls(&self) -> Option<(bool, Exclusion)> {
        self.present.as_ref()?;
        match self.pick {
            Pick::Nth(0, frame) if frame.is_whole() => Some((false, frame.exclusion)),
            Pick::Last(frame) if frame.is_whole() => Some((true, frame.exclusion)),
            _ => None,
        }
    }

    /// The value of the row at `position`, of the partition from `start` on, for want of
    /// another row.
    #[inline(always)]
    fn missing<T: Value>(&self, rows: &Rows, start: usize, position: usize) -> T {
        let values = match self.missing {
            _ if self.default.is_some() => self.default,
            Missing::Own => Some(self.values),
            Missing::OwnAfterFirst if position > start => Some(self.values),
            _ => None,
        };
        match values {
            // SAFETY: `new` and `set_default` asked for a value for each row.
            Some(values) => unsafe { values.read(rows.order.row(position)) },
            // SAFETY: a value has at most 32 bytes, and any bits make one.
            None => unsafe { (self.null.as_ptr() as *const T).read_unaligned() },
        }
    }

    /// Writes the values of the rows `shift` positions on.
    #[inline(always)]
    fn shifted<T: Value>(
        &self,
        rows: &Rows,
        shift: isize,
        positions: &Range<usize>,
        buffer: &mut Buffer,
        out: &mut [T],
    ) -> KernelResult<()> {
        let len = rows.len();
        let there = |position: usize| position.saturating_add_signed(shift).min(len);
        let from = there(positions.start)..there(positions.end);
        // those before the first row and after the last one are patched below
        let skipped = if shift < 0 { out.len() - from.len() } else { 0 };
        let there = skipped..skipped + from.len();
        // SAFETY: `new` asked for readable values.
        let values = unsafe { self.values.values::<T>(rows.order, from, buffer) }?;
        out[there].copy_from_slice(values);
        let distance = shift.unsigned_abs();
        rows.partitions.for_each_run(
            positions.clone(),
            #[inline(always)]
            |run| {
                let missing = if shift < 0 {
                    run.lo..run.start.saturating_add(distance).clamp(run.lo, run.hi)
                } else {
                    run.end.saturating_sub(distance).clamp(run.lo, run.hi)..run.hi
                };
                for position in missing {
                    out[position - positions.start] = self.missing(rows, run.start, position);
                }
                Ok(())
            },
        )
    }

    /// O(1)-per-partition fill for `first_value` / `last_value IGNORE NULLS` over `Frame::WHOLE`
    /// across all four SQL:2011 exclusion modes.
    #[inline(always)]
    fn write_whole_ignoring_nulls<T: Value>(
        &self,
        rows: &Rows,
        piece: &Range<usize>,
        is_last: bool,
        exclusion: Exclusion,
        out: &mut [T],
    ) -> KernelResult<()> {
        let Some(present) = &self.present else {
            return Ok(());
        };
        let is_plain_null = self.default.is_none() && self.missing == Missing::Null;
        // SAFETY: a value has at most 32 bytes, and any bits make one.
        let null_val: T = unsafe { (self.null.as_ptr() as *const T).read_unaligned() };
        rows.partitions.for_each_run(
            piece.clone(),
            #[inline(always)]
            |run| {
                let at = run.lo - piece.start..run.hi - piece.start;
                let dst = &mut out[at];
                let first1 = if is_last {
                    present.last_before(run.end)
                } else {
                    present.next(run.start)
                };
                let valid1 = first1 != NONE && first1 >= run.start && first1 < run.end;
                if !valid1 {
                    if is_plain_null {
                        dst.fill(null_val);
                    } else {
                        for (pos, slot) in (run.lo..run.hi).zip(dst.iter_mut()) {
                            *slot = self.missing(rows, run.start, pos);
                        }
                    }
                    if rows.failed.is_some() {
                        self.fail(rows, (run.lo..run.hi).map(|p| (p, NONE)))?;
                    }
                    return Ok(());
                }
                // SAFETY: `new` guarantees readable values for all rows.
                let val1: T = unsafe { self.values.read(rows.order.row(first1)) };
                dst.fill(val1);
                match exclusion {
                    Exclusion::NoOthers => {
                        if rows.failed.is_some() {
                            self.fail(rows, (run.lo..run.hi).map(|p| (p, first1)))?;
                        }
                    }
                    Exclusion::CurrentRow => {
                        if (run.lo..run.hi).contains(&first1) {
                            let first2 = if is_last {
                                present.last_before(first1)
                            } else {
                                present.next(first1 + 1)
                            };
                            let valid2 = first2 != NONE && first2 >= run.start && first2 < run.end;
                            let src2 = if valid2 { first2 } else { NONE };
                            dst[first1 - run.lo] = if valid2 {
                                // SAFETY: `new` guarantees readable values for all rows.
                                unsafe { self.values.read(rows.order.row(first2)) }
                            } else {
                                self.missing(rows, run.start, first1)
                            };
                            if rows.failed.is_some() {
                                self.fail(
                                    rows,
                                    (run.lo..run.hi)
                                        .map(|p| (p, if p == first1 { src2 } else { first1 })),
                                )?;
                            }
                        } else if rows.failed.is_some() {
                            self.fail(rows, (run.lo..run.hi).map(|p| (p, first1)))?;
                        }
                    }
                    Exclusion::Group | Exclusion::Ties => {
                        let (p_lo1, p_hi1) = match rows.peers {
                            Some(peers) => {
                                let lo = peers.last_before(first1 + 1);
                                let p_lo = if lo == NONE || lo < run.start {
                                    run.start
                                } else {
                                    lo
                                };
                                let p_hi = peers.next(first1 + 1).min(run.end);
                                (p_lo, p_hi)
                            }
                            None => (run.start, run.end),
                        };
                        let patch_lo = p_lo1.max(run.lo);
                        let patch_hi = p_hi1.min(run.hi);
                        if patch_lo < patch_hi {
                            let first2 = if is_last {
                                present.last_before(p_lo1)
                            } else {
                                present.next(p_hi1)
                            };
                            let valid2 = first2 != NONE && first2 >= run.start && first2 < run.end;
                            let src2 = if valid2 { first2 } else { NONE };
                            if exclusion == Exclusion::Group {
                                if valid2 {
                                    // SAFETY: `new` guarantees readable values for all rows.
                                    let val2: T =
                                        unsafe { self.values.read(rows.order.row(first2)) };
                                    dst[patch_lo - run.lo..patch_hi - run.lo].fill(val2);
                                } else if is_plain_null {
                                    dst[patch_lo - run.lo..patch_hi - run.lo].fill(null_val);
                                } else {
                                    for p in patch_lo..patch_hi {
                                        dst[p - run.lo] = self.missing(rows, run.start, p);
                                    }
                                }
                                if rows.failed.is_some() {
                                    self.fail(
                                        rows,
                                        (run.lo..run.hi).map(|p| {
                                            (
                                                p,
                                                if p >= p_lo1 && p < p_hi1 {
                                                    src2
                                                } else {
                                                    first1
                                                },
                                            )
                                        }),
                                    )?;
                                }
                            } else {
                                // `Exclusion::Ties`: for `p in [p_lo1, p_hi1)`, rows before `p_lo1`
                                // (for first_value) or after `p_hi1` (for last_value) are all NULL,
                                // so row `p` takes itself if non-NULL, else `first2`.
                                let val2 = valid2.then(|| {
                                    // SAFETY: `new` guarantees readable values for all rows.
                                    unsafe { self.values.read::<T>(rows.order.row(first2)) }
                                });
                                for p in patch_lo..patch_hi {
                                    dst[p - run.lo] = if present.is_marked(p) {
                                        // SAFETY: `new` guarantees readable values for all rows.
                                        unsafe { self.values.read(rows.order.row(p)) }
                                    } else if let Some(v2) = val2 {
                                        v2
                                    } else {
                                        self.missing(rows, run.start, p)
                                    };
                                }
                                if rows.failed.is_some() {
                                    self.fail(
                                        rows,
                                        (run.lo..run.hi).map(|p| {
                                            let src = if p >= p_lo1 && p < p_hi1 {
                                                if present.is_marked(p) {
                                                    p
                                                } else {
                                                    src2
                                                }
                                            } else {
                                                first1
                                            };
                                            (p, src)
                                        }),
                                    )?;
                                }
                            }
                        } else if rows.failed.is_some() {
                            self.fail(rows, (run.lo..run.hi).map(|p| (p, first1)))?;
                        }
                    }
                }
                Ok(())
            },
        )
    }

    /// Populates `finder.sources` for every partition run in `piece` and records cell failures
    /// once per piece, outside width monomorphization.
    #[inline(always)]
    fn find_piece(
        &self,
        rows: &Rows,
        piece: &Range<usize>,
        bounds: (&[usize], &[usize]),
        peers: Option<PeerBounds<'_>>,
        finder: &mut Finder,
    ) -> KernelResult<()> {
        finder.start(self, piece)?;
        rows.partitions.for_each_run(
            piece.clone(),
            #[inline(always)]
            |run| {
                let at = run.lo - piece.start..run.hi - piece.start;
                let run_peers = peers.map(|(p_lo, p_hi)| (&p_lo[at.clone()], &p_hi[at.clone()]));
                finder.find(self, run, at, bounds, run_peers);
                Ok(())
            },
        )?;
        if rows.failed.is_some() {
            self.fail_sources(rows, piece, &finder.sources)?;
        }
        Ok(())
    }

    /// Writes the results of `piece`, whose frames have `bounds` if the pick has one.
    /// For the general path, the caller populates `finder.sources` via [`Values::find_piece`]
    /// beforehand so `Finder::find` compiles once per SIMD tier rather than once per column width.
    #[inline(always)]
    fn write<T: Value>(
        &self,
        rows: &Rows,
        piece: &Range<usize>,
        finder: &mut Finder,
        buffer: &mut Buffer,
    ) -> KernelResult<()> {
        // SAFETY: `new` asked for a cell per result, and a position is in one task.
        unsafe {
            self.results.write_all::<T>(
                rows.output_order(),
                piece.clone(),
                buffer,
                #[inline(always)]
                |out| {
                    if let Some(shift) = self.shift() {
                        self.shifted(rows, shift, piece, &mut finder.values, out)?;
                        if rows.failed.is_some() {
                            return self.fail_shifted(rows, shift, piece);
                        }
                        return Ok(());
                    }
                    if let Some((is_last, exclusion)) = self.whole_ignoring_nulls() {
                        return self
                            .write_whole_ignoring_nulls(rows, piece, is_last, exclusion, out);
                    }
                    if rows.failed.is_none() {
                        if let Some(steady) = self.steady_rows() {
                            return self.write_steady_rows(
                                rows,
                                piece,
                                steady,
                                &mut finder.values,
                                out,
                            );
                        }
                    }
                    rows.partitions.for_each_run(
                        piece.clone(),
                        #[inline(always)]
                        |run| {
                            let at = run.lo - piece.start..run.hi - piece.start;
                            let (sources, out) = (&finder.sources[at.clone()], &mut out[at]);
                            let positions = run.lo..run.hi;
                            with_row_of!(rows.order, row => {
                                for ((position, &source), out) in positions.zip(sources).zip(out) {
                                    *out = if source == NONE {
                                        self.missing(rows, run.start, position)
                                    } else {
                                        self.values.read(row(source))
                                    };
                                }
                            });
                            Ok(())
                        },
                    )
                },
            )
        }
    }

    /// Fails the results of `piece` whose resolved source row in `sources` carried a cell error.
    #[cold]
    #[inline(never)]
    fn fail_sources(
        &self,
        rows: &Rows,
        piece: &Range<usize>,
        sources: &[usize],
    ) -> KernelResult<()> {
        self.fail(rows, (piece.start..piece.end).zip(sources.iter().copied()))
    }

    /// A bit for each of up to 64 `positions`: whether its value failed.
    #[cold]
    fn failed(&self, rows: &Rows, positions: Range<usize>, failed: &FailedCells) -> u64 {
        bits_of(positions.map(|position| {
            let row = rows.order.row(position);
            self.values.error(row, failed).is_some()
        }))
    }

    /// Fails the results that take a value which failed. `sources` has the position of each
    /// result, and that of the value it takes, or [`NONE`] for the default.
    #[cold]
    #[inline(never)]
    fn fail(&self, rows: &Rows, sources: impl Iterator<Item = (usize, usize)>) -> KernelResult<()> {
        let Some(failed) = rows.failed else {
            return Ok(());
        };
        for (position, source) in sources {
            let row = rows.order.row(position);
            let error = match source {
                NONE => self.default.and_then(|default| default.error(row, failed)),
                source => self.values.error(rows.order.row(source), failed),
            };
            if let Some(error) = error {
                // SAFETY: the errors last as long as the rows.
                unsafe { self.failures.push([row], *error) }?;
            }
        }
        Ok(())
    }

    /// Fails the results of the rows at `positions` that take a value which failed from the rows
    /// `shift` positions on.
    #[cold]
    #[inline(never)]
    fn fail_shifted(
        &self,
        rows: &Rows,
        shift: isize,
        positions: &Range<usize>,
    ) -> KernelResult<()> {
        if rows.failed.is_none() {
            return Ok(());
        }
        rows.partitions.for_each_run(positions.clone(), |run| {
            let taken = |position: usize| {
                let source = position.checked_add_signed(shift);
                source.filter(|source| (run.start..run.end).contains(source))
            };
            let sources = (run.lo..run.hi).map(|position| (position, taken(position)));
            self.fail(
                rows,
                sources.map(|(at, source)| (at, source.unwrap_or(NONE))),
            )
        })
    }

    /// Marks the values of a task that are not NULL using tier-dispatched SIMD packers without
    /// capturing `simd` inside closures (preserving x86-64 `#[target_feature]` inlining).
    #[inline(always)]
    fn mark<S: IsaSimd>(&self, simd: S, rows: &Rows, task: usize) -> KernelResult<()> {
        match self.ty.tag() {
            tag::DOUBLE => self.mark_simd::<f64, S>(simd, rows, task),
            tag::FLOAT => self.mark_simd::<f32, S>(simd, rows, task),
            tag::INT | tag::SYMBOL | tag::DECIMAL32 => self.mark_simd::<i32, S>(simd, rows, task),
            tag::LONG | tag::DATE | tag::TIMESTAMP | tag::DECIMAL64 => {
                self.mark_simd::<i64, S>(simd, rows, task)
            }
            tag::DECIMAL8 => self.mark_simd::<i8, S>(simd, rows, task),
            tag::DECIMAL16 => self.mark_simd::<i16, S>(simd, rows, task),
            tag::DECIMAL128 => self.mark_as::<Decimal128>(rows, task),
            tag::DECIMAL256 => self.mark_as::<Decimal256>(rows, task),
            _ => Err(KernelError::invalid(
                "no window function finds the NULLs of the type",
            )),
        }
    }

    #[inline(always)]
    fn mark_simd<T: Pack64, S: IsaSimd>(
        &self,
        simd: S,
        rows: &Rows,
        task: usize,
    ) -> KernelResult<()> {
        let Some(present) = &self.present else {
            return Ok(());
        };
        let mut sum_buf = [0u64; SUMMARY_WORDS];
        let mut task_count = 0u32;
        // SAFETY: `new` asked for readable values, and `prepare` runs once per task with
        // exclusive ownership of `task`'s word slice.
        let words = unsafe { present.task_words_mut(task) }?;
        let mut word_idx = 0usize;
        let task_range = task_positions(task, rows.len());
        let mut pos = task_range.start;
        while pos < task_range.end {
            let end = (pos + 64).min(task_range.end);
            let positions = pos..end;
            let mask = if positions.len() == 64 {
                // SAFETY: `new` asked for readable `T` values over `rows`.
                if let Some(slice) =
                    unsafe { self.values.slice::<T>(rows.order, positions.clone()) }
                {
                    if let Ok(arr) = <&[T; 64]>::try_from(slice) {
                        T::pack64(simd, arr)
                    } else {
                        bits_of(slice.iter().map(|v| !v.is_null()))
                    }
                } else {
                    let mut values = [T::default(); 64];
                    // SAFETY: `new` asked for readable `T` values over `rows`.
                    unsafe {
                        self.values
                            .gather(rows.order, positions.clone(), &mut values);
                    }
                    T::pack64(simd, &values)
                }
            } else {
                let mut values = [T::default(); 64];
                let values = &mut values[..positions.len()];
                // SAFETY: `new` asked for readable `T` values over `rows`.
                unsafe {
                    self.values.gather(rows.order, positions.clone(), values);
                }
                bits_of(values.iter().map(|value| !value.is_null()))
            };
            // a value that failed would be one
            let word = mask
                | rows
                    .failed
                    .map_or(0, |failed| self.failed(rows, positions, failed));
            words[word_idx] = word;
            task_count += word.count_ones();
            if word != 0 {
                sum_buf[word_idx / 64] |= 1u64 << (word_idx % 64);
            }
            word_idx += 1;
            pos = end;
        }
        debug_assert!(word_idx <= TASK_WORDS);
        // SAFETY: `prepare` owns `task`'s summary slice exclusively.
        unsafe { present.finish_task_summary(task, &sum_buf, task_count) }
    }

    #[inline(always)]
    fn mark_as<T: Value + Nullable>(&self, rows: &Rows, task: usize) -> KernelResult<()> {
        let Some(present) = &self.present else {
            return Ok(());
        };
        // SAFETY: `new` asked for readable values, and `prepare` runs once per task.
        unsafe {
            present.mark(
                task,
                #[inline(always)]
                |positions| {
                    let mut values = [T::default(); 64];
                    let values = &mut values[..positions.len()];
                    self.values.gather(rows.order, positions.clone(), values);
                    let present = bits_of(values.iter().map(|value| !value.is_null()));
                    // a value that failed would be one
                    present
                        | rows
                            .failed
                            .map_or(0, |failed| self.failed(rows, positions, failed))
                },
            )
        }
    }
}

struct MarkTask<'a> {
    values: &'a Values,
    rows: &'a Rows<'a>,
    task: usize,
}

impl SimdTask for MarkTask<'_> {
    type Output = KernelResult<()>;

    #[inline(always)]
    fn run<S: IsaSimd>(self, simd: S) -> KernelResult<()> {
        self.values.mark(simd, self.rows, self.task)
    }
}

impl Function for Values {
    fn is_prepared(&self) -> bool {
        self.present.is_some()
    }

    fn prepare(&self, rows: &Rows, task: usize) -> KernelResult<()> {
        dispatch(self.tier, MarkTask { values: self, rows, task })
    }

    fn link(&mut self, _rows: &Rows) -> KernelResult<()> {
        if let Some(present) = &mut self.present {
            present.link();
        }
        Ok(())
    }

    fn evaluate<'a>(&'a self, rows: &'a Rows<'a>, _task: usize) -> KernelResult<Option<Pass<'a>>> {
        let mut finder = Finder::new(&self.allocator);
        let mut buffer = Buffer::new(self.allocator.clone());
        Ok(Some(Box::new(move |piece, frames| {
            let is_general = self.shift().is_none()
                && self.whole_ignoring_nulls().is_none()
                && (rows.failed.is_some() || self.steady_rows().is_none());
            let (frame_opt, needs_peers) = match self.pick {
                Pick::Nth(_, frame) | Pick::Last(frame) if is_general => (
                    Some(frame),
                    matches!(frame.exclusion, Exclusion::Group | Exclusion::Ties),
                ),
                _ => (None, false),
            };
            // SAFETY: `new` asked for readable sort/timestamp values.
            let (bounds, peers, _) = unsafe { frames.of_full(frame_opt, needs_peers, piece) }?;
            let (finder, buffer) = (&mut finder, &mut buffer);
            dispatch(
                self.tier,
                Loop(
                    #[inline(always)]
                    || {
                        if is_general && !piece.is_empty() {
                            self.find_piece(rows, piece, bounds, peers, finder)?;
                        }
                        with_width!(self.width, T => {
                            self.write::<T>(rows, piece, finder, buffer)
                        })
                    },
                ),
            )
        })))
    }

    fn failures(&mut self) -> Option<&mut Failures> {
        Some(&mut self.failures)
    }
}

/// Finds the row of each result, from one piece of a task to the next.
struct Finder {
    /// By row of the piece, or [`NONE`].
    sources: AcVec<usize>,
    /// Reusable clamped exclusion hole bounds per piece.
    h_lo: AcVec<usize>,
    h_hi: AcVec<usize>,
    /// For an offset with IGNORE NULLS: the positions of the values that the rows of the piece may
    /// take, of which the first has `before` values before it.
    taken: AcVec<usize>,
    before: usize,
    /// The values of other rows, for a distance that all rows have.
    values: Buffer,
}

impl Finder {
    fn new(allocator: &QdbAllocator) -> Self {
        Self {
            sources: AcVec::new_in(allocator.clone()),
            h_lo: AcVec::new_in(allocator.clone()),
            h_hi: AcVec::new_in(allocator.clone()),
            taken: AcVec::new_in(allocator.clone()),
            before: 0,
            values: Buffer::new(allocator.clone()),
        }
    }

    /// Finds the values that the rows of `piece` may take.
    #[inline(always)]
    fn start(&mut self, values: &Values, piece: &Range<usize>) -> KernelResult<()> {
        self.sources.resize(piece.len(), NONE)?;
        if matches!(
            values.pick,
            Pick::Nth(_, f) | Pick::Last(f) if f.exclusion != Exclusion::NoOthers
        ) {
            if self.h_lo.len() < piece.len() {
                self.h_lo.resize(piece.len(), 0)?;
            }
            if self.h_hi.len() < piece.len() {
                self.h_hi.resize(piece.len(), 0)?;
            }
        }
        let Some(present) = &values.present else {
            return Ok(());
        };
        // the rows take the values between those of the first and the last of them, which
        // are no more than the rows
        self.before = match values.pick {
            Pick::Before(rows) => present.count_before(piece.start).saturating_sub(rows),
            Pick::After(rows) => present.count_before(piece.start) + rows - 1,
            _ => return Ok(()),
        };
        self.taken.resize(piece.len() + 1, NONE)?;
        let mut position = present.position_of(self.before);
        for taken in self.taken.iter_mut() {
            *taken = position;
            if position != NONE {
                position = present.next(position + 1);
            }
        }
        Ok(())
    }

    /// Finds the rows for the results of `run`, which are at `at` in the piece.
    #[inline(always)]
    fn find(
        &mut self,
        values: &Values,
        run: Run,
        at: Range<usize>,
        (from, to): (&[usize], &[usize]),
        peers: Option<PeerBounds<'_>>,
    ) {
        let (pick, present) = (values.pick, values.present.as_ref());
        let positions = run.lo..run.hi;
        let sources = &mut self.sources[at.clone()];
        let frame = match (pick, present) {
            (Pick::Nth(_, frame) | Pick::Last(frame), _) => frame,
            (Pick::Before(rows), Some(present)) => {
                // the values before the row, NULL or not itself
                let mut count = present.count_before(run.lo);
                for (position, source) in positions.zip(sources) {
                    *source = match count.checked_sub(rows) {
                        Some(number) if self.taken[number - self.before] >= run.start => {
                            self.taken[number - self.before]
                        }
                        _ => NONE,
                    };
                    count += present.is_marked(position) as usize;
                }
                return;
            }
            (Pick::After(rows), Some(present)) => {
                let mut count = present.count_before(run.lo);
                for (position, source) in positions.zip(sources) {
                    count += present.is_marked(position) as usize;
                    let taken = self.taken[count + rows - 1 - self.before];
                    *source = if taken < run.end { taken } else { NONE };
                }
                return;
            }
            // `Values::shift` tells the distance
            (Pick::Before(_) | Pick::After(_), None) => return sources.fill(NONE),
        };
        let (from, to) = (&from[at.clone()], &to[at]);
        if frame.exclusion == Exclusion::NoOthers {
            match (pick, present) {
                (Pick::Nth(number, _), None) => {
                    for ((&f, &t), source) in from.iter().zip(to).zip(sources) {
                        let nth = f.saturating_add(number);
                        *source = if nth < t { nth } else { NONE };
                    }
                }
                (_, None) => {
                    for ((&f, &t), source) in from.iter().zip(to).zip(sources) {
                        *source = if t > f { t - 1 } else { NONE };
                    }
                }
                (Pick::Nth(0, _), Some(present)) => {
                    find_first_ignore_nulls(present, frame, run, from, to, sources);
                }
                (Pick::Nth(number, _), Some(present)) => {
                    find_nth_ignore_nulls(present, frame, run, number, from, to, sources);
                }
                (_, Some(present)) => {
                    find_last_ignore_nulls(present, frame, from, to, sources);
                }
            }
            return;
        }

        // General excluded frames (`CurrentRow`, `Group`, `Ties`): split into monotone
        // `L = [from, h_lo)`, optional `M = {pos}` (for `Ties` when `from <= pos < to`), and
        // `R = [h_hi, to)`.
        let len = sources.len();
        let h_lo = &mut self.h_lo[..len];
        let h_hi = &mut self.h_hi[..len];
        clamp_holes(run.lo, frame.exclusion, from, to, peers, h_lo, h_hi);
        let is_ties = frame.exclusion == Exclusion::Ties;
        match (pick, present) {
            (Pick::Nth(number, _), None) => {
                for i in 0..len {
                    let pos = run.lo + i;
                    let (f, t, hl, hh) = (from[i], to[i], h_lo[i], h_hi[i]);
                    let l_len = hl - f;
                    let m_len = usize::from(is_ties && f <= pos && pos < t);
                    let r_len = t - hh;
                    sources[i] = if number < l_len {
                        f + number
                    } else if number < l_len + m_len {
                        pos
                    } else {
                        let rem = number - l_len - m_len;
                        if rem < r_len {
                            hh + rem
                        } else {
                            NONE
                        }
                    };
                }
            }
            (_, None) => {
                for i in 0..len {
                    let pos = run.lo + i;
                    let (f, t, hl, hh) = (from[i], to[i], h_lo[i], h_hi[i]);
                    sources[i] = if t > hh {
                        t - 1
                    } else if is_ties && f <= pos && pos < t {
                        pos
                    } else if hl > f {
                        hl - 1
                    } else {
                        NONE
                    };
                }
            }
            (Pick::Nth(0, _), Some(present)) => {
                let mut l_from = usize::MAX;
                let mut l_next = NONE;
                let mut r_from = usize::MAX;
                let mut r_next = NONE;
                for i in 0..len {
                    let pos = run.lo + i;
                    let (f, t, hl, hh) = (from[i], to[i], h_lo[i], h_hi[i]);
                    if hl > f {
                        if f < l_from || f > l_next {
                            l_from = f;
                            l_next = present.next(f);
                        }
                        if l_next < hl {
                            sources[i] = l_next;
                            continue;
                        }
                    }
                    if is_ties && f <= pos && pos < t && present.is_marked(pos) {
                        sources[i] = pos;
                        continue;
                    }
                    if t > hh {
                        if hh < r_from || hh > r_next {
                            r_from = hh;
                            r_next = present.next(hh);
                        }
                        if r_next < t {
                            sources[i] = r_next;
                            continue;
                        }
                    }
                    sources[i] = NONE;
                }
            }
            (Pick::Nth(number, _), Some(present)) => {
                find_nth_excluded_ignore_nulls(
                    present, run, number, is_ties, from, to, h_lo, h_hi, sources,
                );
            }
            (_, Some(present)) => {
                let mut r_cache = LastCache::new(present);
                let mut l_cache = LastCache::new(present);
                for i in 0..len {
                    let pos = run.lo + i;
                    let (f, t, hl, hh) = (from[i], to[i], h_lo[i], h_hi[i]);
                    if t > hh {
                        let c = r_cache.query(t);
                        if c != NONE && c >= hh {
                            sources[i] = c;
                            continue;
                        }
                    }
                    if is_ties && f <= pos && pos < t && present.is_marked(pos) {
                        sources[i] = pos;
                        continue;
                    }
                    if hl > f {
                        let c = l_cache.query(hl);
                        if c != NONE && c >= f {
                            sources[i] = c;
                            continue;
                        }
                    }
                    sources[i] = NONE;
                }
            }
        }
    }
}

/// Monotone incremental `Marks::count_before` cursor for O(1) amortized prefix-count queries.
struct CountCache<'a> {
    present: &'a Marks,
    pos: usize,
    count: usize,
}

impl<'a> CountCache<'a> {
    #[inline(always)]
    fn new(present: &'a Marks) -> Self {
        Self { present, pos: usize::MAX, count: 0 }
    }

    #[inline(always)]
    fn query(&mut self, target: usize) -> usize {
        if target == self.pos {
            return self.count;
        }
        if self.pos == usize::MAX || target < self.pos || target - self.pos > 256 {
            self.count = self.present.count_before(target);
            self.pos = target;
            return self.count;
        }
        let p = self.pos;
        let mut acc = self.count;
        let w0 = p / 64;
        let w1 = target / 64;
        if w0 == w1 {
            let mask = ((1u64 << (target - p)) - 1) << (p % 64);
            acc += (self.present.word(w0) & mask).count_ones() as usize;
        } else {
            acc += (self.present.word(w0) >> (p % 64)).count_ones() as usize;
            let mut w = w0 + 1;
            while w < w1 {
                acc += self.present.word(w).count_ones() as usize;
                w += 1;
            }
            let rem = target % 64;
            if rem > 0 {
                let mask = (1u64 << rem) - 1;
                acc += (self.present.word(w1) & mask).count_ones() as usize;
            }
        }
        self.pos = target;
        self.count = acc;
        acc
    }
}

/// Monotone cached `Marks::position_of` helper: reuses duplicate rank lookups and steps in O(1)
/// via `Marks::next` when rank increments by 1.
struct RankCache<'a> {
    present: &'a Marks,
    rank: usize,
    pos: usize,
}

impl<'a> RankCache<'a> {
    #[inline(always)]
    fn new(present: &'a Marks) -> Self {
        Self { present, rank: usize::MAX, pos: NONE }
    }

    #[inline(always)]
    fn position_of(&mut self, target_rank: usize) -> usize {
        if target_rank == self.rank {
            return self.pos;
        }
        let pos = if self.rank != usize::MAX && target_rank == self.rank + 1 {
            if self.pos == NONE {
                NONE
            } else {
                self.present.next(self.pos + 1)
            }
        } else {
            self.present.position_of(target_rank)
        };
        self.rank = target_rank;
        self.pos = pos;
        pos
    }
}

/// `NTH_VALUE(v, n) IGNORE NULLS` (`n >= 2`, 0-based `number >= 1`) over non-excluded frames.
#[inline(always)]
fn find_nth_ignore_nulls(
    present: &Marks,
    frame: Frame,
    run: Run,
    number: usize,
    from: &[usize],
    to: &[usize],
    sources: &mut [usize],
) {
    let len = from.len();
    if len == 0 {
        return;
    }
    if frame.lo.is_unbounded_preceding() {
        let base = present.count_before(run.start);
        let nth = match base.checked_add(number) {
            Some(rank) => present.position_of(rank),
            None => NONE,
        };
        if nth == NONE {
            sources.fill(NONE);
            return;
        }
        let nth_v = Simd::<usize, 8>::splat(nth);
        let none_v = Simd::<usize, 8>::splat(NONE);
        let mut j = 0;
        while j + 8 <= len {
            let to_v = Simd::<usize, 8>::from_slice(&to[j..j + 8]);
            nth_v
                .simd_lt(to_v)
                .select(nth_v, none_v)
                .copy_to_slice(&mut sources[j..j + 8]);
            j += 8;
        }
        while j < len {
            sources[j] = select_unpredictable(nth < to[j], nth, NONE);
            j += 1;
        }
        return;
    }

    let mut count_f = CountCache::new(present);
    let mut rank_f = RankCache::new(present);
    for i in 0..len {
        let (f, t) = (from[i], to[i]);
        if f >= t {
            sources[i] = NONE;
            continue;
        }
        let c_f = count_f.query(f);
        let cand = match c_f.checked_add(number) {
            Some(rank) => rank_f.position_of(rank),
            None => NONE,
        };
        sources[i] = select_unpredictable(cand != NONE && cand < t, cand, NONE);
    }
}

/// `NTH_VALUE(v, n) IGNORE NULLS` (`n >= 2`, 0-based `number >= 1`) over excluded frames
/// (`EXCLUDE CURRENT ROW`, `EXCLUDE GROUP`, `EXCLUDE TIES`).
#[inline(always)]
#[allow(clippy::too_many_arguments)]
fn find_nth_excluded_ignore_nulls(
    present: &Marks,
    run: Run,
    number: usize,
    is_ties: bool,
    from: &[usize],
    to: &[usize],
    h_lo: &[usize],
    h_hi: &[usize],
    sources: &mut [usize],
) {
    let mut count_f = CountCache::new(present);
    let mut count_hl = CountCache::new(present);
    let mut count_hh = CountCache::new(present);
    let mut rank_l = RankCache::new(present);
    let mut rank_r = RankCache::new(present);
    for i in 0..sources.len() {
        let pos = run.lo + i;
        let (f, t, hl, hh) = (from[i], to[i], h_lo[i], h_hi[i]);
        if f >= t {
            sources[i] = NONE;
            continue;
        }
        let l_cnt = if hl > f {
            let c_f = count_f.query(f);
            let c_hl = count_hl.query(hl);
            let cnt = c_hl - c_f;
            if number < cnt {
                sources[i] = rank_l.position_of(c_f + number);
                continue;
            }
            cnt
        } else {
            0
        };
        let rem = number - l_cnt;
        let m_cnt = usize::from(is_ties && f <= pos && pos < t && present.is_marked(pos));
        if rem < m_cnt {
            sources[i] = pos;
            continue;
        }
        let rem2 = rem - m_cnt;
        if t > hh {
            let c_hh = count_hh.query(hh);
            let cand = match c_hh.checked_add(rem2) {
                Some(rank) => rank_r.position_of(rank),
                None => NONE,
            };
            sources[i] = if cand != NONE && cand < t { cand } else { NONE };
        } else {
            sources[i] = NONE;
        }
    }
}

/// Monotone word-cached `Marks::last_before` query helper.
struct LastCache<'a> {
    present: &'a Marks,
    word_idx: usize,
    word: u64,
    word_prev_last: usize,
    prev_to: usize,
    prev_last: usize,
}

impl<'a> LastCache<'a> {
    #[inline(always)]
    fn new(present: &'a Marks) -> Self {
        Self {
            present,
            word_idx: usize::MAX,
            word: 0,
            word_prev_last: NONE,
            prev_to: usize::MAX,
            prev_last: NONE,
        }
    }

    #[inline(always)]
    fn query(&mut self, t: usize) -> usize {
        if t == self.prev_to {
            return self.prev_last;
        }
        self.prev_to = t;
        if t == 0 {
            self.prev_last = NONE;
            return NONE;
        }
        let pos = t - 1;
        let w = pos / 64;
        let bit = pos % 64;
        if w == self.word_idx {
            let masked = self.word & (!0u64 >> (63 - bit));
            self.prev_last = if masked != 0 {
                w * 64 + (63 - masked.leading_zeros() as usize)
            } else {
                self.word_prev_last
            };
        } else {
            self.prev_last = self.present.last_before(t);
            self.word_idx = w;
            self.word = self.present.word(w);
            self.word_prev_last = if self.prev_last != NONE && self.prev_last / 64 < w {
                self.prev_last
            } else {
                self.present.last_before(w * 64)
            };
        }
        self.prev_last
    }
}

/// Fast `FIRST_VALUE IGNORE NULLS` over sliding frames (`Exclusion::NoOthers`).
#[inline(always)]
fn find_first_ignore_nulls(
    present: &Marks,
    frame: Frame,
    run: Run,
    from: &[usize],
    to: &[usize],
    sources: &mut [usize],
) {
    let len = from.len();
    if len == 0 {
        return;
    }

    // Running frames (`UNBOUNDED PRECEDING`): `from[i] == run.start` for every row -> 1 O(1) lookup!
    if frame.lo.is_unbounded_preceding() {
        let first = present.next(run.start);
        if first == NONE {
            sources.fill(NONE);
            return;
        }
        let first_v = Simd::<usize, 8>::splat(first);
        let none_v = Simd::<usize, 8>::splat(NONE);
        let mut j = 0;
        while j + 8 <= len {
            let to_v = Simd::<usize, 8>::from_slice(&to[j..j + 8]);
            first_v
                .simd_lt(to_v)
                .select(first_v, none_v)
                .copy_to_slice(&mut sources[j..j + 8]);
            j += 8;
        }
        while j < len {
            sources[j] = select_unpredictable(first < to[j], first, NONE);
            j += 1;
        }
        return;
    }

    let mut cached_from = from[0];
    let mut cached_next = present.next(cached_from);
    let none_v = Simd::<usize, 8>::splat(NONE);
    let eight_v = Simd::<i64, 8>::splat(8);

    let mut j = 0;
    while j + 8 <= len {
        let f0 = from[j];
        let f7 = from[j + 7];
        if f0 == f7 {
            // Constant `from` across all 8 rows (partition-start clamp or RANGE/GROUPS tie burst).
            if f0 < cached_from || f0 > cached_next {
                cached_from = f0;
                cached_next = present.next(f0);
            }
            if cached_next == NONE {
                sources[j..j + 8].fill(NONE);
            } else {
                let cand_v = Simd::<usize, 8>::splat(cached_next);
                let to_v = Simd::<usize, 8>::from_slice(&to[j..j + 8]);
                cand_v
                    .simd_lt(to_v)
                    .select(cand_v, none_v)
                    .copy_to_slice(&mut sources[j..j + 8]);
            }
        } else {
            let is_contiguous = (frame.mode == FrameMode::Rows && f0 > run.start && f7 == f0 + 7)
                || (f7 == f0 + 7
                    && Simd::<usize, 8>::from_slice(&from[j..j + 8])
                        .simd_eq(Simd::splat(f0) + IOTA8)
                        .all());
            if is_contiguous {
                // Path 1: Contiguous 8-row run -> 2 KiB FIRST_IN_BYTE LUT + SIMD select (~2 inst/row).
                let byte = present.byte_at(f0);
                let offs = FIRST_IN_BYTE[byte as usize];
                let next_after_i64 = if offs[7] == 8 {
                    let q = f0 + 8;
                    if q < cached_from || q > cached_next {
                        cached_from = f0 + 7; // bit 7 is 0 since offs[7] == 8
                        cached_next = present.next(q);
                    }
                    if cached_next == NONE {
                        i64::MAX
                    } else {
                        cached_next as i64
                    }
                } else {
                    0i64
                };
                let base_v = Simd::<i64, 8>::splat(f0 as i64);
                let next_v = Simd::<i64, 8>::splat(next_after_i64);
                let offs_v = Simd::<i8, 8>::from_array(offs).cast::<i64>();
                let cand = offs_v.simd_lt(eight_v).select(base_v + offs_v, next_v);
                let to_v = Simd::<usize, 8>::from_slice(&to[j..j + 8]).cast::<i64>();
                cand.simd_lt(to_v)
                    .select(cand.cast::<usize>(), none_v)
                    .copy_to_slice(&mut sources[j..j + 8]);
            } else {
                // Path 2: Irregular RANGE/GROUPS chunk -> monotone O(1) cached `Marks::next`.
                for k in 0..8 {
                    let f = from[j + k];
                    if f < cached_from || f > cached_next {
                        cached_from = f;
                        cached_next = present.next(f);
                    }
                    sources[j + k] =
                        select_unpredictable(cached_next < to[j + k], cached_next, NONE);
                }
            }
        }
        j += 8;
    }

    while j < len {
        let f = from[j];
        if f < cached_from || f > cached_next {
            cached_from = f;
            cached_next = present.next(f);
        }
        sources[j] = select_unpredictable(cached_next < to[j], cached_next, NONE);
        j += 1;
    }
}

/// Fast `LAST_VALUE IGNORE NULLS` over sliding frames (`Exclusion::NoOthers`).
#[inline(always)]
fn find_last_ignore_nulls(
    present: &Marks,
    frame: Frame,
    from: &[usize],
    to: &[usize],
    sources: &mut [usize],
) {
    let len = from.len();
    if len == 0 {
        return;
    }

    let none_v = Simd::<usize, 8>::splat(NONE);
    let zero_v = Simd::<i64, 8>::splat(0);

    // Fast path for non-empty ROWS / legacy RANGE frames ending at the physical current row
    // (`to[j] = to[0] + j` with `to[0] >= 1`).
    if matches!(frame.mode, FrameMode::Rows | FrameMode::LegacyTimeRange)
        && frame.hi.is_current_row()
        && !frame.is_statically_empty()
        && to[0] > 0
    {
        let mut prev_last = match present.last_before(to[0] - 1) {
            NONE => -1i64,
            pos => pos as i64,
        };
        let mut j = 0;
        while j + 8 <= len {
            let base = to[j] - 1;
            let byte = present.byte_at(base);
            let offs = LAST_IN_BYTE[byte as usize];
            let base_v = Simd::<i64, 8>::splat(base as i64);
            let prev_v = Simd::<i64, 8>::splat(prev_last);
            let offs_v = Simd::<i8, 8>::from_array(offs).cast::<i64>();
            let cand = offs_v.simd_ge(zero_v).select(base_v + offs_v, prev_v);
            let from_v = Simd::<usize, 8>::from_slice(&from[j..j + 8]).cast::<i64>();
            cand.simd_ge(from_v)
                .select(cand.cast::<usize>(), none_v)
                .copy_to_slice(&mut sources[j..j + 8]);
            // Advance `prev_last` in GPR from `byte` to break the vector->GPR->vector carry stall.
            let next_last = base as i64 + (7 - byte.leading_zeros() as i64);
            prev_last = select_unpredictable(byte == 0, prev_last, next_last);
            j += 8;
        }
        while j < len {
            let pos = to[j] - 1;
            if present.is_marked(pos) {
                prev_last = pos as i64;
            }
            sources[j] =
                select_unpredictable(prev_last >= from[j] as i64, prev_last as usize, NONE);
            j += 1;
        }
        return;
    }

    // General sliding frames: chunk-level contiguous Byte-LUT + monotone word cache.
    let mut cache = LastCache::new(present);

    let mut j = 0;
    while j + 8 <= len {
        let t0 = to[j];
        let t7 = to[j + 7];
        if t0 == t7 {
            let last = cache.query(t0);
            let last_i64 = if last == NONE { -1i64 } else { last as i64 };
            let cand_v = Simd::<i64, 8>::splat(last_i64);
            let from_v = Simd::<usize, 8>::from_slice(&from[j..j + 8]).cast::<i64>();
            cand_v
                .simd_ge(from_v)
                .select(Simd::splat(last), none_v)
                .copy_to_slice(&mut sources[j..j + 8]);
        } else if t0 > 0
            && t7 == t0 + 7
            && Simd::<usize, 8>::from_slice(&to[j..j + 8])
                .simd_eq(Simd::splat(t0) + IOTA8)
                .all()
        {
            let base = t0 - 1;
            let before = cache.query(base);
            let prev_last = if before == NONE { -1i64 } else { before as i64 };
            let byte = present.byte_at(base);
            let offs = LAST_IN_BYTE[byte as usize];
            let base_v = Simd::<i64, 8>::splat(base as i64);
            let prev_v = Simd::<i64, 8>::splat(prev_last);
            let offs_v = Simd::<i8, 8>::from_array(offs).cast::<i64>();
            let cand = offs_v.simd_ge(zero_v).select(base_v + offs_v, prev_v);
            let from_v = Simd::<usize, 8>::from_slice(&from[j..j + 8]).cast::<i64>();
            cand.simd_ge(from_v)
                .select(cand.cast::<usize>(), none_v)
                .copy_to_slice(&mut sources[j..j + 8]);
            let next_last = base as i64 + (7 - byte.leading_zeros() as i64);
            let last_after = select_unpredictable(byte == 0, prev_last, next_last);
            cache.prev_to = t7;
            cache.prev_last = if last_after < 0 {
                NONE
            } else {
                last_after as usize
            };
        } else {
            for k in 0..8 {
                let last = cache.query(to[j + k]);
                sources[j + k] =
                    select_unpredictable(last != NONE && last >= from[j + k], last, NONE);
            }
        }
        j += 8;
    }

    while j < len {
        let last = cache.query(to[j]);
        sources[j] = select_unpredictable(last != NONE && last >= from[j], last, NONE);
        j += 1;
    }
}

/// Fixed-width types with tier-dispatched 64-element SIMD non-NULL bitmask packers.
trait Pack64: Value + Nullable {
    fn pack64<S: IsaSimd>(simd: S, chunk: &[Self; 64]) -> u64;
}

impl Pack64 for i8 {
    #[inline(always)]
    fn pack64<S: IsaSimd>(simd: S, chunk: &[Self; 64]) -> u64 {
        // SAFETY: `[i8; 64]` and `[u8; 64]` share size, alignment, and valid bit patterns.
        let raw = unsafe { &*(chunk.as_ptr() as *const [u8; 64]) };
        simd.ne_mask_u8_64(raw, i8::MIN as u8)
    }
}

impl Pack64 for i16 {
    #[inline(always)]
    fn pack64<S: IsaSimd>(simd: S, chunk: &[Self; 64]) -> u64 {
        // SAFETY: `[i16; 64]` and `[u16; 64]` share size, alignment, and valid bit patterns.
        let raw = unsafe { &*(chunk.as_ptr() as *const [u16; 64]) };
        simd.ne_mask_u16_64(raw, i16::MIN as u16)
    }
}

impl Pack64 for f32 {
    #[inline(always)]
    fn pack64<S: IsaSimd>(simd: S, chunk: &[Self; 64]) -> u64 {
        simd.non_null_mask_f32_64(chunk)
    }
}

impl Pack64 for f64 {
    #[inline(always)]
    fn pack64<S: IsaSimd>(simd: S, chunk: &[Self; 64]) -> u64 {
        simd.non_null_mask_f64_64(chunk)
    }
}

impl Pack64 for i32 {
    #[inline(always)]
    fn pack64<S: IsaSimd>(simd: S, chunk: &[Self; 64]) -> u64 {
        simd.non_null_mask_i32_64(chunk)
    }
}

impl Pack64 for i64 {
    #[inline(always)]
    fn pack64<S: IsaSimd>(simd: S, chunk: &[Self; 64]) -> u64 {
        simd.non_null_mask_i64_64(chunk)
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::allocator::TestAllocatorState;
    use crate::kernel::simd::Isa;
    use crate::kernel::sort::run::Loop;

    #[test]
    fn find_last_ignore_nulls_matches_scalar_across_tiers() {
        let tas = TestAllocatorState::new();
        let alloc = tas.allocator();
        let len = 140usize;
        // Include: all-null prefix, isolated bits across word boundaries (63/64), empty byte runs,
        // dense byte (0xFF), alternating bits.
        let patterns: Vec<Vec<usize>> = vec![
            vec![],
            (0..len).collect(),
            vec![0, 1, 7, 8, 15, 31, 32, 63, 64, 65, 95, 96, 127, 128, 139],
            vec![5, 40, 41, 42, 100, 130],
            (0..len).filter(|&i| (i / 8) % 3 == 1).collect(),
        ];

        for present_positions in &patterns {
            let marks = Marks::of(len, present_positions.iter().copied(), &alloc).unwrap();
            let oracle_last = |lo: usize, hi: usize| -> usize {
                present_positions
                    .iter()
                    .copied()
                    .rev()
                    .find(|&p| p >= lo && p < hi)
                    .unwrap_or(NONE)
            };

            for &(frame_hi, win) in &[(0i64, 1usize), (0, 5), (0, 20), (0, 140), (3, 7), (-2, 10)] {
                let frame = Frame::from_legacy(false, -(win as i64), frame_hi, false).unwrap();
                for count in [0, 1, 7, 8, 9, 16, 31, 64, 73, len] {
                    let from: Vec<usize> = (0..count).map(|i| i.saturating_sub(win)).collect();
                    let to: Vec<usize> = (0..count)
                        .map(|i| {
                            if frame_hi == 0 {
                                i + 1
                            } else if frame_hi > 0 {
                                (i + 1 + frame_hi as usize).min(len)
                            } else {
                                (i + 1).saturating_sub((-frame_hi) as usize)
                            }
                        })
                        .collect();
                    for tier in Isa::ALL.iter().filter_map(|&isa| Tier::new(isa).ok()) {
                        let mut out = vec![0xDEAD; count];
                        dispatch(
                            tier,
                            Loop(
                                #[inline(always)]
                                || find_last_ignore_nulls(&marks, frame, &from, &to, &mut out),
                            ),
                        );
                        for i in 0..count {
                            assert_eq!(
                                out[i],
                                oracle_last(from[i], to[i]),
                                "{}: hi={frame_hi} win={win} count={count} i={i} from={} to={}",
                                tier.isa().name(),
                                from[i],
                                to[i]
                            );
                        }
                    }
                }
            }
        }
    }

    #[test]
    fn pack64_decimal8_and_decimal16_match_scalar_across_tiers() {
        struct CheckI8([i8; 64]);
        impl SimdTask for CheckI8 {
            type Output = u64;
            #[inline(always)]
            fn run<S: IsaSimd>(self, simd: S) -> u64 {
                i8::pack64(simd, &self.0)
            }
        }
        struct CheckI16([i16; 64]);
        impl SimdTask for CheckI16 {
            type Output = u64;
            #[inline(always)]
            fn run<S: IsaSimd>(self, simd: S) -> u64 {
                i16::pack64(simd, &self.0)
            }
        }

        let patterns_i8: [[i8; 64]; 4] = [
            [i8::MIN; 64],
            [0i8; 64],
            std::array::from_fn(|i| match i % 5 {
                0 => i8::MIN,
                1 => i8::MIN + 1,
                2 => 0,
                3 => -1,
                _ => i8::MAX,
            }),
            std::array::from_fn(|i| {
                if i == 0 || i == 31 || i == 32 || i == 63 {
                    i8::MIN
                } else {
                    (i as i8).wrapping_sub(20)
                }
            }),
        ];
        for arr in patterns_i8 {
            let expected = bits_of(arr.iter().map(|v| !v.is_null()));
            for tier in Isa::ALL.iter().filter_map(|&isa| Tier::new(isa).ok()) {
                assert_eq!(
                    dispatch(tier, CheckI8(arr)),
                    expected,
                    "i8 pack64 mismatch on {}",
                    tier.isa().name()
                );
            }
        }

        let patterns_i16: [[i16; 64]; 4] = [
            [i16::MIN; 64],
            [0i16; 64],
            std::array::from_fn(|i| match i % 5 {
                0 => i16::MIN,
                1 => i16::MIN + 1,
                2 => 0,
                3 => -1,
                _ => i16::MAX,
            }),
            std::array::from_fn(|i| {
                if i == 0 || i == 15 || i == 16 || i == 47 || i == 63 {
                    i16::MIN
                } else {
                    (i as i16 * 137).wrapping_sub(4000)
                }
            }),
        ];
        for arr in patterns_i16 {
            let expected = bits_of(arr.iter().map(|v| !v.is_null()));
            for tier in Isa::ALL.iter().filter_map(|&isa| Tier::new(isa).ok()) {
                assert_eq!(
                    dispatch(tier, CheckI16(arr)),
                    expected,
                    "i16 pack64 mismatch on {}",
                    tier.isa().name()
                );
            }
        }

        struct CheckF32([f32; 64]);
        impl SimdTask for CheckF32 {
            type Output = u64;
            #[inline(always)]
            fn run<S: IsaSimd>(self, simd: S) -> u64 {
                f32::pack64(simd, &self.0)
            }
        }
        let patterns_f32: [[f32; 64]; 4] = [
            [f32::NAN; 64],
            [0.0f32; 64],
            std::array::from_fn(|i| match i % 6 {
                0 => f32::NAN,
                1 => f32::INFINITY,
                2 => f32::NEG_INFINITY,
                3 => -0.0,
                4 => f32::MIN_POSITIVE,
                _ => (i as f32) * -1.25,
            }),
            std::array::from_fn(|i| {
                if i == 0 || i == 15 || i == 16 || i == 31 || i == 48 || i == 63 {
                    f32::INFINITY
                } else {
                    (i as f32) + 0.5
                }
            }),
        ];
        for arr in patterns_f32 {
            let expected = bits_of(arr.iter().map(|v| !v.is_null()));
            for tier in Isa::ALL.iter().filter_map(|&isa| Tier::new(isa).ok()) {
                assert_eq!(
                    dispatch(tier, CheckF32(arr)),
                    expected,
                    "f32 pack64 mismatch on {}",
                    tier.isa().name()
                );
            }
        }
    }
}
