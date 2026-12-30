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

//! Tier 2 SQL:2011 generic single-expression `RANGE` framing (`FrameMode::Range` with value
//! offsets).
//!
//! Supports all QuestDB numeric and temporal ORDER BY column types (`BYTE`, `SHORT`, `INT`,
//! `LONG`, `DATE`, `TIMESTAMP`, `TIMESTAMP_NS`, `FLOAT`, `DOUBLE`, `DECIMAL8..=DECIMAL256`)
//! under both `ASC`/`DESC` and `NULLS FIRST`/`NULLS LAST`:
//!
//! - `BYTE`, `SHORT`, `DECIMAL8`, `DECIMAL16`, `INT`, `DECIMAL32`: 16-lane `i32x16` SIMD.
//! - `LONG`, `DATE`, `TIMESTAMP`, `TIMESTAMP_NS`, `DECIMAL64`: 8-lane `i64x8` SIMD.
//! - `FLOAT` (widened losslessly to `f64` with 64-bit `f64` FFI offsets), `DOUBLE`: 8-lane
//!   `f64x8` SIMD.
//! - `DECIMAL128`, `DECIMAL256`: O(1) per-partition narrow-to-`i64x8` SIMD fast path when
//!   partition endpoints fit in `i64`, with full 128-bit/256-bit Path A/0 + gallop fallback.
//!
//! Every SIMD loop is closure-free so `#[target_feature]` functions inline cleanly with zero
//! fallback stubs across AVX-512, AVX2, SSE2, NEON, and Scalar.

use super::{Bound, BoundKind, BoundOffset, Frame, CLOSE, LANES, SPAN};
use crate::allocator::{AcVec, QdbAllocator};
use crate::kernel::agg::types::{Decimal128, Decimal256};
use crate::kernel::error::{KernelError, KernelResult};
use crate::kernel::expr::ops::decimal::wide::{I256, U256};
use crate::kernel::expr::types::{tag, SqlType};
use crate::kernel::simd::{dispatch, Simd as IsaSimd, SimdTask, Tier};
use crate::kernel::window::marks::NONE;
use crate::kernel::window::memory::{Cells, Order, Stretch};
use crate::kernel::window::{RangeColumn, Run};
use std::ops::Range;
use std::simd::cmp::SimdPartialOrd;
use std::simd::num::{SimdInt, SimdUint};
use std::simd::{f64x8, i32x16, i64x8, mask32x16, mask64x8, u64x8, Simd};

const LANES16: usize = 16;

const I256_NULL: I256 = I256 { hi: i128::MIN, lo: 0 };
const U256_MAX: U256 = U256 { hi: u128::MAX, lo: u128::MAX };

/// Narrow integer physical storage widened to `i32` for 16-lane `i32x16` SIMD.
#[derive(Copy, Clone, Debug, PartialEq, Eq)]
enum NarrowInt {
    /// `BYTE` (`i8`), no NULL sentinel (`-128` is a real value).
    Byte,
    /// `SHORT` (`i16`), no NULL sentinel (`-32768` is a real value).
    Short,
    /// `DECIMAL8` (`i8`), NULL = `i8::MIN`.
    Dec8,
    /// `DECIMAL16` (`i16`), NULL = `i16::MIN`.
    Dec16,
    /// `INT` / `DECIMAL32` (`i32`), NULL = `i32::MIN`.
    Int,
}

impl NarrowInt {
    #[inline(always)]
    const fn has_null(self) -> bool {
        !matches!(self, Self::Byte | Self::Short)
    }

    #[inline(always)]
    const fn max_in_domain_diff(self) -> u64 {
        match self {
            Self::Byte => 255,
            Self::Dec8 => 254,
            Self::Short => 65_535,
            Self::Dec16 => 65_534,
            Self::Int => (u32::MAX - 1) as u64,
        }
    }

    /// Reads one value at `row` as `i32`, returning `(val, is_null)`.
    ///
    /// # Safety
    /// `row` holds a readable value of the storage type in `cells`.
    #[inline(always)]
    unsafe fn read_i32(self, cells: Cells, row: usize) -> (i32, bool) {
        // SAFETY: forwarded to the caller.
        unsafe {
            match self {
                Self::Byte => (cells.read::<i8>(row) as i32, false),
                Self::Short => (cells.read::<i16>(row) as i32, false),
                Self::Dec8 => {
                    let v = cells.read::<i8>(row);
                    (v as i32, v == i8::MIN)
                }
                Self::Dec16 => {
                    let v = cells.read::<i16>(row);
                    (v as i32, v == i16::MIN)
                }
                Self::Int => {
                    let v = cells.read::<i32>(row);
                    (v, v == i32::MIN)
                }
            }
        }
    }
}

/// Cached non-NULL and NULL regions of the current partition.
#[derive(Copy, Clone)]
struct PartitionLayout {
    part_start: usize,
    v_start: usize,
    v_end: usize,
    n_start: usize,
    n_end: usize,
    /// For `Dec128`/`Dec256`: whether all non-NULL values in `[v_start, v_end)` fit in
    /// `[i64::MIN + 1, i64::MAX]`.
    fits_i64: bool,
}

impl PartitionLayout {
    const EMPTY: Self = Self {
        part_start: NONE,
        v_start: 0,
        v_end: 0,
        n_start: 0,
        n_end: 0,
        fits_i64: false,
    };
}

/// Per-edge cursor state shared across pieces of a task.
struct Cursor {
    /// Partition `run.start` that `next` belongs to, or `NONE`.
    part_start: usize,
    /// Monotone absolute position inside `[v_start, v_end]`.
    next: usize,
}

impl Cursor {
    const EMPTY: Self = Self { part_start: NONE, next: 0 };
}

/// Typed backing buffers and edge cursors for one SQL:2011 value-offset `RANGE` frame.
enum TypedRange {
    I32 {
        storage: NarrowInt,
        near_stretch: Stretch,
        lo_stretch: Stretch,
        hi_stretch: Stretch,
        near_buf: AcVec<i32>,
        lo_buf: AcVec<i32>,
        hi_buf: AcVec<i32>,
    },
    F32 {
        near_buf: AcVec<f64>,
        lo_buf: AcVec<f64>,
        hi_buf: AcVec<f64>,
    },
    I64 {
        near: Stretch,
        lo: Stretch,
        hi: Stretch,
    },
    F64 {
        near: Stretch,
        lo: Stretch,
        hi: Stretch,
    },
    Dec128 {
        near_wide: AcVec<i128>,
        lo_wide: AcVec<i128>,
        hi_wide: AcVec<i128>,
        near_narrow: AcVec<i64>,
        lo_narrow: AcVec<i64>,
        hi_narrow: AcVec<i64>,
    },
    Dec256 {
        near_wide: AcVec<I256>,
        lo_wide: AcVec<I256>,
        hi_wide: AcVec<I256>,
        near_narrow: AcVec<i64>,
        lo_narrow: AcVec<i64>,
        hi_narrow: AcVec<i64>,
    },
}

/// Evaluates a SQL:2011 value-offset `RANGE` frame across pieces of a task.
pub(crate) struct SqlRangeEdges {
    col: RangeColumn,
    frame: Frame,
    non_null_empty: bool,
    clamp_inverted: bool,
    layout: PartitionLayout,
    lo_cursor: Cursor,
    hi_cursor: Cursor,
    typed: TypedRange,
}

/// Returns whether `ty` is a supported Tier 2 SQL:2011 value-offset `RANGE` ORDER BY type.
pub(crate) const fn is_supported_range_type(ty: SqlType) -> bool {
    matches!(
        ty.tag(),
        tag::BYTE
            | tag::SHORT
            | tag::INT
            | tag::LONG
            | tag::DATE
            | tag::TIMESTAMP
            | tag::FLOAT
            | tag::DOUBLE
            | tag::DECIMAL8
            | tag::DECIMAL16
            | tag::DECIMAL32
            | tag::DECIMAL64
            | tag::DECIMAL128
            | tag::DECIMAL256
    )
}

/// Returns whether the bounds are inverted (`lo > hi`).
/// For exact integer/decimal types, non-NULL rows are always empty; for `FLOAT`/`DOUBLE`,
/// IEEE-754 absorption (`-1e30 - 1.0 == -1e30 - 5.0`) can still yield non-empty matches,
/// so both edges run and any `to < from` entries are clamped to empty.
fn bounds_are_inverted(frame: Frame, ty: SqlType) -> bool {
    match (frame.lo.kind, frame.hi.kind) {
        (BoundKind::CurrentRow, BoundKind::Preceding)
        | (BoundKind::Following, BoundKind::Preceding)
        | (BoundKind::Following, BoundKind::CurrentRow) => true,
        (BoundKind::Preceding, BoundKind::Preceding) => {
            cmp_offsets(frame.lo.offset, frame.hi.offset, ty).is_lt()
        }
        (BoundKind::Following, BoundKind::Following) => {
            cmp_offsets(frame.lo.offset, frame.hi.offset, ty).is_gt()
        }
        _ => false,
    }
}

#[inline(always)]
fn cmp_offsets(a: BoundOffset, b: BoundOffset, ty: SqlType) -> std::cmp::Ordering {
    match ty.tag() {
        tag::FLOAT | tag::DOUBLE => a.as_f64().total_cmp(&b.as_f64()),
        _ => a.cmp_u256(b),
    }
}

impl SqlRangeEdges {
    pub(crate) fn new(
        frame: Frame,
        col: RangeColumn,
        allocator: &QdbAllocator,
    ) -> KernelResult<Self> {
        let frame = frame.validate_for_type(Some(col.ty))?;
        let cells = col.cells;
        let typed = match col.ty.tag() {
            tag::BYTE => TypedRange::I32 {
                storage: NarrowInt::Byte,
                near_stretch: Stretch::new(cells, allocator)?,
                lo_stretch: Stretch::new(cells, allocator)?,
                hi_stretch: Stretch::new(cells, allocator)?,
                near_buf: AcVec::new_in(allocator.clone()),
                lo_buf: AcVec::new_in(allocator.clone()),
                hi_buf: AcVec::new_in(allocator.clone()),
            },
            tag::SHORT => TypedRange::I32 {
                storage: NarrowInt::Short,
                near_stretch: Stretch::new(cells, allocator)?,
                lo_stretch: Stretch::new(cells, allocator)?,
                hi_stretch: Stretch::new(cells, allocator)?,
                near_buf: AcVec::new_in(allocator.clone()),
                lo_buf: AcVec::new_in(allocator.clone()),
                hi_buf: AcVec::new_in(allocator.clone()),
            },
            tag::DECIMAL8 => TypedRange::I32 {
                storage: NarrowInt::Dec8,
                near_stretch: Stretch::new(cells, allocator)?,
                lo_stretch: Stretch::new(cells, allocator)?,
                hi_stretch: Stretch::new(cells, allocator)?,
                near_buf: AcVec::new_in(allocator.clone()),
                lo_buf: AcVec::new_in(allocator.clone()),
                hi_buf: AcVec::new_in(allocator.clone()),
            },
            tag::DECIMAL16 => TypedRange::I32 {
                storage: NarrowInt::Dec16,
                near_stretch: Stretch::new(cells, allocator)?,
                lo_stretch: Stretch::new(cells, allocator)?,
                hi_stretch: Stretch::new(cells, allocator)?,
                near_buf: AcVec::new_in(allocator.clone()),
                lo_buf: AcVec::new_in(allocator.clone()),
                hi_buf: AcVec::new_in(allocator.clone()),
            },
            tag::INT | tag::DECIMAL32 => TypedRange::I32 {
                storage: NarrowInt::Int,
                near_stretch: Stretch::new(cells, allocator)?,
                lo_stretch: Stretch::new(cells, allocator)?,
                hi_stretch: Stretch::new(cells, allocator)?,
                near_buf: AcVec::new_in(allocator.clone()),
                lo_buf: AcVec::new_in(allocator.clone()),
                hi_buf: AcVec::new_in(allocator.clone()),
            },
            tag::FLOAT => TypedRange::F32 {
                near_buf: AcVec::new_in(allocator.clone()),
                lo_buf: AcVec::new_in(allocator.clone()),
                hi_buf: AcVec::new_in(allocator.clone()),
            },
            tag::LONG | tag::DATE | tag::TIMESTAMP | tag::DECIMAL64 => TypedRange::I64 {
                near: Stretch::new(cells, allocator)?,
                lo: Stretch::new(cells, allocator)?,
                hi: Stretch::new(cells, allocator)?,
            },
            tag::DOUBLE => TypedRange::F64 {
                near: Stretch::new(cells, allocator)?,
                lo: Stretch::new(cells, allocator)?,
                hi: Stretch::new(cells, allocator)?,
            },
            tag::DECIMAL128 => TypedRange::Dec128 {
                near_wide: AcVec::new_in(allocator.clone()),
                lo_wide: AcVec::new_in(allocator.clone()),
                hi_wide: AcVec::new_in(allocator.clone()),
                near_narrow: AcVec::new_in(allocator.clone()),
                lo_narrow: AcVec::new_in(allocator.clone()),
                hi_narrow: AcVec::new_in(allocator.clone()),
            },
            tag::DECIMAL256 => TypedRange::Dec256 {
                near_wide: AcVec::new_in(allocator.clone()),
                lo_wide: AcVec::new_in(allocator.clone()),
                hi_wide: AcVec::new_in(allocator.clone()),
                near_narrow: AcVec::new_in(allocator.clone()),
                lo_narrow: AcVec::new_in(allocator.clone()),
                hi_narrow: AcVec::new_in(allocator.clone()),
            },
            _ => {
                return Err(KernelError::invalid(format!(
                    "RANGE frame offset is not supported for ORDER BY type {}",
                    col.ty
                )));
            }
        };
        let inverted = bounds_are_inverted(frame, col.ty);
        let is_float = matches!(col.ty.tag(), tag::FLOAT | tag::DOUBLE);
        let non_null_empty = inverted && !is_float;
        let clamp_inverted = inverted && is_float;
        Ok(Self {
            col,
            frame,
            non_null_empty,
            clamp_inverted,
            layout: PartitionLayout::EMPTY,
            lo_cursor: Cursor::EMPTY,
            hi_cursor: Cursor::EMPTY,
            typed,
        })
    }

    /// Writes `[from[i], to[i])` for every position in `run`.
    ///
    /// # Safety
    /// Every row in `order` has a readable value of `self.col.ty` in `self.col.cells`.
    pub(crate) unsafe fn fill(
        &mut self,
        tier: Tier,
        order: Order,
        run: Run,
        from: &mut [usize],
        to: &mut [usize],
    ) -> KernelResult<()> {
        if from.is_empty() {
            return Ok(());
        }
        // Compute/cache NULL vs non-NULL split once per partition.
        if self.layout.part_start != run.start {
            // SAFETY: forwarded to the caller.
            self.layout = unsafe { self.compute_layout(order, run) };
        }
        let layout = self.layout;

        // 1. Fill NULL rows in `[n_start, n_end) ∩ [run.lo, run.hi)`.
        let nl = run.lo.max(layout.n_start);
        let nh = run.hi.min(layout.n_end);
        if nl < nh {
            let sl = nl - run.lo..nh - run.lo;
            let nf = if self.frame.lo.is_unbounded_preceding() {
                run.start
            } else {
                layout.n_start
            };
            let nt = if self.frame.hi.is_unbounded_following() {
                run.end
            } else {
                layout.n_end
            };
            from[sl.clone()].fill(nf);
            to[sl].fill(nt);
        }

        // 2. Fill non-NULL rows in `[v_start, v_end) ∩ [run.lo, run.hi)`.
        let vl = run.lo.max(layout.v_start);
        let vh = run.hi.min(layout.v_end);
        if vl >= vh {
            return Ok(());
        }
        let sl = vl - run.lo..vh - run.lo;
        let v_from = &mut from[sl.clone()];
        let v_to = &mut to[sl];
        if self.non_null_empty {
            v_from.fill(layout.v_start);
            v_to.fill(layout.v_start);
            return Ok(());
        }

        let lo_bound = self.frame.lo;
        let hi_bound = self.frame.hi;
        let col = self.col;

        if lo_bound.is_unbounded_preceding() {
            v_from.fill(run.start);
        }
        if hi_bound.is_unbounded_following() {
            v_to.fill(run.end);
        }
        if lo_bound.is_unbounded_preceding() && hi_bound.is_unbounded_following() {
            return Ok(());
        }

        // SAFETY: forwarded to the caller.
        unsafe {
            match &mut self.typed {
                TypedRange::I32 {
                    storage,
                    near_stretch,
                    lo_stretch,
                    hi_stretch,
                    near_buf,
                    lo_buf,
                    hi_buf,
                } => {
                    let storage = *storage;
                    if storage == NarrowInt::Int {
                        near_stretch.load::<i32>(order, vl..vh)?;
                        let nows = near_stretch.values::<i32>();
                        if !lo_bound.is_unbounded_preceding() {
                            dispatch_i32_edge::<false>(
                                tier,
                                col,
                                storage,
                                order,
                                run.start,
                                layout,
                                vl,
                                nows,
                                lo_bound,
                                &mut self.lo_cursor,
                                lo_stretch,
                                lo_buf,
                                v_from,
                            )?;
                        }
                        if !hi_bound.is_unbounded_following() {
                            dispatch_i32_edge::<true>(
                                tier,
                                col,
                                storage,
                                order,
                                run.start,
                                layout,
                                vl,
                                nows,
                                hi_bound,
                                &mut self.hi_cursor,
                                hi_stretch,
                                hi_buf,
                                v_to,
                            )?;
                        }
                    } else {
                        gather_narrow_i32(col.cells, storage, order, vl..vh, near_buf)?;
                        let nows = &near_buf[..vh - vl];
                        if !lo_bound.is_unbounded_preceding() {
                            dispatch_i32_edge::<false>(
                                tier,
                                col,
                                storage,
                                order,
                                run.start,
                                layout,
                                vl,
                                nows,
                                lo_bound,
                                &mut self.lo_cursor,
                                lo_stretch,
                                lo_buf,
                                v_from,
                            )?;
                        }
                        if !hi_bound.is_unbounded_following() {
                            dispatch_i32_edge::<true>(
                                tier,
                                col,
                                storage,
                                order,
                                run.start,
                                layout,
                                vl,
                                nows,
                                hi_bound,
                                &mut self.hi_cursor,
                                hi_stretch,
                                hi_buf,
                                v_to,
                            )?;
                        }
                    }
                }
                TypedRange::F32 { near_buf, lo_buf, hi_buf } => {
                    gather_f32_as_f64(col.cells, order, vl..vh, near_buf)?;
                    let nows = &near_buf[..vh - vl];
                    if !lo_bound.is_unbounded_preceding() {
                        dispatch_f32_as_f64_edge::<false>(
                            tier,
                            col,
                            order,
                            run.start,
                            layout,
                            vl,
                            nows,
                            lo_bound,
                            &mut self.lo_cursor,
                            lo_buf,
                            v_from,
                        )?;
                    }
                    if !hi_bound.is_unbounded_following() {
                        dispatch_f32_as_f64_edge::<true>(
                            tier,
                            col,
                            order,
                            run.start,
                            layout,
                            vl,
                            nows,
                            hi_bound,
                            &mut self.hi_cursor,
                            hi_buf,
                            v_to,
                        )?;
                    }
                }
                TypedRange::I64 { near, lo, hi } => {
                    near.load::<i64>(order, vl..vh)?;
                    let nows = near.values::<i64>();
                    if !lo_bound.is_unbounded_preceding() {
                        dispatch_i64_edge::<false>(
                            tier,
                            col,
                            order,
                            run.start,
                            layout,
                            vl,
                            nows,
                            lo_bound,
                            &mut self.lo_cursor,
                            lo,
                            v_from,
                        )?;
                    }
                    if !hi_bound.is_unbounded_following() {
                        dispatch_i64_edge::<true>(
                            tier,
                            col,
                            order,
                            run.start,
                            layout,
                            vl,
                            nows,
                            hi_bound,
                            &mut self.hi_cursor,
                            hi,
                            v_to,
                        )?;
                    }
                }
                TypedRange::F64 { near, lo, hi } => {
                    near.load::<f64>(order, vl..vh)?;
                    let nows = near.values::<f64>();
                    if !lo_bound.is_unbounded_preceding() {
                        dispatch_f64_edge::<false>(
                            tier,
                            col,
                            order,
                            run.start,
                            layout,
                            vl,
                            nows,
                            lo_bound,
                            &mut self.lo_cursor,
                            lo,
                            v_from,
                        )?;
                    }
                    if !hi_bound.is_unbounded_following() {
                        dispatch_f64_edge::<true>(
                            tier,
                            col,
                            order,
                            run.start,
                            layout,
                            vl,
                            nows,
                            hi_bound,
                            &mut self.hi_cursor,
                            hi,
                            v_to,
                        )?;
                    }
                }
                TypedRange::Dec128 {
                    near_wide,
                    lo_wide,
                    hi_wide,
                    near_narrow,
                    lo_narrow,
                    hi_narrow,
                } => {
                    if layout.fits_i64 {
                        gather_dec128_as_i64(col.cells, order, vl..vh, near_narrow)?;
                        let nows = &near_narrow[..vh - vl];
                        if !lo_bound.is_unbounded_preceding() {
                            dispatch_dec_narrow_i64_edge::<false, false>(
                                tier,
                                col,
                                order,
                                run.start,
                                layout,
                                vl,
                                nows,
                                lo_bound,
                                &mut self.lo_cursor,
                                lo_narrow,
                                v_from,
                            )?;
                        }
                        if !hi_bound.is_unbounded_following() {
                            dispatch_dec_narrow_i64_edge::<true, false>(
                                tier,
                                col,
                                order,
                                run.start,
                                layout,
                                vl,
                                nows,
                                hi_bound,
                                &mut self.hi_cursor,
                                hi_narrow,
                                v_to,
                            )?;
                        }
                    } else {
                        gather_dec128(col.cells, order, vl..vh, near_wide)?;
                        let nows = &near_wide[..vh - vl];
                        if !lo_bound.is_unbounded_preceding() {
                            dispatch_i128_edge::<false>(
                                col,
                                order,
                                run.start,
                                layout,
                                vl,
                                nows,
                                lo_bound,
                                &mut self.lo_cursor,
                                lo_wide,
                                v_from,
                            )?;
                        }
                        if !hi_bound.is_unbounded_following() {
                            dispatch_i128_edge::<true>(
                                col,
                                order,
                                run.start,
                                layout,
                                vl,
                                nows,
                                hi_bound,
                                &mut self.hi_cursor,
                                hi_wide,
                                v_to,
                            )?;
                        }
                    }
                }
                TypedRange::Dec256 {
                    near_wide,
                    lo_wide,
                    hi_wide,
                    near_narrow,
                    lo_narrow,
                    hi_narrow,
                } => {
                    if layout.fits_i64 {
                        gather_dec256_as_i64(col.cells, order, vl..vh, near_narrow)?;
                        let nows = &near_narrow[..vh - vl];
                        if !lo_bound.is_unbounded_preceding() {
                            dispatch_dec_narrow_i64_edge::<false, true>(
                                tier,
                                col,
                                order,
                                run.start,
                                layout,
                                vl,
                                nows,
                                lo_bound,
                                &mut self.lo_cursor,
                                lo_narrow,
                                v_from,
                            )?;
                        }
                        if !hi_bound.is_unbounded_following() {
                            dispatch_dec_narrow_i64_edge::<true, true>(
                                tier,
                                col,
                                order,
                                run.start,
                                layout,
                                vl,
                                nows,
                                hi_bound,
                                &mut self.hi_cursor,
                                hi_narrow,
                                v_to,
                            )?;
                        }
                    } else {
                        gather_dec256(col.cells, order, vl..vh, near_wide)?;
                        let nows = &near_wide[..vh - vl];
                        if !lo_bound.is_unbounded_preceding() {
                            dispatch_i256_edge::<false>(
                                col,
                                order,
                                run.start,
                                layout,
                                vl,
                                nows,
                                lo_bound,
                                &mut self.lo_cursor,
                                lo_wide,
                                v_from,
                            )?;
                        }
                        if !hi_bound.is_unbounded_following() {
                            dispatch_i256_edge::<true>(
                                col,
                                order,
                                run.start,
                                layout,
                                vl,
                                nows,
                                hi_bound,
                                &mut self.hi_cursor,
                                hi_wide,
                                v_to,
                            )?;
                        }
                    }
                }
            }
        }
        if self.clamp_inverted {
            for (f, t) in v_from.iter_mut().zip(v_to.iter_mut()) {
                if *t < *f {
                    *t = *f;
                }
            }
        }
        Ok(())
    }

    /// Computes `[v_start, v_end)`, `[n_start, n_end)`, and `fits_i64` once per partition.
    ///
    /// # Safety
    /// Every position in `run.start..run.end` has a readable value of `self.col.ty`.
    #[cold]
    unsafe fn compute_layout(&self, order: Order, run: Run) -> PartitionLayout {
        let cells = self.col.cells;
        let is_nulls_first = self.col.is_nulls_first;
        let has_null = match &self.typed {
            TypedRange::I32 { storage, .. } => storage.has_null(),
            _ => true,
        };
        if !has_null || run.start == run.end {
            return PartitionLayout {
                part_start: run.start,
                v_start: run.start,
                v_end: run.end,
                n_start: run.start,
                n_end: run.start,
                fits_i64: false,
            };
        }

        // SAFETY: forwarded to the caller.
        let (v_start, v_end, n_start, n_end) = unsafe {
            if is_nulls_first {
                if !self.is_null_at(cells, order, run.start) {
                    (run.start, run.end, run.start, run.start)
                } else if self.is_null_at(cells, order, run.end - 1) {
                    (run.end, run.end, run.start, run.end)
                } else {
                    let mut lo = run.start + 1;
                    let mut hi = run.end;
                    while lo < hi {
                        let mid = lo + ((hi - lo) >> 1);
                        if self.is_null_at(cells, order, mid) {
                            lo = mid + 1;
                        } else {
                            hi = mid;
                        }
                    }
                    (lo, run.end, run.start, lo)
                }
            } else if !self.is_null_at(cells, order, run.end - 1) {
                (run.start, run.end, run.end, run.end)
            } else if self.is_null_at(cells, order, run.start) {
                (run.start, run.start, run.start, run.end)
            } else {
                let mut lo = run.start;
                let mut hi = run.end - 1;
                while lo < hi {
                    let mid = lo + ((hi - lo) >> 1);
                    if !self.is_null_at(cells, order, mid) {
                        lo = mid + 1;
                    } else {
                        hi = mid;
                    }
                }
                (run.start, lo, lo, run.end)
            }
        };

        let fits_i64 = if v_start < v_end {
            // SAFETY: forwarded to the caller.
            unsafe {
                match &self.typed {
                    TypedRange::Dec128 { .. } => {
                        let a = read_dec128(cells, order.row(v_start));
                        let b = read_dec128(cells, order.row(v_end - 1));
                        i128_fits_non_null_i64(a) && i128_fits_non_null_i64(b)
                    }
                    TypedRange::Dec256 { .. } => {
                        let a = read_dec256(cells, order.row(v_start));
                        let b = read_dec256(cells, order.row(v_end - 1));
                        i256_fits_non_null_i64(a) && i256_fits_non_null_i64(b)
                    }
                    _ => false,
                }
            }
        } else {
            false
        };

        PartitionLayout {
            part_start: run.start,
            v_start,
            v_end,
            n_start,
            n_end,
            fits_i64,
        }
    }

    /// # Safety
    /// `pos` has a readable value of `self.col.ty` in `cells`.
    #[inline(always)]
    unsafe fn is_null_at(&self, cells: Cells, order: Order, pos: usize) -> bool {
        let row = order.row(pos);
        // SAFETY: forwarded to the caller.
        unsafe {
            match &self.typed {
                TypedRange::I32 { storage, .. } => storage.read_i32(cells, row).1,
                TypedRange::F32 { .. } => !cells.read::<f32>(row).is_finite(),
                TypedRange::I64 { .. } => cells.read::<i64>(row) == i64::MIN,
                TypedRange::F64 { .. } => !cells.read::<f64>(row).is_finite(),
                TypedRange::Dec128 { .. } => read_dec128(cells, row) == i128::MIN,
                TypedRange::Dec256 { .. } => read_dec256(cells, row) == I256_NULL,
            }
        }
    }
}

// ============================================================================
//  16-lane `i32x16` SIMD engine (`BYTE`, `SHORT`, `DECIMAL8`, `DECIMAL16`, `INT`, `DECIMAL32`)
// ============================================================================

/// # Safety
/// Every row in `positions` holds a readable `storage` value in `cells`.
#[inline(always)]
unsafe fn gather_narrow_i32(
    cells: Cells,
    storage: NarrowInt,
    order: Order,
    positions: Range<usize>,
    out: &mut AcVec<i32>,
) -> KernelResult<()> {
    let len = positions.len();
    if out.len() < len {
        out.resize(len, 0)?;
    }
    let dst = &mut out[..len];
    // SAFETY: forwarded to the caller.
    unsafe {
        match storage {
            NarrowInt::Byte | NarrowInt::Dec8 => {
                for (i, slot) in dst.iter_mut().enumerate() {
                    *slot = cells.read::<i8>(order.row(positions.start + i)) as i32;
                }
            }
            NarrowInt::Short | NarrowInt::Dec16 => {
                for (i, slot) in dst.iter_mut().enumerate() {
                    *slot = cells.read::<i16>(order.row(positions.start + i)) as i32;
                }
            }
            NarrowInt::Int => {
                for (i, slot) in dst.iter_mut().enumerate() {
                    *slot = cells.read::<i32>(order.row(positions.start + i));
                }
            }
        }
    }
    Ok(())
}

#[inline(always)]
fn in_bounds_i32<const ADDS: bool>(now: i32, d: u32, storage: NarrowInt) -> bool {
    if storage != NarrowInt::Int {
        // Widened 8-bit/16-bit values with `d <= max_in_domain_diff()` never overflow `i32`.
        return true;
    }
    if ADDS {
        d <= now.abs_diff(i32::MAX)
    } else {
        d <= now.abs_diff(i32::MIN + 1)
    }
}

#[inline(always)]
fn limit_i32<const ADDS: bool>(now: i32, d: u32) -> i32 {
    if ADDS {
        now.wrapping_add(d as i32)
    } else {
        now.wrapping_sub(d as i32)
    }
}

#[inline(always)]
fn before_i32<const IS_DESC: bool, const IS_UPPER: bool>(x: i32, lim: i32) -> bool {
    match (IS_DESC, IS_UPPER) {
        (false, false) => x < lim,
        (false, true) => x <= lim,
        (true, false) => x > lim,
        (true, true) => x >= lim,
    }
}

#[inline(always)]
fn before_i32_checked<const IS_DESC: bool, const IS_UPPER: bool, const ADDS: bool>(
    x: i32,
    now: i32,
    d: u32,
    storage: NarrowInt,
) -> bool {
    if !in_bounds_i32::<ADDS>(now, d, storage) {
        return IS_DESC ^ ADDS;
    }
    before_i32::<IS_DESC, IS_UPPER>(x, limit_i32::<ADDS>(now, d))
}

#[inline(always)]
fn before_vec_i32<const IS_DESC: bool, const IS_UPPER: bool>(
    vals: i32x16,
    limits: i32x16,
) -> mask32x16 {
    match (IS_DESC, IS_UPPER) {
        (false, false) => vals.simd_lt(limits),
        (false, true) => vals.simd_le(limits),
        (true, false) => vals.simd_gt(limits),
        (true, true) => vals.simd_ge(limits),
    }
}

#[inline(always)]
fn gallop_i32<const IS_DESC: bool, const IS_UPPER: bool>(
    vals: &[i32],
    from: usize,
    lim: i32,
) -> usize {
    let len = vals.len();
    let mut lo = from;
    let mut step = 1usize;
    while lo + step < len && before_i32::<IS_DESC, IS_UPPER>(vals[lo + step], lim) {
        lo += step;
        step <<= 1;
    }
    let mut hi = (lo + step).min(len);
    while lo < hi {
        let mid = lo + ((hi - lo) >> 1);
        if before_i32::<IS_DESC, IS_UPPER>(vals[mid], lim) {
            lo = mid + 1;
        } else {
            hi = mid;
        }
    }
    lo
}

struct I32EdgeTask<'a, const IS_DESC: bool, const IS_UPPER: bool, const ADDS: bool> {
    cells: Cells,
    storage: NarrowInt,
    order: Order<'a>,
    part_start: usize,
    layout: PartitionLayout,
    vl: usize,
    nows: &'a [i32],
    d: u32,
    cursor: &'a mut Cursor,
    stretch: &'a mut Stretch,
    buf: &'a mut AcVec<i32>,
    out: &'a mut [usize],
}

impl<const IS_DESC: bool, const IS_UPPER: bool, const ADDS: bool> SimdTask
    for I32EdgeTask<'_, IS_DESC, IS_UPPER, ADDS>
{
    type Output = KernelResult<()>;

    #[inline(always)]
    fn run<S: IsaSimd>(self, simd: S) -> KernelResult<()> {
        // SAFETY: validated by `dispatch_i32_edge`.
        unsafe {
            move_on_i32::<S, IS_DESC, IS_UPPER, ADDS>(
                simd,
                self.cells,
                self.storage,
                self.order,
                self.part_start,
                self.layout,
                self.vl,
                self.nows,
                self.d,
                self.cursor,
                self.stretch,
                self.buf,
                self.out,
            )
        }
    }
}

#[allow(clippy::too_many_arguments)]
unsafe fn dispatch_i32_edge<const IS_UPPER: bool>(
    tier: Tier,
    col: RangeColumn,
    storage: NarrowInt,
    order: Order,
    part_start: usize,
    layout: PartitionLayout,
    vl: usize,
    nows: &[i32],
    bound: Bound,
    cursor: &mut Cursor,
    stretch: &mut Stretch,
    buf: &mut AcVec<i32>,
    out: &mut [usize],
) -> KernelResult<()> {
    let d_u64 = if bound.is_bounded() {
        bound.offset.as_u64()
    } else {
        0
    };
    let is_following = bound.is_following();
    if d_u64 > storage.max_in_domain_diff() {
        let target = if is_following {
            layout.v_end
        } else {
            layout.v_start
        };
        out.fill(target);
        cursor.part_start = part_start;
        cursor.next = target;
        return Ok(());
    }
    let d = d_u64 as u32;
    let is_desc = col.is_desc;
    let adds = is_desc ^ is_following;
    let cells = col.cells;
    match (is_desc, adds) {
        (false, false) => dispatch(
            tier,
            I32EdgeTask::<false, IS_UPPER, false> {
                cells,
                storage,
                order,
                part_start,
                layout,
                vl,
                nows,
                d,
                cursor,
                stretch,
                buf,
                out,
            },
        ),
        (false, true) => dispatch(
            tier,
            I32EdgeTask::<false, IS_UPPER, true> {
                cells,
                storage,
                order,
                part_start,
                layout,
                vl,
                nows,
                d,
                cursor,
                stretch,
                buf,
                out,
            },
        ),
        (true, false) => dispatch(
            tier,
            I32EdgeTask::<true, IS_UPPER, false> {
                cells,
                storage,
                order,
                part_start,
                layout,
                vl,
                nows,
                d,
                cursor,
                stretch,
                buf,
                out,
            },
        ),
        (true, true) => dispatch(
            tier,
            I32EdgeTask::<true, IS_UPPER, true> {
                cells,
                storage,
                order,
                part_start,
                layout,
                vl,
                nows,
                d,
                cursor,
                stretch,
                buf,
                out,
            },
        ),
    }
}

#[inline(always)]
#[allow(clippy::too_many_arguments)]
unsafe fn move_on_i32<S: IsaSimd, const IS_DESC: bool, const IS_UPPER: bool, const ADDS: bool>(
    simd: S,
    cells: Cells,
    storage: NarrowInt,
    order: Order,
    part_start: usize,
    layout: PartitionLayout,
    vl: usize,
    nows: &[i32],
    d: u32,
    cursor: &mut Cursor,
    stretch: &mut Stretch,
    buf: &mut AcVec<i32>,
    out: &mut [usize],
) -> KernelResult<()> {
    let v_start = layout.v_start;
    let v_end = layout.v_end;
    let mut next = if vl == v_start {
        v_start
    } else if cursor.part_start == part_start {
        cursor.next
    } else {
        // Cold mid-partition binary search across `v_start..v_end`.
        let first_now = nows[0];
        let (mut lo, mut hi) = (v_start, v_end);
        while lo < hi {
            let mid = lo + ((hi - lo) >> 1);
            // SAFETY: forwarded to the caller.
            let x = unsafe { storage.read_i32(cells, order.row(mid)).0 };
            if before_i32_checked::<IS_DESC, IS_UPPER, ADDS>(x, first_now, d, storage) {
                lo = mid + 1;
            } else {
                hi = mid;
            }
        }
        lo
    };

    let is_contiguous =
        storage == NarrowInt::Int && cells.run::<i32>(order, &(v_start..v_end)).is_some();
    let mut done = 0;
    while done < out.len() {
        if next >= v_end {
            out[done..].fill(v_end);
            next = v_end;
            break;
        }
        // Fast jump to `v_end` when a FOLLOWING suffix overflows `i32`.
        if (IS_DESC ^ ADDS) && !in_bounds_i32::<ADDS>(nows[done], d, storage) {
            out[done..].fill(v_end);
            next = v_end;
            break;
        }
        let load_end = if is_contiguous {
            v_end
        } else {
            v_end.min(next + SPAN)
        };
        let is_at_v_end = load_end == v_end;
        let (vals, start): (&[i32], usize) = if storage == NarrowInt::Int {
            // SAFETY: forwarded to the caller.
            unsafe { stretch.load::<i32>(order, next..load_end) }?;
            (stretch.values::<i32>(), stretch.positions.start)
        } else {
            // SAFETY: forwarded to the caller.
            unsafe { gather_narrow_i32(cells, storage, order, next..load_end, buf) }?;
            (&buf.as_slice()[..load_end - next], next)
        };
        let mut index = next - start;
        done += leave_i32::<S, IS_DESC, IS_UPPER, ADDS>(
            simd,
            vals,
            &nows[done..],
            d,
            storage,
            start,
            &mut index,
            &mut out[done..],
            is_at_v_end,
        );
        next = start + index;
    }
    cursor.part_start = part_start;
    cursor.next = next;
    Ok(())
}

#[inline(always)]
#[allow(clippy::too_many_arguments)]
fn leave_i32<S: IsaSimd, const IS_DESC: bool, const IS_UPPER: bool, const ADDS: bool>(
    simd: S,
    vals: &[i32],
    nows: &[i32],
    d: u32,
    storage: NarrowInt,
    start: usize,
    next: &mut usize,
    out: &mut [usize],
    is_at_v_end: bool,
) -> usize {
    if nows.is_empty() {
        return 0;
    }
    let first_ok = in_bounds_i32::<ADDS>(nows[0], d, storage);
    let last_ok = in_bounds_i32::<ADDS>(nows[nows.len() - 1], d, storage);
    if first_ok && last_ok {
        return leave_fast_i32::<S, IS_DESC, IS_UPPER, ADDS>(
            simd,
            vals,
            nows,
            d,
            start,
            next,
            out,
            is_at_v_end,
        );
    }
    let oob_before = IS_DESC ^ ADDS;
    if !oob_before {
        // PRECEDING overflow prefix: binary search for first in-bounds `now`.
        let (mut lo, mut hi) = (0, nows.len());
        while lo < hi {
            let mid = lo + ((hi - lo) >> 1);
            if !in_bounds_i32::<ADDS>(nows[mid], d, storage) {
                lo = mid + 1;
            } else {
                hi = mid;
            }
        }
        out[..lo].fill(start + *next);
        if lo == nows.len() {
            return lo;
        }
        lo + leave_fast_i32::<S, IS_DESC, IS_UPPER, ADDS>(
            simd,
            vals,
            &nows[lo..],
            d,
            start,
            next,
            &mut out[lo..],
            is_at_v_end,
        )
    } else {
        // FOLLOWING overflow suffix: binary search for first out-of-bounds `now`.
        let (mut lo, mut hi) = (0, nows.len());
        while lo < hi {
            let mid = lo + ((hi - lo) >> 1);
            if in_bounds_i32::<ADDS>(nows[mid], d, storage) {
                lo = mid + 1;
            } else {
                hi = mid;
            }
        }
        let step = if lo > 0 {
            leave_fast_i32::<S, IS_DESC, IS_UPPER, ADDS>(
                simd,
                vals,
                &nows[..lo],
                d,
                start,
                next,
                &mut out[..lo],
                is_at_v_end,
            )
        } else {
            0
        };
        if step < lo {
            return step;
        }
        if is_at_v_end {
            *next = vals.len();
            out[lo..].fill(start + vals.len());
            nows.len()
        } else {
            *next = vals.len();
            lo
        }
    }
}

#[inline(always)]
fn store_i32x16_offsets(base: usize, delta: i32x16, out: &mut [usize; LANES16]) {
    let arr = delta.to_array();
    let b = u64x8::splat(base as u64);
    let lo = (b + Simd::from_array([
        arr[0] as u64,
        arr[1] as u64,
        arr[2] as u64,
        arr[3] as u64,
        arr[4] as u64,
        arr[5] as u64,
        arr[6] as u64,
        arr[7] as u64,
    ]))
    .cast::<usize>()
    .to_array();
    let hi = (b + Simd::from_array([
        arr[8] as u64,
        arr[9] as u64,
        arr[10] as u64,
        arr[11] as u64,
        arr[12] as u64,
        arr[13] as u64,
        arr[14] as u64,
        arr[15] as u64,
    ]))
    .cast::<usize>()
    .to_array();
    out[..8].copy_from_slice(&lo);
    out[8..].copy_from_slice(&hi);
}

#[inline(always)]
#[allow(clippy::too_many_arguments)]
fn leave_fast_i32<S: IsaSimd, const IS_DESC: bool, const IS_UPPER: bool, const ADDS: bool>(
    simd: S,
    vals: &[i32],
    nows: &[i32],
    d: u32,
    start: usize,
    next: &mut usize,
    out: &mut [usize],
    is_at_v_end: bool,
) -> usize {
    let mut done = 0;
    while done < nows.len() {
        let (rem_nows, rem_out) = (&nows[done..], &mut out[done..]);
        if let (Some(chunk_nows), Some(chunk_out)) = (
            rem_nows.first_chunk::<LANES16>(),
            rem_out.first_chunk_mut::<LANES16>(),
        ) {
            if leave_lanes_i32::<S, IS_DESC, IS_UPPER, ADDS>(
                simd,
                vals,
                chunk_nows,
                d,
                start,
                next,
                chunk_out,
                is_at_v_end,
            ) {
                done += LANES16;
                continue;
            }
        }
        let take = LANES16.min(rem_nows.len());
        let mut cur = *next;
        for (&now, slot) in rem_nows[..take].iter().zip(&mut rem_out[..take]) {
            let lim = limit_i32::<ADDS>(now, d);
            if cur + 8 < vals.len() && before_i32::<IS_DESC, IS_UPPER>(vals[cur + 8], lim) {
                cur = gallop_i32::<IS_DESC, IS_UPPER>(vals, cur + 8, lim);
            } else {
                while cur < vals.len() && before_i32::<IS_DESC, IS_UPPER>(vals[cur], lim) {
                    cur += 1;
                }
            }
            if cur == vals.len() {
                *next = cur;
                if is_at_v_end {
                    out[done..].fill(start + cur);
                    return nows.len();
                }
                return done;
            }
            *slot = start + cur;
            done += 1;
        }
        *next = cur;
    }
    done
}

#[inline(always)]
#[allow(clippy::too_many_arguments)]
fn leave_lanes_i32<S: IsaSimd, const IS_DESC: bool, const IS_UPPER: bool, const ADDS: bool>(
    simd: S,
    vals: &[i32],
    nows: &[i32; LANES16],
    d: u32,
    start: usize,
    next: &mut usize,
    out: &mut [usize; LANES16],
    is_at_v_end: bool,
) -> bool {
    const IOTA16: i32x16 =
        i32x16::from_array([0, 1, 2, 3, 4, 5, 6, 7, 8, 9, 10, 11, 12, 13, 14, 15]);
    let cur_next = *next;
    let Some(&v_next) = vals.get(cur_next) else {
        if is_at_v_end {
            out.fill(start + vals.len());
            return true;
        }
        return false;
    };
    let limit_last = limit_i32::<ADDS>(nows[LANES16 - 1], d);

    // Path A: no advancement across all 16 lanes.
    if !before_i32::<IS_DESC, IS_UPPER>(v_next, limit_last) {
        out.fill(start + cur_next);
        return true;
    }

    // Path 0: all 16 current values equal -> single gallop + splat.
    if nows[0] == nows[LANES16 - 1] {
        let mut cur = cur_next + 1;
        if cur + 8 < vals.len() && before_i32::<IS_DESC, IS_UPPER>(vals[cur + 8], limit_last) {
            cur = gallop_i32::<IS_DESC, IS_UPPER>(vals, cur + 8, limit_last);
        } else {
            while cur < vals.len() && before_i32::<IS_DESC, IS_UPPER>(vals[cur], limit_last) {
                cur += 1;
            }
        }
        *next = cur;
        if cur < vals.len() || is_at_v_end {
            out.fill(start + cur);
            return true;
        }
        return false;
    }

    if !S::HAS_I32_ORDER {
        return false;
    }

    let limits = if ADDS {
        i32x16::from_array(*nows) + i32x16::splat(d as i32)
    } else {
        i32x16::from_array(*nows) - i32x16::splat(d as i32)
    };

    // Path B: exact 1-to-1 stride.
    if cur_next + LANES16 < vals.len() {
        let window = &vals[cur_next..cur_next + LANES16 + 1];
        let one =
            before_vec_i32::<IS_DESC, IS_UPPER>(i32x16::from_slice(&window[0..LANES16]), limits);
        let two = before_vec_i32::<IS_DESC, IS_UPPER>(
            i32x16::from_slice(&window[1..LANES16 + 1]),
            limits,
        );
        if (one & !two).all() {
            store_i32x16_offsets(start + cur_next + 1, IOTA16, out);
            *next = cur_next + LANES16;
            return true;
        }
        // Path B2: +/-1 jitter using AVX-512 masked `vpaddd` (`simd.add_mask::<i32, 16>`).
        if cur_next > 0 && cur_next - 1 + LANES16 + 3 <= vals.len() {
            let wide = &vals[cur_next - 1..cur_next - 1 + LANES16 + 3];
            let zero =
                before_vec_i32::<IS_DESC, IS_UPPER>(i32x16::from_slice(&wide[0..LANES16]), limits);
            let three = before_vec_i32::<IS_DESC, IS_UPPER>(
                i32x16::from_slice(&wide[3..LANES16 + 3]),
                limits,
            );
            if (zero & !three).all() {
                let rel = simd.add_mask(simd.add_mask(IOTA16, one), two);
                store_i32x16_offsets(start + cur_next, rel, out);
                *next = cur_next + rel[LANES16 - 1] as usize;
                return true;
            }
        }
    }

    // Path C: advance lane 0 first, then accumulate relative deltas in `i32x16`.
    let limit_first = limits[0];
    let mut cur = cur_next;
    if before_i32::<IS_DESC, IS_UPPER>(v_next, limit_first) {
        if cur + 8 < vals.len() && before_i32::<IS_DESC, IS_UPPER>(vals[cur + 8], limit_first) {
            cur = gallop_i32::<IS_DESC, IS_UPPER>(vals, cur + 8, limit_first);
        } else {
            cur += 1;
            while cur < vals.len() && before_i32::<IS_DESC, IS_UPPER>(vals[cur], limit_first) {
                cur += 1;
            }
        }
        *next = cur;
        if cur >= vals.len() {
            if is_at_v_end {
                out.fill(start + cur);
                return true;
            }
            return false;
        }
        if !before_i32::<IS_DESC, IS_UPPER>(vals[cur], limit_last) {
            out.fill(start + cur);
            return true;
        }
    }

    let cur_base = cur;
    let end = (cur + CLOSE).min(vals.len());
    let reaches_end = end == vals.len();
    if !(reaches_end && is_at_v_end) && before_i32::<IS_DESC, IS_UPPER>(vals[end - 1], limit_last) {
        return false;
    }

    let mut delta = i32x16::splat(0);
    while cur < end {
        let v = vals[cur];
        if !before_i32::<IS_DESC, IS_UPPER>(v, limit_last) {
            break;
        }
        if cur + 8 <= end && vals[cur + 7] == v {
            let m = before_vec_i32::<IS_DESC, IS_UPPER>(i32x16::splat(v), limits).to_simd();
            delta += m & i32x16::splat(8);
            cur += 8;
        } else if cur + 4 <= end && vals[cur + 3] == v {
            let m = before_vec_i32::<IS_DESC, IS_UPPER>(i32x16::splat(v), limits).to_simd();
            delta += m & i32x16::splat(4);
            cur += 4;
        } else {
            delta = simd.add_mask(
                delta,
                before_vec_i32::<IS_DESC, IS_UPPER>(i32x16::splat(v), limits),
            );
            cur += 1;
        }
    }
    store_i32x16_offsets(start + cur_base, delta, out);
    *next = cur_base + delta[LANES16 - 1] as usize;
    true
}

// ============================================================================
//  Widened `FLOAT` (`f32 -> f64`) on 8-lane `f64x8` SIMD engine (64-bit `f64` offsets)
// ============================================================================

/// # Safety
/// Every position in `positions` holds a readable `f32` in `cells`.
#[inline(always)]
unsafe fn gather_f32_as_f64(
    cells: Cells,
    order: Order,
    positions: Range<usize>,
    out: &mut AcVec<f64>,
) -> KernelResult<()> {
    let len = positions.len();
    if out.len() < len {
        out.resize(len, 0.0)?;
    }
    let dst = &mut out[..len];
    for (i, slot) in dst.iter_mut().enumerate() {
        // SAFETY: forwarded to the caller.
        *slot = unsafe { cells.read::<f32>(order.row(positions.start + i)) } as f64;
    }
    Ok(())
}

struct F32AsF64EdgeTask<'a, const IS_DESC: bool, const IS_UPPER: bool, const ADDS: bool> {
    cells: Cells,
    order: Order<'a>,
    part_start: usize,
    layout: PartitionLayout,
    vl: usize,
    nows: &'a [f64],
    d: f64,
    cursor: &'a mut Cursor,
    buf: &'a mut AcVec<f64>,
    out: &'a mut [usize],
}

impl<const IS_DESC: bool, const IS_UPPER: bool, const ADDS: bool> SimdTask
    for F32AsF64EdgeTask<'_, IS_DESC, IS_UPPER, ADDS>
{
    type Output = KernelResult<()>;

    #[inline(always)]
    fn run<S: IsaSimd>(self, simd: S) -> KernelResult<()> {
        // SAFETY: validated by `dispatch_f32_as_f64_edge`.
        unsafe {
            move_on_f32_as_f64::<S, IS_DESC, IS_UPPER, ADDS>(
                simd,
                self.cells,
                self.order,
                self.part_start,
                self.layout,
                self.vl,
                self.nows,
                self.d,
                self.cursor,
                self.buf,
                self.out,
            )
        }
    }
}

#[allow(clippy::too_many_arguments)]
unsafe fn dispatch_f32_as_f64_edge<const IS_UPPER: bool>(
    tier: Tier,
    col: RangeColumn,
    order: Order,
    part_start: usize,
    layout: PartitionLayout,
    vl: usize,
    nows: &[f64],
    bound: Bound,
    cursor: &mut Cursor,
    buf: &mut AcVec<f64>,
    out: &mut [usize],
) -> KernelResult<()> {
    let d = if bound.is_bounded() {
        bound.offset.as_f64()
    } else {
        0.0
    };
    let is_following = bound.is_following();
    if d.is_infinite() {
        let target = if is_following {
            layout.v_end
        } else {
            layout.v_start
        };
        out.fill(target);
        cursor.part_start = part_start;
        cursor.next = target;
        return Ok(());
    }
    let is_desc = col.is_desc;
    let adds = is_desc ^ is_following;
    let cells = col.cells;
    match (is_desc, adds) {
        (false, false) => dispatch(
            tier,
            F32AsF64EdgeTask::<false, IS_UPPER, false> {
                cells,
                order,
                part_start,
                layout,
                vl,
                nows,
                d,
                cursor,
                buf,
                out,
            },
        ),
        (false, true) => dispatch(
            tier,
            F32AsF64EdgeTask::<false, IS_UPPER, true> {
                cells,
                order,
                part_start,
                layout,
                vl,
                nows,
                d,
                cursor,
                buf,
                out,
            },
        ),
        (true, false) => dispatch(
            tier,
            F32AsF64EdgeTask::<true, IS_UPPER, false> {
                cells,
                order,
                part_start,
                layout,
                vl,
                nows,
                d,
                cursor,
                buf,
                out,
            },
        ),
        (true, true) => dispatch(
            tier,
            F32AsF64EdgeTask::<true, IS_UPPER, true> {
                cells,
                order,
                part_start,
                layout,
                vl,
                nows,
                d,
                cursor,
                buf,
                out,
            },
        ),
    }
}

#[inline(always)]
#[allow(clippy::too_many_arguments)]
unsafe fn move_on_f32_as_f64<
    S: IsaSimd,
    const IS_DESC: bool,
    const IS_UPPER: bool,
    const ADDS: bool,
>(
    simd: S,
    cells: Cells,
    order: Order,
    part_start: usize,
    layout: PartitionLayout,
    vl: usize,
    nows: &[f64],
    d: f64,
    cursor: &mut Cursor,
    buf: &mut AcVec<f64>,
    out: &mut [usize],
) -> KernelResult<()> {
    let v_start = layout.v_start;
    let v_end = layout.v_end;
    let mut next = if vl == v_start {
        v_start
    } else if cursor.part_start == part_start {
        cursor.next
    } else {
        let lim = limit_f64::<ADDS>(nows[0], d);
        let (mut lo, mut hi) = (v_start, v_end);
        while lo < hi {
            let mid = lo + ((hi - lo) >> 1);
            // SAFETY: forwarded to the caller.
            let x = unsafe { cells.read::<f32>(order.row(mid)) } as f64;
            if before_f64::<IS_DESC, IS_UPPER>(x, lim) {
                lo = mid + 1;
            } else {
                hi = mid;
            }
        }
        lo
    };

    let mut done = 0;
    while done < out.len() {
        if next >= v_end {
            out[done..].fill(v_end);
            next = v_end;
            break;
        }
        let load_end = v_end.min(next + SPAN);
        let is_at_v_end = load_end == v_end;
        // SAFETY: forwarded to the caller.
        unsafe { gather_f32_as_f64(cells, order, next..load_end, buf) }?;
        let vals = &buf[..load_end - next];
        let mut index = 0;
        done += leave_fast_f64::<S, IS_DESC, IS_UPPER, ADDS>(
            simd,
            vals,
            &nows[done..],
            d,
            next,
            &mut index,
            &mut out[done..],
            is_at_v_end,
        );
        next += index;
    }
    cursor.part_start = part_start;
    cursor.next = next;
    Ok(())
}

// ============================================================================
//  8-lane `i64x8` SIMD engine (`LONG`, `DATE`, `TIMESTAMP`, `DECIMAL64`, narrow `DECIMAL128/256`)
// ============================================================================

#[inline(always)]
fn in_bounds_i64<const ADDS: bool>(now: i64, d: u64) -> bool {
    if ADDS {
        d <= now.abs_diff(i64::MAX)
    } else {
        d <= now.abs_diff(i64::MIN + 1)
    }
}

#[inline(always)]
fn limit_i64<const ADDS: bool>(now: i64, d: u64) -> i64 {
    if ADDS {
        now.wrapping_add(d as i64)
    } else {
        now.wrapping_sub(d as i64)
    }
}

#[inline(always)]
fn before_i64<const IS_DESC: bool, const IS_UPPER: bool>(x: i64, lim: i64) -> bool {
    match (IS_DESC, IS_UPPER) {
        (false, false) => x < lim,
        (false, true) => x <= lim,
        (true, false) => x > lim,
        (true, true) => x >= lim,
    }
}

#[inline(always)]
fn before_i64_checked<const IS_DESC: bool, const IS_UPPER: bool, const ADDS: bool>(
    x: i64,
    now: i64,
    d: u64,
) -> bool {
    if !in_bounds_i64::<ADDS>(now, d) {
        return IS_DESC ^ ADDS;
    }
    before_i64::<IS_DESC, IS_UPPER>(x, limit_i64::<ADDS>(now, d))
}

#[inline(always)]
fn before_vec_i64<const IS_DESC: bool, const IS_UPPER: bool>(
    vals: i64x8,
    limits: i64x8,
) -> mask64x8 {
    match (IS_DESC, IS_UPPER) {
        (false, false) => vals.simd_lt(limits),
        (false, true) => vals.simd_le(limits),
        (true, false) => vals.simd_gt(limits),
        (true, true) => vals.simd_ge(limits),
    }
}

#[inline(always)]
fn gallop_i64<const IS_DESC: bool, const IS_UPPER: bool>(
    vals: &[i64],
    from: usize,
    lim: i64,
) -> usize {
    let len = vals.len();
    let mut lo = from;
    let mut step = 1usize;
    while lo + step < len && before_i64::<IS_DESC, IS_UPPER>(vals[lo + step], lim) {
        lo += step;
        step <<= 1;
    }
    let mut hi = (lo + step).min(len);
    while lo < hi {
        let mid = lo + ((hi - lo) >> 1);
        if before_i64::<IS_DESC, IS_UPPER>(vals[mid], lim) {
            lo = mid + 1;
        } else {
            hi = mid;
        }
    }
    lo
}

struct I64EdgeTask<'a, const IS_DESC: bool, const IS_UPPER: bool, const ADDS: bool> {
    cells: Cells,
    order: Order<'a>,
    part_start: usize,
    layout: PartitionLayout,
    vl: usize,
    nows: &'a [i64],
    d: u64,
    cursor: &'a mut Cursor,
    stretch: &'a mut Stretch,
    out: &'a mut [usize],
}

impl<const IS_DESC: bool, const IS_UPPER: bool, const ADDS: bool> SimdTask
    for I64EdgeTask<'_, IS_DESC, IS_UPPER, ADDS>
{
    type Output = KernelResult<()>;

    #[inline(always)]
    fn run<S: IsaSimd>(self, simd: S) -> KernelResult<()> {
        // SAFETY: validated by `dispatch_i64_edge`.
        unsafe {
            move_on_i64::<S, IS_DESC, IS_UPPER, ADDS>(
                simd,
                self.cells,
                self.order,
                self.part_start,
                self.layout,
                self.vl,
                self.nows,
                self.d,
                self.cursor,
                self.stretch,
                self.out,
            )
        }
    }
}

#[allow(clippy::too_many_arguments)]
unsafe fn dispatch_i64_edge<const IS_UPPER: bool>(
    tier: Tier,
    col: RangeColumn,
    order: Order,
    part_start: usize,
    layout: PartitionLayout,
    vl: usize,
    nows: &[i64],
    bound: Bound,
    cursor: &mut Cursor,
    stretch: &mut Stretch,
    out: &mut [usize],
) -> KernelResult<()> {
    let d = if bound.is_bounded() {
        bound.offset.as_u64()
    } else {
        0
    };
    let is_following = bound.is_following();
    if d == u64::MAX {
        // Max span of `[i64::MIN + 1, i64::MAX]` is `u64::MAX - 1`, so `u64::MAX` always overflows.
        let target = if is_following {
            layout.v_end
        } else {
            layout.v_start
        };
        out.fill(target);
        cursor.part_start = part_start;
        cursor.next = target;
        return Ok(());
    }
    let is_desc = col.is_desc;
    let adds = is_desc ^ is_following;
    let cells = col.cells;
    match (is_desc, adds) {
        (false, false) => dispatch(
            tier,
            I64EdgeTask::<false, IS_UPPER, false> {
                cells,
                order,
                part_start,
                layout,
                vl,
                nows,
                d,
                cursor,
                stretch,
                out,
            },
        ),
        (false, true) => dispatch(
            tier,
            I64EdgeTask::<false, IS_UPPER, true> {
                cells,
                order,
                part_start,
                layout,
                vl,
                nows,
                d,
                cursor,
                stretch,
                out,
            },
        ),
        (true, false) => dispatch(
            tier,
            I64EdgeTask::<true, IS_UPPER, false> {
                cells,
                order,
                part_start,
                layout,
                vl,
                nows,
                d,
                cursor,
                stretch,
                out,
            },
        ),
        (true, true) => dispatch(
            tier,
            I64EdgeTask::<true, IS_UPPER, true> {
                cells,
                order,
                part_start,
                layout,
                vl,
                nows,
                d,
                cursor,
                stretch,
                out,
            },
        ),
    }
}

#[inline(always)]
#[allow(clippy::too_many_arguments)]
unsafe fn move_on_i64<S: IsaSimd, const IS_DESC: bool, const IS_UPPER: bool, const ADDS: bool>(
    simd: S,
    cells: Cells,
    order: Order,
    part_start: usize,
    layout: PartitionLayout,
    vl: usize,
    nows: &[i64],
    d: u64,
    cursor: &mut Cursor,
    stretch: &mut Stretch,
    out: &mut [usize],
) -> KernelResult<()> {
    let v_start = layout.v_start;
    let v_end = layout.v_end;
    let mut next = if vl == v_start {
        v_start
    } else if cursor.part_start == part_start {
        cursor.next
    } else {
        let first_now = nows[0];
        let (mut lo, mut hi) = (v_start, v_end);
        while lo < hi {
            let mid = lo + ((hi - lo) >> 1);
            // SAFETY: forwarded to the caller.
            let x = unsafe { cells.read::<i64>(order.row(mid)) };
            if before_i64_checked::<IS_DESC, IS_UPPER, ADDS>(x, first_now, d) {
                lo = mid + 1;
            } else {
                hi = mid;
            }
        }
        lo
    };

    let is_contiguous = cells.run::<i64>(order, &(v_start..v_end)).is_some();
    let mut done = 0;
    while done < out.len() {
        if next >= v_end {
            out[done..].fill(v_end);
            next = v_end;
            break;
        }
        if (IS_DESC ^ ADDS) && !in_bounds_i64::<ADDS>(nows[done], d) {
            out[done..].fill(v_end);
            next = v_end;
            break;
        }
        let load_end = if is_contiguous {
            v_end
        } else {
            v_end.min(next + SPAN)
        };
        let is_at_v_end = load_end == v_end;
        // SAFETY: forwarded to the caller.
        unsafe { stretch.load::<i64>(order, next..load_end) }?;
        let start = stretch.positions.start;
        let vals = stretch.values::<i64>();
        let mut index = next - start;
        done += leave_i64::<S, IS_DESC, IS_UPPER, ADDS>(
            simd,
            vals,
            &nows[done..],
            d,
            start,
            &mut index,
            &mut out[done..],
            is_at_v_end,
        );
        next = start + index;
    }
    cursor.part_start = part_start;
    cursor.next = next;
    Ok(())
}

#[inline(always)]
#[allow(clippy::too_many_arguments)]
fn leave_i64<S: IsaSimd, const IS_DESC: bool, const IS_UPPER: bool, const ADDS: bool>(
    simd: S,
    vals: &[i64],
    nows: &[i64],
    d: u64,
    start: usize,
    next: &mut usize,
    out: &mut [usize],
    is_at_v_end: bool,
) -> usize {
    if nows.is_empty() {
        return 0;
    }
    let first_ok = in_bounds_i64::<ADDS>(nows[0], d);
    let last_ok = in_bounds_i64::<ADDS>(nows[nows.len() - 1], d);
    if first_ok && last_ok {
        return leave_fast_i64::<S, IS_DESC, IS_UPPER, ADDS>(
            simd,
            vals,
            nows,
            d,
            start,
            next,
            out,
            is_at_v_end,
        );
    }
    let oob_before = IS_DESC ^ ADDS;
    if !oob_before {
        let (mut lo, mut hi) = (0, nows.len());
        while lo < hi {
            let mid = lo + ((hi - lo) >> 1);
            if !in_bounds_i64::<ADDS>(nows[mid], d) {
                lo = mid + 1;
            } else {
                hi = mid;
            }
        }
        out[..lo].fill(start + *next);
        if lo == nows.len() {
            return lo;
        }
        lo + leave_fast_i64::<S, IS_DESC, IS_UPPER, ADDS>(
            simd,
            vals,
            &nows[lo..],
            d,
            start,
            next,
            &mut out[lo..],
            is_at_v_end,
        )
    } else {
        let (mut lo, mut hi) = (0, nows.len());
        while lo < hi {
            let mid = lo + ((hi - lo) >> 1);
            if in_bounds_i64::<ADDS>(nows[mid], d) {
                lo = mid + 1;
            } else {
                hi = mid;
            }
        }
        let step = if lo > 0 {
            leave_fast_i64::<S, IS_DESC, IS_UPPER, ADDS>(
                simd,
                vals,
                &nows[..lo],
                d,
                start,
                next,
                &mut out[..lo],
                is_at_v_end,
            )
        } else {
            0
        };
        if step < lo {
            return step;
        }
        if is_at_v_end {
            *next = vals.len();
            out[lo..].fill(start + vals.len());
            nows.len()
        } else {
            *next = vals.len();
            lo
        }
    }
}

#[inline(always)]
#[allow(clippy::too_many_arguments)]
fn leave_fast_i64<S: IsaSimd, const IS_DESC: bool, const IS_UPPER: bool, const ADDS: bool>(
    simd: S,
    vals: &[i64],
    nows: &[i64],
    d: u64,
    start: usize,
    next: &mut usize,
    out: &mut [usize],
    is_at_v_end: bool,
) -> usize {
    let mut done = 0;
    while done < nows.len() {
        let (rem_nows, rem_out) = (&nows[done..], &mut out[done..]);
        if let (Some(chunk_nows), Some(chunk_out)) = (
            rem_nows.first_chunk::<LANES>(),
            rem_out.first_chunk_mut::<LANES>(),
        ) {
            if leave_lanes_i64::<S, IS_DESC, IS_UPPER, ADDS>(
                simd,
                vals,
                chunk_nows,
                d,
                start,
                next,
                chunk_out,
                is_at_v_end,
            ) {
                done += LANES;
                continue;
            }
        }
        let take = LANES.min(rem_nows.len());
        let mut cur = *next;
        for (&now, slot) in rem_nows[..take].iter().zip(&mut rem_out[..take]) {
            let lim = limit_i64::<ADDS>(now, d);
            if cur + 8 < vals.len() && before_i64::<IS_DESC, IS_UPPER>(vals[cur + 8], lim) {
                cur = gallop_i64::<IS_DESC, IS_UPPER>(vals, cur + 8, lim);
            } else {
                while cur < vals.len() && before_i64::<IS_DESC, IS_UPPER>(vals[cur], lim) {
                    cur += 1;
                }
            }
            if cur == vals.len() {
                *next = cur;
                if is_at_v_end {
                    out[done..].fill(start + cur);
                    return nows.len();
                }
                return done;
            }
            *slot = start + cur;
            done += 1;
        }
        *next = cur;
    }
    done
}

#[inline(always)]
#[allow(clippy::too_many_arguments)]
fn leave_lanes_i64<S: IsaSimd, const IS_DESC: bool, const IS_UPPER: bool, const ADDS: bool>(
    simd: S,
    vals: &[i64],
    nows: &[i64; LANES],
    d: u64,
    start: usize,
    next: &mut usize,
    out: &mut [usize; LANES],
    is_at_v_end: bool,
) -> bool {
    const NUMBERS: i64x8 = i64x8::from_array([0, 1, 2, 3, 4, 5, 6, 7]);
    let cur_next = *next;
    let Some(&v_next) = vals.get(cur_next) else {
        if is_at_v_end {
            out.fill(start + vals.len());
            return true;
        }
        return false;
    };
    let limit_last = limit_i64::<ADDS>(nows[LANES - 1], d);

    if !before_i64::<IS_DESC, IS_UPPER>(v_next, limit_last) {
        out.fill(start + cur_next);
        return true;
    }

    if nows[0] == nows[LANES - 1] {
        let mut cur = cur_next + 1;
        if cur + 8 < vals.len() && before_i64::<IS_DESC, IS_UPPER>(vals[cur + 8], limit_last) {
            cur = gallop_i64::<IS_DESC, IS_UPPER>(vals, cur + 8, limit_last);
        } else {
            while cur < vals.len() && before_i64::<IS_DESC, IS_UPPER>(vals[cur], limit_last) {
                cur += 1;
            }
        }
        *next = cur;
        if cur < vals.len() || is_at_v_end {
            out.fill(start + cur);
            return true;
        }
        return false;
    }

    if !S::HAS_I64_ORDER {
        return false;
    }

    // Wrapping two's-complement `± (d as i64)` is exact for every in-bounds `now` even when
    // `d > i64::MAX as u64`.
    let limits = if ADDS {
        i64x8::from_array(*nows) + i64x8::splat(d as i64)
    } else {
        i64x8::from_array(*nows) - i64x8::splat(d as i64)
    };

    if cur_next + LANES < vals.len() {
        let window = &vals[cur_next..cur_next + LANES + 1];
        let one = before_vec_i64::<IS_DESC, IS_UPPER>(i64x8::from_slice(&window[0..LANES]), limits);
        let two =
            before_vec_i64::<IS_DESC, IS_UPPER>(i64x8::from_slice(&window[1..LANES + 1]), limits);
        if (one & !two).all() {
            *out = (i64x8::splat((start + cur_next + 1) as i64) + NUMBERS)
                .cast()
                .to_array();
            *next = cur_next + LANES;
            return true;
        }
        if cur_next > 0 && cur_next - 1 + LANES + 3 <= vals.len() {
            let wide = &vals[cur_next - 1..cur_next - 1 + LANES + 3];
            let zero =
                before_vec_i64::<IS_DESC, IS_UPPER>(i64x8::from_slice(&wide[0..LANES]), limits);
            let three =
                before_vec_i64::<IS_DESC, IS_UPPER>(i64x8::from_slice(&wide[3..LANES + 3]), limits);
            if (zero & !three).all() {
                let base = i64x8::splat((start + cur_next) as i64) + NUMBERS;
                let res = simd.add_mask(simd.add_mask(base, one), two);
                *out = res.cast().to_array();
                *next = (res[LANES - 1] as usize) - start;
                return true;
            }
        }
    }

    let limit_first = limits[0];
    let mut cur = cur_next;
    if before_i64::<IS_DESC, IS_UPPER>(v_next, limit_first) {
        if cur + 8 < vals.len() && before_i64::<IS_DESC, IS_UPPER>(vals[cur + 8], limit_first) {
            cur = gallop_i64::<IS_DESC, IS_UPPER>(vals, cur + 8, limit_first);
        } else {
            cur += 1;
            while cur < vals.len() && before_i64::<IS_DESC, IS_UPPER>(vals[cur], limit_first) {
                cur += 1;
            }
        }
        *next = cur;
        if cur >= vals.len() {
            if is_at_v_end {
                out.fill(start + cur);
                return true;
            }
            return false;
        }
        if !before_i64::<IS_DESC, IS_UPPER>(vals[cur], limit_last) {
            out.fill(start + cur);
            return true;
        }
    }

    let end = (cur + CLOSE).min(vals.len());
    let reaches_end = end == vals.len();
    if !(reaches_end && is_at_v_end) && before_i64::<IS_DESC, IS_UPPER>(vals[end - 1], limit_last) {
        return false;
    }

    let mut count = i64x8::splat((start + cur) as i64);
    while cur < end {
        let v = vals[cur];
        if !before_i64::<IS_DESC, IS_UPPER>(v, limit_last) {
            break;
        }
        if cur + 8 <= end && vals[cur + 7] == v {
            let m = before_vec_i64::<IS_DESC, IS_UPPER>(i64x8::splat(v), limits).to_simd();
            count += m & i64x8::splat(8);
            cur += 8;
        } else if cur + 4 <= end && vals[cur + 3] == v {
            let m = before_vec_i64::<IS_DESC, IS_UPPER>(i64x8::splat(v), limits).to_simd();
            count += m & i64x8::splat(4);
            cur += 4;
        } else {
            count = simd.add_mask(
                count,
                before_vec_i64::<IS_DESC, IS_UPPER>(i64x8::splat(v), limits),
            );
            cur += 1;
        }
    }
    *out = count.cast().to_array();
    *next = (count[LANES - 1] as usize) - start;
    true
}

// ============================================================================
//  8-lane `f64x8` SIMD engine (`DOUBLE`)
// ============================================================================

#[inline(always)]
fn limit_f64<const ADDS: bool>(now: f64, d: f64) -> f64 {
    if ADDS {
        now + d
    } else {
        now - d
    }
}

#[inline(always)]
fn before_f64<const IS_DESC: bool, const IS_UPPER: bool>(x: f64, lim: f64) -> bool {
    match (IS_DESC, IS_UPPER) {
        (false, false) => x < lim,
        (false, true) => x <= lim,
        (true, false) => x > lim,
        (true, true) => x >= lim,
    }
}

#[inline(always)]
fn before_vec_f64<const IS_DESC: bool, const IS_UPPER: bool>(
    vals: f64x8,
    limits: f64x8,
) -> mask64x8 {
    match (IS_DESC, IS_UPPER) {
        (false, false) => vals.simd_lt(limits),
        (false, true) => vals.simd_le(limits),
        (true, false) => vals.simd_gt(limits),
        (true, true) => vals.simd_ge(limits),
    }
}

#[inline(always)]
fn gallop_f64<const IS_DESC: bool, const IS_UPPER: bool>(
    vals: &[f64],
    from: usize,
    lim: f64,
) -> usize {
    let len = vals.len();
    let mut lo = from;
    let mut step = 1usize;
    while lo + step < len && before_f64::<IS_DESC, IS_UPPER>(vals[lo + step], lim) {
        lo += step;
        step <<= 1;
    }
    let mut hi = (lo + step).min(len);
    while lo < hi {
        let mid = lo + ((hi - lo) >> 1);
        if before_f64::<IS_DESC, IS_UPPER>(vals[mid], lim) {
            lo = mid + 1;
        } else {
            hi = mid;
        }
    }
    lo
}

struct F64EdgeTask<'a, const IS_DESC: bool, const IS_UPPER: bool, const ADDS: bool> {
    cells: Cells,
    order: Order<'a>,
    part_start: usize,
    layout: PartitionLayout,
    vl: usize,
    nows: &'a [f64],
    d: f64,
    cursor: &'a mut Cursor,
    stretch: &'a mut Stretch,
    out: &'a mut [usize],
}

impl<const IS_DESC: bool, const IS_UPPER: bool, const ADDS: bool> SimdTask
    for F64EdgeTask<'_, IS_DESC, IS_UPPER, ADDS>
{
    type Output = KernelResult<()>;

    #[inline(always)]
    fn run<S: IsaSimd>(self, simd: S) -> KernelResult<()> {
        // SAFETY: validated by `dispatch_f64_edge`.
        unsafe {
            move_on_f64::<S, IS_DESC, IS_UPPER, ADDS>(
                simd,
                self.cells,
                self.order,
                self.part_start,
                self.layout,
                self.vl,
                self.nows,
                self.d,
                self.cursor,
                self.stretch,
                self.out,
            )
        }
    }
}

#[allow(clippy::too_many_arguments)]
unsafe fn dispatch_f64_edge<const IS_UPPER: bool>(
    tier: Tier,
    col: RangeColumn,
    order: Order,
    part_start: usize,
    layout: PartitionLayout,
    vl: usize,
    nows: &[f64],
    bound: Bound,
    cursor: &mut Cursor,
    stretch: &mut Stretch,
    out: &mut [usize],
) -> KernelResult<()> {
    let d = if bound.is_bounded() {
        bound.offset.as_f64()
    } else {
        0.0
    };
    let is_following = bound.is_following();
    if d.is_infinite() {
        let target = if is_following {
            layout.v_end
        } else {
            layout.v_start
        };
        out.fill(target);
        cursor.part_start = part_start;
        cursor.next = target;
        return Ok(());
    }
    let is_desc = col.is_desc;
    let adds = is_desc ^ is_following;
    let cells = col.cells;
    match (is_desc, adds) {
        (false, false) => dispatch(
            tier,
            F64EdgeTask::<false, IS_UPPER, false> {
                cells,
                order,
                part_start,
                layout,
                vl,
                nows,
                d,
                cursor,
                stretch,
                out,
            },
        ),
        (false, true) => dispatch(
            tier,
            F64EdgeTask::<false, IS_UPPER, true> {
                cells,
                order,
                part_start,
                layout,
                vl,
                nows,
                d,
                cursor,
                stretch,
                out,
            },
        ),
        (true, false) => dispatch(
            tier,
            F64EdgeTask::<true, IS_UPPER, false> {
                cells,
                order,
                part_start,
                layout,
                vl,
                nows,
                d,
                cursor,
                stretch,
                out,
            },
        ),
        (true, true) => dispatch(
            tier,
            F64EdgeTask::<true, IS_UPPER, true> {
                cells,
                order,
                part_start,
                layout,
                vl,
                nows,
                d,
                cursor,
                stretch,
                out,
            },
        ),
    }
}

#[inline(always)]
#[allow(clippy::too_many_arguments)]
unsafe fn move_on_f64<S: IsaSimd, const IS_DESC: bool, const IS_UPPER: bool, const ADDS: bool>(
    simd: S,
    cells: Cells,
    order: Order,
    part_start: usize,
    layout: PartitionLayout,
    vl: usize,
    nows: &[f64],
    d: f64,
    cursor: &mut Cursor,
    stretch: &mut Stretch,
    out: &mut [usize],
) -> KernelResult<()> {
    let v_start = layout.v_start;
    let v_end = layout.v_end;
    let mut next = if vl == v_start {
        v_start
    } else if cursor.part_start == part_start {
        cursor.next
    } else {
        let lim = limit_f64::<ADDS>(nows[0], d);
        let (mut lo, mut hi) = (v_start, v_end);
        while lo < hi {
            let mid = lo + ((hi - lo) >> 1);
            // SAFETY: forwarded to the caller.
            let x = unsafe { cells.read::<f64>(order.row(mid)) };
            if before_f64::<IS_DESC, IS_UPPER>(x, lim) {
                lo = mid + 1;
            } else {
                hi = mid;
            }
        }
        lo
    };

    let is_contiguous = cells.run::<f64>(order, &(v_start..v_end)).is_some();
    let mut done = 0;
    while done < out.len() {
        if next >= v_end {
            out[done..].fill(v_end);
            next = v_end;
            break;
        }
        let load_end = if is_contiguous {
            v_end
        } else {
            v_end.min(next + SPAN)
        };
        let is_at_v_end = load_end == v_end;
        // SAFETY: forwarded to the caller.
        unsafe { stretch.load::<f64>(order, next..load_end) }?;
        let start = stretch.positions.start;
        let vals = stretch.values::<f64>();
        let mut index = next - start;
        done += leave_fast_f64::<S, IS_DESC, IS_UPPER, ADDS>(
            simd,
            vals,
            &nows[done..],
            d,
            start,
            &mut index,
            &mut out[done..],
            is_at_v_end,
        );
        next = start + index;
    }
    cursor.part_start = part_start;
    cursor.next = next;
    Ok(())
}

#[inline(always)]
#[allow(clippy::too_many_arguments)]
fn leave_fast_f64<S: IsaSimd, const IS_DESC: bool, const IS_UPPER: bool, const ADDS: bool>(
    simd: S,
    vals: &[f64],
    nows: &[f64],
    d: f64,
    start: usize,
    next: &mut usize,
    out: &mut [usize],
    is_at_v_end: bool,
) -> usize {
    let mut done = 0;
    while done < nows.len() {
        let (rem_nows, rem_out) = (&nows[done..], &mut out[done..]);
        if let (Some(chunk_nows), Some(chunk_out)) = (
            rem_nows.first_chunk::<LANES>(),
            rem_out.first_chunk_mut::<LANES>(),
        ) {
            if leave_lanes_f64::<S, IS_DESC, IS_UPPER, ADDS>(
                simd,
                vals,
                chunk_nows,
                d,
                start,
                next,
                chunk_out,
                is_at_v_end,
            ) {
                done += LANES;
                continue;
            }
        }
        let take = LANES.min(rem_nows.len());
        let mut cur = *next;
        for (&now, slot) in rem_nows[..take].iter().zip(&mut rem_out[..take]) {
            let lim = limit_f64::<ADDS>(now, d);
            if cur + 8 < vals.len() && before_f64::<IS_DESC, IS_UPPER>(vals[cur + 8], lim) {
                cur = gallop_f64::<IS_DESC, IS_UPPER>(vals, cur + 8, lim);
            } else {
                while cur < vals.len() && before_f64::<IS_DESC, IS_UPPER>(vals[cur], lim) {
                    cur += 1;
                }
            }
            if cur == vals.len() {
                *next = cur;
                if is_at_v_end {
                    out[done..].fill(start + cur);
                    return nows.len();
                }
                return done;
            }
            *slot = start + cur;
            done += 1;
        }
        *next = cur;
    }
    done
}

#[inline(always)]
#[allow(clippy::too_many_arguments)]
fn leave_lanes_f64<S: IsaSimd, const IS_DESC: bool, const IS_UPPER: bool, const ADDS: bool>(
    simd: S,
    vals: &[f64],
    nows: &[f64; LANES],
    d: f64,
    start: usize,
    next: &mut usize,
    out: &mut [usize; LANES],
    is_at_v_end: bool,
) -> bool {
    const NUMBERS: i64x8 = i64x8::from_array([0, 1, 2, 3, 4, 5, 6, 7]);
    let cur_next = *next;
    let Some(&v_next) = vals.get(cur_next) else {
        if is_at_v_end {
            out.fill(start + vals.len());
            return true;
        }
        return false;
    };
    let limit_last = limit_f64::<ADDS>(nows[LANES - 1], d);

    if !before_f64::<IS_DESC, IS_UPPER>(v_next, limit_last) {
        out.fill(start + cur_next);
        return true;
    }

    // IEEE `==` treats `-0.0 == +0.0` (all values in `vals` and `nows` are finite).
    if nows[0] == nows[LANES - 1] {
        let mut cur = cur_next + 1;
        if cur + 8 < vals.len() && before_f64::<IS_DESC, IS_UPPER>(vals[cur + 8], limit_last) {
            cur = gallop_f64::<IS_DESC, IS_UPPER>(vals, cur + 8, limit_last);
        } else {
            while cur < vals.len() && before_f64::<IS_DESC, IS_UPPER>(vals[cur], limit_last) {
                cur += 1;
            }
        }
        *next = cur;
        if cur < vals.len() || is_at_v_end {
            out.fill(start + cur);
            return true;
        }
        return false;
    }

    if !S::HAS_F64_ORDER {
        return false;
    }

    let limits = if ADDS {
        f64x8::from_array(*nows) + f64x8::splat(d)
    } else {
        f64x8::from_array(*nows) - f64x8::splat(d)
    };

    if cur_next + LANES < vals.len() {
        let window = &vals[cur_next..cur_next + LANES + 1];
        let one = before_vec_f64::<IS_DESC, IS_UPPER>(f64x8::from_slice(&window[0..LANES]), limits);
        let two =
            before_vec_f64::<IS_DESC, IS_UPPER>(f64x8::from_slice(&window[1..LANES + 1]), limits);
        if (one & !two).all() {
            *out = (i64x8::splat((start + cur_next + 1) as i64) + NUMBERS)
                .cast()
                .to_array();
            *next = cur_next + LANES;
            return true;
        }
        if cur_next > 0 && cur_next - 1 + LANES + 3 <= vals.len() {
            let wide = &vals[cur_next - 1..cur_next - 1 + LANES + 3];
            let zero =
                before_vec_f64::<IS_DESC, IS_UPPER>(f64x8::from_slice(&wide[0..LANES]), limits);
            let three =
                before_vec_f64::<IS_DESC, IS_UPPER>(f64x8::from_slice(&wide[3..LANES + 3]), limits);
            if (zero & !three).all() {
                let base = i64x8::splat((start + cur_next) as i64) + NUMBERS;
                let res = simd.add_mask(simd.add_mask(base, one), two);
                *out = res.cast().to_array();
                *next = (res[LANES - 1] as usize) - start;
                return true;
            }
        }
    }

    let limit_first = limits[0];
    let mut cur = cur_next;
    if before_f64::<IS_DESC, IS_UPPER>(v_next, limit_first) {
        if cur + 8 < vals.len() && before_f64::<IS_DESC, IS_UPPER>(vals[cur + 8], limit_first) {
            cur = gallop_f64::<IS_DESC, IS_UPPER>(vals, cur + 8, limit_first);
        } else {
            cur += 1;
            while cur < vals.len() && before_f64::<IS_DESC, IS_UPPER>(vals[cur], limit_first) {
                cur += 1;
            }
        }
        *next = cur;
        if cur >= vals.len() {
            if is_at_v_end {
                out.fill(start + cur);
                return true;
            }
            return false;
        }
        if !before_f64::<IS_DESC, IS_UPPER>(vals[cur], limit_last) {
            out.fill(start + cur);
            return true;
        }
    }

    let end = (cur + CLOSE).min(vals.len());
    let reaches_end = end == vals.len();
    if !(reaches_end && is_at_v_end) && before_f64::<IS_DESC, IS_UPPER>(vals[end - 1], limit_last) {
        return false;
    }

    let mut count = i64x8::splat((start + cur) as i64);
    while cur < end {
        let v = vals[cur];
        if !before_f64::<IS_DESC, IS_UPPER>(v, limit_last) {
            break;
        }
        if cur + 8 <= end && vals[cur + 7] == v {
            let m = before_vec_f64::<IS_DESC, IS_UPPER>(f64x8::splat(v), limits).to_simd();
            count += m & i64x8::splat(8);
            cur += 8;
        } else if cur + 4 <= end && vals[cur + 3] == v {
            let m = before_vec_f64::<IS_DESC, IS_UPPER>(f64x8::splat(v), limits).to_simd();
            count += m & i64x8::splat(4);
            cur += 4;
        } else {
            count = simd.add_mask(
                count,
                before_vec_f64::<IS_DESC, IS_UPPER>(f64x8::splat(v), limits),
            );
            cur += 1;
        }
    }
    *out = count.cast().to_array();
    *next = (count[LANES - 1] as usize) - start;
    true
}

// ============================================================================
//  `DECIMAL128` (`i128`) & `DECIMAL256` (`I256`) — O(1) narrow-to-`i64x8` + wide Path A/0/Gallop
// ============================================================================

/// # Safety
/// `row` holds a readable `Decimal128` in `cells`.
#[inline(always)]
unsafe fn read_dec128(cells: Cells, row: usize) -> i128 {
    // SAFETY: forwarded to the caller.
    let raw = unsafe { cells.read::<Decimal128>(row) };
    ((raw.0[0] as u128) << 64 | raw.0[1] as u128) as i128
}

/// # Safety
/// `row` holds a readable `Decimal256` in `cells`.
#[inline(always)]
unsafe fn read_dec256(cells: Cells, row: usize) -> I256 {
    // SAFETY: forwarded to the caller.
    let raw = unsafe { cells.read::<Decimal256>(row) };
    I256::of_words(raw.0)
}

#[inline(always)]
const fn i128_fits_non_null_i64(v: i128) -> bool {
    v > i64::MIN as i128 && v <= i64::MAX as i128
}

#[inline(always)]
const fn i256_fits_non_null_i64(v: I256) -> bool {
    match v.narrow() {
        Some(n) => i128_fits_non_null_i64(n),
        None => false,
    }
}

/// # Safety
/// Every position in `positions` holds a readable `Decimal128` fitting in `i64`.
#[inline(always)]
unsafe fn gather_dec128_as_i64(
    cells: Cells,
    order: Order,
    positions: Range<usize>,
    out: &mut AcVec<i64>,
) -> KernelResult<()> {
    let len = positions.len();
    if out.len() < len {
        out.resize(len, 0)?;
    }
    let dst = &mut out[..len];
    for (i, slot) in dst.iter_mut().enumerate() {
        // SAFETY: forwarded to the caller.
        let raw = unsafe { cells.read::<Decimal128>(order.row(positions.start + i)) };
        *slot = raw.0[1] as i64;
    }
    Ok(())
}

/// # Safety
/// Every position in `positions` holds a readable `Decimal256` fitting in `i64`.
#[inline(always)]
unsafe fn gather_dec256_as_i64(
    cells: Cells,
    order: Order,
    positions: Range<usize>,
    out: &mut AcVec<i64>,
) -> KernelResult<()> {
    let len = positions.len();
    if out.len() < len {
        out.resize(len, 0)?;
    }
    let dst = &mut out[..len];
    for (i, slot) in dst.iter_mut().enumerate() {
        // SAFETY: forwarded to the caller.
        let raw = unsafe { cells.read::<Decimal256>(order.row(positions.start + i)) };
        *slot = raw.0[3] as i64;
    }
    Ok(())
}

/// # Safety
/// Every position in `positions` holds a readable `Decimal128`.
#[inline(always)]
unsafe fn gather_dec128(
    cells: Cells,
    order: Order,
    positions: Range<usize>,
    out: &mut AcVec<i128>,
) -> KernelResult<()> {
    let len = positions.len();
    if out.len() < len {
        out.resize(len, 0)?;
    }
    let dst = &mut out[..len];
    for (i, slot) in dst.iter_mut().enumerate() {
        // SAFETY: forwarded to the caller.
        *slot = unsafe { read_dec128(cells, order.row(positions.start + i)) };
    }
    Ok(())
}

/// # Safety
/// Every position in `positions` holds a readable `Decimal256`.
#[inline(always)]
unsafe fn gather_dec256(
    cells: Cells,
    order: Order,
    positions: Range<usize>,
    out: &mut AcVec<I256>,
) -> KernelResult<()> {
    let len = positions.len();
    if out.len() < len {
        let extra = len - out.len();
        out.reserve(extra)?;
        for _ in 0..extra {
            out.push(I256 { hi: 0, lo: 0 })?;
        }
    }
    let dst = &mut out[..len];
    for (i, slot) in dst.iter_mut().enumerate() {
        // SAFETY: forwarded to the caller.
        *slot = unsafe { read_dec256(cells, order.row(positions.start + i)) };
    }
    Ok(())
}

struct DecNarrowI64EdgeTask<
    'a,
    const IS_DESC: bool,
    const IS_UPPER: bool,
    const ADDS: bool,
    const IS_256: bool,
> {
    cells: Cells,
    order: Order<'a>,
    part_start: usize,
    layout: PartitionLayout,
    vl: usize,
    nows: &'a [i64],
    d: u64,
    cursor: &'a mut Cursor,
    buf: &'a mut AcVec<i64>,
    out: &'a mut [usize],
}

impl<const IS_DESC: bool, const IS_UPPER: bool, const ADDS: bool, const IS_256: bool> SimdTask
    for DecNarrowI64EdgeTask<'_, IS_DESC, IS_UPPER, ADDS, IS_256>
{
    type Output = KernelResult<()>;

    #[inline(always)]
    fn run<S: IsaSimd>(self, simd: S) -> KernelResult<()> {
        // SAFETY: validated by `dispatch_dec_narrow_i64_edge`.
        unsafe {
            move_on_dec_narrow_i64::<S, IS_DESC, IS_UPPER, ADDS, IS_256>(
                simd,
                self.cells,
                self.order,
                self.part_start,
                self.layout,
                self.vl,
                self.nows,
                self.d,
                self.cursor,
                self.buf,
                self.out,
            )
        }
    }
}

/// Narrow-to-`i64x8` SIMD fast path for `DECIMAL128` (`IS_256 = false`) and `DECIMAL256`
/// (`IS_256 = true`) when all non-NULL partition values fit in `[i64::MIN + 1, i64::MAX]`.
#[allow(clippy::too_many_arguments)]
unsafe fn dispatch_dec_narrow_i64_edge<const IS_UPPER: bool, const IS_256: bool>(
    tier: Tier,
    col: RangeColumn,
    order: Order,
    part_start: usize,
    layout: PartitionLayout,
    vl: usize,
    nows: &[i64],
    bound: Bound,
    cursor: &mut Cursor,
    buf: &mut AcVec<i64>,
    out: &mut [usize],
) -> KernelResult<()> {
    let is_following = bound.is_following();
    let d = if bound.is_bounded() {
        if bound.offset.has_high_words() || bound.offset.as_u64() == u64::MAX {
            let target = if is_following {
                layout.v_end
            } else {
                layout.v_start
            };
            out.fill(target);
            cursor.part_start = part_start;
            cursor.next = target;
            return Ok(());
        }
        bound.offset.as_u64()
    } else {
        0
    };
    let is_desc = col.is_desc;
    let adds = is_desc ^ is_following;
    let cells = col.cells;
    match (is_desc, adds) {
        (false, false) => dispatch(
            tier,
            DecNarrowI64EdgeTask::<false, IS_UPPER, false, IS_256> {
                cells,
                order,
                part_start,
                layout,
                vl,
                nows,
                d,
                cursor,
                buf,
                out,
            },
        ),
        (false, true) => dispatch(
            tier,
            DecNarrowI64EdgeTask::<false, IS_UPPER, true, IS_256> {
                cells,
                order,
                part_start,
                layout,
                vl,
                nows,
                d,
                cursor,
                buf,
                out,
            },
        ),
        (true, false) => dispatch(
            tier,
            DecNarrowI64EdgeTask::<true, IS_UPPER, false, IS_256> {
                cells,
                order,
                part_start,
                layout,
                vl,
                nows,
                d,
                cursor,
                buf,
                out,
            },
        ),
        (true, true) => dispatch(
            tier,
            DecNarrowI64EdgeTask::<true, IS_UPPER, true, IS_256> {
                cells,
                order,
                part_start,
                layout,
                vl,
                nows,
                d,
                cursor,
                buf,
                out,
            },
        ),
    }
}

#[inline(always)]
#[allow(clippy::too_many_arguments)]
unsafe fn move_on_dec_narrow_i64<
    S: IsaSimd,
    const IS_DESC: bool,
    const IS_UPPER: bool,
    const ADDS: bool,
    const IS_256: bool,
>(
    simd: S,
    cells: Cells,
    order: Order,
    part_start: usize,
    layout: PartitionLayout,
    vl: usize,
    nows: &[i64],
    d: u64,
    cursor: &mut Cursor,
    buf: &mut AcVec<i64>,
    out: &mut [usize],
) -> KernelResult<()> {
    let v_start = layout.v_start;
    let v_end = layout.v_end;
    let mut next = if vl == v_start {
        v_start
    } else if cursor.part_start == part_start {
        cursor.next
    } else {
        let first_now = nows[0];
        let (mut lo, mut hi) = (v_start, v_end);
        while lo < hi {
            let mid = lo + ((hi - lo) >> 1);
            // SAFETY: forwarded to the caller.
            let x = unsafe {
                if IS_256 {
                    cells.read::<Decimal256>(order.row(mid)).0[3] as i64
                } else {
                    cells.read::<Decimal128>(order.row(mid)).0[1] as i64
                }
            };
            if before_i64_checked::<IS_DESC, IS_UPPER, ADDS>(x, first_now, d) {
                lo = mid + 1;
            } else {
                hi = mid;
            }
        }
        lo
    };

    let mut done = 0;
    while done < out.len() {
        if next >= v_end {
            out[done..].fill(v_end);
            next = v_end;
            break;
        }
        if (IS_DESC ^ ADDS) && !in_bounds_i64::<ADDS>(nows[done], d) {
            out[done..].fill(v_end);
            next = v_end;
            break;
        }
        let load_end = v_end.min(next + SPAN);
        let is_at_v_end = load_end == v_end;
        // SAFETY: forwarded to the caller.
        unsafe {
            if IS_256 {
                gather_dec256_as_i64(cells, order, next..load_end, buf)?;
            } else {
                gather_dec128_as_i64(cells, order, next..load_end, buf)?;
            }
        }
        let vals = &buf.as_slice()[..load_end - next];
        let start = next;
        let mut index = 0;
        done += leave_i64::<S, IS_DESC, IS_UPPER, ADDS>(
            simd,
            vals,
            &nows[done..],
            d,
            start,
            &mut index,
            &mut out[done..],
            is_at_v_end,
        );
        next = start + index;
    }
    cursor.part_start = part_start;
    cursor.next = next;
    Ok(())
}

// --- Wide `i128` path ---

#[inline(always)]
fn in_bounds_i128<const ADDS: bool>(now: i128, d: u128) -> bool {
    if ADDS {
        d <= now.abs_diff(i128::MAX)
    } else {
        d <= now.abs_diff(i128::MIN + 1)
    }
}

#[inline(always)]
fn limit_i128<const ADDS: bool>(now: i128, d: u128) -> i128 {
    if ADDS {
        now.wrapping_add(d as i128)
    } else {
        now.wrapping_sub(d as i128)
    }
}

#[inline(always)]
fn before_i128<const IS_DESC: bool, const IS_UPPER: bool>(x: i128, lim: i128) -> bool {
    match (IS_DESC, IS_UPPER) {
        (false, false) => x < lim,
        (false, true) => x <= lim,
        (true, false) => x > lim,
        (true, true) => x >= lim,
    }
}

#[inline(always)]
fn before_i128_checked<const IS_DESC: bool, const IS_UPPER: bool, const ADDS: bool>(
    x: i128,
    now: i128,
    d: u128,
) -> bool {
    if !in_bounds_i128::<ADDS>(now, d) {
        return IS_DESC ^ ADDS;
    }
    before_i128::<IS_DESC, IS_UPPER>(x, limit_i128::<ADDS>(now, d))
}

#[inline(always)]
fn gallop_i128<const IS_DESC: bool, const IS_UPPER: bool>(
    vals: &[i128],
    from: usize,
    lim: i128,
) -> usize {
    let len = vals.len();
    let mut lo = from;
    let mut step = 1usize;
    while lo + step < len && before_i128::<IS_DESC, IS_UPPER>(vals[lo + step], lim) {
        lo += step;
        step <<= 1;
    }
    let mut hi = (lo + step).min(len);
    while lo < hi {
        let mid = lo + ((hi - lo) >> 1);
        if before_i128::<IS_DESC, IS_UPPER>(vals[mid], lim) {
            lo = mid + 1;
        } else {
            hi = mid;
        }
    }
    lo
}

#[inline(always)]
#[allow(clippy::too_many_arguments)]
unsafe fn dispatch_i128_edge<const IS_UPPER: bool>(
    col: RangeColumn,
    order: Order,
    part_start: usize,
    layout: PartitionLayout,
    vl: usize,
    nows: &[i128],
    bound: Bound,
    cursor: &mut Cursor,
    buf: &mut AcVec<i128>,
    out: &mut [usize],
) -> KernelResult<()> {
    let d = if bound.is_bounded() {
        bound.offset.as_u128()
    } else {
        0
    };
    let is_following = bound.is_following();
    if d == u128::MAX {
        let target = if is_following {
            layout.v_end
        } else {
            layout.v_start
        };
        out.fill(target);
        cursor.part_start = part_start;
        cursor.next = target;
        return Ok(());
    }
    let is_desc = col.is_desc;
    let adds = is_desc ^ is_following;
    // SAFETY: forwarded to the caller.
    unsafe {
        match (is_desc, adds) {
            (false, false) => move_on_i128::<false, IS_UPPER, false>(
                col.cells, order, part_start, layout, vl, nows, d, cursor, buf, out,
            ),
            (false, true) => move_on_i128::<false, IS_UPPER, true>(
                col.cells, order, part_start, layout, vl, nows, d, cursor, buf, out,
            ),
            (true, false) => move_on_i128::<true, IS_UPPER, false>(
                col.cells, order, part_start, layout, vl, nows, d, cursor, buf, out,
            ),
            (true, true) => move_on_i128::<true, IS_UPPER, true>(
                col.cells, order, part_start, layout, vl, nows, d, cursor, buf, out,
            ),
        }
    }
}

#[inline(always)]
#[allow(clippy::too_many_arguments)]
unsafe fn move_on_i128<const IS_DESC: bool, const IS_UPPER: bool, const ADDS: bool>(
    cells: Cells,
    order: Order,
    part_start: usize,
    layout: PartitionLayout,
    vl: usize,
    nows: &[i128],
    d: u128,
    cursor: &mut Cursor,
    buf: &mut AcVec<i128>,
    out: &mut [usize],
) -> KernelResult<()> {
    let v_start = layout.v_start;
    let v_end = layout.v_end;
    let mut next = if vl == v_start {
        v_start
    } else if cursor.part_start == part_start {
        cursor.next
    } else {
        let first_now = nows[0];
        let (mut lo, mut hi) = (v_start, v_end);
        while lo < hi {
            let mid = lo + ((hi - lo) >> 1);
            // SAFETY: forwarded to the caller.
            let x = unsafe { read_dec128(cells, order.row(mid)) };
            if before_i128_checked::<IS_DESC, IS_UPPER, ADDS>(x, first_now, d) {
                lo = mid + 1;
            } else {
                hi = mid;
            }
        }
        lo
    };

    let mut done = 0;
    while done < out.len() {
        if next >= v_end {
            out[done..].fill(v_end);
            next = v_end;
            break;
        }
        if (IS_DESC ^ ADDS) && !in_bounds_i128::<ADDS>(nows[done], d) {
            out[done..].fill(v_end);
            next = v_end;
            break;
        }
        let load_end = v_end.min(next + SPAN);
        let is_at_v_end = load_end == v_end;
        // SAFETY: forwarded to the caller.
        unsafe { gather_dec128(cells, order, next..load_end, buf) }?;
        let vals = &buf.as_slice()[..load_end - next];
        let start = next;
        let mut index = 0;
        done += leave_i128::<IS_DESC, IS_UPPER, ADDS>(
            vals,
            &nows[done..],
            d,
            start,
            &mut index,
            &mut out[done..],
            is_at_v_end,
        );
        next = start + index;
    }
    cursor.part_start = part_start;
    cursor.next = next;
    Ok(())
}

#[inline(always)]
#[allow(clippy::too_many_arguments)]
fn leave_i128<const IS_DESC: bool, const IS_UPPER: bool, const ADDS: bool>(
    vals: &[i128],
    nows: &[i128],
    d: u128,
    start: usize,
    next: &mut usize,
    out: &mut [usize],
    is_at_v_end: bool,
) -> usize {
    let mut done = 0;
    let mut cur = *next;
    while done < nows.len() {
        // Fast 8-row Path A / Path 0 when all 8 are in-bounds.
        if done + LANES <= nows.len()
            && in_bounds_i128::<ADDS>(nows[done], d)
            && in_bounds_i128::<ADDS>(nows[done + LANES - 1], d)
            && cur < vals.len()
        {
            let lim_last = limit_i128::<ADDS>(nows[done + LANES - 1], d);
            if !before_i128::<IS_DESC, IS_UPPER>(vals[cur], lim_last) {
                out[done..done + LANES].fill(start + cur);
                done += LANES;
                continue;
            }
            if nows[done] == nows[done + LANES - 1] {
                cur += 1;
                if cur + 8 < vals.len() && before_i128::<IS_DESC, IS_UPPER>(vals[cur + 8], lim_last)
                {
                    cur = gallop_i128::<IS_DESC, IS_UPPER>(vals, cur + 8, lim_last);
                } else {
                    while cur < vals.len() && before_i128::<IS_DESC, IS_UPPER>(vals[cur], lim_last)
                    {
                        cur += 1;
                    }
                }
                if cur < vals.len() || is_at_v_end {
                    out[done..done + LANES].fill(start + cur);
                    done += LANES;
                    continue;
                }
                *next = cur;
                return done;
            }
        }
        let now = nows[done];
        if !in_bounds_i128::<ADDS>(now, d) {
            if IS_DESC ^ ADDS {
                *next = vals.len();
                if is_at_v_end {
                    out[done..].fill(start + vals.len());
                    return nows.len();
                }
                return done;
            }
            out[done] = start + cur;
            done += 1;
            continue;
        }
        let lim = limit_i128::<ADDS>(now, d);
        if cur + 8 < vals.len() && before_i128::<IS_DESC, IS_UPPER>(vals[cur + 8], lim) {
            cur = gallop_i128::<IS_DESC, IS_UPPER>(vals, cur + 8, lim);
        } else {
            while cur < vals.len() && before_i128::<IS_DESC, IS_UPPER>(vals[cur], lim) {
                cur += 1;
            }
        }
        if cur == vals.len() {
            *next = cur;
            if is_at_v_end {
                out[done..].fill(start + cur);
                return nows.len();
            }
            return done;
        }
        out[done] = start + cur;
        done += 1;
    }
    *next = cur;
    done
}

// --- Wide `I256` path ---

#[inline(always)]
const fn flip_i256(v: I256) -> U256 {
    U256 { hi: (v.hi as u128) ^ (1u128 << 127), lo: v.lo }
}

#[inline(always)]
const fn unflip_u256(u: U256) -> I256 {
    I256 { hi: (u.hi ^ (1u128 << 127)) as i128, lo: u.lo }
}

#[inline(always)]
fn in_bounds_i256<const ADDS: bool>(now: I256, d: U256) -> bool {
    let u = flip_i256(now);
    if ADDS {
        d <= U256_MAX.wrapping_sub(u)
    } else {
        d <= u.wrapping_sub(U256::ONE)
    }
}

#[inline(always)]
fn limit_i256<const ADDS: bool>(now: I256, d: U256) -> I256 {
    let u = flip_i256(now);
    let res = if ADDS {
        u.wrapping_add(d)
    } else {
        u.wrapping_sub(d)
    };
    unflip_u256(res)
}

#[inline(always)]
fn before_i256<const IS_DESC: bool, const IS_UPPER: bool>(x: I256, lim: I256) -> bool {
    match (IS_DESC, IS_UPPER) {
        (false, false) => x < lim,
        (false, true) => x <= lim,
        (true, false) => x > lim,
        (true, true) => x >= lim,
    }
}

#[inline(always)]
fn before_i256_checked<const IS_DESC: bool, const IS_UPPER: bool, const ADDS: bool>(
    x: I256,
    now: I256,
    d: U256,
) -> bool {
    if !in_bounds_i256::<ADDS>(now, d) {
        return IS_DESC ^ ADDS;
    }
    before_i256::<IS_DESC, IS_UPPER>(x, limit_i256::<ADDS>(now, d))
}

#[inline(always)]
fn gallop_i256<const IS_DESC: bool, const IS_UPPER: bool>(
    vals: &[I256],
    from: usize,
    lim: I256,
) -> usize {
    let len = vals.len();
    let mut lo = from;
    let mut step = 1usize;
    while lo + step < len && before_i256::<IS_DESC, IS_UPPER>(vals[lo + step], lim) {
        lo += step;
        step <<= 1;
    }
    let mut hi = (lo + step).min(len);
    while lo < hi {
        let mid = lo + ((hi - lo) >> 1);
        if before_i256::<IS_DESC, IS_UPPER>(vals[mid], lim) {
            lo = mid + 1;
        } else {
            hi = mid;
        }
    }
    lo
}

#[inline(always)]
#[allow(clippy::too_many_arguments)]
unsafe fn dispatch_i256_edge<const IS_UPPER: bool>(
    col: RangeColumn,
    order: Order,
    part_start: usize,
    layout: PartitionLayout,
    vl: usize,
    nows: &[I256],
    bound: Bound,
    cursor: &mut Cursor,
    buf: &mut AcVec<I256>,
    out: &mut [usize],
) -> KernelResult<()> {
    let d = if bound.is_bounded() {
        bound.offset.as_u256()
    } else {
        U256::ZERO
    };
    let is_following = bound.is_following();
    if d == U256_MAX {
        let target = if is_following {
            layout.v_end
        } else {
            layout.v_start
        };
        out.fill(target);
        cursor.part_start = part_start;
        cursor.next = target;
        return Ok(());
    }
    let is_desc = col.is_desc;
    let adds = is_desc ^ is_following;
    // SAFETY: forwarded to the caller.
    unsafe {
        match (is_desc, adds) {
            (false, false) => move_on_i256::<false, IS_UPPER, false>(
                col.cells, order, part_start, layout, vl, nows, d, cursor, buf, out,
            ),
            (false, true) => move_on_i256::<false, IS_UPPER, true>(
                col.cells, order, part_start, layout, vl, nows, d, cursor, buf, out,
            ),
            (true, false) => move_on_i256::<true, IS_UPPER, false>(
                col.cells, order, part_start, layout, vl, nows, d, cursor, buf, out,
            ),
            (true, true) => move_on_i256::<true, IS_UPPER, true>(
                col.cells, order, part_start, layout, vl, nows, d, cursor, buf, out,
            ),
        }
    }
}

#[inline(always)]
#[allow(clippy::too_many_arguments)]
unsafe fn move_on_i256<const IS_DESC: bool, const IS_UPPER: bool, const ADDS: bool>(
    cells: Cells,
    order: Order,
    part_start: usize,
    layout: PartitionLayout,
    vl: usize,
    nows: &[I256],
    d: U256,
    cursor: &mut Cursor,
    buf: &mut AcVec<I256>,
    out: &mut [usize],
) -> KernelResult<()> {
    let v_start = layout.v_start;
    let v_end = layout.v_end;
    let mut next = if vl == v_start {
        v_start
    } else if cursor.part_start == part_start {
        cursor.next
    } else {
        let first_now = nows[0];
        let (mut lo, mut hi) = (v_start, v_end);
        while lo < hi {
            let mid = lo + ((hi - lo) >> 1);
            // SAFETY: forwarded to the caller.
            let x = unsafe { read_dec256(cells, order.row(mid)) };
            if before_i256_checked::<IS_DESC, IS_UPPER, ADDS>(x, first_now, d) {
                lo = mid + 1;
            } else {
                hi = mid;
            }
        }
        lo
    };

    let mut done = 0;
    while done < out.len() {
        if next >= v_end {
            out[done..].fill(v_end);
            next = v_end;
            break;
        }
        if (IS_DESC ^ ADDS) && !in_bounds_i256::<ADDS>(nows[done], d) {
            out[done..].fill(v_end);
            next = v_end;
            break;
        }
        let load_end = v_end.min(next + SPAN);
        let is_at_v_end = load_end == v_end;
        // SAFETY: forwarded to the caller.
        unsafe { gather_dec256(cells, order, next..load_end, buf) }?;
        let vals = &buf.as_slice()[..load_end - next];
        let start = next;
        let mut index = 0;
        done += leave_i256::<IS_DESC, IS_UPPER, ADDS>(
            vals,
            &nows[done..],
            d,
            start,
            &mut index,
            &mut out[done..],
            is_at_v_end,
        );
        next = start + index;
    }
    cursor.part_start = part_start;
    cursor.next = next;
    Ok(())
}

#[inline(always)]
#[allow(clippy::too_many_arguments)]
fn leave_i256<const IS_DESC: bool, const IS_UPPER: bool, const ADDS: bool>(
    vals: &[I256],
    nows: &[I256],
    d: U256,
    start: usize,
    next: &mut usize,
    out: &mut [usize],
    is_at_v_end: bool,
) -> usize {
    let mut done = 0;
    let mut cur = *next;
    while done < nows.len() {
        if done + LANES <= nows.len()
            && in_bounds_i256::<ADDS>(nows[done], d)
            && in_bounds_i256::<ADDS>(nows[done + LANES - 1], d)
            && cur < vals.len()
        {
            let lim_last = limit_i256::<ADDS>(nows[done + LANES - 1], d);
            if !before_i256::<IS_DESC, IS_UPPER>(vals[cur], lim_last) {
                out[done..done + LANES].fill(start + cur);
                done += LANES;
                continue;
            }
            if nows[done] == nows[done + LANES - 1] {
                cur += 1;
                if cur + 8 < vals.len() && before_i256::<IS_DESC, IS_UPPER>(vals[cur + 8], lim_last)
                {
                    cur = gallop_i256::<IS_DESC, IS_UPPER>(vals, cur + 8, lim_last);
                } else {
                    while cur < vals.len() && before_i256::<IS_DESC, IS_UPPER>(vals[cur], lim_last)
                    {
                        cur += 1;
                    }
                }
                if cur < vals.len() || is_at_v_end {
                    out[done..done + LANES].fill(start + cur);
                    done += LANES;
                    continue;
                }
                *next = cur;
                return done;
            }
        }
        let now = nows[done];
        if !in_bounds_i256::<ADDS>(now, d) {
            if IS_DESC ^ ADDS {
                *next = vals.len();
                if is_at_v_end {
                    out[done..].fill(start + vals.len());
                    return nows.len();
                }
                return done;
            }
            out[done] = start + cur;
            done += 1;
            continue;
        }
        let lim = limit_i256::<ADDS>(now, d);
        if cur + 8 < vals.len() && before_i256::<IS_DESC, IS_UPPER>(vals[cur + 8], lim) {
            cur = gallop_i256::<IS_DESC, IS_UPPER>(vals, cur + 8, lim);
        } else {
            while cur < vals.len() && before_i256::<IS_DESC, IS_UPPER>(vals[cur], lim) {
                cur += 1;
            }
        }
        if cur == vals.len() {
            *next = cur;
            if is_at_v_end {
                out[done..].fill(start + cur);
                return nows.len();
            }
            return done;
        }
        out[done] = start + cur;
        done += 1;
    }
    *next = cur;
    done
}
