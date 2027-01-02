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

//! Window frames (`ROWS`, `GROUPS`, SQL:2011 `RANGE`, QuestDB legacy time `RANGE`), exclusion
//! clauses (`EXCLUDE NO OTHERS`, `EXCLUDE CURRENT ROW`, `EXCLUDE GROUP`, `EXCLUDE TIES`), and
//! shared per-piece frame bound and peer-group caches.

mod groups;
mod legacy;
mod sql_range;

pub(crate) use groups::{fill_peer_hi, fill_peer_lo, GroupsEdges};
pub(crate) use legacy::{has_time_entered, has_time_left, LegacyRangeEdges};
pub(crate) use sql_range::{is_supported_range_type, SqlRangeEdges};

use crate::allocator::{AcVec, QdbAllocator};
use crate::kernel::error::{KernelError, KernelResult};
use crate::kernel::expr::ops::decimal::wide::U256;
use crate::kernel::expr::types::{tag, SqlType};
use crate::kernel::simd::{dispatch, Simd as IsaSimd, SimdTask, Tier};
use crate::kernel::window::memory::{Cells, Order, Stretch};
use crate::kernel::window::{Rows, Run, PIECE};
use std::cmp::Ordering;
use std::ops::Range;
use std::simd::cmp::SimdOrd;
use std::simd::num::SimdInt;
use std::simd::{i64x8, Simd};

/// Legacy sentinel for `UNBOUNDED PRECEDING` in `i64` helpers and tests.
pub const UNBOUNDED_PRECEDING: i64 = i64::MIN;
/// Legacy sentinel for `UNBOUNDED FOLLOWING` in `i64` helpers and tests.
#[cfg(test)]
pub const UNBOUNDED_FOLLOWING: i64 = i64::MAX;

/// QuestDB's sentinel for SQL NULL in `TIMESTAMP`, `DATE`, and `LONG` columns.
pub(super) const NULL_TIME: i64 = i64::MIN;

/// The most values an edge copies at once when `order` is not contiguous.
pub(super) const SPAN: usize = 4 * PIECE;
/// The 64-bit rows an edge moves on together.
pub(super) const LANES: usize = 8;
/// The maximum steps the SIMD tie-skipping block loop counts per chunk.
pub(super) const CLOSE: usize = 64;

/// Framing unit of a window specification.
#[derive(Copy, Clone, Debug, PartialEq, Eq, Hash)]
#[repr(u8)]
pub enum FrameMode {
    /// Physical row offsets (`ROWS`).
    Rows = 0,
    /// SQL:2011 peer-aware value-range framing (`RANGE`).
    Range = 1,
    /// SQL:2011 peer-group counting (`GROUPS`).
    Groups = 2,
    /// QuestDB legacy designated-timestamp row-ending `RANGE` (backward-only).
    LegacyTimeRange = 3,
}

impl FrameMode {
    pub fn from_u8(code: u8) -> KernelResult<Self> {
        match code {
            0 => Ok(Self::Rows),
            1 => Ok(Self::Range),
            2 => Ok(Self::Groups),
            3 => Ok(Self::LegacyTimeRange),
            _ => Err(KernelError::invalid(format!("invalid frame mode: {code}"))),
        }
    }
}

/// Kind of a window frame boundary.
#[derive(Copy, Clone, Debug, PartialEq, Eq, Hash)]
#[repr(u8)]
pub enum BoundKind {
    UnboundedPreceding = 0,
    Preceding = 1,
    CurrentRow = 2,
    Following = 3,
    UnboundedFollowing = 4,
}

impl BoundKind {
    pub fn from_u8(code: u8) -> KernelResult<Self> {
        match code {
            0 => Ok(Self::UnboundedPreceding),
            1 => Ok(Self::Preceding),
            2 => Ok(Self::CurrentRow),
            3 => Ok(Self::Following),
            4 => Ok(Self::UnboundedFollowing),
            _ => Err(KernelError::invalid(format!(
                "invalid frame bound kind: {code}"
            ))),
        }
    }
}

/// SQL:2011 window frame exclusion clause.
#[derive(Copy, Clone, Debug, PartialEq, Eq, Hash)]
#[repr(u8)]
pub enum Exclusion {
    NoOthers = 0,
    CurrentRow = 1,
    Group = 2,
    Ties = 3,
}

impl Exclusion {
    pub fn from_u8(code: u8) -> KernelResult<Self> {
        match code {
            0 => Ok(Self::NoOthers),
            1 => Ok(Self::CurrentRow),
            2 => Ok(Self::Group),
            3 => Ok(Self::Ties),
            _ => Err(KernelError::invalid(format!(
                "invalid frame exclusion: {code}"
            ))),
        }
    }
}

/// Non-negative 256-bit little-endian frame bound offset magnitude.
#[derive(Copy, Clone, Debug, Default, PartialEq, Eq, Hash)]
pub struct BoundOffset {
    pub words: [u64; 4],
}

impl BoundOffset {
    pub const ZERO: Self = Self { words: [0; 4] };

    #[inline(always)]
    pub const fn u64(v: u64) -> Self {
        Self { words: [v, 0, 0, 0] }
    }

    #[cfg(test)]
    #[inline(always)]
    pub const fn u128(v: u128) -> Self {
        Self { words: [v as u64, (v >> 64) as u64, 0, 0] }
    }

    #[cfg(test)]
    #[inline(always)]
    pub const fn u256(v: U256) -> Self {
        Self {
            words: [
                v.lo as u64,
                (v.lo >> 64) as u64,
                v.hi as u64,
                (v.hi >> 64) as u64,
            ],
        }
    }

    #[inline(always)]
    pub fn f64(v: f64) -> Self {
        let bits = if v == 0.0 { 0u64 } else { v.to_bits() };
        Self::u64(bits)
    }

    #[inline(always)]
    pub const fn is_zero(self) -> bool {
        (self.words[0] | self.words[1] | self.words[2] | self.words[3]) == 0
    }

    #[inline(always)]
    pub const fn has_high_words(self) -> bool {
        (self.words[1] | self.words[2] | self.words[3]) != 0
    }

    #[inline(always)]
    pub const fn as_u64(self) -> u64 {
        self.words[0]
    }

    #[inline(always)]
    pub const fn as_u128(self) -> u128 {
        self.words[0] as u128 | ((self.words[1] as u128) << 64)
    }

    #[inline(always)]
    pub const fn as_u256(self) -> U256 {
        U256 {
            lo: self.as_u128(),
            hi: self.words[2] as u128 | ((self.words[3] as u128) << 64),
        }
    }

    #[inline(always)]
    pub fn as_f64(self) -> f64 {
        f64::from_bits(self.words[0])
    }

    #[inline(always)]
    pub const fn cmp_u256(self, other: Self) -> Ordering {
        let mut i = 4;
        while i > 0 {
            i -= 1;
            if self.words[i] < other.words[i] {
                return Ordering::Less;
            }
            if self.words[i] > other.words[i] {
                return Ordering::Greater;
            }
        }
        Ordering::Equal
    }
}

/// One end (`lo` or `hi`) of a window [`Frame`].
#[derive(Copy, Clone, Debug, PartialEq, Eq, Hash)]
pub struct Bound {
    pub kind: BoundKind,
    pub offset: BoundOffset,
}

impl Bound {
    pub const UNBOUNDED_PRECEDING: Self = Self {
        kind: BoundKind::UnboundedPreceding,
        offset: BoundOffset::ZERO,
    };
    pub const CURRENT_ROW: Self = Self {
        kind: BoundKind::CurrentRow,
        offset: BoundOffset::ZERO,
    };
    pub const UNBOUNDED_FOLLOWING: Self = Self {
        kind: BoundKind::UnboundedFollowing,
        offset: BoundOffset::ZERO,
    };

    #[inline(always)]
    pub const fn preceding(offset: u64) -> Self {
        Self {
            kind: BoundKind::Preceding,
            offset: BoundOffset::u64(offset),
        }
    }

    #[inline(always)]
    pub const fn following(offset: u64) -> Self {
        Self {
            kind: BoundKind::Following,
            offset: BoundOffset::u64(offset),
        }
    }

    #[cfg(test)]
    #[inline(always)]
    pub const fn preceding_offset(offset: BoundOffset) -> Self {
        Self { kind: BoundKind::Preceding, offset }
    }

    #[cfg(test)]
    #[inline(always)]
    pub const fn following_offset(offset: BoundOffset) -> Self {
        Self { kind: BoundKind::Following, offset }
    }

    #[inline(always)]
    pub const fn is_unbounded_preceding(self) -> bool {
        matches!(self.kind, BoundKind::UnboundedPreceding)
    }

    #[inline(always)]
    pub const fn is_unbounded_following(self) -> bool {
        matches!(self.kind, BoundKind::UnboundedFollowing)
    }

    #[inline(always)]
    pub const fn is_current_row(self) -> bool {
        matches!(self.kind, BoundKind::CurrentRow)
    }

    #[inline(always)]
    pub const fn is_preceding(self) -> bool {
        matches!(self.kind, BoundKind::Preceding)
    }

    #[inline(always)]
    pub const fn is_following(self) -> bool {
        matches!(self.kind, BoundKind::Following)
    }

    #[inline(always)]
    pub const fn is_bounded(self) -> bool {
        matches!(self.kind, BoundKind::Preceding | BoundKind::Following)
    }
}

/// Full SQL:2011 window frame specification (plus QuestDB legacy time `RANGE`).
#[derive(Copy, Clone, Debug, PartialEq, Eq, Hash)]
pub struct Frame {
    pub mode: FrameMode,
    pub lo: Bound,
    pub hi: Bound,
    pub exclusion: Exclusion,
}

impl Frame {
    /// Whole partition with no rows excluded.
    pub const WHOLE: Self = Self {
        mode: FrameMode::Rows,
        lo: Bound::UNBOUNDED_PRECEDING,
        hi: Bound::UNBOUNDED_FOLLOWING,
        exclusion: Exclusion::NoOthers,
    };

    /// Physical running frame from the first row of the partition through the current row.
    pub const RUNNING: Self = Self {
        mode: FrameMode::Rows,
        lo: Bound::UNBOUNDED_PRECEDING,
        hi: Bound::CURRENT_ROW,
        exclusion: Exclusion::NoOthers,
    };

    /// Validates and canonicalizes a window frame.
    pub fn new(
        mut mode: FrameMode,
        mut lo: Bound,
        mut hi: Bound,
        mut exclusion: Exclusion,
    ) -> KernelResult<Self> {
        if lo.is_unbounded_following() || hi.is_unbounded_preceding() {
            return Err(KernelError::invalid(format!(
                "invalid frame bounds: {mode:?} {lo:?}..{hi:?}"
            )));
        }
        if (!lo.is_bounded() && !lo.offset.is_zero()) || (!hi.is_bounded() && !hi.offset.is_zero())
        {
            return Err(KernelError::invalid(
                "non-zero offset on UNBOUNDED or CURRENT ROW frame bound",
            ));
        }
        if mode != FrameMode::Range && (lo.offset.has_high_words() || hi.offset.has_high_words()) {
            return Err(KernelError::invalid(
                "frame offset exceeds 64 bits for non-RANGE frame mode",
            ));
        }
        if mode == FrameMode::LegacyTimeRange
            && (lo.is_following()
                || hi.is_following()
                || (hi.is_unbounded_following() && !lo.is_unbounded_preceding()))
        {
            return Err(KernelError::invalid(format!(
                "invalid legacy RANGE frame: {lo:?}..{hi:?}"
            )));
        }

        // Canonicalize zero offsets (`0 PRECEDING` / `0 FOLLOWING`) to `CURRENT ROW`.
        if lo.is_bounded() && lo.offset.is_zero() {
            lo = Bound::CURRENT_ROW;
        }
        if hi.is_bounded() && hi.offset.is_zero() {
            hi = Bound::CURRENT_ROW;
        }

        // `UNBOUNDED PRECEDING .. UNBOUNDED FOLLOWING` spans the entire partition in every mode.
        if lo.is_unbounded_preceding() && hi.is_unbounded_following() {
            mode = FrameMode::Rows;
            return Ok(Self { mode, lo, hi, exclusion });
        }

        match mode {
            FrameMode::Rows => {
                if exclusion == Exclusion::CurrentRow {
                    if hi.is_current_row()
                        && matches!(
                            lo.kind,
                            BoundKind::UnboundedPreceding
                                | BoundKind::Preceding
                                | BoundKind::CurrentRow
                        )
                    {
                        hi = Bound::preceding(1);
                        exclusion = Exclusion::NoOthers;
                    } else if lo.is_current_row()
                        && matches!(
                            hi.kind,
                            BoundKind::CurrentRow
                                | BoundKind::Following
                                | BoundKind::UnboundedFollowing
                        )
                    {
                        lo = Bound::following(1);
                        exclusion = Exclusion::NoOthers;
                    } else if hi.is_preceding() || lo.is_following() {
                        exclusion = Exclusion::NoOthers;
                    }
                }
            }
            FrameMode::LegacyTimeRange => {
                if exclusion == Exclusion::CurrentRow {
                    if hi.is_current_row() {
                        hi = Bound::preceding(1);
                        exclusion = Exclusion::NoOthers;
                    } else if hi.is_preceding() {
                        exclusion = Exclusion::NoOthers;
                    }
                }
                // Without a distance to count, legacy `RANGE UNBOUNDED PRECEDING .. CURRENT ROW`
                // ends at the current physical row.
                if lo.is_unbounded_preceding()
                    && hi.is_current_row()
                    && exclusion == Exclusion::NoOthers
                {
                    mode = FrameMode::Rows;
                }
            }
            FrameMode::Groups => {
                if hi.is_preceding() || lo.is_following() {
                    // The current peer group lies strictly outside `[lo, hi]`.
                    exclusion = Exclusion::NoOthers;
                } else if exclusion == Exclusion::Group {
                    if hi.is_current_row()
                        && matches!(
                            lo.kind,
                            BoundKind::UnboundedPreceding
                                | BoundKind::Preceding
                                | BoundKind::CurrentRow
                        )
                    {
                        hi = Bound::preceding(1);
                        exclusion = Exclusion::NoOthers;
                    } else if lo.is_current_row()
                        && matches!(
                            hi.kind,
                            BoundKind::CurrentRow
                                | BoundKind::Following
                                | BoundKind::UnboundedFollowing
                        )
                    {
                        lo = Bound::following(1);
                        exclusion = Exclusion::NoOthers;
                    }
                }
            }
            FrameMode::Range => {
                // Keep exclusions on `RANGE` even when `hi == Preceding(_)` or `lo == Following(_)`
                // because NULL rows still match `[n_start, n_end)` and can be excluded!
            }
        }

        Ok(Self { mode, lo, hi, exclusion })
    }

    /// Validates `RANGE` value-offset encodings against the single ORDER BY column's `SqlType`
    /// and canonicalizes `-0.0` float/double offsets to `CURRENT ROW`.
    pub fn validate_for_type(self, ty: Option<SqlType>) -> KernelResult<Self> {
        if !self.has_value_offset() {
            return Ok(self);
        }
        let ty = ty.ok_or_else(|| {
            KernelError::invalid("RANGE frame with offset requires a single ORDER BY expression")
        })?;
        if !is_supported_range_type(ty) {
            return Err(KernelError::invalid(format!(
                "RANGE frame offset is not supported for ORDER BY type {ty}"
            )));
        }
        let lo = validate_range_bound(self.lo, ty)?;
        let hi = validate_range_bound(self.hi, ty)?;
        Self::new(self.mode, lo, hi, self.exclusion)
    }

    /// Convenience constructor for `ROWS` frames.
    pub fn rows(lo: Bound, hi: Bound, exclusion: Exclusion) -> KernelResult<Self> {
        Self::new(FrameMode::Rows, lo, hi, exclusion)
    }

    /// Convenience constructor for `GROUPS` frames.
    #[cfg(test)]
    pub fn groups(lo: Bound, hi: Bound, exclusion: Exclusion) -> KernelResult<Self> {
        Self::new(FrameMode::Groups, lo, hi, exclusion)
    }

    /// Convenience constructor for SQL:2011 `RANGE` frames.
    #[cfg(test)]
    pub fn range(lo: Bound, hi: Bound, exclusion: Exclusion) -> KernelResult<Self> {
        Self::new(FrameMode::Range, lo, hi, exclusion)
    }

    /// Builds a `Frame` from the legacy `(is_range, lo, hi, is_excluding_current)` encoding.
    #[cfg(test)]
    pub fn from_legacy(
        is_range: bool,
        lo: i64,
        hi: i64,
        is_excluding_current: bool,
    ) -> KernelResult<Self> {
        let decode = |v: i64| match v {
            UNBOUNDED_PRECEDING => Bound::UNBOUNDED_PRECEDING,
            UNBOUNDED_FOLLOWING => Bound::UNBOUNDED_FOLLOWING,
            0 => Bound::CURRENT_ROW,
            n if n < 0 => Bound::preceding(n.unsigned_abs()),
            n => Bound::following(n as u64),
        };
        let mode = if is_range {
            FrameMode::LegacyTimeRange
        } else {
            FrameMode::Rows
        };
        let exclusion = if is_excluding_current {
            Exclusion::CurrentRow
        } else {
            Exclusion::NoOthers
        };
        Self::new(mode, decode(lo), decode(hi), exclusion)
    }

    /// Whether the base frame spans the entire partition (before any exclusion clause).
    #[inline(always)]
    pub const fn is_whole(&self) -> bool {
        self.lo.is_unbounded_preceding() && self.hi.is_unbounded_following()
    }

    /// Whether the frame spans the entire partition with no rows excluded.
    #[inline(always)]
    pub const fn is_unexcluded_whole(&self) -> bool {
        self.is_whole() && matches!(self.exclusion, Exclusion::NoOthers)
    }

    /// Whether the frame is [`Frame::RUNNING`] (`ROWS UNBOUNDED PRECEDING .. CURRENT ROW`,
    /// `EXCLUDE NO OTHERS`).
    #[inline(always)]
    pub const fn is_running(&self) -> bool {
        matches!(self.mode, FrameMode::Rows)
            && self.lo.is_unbounded_preceding()
            && self.hi.is_current_row()
            && matches!(self.exclusion, Exclusion::NoOthers)
    }

    /// Whether every row's frame consists solely of the current physical row itself.
    #[inline(always)]
    pub const fn is_current_row(&self) -> bool {
        matches!(self.mode, FrameMode::Rows)
            && self.lo.is_current_row()
            && self.hi.is_current_row()
            && matches!(self.exclusion, Exclusion::NoOthers)
    }

    /// Whether this frame is a SQL:2011 `RANGE` frame with at least one `PRECEDING`/`FOLLOWING`
    /// value offset.
    #[inline(always)]
    pub const fn has_value_offset(&self) -> bool {
        matches!(self.mode, FrameMode::Range) && (self.lo.is_bounded() || self.hi.is_bounded())
    }

    /// Whether the base frame `(mode, lo, hi)` is guaranteed empty for every row regardless of
    /// data or `exclusion`. Shared `Bounds` entries must only short-circuit on this check so
    /// sibling functions with a different `exclusion` never inherit an empty base frame.
    #[inline(always)]
    pub const fn is_base_statically_empty(&self) -> bool {
        match self.mode {
            FrameMode::Rows | FrameMode::Groups | FrameMode::LegacyTimeRange => {
                match (self.lo.kind, self.hi.kind) {
                    (BoundKind::Preceding, BoundKind::Preceding) => {
                        self.lo.offset.as_u64() < self.hi.offset.as_u64()
                    }
                    (BoundKind::CurrentRow, BoundKind::Preceding)
                    | (BoundKind::Following, BoundKind::Preceding)
                    | (BoundKind::Following, BoundKind::CurrentRow) => true,
                    (BoundKind::Following, BoundKind::Following) => {
                        self.lo.offset.as_u64() > self.hi.offset.as_u64()
                    }
                    _ => false,
                }
            }
            // In SQL:2011 `RANGE`, inverted numeric bounds can still match NULL peers.
            FrameMode::Range => false,
        }
    }

    /// Whether the frame (including its exclusion clause) is guaranteed empty for every row
    /// regardless of data.
    #[inline(always)]
    pub const fn is_statically_empty(&self) -> bool {
        if self.lo.is_current_row()
            && self.hi.is_current_row()
            && matches!(self.exclusion, Exclusion::Group)
        {
            return true;
        }
        self.is_base_statically_empty()
    }

    /// Whether computing this frame or its exclusion hole requires `Rows::peers`.
    #[inline(always)]
    pub const fn needs_peers(&self) -> bool {
        matches!(self.mode, FrameMode::Groups)
            || (matches!(self.mode, FrameMode::Range) && !self.has_value_offset())
            || matches!(self.exclusion, Exclusion::Group | Exclusion::Ties)
    }

    /// Whether computing this frame requires the single ORDER BY `Rows::range` column.
    #[inline(always)]
    pub const fn needs_range_column(&self) -> bool {
        self.has_value_offset()
    }

    /// Whether this frame can execute in single-pass streaming mode (`stream/`).
    #[inline(always)]
    pub const fn is_stream(&self) -> bool {
        if !matches!(self.exclusion, Exclusion::NoOthers) || self.is_statically_empty() {
            return false;
        }
        match self.mode {
            FrameMode::Rows | FrameMode::LegacyTimeRange => {
                let lo_ok = match self.lo.kind {
                    BoundKind::UnboundedPreceding | BoundKind::CurrentRow => true,
                    BoundKind::Preceding => self.lo.offset.as_u64() <= i64::MAX as u64,
                    _ => false,
                };
                let hi_ok = match self.hi.kind {
                    BoundKind::CurrentRow => true,
                    BoundKind::Preceding => self.hi.offset.as_u64() <= i64::MAX as u64,
                    _ => false,
                };
                lo_ok && hi_ok
            }
            FrameMode::Range | FrameMode::Groups => false,
        }
    }

    /// Whether evaluating this frame for an aggregate without `HAS_UNDO` should build a segment
    /// `Tree` so jumps and wide frames stay O(log N) instead of O(N).
    #[inline(always)]
    pub const fn needs_tree(&self, max_linear_rows: u64) -> bool {
        if !matches!(self.exclusion, Exclusion::NoOthers) {
            return true;
        }
        match self.mode {
            FrameMode::Rows => match (self.lo.kind, self.hi.kind) {
                (BoundKind::UnboundedPreceding, _) | (_, BoundKind::UnboundedFollowing) => true,
                (BoundKind::Preceding, BoundKind::Preceding) => {
                    self.lo
                        .offset
                        .as_u64()
                        .saturating_sub(self.hi.offset.as_u64())
                        >= max_linear_rows
                }
                (BoundKind::Preceding, BoundKind::CurrentRow) => {
                    self.lo.offset.as_u64() >= max_linear_rows
                }
                (BoundKind::Preceding, BoundKind::Following) => {
                    self.lo
                        .offset
                        .as_u64()
                        .saturating_add(self.hi.offset.as_u64())
                        >= max_linear_rows
                }
                (BoundKind::CurrentRow, BoundKind::Following) => {
                    self.hi.offset.as_u64() >= max_linear_rows
                }
                (BoundKind::Following, BoundKind::Following) => {
                    self.hi
                        .offset
                        .as_u64()
                        .saturating_sub(self.lo.offset.as_u64())
                        >= max_linear_rows
                }
                _ => false,
            },
            FrameMode::Range | FrameMode::Groups | FrameMode::LegacyTimeRange => true,
        }
    }

    /// Returns a key identifying the base frame bounds `(mode, lo, hi)` independent of `exclusion`
    /// so functions sharing the same base frame reuse one `Bounds` calculation per piece.
    #[inline(always)]
    const fn bounds_key(self) -> (FrameMode, Bound, Bound) {
        (self.mode, self.lo, self.hi)
    }
}

fn validate_range_bound(bound: Bound, ty: SqlType) -> KernelResult<Bound> {
    if !bound.is_bounded() {
        return Ok(bound);
    }
    let off = bound.offset;
    match ty.tag() {
        tag::BYTE
        | tag::SHORT
        | tag::INT
        | tag::LONG
        | tag::DATE
        | tag::TIMESTAMP
        | tag::DECIMAL8
        | tag::DECIMAL16
        | tag::DECIMAL32
        | tag::DECIMAL64 => {
            if off.has_high_words() {
                return Err(KernelError::invalid(format!(
                    "RANGE frame offset exceeds 64 bits for type {ty}"
                )));
            }
            Ok(bound)
        }
        tag::DECIMAL128 => {
            if (off.words[2] | off.words[3]) != 0 {
                return Err(KernelError::invalid(
                    "RANGE frame offset exceeds 128 bits for DECIMAL128",
                ));
            }
            Ok(bound)
        }
        tag::DECIMAL256 => Ok(bound),
        tag::FLOAT | tag::DOUBLE => {
            if off.has_high_words() {
                return Err(KernelError::invalid(format!(
                    "RANGE frame {ty} offset has non-zero upper words"
                )));
            }
            let v = off.as_f64();
            if v.is_nan() || v < 0.0 {
                return Err(KernelError::invalid(format!(
                    "RANGE frame {ty} offset must be non-NaN and non-negative"
                )));
            }
            if v == 0.0 {
                Ok(Bound::CURRENT_ROW)
            } else {
                Ok(Bound { kind: bound.kind, offset: BoundOffset::f64(v) })
            }
        }
        _ => Err(KernelError::invalid(format!(
            "RANGE frame offset is not supported for ORDER BY type {ty}"
        ))),
    }
}

/// Shared loaded argument stretches across multiple functions evaluating the same piece.
pub struct ArgCache {
    entries: AcVec<(Cells, usize, Stretch)>,
}

impl ArgCache {
    pub fn new(allocator: &QdbAllocator) -> Self {
        Self { entries: AcVec::new_in(allocator.clone()) }
    }

    /// Ensures `(cells, width)` is loaded in the cache for `positions` and returns the index of
    /// its entry. Only call for non-contiguous orders (`Order::Narrow` / `Order::Wide`).
    ///
    /// # Safety
    /// Every row of `order` at `positions` has a readable value of `width` bytes in `cells`.
    #[inline(never)]
    pub unsafe fn ensure(
        &mut self,
        cells: Cells,
        width: usize,
        order: Order,
        positions: Range<usize>,
    ) -> KernelResult<usize> {
        let index = match self
            .entries
            .iter()
            .position(|(c, w, _)| *c == cells && *w == width)
        {
            Some(index) => index,
            None => {
                let allocator = self.entries.allocator().clone();
                self.entries
                    .push((cells, width, Stretch::new(cells, &allocator)?))?;
                self.entries.len() - 1
            }
        };
        let stretch = &mut self.entries[index].2;
        if !stretch.has(&positions) {
            // SAFETY: forwarded to the caller.
            crate::kernel::window::memory::with_width!(width, T => unsafe {
                stretch.load::<T>(order, positions)
            })?;
        }
        Ok(index)
    }

    /// Returns the loaded stretch at `index` previously returned by [`ArgCache::ensure`].
    #[inline(always)]
    pub fn get(&self, index: usize) -> &Stretch {
        &self.entries[index].2
    }
}

/// Per-piece cached peer group bounds `[peer_lo[i], peer_hi[i])`.
struct PeerCache {
    piece: Range<usize>,
    lo: AcVec<usize>,
    hi: AcVec<usize>,
}

impl PeerCache {
    fn new(allocator: &QdbAllocator) -> Self {
        Self {
            piece: 0..0,
            lo: AcVec::new_in(allocator.clone()),
            hi: AcVec::new_in(allocator.clone()),
        }
    }

    fn ensure(&mut self, rows: &Rows, piece: &Range<usize>, tier: Tier) -> KernelResult<()> {
        if self.piece == *piece && !piece.is_empty() {
            return Ok(());
        }
        self.piece = piece.clone();
        self.lo.resize(piece.len(), 0)?;
        self.hi.resize(piece.len(), 0)?;
        if !piece.is_empty() {
            dispatch(tier, FillPeers { cache: self, rows });
        }
        Ok(())
    }
}

struct FillPeers<'a> {
    cache: &'a mut PeerCache,
    rows: &'a Rows<'a>,
}

impl SimdTask for FillPeers<'_> {
    type Output = ();

    #[inline(always)]
    fn run<S: IsaSimd>(self, _simd: S) {
        let PeerCache { piece, lo, hi } = self.cache;
        for run in self.rows.partitions.runs(piece.clone()) {
            let at = run.lo - piece.start..run.hi - piece.start;
            fill_peer_lo(self.rows.peers, run, &mut lo[at.clone()]);
            fill_peer_hi(self.rows.peers, run, &mut hi[at]);
        }
    }
}

/// Frame bounds slice pair `(from, to)`.
pub type FrameBounds<'a> = (&'a [usize], &'a [usize]);
/// Peer group bounds slice pair `(peer_lo, peer_hi)`.
pub type PeerBounds<'a> = (&'a [usize], &'a [usize]);

/// The frames that the functions over an order have, for one piece after another of a task.
pub struct Frames<'a> {
    rows: &'a Rows<'a>,
    tier: Tier,
    /// The bounds of each distinct base frame `(mode, lo, hi)`.
    bounds: AcVec<Bounds>,
    /// Cached per-piece peer group bounds `[peer_lo, peer_hi)` shared across functions.
    peers: PeerCache,
    /// Loaded argument stretches shared across functions on the same piece.
    args: ArgCache,
}

impl<'a> Frames<'a> {
    pub fn new(rows: &'a Rows<'a>, tier: Tier, allocator: &QdbAllocator) -> Self {
        Self {
            rows,
            tier,
            bounds: AcVec::new_in(allocator.clone()),
            peers: PeerCache::new(allocator),
            args: ArgCache::new(allocator),
        }
    }

    /// The first position of the frame of each position of `piece`, and the one after its last.
    /// Both only grow within a partition, and are equal when no row is in the frame.
    ///
    /// # Safety
    /// Every row has a readable sort/timestamp value when `frame` requires one.
    pub unsafe fn of(
        &mut self,
        frame: Frame,
        piece: &Range<usize>,
    ) -> KernelResult<(&[usize], &[usize])> {
        // SAFETY: forwarded to the caller.
        let (bounds, _) = unsafe { self.of_with_args(Some(frame), piece) }?;
        Ok(bounds)
    }

    /// Computes or reuses frame bounds when `frame` is `Some`, and returns both the bounds and
    /// the shared per-piece argument cache.
    ///
    /// # Safety
    /// Every row has a readable sort/timestamp value when `frame` requires one.
    pub unsafe fn of_with_args(
        &mut self,
        frame: Option<Frame>,
        piece: &Range<usize>,
    ) -> KernelResult<(FrameBounds<'_>, &mut ArgCache)> {
        // SAFETY: forwarded to the caller.
        let (bounds, _, args) = unsafe { self.of_full(frame, false, piece) }?;
        Ok((bounds, args))
    }

    /// Computes or reuses frame bounds (when `frame` is `Some`) and peer group bounds (when
    /// `needs_peers` is `true`), returning `(frame_bounds, peer_bounds, args)`.
    ///
    /// # Safety
    /// Every row has a readable sort/timestamp value when `frame` requires one.
    pub unsafe fn of_full(
        &mut self,
        frame: Option<Frame>,
        needs_peers: bool,
        piece: &Range<usize>,
    ) -> KernelResult<(FrameBounds<'_>, Option<PeerBounds<'_>>, &mut ArgCache)> {
        if needs_peers {
            self.peers.ensure(self.rows, piece, self.tier)?;
        }
        let peer_slice = needs_peers.then_some((&self.peers.lo[..], &self.peers.hi[..]));
        let Some(frame) = frame else {
            return Ok(((&[][..], &[][..]), peer_slice, &mut self.args));
        };
        let key = frame.bounds_key();
        let known = self
            .bounds
            .iter()
            .position(|bounds| bounds.frame.bounds_key() == key);
        let index = match known {
            Some(index) => index,
            None => {
                let allocator = self.bounds.allocator().clone();
                self.bounds
                    .push(Bounds::new(frame, self.rows, &allocator)?)?;
                self.bounds.len() - 1
            }
        };
        let bounds = &mut self.bounds[index];
        if bounds.piece != *piece {
            bounds.piece = piece.clone();
            if let EdgeKind::SqlRange(ref mut range) = bounds.edges {
                bounds.from.resize(piece.len(), 0)?;
                bounds.to.resize(piece.len(), 0)?;
                for run in self.rows.partitions.runs(piece.clone()) {
                    let at = run.lo - piece.start..run.hi - piece.start;
                    // SAFETY: forwarded to the caller.
                    unsafe {
                        range.fill(
                            self.tier,
                            self.rows.order,
                            run,
                            &mut bounds.from[at.clone()],
                            &mut bounds.to[at],
                        )
                    }?;
                }
            } else {
                // SAFETY: forwarded to the caller.
                dispatch(self.tier, Fill { bounds, rows: self.rows })?;
            }
        }
        Ok(((&bounds.from, &bounds.to), peer_slice, &mut self.args))
    }
}

/// Computes clamped exclusion holes `(h_lo[i], h_hi[i])` inside `[from[i], to[i])` in 8-lane SIMD
/// so that `L = [from[i], h_lo[i])` and `R = [h_hi[i], to[i])` are disjoint monotone ranges.
///
/// For `Exclusion::Ties`, callers also include the current position `pos = piece_start + i`
/// whenever `from[i] <= pos && pos < to[i]`.
#[inline(always)]
pub(crate) fn clamp_holes(
    piece_start: usize,
    exclusion: Exclusion,
    from: &[usize],
    to: &[usize],
    peers: Option<PeerBounds<'_>>,
    h_lo: &mut [usize],
    h_hi: &mut [usize],
) {
    let len = from.len();
    debug_assert_eq!(to.len(), len);
    debug_assert_eq!(h_lo.len(), len);
    debug_assert_eq!(h_hi.len(), len);
    match exclusion {
        Exclusion::NoOthers => {
            h_lo.copy_from_slice(to);
            h_hi.copy_from_slice(to);
        }
        Exclusion::CurrentRow => {
            const IOTA: Simd<usize, 8> = Simd::from_array([0, 1, 2, 3, 4, 5, 6, 7]);
            const ONE: Simd<usize, 8> = Simd::splat(1);
            let (f_chunks, f_tail) = from.as_chunks::<8>();
            let (t_chunks, t_tail) = to.as_chunks::<8>();
            let (lo_chunks, lo_tail) = h_lo.as_chunks_mut::<8>();
            let (hi_chunks, hi_tail) = h_hi.as_chunks_mut::<8>();
            for (idx, (((f, t), lo), hi)) in f_chunks
                .iter()
                .zip(t_chunks)
                .zip(lo_chunks)
                .zip(hi_chunks)
                .enumerate()
            {
                let fv = Simd::from_array(*f);
                let tv = Simd::from_array(*t);
                let pos = Simd::splat(piece_start + idx * 8) + IOTA;
                *lo = pos.simd_clamp(fv, tv).to_array();
                *hi = (pos + ONE).simd_clamp(fv, tv).to_array();
            }
            let base = piece_start + f_chunks.len() * 8;
            for (idx, (((&f, &t), lo), hi)) in f_tail
                .iter()
                .zip(t_tail)
                .zip(lo_tail)
                .zip(hi_tail)
                .enumerate()
            {
                let pos = base + idx;
                *lo = pos.clamp(f, t);
                *hi = (pos + 1).clamp(f, t);
            }
        }
        Exclusion::Group | Exclusion::Ties => {
            let (p_lo, p_hi) = peers.expect("peer bounds required for EXCLUDE GROUP / TIES");
            let (f_chunks, f_tail) = from.as_chunks::<8>();
            let (t_chunks, t_tail) = to.as_chunks::<8>();
            let (pl_chunks, pl_tail) = p_lo.as_chunks::<8>();
            let (ph_chunks, ph_tail) = p_hi.as_chunks::<8>();
            let (lo_chunks, lo_tail) = h_lo.as_chunks_mut::<8>();
            let (hi_chunks, hi_tail) = h_hi.as_chunks_mut::<8>();
            for (((((f, t), pl), ph), lo), hi) in f_chunks
                .iter()
                .zip(t_chunks)
                .zip(pl_chunks)
                .zip(ph_chunks)
                .zip(lo_chunks)
                .zip(hi_chunks)
            {
                let fv = Simd::from_array(*f);
                let tv = Simd::from_array(*t);
                *lo = Simd::from_array(*pl).simd_clamp(fv, tv).to_array();
                *hi = Simd::from_array(*ph).simd_clamp(fv, tv).to_array();
            }
            for (((((&f, &t), &pl), &ph), lo), hi) in f_tail
                .iter()
                .zip(t_tail)
                .zip(pl_tail)
                .zip(ph_tail)
                .zip(lo_tail)
                .zip(hi_tail)
            {
                *lo = pl.clamp(f, t);
                *hi = ph.clamp(f, t);
            }
        }
    }
}

/// Strategy backing one cached [`Bounds`] entry.
enum EdgeKind {
    Rows,
    Groups(GroupsEdges),
    LegacyRange(LegacyRangeEdges),
    SqlRange(Box<SqlRangeEdges, QdbAllocator>),
}

/// The bounds of a frame for the positions of `piece`.
struct Bounds {
    frame: Frame,
    piece: Range<usize>,
    from: AcVec<usize>,
    to: AcVec<usize>,
    edges: EdgeKind,
}

impl Bounds {
    fn new(frame: Frame, rows: &Rows, allocator: &QdbAllocator) -> KernelResult<Self> {
        let edges = match frame.mode {
            FrameMode::Rows => EdgeKind::Rows,
            FrameMode::Groups => EdgeKind::Groups(GroupsEdges::new(allocator)?),
            FrameMode::Range if !frame.has_value_offset() => {
                EdgeKind::Groups(GroupsEdges::new(allocator)?)
            }
            FrameMode::Range => {
                let col = rows.range.ok_or_else(|| {
                    KernelError::invalid("a SQL RANGE frame with offset without a range column")
                })?;
                EdgeKind::SqlRange(Box::try_new_in(
                    SqlRangeEdges::new(frame, col, allocator)?,
                    allocator.clone(),
                )?)
            }
            FrameMode::LegacyTimeRange => {
                let times = rows
                    .times
                    .ok_or_else(|| KernelError::invalid("a RANGE frame without timestamps"))?;
                EdgeKind::LegacyRange(LegacyRangeEdges::new(frame, times, allocator)?)
            }
        };
        Ok(Self {
            frame,
            piece: 0..0,
            from: AcVec::new_in(allocator.clone()),
            to: AcVec::new_in(allocator.clone()),
            edges,
        })
    }
}

/// The work of [`Frames::of`], compiled for the CPU's SIMD tier.
struct Fill<'a> {
    bounds: &'a mut Bounds,
    rows: &'a Rows<'a>,
}

impl SimdTask for Fill<'_> {
    type Output = KernelResult<()>;

    #[inline(always)]
    fn run<S: IsaSimd>(self, simd: S) -> KernelResult<()> {
        let Bounds { frame, piece, from, to, edges } = self.bounds;
        from.resize(piece.len(), 0)?;
        to.resize(piece.len(), 0)?;
        if frame.is_base_statically_empty() {
            for run in self.rows.partitions.runs(piece.clone()) {
                let at = run.lo - piece.start..run.hi - piece.start;
                from[at.clone()].fill(run.start);
                to[at].fill(run.start);
            }
            return Ok(());
        }
        if let EdgeKind::LegacyRange(range) = edges {
            // SAFETY: `Frames::of` asks for readable timestamps.
            unsafe { range.load(self.rows.order, piece) }?;
        }
        for run in self.rows.partitions.runs(piece.clone()) {
            let at = run.lo - piece.start..run.hi - piece.start;
            let (from, to) = (&mut from[at.clone()], &mut to[at]);
            match edges {
                EdgeKind::Rows => count_rows(*frame, run, from, to),
                EdgeKind::Groups(groups) => {
                    groups.fill(simd, *frame, self.rows.peers, run, from, to)?
                }
                // SAFETY: `Frames::of` asks for readable timestamps.
                EdgeKind::LegacyRange(range) => unsafe {
                    range.fill(
                        simd,
                        self.rows.order,
                        self.rows.is_time_descending,
                        run,
                        from,
                        to,
                    )
                }?,
                EdgeKind::SqlRange(_) => unreachable!("SqlRange dispatched directly in of_full"),
            }
        }
        Ok(())
    }
}

/// Writes the bounds of a `ROWS` frame without integer overflow across arbitrary `u64` offsets,
/// guaranteeing `run.start <= from[i] <= to[i] <= run.end`.
#[inline(always)]
pub(super) fn count_rows(frame: Frame, run: Run, from: &mut [usize], to: &mut [usize]) {
    if frame.is_base_statically_empty() {
        from.fill(run.start);
        to.fill(run.start);
        return;
    }
    let start = run.start;
    let rows = (run.end - start) as i64;
    let rows_u64 = rows as u64;
    let lo_shift: i64 = match frame.lo.kind {
        BoundKind::UnboundedPreceding => -rows,
        BoundKind::Preceding => -(frame.lo.offset.as_u64().min(rows_u64) as i64),
        BoundKind::CurrentRow => 0,
        BoundKind::Following => frame.lo.offset.as_u64().min(rows_u64) as i64,
        BoundKind::UnboundedFollowing => rows,
    };
    let to_shift: i64 = match frame.hi.kind {
        BoundKind::UnboundedFollowing => rows,
        BoundKind::Following => frame.hi.offset.as_u64().saturating_add(1).min(rows_u64) as i64,
        BoundKind::CurrentRow => 1,
        BoundKind::Preceding => 1 - frame.hi.offset.as_u64().min(rows_u64.saturating_add(1)) as i64,
        BoundKind::UnboundedPreceding => -rows,
    };
    let base_rel = (run.lo - start) as i64;
    let lo_base = base_rel + lo_shift;
    let to_base = base_rel + to_shift;
    const IOTA: i64x8 = i64x8::from_array([0, 1, 2, 3, 4, 5, 6, 7]);
    let zero_v = i64x8::splat(0);
    let rows_v = i64x8::splat(rows);
    let start_v = Simd::<usize, 8>::splat(start);
    let (f_chunks, f_tail) = from.as_chunks_mut::<8>();
    let (t_chunks, t_tail) = to.as_chunks_mut::<8>();
    for (chunk_idx, (f, t)) in f_chunks.iter_mut().zip(t_chunks).enumerate() {
        let off = i64x8::splat((chunk_idx * 8) as i64) + IOTA;
        let fv = (i64x8::splat(lo_base) + off).simd_clamp(zero_v, rows_v);
        let tv = (i64x8::splat(to_base) + off).simd_clamp(zero_v, rows_v);
        *f = (start_v + fv.cast::<usize>()).to_array();
        *t = (start_v + tv.cast::<usize>()).to_array();
    }
    let done = f_chunks.len() * 8;
    for (idx, (f, t)) in f_tail.iter_mut().zip(t_tail).enumerate() {
        let rel = base_rel + (done + idx) as i64;
        *f = start + (rel + lo_shift).clamp(0, rows) as usize;
        *t = start + (rel + to_shift).clamp(0, rows) as usize;
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::kernel::simd::Isa;

    struct SimdFrameTask<'a> {
        frame: Frame,
        run: Run,
        from: &'a mut [usize],
        to: &'a mut [usize],
    }

    impl SimdTask for SimdFrameTask<'_> {
        type Output = ();

        #[inline(always)]
        fn run<S: IsaSimd>(self, _simd: S) {
            count_rows(self.frame, self.run, self.from, self.to);
        }
    }

    struct SimdClampTask<'a> {
        piece_start: usize,
        exclusion: Exclusion,
        from: &'a [usize],
        to: &'a [usize],
        peers: Option<PeerBounds<'a>>,
        h_lo: &'a mut [usize],
        h_hi: &'a mut [usize],
    }

    impl SimdTask for SimdClampTask<'_> {
        type Output = ();

        #[inline(always)]
        fn run<S: IsaSimd>(self, _simd: S) {
            clamp_holes(
                self.piece_start,
                self.exclusion,
                self.from,
                self.to,
                self.peers,
                self.h_lo,
                self.h_hi,
            );
        }
    }

    #[test]
    fn count_rows_and_clamp_holes_simd_match_scalar_across_tiers() {
        let frames = [
            Frame::RUNNING,
            Frame::WHOLE,
            Frame::rows(
                Bound::preceding(3),
                Bound::following(2),
                Exclusion::NoOthers,
            )
            .unwrap(),
            Frame::rows(
                Bound::preceding(100),
                Bound::preceding(5),
                Exclusion::NoOthers,
            )
            .unwrap(),
            Frame::rows(
                Bound::following(4),
                Bound::following(10),
                Exclusion::NoOthers,
            )
            .unwrap(),
            Frame::rows(
                Bound::preceding(u64::MAX),
                Bound::following(u64::MAX),
                Exclusion::NoOthers,
            )
            .unwrap(),
        ];
        for len in [0usize, 1, 7, 8, 9, 16, 25] {
            let start = 13usize;
            let lo = start + 3;
            let end = lo + len + 5;
            let run = Run { start, end, lo, hi: lo + len };
            for &frame in &frames {
                let mut from = vec![0usize; len];
                let mut to = vec![0usize; len];
                for tier in Isa::ALL.iter().filter_map(|&isa| Tier::new(isa).ok()) {
                    dispatch(
                        tier,
                        SimdFrameTask { frame, run, from: &mut from, to: &mut to },
                    );
                    for i in 0..len {
                        let pos = lo + i;
                        let rows = (end - start) as i64;
                        let rel = (pos - start) as i64;
                        let exp_f = match frame.lo.kind {
                            BoundKind::UnboundedPreceding => start,
                            BoundKind::Preceding => {
                                start
                                    + (rel - frame.lo.offset.as_u64().min(rows as u64) as i64)
                                        .clamp(0, rows)
                                        as usize
                            }
                            BoundKind::CurrentRow => pos,
                            BoundKind::Following => {
                                start
                                    + (rel + frame.lo.offset.as_u64().min(rows as u64) as i64)
                                        .clamp(0, rows)
                                        as usize
                            }
                            BoundKind::UnboundedFollowing => end,
                        };
                        let exp_t = match frame.hi.kind {
                            BoundKind::UnboundedFollowing => end,
                            BoundKind::Following => {
                                start
                                    + (rel
                                        + frame
                                            .hi
                                            .offset
                                            .as_u64()
                                            .saturating_add(1)
                                            .min(rows as u64)
                                            as i64)
                                        .clamp(0, rows)
                                        as usize
                            }
                            BoundKind::CurrentRow => pos + 1,
                            BoundKind::Preceding => {
                                start
                                    + (rel + 1
                                        - frame.hi.offset.as_u64().min((rows as u64) + 1) as i64)
                                        .clamp(0, rows)
                                        as usize
                            }
                            BoundKind::UnboundedPreceding => start,
                        };
                        assert_eq!(from[i], exp_f);
                        assert_eq!(to[i], exp_t);
                    }
                }

                // Verify `clamp_holes` for CurrentRow, Group, and Ties.
                let p_lo: Vec<usize> = (0..len).map(|i| lo + (i / 3) * 3).collect();
                let p_hi: Vec<usize> = (0..len)
                    .map(|i| (lo + ((i / 3) + 1) * 3).min(end))
                    .collect();
                for excl in [Exclusion::CurrentRow, Exclusion::Group, Exclusion::Ties] {
                    let mut h_lo = vec![0usize; len];
                    let mut h_hi = vec![0usize; len];
                    for tier in Isa::ALL.iter().filter_map(|&isa| Tier::new(isa).ok()) {
                        dispatch(
                            tier,
                            SimdClampTask {
                                piece_start: lo,
                                exclusion: excl,
                                from: &from,
                                to: &to,
                                peers: Some((&p_lo, &p_hi)),
                                h_lo: &mut h_lo,
                                h_hi: &mut h_hi,
                            },
                        );
                        for i in 0..len {
                            let (exp_lo, exp_hi) = match excl {
                                Exclusion::CurrentRow => (
                                    (lo + i).clamp(from[i], to[i]),
                                    (lo + i + 1).clamp(from[i], to[i]),
                                ),
                                Exclusion::Group | Exclusion::Ties => {
                                    (p_lo[i].clamp(from[i], to[i]), p_hi[i].clamp(from[i], to[i]))
                                }
                                Exclusion::NoOthers => (to[i], to[i]),
                            };
                            assert_eq!(h_lo[i], exp_lo);
                            assert_eq!(h_hi[i], exp_hi);
                        }
                    }
                }
            }
        }
    }
}
