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

//! The buckets of a SAMPLE BY: the one of each row, and one after the other, as a FILL steps
//! through them.
//!
//! The buckets start at the lines of a grid in local time, whose floors are in
//! [`truncate`](super::truncate) and [`zones`](super::zones). A line has a number, counted
//! from the first bucket, so that threads compute the buckets of different lines on their
//! own. A line that the clocks skip starts at the first instant after it, and so may
//! several: they are one bucket.

use std::ops::Range;
use std::simd::cmp::{SimdOrd, SimdPartialEq};
use std::simd::num::SimdInt;
use std::simd::{Select, SimdElement};

use crate::allocator::AcVec;
use crate::kernel::error::{KernelError, KernelResult};
use crate::kernel::expr::ops::kernels::{splat, LANES, V};
use crate::kernel::expr::ops::time::calendar::{
    floor_with_remainder, shift_within_range, shift_within_range_scalar, Micros, Nanos, Unit,
    LONG_NULL,
};
use crate::kernel::expr::ops::time::locale::{locale, ZoneRef, ENGLISH};
use crate::kernel::expr::ops::time::truncate::{Floor, Grid, MonthGrid, EPOCH_MONTH};
use crate::kernel::expr::ops::time::zone::ZoneFn;
use crate::kernel::expr::ops::time::zones::ZoneUnit;
use crate::kernel::simd::{dispatch, Simd, SimdTask, Tier};

/// The clock whose local time the lines of a grid are at equal distances in.
#[derive(Copy, Clone, Debug)]
pub enum Clock<'a> {
    /// It runs so many instants ahead of UTC.
    Ahead(i64),
    /// That of the time zone of this name.
    Zone(&'a str),
}

/// The grid of a SAMPLE BY and the part of it that a FILL steps through.
#[derive(Copy, Clone, Debug)]
pub struct GridSpec<'a> {
    pub is_nano: bool,
    /// The letter of the unit, and the number of units to a bucket.
    pub unit: u8,
    pub stride: i64,
    pub clock: Clock<'a>,
    /// A line, in local time, or NULL for the unit's own lines.
    pub origin: i64,
    /// The first bucket, which the instants before it fall into as well, or NULL for a grid that
    /// has none.
    pub first: i64,
    /// No bucket starts at or after this instant.
    pub end: i64,
}

/// The buckets of two timestamps, where all between them have the same width.
#[derive(Copy, Clone, Debug, PartialEq, Eq)]
pub struct FixedBuckets {
    pub first: i64,
    pub last: i64,
    pub width: i64,
}

impl FixedBuckets {
    /// None where one of the timestamps has no bucket, or the two are no whole widths apart.
    pub fn new(first: i64, last: i64, width: i64) -> Option<Self> {
        let is_fixed = first != LONG_NULL
            && last != LONG_NULL
            && width > 0
            && first.abs_diff(last).is_multiple_of(width as u64);
        is_fixed.then_some(Self { first, last, width })
    }

    /// The number of widths between the two.
    pub fn count(self) -> u64 {
        self.first.abs_diff(self.last) / self.width as u64
    }
}

/// The buckets of a grid from the first one on.
pub enum Buckets {
    Micros(Lines<Micros>),
    Nanos(Lines<Nanos>),
}

macro_rules! each_unit {
    ($self:expr, $lines:ident => $body:expr) => {
        match $self {
            Self::Micros($lines) => $body,
            Self::Nanos($lines) => $body,
        }
    };
}

impl Buckets {
    pub fn new(spec: &GridSpec) -> KernelResult<Self> {
        let end = if spec.end == i64::MAX {
            i64::MAX as i128 + 1
        } else {
            spec.end as i128
        };
        Self::new_with_end(spec, end, Tier::detect())
    }

    /// Like [`Buckets::new`], with an explicit exclusive `i128` end boundary (so callers can
    /// include `i64::MAX` via `i64::MAX as i128 + 1`) and a cached [`Tier`].
    pub(crate) fn new_with_end(spec: &GridSpec, end: i128, tier: Tier) -> KernelResult<Self> {
        Ok(if spec.is_nano {
            Self::Nanos(Lines::new_with_end(spec, end, tier)?)
        } else {
            Self::Micros(Lines::new_with_end(spec, end, tier)?)
        })
    }

    /// The number of lines.
    pub fn lines(&self) -> u64 {
        each_unit!(self, lines => lines.count)
    }

    /// The last line that does not lie after `instant`, which is none before the first one.
    pub fn line(&self, instant: i64) -> u64 {
        each_unit!(self, lines => lines.line(instant))
    }

    /// Writes the instants at which the lines from the one with the number `line` on start,
    /// whether or not the grid ends before them. Several start at one where the clocks skip.
    pub fn starts(&self, line: u64, starts: &mut [i64]) {
        each_unit!(self, lines => lines.write(line, starts))
    }

    /// The bucket after `bucket`, whether or not the grid ends before it.
    pub fn after(&self, bucket: i64) -> i64 {
        each_unit!(self, lines => lines.neighbor(bucket, 1))
    }

    /// The bucket before `bucket`, whether or not the grid starts with it.
    pub fn before(&self, bucket: i64) -> i64 {
        each_unit!(self, lines => lines.neighbor(bucket, -1))
    }

    /// Replaces each instant by its bucket. A NULL stays.
    pub fn floor(&self, tier: Tier, instants: &mut [i64]) {
        each_unit!(self, lines => dispatch(tier, FloorInstants { lines, instants }))
    }

    /// Adds the buckets of the lines `range` that exist to `buckets`, ascending, but for one
    /// that the line before them starts as well.
    pub fn append(&self, range: Range<u64>, buckets: &mut AcVec<i64>) -> KernelResult<()> {
        each_unit!(self, lines => lines.append(range, buckets))
    }

    /// Returns the uniform bucket width when every bucket in `[least, most]` (floored bucket
    /// starts) has the same fixed width without DST transitions or overflow.
    pub fn fixed_width(&self, least: i64, most: i64) -> Option<i64> {
        each_unit!(self, lines => lines.fixed_width(least, most))
    }

    /// Whether flooring `last_raw` stays within the grid's representable range (before `first`
    /// clamping), so any ascending non-NULL sequence ending at `last_raw` floors monotonically.
    pub fn is_monotone_end(&self, last_raw: i64) -> bool {
        each_unit!(self, lines => lines.is_monotone_end(last_raw))
    }
}

/// The lines of a grid over timestamps of the precision `U`.
pub struct Lines<U: ZoneUnit> {
    steps: Steps,
    zone: ZoneRef<U>,
    /// See [`GridSpec::first`].
    first: i64,
    count: u64,
    tier: Tier,
}

/// What lies between two lines, in local time.
#[derive(Copy, Clone)]
enum Steps {
    /// So many instants, from the time of the first line on.
    Fixed { grid: Grid, first: i64 },
    /// A number of months, from the one of the first line on.
    Months { grid: MonthGrid, first: i32 },
}

/// Maximum absolute month index (from January of year 0) that can map to a representable
/// `Micros` or `Nanos` instant (`[-290_308, 294_247]` years stay inside `+/-3_600_000` months,
/// well within [`MonthGrid::start`]'s domain).
const MAX_MONTH: i128 = 4_000_000;

/// Ceiling division `ceil(n / d)` for positive `d`, without overflow for `i64`-derived operands.
#[inline(always)]
fn div_ceil_i128(n: i128, d: i128) -> i128 {
    (n + d - 1).div_euclid(d)
}

fn first_lane<T: SimdElement>(lanes: V<T>) -> T {
    lanes.as_array()[0]
}

impl<U: ZoneUnit> Lines<U> {
    #[cfg(test)]
    fn new(spec: &GridSpec) -> KernelResult<Self> {
        let end = if spec.end == i64::MAX {
            i64::MAX as i128 + 1
        } else {
            spec.end as i128
        };
        Self::new_with_end(spec, end, Tier::detect())
    }

    fn new_with_end(spec: &GridSpec, end: i128, tier: Tier) -> KernelResult<Self> {
        let GridSpec { unit, stride, origin, first, .. } = *spec;
        let mut zone = match spec.clock {
            Clock::Ahead(LONG_NULL) => {
                return Err(KernelError::invalid("invalid clock offset"));
            }
            Clock::Ahead(offset) => ZoneRef::Fixed(offset),
            Clock::Zone(name) => {
                let zone = locale(ENGLISH)?.zone(name.as_bytes());
                zone.ok_or_else(|| KernelError::invalid(format!("no time zone {name}")))?
            }
        };
        let first_local = Self::local(zone, first);
        let mut fixed = |grid: Grid| {
            let first = match zone {
                // each step is as long as any other, so a fixed offset cancels out when
                // anchored at `first`, avoiding `first + offset` overflow near i64::MAX / MIN
                ZoneRef::Fixed(_) if first != LONG_NULL => {
                    let grid = Grid::new(grid.width(), first)?;
                    zone = ZoneRef::Fixed(0);
                    return Some(Steps::Fixed { grid, first });
                }
                // the first line at which a bucket can start
                _ if first == LONG_NULL => LONG_NULL + grid.width(),
                _ => first_local,
            };
            let first = splat(first);
            let first = first_lane(floor_with_remainder(first, grid.remainder(first)));
            if first == LONG_NULL {
                let next = splat(LONG_NULL + grid.width());
                let next = first_lane(floor_with_remainder(next, grid.remainder(next)));
                return Some(Steps::Fixed { grid, first: next });
            }
            Some(Steps::Fixed { grid, first })
        };
        let months = |grid: MonthGrid| {
            let local = if first == LONG_NULL || first_local == LONG_NULL {
                LONG_NULL + 1
            } else {
                first_local
            };
            Steps::Months {
                grid,
                first: first_lane(grid.month::<U>(splat(local))),
            }
        };
        let every_month = |stride| MonthGrid::new(stride, EPOCH_MONTH).map(months);
        let steps = match Floor::new::<U>(unit, stride, origin) {
            Some(Floor::Same) => Grid::new(1, 0).and_then(&mut fixed),
            Some(Floor::Grid(grid)) => fixed(grid),
            // the buckets of a stride shorter than a microsecond are a microsecond long
            Some(Floor::Nanos { stride, .. }) => {
                let own = if origin == LONG_NULL { 0 } else { origin };
                Grid::new((stride.value / Nanos::MICRO).max(1), own).and_then(&mut fixed)
            }
            Some(Floor::Month) => every_month(1),
            Some(Floor::Year) => every_month(12),
            Some(Floor::PartOfYear(stride)) => every_month(stride as i64),
            Some(Floor::Months(grid)) => Some(months(grid)),
            Some(Floor::Ceil(_) | Floor::CeilMonth | Floor::CeilYear) | None => None,
        };
        let steps = steps.ok_or_else(|| {
            KernelError::invalid(format!("no grid of {stride} {:?}", unit as char))
        })?;
        let mut lines = Self { steps, zone, first, count: 0, tier };
        let end = end.min(i64::MAX as i128 + 1);
        if end > first as i128 && end > (LONG_NULL + 1) as i128 {
            let last = lines.signed_line((end - 1) as i64);
            if last >= 0 {
                lines.count = u64::try_from(last).unwrap_or(u64::MAX).saturating_add(1);
            }
        }
        Ok(lines)
    }

    /// The local time of an instant.
    fn local(zone: ZoneRef<U>, instant: i64) -> i64 {
        match zone {
            ZoneRef::Fixed(offset) => first_lane(shift_within_range(splat(instant), splat(offset))),
            ZoneRef::Rules(zone) => zone.at(ZoneFn::HighWater, instant),
        }
    }

    /// Whether flooring `last_raw` does not overflow the grid's representable range before
    /// `first` clamping.
    fn is_monotone_end(&self, last_raw: i64) -> bool {
        if last_raw == LONG_NULL {
            return false;
        }
        let local = Self::local(self.zone, last_raw);
        if local == LONG_NULL {
            return false;
        }
        let floored = match self.steps {
            Steps::Fixed { grid, .. } => {
                let v = splat(local);
                first_lane(floor_with_remainder(v, grid.remainder(v)))
            }
            Steps::Months { grid, .. } => first_lane(grid.floor::<U>(splat(local))),
        };
        if floored == LONG_NULL {
            return false;
        }
        let utc = match self.zone {
            ZoneRef::Fixed(offset) => shift_within_range_scalar(floored, -offset),
            ZoneRef::Rules(zone) => zone.at(ZoneFn::FirstInstant, floored),
        };
        utc != LONG_NULL
    }

    /// The signed line index of a local time.
    fn signed_line_of_local(&self, local: i64) -> i128 {
        match self.steps {
            Steps::Fixed { grid, first } => {
                (local as i128 - first as i128).div_euclid(grid.width() as i128)
            }
            Steps::Months { grid, first } => {
                let month = first_lane(grid.month::<U>(splat(local)));
                (month as i128 - first as i128).div_euclid(grid.stride() as i128)
            }
        }
    }

    /// The signed line index of a non-NULL `instant`.
    fn signed_line(&self, instant: i64) -> i128 {
        let local = Self::local(self.zone, instant);
        if local == LONG_NULL {
            return self.signed_line_of_local(LONG_NULL + 1);
        }
        self.signed_line_of_local(local)
    }

    /// The local timestamp of a signed `line`, or `LONG_NULL` if outside the representable range.
    fn local_of(&self, line: i128) -> i64 {
        match self.steps {
            Steps::Fixed { grid, first } => {
                let Some(local) = line
                    .checked_mul(grid.width() as i128)
                    .and_then(|delta| (first as i128).checked_add(delta))
                else {
                    return LONG_NULL;
                };
                if local <= LONG_NULL as i128 || local > i64::MAX as i128 {
                    LONG_NULL
                } else {
                    local as i64
                }
            }
            Steps::Months { grid, first } => {
                let Some(month) = line
                    .checked_mul(grid.stride() as i128)
                    .and_then(|delta| (first as i128).checked_add(delta))
                else {
                    return LONG_NULL;
                };
                if !(-MAX_MONTH..=MAX_MONTH).contains(&month) {
                    LONG_NULL
                } else {
                    first_lane(grid.start::<U>(splat(month as i32)))
                }
            }
        }
    }

    /// The last line that does not lie after `instant`, or 0 for `LONG_NULL` or an instant
    /// before the first line.
    fn line(&self, instant: i64) -> u64 {
        if instant == LONG_NULL {
            return 0;
        }
        let line = self.signed_line(instant);
        if line <= 0 {
            0
        } else {
            u64::try_from(line).unwrap_or(u64::MAX)
        }
    }

    /// The first bucket other than `bucket` that a line starts `step` by `step` from it,
    /// or `LONG_NULL` when no such bucket lies within the representable timestamp range.
    fn neighbor(&self, bucket: i64, step: i64) -> i64 {
        if bucket == LONG_NULL
            || (step > 0 && bucket == i64::MAX)
            || (step < 0 && bucket == LONG_NULL + 1)
        {
            return LONG_NULL;
        }
        let mut line = self.signed_line(bucket) + step as i128;
        let mut start = [LONG_NULL];
        loop {
            self.write_signed(line, &mut start);
            let next = start[0];
            if next == LONG_NULL {
                return LONG_NULL;
            }
            if step > 0 {
                if next > bucket {
                    return next;
                }
                if next == i64::MAX {
                    return LONG_NULL;
                }
            } else {
                if next < bucket {
                    return next;
                }
                if next == LONG_NULL + 1 {
                    return LONG_NULL;
                }
                if let ZoneRef::Rules(zone) = self.zone {
                    let local = self.local_of(line);
                    if local != LONG_NULL {
                        let gap_start = zone.at(ZoneFn::ToGapStart, local);
                        if gap_start < local {
                            let jumped = self.signed_line_of_local(gap_start);
                            if jumped < line {
                                line = jumped;
                                continue;
                            }
                        }
                    }
                }
            }
            line += step as i128;
        }
    }

    fn append(&self, range: Range<u64>, buckets: &mut AcVec<i64>) -> KernelResult<()> {
        // the line before tells whether the first one starts a bucket of its own
        let before = (range.start > 0).then(|| {
            let mut bucket = [0];
            self.write(range.start - 1, &mut bucket);
            bucket[0]
        });
        let (from, end) = (buckets.len(), range.end.min(self.count));
        let new_len = usize::try_from(end.saturating_sub(range.start))
            .ok()
            .and_then(|n| from.checked_add(n))
            .ok_or_else(|| KernelError::invalid("bucket count exceeds addressable memory"))?;
        buckets.resize(new_len, 0)?;
        let added = buckets.get_mut(from..).unwrap_or_default();
        self.write(range.start, added);
        if matches!(self.zone, ZoneRef::Rules(_)) {
            let mut last = before;
            let mut kept = 0;
            for at in 0..added.len() {
                let bucket = added[at];
                if last != Some(bucket) {
                    added[kept] = bucket;
                    kept += 1;
                    last = Some(bucket);
                }
            }
            buckets.truncate(from + kept);
        }
        Ok(())
    }

    /// Writes the starts of the lines from the one with the number `line` on.
    fn write(&self, line: u64, starts: &mut [i64]) {
        self.write_signed(line as i128, starts);
    }

    /// Writes the starts of the lines from the signed line index `line` on.
    fn write_signed(&self, line: i128, starts: &mut [i64]) {
        dispatch(self.tier, WriteStarts { lines: self, line, starts })
    }

    /// Returns the uniform bucket width when every bucket in `[least, most]` (floored bucket
    /// starts) is a fixed-width bucket in a fixed-offset zone without overflow.
    fn fixed_width(&self, least: i64, most: i64) -> Option<i64> {
        match (self.steps, self.zone) {
            (Steps::Fixed { grid, .. }, ZoneRef::Fixed(offset)) => {
                let width = grid.width();
                if width <= 0 || least == LONG_NULL || most == LONG_NULL {
                    return None;
                }
                let end = most.checked_add(width)?.checked_sub(1)?;
                least.checked_sub(width)?;
                if offset != 0 {
                    offset.checked_neg()?;
                    let lo = least.checked_add(offset)?;
                    let hi = end.checked_add(offset)?;
                    if lo == LONG_NULL || hi == LONG_NULL {
                        return None;
                    }
                }
                Some(width)
            }
            _ => None,
        }
    }
}

/// [`Lines::write`].
struct WriteStarts<'a, U: ZoneUnit> {
    lines: &'a Lines<U>,
    line: i128,
    starts: &'a mut [i64],
}

impl<U: ZoneUnit> WriteStarts<'_, U> {
    #[inline(always)]
    fn each(self, local: impl Fn(V<i64>) -> V<i64>, start: impl Fn(V<i64>) -> V<i64>) {
        let mut line = splat(self.line as i64) + V::from_array([0, 1, 2, 3, 4, 5, 6, 7]);
        let null = splat(LONG_NULL);
        let (chunks, rest) = self.starts.as_chunks_mut::<LANES>();
        for starts in chunks {
            let local_ts = local(line);
            *starts = local_ts
                .simd_eq(null)
                .select(null, start(local_ts))
                .to_array();
            line += splat(LANES as i64);
        }
        if !rest.is_empty() {
            let local_ts = local(line);
            let values = local_ts
                .simd_eq(null)
                .select(null, start(local_ts))
                .to_array();
            for (dst, &src) in rest.iter_mut().zip(values.iter()) {
                *dst = src;
            }
        }
    }

    #[cold]
    fn each_checked(self) {
        let zone = self.lines.zone;
        for (at, out) in self.starts.iter_mut().enumerate() {
            let local_ts = self.lines.local_of(self.line + at as i128);
            *out = if local_ts == LONG_NULL {
                LONG_NULL
            } else {
                match zone {
                    ZoneRef::Fixed(offset) => shift_within_range_scalar(local_ts, -offset),
                    ZoneRef::Rules(zone) => zone.at(ZoneFn::FirstInstant, local_ts),
                }
            };
        }
    }
}

impl<U: ZoneUnit> SimdTask for WriteStarts<'_, U> {
    type Output = ();

    #[inline(always)]
    fn run<S: Simd>(self, _simd: S) {
        if self.starts.is_empty() {
            return;
        }
        let Lines { steps, zone, .. } = *self.lines;
        let padded_last = self.line + self.starts.len().next_multiple_of(LANES) as i128 - 1;
        macro_rules! each_zone {
            ($in_range:expr, $local_simd:expr) => {
                if $in_range {
                    match zone {
                        ZoneRef::Fixed(0) => self.each(
                            $local_simd,
                            #[inline(always)]
                            |local| local,
                        ),
                        ZoneRef::Fixed(offset) => self.each(
                            $local_simd,
                            #[inline(always)]
                            |local| shift_within_range(local, splat(-offset)),
                        ),
                        ZoneRef::Rules(zone) => {
                            let table = zone.table(ZoneFn::FirstInstant);
                            self.each(
                                $local_simd,
                                #[inline(always)]
                                |local| zone.map(table, ZoneFn::FirstInstant, local),
                            )
                        }
                    }
                } else {
                    self.each_checked();
                }
            };
        }
        match steps {
            Steps::Fixed { grid, first } => {
                let width = grid.width();
                let min_line =
                    div_ceil_i128((LONG_NULL + 1) as i128 - first as i128, width as i128);
                let max_line = (i64::MAX as i128 - first as i128).div_euclid(width as i128);
                each_zone!(
                    self.line >= min_line && padded_last <= max_line,
                    #[inline(always)]
                    |line| splat(first) + line * splat(width)
                );
            }
            Steps::Months { grid, first } => {
                let stride = grid.stride() as i128;
                let min_line = div_ceil_i128(-MAX_MONTH - first as i128, stride);
                let max_line = (MAX_MONTH - first as i128).div_euclid(stride);
                each_zone!(
                    self.line >= min_line && padded_last <= max_line,
                    #[inline(always)]
                    |line| grid
                        .start::<U>(splat(first) + line.cast::<i32>() * splat(grid.stride()))
                );
            }
        }
    }
}

/// [`Buckets::floor`].
struct FloorInstants<'a, U: ZoneUnit> {
    lines: &'a Lines<U>,
    instants: &'a mut [i64],
}

impl<U: ZoneUnit> FloorInstants<'_, U> {
    #[inline(always)]
    fn each(
        self,
        local: impl Fn(V<i64>) -> V<i64>,
        line: impl Fn(V<i64>) -> V<i64>,
        start: impl Fn(V<i64>) -> V<i64>,
    ) {
        let first = splat(self.lines.first);
        let null = splat(LONG_NULL);
        let (chunks, rest) = self.instants.as_chunks_mut::<LANES>();
        for instants in chunks {
            let instant = V::from_array(*instants);
            let is_null = instant.simd_eq(null);
            let local_ts = local(instant);
            let floored = local_ts.simd_eq(null).select(null, line(local_ts));
            let utc = floored.simd_eq(null).select(null, start(floored));
            let bucket = utc.simd_max(first);
            *instants = is_null.select(instant, bucket).to_array();
        }
        if !rest.is_empty() {
            let mut tail = [LONG_NULL; LANES];
            for (dst, &src) in tail.iter_mut().zip(rest.iter()) {
                *dst = src;
            }
            let instant = V::from_array(tail);
            let is_null = instant.simd_eq(null);
            let local_ts = local(instant);
            let floored = local_ts.simd_eq(null).select(null, line(local_ts));
            let utc = floored.simd_eq(null).select(null, start(floored));
            let bucket = utc.simd_max(first);
            let buckets = is_null.select(instant, bucket).to_array();
            for (dst, &src) in rest.iter_mut().zip(buckets.iter()) {
                *dst = src;
            }
        }
    }
}

impl<U: ZoneUnit> SimdTask for FloorInstants<'_, U> {
    type Output = ();

    #[inline(always)]
    fn run<S: Simd>(self, simd: S) {
        let Lines { steps, zone, .. } = *self.lines;
        macro_rules! each_zone {
            ($line:expr) => {
                match zone {
                    ZoneRef::Fixed(0) => self.each(
                        #[inline(always)]
                        |instant| instant,
                        $line,
                        #[inline(always)]
                        |line| line,
                    ),
                    ZoneRef::Fixed(offset) => self.each(
                        #[inline(always)]
                        |instant| shift_within_range(instant, splat(offset)),
                        $line,
                        #[inline(always)]
                        |line| shift_within_range(line, splat(-offset)),
                    ),
                    ZoneRef::Rules(zone) => {
                        let to_local = zone.table(ZoneFn::HighWater);
                        let to_instant = zone.table(ZoneFn::FirstInstant);
                        self.each(
                            #[inline(always)]
                            |instant| zone.map(to_local, ZoneFn::HighWater, instant),
                            $line,
                            #[inline(always)]
                            |line| zone.map(to_instant, ZoneFn::FirstInstant, line),
                        )
                    }
                }
            };
        }
        match steps {
            Steps::Fixed { grid, .. } => each_zone!(
                #[inline(always)]
                |local| grid.floor_with(simd, local)
            ),
            Steps::Months { grid, .. } => each_zone!(
                #[inline(always)]
                |local| grid.floor::<U>(local)
            ),
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn buckets_fixed_width_checks_units_offsets_clamping_and_overflow() {
        const HOUR_US: i64 = 3_600_000_000;
        const SEC_NS: i64 = 1_000_000_000;

        // 1. Micro and Nano fixed grids, including pre-1970 crossing epoch
        let us = Buckets::new(&GridSpec {
            is_nano: false,
            unit: b'h',
            stride: 2,
            clock: Clock::Ahead(0),
            origin: LONG_NULL,
            first: LONG_NULL,
            end: LONG_NULL,
        })
        .unwrap();
        assert_eq!(
            us.fixed_width(-10 * HOUR_US, 10 * HOUR_US),
            Some(2 * HOUR_US)
        );
        // LONG_NULL inputs rejected
        assert_eq!(us.fixed_width(LONG_NULL, 0), None);
        assert_eq!(us.fixed_width(0, LONG_NULL), None);
        // Overflow near i64::MIN / i64::MAX rejected
        assert_eq!(us.fixed_width(i64::MIN + 1, 0), None);
        assert_eq!(us.fixed_width(0, i64::MAX), None);

        let ns = Buckets::new(&GridSpec {
            is_nano: true,
            unit: b's',
            stride: 5,
            clock: Clock::Ahead(0),
            origin: LONG_NULL,
            first: LONG_NULL,
            end: LONG_NULL,
        })
        .unwrap();
        assert_eq!(ns.fixed_width(-50 * SEC_NS, 50 * SEC_NS), Some(5 * SEC_NS));

        // 2. `first` clamping: `Lines::new` re-anchors fixed-offset grids at `first` with offset 0
        let clamped = Buckets::new(&GridSpec {
            is_nano: false,
            unit: b'h',
            stride: 1,
            clock: Clock::Ahead(0),
            origin: 0,
            first: 10 * HOUR_US,
            end: 20 * HOUR_US,
        })
        .unwrap();
        assert_eq!(
            clamped.fixed_width(10 * HOUR_US, 20 * HOUR_US),
            Some(HOUR_US)
        );

        // 3. Fixed-offset zones: valid range, near i64::MIN / i64::MAX overflow, and offset == i64::MIN
        let offset = 2 * HOUR_US;
        let plus_tz = Buckets::new(&GridSpec {
            is_nano: false,
            unit: b'h',
            stride: 1,
            clock: Clock::Ahead(offset),
            origin: LONG_NULL,
            first: LONG_NULL,
            end: LONG_NULL,
        })
        .unwrap();
        assert_eq!(
            plus_tz.fixed_width(-5 * HOUR_US, 5 * HOUR_US),
            Some(HOUR_US)
        );
        // `end + offset` overflows i64::MAX -> rejected
        assert_eq!(plus_tz.fixed_width(0, i64::MAX - 2 * HOUR_US), None);

        let minus_tz = Buckets::new(&GridSpec {
            is_nano: false,
            unit: b'h',
            stride: 1,
            clock: Clock::Ahead(-offset),
            origin: LONG_NULL,
            first: LONG_NULL,
            end: LONG_NULL,
        })
        .unwrap();
        assert_eq!(
            minus_tz.fixed_width(-5 * HOUR_US, 5 * HOUR_US),
            Some(HOUR_US)
        );
        // `least + (-offset)` overflows or lands on LONG_NULL -> rejected
        assert_eq!(minus_tz.fixed_width(i64::MIN + offset, 0), None);
        assert_eq!(minus_tz.fixed_width(i64::MIN + offset - 1, 0), None);

        // `offset == i64::MIN` must be rejected cleanly by `offset.checked_neg()?`
        let min_offset = Lines::<Micros> {
            steps: Steps::Fixed { grid: Grid::new(HOUR_US, 0).unwrap(), first: 0 },
            zone: ZoneRef::Fixed(i64::MIN),
            first: LONG_NULL,
            count: 0,
            tier: Tier::detect(),
        };
        assert_eq!(min_offset.fixed_width(-HOUR_US, HOUR_US), None);

        // 4. Reject months, years, and DST rule zones
        for unit in *b"My" {
            let cal = Buckets::new(&GridSpec {
                is_nano: false,
                unit,
                stride: 1,
                clock: Clock::Ahead(0),
                origin: LONG_NULL,
                first: LONG_NULL,
                end: LONG_NULL,
            })
            .unwrap();
            assert_eq!(cal.fixed_width(0, 100 * HOUR_US), None);
        }
        static DST_ZONE: std::sync::OnceLock<crate::kernel::expr::ops::time::zone::Zone<Micros>> =
            std::sync::OnceLock::new();
        let dst_zone = DST_ZONE.get_or_init(|| {
            crate::kernel::expr::ops::time::zone::Zone::<Micros>::new(
                &crate::kernel::expr::ops::time::zone::ZoneRules::default(),
            )
        });
        let dst = Lines::<Micros> {
            steps: Steps::Fixed { grid: Grid::new(HOUR_US, 0).unwrap(), first: 0 },
            zone: ZoneRef::Rules(dst_zone),
            first: LONG_NULL,
            count: 0,
            tier: Tier::detect(),
        };
        assert_eq!(dst.fixed_width(0, 100 * HOUR_US), None);
    }

    #[test]
    fn starts_past_representable_range_does_not_overflow_i128() {
        let huge = Buckets::new(&GridSpec {
            is_nano: false,
            unit: b'U',
            stride: i64::MAX,
            clock: Clock::Ahead(0),
            origin: 0,
            first: i64::MAX,
            end: LONG_NULL,
        })
        .unwrap();
        let mut out = [0i64; 16];
        huge.starts(u64::MAX, &mut out);
        assert!(out.iter().all(|&ts| ts == LONG_NULL));

        // Direct `Lines::local_of` overflow coverage for both `Steps::Fixed` and `Steps::Months`
        // (positive and negative `line`, overflowing both `checked_mul` and `checked_add`).
        let fixed_mul = Lines::<Micros>::new(&GridSpec {
            is_nano: false,
            unit: b'U',
            stride: 2,
            clock: Clock::Ahead(0),
            origin: 0,
            first: 0,
            end: LONG_NULL,
        })
        .unwrap();
        assert_eq!(fixed_mul.local_of(i128::MAX), LONG_NULL);
        assert_eq!(fixed_mul.local_of(i128::MIN), LONG_NULL);

        let fixed_pos_add = Lines::<Micros>::new(&GridSpec {
            is_nano: false,
            unit: b'U',
            stride: 1,
            clock: Clock::Ahead(0),
            origin: 0,
            first: 1,
            end: LONG_NULL,
        })
        .unwrap();
        assert_eq!(fixed_pos_add.local_of(i128::MAX), LONG_NULL);

        let fixed_neg_add = Lines::<Micros>::new(&GridSpec {
            is_nano: false,
            unit: b'U',
            stride: 1,
            clock: Clock::Ahead(0),
            origin: 0,
            first: -1,
            end: LONG_NULL,
        })
        .unwrap();
        assert_eq!(fixed_neg_add.local_of(i128::MIN), LONG_NULL);

        let months_mul = Lines::<Micros>::new(&GridSpec {
            is_nano: false,
            unit: b'M',
            stride: 2,
            clock: Clock::Ahead(0),
            origin: 0,
            first: 0,
            end: LONG_NULL,
        })
        .unwrap();
        assert_eq!(months_mul.local_of(i128::MAX), LONG_NULL);
        assert_eq!(months_mul.local_of(i128::MIN), LONG_NULL);

        // `first: 0` gives `first_month = EPOCH_MONTH > 0`, so `i128::MAX * 1 + first` overflows `checked_add`.
        let months_add = Lines::<Micros>::new(&GridSpec {
            is_nano: false,
            unit: b'M',
            stride: 1,
            clock: Clock::Ahead(0),
            origin: 0,
            first: 0,
            end: LONG_NULL,
        })
        .unwrap();
        assert_eq!(months_add.local_of(i128::MAX), LONG_NULL);
        assert_eq!(months_add.local_of(i128::MIN), LONG_NULL);
    }

    #[test]
    fn floor_and_write_starts_match_scalar_oracle_across_tiers_and_lengths() {
        use crate::kernel::simd::Isa;

        const HOUR_US: i64 = 3_600_000_000;
        const HOUR_NS: i64 = 3_600_000_000_000;
        crate::kernel::expr::tests::time::register();

        let specs: Vec<(&str, GridSpec<'static>, i64)> = vec![
            (
                "us_utc_1h",
                GridSpec {
                    is_nano: false,
                    unit: b'h',
                    stride: 1,
                    clock: Clock::Ahead(0),
                    origin: LONG_NULL,
                    first: LONG_NULL,
                    end: LONG_NULL,
                },
                HOUR_US,
            ),
            (
                "us_utc_1h_clamped",
                GridSpec {
                    is_nano: false,
                    unit: b'h',
                    stride: 1,
                    clock: Clock::Ahead(0),
                    origin: 0,
                    first: 0,
                    end: LONG_NULL,
                },
                HOUR_US,
            ),
            (
                "us_plus2h_1h",
                GridSpec {
                    is_nano: false,
                    unit: b'h',
                    stride: 1,
                    clock: Clock::Ahead(2 * HOUR_US),
                    origin: LONG_NULL,
                    first: LONG_NULL,
                    end: LONG_NULL,
                },
                HOUR_US,
            ),
            (
                "us_minus2h_1h",
                GridSpec {
                    is_nano: false,
                    unit: b'h',
                    stride: 1,
                    clock: Clock::Ahead(-2 * HOUR_US),
                    origin: LONG_NULL,
                    first: LONG_NULL,
                    end: LONG_NULL,
                },
                HOUR_US,
            ),
            (
                "us_dst_30m",
                GridSpec {
                    is_nano: false,
                    unit: b'm',
                    stride: 30,
                    clock: Clock::Zone("test/zone"),
                    origin: 0,
                    first: LONG_NULL,
                    end: LONG_NULL,
                },
                HOUR_US / 2,
            ),
            (
                "us_utc_1M",
                GridSpec {
                    is_nano: false,
                    unit: b'M',
                    stride: 1,
                    clock: Clock::Ahead(0),
                    origin: 0,
                    first: LONG_NULL,
                    end: LONG_NULL,
                },
                24 * HOUR_US,
            ),
            (
                "us_plus2h_1M",
                GridSpec {
                    is_nano: false,
                    unit: b'M',
                    stride: 1,
                    clock: Clock::Ahead(2 * HOUR_US),
                    origin: 0,
                    first: LONG_NULL,
                    end: LONG_NULL,
                },
                24 * HOUR_US,
            ),
            (
                "ns_utc_15m",
                GridSpec {
                    is_nano: true,
                    unit: b'm',
                    stride: 15,
                    clock: Clock::Ahead(0),
                    origin: LONG_NULL,
                    first: LONG_NULL,
                    end: LONG_NULL,
                },
                HOUR_NS / 4,
            ),
            (
                "ns_dst_30m",
                GridSpec {
                    is_nano: true,
                    unit: b'm',
                    stride: 30,
                    clock: Clock::Zone("test/zone"),
                    origin: 0,
                    first: LONG_NULL,
                    end: LONG_NULL,
                },
                HOUR_NS / 2,
            ),
        ];

        let lengths = [0, 1, 2, 7, 8, 9, 15, 16, 17, 23, 24, 25, 63, 64, 65];
        let scalar = Tier::new(Isa::Scalar).unwrap();

        for (label, spec, step) in &specs {
            let buckets = Buckets::new(spec).unwrap();
            let base = if spec.is_nano {
                1_729_987_200_000_000_000i64
            } else {
                1_729_987_200_000_000i64
            };
            // Mix NULL, extreme boundaries, pre-1970, epoch, DST window, and positive instants.
            let sample: Vec<i64> = (0..65i64)
                .map(|i| match i {
                    0 => LONG_NULL,
                    1 => i64::MIN + 1,
                    2 => -50 * step - 13,
                    3 => -1,
                    4 => 0,
                    5 => 1,
                    6 => i64::MAX,
                    7 => LONG_NULL,
                    8 => i64::MAX - step / 2,
                    9 => i64::MIN + step + 7,
                    n => base + (n - 20) * (step / 3 + 17),
                })
                .collect();

            for &len in &lengths {
                let mut oracle = sample[..len].to_vec();
                buckets.floor(scalar, &mut oracle);
                // Also verify each element individually against 1-element scalar floor.
                for (idx, &raw) in sample[..len].iter().enumerate() {
                    let mut single = [raw];
                    buckets.floor(scalar, &mut single);
                    assert_eq!(
                        oracle[idx], single[0],
                        "{label}: scalar batch vs single len={len} idx={idx}"
                    );
                }

                for &isa in Isa::ALL {
                    if !isa.is_supported() {
                        continue;
                    }
                    let tier = Tier::new(isa).unwrap();
                    let mut actual = sample[..len].to_vec();
                    buckets.floor(tier, &mut actual);
                    assert_eq!(
                        actual, oracle,
                        "{label}: floor mismatch on tier={isa:?} len={len}"
                    );

                    // Exercise `WriteStarts` across all tiers and chunk boundaries.
                    let mut starts_actual = vec![0i64; len];
                    let mut starts_oracle = vec![0i64; len];
                    let start_line: i128 = 5;
                    match &buckets {
                        Buckets::Micros(lines) => {
                            dispatch(
                                tier,
                                WriteStarts {
                                    lines,
                                    line: start_line,
                                    starts: &mut starts_actual,
                                },
                            );
                            dispatch(
                                scalar,
                                WriteStarts {
                                    lines,
                                    line: start_line,
                                    starts: &mut starts_oracle,
                                },
                            );
                        }
                        Buckets::Nanos(lines) => {
                            dispatch(
                                tier,
                                WriteStarts {
                                    lines,
                                    line: start_line,
                                    starts: &mut starts_actual,
                                },
                            );
                            dispatch(
                                scalar,
                                WriteStarts {
                                    lines,
                                    line: start_line,
                                    starts: &mut starts_oracle,
                                },
                            );
                        }
                    }
                    assert_eq!(
                        starts_actual, starts_oracle,
                        "{label}: starts mismatch on tier={isa:?} len={len}"
                    );
                }
            }
        }
    }

    #[test]
    fn i64_max_end_includes_i64_max_bucket() {
        for is_nano in [false, true] {
            let unit = if is_nano { b'n' } else { b'U' };
            // Single-bucket grid anchored at `i64::MAX` (`ALIGN TO FIRST OBSERVATION`).
            let single = Buckets::new(&GridSpec {
                is_nano,
                unit,
                stride: 1,
                clock: Clock::Ahead(0),
                origin: LONG_NULL,
                first: i64::MAX,
                end: i64::MAX,
            })
            .unwrap();
            assert_eq!(single.lines(), 1);
            let mut out = [0i64; 2];
            single.starts(0, &mut out);
            assert_eq!(out, [i64::MAX, LONG_NULL]);

            // Multi-bucket grid ending at `i64::MAX`.
            let multi = Buckets::new(&GridSpec {
                is_nano,
                unit,
                stride: 1,
                clock: Clock::Ahead(0),
                origin: LONG_NULL,
                first: i64::MAX - 3,
                end: i64::MAX,
            })
            .unwrap();
            assert_eq!(multi.lines(), 4);
            let mut starts = [0i64; 5];
            multi.starts(0, &mut starts);
            assert_eq!(
                starts,
                [
                    i64::MAX - 3,
                    i64::MAX - 2,
                    i64::MAX - 1,
                    i64::MAX,
                    LONG_NULL
                ]
            );

            // Explicit `new_with_end` with `LONG_NULL` produces 0 lines.
            let empty = Buckets::new_with_end(
                &GridSpec {
                    is_nano,
                    unit,
                    stride: 1,
                    clock: Clock::Ahead(0),
                    origin: LONG_NULL,
                    first: i64::MAX,
                    end: i64::MAX,
                },
                LONG_NULL as i128,
                Tier::detect(),
            )
            .unwrap();
            assert_eq!(empty.lines(), 0);
        }
    }
}
