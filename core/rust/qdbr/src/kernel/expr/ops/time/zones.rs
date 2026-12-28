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

//! The kernels of time zones: TO_TIMEZONE and TO_UTC, DATEADD_WITH_TIMEZONE,
//! and TIMESTAMP_FLOOR_OFFSET with TIMESTAMP_FLOOR_OFFSET_UTC.
//!
//! A zone that does not change from row to row resolves when the kernel is
//! prepared. One that does resolves once per batch and distinct text, or a
//! little more often when many texts share a slot of the [`ZoneCache`]; a
//! vector of rows then computes at once for each zone its rows name.

use std::cell::Cell;
use std::simd::cmp::SimdPartialEq;
use std::simd::{Mask, Select};

use crate::allocator::{AcVec, QdbAllocator};
use crate::kernel::error::{KernelError, KernelResult};
use crate::kernel::expr::errors::{ErrorKind, Fault, RowError};
use crate::kernel::expr::ops::kernels::{map1, splat, Operand, ALL_LANES, LANES, V};
use crate::kernel::expr::ops::text::text_arg;
use crate::kernel::expr::ops::time::arith::{add, by_unit, is_add_unit};
use crate::kernel::expr::ops::time::buckets::FixedBuckets;
use crate::kernel::expr::ops::time::calendar::{
    batch_span, shift_within_range, shift_within_range_scalar, Micros, Nanos, Unit, INT_NULL,
    LONG_NULL,
};
use crate::kernel::expr::ops::time::locale::{locale, parse_offset, KernelScale, Locale, ZoneRef};
use crate::kernel::expr::ops::time::rows::map_rows;
use crate::kernel::expr::ops::time::scalar::Scale;
use crate::kernel::expr::ops::time::truncate::{origin_arg, origin_of, stride_and_unit, Floor};
use crate::kernel::expr::ops::time::zone::{Zone, ZoneFn};
use crate::kernel::expr::ops::time::{imm, is_constant, timestamp_arg};
use crate::kernel::expr::ops::{convert_arg, Family};
use crate::kernel::expr::prepared::{
    PrepareFn, Prepared, PreparedKernel, Preparer, SetupArgs, SetupCx,
};
use crate::kernel::expr::program::{Context, RawInstr};
use crate::kernel::expr::registry::{Args, Conversion, Cx, Kernel, KernelFn, Mode, Op, Scope};
use crate::kernel::expr::rows::keep_present;
use crate::kernel::expr::types::SqlType;
use crate::kernel::expr::vector::{OwnedVector, PerRow, Vector};
use crate::kernel::expr::view::{Utf16, View};
use crate::kernel::lists::{Excess, Renew};

pub(in crate::kernel::expr::ops) const FAMILY: Family = Family::new(resolve);

/// A timestamp type with zones.
pub trait ZoneUnit: Unit + KernelScale {}

impl ZoneUnit for Micros {}

impl ZoneUnit for Nanos {}

/// The value of `function` for each instant, in the zone `zone`.
#[inline(always)]
pub(super) fn map_zone<U: ZoneUnit>(zone: ZoneRef<U>, function: ZoneFn, x: V<i64>) -> V<i64> {
    match zone {
        ZoneRef::Fixed(offset) if function == ZoneFn::ToUtc => x - splat(offset),
        ZoneRef::Fixed(offset) => x + splat(offset),
        ZoneRef::Rules(zone) => zone.map(zone.table(function), function, x),
    }
}

/// The error of `kind` over a STRING at `position`.
fn text_error(kind: ErrorKind, text: View, position: i64) -> RowError {
    // SAFETY: a row's view points at its text for as long as the evaluation.
    let text = unsafe { text.bytes(SqlType::STRING) };
    RowError::of_text(kind, text, SqlType::STRING, 0, position)
}

/// The units of a STRING.
///
/// # Safety
/// As for [`View::units`].
unsafe fn units<'a>(text: View) -> &'a [[u8; 2]] {
    // SAFETY: forwarded to the caller.
    unsafe { text.units::<Utf16>() }
}

/// The messages of a NULL zone, see [`ErrorKind::NullZone`].
const MUST_NOT_BE_NULL: i64 = 0;
const IS_NULL: i64 = 1;

/// The zone of argument `index` of a setup, a STRING at the position
/// `position` of the query.
fn setup_zone<U: ZoneUnit>(
    args: &Args,
    index: usize,
    locale: &Locale,
    position: i64,
) -> Result<ZoneRef<U>, Fault> {
    let text = args.get(index)?.first::<View>()?;
    if text.is_null() {
        return Err(RowError::new(ErrorKind::NullZone, [position, MUST_NOT_BE_NULL]).into());
    }
    // SAFETY: the preparation evaluated the argument, a STRING.
    let units = unsafe { units(text) };
    let zone = locale.zone(units);
    zone.ok_or_else(|| text_error(ErrorKind::InvalidZone, text, position).into())
}

/// TO_TIMEZONE and TO_UTC of one zone.
struct Convert<U: ZoneUnit> {
    zone: ZoneRef<U>,
    function: ZoneFn,
}

impl<U: ZoneUnit> PreparedKernel for Convert<U> {
    type Scratch = ();

    fn scratch(&self, _: &QdbAllocator) -> KernelResult<()> {
        Ok(())
    }

    fn run(&self, cx: &mut Cx, args: &Args, _: &mut (), out: &mut Vector) -> KernelResult<()> {
        let Self { zone, function } = *self;
        // each loop knows its kind of zone
        macro_rules! run {
            ($zone:expr) => {
                map1(
                    cx,
                    args.get(0)?,
                    out,
                    #[inline(always)]
                    |x: V<i64>| {
                        let is_null = x.simd_eq(splat(LONG_NULL));
                        is_null.select(x, map_zone::<U>($zone, function, x))
                    },
                )
            };
        }
        match zone {
            ZoneRef::Fixed(offset) => run!(ZoneRef::Fixed(offset)),
            ZoneRef::Rules(zone) => {
                let table = zone.table(function);
                let input = args.get(0)?;
                if let Some((min, max)) =
                    batch_span(cx, input, |lo, hi| table.uniform_piece(lo, hi).is_some())?
                {
                    if let Some((keep, add)) = table.uniform_piece(min, max) {
                        if keep == 0 {
                            return out.set_scalar(add);
                        }
                        return map1(
                            cx,
                            input,
                            out,
                            #[inline(always)]
                            move |x: V<i64>| x + splat(add),
                        );
                    }
                }
                run!(ZoneRef::Rules(zone))
            }
        }
    }
}

fn prepare_convert<U: ZoneUnit, const IS_UTC: bool>(
    cx: &SetupCx,
    args: &Args,
) -> Result<Prepared, Fault> {
    let locale = locale(imm(cx.imms, 2)?)?;
    let zone = setup_zone::<U>(args, 1, &locale, imm(cx.imms, 3)?)?;
    let function = convert_function(IS_UTC);
    if let ZoneRef::Rules(zone) = zone {
        zone.table(function);
    }
    Ok(Prepared::new(Convert { zone, function }, cx.allocator)?)
}

fn convert_function(is_utc: bool) -> ZoneFn {
    if is_utc {
        ZoneFn::ToUtc
    } else {
        ZoneFn::ToLocal
    }
}

/// The zones of a batch by their texts. Its slots hold one text each, the
/// last one that hashed to it.
pub(super) struct ZoneCache<'a, U: ZoneUnit> {
    locale: &'a Locale,
    slots: [(View, Option<ZoneRef<U>>); ZONE_SLOTS],
}

const ZONE_SLOTS: usize = 32;

impl<'a, U: ZoneUnit> ZoneCache<'a, U> {
    pub(super) fn new(locale: &'a Locale) -> Self {
        // the empty text names no zone
        Self {
            locale,
            slots: [(View::default(), None); ZONE_SLOTS],
        }
    }

    /// The zone `text` names, a STRING that is not NULL.
    ///
    /// # Safety
    /// As for [`View::units`], until the cache is dropped.
    #[inline(always)]
    pub(super) unsafe fn zone(&mut self, text: View) -> Option<ZoneRef<U>> {
        // SAFETY: forwarded to the caller.
        let units = unsafe { units(text) };
        // zones of a column differ in their lengths and their last letters
        let last = units.last().map_or(0, |unit| unit[0] as usize);
        let middle = units
            .get(units.len() / 2)
            .map_or(0, |unit| unit[0] as usize);
        let slot = &mut self.slots[(units.len() + 3 * last + 7 * middle) % ZONE_SLOTS];
        // SAFETY: the slot holds a text of the batch, or the empty one.
        if slot.0.len() != text.len() || unsafe { self::units(slot.0) } != units {
            *slot = (text, find_zone(self.locale, units));
        }
        slot.1
    }
}

#[cold]
#[inline(never)]
fn find_zone<U: ZoneUnit>(locale: &Locale, units: &[[u8; 2]]) -> Option<ZoneRef<U>> {
    locale.zone(units)
}

/// `f` of the zone of each lane, for all lanes at once per zone; the lanes
/// without a zone hold `rest`.
#[inline(always)]
fn by_zone<U: ZoneUnit>(
    zones: &[Option<ZoneRef<U>>; LANES],
    rest: V<i64>,
    f: impl Fn(ZoneRef<U>) -> V<i64>,
) -> V<i64> {
    let mut out = rest;
    let mut open = ALL_LANES;
    while open != 0 {
        let zone = zones[open.trailing_zeros() as usize % LANES];
        let mut is_same = [false; LANES];
        for (is_same, other) in is_same.iter_mut().zip(zones) {
            *is_same = *other == zone;
        }
        let lanes = Mask::<i64, LANES>::from_array(is_same);
        if let Some(zone) = zone {
            out = lanes.select(f(zone), out);
        }
        open &= !lanes.to_bitmask();
    }
    out
}

/// The zones of the lanes `enabled` whose text is not NULL.
///
/// # Safety
/// `texts` holds texts of the rows of those lanes, as STRINGs.
#[inline(always)]
unsafe fn zones_of<U: ZoneUnit>(
    cache: &mut ZoneCache<U>,
    texts: &PerRow<View>,
    rows: &[usize; LANES],
    enabled: u64,
) -> [Option<ZoneRef<U>>; LANES] {
    let mut zones = [None; LANES];
    for (lane, (zone, &row)) in zones.iter_mut().zip(rows).enumerate() {
        if enabled >> lane & 1 != 0 {
            let text = texts.at(row);
            if !text.is_null() {
                // SAFETY: forwarded to the caller.
                *zone = unsafe { cache.zone(text) };
            }
        }
    }
    zones
}

/// TO_TIMEZONE and TO_UTC of the zone of each row. A text that names none, or
/// is NULL, leaves the instant as it is.
fn convert_by_row<U: ZoneUnit, const IS_UTC: bool>(
    cx: &mut Cx,
    args: &Args,
    out: &mut Vector,
) -> KernelResult<()> {
    let (instants, texts) = (args.get(0)?, args.get(1)?);
    let is_shared = instants.is_scalar() && texts.is_scalar();
    let instants = Operand::<i64>::of_rows(instants, cx.rows)?;
    let texts = texts.per_row::<View>(cx.rows)?;
    let locale = locale(imm(cx.imms, 2)?)?;
    let mut cache = ZoneCache::<U>::new(&locale);
    map_rows(
        cx,
        is_shared,
        out,
        #[inline(always)]
        |rows, enable| {
            let x = instants.gather(rows, enable);
            let present = x.simd_ne(splat(LONG_NULL));
            let open = enable.to_bitmask() & present.to_bitmask();
            // SAFETY: the guard evaluated the zone of the selected rows whose
            // instant is not NULL.
            let zones = unsafe { zones_of(&mut cache, &texts, rows.as_array(), open) };
            let converted = by_zone(
                &zones,
                x,
                #[inline(always)]
                |zone| map_zone(zone, convert_function(IS_UTC), x),
            );
            (converted, ALL_LANES)
        },
        |_, _| Err(KernelError::invalid("a conversion of zones cannot fail")),
    )
}

/// DATEADD_WITH_TIMEZONE: adds to the local time. The arguments are the
/// instant, the count, the unit and the zone, in the order Java reads them;
/// `IS_CONSTANT` tells that the unit and the zone are constants, for which
/// Java looks at the count before the instant.
fn add_with_zone<U: ZoneUnit, const IS_CONSTANT: bool>(
    cx: &mut Cx,
    args: &Args,
    out: &mut Vector,
) -> KernelResult<()> {
    let [instants, counts, units, texts] = [args.get(0)?, args.get(1)?, args.get(2)?, args.get(3)?];
    let is_shared = [instants, counts, units, texts]
        .iter()
        .all(|arg| arg.is_scalar());
    let instants = Operand::<i64>::of_rows(instants, cx.rows)?;
    let counts = Operand::<i32>::of_rows(counts, cx.rows)?;
    let units = Operand::<u16>::of_rows(units, cx.rows)?;
    let texts = texts.per_row::<View>(cx.rows)?;
    let locale = locale(imm(cx.imms, 4)?)?;
    let position = |index: usize| imm(cx.imms, 5 + index);
    let (stride_position, unit_position, zone_position) =
        (position(0)?, position(1)?, position(2)?);
    let mut cache = ZoneCache::<U>::new(&locale);
    map_rows(
        cx,
        is_shared,
        out,
        #[inline(always)]
        |rows, enable| {
            let instant = instants.gather(rows, enable);
            let count = counts.gather(rows, enable);
            let unit = units.gather(rows, enable);
            // SAFETY: the evaluation computed the zone of the selected rows.
            let zones =
                unsafe { zones_of(&mut cache, &texts, rows.as_array(), enable.to_bitmask()) };
            let sum = by_zone(
                &zones,
                splat(LONG_NULL),
                #[inline(always)]
                |zone| {
                    let local = map_zone(zone, ZoneFn::ToLocal, instant);
                    let sum = by_unit(
                        unit,
                        enable.to_bitmask(),
                        #[inline(always)]
                        |unit| add::<U>(unit, local, count),
                    );
                    map_zone(zone, ZoneFn::ToUtc, sum)
                },
            );
            let is_null = instant.simd_eq(splat(LONG_NULL));
            let mut has_unit = Mask::<i64, LANES>::splat(false);
            let mut has_zone = has_unit;
            for (lane, (unit, zone)) in unit.as_array().iter().zip(&zones).enumerate() {
                has_unit.set(lane, u8::try_from(*unit).is_ok_and(is_add_unit));
                has_zone.set(lane, zone.is_some());
            }
            let has_count = count.simd_ne(splat(INT_NULL)).cast::<i64>();
            let ok = if IS_CONSTANT {
                has_count
            } else {
                is_null | (has_count & has_zone & has_unit)
            };
            (is_null.select(splat(LONG_NULL), sum), ok.to_bitmask())
        },
        |rows, enable| {
            let (row, first) = (rows.as_array()[0], 0);
            if counts.gather(rows, enable).as_array()[first] == INT_NULL {
                return Ok(RowError::new(ErrorKind::NullStride, [stride_position]));
            }
            let text = texts.at(row);
            if text.is_null() {
                return Ok(RowError::new(ErrorKind::NullZone, [zone_position, IS_NULL]));
            }
            // SAFETY: as above, for a row that failed.
            if locale.zone::<U>(unsafe { self::units(text) }).is_none() {
                return Ok(text_error(ErrorKind::InvalidZone, text, zone_position));
            }
            let unit = units.gather(rows, enable).as_array()[first];
            Ok(RowError::new(
                ErrorKind::InvalidPeriod,
                [unit as i64, unit_position],
            ))
        },
    )
}

/// How TIMESTAMP_FLOOR_OFFSET floors the local time of an instant, as
/// `AbstractTimestampFloorFromOffsetFunctionFactory.columnFloor` decides.
enum Local<U: ZoneUnit> {
    /// The instant itself.
    Same,
    /// The instant at a fixed offset.
    Fixed(i64),
    /// The latest local time up to the instant, for units of a day or more.
    HighWater(&'static Zone<U>),
    /// The local time, for shorter units: a bucket that starts in a gap moves
    /// to the one the gap starts in.
    Offset(&'static Zone<U>),
}

/// TIMESTAMP_FLOOR_OFFSET, and with `is_utc` TIMESTAMP_FLOOR_OFFSET_UTC,
/// which returns the instant of the local time.
struct FloorOffset<U: ZoneUnit> {
    floor: Floor,
    origin: i64,
    local: Local<U>,
    is_utc: bool,
}

/// `f` of the instants of `x` that are not NULL.
fn map_present<F: Fn(V<i64>) -> V<i64> + Copy>(
    cx: &mut Cx,
    x: &Vector,
    out: &mut Vector,
    f: F,
) -> KernelResult<()> {
    map1(
        cx,
        x,
        out,
        #[inline(always)]
        |x: V<i64>| x.simd_eq(splat(LONG_NULL)).select(x, f(x)),
    )
}

impl<U: ZoneUnit> PreparedKernel for FloorOffset<U> {
    /// The local times, and their buckets.
    type Scratch = [OwnedVector; 2];

    fn scratch(&self, allocator: &QdbAllocator) -> KernelResult<[OwnedVector; 2]> {
        Ok([(); 2].map(|()| OwnedVector::new(size_of::<i64>(), allocator.clone())))
    }

    fn renew(&self, scratch: &mut [OwnedVector; 2], excess: &mut Excess) -> bool {
        scratch.iter_mut().for_each(|own| own.renew(excess));
        !excess.takes(size_of::<[OwnedVector; 2]>())
    }

    fn fixed_buckets(&self, first: i64, last: i64) -> Option<FixedBuckets> {
        let offset = match self.local {
            Local::Same => 0,
            Local::Fixed(offset) if self.is_utc => offset,
            // the result is a local time, or the rules of the zone change the width
            _ => return None,
        };
        let local = |instant| match instant {
            LONG_NULL => LONG_NULL,
            instant => shift_within_range_scalar(instant, offset),
        };
        let floor = self.floor;
        let buckets = floor.fixed_buckets::<U>(local(first), local(last), self.origin)?;
        let (first, last) = (
            buckets.first.checked_sub(offset)?,
            buckets.last.checked_sub(offset)?,
        );
        FixedBuckets::new(first, last, buckets.width)
    }

    fn run(
        &self,
        cx: &mut Cx,
        args: &Args,
        scratch: &mut [OwnedVector; 2],
        out: &mut Vector,
    ) -> KernelResult<()> {
        let Self { floor, origin, ref local, is_utc } = *self;
        let instants = args.get(1)?;
        if !matches!(floor, Floor::Same) {
            match *local {
                Local::Same => {}
                Local::Fixed(offset) => {
                    if let Some((min, _)) = batch_span(cx, instants, |lo, hi| {
                        let local_lo = shift_within_range_scalar(lo, offset);
                        let local_hi = shift_within_range_scalar(hi, offset);
                        if local_lo == LONG_NULL || local_hi == LONG_NULL {
                            return false;
                        }
                        let bucket = floor.eval_one::<U>(local_lo, origin);
                        bucket != LONG_NULL && bucket == floor.eval_one::<U>(local_hi, origin)
                    })? {
                        let local_min = shift_within_range_scalar(min, offset);
                        let mut bucket = floor.eval_one::<U>(local_min, origin);
                        if is_utc && bucket != LONG_NULL {
                            bucket = shift_within_range_scalar(bucket, -offset);
                        }
                        return out.set_scalar(bucket);
                    }
                }
                Local::HighWater(zone) => {
                    let hw_table = zone.table(ZoneFn::HighWater);
                    if let Some((min, max)) = batch_span(cx, instants, |lo, hi| {
                        let Some((keep, add)) = hw_table.uniform_piece(lo, hi) else {
                            return false;
                        };
                        let local_lo = (lo & keep).wrapping_add(add);
                        let local_hi = (hi & keep).wrapping_add(add);
                        let bucket = floor.eval_one::<U>(local_lo, origin);
                        bucket != LONG_NULL && bucket == floor.eval_one::<U>(local_hi, origin)
                    })? {
                        if let Some((keep, add)) = hw_table.uniform_piece(min, max) {
                            let local_min = (min & keep).wrapping_add(add);
                            let mut bucket = floor.eval_one::<U>(local_min, origin);
                            if is_utc && bucket != LONG_NULL {
                                bucket = zone.at(ZoneFn::FirstInstant, bucket);
                            }
                            return out.set_scalar(bucket);
                        }
                    }
                }
                Local::Offset(zone) => {
                    let to_local = zone.table(ZoneFn::ToLocalWithin);
                    if let Some((min, max)) = batch_span(cx, instants, |lo, hi| {
                        let Some((keep, add)) = to_local.uniform_piece(lo, hi) else {
                            return false;
                        };
                        let local_lo = (lo & keep).wrapping_add(add);
                        let local_hi = (hi & keep).wrapping_add(add);
                        let bucket = floor.eval_one::<U>(local_lo, origin);
                        bucket != LONG_NULL && bucket == floor.eval_one::<U>(local_hi, origin)
                    })? {
                        if let Some((keep, add)) = to_local.uniform_piece(min, max) {
                            let local_min = (min & keep).wrapping_add(add);
                            let mut bucket = floor.eval_one::<U>(local_min, origin);
                            let gap_start = zone.at(ZoneFn::ToGapStart, bucket);
                            if gap_start != bucket {
                                bucket = floor.eval_one::<U>(gap_start, origin);
                            }
                            return out.set_scalar(bucket);
                        }
                    }
                }
            }
        }
        let rows = cx.rows.max(1);
        let [locals, buckets] = scratch;
        match *local {
            Local::Same => floor.run::<U>(cx, instants, origin, out),
            Local::Fixed(offset) => {
                let locals = locals.with_room(rows)?;
                let shift = |by: i64| {
                    #[inline(always)]
                    move |x: V<i64>| shift_within_range(x, splat(by))
                };
                map_present(cx, instants, locals, shift(offset))?;
                if !is_utc {
                    return floor.run::<U>(cx, locals, origin, out);
                }
                let buckets = buckets.with_room(rows)?;
                floor.run::<U>(cx, locals, origin, buckets)?;
                map_present(cx, buckets, out, shift(-offset))
            }
            Local::HighWater(zone) => {
                let locals = locals.with_room(rows)?;
                let map = |function| {
                    let table = zone.table(function);
                    #[inline(always)]
                    move |x: V<i64>| zone.map(table, function, x)
                };
                map_present(cx, instants, locals, map(ZoneFn::HighWater))?;
                if !is_utc {
                    return floor.run::<U>(cx, locals, origin, out);
                }
                let buckets = buckets.with_room(rows)?;
                floor.run::<U>(cx, locals, origin, buckets)?;
                map_present(cx, buckets, out, map(ZoneFn::FirstInstant))
            }
            Local::Offset(zone) => {
                let (locals, buckets) = (locals.with_room(rows)?, buckets.with_room(rows)?);
                let to_local = zone.table(ZoneFn::ToLocalWithin);
                map_present(
                    cx,
                    instants,
                    locals,
                    #[inline(always)]
                    |x| zone.map(to_local, ZoneFn::ToLocalWithin, x),
                )?;
                floor.run::<U>(cx, locals, origin, out)?;
                let to_gap_start = zone.table(ZoneFn::ToGapStart);
                let is_any_in_gap = Cell::new(false);
                map_present(
                    cx,
                    out,
                    buckets,
                    #[inline(always)]
                    |x| {
                        let start = zone.map(to_gap_start, ZoneFn::ToGapStart, x);
                        is_any_in_gap.set(is_any_in_gap.get() | (start != x));
                        start
                    },
                )?;
                if !is_any_in_gap.get() {
                    return Ok(());
                }
                // the start of any other bucket stays where it is
                floor.run::<U>(cx, buckets, origin, out)
            }
        }
    }
}

/// `CommonUtils.isSubDayUnit`.
fn is_sub_day(unit: u8) -> bool {
    matches!(unit, b'h' | b'm' | b's' | b'T' | b'U' | b'n')
}

fn prepare_floor<U: ZoneUnit, const IS_UTC: bool>(
    cx: &SetupCx,
    args: &Args,
) -> Result<Prepared, Fault> {
    let locale = locale(imm(cx.imms, 5)?)?;
    let (offset_position, zone_position) = (imm(cx.imms, 6)?, imm(cx.imms, 7)?);
    let text = super::setup_text(args, 0)?.unwrap_or_default();
    let (stride, unit) = stride_and_unit(&text)
        .ok_or_else(|| KernelError::invalid(format!("no unit of time [unit={text}]")))?;
    let origin = origin_of::<U>(args)?;
    let offset = args.get(3)?.first::<View>()?;
    let minutes = if offset.is_null() {
        0
    } else {
        // SAFETY: the preparation evaluated the argument, a STRING.
        let parsed = parse_offset(unsafe { units(offset) });
        parsed
            .ok_or_else(|| text_error(ErrorKind::InvalidOffset, offset, offset_position))?
            .0
    };
    let offset = minutes as i64 * <U as Scale>::MINUTE;
    let origin = match origin {
        LONG_NULL if offset == 0 => LONG_NULL,
        LONG_NULL => offset,
        origin => origin.wrapping_add(offset),
    };
    let floor = Floor::new::<U>(unit, stride.into(), origin)
        .ok_or_else(|| KernelError::invalid(format!("no unit of time [unit={text}]")))?;
    let has_zone = !args.get(4)?.first::<View>()?.is_null();
    let local = if !has_zone {
        Local::Same
    } else {
        match setup_zone::<U>(args, 4, &locale, zone_position)? {
            ZoneRef::Fixed(0) => Local::Same,
            ZoneRef::Fixed(offset) => Local::Fixed(offset),
            ZoneRef::Rules(zone) if !is_sub_day(unit) => Local::HighWater(zone),
            ZoneRef::Rules(zone) if IS_UTC => Local::Fixed(zone.standard_offset()),
            ZoneRef::Rules(zone) => Local::Offset(zone),
        }
    };
    let kernel = FloorOffset { floor, origin, local, is_utc: IS_UTC };
    Ok(Prepared::new(kernel, cx.allocator)?)
}

/// `$kernel` of the precision of `$is_nano` and the flag `$flag`.
macro_rules! by_type {
    ($kernel:ident, $is_nano:expr, $flag:expr) => {
        match ($is_nano, $flag) {
            (false, false) => $kernel::<Micros, false>,
            (false, true) => $kernel::<Micros, true>,
            (true, false) => $kernel::<Nanos, false>,
            (true, true) => $kernel::<Nanos, true>,
        }
    };
}

fn resolve(
    raw: &RawInstr,
    cx: &Context,
    conversions: &mut AcVec<Option<Conversion>>,
) -> KernelResult<Option<Op>> {
    match raw.name {
        "TO_TIMEZONE" | "TO_UTC" => {
            let is_utc = raw.name == "TO_UTC";
            let ty = timestamp_arg(raw, cx, 0, conversions)?;
            if raw.imms.len() < 4 || !text_arg(raw, cx, 1, SqlType::STRING, conversions)? {
                return Ok(None);
            }
            let is_nano = ty.is_timestamp_nano();
            if cx.arg(raw, 1)?.scope == Scope::Row {
                let run: KernelFn = by_type!(convert_by_row, is_nano, is_utc);
                return Ok(Some(Op::Guarded {
                    kernel: Kernel::new(run, false),
                    first: 0,
                    // Java reads the zone only there
                    guard: keep_present::<{ SqlType::LONG.code() }>,
                }));
            }
            let prepare: PrepareFn = by_type!(prepare_convert, is_nano, is_utc);
            Ok(Some(Op::Prepared(Preparer::new(prepare, SetupArgs::at(1)))))
        }
        "DATEADD_WITH_TIMEZONE" => {
            if raw.imms.len() < 8 {
                return Ok(None);
            }
            let is_nano = timestamp_arg(raw, cx, 0, conversions)?.is_timestamp_nano();
            convert_arg(raw, cx, 1, SqlType::INT, Mode::Implicit, conversions)?;
            convert_arg(raw, cx, 2, SqlType::CHAR, Mode::Implicit, conversions)?;
            if !text_arg(raw, cx, 3, SqlType::STRING, conversions)? {
                return Ok(None);
            }
            let is_constant = is_constant(raw, cx, 2)? && is_constant(raw, cx, 3)?;
            let run: KernelFn = by_type!(add_with_zone, is_nano, is_constant);
            Ok(Some(Op::Kernel(Kernel::new(run, true))))
        }
        "TIMESTAMP_FLOOR_OFFSET" | "TIMESTAMP_FLOOR_OFFSET_UTC" => {
            if raw.imms.len() < 8 {
                return Ok(None);
            }
            let is_nano = timestamp_arg(raw, cx, 1, conversions)?.is_timestamp_nano();
            origin_arg(raw, cx, 2, conversions)?;
            for index in [3, 4] {
                if !text_arg(raw, cx, index, SqlType::STRING, conversions)? {
                    return Ok(None);
                }
            }
            let is_utc = raw.name == "TIMESTAMP_FLOOR_OFFSET_UTC";
            let prepare: PrepareFn = by_type!(prepare_floor, is_nano, is_utc);
            Ok(Some(Op::Prepared(Preparer::new(
                prepare,
                SetupArgs::at(0).and(SetupArgs::from(2)),
            ))))
        }
        _ => Ok(None),
    }
}
