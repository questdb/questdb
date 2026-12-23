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

//! Arithmetic on instants: ADD_TIMESTAMP_LONG, SUB_TIMESTAMP_LONG, DATEADD
//! and DATEDIFF, over `addPeriod` and `getPeriodBetween` of
//! `Micros` and `Nanos`.
//!
//! A sum beyond the instants wraps, as Java's does. A unit that is a constant
//! picks the kernel; one that changes from row to row computes each unit a
//! vector of rows holds for all of the vector, and selects.

use std::simd::cmp::{SimdPartialEq, SimdPartialOrd};
use std::simd::num::SimdInt;
use std::simd::Select;

use crate::allocator::AcVec;
use crate::kernel::error::KernelResult;
use crate::kernel::expr::errors::{ErrorKind, RowError};
use crate::kernel::expr::ops::division::{Divisor, IntDivisor};
use crate::kernel::expr::ops::kernels::{kernel2, map2, splat, Operand, ALL_LANES, V};
use crate::kernel::expr::ops::time::calendar::{
    bounded_year_start, day_start, days_before_month, days_in_month, is_leap_year, split,
    year_start, Civil, Lanes, Micros, Nanos, Unit, INT_NULL, LONG_NULL,
};
use crate::kernel::expr::ops::time::rows::map_rows;
use crate::kernel::expr::ops::time::{constant_text, imm, is_constant, timestamp_arg};
use crate::kernel::expr::ops::{convert_arg, Family};
use crate::kernel::expr::program::{Context, RawInstr};
use crate::kernel::expr::registry::{Args, Conversion, Cx, Kernel, KernelFn, Mode, Op};
use crate::kernel::expr::types::{null_bytes, SqlType};
use crate::kernel::expr::vector::Vector;

pub(in crate::kernel::expr::ops) const FAMILY: Family = Family::new(resolve);

/// The lanes where either instant or duration is NULL.
#[inline(always)]
fn nulls(a: V<i64>, b: V<i64>) -> Lanes {
    a.simd_eq(splat(LONG_NULL)) | b.simd_eq(splat(LONG_NULL))
}

kernel2!(ADD_TIMESTAMP_LONG: i64, i64 => i64, |a, b| nulls(a, b).select(splat(LONG_NULL), a + b));
kernel2!(SUB_TIMESTAMP_LONG: i64, i64 => i64, |a, b| nulls(a, b).select(splat(LONG_NULL), a - b));

/// `addMonths` of each lane.
#[inline(always)]
fn add_months<U: Unit>(instant: V<i64>, months: V<i32>) -> V<i64> {
    let (day, time) = split::<U>(instant);
    let civil = Civil::of(day);
    // months from January of the year, which Java adds in 32 bits
    let sum = civil.month - splat(1) + months;
    let years = const { IntDivisor::of(12) }.div(sum);
    let month = sum - years * splat(12);
    // rounds down: -1 is December of the year before
    let is_before = month.simd_lt(splat(0));
    let year = civil.year + years - is_before.select(splat(1), splat(0));
    let month = month + is_before.select(splat(13), splat(1));
    let is_leap = is_leap_year(year);
    let last = days_in_month(month, is_leap);
    let day = civil.day.simd_gt(last).select(last, civil.day);
    let day_of_year = days_before_month(month, is_leap) + day - splat(1);
    year_start::<U>(year, is_leap) + day_start::<U>(day_of_year) + time
}

/// `addYears` of each lane.
#[inline(always)]
fn add_years<U: Unit>(instant: V<i64>, years: V<i32>) -> V<i64> {
    let (day, time) = split::<U>(instant);
    let civil = Civil::of(day);
    let year = civil.year + years;
    let is_leap = is_leap_year(year);
    let last = days_in_month(civil.month, is_leap);
    let day = civil.day.simd_gt(last).select(last, civil.day);
    let day_of_year = days_before_month(civil.month, is_leap) + day - splat(1);
    // unlike `addMonths`, Java starts from the bounded year here
    let sum = bounded_year_start::<U>(year, is_leap) + day_start::<U>(day_of_year) + time;
    years.simd_eq(splat(0)).cast::<i64>().select(instant, sum)
}

/// The instants of a unit of fixed length, 0 for any other character. `U` is
/// another spelling of the microsecond, and `H` of the hour.
const fn width<U: Unit>(unit: u8) -> i64 {
    match unit {
        // an instant of microseconds holds no nanoseconds
        b'n' if U::MICRO == Nanos::MICRO => 1,
        b'u' | b'U' => U::MICRO,
        b'T' => U::MILLI,
        b's' => U::SECOND,
        b'm' => U::MINUTE,
        b'h' | b'H' => U::HOUR,
        b'd' => U::DAY,
        b'w' => U::WEEK,
        _ => 0,
    }
}

/// `getAddMethod(unit)` of each lane, neither of whose operands is NULL. NULL
/// for a character that is no unit.
#[inline(always)]
pub fn add<U: Unit>(unit: u8, instant: V<i64>, count: V<i32>) -> V<i64> {
    match unit {
        b'M' => add_months::<U>(instant, count),
        b'y' => add_years::<U>(instant, count),
        b'n' if U::MICRO == 1 => instant + const { IntDivisor::of(1000) }.div(count).cast::<i64>(),
        _ => {
            let width = width::<U>(unit);
            if width == 0 {
                splat(LONG_NULL)
            } else {
                instant + count.cast::<i64>() * splat(width)
            }
        }
    }
}

/// Whether `getAddMethod` knows `unit`.
pub fn is_add_unit(unit: u8) -> bool {
    matches!(
        unit,
        b'n' | b'u' | b'U' | b'T' | b's' | b'm' | b'h' | b'H' | b'd' | b'w' | b'M' | b'y'
    )
}

/// The months between the instants of each lane, as `getMonthsBetween` counts
/// them.
#[inline(always)]
fn months_between<U: Unit>(a: V<i64>, b: V<i64>) -> V<i32> {
    let is_reversed = b.simd_lt(a);
    let (from, to) = (is_reversed.select(b, a), is_reversed.select(a, b));
    #[inline(always)]
    fn month_and_rest<U: Unit>(instant: V<i64>) -> (V<i32>, V<i64>) {
        let civil = Civil::of(split::<U>(instant).0);
        let before = days_before_month(civil.month, civil.is_leap);
        let start = bounded_year_start::<U>(civil.year, civil.is_leap) + day_start::<U>(before);
        (civil.year * splat(12) + civil.month, instant - start)
    }
    let (from_month, from_rest) = month_and_rest::<U>(from);
    let (to_month, to_rest) = month_and_rest::<U>(to);
    let is_partial = from_rest.simd_gt(to_rest).cast::<i32>();
    to_month - from_month - is_partial.select(splat(1), splat(0))
}

/// `getPeriodBetween(unit)` of each lane, neither of whose instants is NULL.
/// NULL for a character that is no unit.
#[inline(always)]
fn between<U: Unit>(unit: u8, a: V<i64>, b: V<i64>) -> V<i64> {
    // Math.abs: the smallest LONG is its own absolute value
    let distance = (a - b).abs();
    match unit {
        b'M' => months_between::<U>(a, b).cast(),
        b'y' => const { IntDivisor::of(12) }
            .div(months_between::<U>(a, b))
            .cast(),
        b'n' => distance * splat(Nanos::MICRO / U::MICRO),
        b'u' => const { Divisor::of(U::MICRO) }.div(distance),
        b'T' => const { Divisor::of(U::MILLI) }.div(distance),
        b's' => const { Divisor::of(U::SECOND) }.div(distance),
        b'm' => const { Divisor::of(U::MINUTE) }.div(distance),
        b'h' => const { Divisor::of(U::HOUR) }.div(distance),
        b'd' => const { Divisor::of(U::DAY) }.div(distance),
        b'w' => const { Divisor::of(U::WEEK) }.div(distance),
        _ => splat(LONG_NULL),
    }
}

/// Calls `$run` with the unit `$unit`, one of its characters, as a constant.
macro_rules! with_unit {
    ($unit:expr, $run:ident::<$u:ty>, [$($char:literal)*]) => {
        match $unit {
            $($char => Some($run::<$u, $char> as KernelFn),)*
            _ => None,
        }
    };
}

/// DATEADD of a constant unit, the first argument.
fn add_unit<U: Unit, const UNIT: u8>(
    cx: &mut Cx,
    args: &Args,
    out: &mut Vector,
) -> KernelResult<()> {
    map2(
        cx,
        args.get(1)?,
        args.get(2)?,
        out,
        #[inline(always)]
        |count: V<i32>, instant: V<i64>| {
            let is_null =
                count.simd_eq(splat(INT_NULL)).cast::<i64>() | instant.simd_eq(splat(LONG_NULL));
            is_null.select(splat(LONG_NULL), add::<U>(UNIT, instant, count))
        },
    )
}

/// DATEDIFF of a constant unit, the first argument, between two instants of
/// one precision.
fn between_unit<U: Unit, const UNIT: u8>(
    cx: &mut Cx,
    args: &Args,
    out: &mut Vector,
) -> KernelResult<()> {
    map2(
        cx,
        args.get(1)?,
        args.get(2)?,
        out,
        #[inline(always)]
        |a: V<i64>, b: V<i64>| nulls(a, b).select(splat(LONG_NULL), between::<U>(UNIT, a, b)),
    )
}

/// `f` of the unit of each enabled lane, for all lanes at once per unit.
#[inline(always)]
pub fn by_unit(units: V<u16>, enabled: u64, f: impl Fn(u8) -> V<i64>) -> V<i64> {
    let mut out = splat(LONG_NULL);
    let mut open = enabled & ALL_LANES;
    while open != 0 {
        let unit = units.as_array()[open.trailing_zeros() as usize % units.len()];
        let lanes = units.simd_eq(splat(unit));
        // a character that is no ASCII is no unit
        let values = f(u8::try_from(unit).unwrap_or(0));
        out = lanes.cast::<i64>().select(values, out);
        open &= !lanes.to_bitmask();
    }
    out
}

/// DATEADD of a unit that changes from row to row. A row whose count is NULL
/// fails; the constant unit's kernel returns NULL there.
fn add_any<U: Unit>(cx: &mut Cx, args: &Args, out: &mut Vector) -> KernelResult<()> {
    let (units, counts, instants) = (args.get(0)?, args.get(1)?, args.get(2)?);
    let is_shared = units.is_scalar() && counts.is_scalar() && instants.is_scalar();
    let units = Operand::<u16>::of_rows(units, cx.rows)?;
    let counts = Operand::<i32>::of_rows(counts, cx.rows)?;
    let instants = Operand::<i64>::of_rows(instants, cx.rows)?;
    let error = RowError::new(ErrorKind::NullStride, [imm(cx.imms, 3)?]);
    map_rows(
        cx,
        is_shared,
        out,
        #[inline(always)]
        |rows, enable| {
            let units = units.gather(rows, enable);
            let count = counts.gather(rows, enable);
            let instant = instants.gather(rows, enable);
            let sum = by_unit(
                units,
                enable.to_bitmask(),
                #[inline(always)]
                |unit| add::<U>(unit, instant, count),
            );
            let is_null = instant.simd_eq(splat(LONG_NULL));
            let ok = !count.simd_eq(splat(INT_NULL));
            (is_null.select(splat(LONG_NULL), sum), ok.to_bitmask())
        },
        |_, _| Ok(error),
    )
}

/// DATEDIFF between two instants one of which may be of microseconds, `A` the
/// first and `B` the second, where nanoseconds are compared, or whose unit
/// changes from row to row.
///
/// Java converts the instants to nanoseconds before it looks for NULL when
/// the unit is a constant, and after otherwise, which decides whether an
/// instant beyond the range of nanoseconds fails a row whose other one is
/// NULL.
fn between_rows<U: Unit, const A: bool, const B: bool, const IS_CONSTANT: bool>(
    cx: &mut Cx,
    args: &Args,
    out: &mut Vector,
) -> KernelResult<()> {
    const { assert!(!(A | B) || U::MICRO == Nanos::MICRO) };
    let (units, from, to) = (args.get(0)?, args.get(1)?, args.get(2)?);
    let is_shared = units.is_scalar() && from.is_scalar() && to.is_scalar();
    let units = Operand::<u16>::of_rows(units, cx.rows)?;
    let from = Operand::<i64>::of_rows(from, cx.rows)?;
    let to = Operand::<i64>::of_rows(to, cx.rows)?;
    map_rows(
        cx,
        is_shared,
        out,
        #[inline(always)]
        |rows, enable| {
            let units = units.gather(rows, enable);
            let (a, b) = (from.gather(rows, enable), to.gather(rows, enable));
            let is_null = nulls(a, b);
            let (a, is_a) = to_nanos::<A>(a);
            let (b, is_b) = to_nanos::<B>(b);
            let between = by_unit(
                units,
                enable.to_bitmask(),
                #[inline(always)]
                |unit| between::<U>(unit, a, b),
            );
            let is_unread = is_null & Lanes::splat(!IS_CONSTANT);
            let ok = is_unread | (is_a & is_b);
            (is_null.select(splat(LONG_NULL), between), ok.to_bitmask())
        },
        |rows, enable| {
            let a = from.gather(rows, enable);
            let value = if to_nanos::<A>(a).1.test(0) {
                to.gather(rows, enable)
            } else {
                a
            };
            Ok(RowError::new(
                ErrorKind::InconvertibleLong,
                [
                    value.as_array()[0],
                    SqlType::TIMESTAMP_MICRO.code() as i64,
                    SqlType::TIMESTAMP_NANO.code() as i64,
                ],
            ))
        },
    )
}

/// `CommonUtils.microsToNanos` of each lane, when `IS_MICRO`, and the lanes
/// whose nanoseconds are instants or NULL.
#[inline(always)]
fn to_nanos<const IS_MICRO: bool>(value: V<i64>) -> (V<i64>, Lanes) {
    if !IS_MICRO {
        return (value, Lanes::splat(true));
    }
    let is_null = value.simd_eq(splat(LONG_NULL));
    let fits = value.simd_ge(splat(i64::MIN / Nanos::MICRO))
        & value.simd_le(splat(i64::MAX / Nanos::MICRO));
    (
        is_null.select(value, value * splat(Nanos::MICRO)),
        is_null | fits,
    )
}

/// The kernel of [`between_rows`].
fn between_kernel(is_nano: bool, a: bool, b: bool, is_constant: bool) -> KernelFn {
    macro_rules! kernel {
        ($is_constant:literal) => {
            match (is_nano, a, b) {
                (false, _, _) => between_rows::<Micros, false, false, $is_constant>,
                (true, false, false) => between_rows::<Nanos, false, false, $is_constant>,
                (true, true, false) => between_rows::<Nanos, true, false, $is_constant>,
                (true, false, true) => between_rows::<Nanos, false, true, $is_constant>,
                (true, true, true) => between_rows::<Nanos, true, true, $is_constant>,
            }
        };
    }
    if is_constant {
        kernel!(true)
    } else {
        kernel!(false)
    }
}

/// The kernel of DATEDIFF of a constant unit between two instants of one
/// precision, or `None` for a character that is no unit.
fn between_unit_kernel(unit: u8, is_nano: bool) -> Option<KernelFn> {
    macro_rules! kernel {
        ($u:ty) => {
            with_unit!(unit, between_unit::<$u>, [
                b'n' b'u' b'T' b's' b'm' b'h' b'd' b'w' b'M' b'y'
            ])
        };
    }
    if is_nano {
        kernel!(Nanos)
    } else {
        kernel!(Micros)
    }
}

/// The kernel of DATEADD of a constant unit, or `None` for a character that is
/// no unit.
fn add_unit_kernel(unit: u8, is_nano: bool) -> Option<KernelFn> {
    macro_rules! kernel {
        ($u:ty) => {
            with_unit!(unit, add_unit::<$u>, [
                b'n' b'u' b'U' b'T' b's' b'm' b'h' b'H' b'd' b'w' b'M' b'y'
            ])
        };
    }
    if is_nano {
        kernel!(Nanos)
    } else {
        kernel!(Micros)
    }
}

/// The character of the constant argument 0.
fn constant_unit(raw: &RawInstr, cx: &Context) -> KernelResult<u8> {
    let text = constant_text(raw, cx, 0)?.unwrap_or_default();
    Ok(match text.as_bytes() {
        [unit] => *unit,
        _ => 0,
    })
}

fn resolve(
    raw: &RawInstr,
    cx: &Context,
    conversions: &mut AcVec<Option<Conversion>>,
) -> KernelResult<Option<Op>> {
    match raw.name {
        "ADD_TIMESTAMP_LONG" | "SUB_TIMESTAMP_LONG" => {
            timestamp_arg(raw, cx, 0, conversions)?;
            convert_arg(raw, cx, 1, SqlType::LONG, Mode::Implicit, conversions)?;
            Ok(Some(Op::Kernel(if raw.name == "ADD_TIMESTAMP_LONG" {
                ADD_TIMESTAMP_LONG
            } else {
                SUB_TIMESTAMP_LONG
            })))
        }
        "DATEADD" => {
            convert_arg(raw, cx, 0, SqlType::CHAR, Mode::Implicit, conversions)?;
            convert_arg(raw, cx, 1, SqlType::INT, Mode::Implicit, conversions)?;
            let is_nano = timestamp_arg(raw, cx, 2, conversions)?.is_timestamp_nano();
            if is_constant(raw, cx, 0)? {
                let run = add_unit_kernel(constant_unit(raw, cx)?, is_nano);
                return Ok(run.map(|run| Op::Kernel(Kernel::new("DATEADD", run, false))));
            }
            if raw.imms.len() < 4 {
                // no position for the error of a NULL stride
                return Ok(None);
            }
            let run = if is_nano {
                add_any::<Nanos>
            } else {
                add_any::<Micros>
            };
            Ok(Some(Op::Kernel(Kernel::new("DATEADD", run, true))))
        }
        "DATEDIFF" => {
            let is_constant = is_constant(raw, cx, 0)?;
            let unit = if is_constant {
                constant_unit(raw, cx)?
            } else {
                0
            };
            if is_constant && between_unit_kernel(unit, false).is_none() {
                // Java reads no instant for a character that is no unit
                return Ok(null_bytes(raw.ty).map(|value| Op::Fixed { value }));
            }
            let sources = [cx.arg_type(raw, 1)?, cx.arg_type(raw, 2)?];
            convert_arg(raw, cx, 0, SqlType::CHAR, Mode::Implicit, conversions)?;
            let a = timestamp_arg(raw, cx, 1, conversions)?;
            let b = timestamp_arg(raw, cx, 2, conversions)?;
            let is_nano = a.higher_precision(b).is_timestamp_nano();
            // Java takes a number for an instant of whatever precision
            let is_micro = sources.map(|ty| is_nano && ty.timestamp_type().is_timestamp_micro());
            let can_fail = is_micro[0] || is_micro[1];
            let run = match between_unit_kernel(unit, is_nano) {
                Some(run) if !can_fail => run,
                _ => between_kernel(is_nano, is_micro[0], is_micro[1], is_constant),
            };
            Ok(Some(Op::Kernel(Kernel::new("DATEDIFF", run, can_fail))))
        }
        _ => Ok(None),
    }
}
