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

//! The parts of an instant, as the getters of Java's timestamp drivers compute
//! them, and EXTRACT, which names one of them.
//!
//! The part of NULL is the INT NULL, except for the seconds of the epoch, a
//! LONG, and the tests for a leap year or a month's end, which are false.

use std::simd::cmp::{SimdPartialEq, SimdPartialOrd};
use std::simd::num::{SimdInt, SimdUint};
use std::simd::{Select, SimdElement};

use crate::allocator::AcVec;
use crate::kernel::error::KernelResult;
use crate::kernel::expr::ops::division::{div_small, Divisor, IntDivisor};
use crate::kernel::expr::ops::kernels::{boolean, map1, splat, Lane, V};
use crate::kernel::expr::ops::time::calendar::{
    batch_span, is_leap_year, quotient, split, Civil, Micros, Nanos, Unit, INT_NULL, LONG_NULL,
};
use crate::kernel::expr::ops::time::{constant_text, timestamp_arg};
use crate::kernel::expr::ops::Family;
use crate::kernel::expr::program::{Context, RawInstr};
use crate::kernel::expr::registry::{Args, Conversion, Cx, Kernel, Op};
use crate::kernel::expr::vector::Vector;

pub(in crate::kernel::expr::ops) const FAMILY: Family = Family::new(resolve);

/// A part of an instant, of the type of its operation's result.
trait Part: 'static {
    type Result: Lane;
    /// The part of NULL.
    const NULL: Self::Result;
    /// The parts of instants, none of them NULL.
    fn of<U: Unit>(instant: V<i64>) -> V<Self::Result>;
    /// Monotonically non-decreasing containing bucket key for a non-NULL instant:
    /// whenever `bucket_key(lo) == bucket_key(hi)` for `lo <= hi`, every instant
    /// `t` in `lo..=hi` produces the same part value as `lo`.
    fn bucket_key<U: Unit>(instant: i64) -> i64;
}

/// Declares a [`Part`] that is an INT.
macro_rules! int_part {
    ($(#[$doc:meta])* $name:ident, $u:ident, |$instant:ident| $body:expr; key |$k:ident| $key:expr) => {
        $(#[$doc])*
        struct $name;

        impl Part for $name {
            type Result = i32;
            const NULL: i32 = INT_NULL;

            #[inline(always)]
            fn of<$u: Unit>($instant: V<i64>) -> V<i32> {
                $body
            }

            #[inline(always)]
            fn bucket_key<$u: Unit>($k: i64) -> i64 {
                $key
            }
        }
    };
}

/// Year number of a single non-NULL instant.
#[inline(never)]
fn scalar_year<U: Unit>(instant: i64) -> i64 {
    civil::<U>(splat(instant)).year.as_array()[0] as i64
}

/// Monotone year-month key (`year * 12 + month`) of a single non-NULL instant.
#[inline(never)]
fn scalar_year_month<U: Unit>(instant: i64) -> i64 {
    let c = civil::<U>(splat(instant));
    c.year.as_array()[0] as i64 * 12 + c.month.as_array()[0] as i64
}

/// Monotone year-quarter key (`year * 4 + (month - 1) / 3`) of a single non-NULL instant.
#[inline(never)]
fn scalar_year_quarter<U: Unit>(instant: i64) -> i64 {
    let c = civil::<U>(splat(instant));
    c.year.as_array()[0] as i64 * 4 + ((c.month.as_array()[0] - 1) / 3) as i64
}

/// The date of each instant.
#[inline(always)]
fn civil<U: Unit>(instant: V<i64>) -> Civil {
    Civil::of(split::<U>(instant).0)
}

/// The whole units of `width` instants in the time of the day, of which a day
/// has less than 2^31.
#[inline(always)]
fn units_of_day<U: Unit>(instant: V<i64>, width: i64) -> V<i32> {
    quotient(split::<U>(instant).1.cast::<u64>(), width as u64)
}

/// The instants since the last whole second.
#[inline(always)]
fn fraction<U: Unit>(instant: V<i64>) -> V<u32> {
    let (_, time) = split::<U>(instant);
    let seconds = quotient(time.cast::<u64>(), U::SECOND as u64);
    (time - seconds.cast::<i64>() * splat(U::SECOND)).cast::<u32>()
}

/// The remainder by 60 of a number of minutes or seconds of a day.
#[inline(always)]
fn of_60(number: V<i32>) -> V<i32> {
    number - div_small(number, 60) * splat(60)
}

/// The day of the week, from 0, of the days since 1970, where the day
/// `first` before 1970 has the number 0.
#[inline(always)]
fn day_of_week(day: V<i32>, first: i32) -> V<i32> {
    // a multiple of 7 that makes the number of every day positive
    const WEEKS: i32 = 7 * 100_000_000;
    let day = (day + splat(WEEKS + first)).cast::<u32>();
    const { IntDivisor::of(7) }.remainder(day).cast::<i32>()
}

/// The day of the week from Monday, 1, to Sunday, 7.
#[inline(always)]
fn iso_day_of_week(day: V<i32>) -> V<i32> {
    day_of_week(day, 3) + splat(1)
}

/// The day of the week from Sunday, 0, to Saturday, 6.
#[inline(always)]
pub fn day_of_week_from_sunday(day: V<i32>) -> V<i32> {
    day_of_week(day, 4)
}

/// `Micros.getDayOfTheWeekOfEndOfYear`, which for a year before the year 0
/// is no day of the week, but decides the weeks of the year in Java.
#[inline(always)]
fn last_day_of_week(year: V<i32>) -> V<i32> {
    // Java takes the magnitudes of the quotients by 4, 100 and 400
    let magnitude = year.abs();
    let century = div_small(magnitude, 100);
    let days = year + (magnitude >> splat(2)) - century + (century >> splat(2));
    days - div_small(days, 7) * splat(7)
}

/// `CommonUtils.getWeeks`: the ISO weeks of a year.
#[inline(always)]
fn weeks_of_year(year: V<i32>) -> V<i32> {
    let is_long = last_day_of_week(year).simd_eq(splat(4))
        | last_day_of_week(year - splat(1)).simd_eq(splat(3));
    is_long.select(splat(53), splat(52))
}

/// The ISO weeks of dates and the years of those weeks: `getWeek` and
/// `getIsoYear`.
#[inline(always)]
pub fn iso_week(day: V<i32>, civil: &Civil) -> (V<i32>, V<i32>) {
    let (zero, one) = (splat(0), splat(1));
    // 0 in the last week of the year before
    let days = splat(10) + civil.day_of_year - iso_day_of_week(day);
    let week = div_small(days, 7);
    let is_before = week.simd_lt(one);
    let is_next = week.simd_gt(weeks_of_year(civil.year));
    let last = weeks_of_year(civil.year - one);
    (
        civil.year - is_before.select(one, zero) + is_next.select(one, zero),
        is_before.select(last, is_next.select(one, week)),
    )
}

int_part!(Year, U, |instant| civil::<U>(instant).year; key |t| scalar_year::<U>(t));
int_part!(Month, U, |instant| civil::<U>(instant).month; key |t| scalar_year_month::<U>(t));
int_part!(Day, U, |instant| civil::<U>(instant).day; key |t| t.div_euclid(U::DAY));
int_part!(DayOfYear, U, |instant| civil::<U>(instant).day_of_year; key |t| t.div_euclid(U::DAY));
int_part!(DaysInMonth, U, |instant| civil::<U>(instant)
    .days_in_month(); key |t| scalar_year_month::<U>(t));
int_part!(Hour, U, |instant| units_of_day::<U>(instant, U::HOUR); key |t| t.div_euclid(U::HOUR));
int_part!(Minute, U, |instant| of_60(units_of_day::<U>(
    instant,
    U::MINUTE
)); key |t| t.div_euclid(U::MINUTE));
int_part!(Second, U, |instant| of_60(units_of_day::<U>(
    instant,
    U::SECOND
)); key |t| t.div_euclid(U::SECOND));
int_part!(MilliOfSecond, U, |instant| {
    const { IntDivisor::of(U::MILLI as u32) }
        .quotient(fraction::<U>(instant))
        .cast()
}; key |t| t.div_euclid(U::MILLI));
int_part!(MicroOfSecond, U, |instant| {
    const { IntDivisor::of(U::MICRO as u32) }
        .quotient(fraction::<U>(instant))
        .cast()
}; key |t| t.div_euclid(U::MICRO));
int_part!(NanoOfSecond, U, |instant| fraction::<U>(instant)
    .cast::<i32>()
    * splat((Nanos::MICRO / U::MICRO) as i32); key |t| t);
int_part!(MicroOfMilli, U, |instant| {
    let micros = const { IntDivisor::of(U::MICRO as u32) }.quotient(fraction::<U>(instant));
    const { IntDivisor::of(1000) }.remainder(micros).cast()
}; key |t| t.div_euclid(U::MICRO));
int_part!(NanoOfMicro, U, |instant| {
    const { IntDivisor::of(U::MICRO as u32) }
        .remainder(fraction::<U>(instant))
        .cast()
}; key |t| t);
int_part!(IsoDayOfWeek, U, |instant| iso_day_of_week(
    split::<U>(instant).0
); key |t| t.div_euclid(U::DAY));
int_part!(DayOfWeekSundayFirst, U, |instant| day_of_week_from_sunday(
    split::<U>(instant).0
) + splat(1); key |t| t.div_euclid(U::DAY));
int_part!(DayOfWeek, U, |instant| day_of_week_from_sunday(
    split::<U>(instant).0
); key |t| t.div_euclid(U::DAY));
int_part!(Quarter, U, |instant| {
    div_small(civil::<U>(instant).month + splat(2), 3)
}; key |t| scalar_year_quarter::<U>(t));
int_part!(
    /// `getDecade`, which rounds towards the year 0.
    Decade,
    U,
    |instant| div_small(civil::<U>(instant).year, 10);
    key |t| Self::of::<U>(splat(t)).as_array()[0] as i64
);
int_part!(
    /// `getCentury`, whose centuries before the year 1 are one less than its
    /// years say, but in microseconds alone: no instant of nanoseconds is as
    /// early.
    Century,
    U,
    |instant| {
        let year = civil::<U>(instant).year;
        let century = div_small(year, 100);
        let is_past = year.simd_gt(century * splat(100));
        let century = century + is_past.select(splat(1), splat(0));
        century - year.simd_lt(splat(1)).select(splat(1), splat(0))
    };
    key |t| Self::of::<U>(splat(t)).as_array()[0] as i64
);
int_part!(
    /// `getMillennium`, whose divisions round towards the year 0.
    Millennium,
    U,
    |instant| {
        let year = civil::<U>(instant).year;
        let first = div_small(year + splat(999), 1000) * splat(1000) - splat(999);
        div_small(first, 1000) + splat(1)
    };
    key |t| Self::of::<U>(splat(t)).as_array()[0] as i64
);
int_part!(Week, U, |instant| {
    let (day, _) = split::<U>(instant);
    iso_week(day, &Civil::of(day)).1
}; key |t| {
    // Post-1970 ISO weeks align to Monday..Sunday (`>= 0`); pre-1970 uses day (`< 0`) so
    // non-standard Java pre-year-0 `last_day_of_week` stays exact and ranges never collide.
    let day = t.div_euclid(U::DAY);
    if t >= 0 { (day + 3).div_euclid(7) } else { day }
});
int_part!(IsoYear, U, |instant| {
    let (day, _) = split::<U>(instant);
    iso_week(day, &Civil::of(day)).0
}; key |t| {
    if t >= 0 {
        Self::of::<U>(splat(t)).as_array()[0] as i64
    } else {
        t.div_euclid(U::DAY)
    }
});

/// `toSeconds`: the seconds since 1970, rounded towards it.
struct Epoch;

impl Part for Epoch {
    type Result = i64;
    const NULL: i64 = LONG_NULL;

    #[inline(always)]
    fn of<U: Unit>(instant: V<i64>) -> V<i64> {
        const { Divisor::of(U::SECOND) }.div(instant)
    }

    #[inline(always)]
    fn bucket_key<U: Unit>(instant: i64) -> i64 {
        instant / U::SECOND
    }
}

/// Declares a [`Part`] that is a BOOLEAN, false for NULL.
macro_rules! boolean_part {
    ($name:ident, $u:ident, |$instant:ident| $body:expr; key |$k:ident| $key:expr) => {
        struct $name;

        impl Part for $name {
            type Result = u8;
            const NULL: u8 = 0;

            #[inline(always)]
            fn of<$u: Unit>($instant: V<i64>) -> V<u8> {
                boolean($body)
            }

            #[inline(always)]
            fn bucket_key<$u: Unit>($k: i64) -> i64 {
                $key
            }
        }
    };
}

boolean_part!(IsLeapYear, U, |instant| is_leap_year(
    civil::<U>(instant).year
); key |t| scalar_year::<U>(t));
boolean_part!(IsEndOfMonth, U, |instant| {
    let civil = civil::<U>(instant);
    civil.day.simd_eq(civil.days_in_month())
}; key |t| t.div_euclid(U::DAY));

fn run<U: Unit, P: Part>(cx: &mut Cx, args: &Args, out: &mut Vector) -> KernelResult<()> {
    // EXTRACT reads the name of the part first
    let input = args.get(args.len().saturating_sub(1))?;
    if let Some((min, _)) = batch_span(cx, input, |lo, hi| {
        P::bucket_key::<U>(lo) == P::bucket_key::<U>(hi)
    })? {
        return out.set_scalar(P::of::<U>(splat(min)).as_array()[0]);
    }
    map1(
        cx,
        input,
        out,
        #[inline(always)]
        |instant: V<i64>| {
            let is_null = instant.simd_eq(splat(LONG_NULL));
            is_null
                .cast::<<P::Result as SimdElement>::Mask>()
                .select(splat(P::NULL), P::of::<U>(instant))
        },
    )
}

/// The kernel of the part `P`, over instants of nanoseconds or of microseconds.
fn kernel<P: Part>(is_nano: bool) -> Kernel {
    let run = if is_nano {
        run::<Nanos, P>
    } else {
        run::<Micros, P>
    };
    Kernel::new(run, false)
}

/// The kernel of the part EXTRACT names `part`, in any letter case.
fn extract(part: &str, is_nano: bool) -> Option<Kernel> {
    let of = |name: &str| part.eq_ignore_ascii_case(name);
    macro_rules! parts {
        ($($name:literal => $part:ty,)*) => {
            $(if of($name) {
                return Some(kernel::<$part>(is_nano));
            })*
        };
    }
    parts! {
        "century" => Century,
        "day" => Day,
        "decade" => Decade,
        "dow" => DayOfWeek,
        "doy" => DayOfYear,
        "epoch" => Epoch,
        "hour" => Hour,
        "isodow" => IsoDayOfWeek,
        "isoyear" => IsoYear,
        "microseconds" => MicroOfSecond,
        "millennium" => Millennium,
        "milliseconds" => MilliOfSecond,
        "minute" => Minute,
        "month" => Month,
        "nanoseconds" => NanoOfSecond,
        "quarter" => Quarter,
        "second" => Second,
        "week" => Week,
        "year" => Year,
    }
    None
}

fn resolve(
    raw: &RawInstr,
    cx: &Context,
    conversions: &mut AcVec<Option<Conversion>>,
) -> KernelResult<Option<Op>> {
    macro_rules! part {
        ($part:ty) => {
            kernel::<$part> as fn(bool) -> Kernel
        };
    }
    let kernel = match raw.name {
        "DAY" => part!(Day),
        "DAYS_IN_MONTH" => part!(DaysInMonth),
        "DAY_OF_WEEK" => part!(IsoDayOfWeek),
        "DAY_OF_WEEK_SUNDAY_FIRST" => part!(DayOfWeekSundayFirst),
        "HOUR" => part!(Hour),
        "IS_END_OF_MONTH" => part!(IsEndOfMonth),
        "IS_LEAP_YEAR" => part!(IsLeapYear),
        "MICROS" => part!(MicroOfMilli),
        "MILLIS" => part!(MilliOfSecond),
        "MINUTE" => part!(Minute),
        "MONTH" => part!(Month),
        "NANOS" => part!(NanoOfMicro),
        "SECOND" => part!(Second),
        "WEEK_OF_YEAR" => part!(Week),
        "YEAR" => part!(Year),
        "EXTRACT" => {
            let Some(part) = constant_text(raw, cx, 0)? else {
                return Ok(None);
            };
            let ty = timestamp_arg(raw, cx, 1, conversions)?;
            return Ok(extract(&part, ty.is_timestamp_nano()).map(Op::Kernel));
        }
        _ => return Ok(None),
    };
    let ty = timestamp_arg(raw, cx, 0, conversions)?;
    Ok(Some(Op::Kernel(kernel(ty.is_timestamp_nano()))))
}
