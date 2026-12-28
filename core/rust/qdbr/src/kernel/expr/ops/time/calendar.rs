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

//! The proleptic Gregorian calendar over instants counted from 1970: what
//! Java computes in `Micros`, `Nanos` and `CommonUtils`, as vector code
//! without branches.
//!
//! [`split`] divides instants into the day they fall on and the time of that
//! day, [`Civil`] gives the date of a day number, and [`day_of`] the day
//! number of a date. The dates come from the algorithm of C. Neri and
//! L. Schneider, "Euclidean affine functions and their application to
//! calendar algorithms", which needs a few 32-bit multiplications.
//!
//! No instruction set divides vectors of integers. A division by a constant
//! of a number below 2^51 multiplies by the reciprocal in floating point,
//! which is exact, see [`quotient`]; one of any 64-bit number by a divisor
//! that a query chooses multiplies by a prepared fixed-point reciprocal, see
//! [`Divisor`](crate::kernel::expr::ops::division::Divisor), and so does one of
//! a 32-bit number by a constant, see [`IntDivisor`].
//!
//! Every function holds for every 64-bit instant, those before 1970
//! included: divisions round down. The smallest LONG is NULL, which the
//! callers handle; here it is an instant as any other.

use std::simd::cmp::{SimdOrd, SimdPartialEq, SimdPartialOrd};
use std::simd::num::{SimdFloat, SimdInt, SimdUint};
use std::simd::{Mask, Select};

use crate::kernel::error::KernelResult;
use crate::kernel::expr::ops::division::{div_small, IntDivisor};
use crate::kernel::expr::ops::kernels::{dense_values, splat, LANES, V};
use crate::kernel::expr::registry::Cx;
use crate::kernel::expr::types::{nulls, SqlType};
use crate::kernel::expr::vector::{Sel, Vector};
use crate::kernel::simd::{dispatch, Simd as Isa, SimdTask, Tier};

pub const LONG_NULL: i64 = nulls::LONG;
pub const INT_NULL: i32 = nulls::INT;

/// The lanes of instants.
pub type Lanes = Mask<i64, LANES>;

/// The precision of a timestamp type, in instants per unit of time.
pub trait Unit: Copy + Send + Sync + 'static {
    const TYPE: SqlType;
    /// The instants of a microsecond.
    const MICRO: i64;
    const MILLI: i64 = 1000 * Self::MICRO;
    const SECOND: i64 = 1000 * Self::MILLI;
    const MINUTE: i64 = 60 * Self::SECOND;
    const HOUR: i64 = 60 * Self::MINUTE;
    const DAY: i64 = 24 * Self::HOUR;
    const WEEK: i64 = 7 * Self::DAY;
    /// The first instant of a week: 1970 began on a Thursday.
    const WEEK_ORIGIN: i64 = -3 * Self::DAY;

    /// The powers of two and the odd factor of a day, whose product it is.
    const DAY_SHIFT: u32 = Self::DAY.trailing_zeros();
    const DAY_ODD: i64 = Self::DAY >> Self::DAY_SHIFT;
    /// The day of the smallest instant, only the end of which is an instant.
    const MIN_DAY: i32 = i64::MIN.div_euclid(Self::DAY) as i32;
    /// The smallest time within [`Self::MIN_DAY`] that is a non-NULL instant.
    const MIN_DAY_TIME: i64 = (i64::MIN + 1).rem_euclid(Self::DAY);
    /// The day of the largest instant.
    const MAX_DAY: i32 = i64::MAX.div_euclid(Self::DAY) as i32;
    /// The largest time within [`Self::MAX_DAY`] that is an instant.
    const MAX_DAY_TIME: i64 = i64::MAX.rem_euclid(Self::DAY);
    /// The year of the smallest instant.
    const MIN_YEAR: i32;
}

/// Microseconds: TIMESTAMP.
#[derive(Copy, Clone)]
pub struct Micros;

/// Nanoseconds: TIMESTAMP_NS.
#[derive(Copy, Clone)]
pub struct Nanos;

impl Unit for Micros {
    const TYPE: SqlType = SqlType::TIMESTAMP_MICRO;
    const MICRO: i64 = 1;
    const MIN_YEAR: i32 = -290_308;
}

impl Unit for Nanos {
    const TYPE: SqlType = SqlType::TIMESTAMP_NANO;
    const MICRO: i64 = 1000;
    const MIN_YEAR: i32 = 1677;
}

/// The largest dividend of [`quotient`] plus one.
const QUOTIENT_LIMIT: u64 = 1 << 51;

// `split` divides numbers of 63 bits less the shift.
const _: () = {
    assert!(1 << (63 - Micros::DAY_SHIFT) <= QUOTIENT_LIMIT);
    assert!(1 << (63 - Nanos::DAY_SHIFT) <= QUOTIENT_LIMIT);
    assert!(Nanos::DAY as u64 <= QUOTIENT_LIMIT);
};

/// `1 / divisor`, rounded up.
const fn reciprocal(divisor: u64) -> f64 {
    (1.0 / divisor as f64).next_up()
}

/// Each lane of `n`, below 2^51, divided by the constant `divisor`; the
/// result fits in 31 bits.
///
/// The reciprocal exceeds the quotient of its division by a relative error of
/// at most 2^-51.4, and the product rounds by 2^-53 more, so that the product
/// of `n = k * divisor + r` is at least `k`, and less than `k + 1` while `n`
/// is below 2^51: the distance of `n / divisor` from `k + 1` is at least
/// `1 / divisor`.
#[inline(always)]
pub fn quotient(n: V<u64>, divisor: u64) -> V<i32> {
    // a number below 2^52 in the mantissa of 2^52, which no instruction set
    // needs a conversion for
    const EXPONENT: u64 = 0x4330_0000_0000_0000;
    let n = V::<f64>::from_bits(n | splat(EXPONENT)) - splat(f64::from_bits(EXPONENT));
    // SAFETY: the callers bound the quotient, which is never NaN.
    unsafe { (n * splat(reciprocal(divisor))).to_int_unchecked::<i32>() }
}

/// The day each instant falls on, counted from 1970, and its time of that
/// day.
#[inline(always)]
pub fn split<U: Unit>(instant: V<i64>) -> (V<i32>, V<i64>) {
    // the complement of a negative number is not negative, and the
    // complement of its quotient rounds the quotient of the number down
    let sign = instant >> splat(63);
    let magnitude = (instant ^ sign).cast::<u64>() >> splat(U::DAY_SHIFT as u64);
    let day = quotient(magnitude, U::DAY_ODD as u64) ^ sign.cast::<i32>();
    (day, instant - day_start::<U>(day))
}

/// The first instant of each day, which wraps for one beyond the range of
/// the instants.
#[inline(always)]
pub fn day_start<U: Unit>(day: V<i32>) -> V<i64> {
    // a product of two 32-bit numbers, for which there are instructions
    (day.cast::<i64>() * splat(U::DAY_ODD)) << splat(U::DAY_SHIFT as i64)
}

/// The dates of days.
#[derive(Copy, Clone)]
pub struct Civil {
    pub year: V<i32>,
    /// From 1.
    pub month: V<i32>,
    /// From 1.
    pub day: V<i32>,
    /// From 1.
    pub day_of_year: V<i32>,
    pub is_leap: Mask<i32, LANES>,
}

/// The days of 400 years.
const ERA_DAYS: i32 = 146_097;
/// The eras that make the number of every day of an instant positive.
const ERAS: i32 = 1000;
/// The years that make the year of every instant positive, a multiple of
/// 400 years.
const YEARS: i32 = 400 * ERAS;
/// The days from March 1 of the year 0 to 1970.
const DAYS_TO_EPOCH: i32 = 719_468;

impl Civil {
    /// The dates of the days `day`, counted from 1970, of instants.
    #[inline(always)]
    pub fn of(day: V<i32>) -> Self {
        // years from March 1, so that the leap day ends its year
        let n = (day + splat(DAYS_TO_EPOCH + ERAS * ERA_DAYS)).cast::<u32>();
        let n1 = splat(4) * n + splat(3);
        let century = const { IntDivisor::of(ERA_DAYS as u32) }.quotient(n1);
        let day_of_century = (n1 - century * splat(146_097)) >> splat(2);
        let n2 = splat(4) * day_of_century + splat(3);
        // n2 / 1461 above the point, whose fraction times 1461 is n2 % 1461
        let p2 = n2.cast::<u64>() * splat(2_939_745);
        let year_of_century = (p2 >> splat(32)).cast::<i32>();
        let fraction = p2 & splat(0xFFFF_FFFF);
        let day_of_year = ((fraction * splat(1_461)) >> splat(34)).cast::<u32>();
        // The paper multiplies by 2141 and splits the sum at 16 bits. Half of
        // that leaves the day to a product of two numbers of 15 bits, for which
        // x86 has a faster instruction, and which divides by 1071.
        let n3 = splat(1_071) * day_of_year + splat(98_850);
        let month = (n3 >> splat(15)).cast::<i32>();
        let day_of_month = (((n3 & splat(0x7FFF)) * splat(61)) >> splat(16)).cast::<i32>();
        let day_of_year = day_of_year.cast::<i32>();
        // January and February end the year that began in March before them.
        // The fraction tells them from the day 306 on without the day, which
        // the year alone does not need.
        let is_next = p2
            .cast::<u32>()
            .simd_ge(splat(306 * 4 * 2_939_745))
            .cast::<i32>();
        let one = splat(1);
        let zero = splat(0);
        let year = (splat(100) * century).cast::<i32>() + year_of_century - splat(YEARS)
            + is_next.select(one, zero);
        let is_century = year_of_century.simd_eq(is_next.select(splat(99), zero));
        let is_leap = is_leap_where(year, is_century);
        Self {
            year,
            month: is_next.select(month - splat(12), month),
            day: day_of_month + one,
            day_of_year: is_next.select(
                day_of_year - splat(305),
                day_of_year + splat(60) + is_leap.select(one, zero),
            ),
            is_leap,
        }
    }

    /// The days of each date's month.
    #[inline(always)]
    pub fn days_in_month(&self) -> V<i32> {
        days_in_month(self.month, self.is_leap)
    }
}

/// `CommonUtils.isLeapYear`, for any 32-bit year.
#[inline(always)]
pub fn is_leap_year(year: V<i32>) -> Mask<i32, LANES> {
    // The product with the inverse of 25 modulo 2^32 is a permutation of the
    // INTs that takes the multiples of 25 to their quotients, and so the other
    // numbers beyond these.
    const INVERSE: i32 = -1_030_792_151;
    const LAST: i32 = i32::MAX / 25;
    let quotient = year * splat(INVERSE);
    let is_multiple = (quotient + splat(LAST))
        .cast::<u32>()
        .simd_le(splat(2 * LAST as u32));
    is_leap_where(year, is_multiple)
}

/// [`is_leap_year`], given which of the multiples of 4 are multiples of 25,
/// and thus of 100.
#[inline(always)]
fn is_leap_where(year: V<i32>, is_century: Mask<i32, LANES>) -> Mask<i32, LANES> {
    // a multiple of 100 is one of 400 when it is one of 16
    (year & is_century.select(splat(15), splat(3))).simd_eq(splat(0))
}

/// `CommonUtils.getDaysPerMonth`: the days of the months 1 to 12.
#[inline(always)]
pub fn days_in_month(month: V<i32>, is_leap: Mask<i32, LANES>) -> V<i32> {
    let february = is_leap.select(splat(29), splat(28));
    // 31 and 30 alternate, but start anew in August
    let others = splat(30) + ((month + (month >> splat(3))) & splat(1));
    month.simd_eq(splat(2)).select(february, others)
}

/// The days of the year before each month, 1 to 12.
#[inline(always)]
pub fn days_before_month(month: V<i32>, is_leap: Mask<i32, LANES>) -> V<i32> {
    let february = is_leap.select(splat(1), splat(2));
    // (367 * month - 362) / 12
    ((splat(489) * month - splat(480)) >> splat(4))
        - month.simd_gt(splat(2)).select(february, splat(0))
}

/// The eras that make every year [`day_of`] takes positive, and less than
/// 2^22 for [`div_small`].
const DAY_OF_ERAS: i32 = 3500;

/// The day number of the date of each lane, whose year is one of an instant or
/// up to a million years from it.
#[inline(always)]
pub fn day_of(year: V<i32>, month: V<i32>, day: V<i32>) -> V<i32> {
    let is_leap = is_leap_year(year);
    // the years before this one, which are positive
    let before = year + splat(400 * DAY_OF_ERAS - 1);
    let century = div_small(before, 100);
    let days = splat(365) * before + (before >> splat(2)) - century + (century >> splat(2));
    // January 1 of the year 1 is the day -719162
    days - splat(719_162 + DAY_OF_ERAS * ERA_DAYS) + days_before_month(month, is_leap) + day
        - splat(1)
}

/// `CommonUtils.yearDays`: the days from 1970 to a year of any 32 bits,
/// whose leap days Java counts in wrapping 32-bit arithmetic.
#[inline(always)]
fn year_days(year: V<i32>, is_leap: Mask<i32, LANES>) -> V<i64> {
    let century = const { IntDivisor::of(100) }.div(year);
    let (one, two, three) = (splat(1), splat(2), splat(3));
    let before = ((year + three) >> two) - century + ((century + three) >> two) - one;
    let after = (year >> two) - century + (century >> two) - is_leap.select(one, splat(0));
    let leap_days = year.simd_lt(splat(0)).select(before, after);
    year.cast::<i64>() * splat(365) + (leap_days - splat(719_527)).cast::<i64>()
}

/// `Micros.yearMicros` and `Nanos.yearNanos`: the first instant of a year of
/// any 32 bits. The smallest LONG stands for the start of the year of the
/// smallest instants, and for that of an earlier year where the product of
/// its days changes sign; that of any other year beyond the instants wraps.
#[inline(always)]
pub fn bounded_year_start<U: Unit>(year: V<i32>, is_leap: Mask<i32, LANES>) -> V<i64> {
    let days = year_days(year, is_leap);
    let start = days * splat(U::DAY);
    let is_below = days.simd_lt(splat(0)) & start.simd_gt(splat(0));
    is_below.select(splat(i64::MIN), start)
}

/// `calendarYearStart`: as [`bounded_year_start`], but the start of the year
/// of the smallest instants wraps too, so that adding to it gives the instants
/// of that year.
#[inline(always)]
pub fn year_start<U: Unit>(year: V<i32>, is_leap: Mask<i32, LANES>) -> V<i64> {
    let is_first = year.simd_eq(splat(U::MIN_YEAR)).cast::<i64>();
    let wrapped = year_days(year, is_leap) * splat(U::DAY);
    is_first.select(wrapped, bounded_year_start::<U>(year, is_leap))
}

/// The instant at `time` (in `0..U::DAY`) of each `day`, or NULL when that
/// lies outside the representable range of instants.
#[inline(always)]
pub fn day_time_or_null<U: Unit>(day: V<i32>, time: i64) -> V<i64> {
    let min_day = if time < U::MIN_DAY_TIME {
        U::MIN_DAY + 1
    } else {
        U::MIN_DAY
    };
    let max_day = if time > U::MAX_DAY_TIME {
        U::MAX_DAY - 1
    } else {
        U::MAX_DAY
    };
    let is_out = (day.simd_lt(splat(min_day)) | day.simd_gt(splat(max_day))).cast::<i64>();
    let instant = day.cast::<i64>() * splat(U::DAY) + splat(time);
    is_out.select(splat(LONG_NULL), instant)
}

/// `CommonUtils.floorWithRemainder`: `value - remainder`, or NULL when that
/// is no instant.
#[inline(always)]
pub fn floor_with_remainder(value: V<i64>, remainder: V<i64>) -> V<i64> {
    value
        .simd_lt(splat(LONG_NULL + 1) + remainder)
        .select(splat(LONG_NULL), value - remainder)
}

/// `CommonUtils.ceilWithStep`: `value + step`, where `step` is not negative,
/// or the largest LONG when that is less.
#[inline(always)]
pub fn ceil_with_step(value: V<i64>, step: V<i64>) -> V<i64> {
    let sum = value + step;
    sum.simd_lt(value).select(splat(i64::MAX), sum)
}

/// `CommonUtils.shiftWithinRange` with a NULL `value` left to the caller:
/// `value + shift`, or NULL below the instants and the largest LONG above.
#[inline(always)]
pub fn shift_within_range(value: V<i64>, shift: V<i64>) -> V<i64> {
    let sum = value + shift;
    let is_beyond = ((value ^ sum) & (shift ^ sum)).simd_lt(splat(0));
    let bound = shift
        .simd_lt(splat(0))
        .select(splat(LONG_NULL), splat(i64::MAX));
    is_beyond.select(bound, sum)
}

/// Scalar [`shift_within_range`], for a non-NULL `value`.
#[inline(always)]
pub fn shift_within_range_scalar(value: i64, shift: i64) -> i64 {
    match value.checked_add(shift) {
        Some(sum) => sum,
        None if shift < 0 => LONG_NULL,
        None => i64::MAX,
    }
}

/// Minimum and maximum of a dense `i64` slice using two unrolled SIMD accumulators.
struct MinMaxAll<'a> {
    values: &'a [i64],
}

impl SimdTask for MinMaxAll<'_> {
    type Output = (i64, i64);

    #[inline(always)]
    fn run<S: Isa>(self, _: S) -> (i64, i64) {
        let values = self.values;
        let first = values[0];
        let mut vmin0 = V::<i64>::splat(first);
        let mut vmax0 = vmin0;
        let mut vmin1 = vmin0;
        let mut vmax1 = vmin0;
        let (pairs, tail_all) = values.as_chunks::<16>();
        for pair in pairs {
            let a = V::<i64>::from_slice(&pair[..LANES]);
            let b = V::<i64>::from_slice(&pair[LANES..]);
            vmin0 = vmin0.simd_min(a);
            vmax0 = vmax0.simd_max(a);
            vmin1 = vmin1.simd_min(b);
            vmax1 = vmax1.simd_max(b);
        }
        let mut vmin = vmin0.simd_min(vmin1);
        let mut vmax = vmax0.simd_max(vmax1);
        let (chunks, rest) = tail_all.as_chunks::<LANES>();
        for chunk in chunks {
            let v = V::<i64>::from_array(*chunk);
            vmin = vmin.simd_min(v);
            vmax = vmax.simd_max(v);
        }
        let mut min = vmin.reduce_min();
        let mut max = vmax.reduce_max();
        for &v in rest {
            min = min.min(v);
            max = max.max(v);
        }
        (min, max)
    }
}

#[inline(never)]
fn min_max_all(tier: Tier, values: &[i64]) -> (i64, i64) {
    dispatch(tier, MinMaxAll { values })
}

/// If every selected instant in `a` is non-NULL and `same_interval(min, max)` holds,
/// returns `Some((min, max))`. Checks the first and last selected rows before scanning
/// so unsorted data rejects in two reads and falls through to the vector loop.
///
/// `LONG_NULL == i64::MIN` naturally forces `min == LONG_NULL` whenever any selected
/// row is NULL, preventing any NULL batch from taking the constant-output fast path.
#[inline]
pub fn batch_span(
    cx: &Cx,
    a: &Vector,
    same_interval: impl Fn(i64, i64) -> bool,
) -> KernelResult<Option<(i64, i64)>> {
    if a.is_scalar() || cx.rows < 4 {
        return Ok(None);
    }
    let values = dense_values::<i64>(cx, a)?;
    match cx.sel {
        Sel::All(_) => {
            let first = values[0];
            let last = values[values.len() - 1];
            if first == LONG_NULL || last == LONG_NULL {
                return Ok(None);
            }
            let (lo, hi) = if first <= last {
                (first, last)
            } else {
                (last, first)
            };
            if !same_interval(lo, hi) {
                return Ok(None);
            }
            let (min, max) = min_max_all(cx.tier, values);
            if min == lo && max == hi {
                return Ok(Some((min, max)));
            }
            if min == LONG_NULL || !same_interval(min, max) {
                return Ok(None);
            }
            Ok(Some((min, max)))
        }
        Sel::Rows(rows) => {
            if rows.len() < 4 {
                return Ok(None);
            }
            let Some(&first) = values.get(rows[0] as usize) else {
                return Ok(None);
            };
            let Some(&last) = values.get(rows[rows.len() - 1] as usize) else {
                return Ok(None);
            };
            if first == LONG_NULL || last == LONG_NULL {
                return Ok(None);
            }
            let (lo, hi) = if first <= last {
                (first, last)
            } else {
                (last, first)
            };
            if !same_interval(lo, hi) {
                return Ok(None);
            }
            let mut min = lo;
            let mut max = hi;
            for &r in &rows[1..rows.len() - 1] {
                let Some(&v) = values.get(r as usize) else {
                    return Ok(None);
                };
                if v < min {
                    min = v;
                } else if v > max {
                    max = v;
                }
            }
            if min == lo && max == hi {
                return Ok(Some((min, max)));
            }
            if min == LONG_NULL || !same_interval(min, max) {
                return Ok(None);
            }
            Ok(Some((min, max)))
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::kernel::expr::ops::time::scalar::{self, Date, Millis, Scale};
    use rand::rngs::StdRng;
    use rand::{RngExt, SeedableRng};

    #[test]
    fn dates_match_the_scalar_calendar() {
        const LAST: i32 = (i64::MAX / <Micros as Unit>::DAY) as i32;
        // every day of 800 years, and days of every other era
        let days: Vec<i32> = (-ERA_DAYS..ERA_DAYS)
            .chain((Micros::MIN_DAY..=LAST).step_by(1_009))
            .chain(LAST - LANES as i32..=LAST)
            .collect();
        for days in days.as_chunks::<LANES>().0 {
            let civil = Civil::of(V::from_array(*days));
            let lengths = civil.days_in_month();
            // the eras of a million years, the most that `day_of` takes
            let moved = [-2_500, 0, 2_500].map(|eras| {
                let day = day_of(civil.year + splat(400 * eras), civil.month, civil.day);
                day - splat(eras * ERA_DAYS)
            });
            for (lane, &day) in days.iter().enumerate() {
                let date = Date::of::<Millis>(day as i64 * Millis::DAY);
                let is_leap = scalar::is_leap_year(date.year);
                assert_eq!(civil.year[lane], date.year, "{day}");
                assert_eq!(civil.month[lane], date.month, "{day}");
                assert_eq!(civil.day[lane], date.day, "{day}");
                assert_eq!(civil.day_of_year[lane], date.day_of_year, "{day}");
                assert_eq!(civil.is_leap.test(lane), is_leap, "{day}");
                let length = scalar::days_in_month(date.month, is_leap);
                assert_eq!(lengths[lane], length, "{day}");
                assert_eq!(moved.map(|moved| moved[lane]), [day; 3], "{day}");
            }
        }
    }

    #[test]
    fn years_of_any_int_match_the_scalar_calendar() {
        let mut rng = StdRng::seed_from_u64(crate::kernel::test_seed());
        for round in 0..100_000 {
            let mut years = [0; LANES];
            for (lane, year) in years.iter_mut().enumerate() {
                // around the multiples of 25, the first and the last included
                let multiple = match round {
                    0 => i32::MIN / 25,
                    1 => i32::MAX / 25,
                    2..1_000 => round - 500,
                    _ => rng.random_range(i32::MIN / 25..=i32::MAX / 25),
                };
                *year = (25 * multiple).saturating_add(lane as i32 - 4);
            }
            if round == 0 {
                years[0] = i32::MIN;
                years[1] = i32::MAX;
            }
            let year = V::from_array(years);
            let is_leap = is_leap_year(year);
            let micros = bounded_year_start::<Micros>(year, is_leap);
            let nanos = bounded_year_start::<Nanos>(year, is_leap);
            for (lane, year) in years.into_iter().enumerate() {
                assert_eq!(is_leap.test(lane), scalar::is_leap_year(year), "{year}");
                assert_eq!(micros[lane], Micros::bounded_year_start(year), "{year}");
                assert_eq!(nanos[lane], Nanos::bounded_year_start(year), "{year}");
            }
        }
    }
}
