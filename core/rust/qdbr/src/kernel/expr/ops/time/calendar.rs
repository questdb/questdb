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
//! [`Divisor`].
//!
//! Every function holds for every 64-bit instant, those before 1970
//! included: divisions round down. The smallest LONG is NULL, which the
//! callers handle; here it is an instant as any other.

use std::simd::cmp::{SimdPartialEq, SimdPartialOrd};
use std::simd::num::{SimdFloat, SimdInt, SimdUint};
use std::simd::{Mask, Select};

use crate::kernel::expr::ops::kernels::{splat, LANES, V};
use crate::kernel::expr::types::{nulls, SqlType};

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
        let century = n1 / splat(146_097);
        let day_of_century = (n1 - century * splat(146_097)) >> splat(2);
        let n2 = splat(4) * day_of_century + splat(3);
        let p2 = n2.cast::<u64>() * splat(2_939_745);
        let year_of_century = (p2 >> splat(32)).cast::<u32>();
        let day_of_year = (p2.cast::<u32>() / splat(2_939_745)) >> splat(2);
        let n3 = splat(2_141) * day_of_year + splat(197_913);
        let month = (n3 >> splat(16)).cast::<i32>();
        let day_of_month = ((n3 & splat(0xFFFF)) / splat(2_141)).cast::<i32>();
        let day_of_year = day_of_year.cast::<i32>();
        // January and February end the year that began in March before them
        let is_next = day_of_year.simd_ge(splat(306));
        let one = splat(1);
        let zero = splat(0);
        let year = (splat(100) * century + year_of_century).cast::<i32>() - splat(YEARS)
            + is_next.select(one, zero);
        let is_leap = is_leap_year(year);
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
    // a multiple of 100 is one of 400 when it is one of 16
    let is_century = (year % splat(100)).simd_eq(splat(0));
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
    ((splat(367) * month - splat(362)) / splat(12))
        - month.simd_gt(splat(2)).select(february, splat(0))
}

/// The eras that make every year [`day_of`] takes positive.
const DAY_OF_ERAS: i32 = 3500;

/// The day number of the date of each lane, whose year is one of an instant or
/// up to a million years from it.
#[inline(always)]
pub fn day_of(year: V<i32>, month: V<i32>, day: V<i32>) -> V<i32> {
    let is_leap = is_leap_year(year);
    // the years before this one, which are positive
    let before = (year + splat(400 * DAY_OF_ERAS - 1)).cast::<u32>();
    let century = before / splat(100);
    let days = splat(365) * before + (before >> splat(2)) - century + (century >> splat(2));
    // January 1 of the year 1 is the day -719162
    days.cast::<i32>() - splat(719_162 + DAY_OF_ERAS * ERA_DAYS)
        + days_before_month(month, is_leap)
        + day
        - splat(1)
}

/// `CommonUtils.yearDays`: the days from 1970 to a year of any 32 bits,
/// whose leap days Java counts in wrapping 32-bit arithmetic.
#[inline(always)]
fn year_days(year: V<i32>, is_leap: Mask<i32, LANES>) -> V<i64> {
    let century = year / splat(100);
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

/// The first instant of each day, or NULL for a day that starts before the
/// instants. The caller passes no day after them.
#[inline(always)]
pub fn day_start_or_null<U: Unit>(day: V<i32>) -> V<i64> {
    // the smallest instant lies in the day MIN_DAY, which starts before it
    day.simd_le(splat(U::MIN_DAY))
        .cast::<i64>()
        .select(splat(LONG_NULL), day_start::<U>(day))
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

/// A divisor from 1 to 2^63 - 1 that a query chooses.
#[derive(Copy, Clone, Debug)]
pub struct Divisor {
    pub value: i64,
    /// `2^(63 + bits) / value`, rounded up, where `2^bits` is the smallest
    /// power of two not below `value`. It exceeds the quotient by less than
    /// 1, and so errs by less than `1 / value` on a dividend of 63 bits.
    multiplier: u64,
    /// `bits - 1`.
    shift: u32,
}

impl Divisor {
    /// The divisor `value`, or `None` when it is not positive.
    pub const fn new(value: i64) -> Option<Self> {
        if value <= 0 {
            return None;
        }
        if value == 1 {
            // the high half of the product with 2^64 - 1 is the dividend
            // less 1, or 0, so `floor_mod` asks for no quotient by 1
            return Some(Self { value, multiplier: 0, shift: 0 });
        }
        let bits = 64 - (value as u64 - 1).leading_zeros();
        let multiplier = (1u128 << (63 + bits)) / value as u128 + 1;
        Some(Self {
            value,
            multiplier: multiplier as u64,
            shift: bits - 1,
        })
    }

    /// The constant divisor `value`, which is positive.
    pub const fn of(value: i64) -> Self {
        match Self::new(value) {
            Some(divisor) => divisor,
            None => panic!("a divisor is positive"),
        }
    }

    /// The quotient of each lane, rounded down.
    #[inline(always)]
    pub fn floor_div(self, dividend: V<i64>) -> V<i64> {
        if self.value == 1 {
            return dividend;
        }
        let sign = dividend >> splat(63);
        let magnitude = (dividend ^ sign).cast::<u64>();
        let quotient = multiply_high(magnitude, self.multiplier) >> splat(self.shift as u64);
        quotient.cast::<i64>() ^ sign
    }

    /// The quotient of each lane, rounded towards 0, as Java's `/`.
    #[inline(always)]
    pub fn div(self, dividend: V<i64>) -> V<i64> {
        if self.value == 1 {
            return dividend;
        }
        let sign = dividend >> splat(63);
        // 2^63 for the smallest LONG, whose quotient is exact as well when
        // the divisor is even: its remainder is even, so not the largest
        let magnitude = ((dividend ^ sign) - sign).cast::<u64>();
        let quotient = multiply_high(magnitude, self.multiplier) >> splat(self.shift as u64);
        (quotient.cast::<i64>() ^ sign) - sign
    }

    /// `Math.floorMod` of each lane, from 0 to the divisor less 1.
    #[inline(always)]
    pub fn floor_mod(self, dividend: V<i64>) -> V<i64> {
        dividend - self.floor_div(dividend) * splat(self.value)
    }
}

/// The high 64 bits of each product, from products of 32-bit halves: no
/// instruction set multiplies vectors of 64-bit numbers to 128 bits.
#[inline(always)]
fn multiply_high(a: V<u64>, b: u64) -> V<u64> {
    let low = splat(0xFFFF_FFFFu64);
    let half = splat(32);
    let (a_low, a_high) = (a & low, a >> half);
    let (b_low, b_high) = (splat(b & 0xFFFF_FFFF), splat(b >> 32));
    let middle = a_high * b_low + ((a_low * b_low) >> half);
    let carry = a_low * b_high + (middle & low);
    a_high * b_high + (middle >> half) + (carry >> half)
}
