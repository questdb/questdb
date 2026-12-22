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

//! The calendar for one instant at a time: what parsers, formats and the
//! rules of time zones compute, over the three precisions of time. The
//! kernels that need nothing else use the vectors of
//! [`calendar`](super::calendar).

use crate::kernel::expr::ops::time::calendar::{Micros, Nanos, Unit};

/// Milliseconds: DATE.
#[derive(Copy, Clone)]
pub struct Millis;

/// The precision of a type of time, in instants per second.
pub trait Scale: Copy + Send + Sync + 'static {
    const SECOND: i64;
    const MINUTE: i64 = 60 * Self::SECOND;
    const HOUR: i64 = 60 * Self::MINUTE;
    const DAY: i64 = 24 * Self::HOUR;

    /// `calendarYearStart`: the first instant of a year, which wraps beyond
    /// the instants.
    fn year_start(year: i32) -> i64;

    /// `yearMillis`, `yearMicros` and `yearNanos`, which differ from
    /// `calendarYearStart` in the year of the smallest instant.
    fn bounded_year_start(year: i32) -> i64;
}

impl Scale for Millis {
    const SECOND: i64 = 1000;

    fn year_start(year: i32) -> i64 {
        year_days(year).wrapping_mul(Self::DAY)
    }

    fn bounded_year_start(year: i32) -> i64 {
        Self::year_start(year)
    }
}

/// The start of a year of the timestamps, see
/// [`calendar::year_start`](super::calendar::year_start).
fn timestamp_year_start<U: Unit>(year: i32) -> i64 {
    if year == U::MIN_YEAR {
        year_days(year).wrapping_mul(U::DAY)
    } else {
        timestamp_bounded_year_start::<U>(year)
    }
}

/// See [`calendar::bounded_year_start`](super::calendar::bounded_year_start).
fn timestamp_bounded_year_start<U: Unit>(year: i32) -> i64 {
    let days = year_days(year);
    let start = days.wrapping_mul(U::DAY);
    if days < 0 && start > 0 {
        i64::MIN
    } else {
        start
    }
}

impl Scale for Micros {
    const SECOND: i64 = <Self as Unit>::SECOND;

    fn year_start(year: i32) -> i64 {
        timestamp_year_start::<Self>(year)
    }

    fn bounded_year_start(year: i32) -> i64 {
        timestamp_bounded_year_start::<Self>(year)
    }
}

impl Scale for Nanos {
    const SECOND: i64 = <Self as Unit>::SECOND;

    fn year_start(year: i32) -> i64 {
        timestamp_year_start::<Self>(year)
    }

    fn bounded_year_start(year: i32) -> i64 {
        timestamp_bounded_year_start::<Self>(year)
    }
}

/// `CommonUtils.isLeapYear`.
pub fn is_leap_year(year: i32) -> bool {
    year % 4 == 0 && (year % 100 != 0 || year % 400 == 0)
}

/// `CommonUtils.yearDays`: the days from 1970 to a year, whose leap days Java
/// counts in 32 bits.
pub fn year_days(year: i32) -> i64 {
    let century = year / 100;
    let leap_days = if year < 0 {
        (year.wrapping_add(3) >> 2) - century + ((century + 3) >> 2) - 1
    } else {
        (year >> 2) - century + (century >> 2) - is_leap_year(year) as i32
    };
    year as i64 * 365 + (leap_days - 719_527) as i64
}

/// The days of a month, 1 to 12.
pub fn days_in_month(month: i32, is_leap: bool) -> i32 {
    match month {
        2 => 28 + is_leap as i32,
        4 | 6 | 9 | 11 => 30,
        _ => 31,
    }
}

/// The days of the year before a month, 1 to 12.
pub fn days_before_month(month: i32, is_leap: bool) -> i32 {
    let before = (367 * month - 362) / 12;
    if month > 2 {
        before - 2 + is_leap as i32
    } else {
        before
    }
}

/// The date of an instant and its time of that day.
#[derive(Copy, Clone, Debug, PartialEq, Eq)]
pub struct Date {
    pub year: i32,
    /// From 1.
    pub month: i32,
    /// From 1.
    pub day: i32,
    /// From 1.
    pub day_of_year: i32,
    /// From 1 for Monday to 7.
    pub day_of_week: i32,
    /// The instants since midnight.
    pub time: i64,
}

impl Date {
    /// The date of any instant.
    pub fn of<S: Scale>(instant: i64) -> Self {
        let day = instant.div_euclid(S::DAY);
        let time = instant.rem_euclid(S::DAY);
        // years from March 1 of the year 0, in eras of 400 years
        let shifted = day + 719_468;
        let era = shifted.div_euclid(146_097);
        let of_era = shifted.rem_euclid(146_097) as i32;
        let year_of_era = (of_era - of_era / 1_460 + of_era / 36_524 - of_era / 146_096) / 365;
        let of_year = of_era - (365 * year_of_era + year_of_era / 4 - year_of_era / 100);
        let month = (5 * of_year + 2) / 153;
        let year = (era * 400) as i32 + year_of_era + (month >= 10) as i32;
        let day_of_month = of_year - (153 * month + 2) / 5 + 1;
        let month = if month < 10 { month + 3 } else { month - 9 };
        Self {
            year,
            month,
            day: day_of_month,
            day_of_year: days_before_month(month, is_leap_year(year)) + day_of_month,
            day_of_week: day_of_week(day),
            time,
        }
    }

    /// `getHourOfDay`.
    pub fn hour<S: Scale>(&self) -> i32 {
        (self.time / S::HOUR) as i32
    }

    /// `getMinuteOfHour`.
    pub fn minute<S: Scale>(&self) -> i32 {
        (self.time / S::MINUTE % 60) as i32
    }

    /// `getSecondOfMinute`.
    pub fn second<S: Scale>(&self) -> i32 {
        (self.time / S::SECOND % 60) as i32
    }

    /// The instants of the second.
    pub fn fraction<S: Scale>(&self) -> i64 {
        self.time % S::SECOND
    }
}

/// The day of the week of a day counted from 1970, from 1 for Monday.
pub fn day_of_week(day: i64) -> i32 {
    // 1970 began on a Thursday
    (day + 3).rem_euclid(7) as i32 + 1
}

/// `Micros.getDayOfTheWeekOfEndOfYear`: the day of the week of December 31,
/// from 0 for Sunday, or another number for a year before 0, whose weeks Java
/// counts by it all the same.
fn end_of_year(year: i32) -> i32 {
    let leap_days = (year / 4).abs() - (year / 100).abs() + (year / 400).abs();
    year.wrapping_add(leap_days) % 7
}

/// `CommonUtils.getWeeks`: the ISO weeks of a year.
pub fn weeks_of_year(year: i32) -> i32 {
    if end_of_year(year) == 4 || end_of_year(year.wrapping_sub(1)) == 3 {
        53
    } else {
        52
    }
}

/// `CommonUtils.getIsoYearDayOffset`: the days from January 1 to the Monday
/// of the first ISO week of a year.
pub fn iso_year_day_offset(year: i32) -> i32 {
    let before = end_of_year(year.wrapping_sub(1));
    if before <= 3 {
        -before
    } else {
        7 - before
    }
}
