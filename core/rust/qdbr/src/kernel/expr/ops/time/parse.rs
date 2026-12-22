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

//! Reads instants by a pattern: what the `parse` methods of Java's generated
//! `DateFormat` classes accept, and the `compute` methods make of it.
//!
//! [`Parser::parse`] runs a pattern one part at a time, each over all texts of
//! a chunk. Every text has a position that the parts move, and a number for
//! each field of a date.

use std::marker::PhantomData;

use crate::kernel::expr::ops::time::calendar::LONG_NULL;
use crate::kernel::expr::ops::time::locale::{parse_offset, Locale, ParserScale};
use crate::kernel::expr::ops::time::number::{
    digit, is, parse_int, parse_leading_fraction, parse_leading_int, Chars,
};
use crate::kernel::expr::ops::time::pattern::{
    Clock, Part, Pattern, PatternScale, Precision, Width,
};
use crate::kernel::expr::ops::time::scalar::{
    days_before_month, days_in_month, is_leap_year, iso_year_day_offset, weeks_of_year, Date,
};

/// The years a pattern fills two and three digits up with, which Java takes
/// from its clock: `adjustYear(0)` and `adjustYearMillennium(0)`.
#[derive(Copy, Clone)]
pub struct Years {
    pub century: i32,
    pub millennium: i32,
}

/// The position of a text that does not match, beyond the end of any text.
const FAILED: u32 = u32::MAX;

/// The half of the day of an hour that says none, `HOUR_24`; the names of the
/// halves have the numbers 0 and 1.
const NO_HALF: i32 = 2;
const PM: i32 = 1;
const NO_WEEK: i32 = -1;
const NO_ZONE: i32 = -1;
const NO_OFFSET: i32 = i32::MIN;

/// The fields of the dates of `N` texts, each as the pattern leaves it when it
/// has no part for the field.
struct Fields<const N: usize> {
    year: [i32; N],
    month: [i32; N],
    day: [i32; N],
    hour: [i32; N],
    minute: [i32; N],
    second: [i32; N],
    milli: [i32; N],
    micro: [i32; N],
    nano: [i32; N],
    week: [i32; N],
    era: [i32; N],
    half: [i32; N],
    zone: [i32; N],
    /// In minutes.
    offset: [i32; N],
}

impl<const N: usize> Fields<N> {
    fn new() -> Self {
        Self {
            year: [1970; N],
            month: [1; N],
            day: [1; N],
            hour: [0; N],
            minute: [0; N],
            second: [0; N],
            milli: [0; N],
            micro: [0; N],
            nano: [0; N],
            week: [NO_WEEK; N],
            era: [1; N],
            half: [NO_HALF; N],
            zone: [NO_ZONE; N],
            offset: [NO_OFFSET; N],
        }
    }
}

/// A pattern to read instants of the precision `S` by.
pub struct Parser<S> {
    parts: Vec<Part>,
    text: Vec<u16>,
    years: Years,
    precision: PhantomData<S>,
}

/// Moves the position of each text that matched so far by what `step` reads
/// of its row and the rest of its text.
#[inline(always)]
fn each<C: Chars, const N: usize>(
    texts: &[C],
    positions: &mut [u32; N],
    mut step: impl FnMut(usize, C) -> Option<usize>,
) {
    for (row, (text, position)) in texts.iter().zip(positions).enumerate() {
        let at = *position as usize;
        if at <= text.len() {
            let len = step(row, text.part(at, text.len()));
            *position = len.map_or(FAILED, |len| (at + len) as u32);
        }
    }
}

/// The number of the first `K` units of `text`.
#[inline(always)]
fn digits<const K: usize>(text: impl Chars) -> Option<(i32, usize)> {
    if text.len() < K {
        return None;
    }
    let mut number = 0;
    let mut is_number = true;
    for index in 0..K {
        let digit = digit(text.at(index));
        is_number &= digit.is_some();
        number = number * 10 + digit.unwrap_or(0);
    }
    if is_number {
        Some((number, K))
    } else {
        Some((signed(text.part(0, K))?, K))
    }
}

/// A number with a sign or separators, which are rare in a date.
#[cold]
#[inline(never)]
fn signed(text: impl Chars) -> Option<i32> {
    parse_int(text)
}

/// The number at the start of `text`, of as many digits as `width` says.
#[inline(always)]
fn number(text: impl Chars, width: Width) -> Option<(i32, usize)> {
    match width {
        Width::One => digits::<1>(text),
        Width::Two => digits::<2>(text),
        Width::Three => digits::<3>(text),
        Width::Four => digits::<4>(text),
        Width::Any => parse_leading_int(text),
    }
}

/// Three digits of a fraction, or their number when `width` says how many
/// there are.
#[inline(always)]
fn thousandths(text: impl Chars, width: Width) -> Option<(i32, usize)> {
    match width {
        Width::Any => parse_leading_fraction::<3>(text),
        _ => number(text, width),
    }
}

/// A fraction of up to `DIGITS` digits. An optional one has its dot, and is 0
/// where no digit follows one.
#[inline(always)]
fn fraction<const DIGITS: usize>(text: impl Chars, is_optional: bool) -> Option<(i32, usize)> {
    if !is_optional {
        return parse_leading_fraction::<DIGITS>(text);
    }
    if !is(text.get(0), b'.') || digit(text.get(1)).is_none() {
        return Some((0, 0));
    }
    let (value, len) = parse_leading_fraction::<DIGITS>(text.part(1, text.len()))?;
    Some((value, len + 1))
}

impl<S: PatternScale + ParserScale> Parser<S> {
    pub fn new(pattern: &Pattern, years: Years) -> Self {
        let text = &pattern.text;
        let parts = pattern.parts.iter().map(|&part| match part {
            // quoted text matches without its quotes
            Part::Literal { from, to }
                if to - from > 1 && is(text[from], b'\'') && is(text[to - 1], b'\'') =>
            {
                Part::Literal { from: from + 1, to: to - 1 }
            }
            part => part,
        });
        Self {
            parts: parts.collect(),
            text: text.clone(),
            years,
            precision: PhantomData,
        }
    }

    /// Reads the instants of at most `N` texts with the names of `locale`,
    /// NULL for a text that does not match.
    #[inline(always)]
    pub fn parse<C: Chars, const N: usize>(&self, texts: &[C], locale: &Locale) -> [i64; N] {
        let mut fields = Fields::<N>::new();
        let mut positions = [0u32; N];
        for &part in &self.parts {
            self.step(part, texts, &mut positions, &mut fields, locale);
        }
        let mut instants = [LONG_NULL; N];
        for (row, text) in texts.iter().enumerate().take(N) {
            if positions[row] as usize == text.len() {
                instants[row] = Self::instant(&fields, row).unwrap_or(LONG_NULL);
            }
        }
        instants
    }

    /// Reads `part` of every text.
    #[inline(always)]
    fn step<C: Chars, const N: usize>(
        &self,
        part: Part,
        texts: &[C],
        positions: &mut [u32; N],
        fields: &mut Fields<N>,
        locale: &Locale,
    ) {
        /// Reads a field of every text, `None` where the text does not match.
        /// The width of a part is a constant of its loop.
        macro_rules! read {
            ($field:ident, |$text:ident| $read:expr) => {
                each(
                    texts,
                    positions,
                    #[inline(always)]
                    |row, $text| {
                        let (value, len) = $read?;
                        fields.$field[row] = value;
                        Some(len)
                    },
                )
            };
            ($field:ident, $width:ident, $read:ident) => {
                match $width {
                    Width::One => read!($field, |text| $read(text, Width::One)),
                    Width::Two => read!($field, |text| $read(text, Width::Two)),
                    Width::Three => read!($field, |text| $read(text, Width::Three)),
                    Width::Four => read!($field, |text| $read(text, Width::Four)),
                    Width::Any => read!($field, |text| $read(text, Width::Any)),
                }
            };
        }
        /// Moves past what `$read` returns the length of.
        macro_rules! skip {
            (|$text:ident| $read:expr) => {
                each(
                    texts,
                    positions,
                    #[inline(always)]
                    |_, $text| $read,
                )
            };
        }
        let is_nano = S::PRECISION == Precision::Nanos;
        match part {
            Part::Literal { from, to } => {
                let literal = &self.text[from..to];
                skip!(|text| {
                    let len = literal.len();
                    let is_equal =
                        text.len() >= len && (0..len).all(|at| text.at(at) == literal[at]);
                    is_equal.then_some(len)
                });
            }
            Part::Era => read!(era, |text| locale.match_era(text)),
            Part::Year(Width::Two) => read!(year, |text| {
                digits::<2>(text).map(|(year, len)| (self.years.century.wrapping_add(year), len))
            }),
            // only a DATE takes three digits for a year of this millennium
            Part::Year(Width::Three) if S::PRECISION == Precision::Millis => read!(year, |text| {
                digits::<3>(text).map(|(year, len)| (self.years.millennium.wrapping_add(year), len))
            }),
            Part::Year(Width::Four) | Part::IsoYear => read!(year, |text| {
                if is(text.get(0), b'-') {
                    digits::<4>(text.part(1, text.len())).map(|(year, len)| (-year, len + 1))
                } else {
                    digits::<4>(text)
                }
            }),
            Part::Year(Width::Any) => read!(year, |text| {
                parse_leading_int(text).map(|(year, len)| match len {
                    2 => (self.years.century.wrapping_add(year), len),
                    _ => (year, len),
                })
            }),
            Part::Year(width) => read!(year, width, number),
            Part::Month(width) => read!(month, width, number),
            Part::ShortMonth | Part::LongMonth => read!(month, |text| {
                locale
                    .match_month(text)
                    .map(|(month, len)| (month + 1, len))
            }),
            Part::Day(width) => read!(day, width, number),
            Part::ShortWeekday | Part::LongWeekday => {
                skip!(|text| locale.match_weekday(text).map(|(_, len)| len))
            }
            Part::DayOfWeek | Part::WeekOfMonth => {
                skip!(|text| digits::<1>(text).map(|(_, len)| len))
            }
            Part::DayOfYear | Part::WeekOfYear => {
                skip!(|text| parse_leading_int(text).map(|(_, len)| len))
            }
            Part::IsoWeek => read!(week, |text| digits::<2>(text)),
            Part::HalfOfDay => read!(half, |text| locale.match_half(text)),
            Part::Hour(clock, width) => {
                read!(hour, width, number);
                if matches!(clock, Clock::From0To11 | Clock::From1To12) {
                    for half in &mut fields.half {
                        // the morning, unless the text says otherwise
                        *half = if *half == NO_HALF { 0 } else { *half };
                    }
                }
            }
            Part::Minute(width) => read!(minute, width, number),
            Part::Second(width) => read!(second, width, number),
            Part::Milli(width) => read!(milli, width, thousandths),
            Part::Micro(width) => read!(micro, width, thousandths),
            Part::Nano(width) if is_nano => read!(nano, width, thousandths),
            // microseconds drop their nanoseconds, which only the end of a
            // number needs to be digits
            Part::Nano(Width::Any) => {
                skip!(|text| thousandths(text, Width::Any).map(|(_, len)| len))
            }
            Part::Nano(width) => {
                let len = if width == Width::Three { 3 } else { 1 };
                skip!(|text| (text.len() >= len).then_some(len))
            }
            Part::SixDigits { is_optional } => {
                read!(micro, |text| fraction::<6>(text, is_optional))
            }
            Part::NineDigits { is_optional } if is_nano => {
                read!(nano, |text| fraction::<9>(text, is_optional))
            }
            Part::NineDigits { is_optional } => read!(micro, |text| {
                fraction::<9>(text, is_optional).map(|(nanos, len)| (nanos / 1000, len))
            }),
            Part::Zone => each(
                texts,
                positions,
                #[inline(always)]
                |row, text| {
                    if let Some((minutes, len)) = parse_offset(text) {
                        fields.offset[row] = minutes;
                        return Some(len);
                    }
                    let (zone, len) = locale.match_zone(text)?;
                    fields.zone[row] = zone;
                    Some(len)
                },
            ),
        }
    }

    /// `compute`: the instant of the fields of a text, or `None` when they
    /// are no date.
    #[inline(always)]
    fn instant<const N: usize>(fields: &Fields<N>, row: usize) -> Option<i64> {
        let is_nano = S::PRECISION == Precision::Nanos;
        let mut year = fields.year[row];
        if fields.era[row] == 0 {
            if is_nano {
                return None;
            }
            year = 1i32.wrapping_sub(year);
        }
        if is_nano && !(1678..=2261).contains(&year) {
            return None;
        }
        let is_leap = is_leap_year(year);
        let (mut month, mut day) = (fields.month[row], fields.day[row]);
        let (mut hour, half) = (fields.hour[row], fields.half[row]);
        let (minute, second) = (fields.minute[row], fields.second[row]);
        let hours = if half == NO_HALF { 24 } else { 12 };
        if !(1..=12).contains(&month)
            || !(0..=hours).contains(&hour)
            || !(1..=days_in_month(month, is_leap)).contains(&day)
            || !(0..=59).contains(&minute)
            || !(0..=59).contains(&second)
        {
            return None;
        }
        hour = hour % hours + if half == PM { 12 } else { 0 };
        let mut start = S::bounded_year_start(year);
        let week = fields.week[row];
        if week != NO_WEEK {
            if week <= 0 || week > weeks_of_year(year) {
                return None;
            }
            // the first day of the week replaces the date
            let days = 7 * (week as i64 - 1) + iso_year_day_offset(year) as i64;
            let first = start.wrapping_add(days * S::DAY);
            month = Date::of::<S>(first).month;
            if week == 1 && iso_year_day_offset(year) < 0 {
                year = year.wrapping_sub(1);
            }
            let of_year = first.wrapping_sub(S::bounded_year_start(year)) / S::DAY;
            day = of_year as i32 - days_before_month(month, is_leap_year(year)) + 1;
            // Java still counts the days of a leap year for the year before it,
            // both in the start of the year and in that of the month
            let skew = is_leap_year(year) as i64 - is_leap as i64;
            start = S::bounded_year_start(year);
            if year >= 0 {
                start = start.wrapping_add(skew * S::DAY);
            }
        }
        let units = |count: i32, unit: i64| (count as i64).wrapping_mul(unit);
        let instant = start
            .wrapping_add(units(days_before_month(month, is_leap) + day - 1, S::DAY))
            .wrapping_add(units(hour, S::HOUR))
            .wrapping_add(units(minute, S::MINUTE))
            .wrapping_add(units(second, S::SECOND))
            .wrapping_add(units(fields.milli[row], S::SECOND / 1000));
        let instant = match S::PRECISION {
            Precision::Millis => instant,
            Precision::Micros => instant.wrapping_add(fields.micro[row] as i64),
            Precision::Nanos => instant
                .wrapping_add(units(fields.micro[row], 1000))
                .wrapping_add(fields.nano[row] as i64),
        };
        let zone = fields.zone[row];
        let offset = if zone != NO_ZONE {
            S::parser_zone(zone)?.offset(instant, year)
        } else if fields.offset[row] != NO_OFFSET {
            units(fields.offset[row], S::MINUTE)
        } else {
            0
        };
        Some(instant.wrapping_sub(offset))
    }
}
