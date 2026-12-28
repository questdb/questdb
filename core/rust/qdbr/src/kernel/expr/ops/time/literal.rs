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

//! Text that spells an instant: the timestamp literals of the drivers'
//! `parseFloor`, the forms an implicit conversion reads besides them
//! (`TimestampDriver.parseImplicitCast`), and the text a comparison reads
//! (`ComparedInstant`).
//!
//! A literal is a year, and as many of the parts after it as it needs:
//! `2024-02-29T10:30:59.123456+01:00`, or a week, `2024-W09-4T10:30`. What the
//! parsers let pass, they let pass as Java's do: a sign where a digit could
//! stand, and anything after a week.

use std::simd::cmp::{SimdOrd, SimdPartialOrd};
use std::simd::{simd_swizzle, Simd};
use std::sync::{Arc, OnceLock};

use crate::kernel::error::KernelResult;
use crate::kernel::expr::ops::text::utf::decode;
use crate::kernel::expr::ops::time::calendar::{Micros, Nanos, LONG_NULL};
use crate::kernel::expr::ops::time::locale::{first_year_of_century, locale, Locale, ENGLISH};
use crate::kernel::expr::ops::time::number::{digit, is, parse_int, parse_long, Chars};
use crate::kernel::expr::ops::time::parse::{Parser, Years};
use crate::kernel::expr::ops::time::pattern::{Pattern, Precision};
use crate::kernel::expr::ops::time::scalar::{
    days_before_month, days_in_month, is_leap_year, iso_year_day_offset, weeks_of_year, Millis,
    Scale,
};

/// A precision literals spell.
pub trait LiteralScale: Scale {
    const PRECISION: Precision;
    /// The digits of a second the precision holds.
    const DIGITS: usize;
    /// The digits after those that a literal may have, which do not count.
    const DROPPED: usize;
    /// Whether a literal may spell an ISO week.
    const HAS_WEEKS: bool;

    /// The instant `offset` after the start of a year.
    #[inline(always)]
    fn of_year(year: i32, offset: i64) -> Option<i64> {
        Some(Self::bounded_year_start(year).wrapping_add(offset))
    }

    /// `fromDateChecked`: the instant of a DATE.
    fn of_millis(date: i64) -> Option<i64>;

    /// The last instant of this precision not after an instant of another
    /// one, `floorFrom`, and the first not before it, `ceilFrom`; `None` when
    /// this one cannot hold it.
    fn bounds(instant: i64, precision: Precision) -> Option<Bounds>;
}

/// The instants between which a text spells one, at the precision of an
/// operand: the first not before it and the last not after it. They are the
/// same unless the text is more precise than the operand, and NULL for a NULL
/// text.
#[derive(Copy, Clone, Debug, PartialEq, Eq)]
pub struct Bounds {
    pub ceil: i64,
    pub floor: i64,
}

impl Bounds {
    pub const NULL: Self = Self::at(LONG_NULL);

    pub const fn at(instant: i64) -> Self {
        Self { ceil: instant, floor: instant }
    }

    /// The bounds in units of `unit` instants.
    #[inline(always)]
    pub(super) fn over(instant: i64, unit: i64) -> Self {
        if instant == LONG_NULL {
            return Self::NULL;
        }
        let floor = instant.div_euclid(unit);
        Self {
            ceil: floor + (instant.rem_euclid(unit) != 0) as i64,
            floor,
        }
    }
}

/// The product of an instant and `count`, NULL for NULL, or `None` when it
/// overflows.
#[inline(always)]
fn times(instant: i64, count: i64) -> Option<i64> {
    if instant == LONG_NULL {
        Some(LONG_NULL)
    } else {
        instant.checked_mul(count)
    }
}

impl LiteralScale for Millis {
    const PRECISION: Precision = Precision::Millis;
    const DIGITS: usize = 3;
    const DROPPED: usize = 6;
    const HAS_WEEKS: bool = false;

    fn of_millis(date: i64) -> Option<i64> {
        Some(date)
    }

    #[inline(always)]
    fn bounds(instant: i64, precision: Precision) -> Option<Bounds> {
        Some(match precision {
            Precision::Millis => Bounds::at(instant),
            Precision::Micros => Bounds::over(instant, 1_000),
            Precision::Nanos => Bounds::over(instant, 1_000_000),
        })
    }
}

impl LiteralScale for Micros {
    const PRECISION: Precision = Precision::Micros;
    const DIGITS: usize = 6;
    const DROPPED: usize = 3;
    const HAS_WEEKS: bool = true;

    fn of_millis(date: i64) -> Option<i64> {
        Some(if date == LONG_NULL {
            LONG_NULL
        } else {
            date.wrapping_mul(1_000)
        })
    }

    #[inline(always)]
    fn bounds(instant: i64, precision: Precision) -> Option<Bounds> {
        match precision {
            Precision::Millis => Self::of_millis(instant).map(Bounds::at),
            Precision::Micros => Some(Bounds::at(instant)),
            Precision::Nanos => Some(Bounds::over(instant, 1_000)),
        }
    }
}

impl LiteralScale for Nanos {
    const PRECISION: Precision = Precision::Nanos;
    const DIGITS: usize = 9;
    const DROPPED: usize = 0;
    const HAS_WEEKS: bool = true;

    /// `addYearNanos`: only a part of the first and the last year of the
    /// nanoseconds are instants.
    #[inline(always)]
    fn of_year(year: i32, offset: i64) -> Option<i64> {
        if (1678..=2261).contains(&year) {
            return Some(Self::bounded_year_start(year).wrapping_add(offset));
        }
        let (start, offset) = match year {
            1677 => (Self::bounded_year_start(1678), offset - 365 * Self::DAY),
            2262 => (Self::bounded_year_start(2262), offset),
            _ => return None,
        };
        // the smallest number is no instant but NULL
        start
            .checked_add(offset)
            .filter(|&instant| instant != LONG_NULL)
    }

    fn of_millis(date: i64) -> Option<i64> {
        times(date, 1_000_000)
    }

    #[inline(always)]
    fn bounds(instant: i64, precision: Precision) -> Option<Bounds> {
        match precision {
            Precision::Millis => times(instant, 1_000_000),
            Precision::Micros => times(instant, 1_000),
            Precision::Nanos => Some(instant),
        }
        .map(Bounds::at)
    }
}

/// A literal as its parser reads it from left to right.
struct Literal<C> {
    text: C,
    at: usize,
}

impl<C: Chars> Literal<C> {
    /// `CommonUtils.checkLen3`: whether a separator and two digits may follow,
    /// or nothing does; `None` when what follows is too short.
    #[inline(always)]
    fn has_part(&self) -> Option<bool> {
        match self.text.len() - self.at {
            0 => Some(false),
            1 | 2 => None,
            _ => Some(true),
        }
    }

    #[inline(always)]
    fn is_at(&self, c: u8) -> bool {
        is(self.text.get(self.at), c)
    }

    #[inline(always)]
    fn skip(&mut self, c: u8) -> Option<()> {
        let is_at = self.is_at(c);
        self.at += is_at as usize;
        is_at.then_some(())
    }

    /// The four units of a year.
    #[inline(always)]
    fn year(&mut self) -> Option<i32> {
        if self.text.len() < 4 {
            return None;
        }
        self.at = 4;
        let [a, b, c, d] = [0, 1, 2, 3].map(|at| self.text.at(at).wrapping_sub(b'0' as u16));
        if a < 10 && b < 10 && c < 10 && d < 10 {
            Some(((a * 10 + b) * 100 + c * 10 + d) as i32)
        } else {
            parse_int(self.text.part(0, 4))
        }
    }

    /// The number of the next two units, when it is within `min` and `max`.
    #[inline(always)]
    fn two(&mut self, min: i32, max: i32) -> Option<i32> {
        let at = self.at;
        if self.text.len() < at + 2 {
            return None;
        }
        self.at = at + 2;
        let value = match (digit(self.text.at(at)), digit(self.text.at(at + 1))) {
            (Some(tens), Some(ones)) => tens * 10 + ones,
            _ => parse_int(self.text.part(at, at + 2))?,
        };
        (min..=max).contains(&value).then_some(value)
    }

    /// The year of a text that starts with all parts from the year to the
    /// second, `2024-02-29T10:30:59`, and the seconds from the start of the
    /// year. It leaves any other text to the parser of its parts.
    #[inline(always)]
    fn full_time(&mut self) -> Option<(i32, i64)> {
        const LEN: usize = 19;
        let first = Simd::from_array(self.text.ascii::<16>(0)?);
        let last = Simd::from_array(self.text.ascii::<16>(LEN - 16)?);
        let marks = simd_swizzle!(first, last, [4, 7, 13, 29]);
        let is_marked = marks.to_array() == *b"--::" && matches!(first[10], b'T' | b' ');
        // the pairs of digits, the last one twice
        let tens = simd_swizzle!(first, last, [0, 2, 5, 8, 11, 14, 30, 30]) - Simd::splat(b'0');
        let ones = simd_swizzle!(first, last, [1, 3, 6, 9, 12, 15, 31, 31]) - Simd::splat(b'0');
        let pairs = tens * Simd::splat(10) + ones;
        let least = Simd::from_array([0, 0, 1, 1, 0, 0, 0, 0]);
        let most = Simd::from_array([99, 99, 12, 31, 23, 59, 59, 59]);
        let is_valid = tens.simd_max(ones).simd_lt(Simd::splat(10))
            & pairs.simd_ge(least)
            & pairs.simd_le(most);
        if !is_marked || !is_valid.all() {
            return None;
        }
        let [century, year, month, day, hour, minute, second, _] = pairs.to_array().map(i32::from);
        let year = century * 100 + year;
        let is_leap = is_leap_year(year);
        if day > 28 && day > days_in_month(month, is_leap) {
            return None;
        }
        self.at = LEN;
        let days = days_before_month(month, is_leap) + day - 1;
        Some((
            year,
            (days * 86_400 + hour * 3_600 + minute * 60 + second) as i64,
        ))
    }

    /// The digits after the seconds, in instants.
    #[inline(always)]
    fn fraction<S: LiteralScale>(&mut self) -> Option<i64> {
        let mut value = 0i64;
        let mut count = 0;
        while count < S::DIGITS {
            let Some(digit) = digit(self.text.get(self.at)) else {
                break;
            };
            value = value * 10 + digit as i64;
            self.at += 1;
            count += 1;
        }
        // Java has no tenth power of 9 digits to scale by
        if count == 0 && S::DIGITS == 9 {
            return None;
        }
        for _ in count..S::DIGITS {
            value *= 10;
        }
        Some(value)
    }

    /// `checkTimezoneTail`: what the zone at the end adds to the local time.
    #[inline(always)]
    fn zone<S: Scale>(&mut self) -> Option<i64> {
        match self.text.len() - self.at {
            0 => return Some(0),
            1 => return self.is_at(b'Z').then_some(0),
            2 => return None,
            _ => {}
        }
        let sign = if self.is_at(b'+') {
            -1
        } else if self.is_at(b'-') {
            1
        } else {
            return None;
        };
        self.at += 1;
        let mut offset = self.two(0, 23)? as i64 * S::HOUR;
        let mut rest = self.text.len() - self.at;
        if rest == 3 {
            self.skip(b':')?;
            rest = 2;
        }
        match rest {
            0 => {}
            2 => offset += self.two(0, 59)? as i64 * S::MINUTE,
            _ => return None,
        }
        Some(sign * offset)
    }

    /// The instant that the literal spells, read part by part.
    #[inline(always)]
    fn parts<S: LiteralScale>(&mut self) -> Option<i64> {
        let year = self.year()?;
        if !self.has_part()? {
            return S::of_year(year, 0);
        }
        self.skip(b'-')?;
        if S::HAS_WEEKS && self.is_at(b'W') {
            return self.week::<S>(year);
        }
        let is_leap = is_leap_year(year);
        let month = self.two(1, 12)?;
        let mut offset = days_before_month(month, is_leap) as i64 * S::DAY;
        if !self.has_part()? {
            return S::of_year(year, offset);
        }
        self.skip(b'-')?;
        offset += (self.two(1, days_in_month(month, is_leap))? - 1) as i64 * S::DAY;
        if !self.has_part()? {
            return S::of_year(year, offset);
        }
        if !self.is_at(b'T') && !self.is_at(b' ') {
            return None;
        }
        self.at += 1;
        offset += self.two(0, 23)? as i64 * S::HOUR;
        if !self.has_part()? {
            return S::of_year(year, offset);
        }
        self.skip(b':')?;
        offset += self.two(0, 59)? as i64 * S::MINUTE;
        if !self.has_part()? {
            return S::of_year(year, offset);
        }
        self.skip(b':')?;
        offset += self.two(0, 59)? as i64 * S::SECOND;
        self.end::<S>(year, offset)
    }

    /// The rest of a literal after its seconds, which are `offset` instants
    /// from the start of the year.
    #[inline(always)]
    fn end<S: LiteralScale>(&mut self, year: i32, mut offset: i64) -> Option<i64> {
        if self.skip(b'.').is_some() {
            offset += self.fraction::<S>()?;
            for _ in 0..S::DROPPED {
                if digit(self.text.get(self.at)).is_none() {
                    break;
                }
                self.at += 1;
            }
        }
        offset += self.zone::<S>()?;
        S::of_year(year, offset)
    }

    /// `parseIsoWeekFloor`: the rest of a literal at its `W`.
    #[cold]
    fn week<S: LiteralScale>(&mut self, year: i32) -> Option<i64> {
        self.at += 1;
        let week = self.two(1, weeks_of_year(year))?;
        let mut days = iso_year_day_offset(year) + (week - 1) * 7;
        if !self.is_at(b'-') {
            return S::of_year(year, days as i64 * S::DAY);
        }
        self.at += 1;
        let day = digit(self.text.get(self.at)).filter(|day| (1..=7).contains(day))?;
        self.at += 1;
        days += day - 1;
        let mut offset = days as i64 * S::DAY;
        if self.is_at(b'T') || self.is_at(b' ') {
            self.at += 1;
            offset += self.two(0, 23)? as i64 * S::HOUR;
            if self.has_part()? {
                self.skip(b':')?;
                offset += self.two(0, 59)? as i64 * S::MINUTE;
                if self.has_part()? {
                    self.skip(b':')?;
                    offset += self.two(0, 59)? as i64 * S::SECOND;
                    if self.skip(b'.').is_some() {
                        offset += self.fraction::<S>()?;
                    }
                }
            }
        }
        S::of_year(year, offset)
    }
}

/// `TimestampDriver.parseFloorLiteral`: the instant a literal spells, without
/// the digits the precision does not hold.
#[inline]
pub fn parse_literal<S: LiteralScale>(text: impl Chars) -> Option<i64> {
    let mut literal = Literal { text, at: 0 };
    match literal.full_time() {
        Some((year, seconds)) => literal.end::<S>(year, seconds * S::SECOND),
        None => literal.parts::<S>(),
    }
}

/// The ranges of a [`Literal`].
impl<C: Chars> Literal<C> {
    /// The digits to the end of the text, in instants, and the instants that
    /// share them. Digits the precision does not hold do not count.
    fn shared_fraction<S: LiteralScale>(&self) -> Option<(i64, i64)> {
        let count = self.text.len() - self.at;
        // Java has no tenth power of 9 digits to scale by
        if count > S::DIGITS + S::DROPPED || count == 0 && S::DIGITS == 9 {
            return None;
        }
        let (mut value, mut width) = (0, 1);
        for at in 0..count.max(S::DIGITS) {
            let digit = if at < count {
                digit(self.text.at(self.at + at))? as i64
            } else {
                width *= 10;
                0
            };
            if at < S::DIGITS {
                value = value * 10 + digit;
            }
        }
        Some((value, width))
    }

    /// The time of a day after its first two units: the instants from
    /// midnight, and how many share it.
    fn shared_time<S: LiteralScale>(&mut self) -> Option<(i64, i64)> {
        let mut from = self.two(0, 23)? as i64 * S::HOUR;
        if !self.has_part()? {
            return Some((from, S::HOUR));
        }
        self.skip(b':')?;
        from += self.two(0, 59)? as i64 * S::MINUTE;
        if !self.has_part()? {
            return Some((from, S::MINUTE));
        }
        self.skip(b':')?;
        from += self.two(0, 59)? as i64 * S::SECOND;
        if self.skip(b'.').is_some() {
            let (fraction, width) = self.shared_fraction::<S>()?;
            return Some((from + fraction, width));
        }
        (self.at == self.text.len()).then_some((from, S::SECOND))
    }

    /// `parseIsoWeekInterval`, from the `W` on: the instants from the start of
    /// the year, and how many share the week, the day or the time.
    fn shared_week<S: LiteralScale>(&mut self, year: i32) -> Option<(i64, i64)> {
        self.at += 1;
        let week = self.two(1, weeks_of_year(year))?;
        let days = iso_year_day_offset(year) + (week - 1) * 7;
        let mut from = days as i64 * S::DAY;
        let end = self.text.len();
        if self.at == end {
            return Some((from, 7 * S::DAY));
        }
        self.skip(b'-')?;
        let day = digit(self.text.get(self.at)).filter(|day| (1..=7).contains(day))?;
        self.at += 1;
        from += (day - 1) as i64 * S::DAY;
        if self.at == end {
            return Some((from, S::DAY));
        }
        self.skip(b'T').or_else(|| self.skip(b' '))?;
        let (time, width) = self.shared_time::<S>()?;
        Some((from + time, width))
    }
}

/// `TimestampDriver.parseInterval`: the first and the last instant that share
/// the parts a text spells, from the year to a fraction of the second, with no
/// zone.
pub fn parse_shared<S: LiteralScale>(text: impl Chars) -> Option<[i64; 2]> {
    let mut literal = Literal { text, at: 0 };
    let year = literal.year()?;
    let is_leap = is_leap_year(year);
    let (from, width) = shared_parts::<S>(&mut literal, year, is_leap)?;
    let first = S::bounded_year_start(year).wrapping_add(from);
    Some([first, first.wrapping_add(width - 1)])
}

fn shared_parts<S: LiteralScale>(
    literal: &mut Literal<impl Chars>,
    year: i32,
    is_leap: bool,
) -> Option<(i64, i64)> {
    if !literal.has_part()? {
        return Some((0, (365 + is_leap as i64) * S::DAY));
    }
    literal.skip(b'-')?;
    if literal.is_at(b'W') {
        return literal.shared_week::<S>(year);
    }
    let month = literal.two(1, 12)?;
    let from = days_before_month(month, is_leap) as i64 * S::DAY;
    let days = days_in_month(month, is_leap);
    if !literal.has_part()? {
        return Some((from, days as i64 * S::DAY));
    }
    literal.skip(b'-')?;
    let from = from + (literal.two(1, days)? - 1) as i64 * S::DAY;
    if !literal.has_part()? {
        return Some((from, S::DAY));
    }
    literal.skip(b'T')?;
    let (time, width) = literal.shared_time::<S>()?;
    Some((from + time, width))
}

/// `SqlUtil.IMPLICIT_CAST_FORMATS`.
const POSTGRES_PATTERNS: [&str; 3] = ["y-MM-dd z", "y-MM-dd HH:mm:ss.Sz", "y-MM-dd HH:mm:ssz"];

/// The PostgreSQL dates with the name of a zone that an implicit conversion
/// reads.
pub struct PostgresDates {
    parsers: [Parser<Millis>; POSTGRES_PATTERNS.len()],
    locale: Arc<Locale>,
}

static POSTGRES_DATES: OnceLock<PostgresDates> = OnceLock::new();

/// The parsers of PostgreSQL dates, once Java registered its zones.
pub fn postgres_dates() -> KernelResult<&'static PostgresDates> {
    if let Some(dates) = POSTGRES_DATES.get() {
        return Ok(dates);
    }
    let years = Years { century: first_year_of_century()?, millennium: 0 };
    let dates = PostgresDates {
        parsers: POSTGRES_PATTERNS
            .map(|pattern| Parser::new(&Pattern::of(pattern, Precision::Millis), years)),
        locale: locale(ENGLISH)?,
    };
    Ok(POSTGRES_DATES.get_or_init(|| dates))
}

impl PostgresDates {
    /// `SqlUtil.parsePGDate`: the DATE a text is.
    fn parse(&self, text: impl Chars) -> Option<i64> {
        self.parsers
            .iter()
            .map(|parser| parser.parse::<_, 1>(&[text], &self.locale)[0])
            .find(|&date| date != LONG_NULL)
    }
}

/// `DateFormatUtils.UTC_FORMAT`.
const UTC_PATTERN: &str = "yyyy-MM-ddTHH:mm:ss.SSSz";

/// The dates a cast of a SYMBOL reads, `DateFormatUtils.parseUTCDate`: written
/// in full, and to the millisecond.
pub struct UtcDates {
    parser: Parser<Millis>,
    locale: Arc<Locale>,
}

static UTC_DATES: OnceLock<UtcDates> = OnceLock::new();

/// The parser of the dates of symbols, once Java registered its zones.
pub fn utc_dates() -> KernelResult<&'static UtcDates> {
    if let Some(dates) = UTC_DATES.get() {
        return Ok(dates);
    }
    // the pattern has all four digits of the year
    let years = Years { century: 0, millennium: 0 };
    let dates = UtcDates {
        parser: Parser::new(&Pattern::of(UTC_PATTERN, Precision::Millis), years),
        locale: locale(ENGLISH)?,
    };
    Ok(UTC_DATES.get_or_init(|| dates))
}

impl UtcDates {
    /// The DATE a text is, NULL for one that is none.
    pub fn parse(&self, text: impl Chars) -> i64 {
        self.parser.parse::<_, 1>(&[text], &self.locale)[0]
    }
}

/// A text of either encoding, whose bytes a parser reads as characters, as
/// Java's does.
pub trait Text: Chars {
    fn parse_postgres(self, dates: &PostgresDates) -> Option<i64>;
}

impl Text for &[[u8; 2]] {
    #[cold]
    fn parse_postgres(self, dates: &PostgresDates) -> Option<i64> {
        dates.parse(self)
    }
}

/// The units of a VARCHAR that a conversion decodes on the stack.
const STACK_UNITS: usize = 128;

impl Text for &[u8] {
    /// Reads the bytes, and what they decode to when they are more than ASCII:
    /// the name of a zone may be.
    #[cold]
    fn parse_postgres(self, dates: &PostgresDates) -> Option<i64> {
        if let Some(date) = dates.parse(self) {
            return Some(date);
        }
        if self.is_ascii() {
            return None;
        }
        let mut stack = [[0; 2]; STACK_UNITS];
        let mut heap = Vec::new();
        let units = if self.len() <= STACK_UNITS {
            &mut stack[..]
        } else {
            heap.resize(self.len(), [0; 2]);
            &mut heap[..]
        };
        let count = decode(self, units)?;
        dates.parse(&units[..count])
    }
}

/// `TimestampDriver.parseImplicitCast`: a number of instants, a literal, or a
/// PostgreSQL date.
#[inline]
pub fn parse_implicit<S: LiteralScale>(text: impl Text, dates: &PostgresDates) -> Option<i64> {
    parse_long(text)
        .or_else(|| parse_literal::<S>(text))
        .or_else(|| text.parse_postgres(dates).and_then(S::of_millis))
}

/// `ComparedInstant.extractYear`: the first four digits in a row within the
/// first ten characters, or -1.
#[inline(always)]
fn year_of(text: impl Chars) -> i32 {
    let mut year = 0;
    let mut count = 0;
    for at in 0..text.len().min(10) {
        match digit(text.at(at)) {
            Some(digit) => {
                year = year * 10 + digit;
                count += 1;
                if count == 4 {
                    return year;
                }
            }
            None => (year, count) = (0, 0),
        }
    }
    -1
}

/// `ComparedInstant.isNanoText`: whether the text has a digit finer than
/// microseconds, in a year the nanoseconds hold a part of.
#[inline(always)]
fn is_nano_text(text: impl Chars, year: i32) -> bool {
    if !(1677..=2262).contains(&year) {
        return false;
    }
    let len = text.len();
    // the digits after the last dot are at the end, or have a zone after them
    for at in (0..len).rev() {
        let unit = text.at(at);
        if is(unit, b'.') {
            return at + 7 < len && (at + 1..at + 8).all(|at| digit(text.at(at)).is_some());
        }
        if is(unit, b' ') || is(unit, b'T') {
            return false;
        }
    }
    false
}

/// What a text that a comparison or an IN reads spells.
#[derive(Copy, Clone, Debug, PartialEq, Eq)]
pub enum Spelled {
    /// The instant of a timestamp literal; `None` when the precision that
    /// reads it cannot hold it.
    Literal(Option<Bounds>),
    /// The instant an implicit conversion reads from any other text.
    Instant(i64),
    /// No instant.
    Other,
}

/// `ComparedInstant.ofText`: the instant that a text a comparison compares
/// with values of the precision `S` spells, at that precision. The text reads
/// at the precision it has, or, when it is no literal, as an implicit
/// conversion reads it.
#[inline]
pub fn parse_compared<S: LiteralScale>(text: impl Text, dates: &PostgresDates) -> Spelled {
    let year = year_of(text);
    let nanos = if is_nano_text(text, year) {
        match parse_literal::<Nanos>(text) {
            Some(instant) => return Spelled::Literal(S::bounds(instant, Precision::Nanos)),
            // the nanoseconds hold only a part of their first and last years
            None => !matches!(year, 1677 | 2262),
        }
    } else {
        false
    };
    if !nanos {
        if let Some(instant) = parse_literal::<Micros>(text) {
            return Spelled::Literal(S::bounds(instant, Precision::Micros));
        }
    }
    parse_implicit::<S>(text, dates).map_or(Spelled::Other, Spelled::Instant)
}

/// The instants around the one a text spells, see [`parse_compared`].
#[inline]
pub fn parse_bounds<S: LiteralScale>(text: impl Text, dates: &PostgresDates) -> Option<Bounds> {
    match parse_compared::<S>(text, dates) {
        Spelled::Literal(bounds) => bounds,
        Spelled::Instant(instant) => Some(Bounds::at(instant)),
        Spelled::Other => None,
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    /// Checks that a text reads the same at once and part by part, in both
    /// encodings.
    fn check(text: &[u16]) {
        fn check<S: LiteralScale>(text: impl Chars, units: &[u16]) {
            let expected = Literal { text, at: 0 }.parts::<S>();
            let shown = String::from_utf16_lossy(units);
            assert_eq!(parse_literal::<S>(text), expected, "{shown:?}");
        }
        let units: Vec<[u8; 2]> = text.iter().map(|unit| unit.to_le_bytes()).collect();
        check::<Millis>(&units[..], text);
        check::<Micros>(&units[..], text);
        check::<Nanos>(&units[..], text);
        if text.iter().all(|&unit| unit < 0x100) {
            let bytes: Vec<u8> = text.iter().map(|&unit| unit as u8).collect();
            check::<Micros>(&bytes[..], text);
        }
    }

    fn units(text: &str) -> Vec<u16> {
        text.encode_utf16().collect()
    }

    #[test]
    fn a_full_time_reads_as_its_parts_do() {
        for text in [
            "2024-02-29T10:30:59",
            "2024-02-29 23:59:59.123456Z",
            "1969-12-31T00:00:00.123456789+01:30",
            "0000-01-01T00:00:00",
            "9999-10-30T19:09:49.9",
            "2023-02-28T10:30:5",
        ] {
            let text = units(text);
            // every other unit at each place, and units whose low byte is a
            // digit or a separator
            for at in 0..text.len() {
                for unit in (0..0x100).chain([0x130, 0x139, 0x12D, 0x13A, 0x154, 0xFF10]) {
                    let mut text = text.clone();
                    text[at] = unit;
                    check(&text);
                }
                check(&text[..at]);
            }
        }
    }

    #[test]
    fn a_full_time_has_the_ranges_of_its_parts() {
        let mut literal = Literal { text: &b"2024-02-29T10:30:59.5"[..], at: 0 };
        let seconds = 59 * 86_400 + 10 * 3_600 + 30 * 60 + 59;
        assert_eq!(literal.full_time(), Some((2024, seconds)));
        assert_eq!(literal.at, 19);
        for year in [1600, 1677, 1900, 1969, 1970, 2000, 2023, 2024, 2262] {
            for month in 0..=13 {
                for day in 0..=32 {
                    check(&units(&format!("{year}-{month:02}-{day:02}T01:02:03.5")));
                }
            }
        }
        for number in 0..100 {
            check(&units(&format!("2024-02-29T{number:02}:00:00")));
            check(&units(&format!("2024-02-29T00:{number:02}:00")));
            check(&units(&format!("2024-02-29T00:00:{number:02}")));
        }
    }
}
