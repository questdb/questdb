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

//! The text of an IN over instants when it changes from row to row: the
//! instant it spells, or the ranges of a tick expression,
//! `IntervalUtils.parseTickExpr`.
//!
//! A tick expression is a date with as many parts as it needs, or a list of
//! dates, and what follows it: `[2024-01-[01..05],$today]T09:[00,30]`, a zone
//! after `@`, days of the week or an exchange after `#`, a duration after `;`.
//! Its lists expand to texts without lists, each of which spells one range.
//!
//! [`Ticks`] keeps the order in which Java expands, filters, shifts and unites
//! the ranges, for it shows in the result: a union before a shift moves a block
//! by the offsets at its two ends.
//!
//! The expansions build their texts at the end of one buffer, which holds the
//! texts they build them from below, see [`Span`]. No row allocates once the
//! buffers grew to the longest expression.

use std::collections::TryReserveError;
use std::sync::{Arc, OnceLock};

use crate::allocator::{AcVec, QdbAllocator};
use crate::kernel::error::{KernelError, KernelResult};
use crate::kernel::expr::errors::{Fault, RowError};
use crate::kernel::expr::ops::kernels::splat;
use crate::kernel::expr::ops::text::number::inconvertible_text;
use crate::kernel::expr::ops::text::text_arg;
use crate::kernel::expr::ops::text::utf::decode;
use crate::kernel::expr::ops::time::arith::add;
use crate::kernel::expr::ops::time::calendar::{Micros, Nanos, Unit, LONG_NULL};
use crate::kernel::expr::ops::time::literal::{
    parse_compared, parse_literal, parse_shared, postgres_dates, Bounds, LiteralScale,
    PostgresDates, Spelled, Text,
};
use crate::kernel::expr::ops::time::locale::{
    first_year_of_century, locale, tick_calendars, Locale, ParserScale, TickCalendar,
    TickCalendars, ZoneRef, ENGLISH,
};
use crate::kernel::expr::ops::time::number::{digit, is, parse_int, parse_long, Chars};
use crate::kernel::expr::ops::time::parse::{Parser, Years};
use crate::kernel::expr::ops::time::pattern::{Pattern, PatternScale, Precision};
use crate::kernel::expr::ops::time::print::ROWS;
use crate::kernel::expr::ops::time::scalar::{
    day_of_week, days_in_month, is_leap_year, Millis, Scale,
};
use crate::kernel::expr::ops::time::texts::{rescale, CastScale};
use crate::kernel::expr::ops::time::zone::ZoneFn;
use crate::kernel::expr::ops::time::zones::ZoneUnit;
use crate::kernel::expr::ops::time::{imm, timestamp_arg};
use crate::kernel::expr::ops::Family;
use crate::kernel::expr::prepared::{
    PrepareFn, Prepared, PreparedKernel, Preparer, SetupArgs, SetupCx,
};
use crate::kernel::expr::program::{Context, RawInstr};
use crate::kernel::expr::registry::{Args, Conversion, Cx, Op};
use crate::kernel::expr::types::{tag, SqlType};
use crate::kernel::expr::vector::{PerRow, Vector};
use crate::kernel::expr::view::{Encoding, Utf16, Utf8, View};

pub(in crate::kernel::expr::ops) const FAMILY: Family = Family::new(resolve);

/// Why a text has no ranges.
#[derive(Debug)]
enum Rejected {
    /// The evaluation ends.
    Kernel(KernelError),
    /// The text spells no range.
    Malformed,
    /// The text spells an instant that the nanoseconds cannot hold.
    Instant(RowError),
}

impl From<KernelError> for Rejected {
    fn from(error: KernelError) -> Self {
        Self::Kernel(error)
    }
}

impl From<TryReserveError> for Rejected {
    fn from(error: TryReserveError) -> Self {
        Self::Kernel(error.into())
    }
}

type Parsed<T> = Result<T, Rejected>;

/// `value`, unless the text is malformed.
fn spelled<T>(value: Option<T>) -> Parsed<T> {
    value.ok_or(Rejected::Malformed)
}

type Units = [[u8; 2]];

/// The place of a text in the buffer of an expansion.
#[derive(Copy, Clone)]
struct Span {
    from: usize,
    to: usize,
}

impl Span {
    fn len(self) -> usize {
        self.to - self.from
    }

    fn part(self, from: usize, to: usize) -> Self {
        Self { from: self.from + from, to: self.from + to }
    }

    fn after(self, from: usize) -> Self {
        self.part(from, self.len())
    }
}

/// A timestamp type whose tick expressions the parser reads.
trait TickScale: ZoneUnit + LiteralScale + PatternScale + ParserScale + CastScale {
    /// The formats of `parseAnyFormat`, which read a date before a duration,
    /// in the order Java tries them.
    fn formats() -> KernelResult<&'static Formats<Self>>;
}

/// The parsers of [`TickScale::formats`].
struct Formats<S> {
    parsers: Vec<Parser<S>>,
    locale: Arc<Locale>,
}

/// The formats of either timestamp. The first one has digits only the
/// nanoseconds hold.
const FORMATS: [&str; 12] = [
    "yyyy-MM-ddTHH:mm:ss.SSSUUUNNNz",
    "y-MM-dd HH:mm:ss.SSSz",
    "yyyy-MM-ddTHH:mm:ss.Sz",
    "yyyy-MM-ddTHH:mm:ss.SSSUUUz",
    "yyyy-MM-ddTHH:mm:ssz",
    "yyyy-MM-ddTHH:mm:ss.SSz",
    "yyyy-MM-ddTHH:mm:ss.SSSz",
    "yyyy-MM-ddTHH",
    "yyyy-MM-dd",
    "YYYY-Www",
    "yyyy-MM",
    "yyyy",
];

impl<S: PatternScale + ParserScale> Formats<S> {
    fn new(patterns: &[&str]) -> KernelResult<Self> {
        let years = Years { century: first_year_of_century()?, millennium: 0 };
        Ok(Self {
            parsers: patterns
                .iter()
                .map(|pattern| Parser::new(&Pattern::of(pattern, S::PRECISION), years))
                .collect(),
            locale: locale(ENGLISH)?,
        })
    }

    /// `parseAnyFormat`.
    fn parse(&self, text: &Units) -> Option<i64> {
        self.parsers
            .iter()
            .map(|parser| parser.parse::<_, 1>(&[text], &self.locale)[0])
            .find(|&instant| instant != LONG_NULL)
    }
}

macro_rules! tick_scale {
    ($scale:ty, $formats:expr) => {
        impl TickScale for $scale {
            fn formats() -> KernelResult<&'static Formats<Self>> {
                static FORMATS_OF: OnceLock<Formats<$scale>> = OnceLock::new();
                if let Some(formats) = FORMATS_OF.get() {
                    return Ok(formats);
                }
                let formats = Formats::new($formats)?;
                Ok(FORMATS_OF.get_or_init(|| formats))
            }
        }
    };
}

tick_scale!(Micros, &FORMATS[1..]);
tick_scale!(Nanos, &FORMATS);

/// What reads the tick expressions of a server.
struct Settings {
    /// The names of the zones after `@`.
    locale: Arc<Locale>,
    calendars: Arc<TickCalendars>,
    /// The nested lists of an expression, at most.
    max_depth: usize,
    /// The ranges an expansion adds before it unites them.
    merge_threshold: usize,
    /// The ranges it may have then, at most.
    max_ranges: usize,
    /// The type whose values a number spells.
    epoch: SqlType,
}

/// The buffers of a parser.
struct Buffers {
    /// The texts of the expansion that runs, each after the ones it reads.
    text: AcVec<[u8; 2]>,
    ranges: AcVec<[i64; 2]>,
}

/// The ranges and the days that one expression may go through, at most, which
/// bounds the time and the memory that the text of a row takes.
const MAX_STEPS: usize = if cfg!(test) { 1 << 12 } else { 1 << 24 };

/// `IntervalUtils.PendingDayFilter`: the ranges that the merges of an expansion
/// unite, and the filter it still owes the ranges it adds.
#[derive(Copy, Clone, Default)]
struct Merge {
    /// The days of the week the filter keeps, or 0 when none is pending. Only
    /// one that keeps or drops whole ranges is ever pending.
    days: u8,
    /// The ranges below passed the filter.
    filtered: usize,
    /// The merges unite the ranges from here on.
    base: usize,
    /// The count of the ranges after the last union.
    united: usize,
}

const MONDAY: u8 = 1;
const WORKDAYS: u8 = 0b001_1111;
const WEEKEND: u8 = 0b110_0000;
const DAY_NAMES: [&[u8]; 7] = [
    b"monday",
    b"tuesday",
    b"wednesday",
    b"thursday",
    b"friday",
    b"saturday",
    b"sunday",
];

/// `Chars.isAsciiWhitespace`.
fn is_blank(unit: u16) -> bool {
    b" \t\n\r\x0c".iter().any(|&blank| is(unit, blank))
}

fn is_digit(unit: u16) -> bool {
    digit(unit).is_some()
}

/// The unit at `at`, or 0 past the end.
fn peek(text: &Units, at: usize) -> u16 {
    Chars::get(text, at)
}

/// Whether `text` is `name`, which is in lower case, in either case.
fn is_name(text: &Units, name: &[u8]) -> bool {
    text.len() == name.len()
        && name
            .iter()
            .enumerate()
            .all(|(at, &c)| is(text.at(at) | 32, c))
}

fn find(text: &Units, c: u8) -> Option<usize> {
    text.iter().position(|&unit| unit == [c, 0])
}

/// The place of the first unit outside of brackets that `stop` accepts.
fn find_outside(text: &Units, stop: impl Fn(u16) -> bool) -> Option<usize> {
    let mut depth = 0i32;
    for at in 0..text.len() {
        let unit = text.at(at);
        if is(unit, b'[') {
            depth += 1;
        } else if is(unit, b']') {
            depth -= 1;
        } else if depth == 0 && stop(unit) {
            return Some(at);
        }
    }
    None
}

/// `findTimezoneMarker`: the last `@` outside of brackets and before the
/// duration.
fn find_zone(text: &Units) -> Option<usize> {
    let end = find_outside(text, |unit| is(unit, b';')).unwrap_or(text.len());
    let mut depth = 0i32;
    for at in (0..end).rev() {
        let unit = text.at(at);
        if is(unit, b']') {
            depth += 1;
        } else if is(unit, b'[') {
            depth -= 1;
        } else if depth == 0 && is(unit, b'@') {
            return Some(at);
        }
    }
    None
}

/// The bracket that closes the one at `open`.
fn find_closing(text: &Units, open: usize) -> Option<usize> {
    let mut depth = 0i32;
    for at in open..text.len() {
        let unit = text.at(at);
        if is(unit, b'[') {
            depth += 1;
        } else if is(unit, b']') {
            depth -= 1;
            if depth == 0 {
                return Some(at);
            }
        }
    }
    None
}

/// `isDateList`: whether the bracket a text starts with holds dates, and not
/// the values of a part of one.
fn is_date_list(text: &Units) -> bool {
    let Some(close) = find_closing(text, 0) else {
        return true;
    };
    let next = peek(text, close + 1);
    close + 1 == text.len() || is(next, b'T') || is(next, b';') || is(next, b'@') || is_blank(next)
}

/// `hasDatePrecision`: whether a date has a day.
fn has_day(date: &Units) -> bool {
    date.iter()
        .filter(|&&unit| unit == [b'-', 0])
        .nth(1)
        .is_some()
}

/// Whether a text has the start of a time: a `T` before a digit.
fn has_time(text: &Units) -> bool {
    text.windows(2)
        .any(|pair| pair[0] == [b'T', 0] && is_digit(u16::from_le_bytes(pair[1])))
}

/// `parseMonthLevelDate`: the year, the month and its days that a date spells
/// which has nothing else.
fn parse_month(date: &Units) -> Option<(i32, i32, i32)> {
    let hyphen = find(date, b'-').filter(|&at| at > 0)?;
    if has_day(date) {
        return None;
    }
    let year = parse_int(&date[..hyphen])?;
    let month = parse_int(&date[hyphen + 1..]).filter(|month| (1..=12).contains(month))?;
    Some((year, month, days_in_month(month, is_leap_year(year))))
}

/// `parseDayFilter`: a bit for each day of the week, from Monday.
fn parse_days(text: &Units) -> Option<u8> {
    if is_name(text, b"wd") || is_name(text, b"workday") {
        return Some(WORKDAYS);
    }
    if is_name(text, b"weekend") {
        return Some(WEEKEND);
    }
    let mut days = 0;
    for name in text
        .split(|&unit| unit == [b',', 0])
        .filter(|name| !name.is_empty())
    {
        let is_day = |day: &&[u8]| is_name(name, day) || is_name(name, &day[..3]);
        days |= MONDAY << DAY_NAMES.iter().position(is_day)?;
    }
    (days != 0).then_some(days)
}

/// `hasSubPrecisionDigits`: whether an expression has a digit finer than
/// microseconds, and only years that the nanoseconds hold.
fn has_nanos(text: &Units) -> bool {
    let mut has_nanos = false;
    // whether a number would be a year, and the nesting of the list it is in
    let mut is_year = true;
    let mut years_depth = 0;
    let mut depth = 0i32;
    // the digits after a dot, and those of another number
    let mut fraction = None;
    let mut digits = 0;
    let mut at = 0;
    while at < text.len() {
        let unit = text.at(at);
        if is_digit(unit) {
            match &mut fraction {
                None => digits += 1,
                Some(count) => {
                    *count += 1;
                    has_nanos |= *count > 6 && !is(unit, b'0');
                }
            }
            at += 1;
            continue;
        }
        if is_year && digits >= 3 && is_beyond_nanos(text, at - digits, at) {
            return false;
        }
        fraction = is(unit, b'.').then_some(0);
        if is(unit, b'[') {
            depth += 1;
            if is_year {
                years_depth = depth;
            }
        } else if is(unit, b']') {
            depth -= 1;
            years_depth = years_depth.min(depth);
            is_year = false;
        } else if is(unit, b',') {
            is_year = depth <= years_depth;
        } else if is(unit, b'.') && is(peek(text, at + 1), b'.') && depth <= years_depth {
            is_year = true;
            fraction = None;
            at += 1;
        } else if !is_blank(unit) && (!is(unit, b'-') && !is(unit, b'+') || digits > 0) {
            is_year = false;
        }
        digits = 0;
        at += 1;
    }
    has_nanos
}

/// `isBeyondNanoRange`: whether the digits of a year spell one that the
/// nanoseconds do not hold every instant of.
fn is_beyond_nanos(text: &Units, mut from: usize, to: usize) -> bool {
    if from > 0 && (is(text.at(from - 1), b'-') || is(text.at(from - 1), b'+')) {
        from -= 1;
    }
    to - from >= 4 && !matches!(parse_int(&text[from..to]), Some(1678..=2261))
}

/// The start of the day of an instant, or the smallest value when the day starts
/// before it.
fn start_of_day<S: Scale>(instant: i64) -> i64 {
    instant.saturating_sub(instant.rem_euclid(S::DAY))
}

/// The day of the week of an instant, from 0 for Monday.
fn weekday<S: Scale>(instant: i64) -> i32 {
    day_of_week(instant.div_euclid(S::DAY)) - 1
}

/// `TimestampDriver.add`, `None` for a character that is no unit.
fn add_units<S: Unit>(instant: i64, unit: u16, count: i32) -> Option<i64> {
    let unit = u8::try_from(unit)
        .ok()
        .filter(|unit| b"yMwdhmsTun".contains(unit))?;
    let sum = add::<S>(unit, splat(instant), splat(count)).as_array()[0];
    (sum != LONG_NULL).then_some(sum)
}

/// `addDuration`: an instant after the numbers with units of a duration, such
/// as `1h30m`.
fn add_duration<S: Unit>(mut instant: i64, duration: &Units) -> Option<i64> {
    let mut start = 0;
    for at in 0..duration.len() {
        let unit = duration.at(at);
        let is_sign = at == start && (is(unit, b'-') || is(unit, b'+'));
        if is_sign || is_digit(unit) || is(unit, b'_') {
            continue;
        }
        let count = parse_int(&duration[start..at])?;
        instant = add_units::<S>(instant, unit, count)?;
        start = at + 1;
    }
    (start == duration.len()).then_some(instant)
}

/// `addBusinessDays`: the instant so many days later that are no days of a
/// weekend, `None` when the type cannot hold it.
fn add_business_days<S: Scale>(instant: i64, count: i32) -> Option<i64> {
    if count == 0 {
        return Some(instant);
    }
    let weekday = weekday::<S>(instant) as i64;
    // a weekend counts as the business day before it, or after it backwards
    let from = match (weekday > 4, count > 0) {
        (false, _) => weekday,
        (true, true) => 4,
        (true, false) => 7,
    };
    let business = if from == 7 { 5 } else { from } + count as i64;
    let days = business.div_euclid(5) * 7 + business.rem_euclid(5) - weekday;
    instant.checked_add(days.checked_mul(S::DAY)?)
}

/// `DateExpressionEvaluator.evaluate`: the instant of an expression such as
/// `$today + 3bd`. Java does not look at its first character.
fn evaluate<S: Unit + Scale>(expression: &Units, now: i64) -> Option<i64> {
    let blanks_from = |from: usize| {
        let blanks = expression
            .get(from..)?
            .iter()
            .take_while(|&&unit| unit == [b' ', 0]);
        Some(from + blanks.count())
    };
    let is_sign = |unit| is(unit, b'-') || is(unit, b'+');
    let len = expression.len();
    let end = (1..len)
        .find(|&at| is(expression.at(at), b' ') || is_sign(expression.at(at)))
        .unwrap_or(len);
    let name = expression.get(1..end)?;
    let day = <S as Scale>::DAY;
    let day_from_now = |days: i64| start_of_day::<S>(now.wrapping_add(days * day));
    let base = if is_name(name, b"now") {
        now
    } else if is_name(name, b"today") {
        day_from_now(0)
    } else if is_name(name, b"tomorrow") {
        day_from_now(1)
    } else if is_name(name, b"yesterday") {
        day_from_now(-1)
    } else {
        return None;
    };
    let sign = blanks_from(end)?;
    if sign == len {
        return Some(base);
    }
    if !is_sign(expression.at(sign)) {
        return None;
    }
    let from = blanks_from(sign + 1)?;
    let is_number = |at: &usize| is_digit(expression.at(*at)) || is(expression.at(*at), b'_');
    let to = (from..len).find(|at| !is_number(at)).unwrap_or(len);
    let count = parse_int(&expression[from..to])?;
    let count = if is(expression.at(sign), b'-') {
        -count
    } else {
        count
    };
    let unit = &expression[blanks_from(to)?..];
    if is_name(unit, b"bd") {
        return add_business_days::<S>(base, count);
    }
    match unit {
        // Java takes either case of the day only
        [[b'D', 0]] => add_units::<S>(base, b'd' as u16, count),
        [unit] => add_units::<S>(base, u16::from_le_bytes(*unit), count),
        _ => None,
    }
}

/// A range that repeats.
struct Repeated {
    range: [i64; 2],
    count: i32,
    period: i32,
    unit: u8,
}

/// `parseRange`: the range from a date on, or up to it, that a duration spans.
fn parse_span<S: TickScale>(date: &Units, duration: &Units) -> Parsed<[i64; 2]> {
    let from = match parse_shared::<S>(date) {
        Some([first, _]) => first,
        None => spelled(S::formats()?.parse(date))?,
    };
    let to = spelled(add_duration::<S>(from, duration))?;
    Ok(if to >= from {
        [from, to.wrapping_sub(1)]
    } else {
        [to, from.wrapping_sub(1)]
    })
}

/// `parseIntervalSuffix`: the range a text without lists spells. A number is
/// one of values of the type `epoch` when it is the whole text.
fn parse_range<S: TickScale>(text: &Units, epoch: Option<SqlType>) -> Parsed<Repeated> {
    let mut parts = text.split(|&unit| unit == [b';', 0]);
    let date = parts.next().unwrap_or_default();
    let once = |range| Repeated { range, count: 1, period: 0, unit: 0 };
    match [parts.next(), parts.next(), parts.next(), parts.next()] {
        [None, ..] => {
            if let Some(range) = parse_shared::<S>(date) {
                return Ok(once(range));
            }
            if let Some(instant) = parse_literal::<S>(date) {
                return Ok(once([instant; 2]));
            }
            let epoch = spelled(epoch)?;
            let instant = spelled(parse_long(date))?;
            let instant = rescale(instant, epoch, S::TYPE).map_err(Rejected::Instant)?;
            Ok(once([instant; 2]))
        }
        [Some(duration), None, ..] => Ok(once(parse_span::<S>(date, duration)?)),
        [Some(duration), Some(period), Some(count), None] => {
            let (unit, period) = spelled(period.split_last())?;
            let period = spelled(parse_int(period))?;
            let count = spelled(parse_int(count).filter(|&count| count > 0))?;
            let range = parse_span::<S>(date, duration)?;
            let unit = u8::try_from(u16::from_le_bytes(*unit)).ok();
            let unit = spelled(unit.filter(|unit| b"yMhmsd".contains(unit)))?;
            // Java packs the count into 24 bits
            Ok(Repeated { range, count: count & 0xff_ffff, period, unit })
        }
        _ => Err(Rejected::Malformed),
    }
}

/// An expansion of a tick expression to ranges of the timestamp type `S`.
struct Ticks<'a, S> {
    settings: &'a Settings,
    /// The instant of `$now`.
    now: i64,
    buffers: &'a mut Buffers,
    merge: Merge,
    /// The steps left of [`MAX_STEPS`].
    steps: usize,
    scale: std::marker::PhantomData<S>,
}

impl<'a, S: TickScale> Ticks<'a, S> {
    fn new(settings: &'a Settings, now: i64, buffers: &'a mut Buffers) -> Self {
        Self {
            settings,
            now,
            buffers,
            merge: Merge::default(),
            steps: MAX_STEPS,
            scale: std::marker::PhantomData,
        }
    }

    fn units(&self, span: Span) -> &Units {
        &self.buffers.text[span.from..span.to]
    }

    fn unit(&self, at: usize) -> u16 {
        u16::from_le_bytes(self.buffers.text[at])
    }

    /// The end of the texts, where the next one starts.
    fn end(&self) -> usize {
        self.buffers.text.len()
    }

    /// The text from `from` to the end of the texts.
    fn since(&self, from: usize) -> Span {
        Span { from, to: self.end() }
    }

    fn truncate(&mut self, end: usize) {
        self.buffers.text.truncate(end);
    }

    fn put(&mut self, span: Span) -> Parsed<()> {
        let end = self.end();
        self.buffers.text.resize(end + span.len(), [0; 2])?;
        self.buffers.text.copy_within(span.from..span.to, end);
        Ok(())
    }

    fn put_ascii(&mut self, text: &[u8]) -> Parsed<()> {
        for &c in text {
            self.buffers.text.push([c, 0])?;
        }
        Ok(())
    }

    /// `appendPaddedInt`: a number that is not negative, with zeros before it
    /// up to `width` digits.
    fn put_number(&mut self, value: i32, width: usize) -> Parsed<()> {
        let mut digits = [b'0'; 10];
        let mut at = digits.len();
        let mut rest = value;
        while rest > 0 || at == digits.len() {
            at -= 1;
            digits[at] = b'0' + (rest % 10) as u8;
            rest /= 10;
        }
        self.put_ascii(&digits[at.min(digits.len() - width)..])
    }

    fn put_day(&mut self, (year, month, day): (i32, i32, i32)) -> Parsed<()> {
        self.put_number(year, 4)?;
        self.put_ascii(b"-")?;
        self.put_number(month, 2)?;
        self.put_ascii(b"-")?;
        self.put_number(day, 2)
    }

    /// `appendDate` and `appendDateTime`.
    fn put_instant(&mut self, instant: i64, has_time: bool) -> Parsed<()> {
        const UNITS: usize = 64;
        let printer = S::printer()?;
        let mut text = [[0; 2]; UNITS];
        if printer.stride() > UNITS {
            return Err(KernelError::invalid("the text of an instant is too long").into());
        }
        let lengths: [u32; ROWS] = printer.fill::<Utf16>(&[instant], &mut text);
        let text = &text[..lengths[0] as usize];
        let date = find(text, b'T').unwrap_or(text.len());
        let text = if has_time { text } else { &text[..date] };
        Ok(self.buffers.text.extend_from_slice(text)?)
    }

    /// The part of `span` without the blanks around it.
    fn trim(&self, mut span: Span) -> Span {
        while span.from < span.to && is_blank(self.unit(span.from)) {
            span.from += 1;
        }
        while span.from < span.to && is_blank(self.unit(span.to - 1)) {
            span.to -= 1;
        }
        span
    }

    /// The end of `from..to` without the blanks it starts with.
    fn skip_blanks(&self, mut from: usize, to: usize) -> usize {
        while from < to && is_blank(self.unit(from)) {
            from += 1;
        }
        from
    }

    /// The number at `at`, and the place after it.
    fn number(&self, at: usize, to: usize) -> Parsed<(i32, usize)> {
        let end = (at..to).find(|&at| !is_digit(self.unit(at))).unwrap_or(to);
        Ok((
            spelled(parse_int(self.units(Span { from: at, to: end })))?,
            end,
        ))
    }

    /// `parseTickExpr` of a text without digits finer than the type.
    fn expand(&mut self, whole: Span) -> Parsed<()> {
        let mut text = Span {
            from: self.skip_blanks(whole.from, whole.to),
            ..whole
        };
        let mut is_whole = text.from == whole.from;
        let (days, calendar) = match self.filter_of(text)? {
            None => (0, None),
            Some((at, end)) => {
                let filter = self.day_filter(text.part(at + 1, end))?;
                let from = self.end();
                self.put(text.part(0, at))?;
                self.put(text.after(end))?;
                text = self.since(from);
                is_whole = true;
                filter
            }
        };
        let first = peek(self.units(text), 0);
        if is(first, b'[') && is_date_list(self.units(text)) {
            // a duration moves the ends of the sessions of a calendar
            let duration = calendar.and_then(|_| find(self.units(text), b';'));
            self.expand_list(text.part(0, duration.unwrap_or(text.len())), days)?;
            return self.finish_list(text, calendar);
        }
        let date = if is(first, b'$') {
            Some(self.variable_end(text)?)
        } else if is_digit(first) {
            self.imprecise_date_end(text)
        } else {
            None
        };
        if let Some(date) = date {
            let from = self.end();
            self.put_ascii(b"[")?;
            self.put(text.part(0, date))?;
            self.put_ascii(b"]")?;
            self.put(text.after(date))?;
            let list = self.since(from);
            self.expand_list(list, days)?;
            return self.finish_list(list, calendar);
        }
        let units = self.units(text);
        let duration = find_outside(units, |unit| is(unit, b';'));
        let end = duration.unwrap_or(text.len());
        let has_brackets = find(&units[..end], b'[').is_some();
        let zone_at = find_zone(&units[..end]);
        let zone = zone_at.map(|at| text.part(at + 1, end));
        let date_end = zone_at.unwrap_or(end);
        let has_day = has_day(&units[..date_end]);
        let parsed = match (zone_at.is_some(), duration.is_some() && calendar.is_none()) {
            (true, true) => {
                let from = self.end();
                self.put(text.part(0, date_end))?;
                self.put(text.after(end))?;
                self.since(from)
            }
            (_, false) => text.part(0, date_end),
            (false, true) => text,
        };
        is_whole &= parsed.len() == text.len();
        if !has_brackets {
            self.add(parsed, is_whole)?;
            if days != 0 {
                self.filter_days(0, days, has_day)?;
            }
            if let Some(zone) = zone {
                self.convert_to_utc(0, zone)?;
            }
            if let Some(calendar) = calendar {
                self.filter_sessions(calendar, 0, duration.map(|at| text.after(at + 1)))?;
            }
            if zone.is_some() || calendar.is_some() {
                self.unite(0);
            }
            return Ok(());
        }
        self.merge = Merge {
            days: if has_day { days } else { 0 },
            ..Merge::default()
        };
        let sink = self.end();
        let has_times =
            self.expand_brackets(parsed, parsed.from, parsed.from + date_end, sink, 0, zone)?;
        if days != 0 {
            if self.merge.days != 0 {
                self.finish_filter()?;
            } else {
                self.filter_days(0, days, has_day)?;
            }
        }
        if let Some(zone) = zone.filter(|_| !has_times) {
            self.convert_to_utc(0, zone)?;
        }
        if let Some(calendar) = calendar {
            self.filter_sessions(calendar, 0, duration.map(|at| text.after(at + 1)))?;
        }
        self.unite_all()
    }

    /// `findDayFilterMarker`: the place of the `#` of an expression, and of
    /// the end of its filter.
    fn filter_of(&self, text: Span) -> Parsed<Option<(usize, usize)>> {
        let units = self.units(text);
        let marker = find_outside(units, |unit| is(unit, b'#') || is(unit, b';'));
        Ok(marker.filter(|&at| is(units.at(at), b'#')).map(|at| {
            let end = find(&units[at..], b';').map_or(units.len(), |end| at + end);
            (at, end)
        }))
    }

    /// The days or the exchange a filter names.
    fn day_filter(&self, filter: Span) -> Parsed<(u8, Option<&'a TickCalendar>)> {
        let filter = self.units(filter);
        match self.settings.calendars.find(filter) {
            Some(calendar) => Ok((0, Some(calendar))),
            None => Ok((spelled(parse_days(filter))?, None)),
        }
    }

    /// The end of a date variable, or of a range of them, and what follows it.
    fn variable_end(&self, text: Span) -> Parsed<usize> {
        let units = self.units(text);
        for at in 0..units.len() {
            let unit = units.at(at);
            if is(unit, b',') {
                // a list needs brackets
                return Err(Rejected::Malformed);
            }
            if is(unit, b'@') || is(unit, b';') || is(unit, b'T') && is_digit(peek(units, at + 1)) {
                return Ok(at);
            }
        }
        Ok(units.len())
    }

    /// The end of a date without a day that a time or a duration follows.
    fn imprecise_date_end(&self, text: Span) -> Option<usize> {
        let units = self.units(text);
        for at in 0..units.len().saturating_sub(1) {
            let (unit, next) = (units.at(at), units.at(at + 1));
            if is(unit, b'[') {
                return None;
            }
            if is(unit, b';') || is(unit, b'T') && (is_digit(next) || is(next, b'[')) {
                return (!has_day(&units[..at])).then_some(at);
            }
        }
        None
    }

    /// What follows the expansion of the list of a whole expression.
    fn finish_list(&mut self, text: Span, calendar: Option<&TickCalendar>) -> Parsed<()> {
        if let Some(calendar) = calendar {
            let duration = find(self.units(text), b';').map(|at| text.after(at + 1));
            self.filter_sessions(calendar, 0, duration)?;
        }
        self.unite_all()
    }

    /// `mergeAndValidateIntervals`.
    fn unite_all(&mut self) -> Parsed<()> {
        if self.buffers.ranges.len() > 1 {
            self.unite(0);
        }
        self.check_count(0)
    }

    /// Counts a range or a day, and more for one with a long text.
    fn step(&mut self, units: usize) -> Parsed<()> {
        self.steps = spelled(self.steps.checked_sub(1 + units / 64))?;
        Ok(())
    }

    fn check_count(&self, from: usize) -> Parsed<()> {
        if self.buffers.ranges.len() - from > self.settings.max_ranges.max(1) {
            Err(Rejected::Malformed)
        } else {
            Ok(())
        }
    }

    /// `parseExpandedInterval`: adds the range of a text without lists.
    fn add(&mut self, text: Span, is_whole: bool) -> Parsed<()> {
        self.step(text.len())?;
        let epoch = is_whole.then_some(self.settings.epoch);
        let Repeated { range, count, period, unit } = parse_range::<S>(self.units(text), epoch)?;
        self.buffers.ranges.push(range)?;
        if count < 2 {
            return Ok(());
        }
        let times = count - 1;
        if matches!(unit, b'y' | b'M') {
            let shifted = |by: i32| {
                range.map(|instant| add::<S>(unit, splat(instant), splat(by)).as_array()[0])
            };
            let mut start = 0;
            if period < 0 {
                start = period.wrapping_mul(times);
                if let Some(last) = self.buffers.ranges.last_mut() {
                    *last = shifted(start);
                }
            }
            let step = period.wrapping_abs();
            for time in 1..=times {
                self.append(shifted(start.wrapping_add(step.wrapping_mul(time))))?;
            }
            return Ok(());
        }
        let width = match unit {
            b'd' => <S as Scale>::DAY,
            b'h' => <S as Scale>::HOUR,
            b'm' => <S as Scale>::MINUTE,
            _ => <S as Scale>::SECOND,
        };
        let mut step = (period as i64).wrapping_mul(width);
        let mut range = range;
        if step < 0 {
            range = range.map(|bound| bound.wrapping_add(step.wrapping_mul(times as i64)));
            if let Some(last) = self.buffers.ranges.last_mut() {
                *last = range;
            }
            step = step.wrapping_neg();
        }
        for _ in 0..times {
            range = range.map(|bound| bound.wrapping_add(step));
            self.append(range)?;
        }
        Ok(())
    }

    /// `append`: adds a range, to the last one when they touch.
    fn append(&mut self, range: [i64; 2]) -> Parsed<()> {
        self.step(0)?;
        match self.buffers.ranges.last_mut() {
            Some(last) if last[1].wrapping_add(1) >= range[0] => last[1] = range[1],
            _ => self.buffers.ranges.push(range)?,
        }
        Ok(())
    }

    /// `unionBracketExpandedIntervals`: sorts the ranges from `from` on, and
    /// joins those that overlap or touch.
    fn unite(&mut self, from: usize) {
        let ranges = &mut self.buffers.ranges[from..];
        ranges.sort_unstable();
        let mut count = 0;
        for at in 0..ranges.len() {
            let range = ranges[at];
            if count > 0 && range[0] <= ranges[count - 1][1].saturating_add(1) {
                let last = &mut ranges[count - 1][1];
                *last = range[1].max(*last);
            } else {
                ranges[count] = range;
                count += 1;
            }
        }
        self.buffers.ranges.truncate(from + count);
    }

    /// Whether the ranges since the last union are enough for another one.
    fn is_merge_due(&self) -> bool {
        self.buffers.ranges.len() >= self.merge.united + self.settings.merge_threshold
    }

    /// `mergeIncrementally`: unites the ranges of the merge.
    fn merge_ranges(&mut self) -> Parsed<()> {
        self.finish_filter()?;
        self.unite(self.merge.base);
        self.note_union();
        self.check_count(self.merge.base)
    }

    fn note_union(&mut self) {
        self.merge.united = self.buffers.ranges.len();
        self.merge.filtered = self.merge.united;
    }

    /// Runs the pending filter on the ranges added since it ran.
    fn finish_filter(&mut self) -> Parsed<()> {
        if self.merge.days != 0 && self.merge.filtered < self.buffers.ranges.len() {
            self.filter_days(self.merge.filtered, self.merge.days, true)?;
        }
        self.merge.filtered = self.buffers.ranges.len();
        Ok(())
    }

    /// `applyDayFilter`: keeps the ranges from `from` on that start on one of
    /// the days `days`. A range of more days breaks into those, unless
    /// `is_whole`.
    fn filter_days(&mut self, from: usize, days: u8, is_whole: bool) -> Parsed<()> {
        let day = <S as Scale>::DAY;
        // the smallest value is NULL, which has no weekday
        let is_kept = |instant| instant != LONG_NULL && days >> weekday::<S>(instant) & 1 != 0;
        let count = self.buffers.ranges.len();
        for at in from..count {
            let range = self.buffers.ranges[at];
            let [first, last] = range.map(start_of_day::<S>);
            if is_whole || first == last {
                if is_kept(range[0]) {
                    self.buffers.ranges.push(range)?;
                }
                continue;
            }
            if first == LONG_NULL {
                continue;
            }
            let mut start = first;
            while start <= last {
                self.step(0)?;
                if is_kept(start) {
                    self.buffers
                        .ranges
                        .push([start, start.wrapping_add(day - 1)])?;
                }
                let Some(next) = start.checked_add(day) else {
                    break;
                };
                start = next;
            }
        }
        self.keep_from(from, count);
        Ok(())
    }

    /// Replaces the ranges `from..to` by those after them.
    fn keep_from(&mut self, from: usize, to: usize) {
        let ranges = &mut self.buffers.ranges;
        let count = ranges.len() - to;
        ranges.copy_within(to.., from);
        ranges.truncate(from + count);
    }

    /// `applyTimezoneToIntervals`: the instants of the local times of a zone.
    /// A range that starts at a time the zone skips moves later by the time
    /// from the start of the gap to its own start, and one that only ends at
    /// such a time ends later by that of its end.
    fn convert_to_utc(&mut self, from: usize, zone: Span) -> Parsed<()> {
        let zone = self.settings.locale.zone::<S>(self.units(zone));
        let zone = spelled(zone)?;
        for range in &mut self.buffers.ranges[from..] {
            match zone {
                ZoneRef::Fixed(offset) => *range = range.map(|bound| bound.wrapping_sub(offset)),
                ZoneRef::Rules(zone) => {
                    let gap = |bound: i64| bound.wrapping_sub(zone.at(ZoneFn::ToGapStart, bound));
                    let [mut first, mut last] = *range;
                    let shift = match gap(first) {
                        0 => gap(last),
                        shift => {
                            first = first.wrapping_add(shift);
                            shift
                        }
                    };
                    last = last.wrapping_add(shift);
                    *range = [first, last].map(|bound| zone.at(ZoneFn::ToUtc, bound));
                }
            }
        }
        Ok(())
    }

    /// `applyExchangeFilterAndDuration`: the parts of the ranges from `from`
    /// on within the sessions of an exchange, each longer by `duration`.
    fn filter_sessions(
        &mut self,
        calendar: &TickCalendar,
        from: usize,
        duration: Option<Span>,
    ) -> Parsed<()> {
        if from < self.buffers.ranges.len() && !calendar.sessions.is_empty() {
            self.unite(from);
            self.intersect(&calendar.sessions, from)?;
        }
        if let Some(duration) = duration {
            for at in from..self.buffers.ranges.len() {
                let last = self.buffers.ranges[at][1];
                let last = add_duration::<S>(last, self.units(duration));
                self.buffers.ranges[at][1] = spelled(last)?;
            }
        }
        Ok(())
    }

    /// `applyTickCalendarFilter`.
    fn intersect(&mut self, sessions: &[[i64; 2]], from: usize) -> Parsed<()> {
        let unit = <S as Unit>::MICRO;
        let count = self.buffers.ranges.len();
        let first = self.buffers.ranges[from][0] / unit;
        let mut session = sessions.partition_point(|session| session[1] < first);
        let mut range = from;
        while range < count && session < sessions.len() {
            let [a_first, a_last] = self.buffers.ranges[range];
            let [start, end] = sessions[session];
            // the nanoseconds of the last microsecond belong to the session
            let (b_first, b_last) = (
                start.wrapping_mul(unit),
                end.wrapping_mul(unit).wrapping_add(unit - 1),
            );
            if a_last < b_first {
                range += 1;
                continue;
            }
            if a_first > b_last {
                session += 1;
                continue;
            }
            if a_last < b_last {
                range += 1;
            } else {
                session += 1;
            }
            let both = [a_first.max(b_first), a_last.min(b_last)];
            if self.buffers.ranges.len() == count {
                self.buffers.ranges.push(both)?;
            } else {
                self.append(both)?;
            }
        }
        self.keep_from(from, count);
        Ok(())
    }

    /// `expandBracketsRecursive`: adds the ranges of the text that the units
    /// from `sink` to the end of the texts start, and those of `text` from `at`
    /// on go on, for each value of the lists before `date_end`. Returns whether
    /// one of them is a list of times, which are in UTC then.
    ///
    /// The numbers of a list fill the parts of the date up with zeros. `zone`
    /// is the zone of the times of a list that name none.
    fn expand_brackets(
        &mut self,
        text: Span,
        at: usize,
        date_end: usize,
        sink: usize,
        depth: usize,
        zone: Option<Span>,
    ) -> Parsed<bool> {
        if depth > self.settings.max_depth {
            return Err(Rejected::Malformed);
        }
        let start = self.end();
        let bracket = (at..date_end).find(|&at| is(self.unit(at), b'['));
        let Some(bracket) = bracket else {
            let rest = Span { from: at, to: text.to };
            if !self.expand_month(rest, sink)? {
                self.put(rest)?;
                self.add(self.since(sink), true)?;
            }
            self.truncate(start);
            return Ok(false);
        };
        self.put(Span { from: at, to: bracket })?;
        let prefix = self.end();
        let close = find_closing(self.units(Span { from: bracket, to: date_end }), 0);
        let close = bracket + spelled(close)?;
        let list = Span { from: bracket + 1, to: close };
        let is_time = prefix > sink && is(self.unit(prefix - 1), b'T');
        if find(self.units(list), b':').is_some() {
            let date = Span { from: sink, to: prefix.max(sink + 1) - 1 };
            // a time belongs to each day of a date without one
            let month = if prefix > start + 1 && is_time {
                parse_month(self.units(date))
            } else {
                None
            };
            if let Some((year, month, days)) = month {
                for day in 1..=days {
                    self.truncate(start);
                    self.put_day((year, month, day))?;
                    self.put_ascii(b"T")?;
                    self.expand_times(text, list, sink, zone)?;
                }
            } else {
                self.expand_times(text, list, sink, zone)?;
            }
            self.truncate(start);
            return Ok(true);
        }
        let width = self.pad_width(self.since(sink));
        let mut has_times = false;
        let mut is_empty = true;
        let mut at = self.skip_blanks(list.from, list.to);
        while at < list.to {
            let (first, end) = self.number(at, list.to)?;
            if is_time && first >= 100 {
                // a time without a colon
                return Err(Rejected::Malformed);
            }
            at = self.skip_blanks(end, list.to);
            let mut last = first;
            if at + 1 < list.to && is(self.unit(at), b'.') && is(self.unit(at + 1), b'.') {
                let (number, end) = self.number(self.skip_blanks(at + 2, list.to), list.to)?;
                last = number;
                at = self.skip_blanks(end, list.to);
            }
            if last < first {
                return Err(Rejected::Malformed);
            }
            for value in first..=last {
                self.put_number(value, width)?;
                has_times |=
                    self.expand_brackets(text, close + 1, date_end, sink, depth + 1, zone)?;
                self.truncate(prefix);
                if self.is_merge_due() {
                    self.merge_ranges()?;
                }
            }
            is_empty = false;
            if at < list.to {
                if !is(self.unit(at), b',') {
                    return Err(Rejected::Malformed);
                }
                at = self.skip_blanks(at + 1, list.to);
            }
        }
        if is_empty {
            return Err(Rejected::Malformed);
        }
        let count = self.buffers.ranges.len();
        if depth == 0
            && self.merge.days == 0
            && count > self.merge.united
            && count >= self.merge.base + self.settings.merge_threshold
        {
            self.merge_ranges()?;
        }
        self.truncate(start);
        Ok(has_times)
    }

    /// `determinePadWidth`: the digits of the part of a date that follows.
    fn pad_width(&self, date: Span) -> usize {
        let date = self.units(date);
        if date.is_empty() || find(date, b'.').is_some() {
            return 0;
        }
        if find(date, b'T').is_some() || find(date, b' ').is_some() {
            return 2;
        }
        match date.iter().rposition(|&unit| unit == [b'W', 0]) {
            // the day of a week has one digit
            Some(week) if week + 1 < date.len() => 1,
            _ => 2,
        }
    }

    /// `expandImpreciseDateInBracket`: adds the ranges that `rest`, a time or a
    /// duration, spells after each day of the month from `sink` on; `false`
    /// when that is no month, or `rest` neither.
    fn expand_month(&mut self, rest: Span, sink: usize) -> Parsed<bool> {
        let units = self.units(rest);
        let first = peek(units, 0);
        if !is(first, b';') && !(is(first, b'T') && is_digit(peek(units, 1))) {
            return Ok(false);
        }
        let Some((year, month, days)) = parse_month(self.units(self.since(sink))) else {
            return Ok(false);
        };
        for day in 1..=days {
            self.truncate(sink);
            self.put_day((year, month, day))?;
            self.put(rest)?;
            self.add(self.since(sink), true)?;
        }
        Ok(true)
    }

    /// `expandTimeListBracket`: adds the ranges of the date from `sink` on with
    /// each time of `list`, a part of `text`, whose rest follows the time.
    fn expand_times(
        &mut self,
        text: Span,
        list: Span,
        sink: usize,
        zone: Option<Span>,
    ) -> Parsed<()> {
        let prefix = self.end();
        let suffix = Span { from: list.to + 1, to: text.to };
        let has_brackets = find(self.units(suffix), b'[').is_some();
        let mut at = self.skip_blanks(list.from, list.to);
        while at < list.to {
            let rest = Span { from: at, to: list.to };
            let end = find(self.units(rest), b',').map_or(list.to, |end| at + end);
            let time = self.trim(Span { from: at, to: end });
            if time.len() == 0 || find(self.units(time), b'[').is_some() {
                return Err(Rejected::Malformed);
            }
            let marker = find(self.units(time), b'@');
            let own_zone = marker.map(|at| time.after(at + 1));
            let active = own_zone.or(zone);
            if has_brackets && active.is_some() {
                // the filter must not move the ranges the zone shifts
                self.finish_filter()?;
            }
            let count = self.buffers.ranges.len();
            self.put(time.part(0, marker.unwrap_or(time.len())))?;
            self.put(suffix)?;
            let whole = self.since(sink);
            if has_brackets {
                let date_end = find(self.units(whole), b';').map_or(whole.to, |at| sink + at);
                let Merge { base, united, .. } = self.merge;
                if active.is_some() {
                    (self.merge.base, self.merge.united) = (count, count);
                }
                let inherited = if own_zone.is_some() { None } else { zone };
                self.expand_brackets(whole, sink, date_end, whole.to, 0, inherited)?;
                if active.is_some() {
                    (self.merge.base, self.merge.united) = (base, united);
                }
            } else {
                self.add(whole, true)?;
            }
            if let Some(zone) = active {
                self.convert_to_utc(count, zone)?;
            }
            if has_brackets && self.is_merge_due() {
                self.merge_ranges()?;
            }
            self.truncate(prefix);
            at = self.skip_blanks(end + 1, list.to);
        }
        Ok(())
    }

    /// `expandDateList`: adds the ranges of each date of the list that `text`
    /// starts with, each with what follows the list.
    fn expand_list(&mut self, text: Span, days: u8) -> Parsed<()> {
        let close = spelled(find_closing(self.units(text), 0))?;
        let list = text.part(1, close);
        if self.skip_blanks(list.from, list.to) == list.to {
            return Err(Rejected::Malformed);
        }
        let suffix = Suffix::of(self, text.after(close + 1));
        self.merge = Merge::default();
        let mut at = self.skip_blanks(list.from, list.to);
        loop {
            let rest = Span { from: at, to: list.to };
            let end = find_outside(self.units(rest), |unit| is(unit, b','));
            let end = end.map_or(list.to, |end| at + end);
            let element = self.trim(Span { from: at, to: end });
            if element.len() == 0 {
                return Err(Rejected::Malformed);
            }
            let top = self.end();
            if is(self.unit(element.from), b'$') {
                self.expand_variable(element, &suffix, days)?;
            } else {
                self.expand_element(element, &suffix, days)?;
            }
            self.truncate(top);
            if end == list.to {
                return Ok(());
            }
            at = end + 1;
        }
    }

    /// Adds the ranges of an element of a list that starts with a variable.
    fn expand_variable(&mut self, element: Span, suffix: &Suffix, days: u8) -> Parsed<()> {
        let units = self.units(element);
        let is_marker = |unit: &[u8; 2]| *unit == [b'@', 0] || *unit == [b'#', 0];
        let end = units.iter().position(is_marker).unwrap_or(units.len());
        // a dot at the end of the element is no range
        let dot = find(&units[..end.min(units.len() - 1)], b'.');
        if let Some(dot) = dot {
            return self.expand_days(element, dot, suffix, days);
        }
        let instant = spelled(evaluate::<S>(&units[..end], self.now))?;
        let from = self.end();
        self.put_instant(instant, instant != start_of_day::<S>(instant))?;
        self.put(element.after(end))?;
        self.expand_element(self.since(from), suffix, days)
    }

    /// `expandDateVariableRange`: adds the ranges of each day from one
    /// expression to another, or the one range between them when both have a
    /// time.
    fn expand_days(&mut self, element: Span, dot: usize, suffix: &Suffix, days: u8) -> Parsed<()> {
        let units = self.units(element);
        let to = spelled(units.get(dot + 2..))?;
        let is_marker = |unit: &[u8; 2]| *unit == [b'@', 0] || *unit == [b'#', 0];
        let end = to
            .iter()
            .position(is_marker)
            .map_or(units.len(), |at| dot + 2 + at);
        let first = self.trim(element.part(0, dot));
        let last = self.trim(element.part(dot + 2, end));
        if last.len() == 0 {
            return Err(Rejected::Malformed);
        }
        let start = spelled(evaluate::<S>(self.units(first), self.now))?;
        let stop = spelled(evaluate::<S>(self.units(last), self.now))?;
        if start > stop {
            return Err(Rejected::Malformed);
        }
        let (first_day, last_day) = (start_of_day::<S>(start), start_of_day::<S>(stop));
        let rest = element.after(end);
        if start != first_day && stop != last_day {
            let count = self.buffers.ranges.len();
            self.buffers.ranges.push([start, stop])?;
            if days != 0 {
                self.filter_days(count, days, true)?;
            }
            let own_zone = find_zone(self.units(rest)).map(|at| rest.after(at + 1));
            if let Some(zone) = own_zone.or(suffix.zone) {
                self.convert_to_utc(count, zone)?;
            }
            return Ok(());
        }
        let units = self.units(last);
        let is_business = units.len() > 1 && is_name(&units[units.len() - 2..], b"bd");
        let mut day = first_day;
        while day <= last_day {
            self.step(0)?;
            if !is_business || weekday::<S>(day) < 5 {
                let from = self.end();
                self.put_instant(day, false)?;
                self.put(rest)?;
                self.expand_day(self.since(from), suffix, days)?;
                self.truncate(from);
            }
            let Some(next) = day.checked_add(<S as Scale>::DAY) else {
                break;
            };
            day = next;
        }
        Ok(())
    }

    /// The parts of an element: the end of its date, its zone, and the days or
    /// the calendar that filter it.
    fn parts_of(&self, element: Span) -> Parsed<Element<'a>> {
        let units = self.units(element);
        let marker = find(units, b'#');
        let (days, calendar) = match marker {
            Some(at) => self.day_filter(element.after(at + 1))?,
            None => (0, None),
        };
        let end = marker.unwrap_or(units.len());
        let zone_at = find_zone(&units[..end]);
        Ok(Element {
            date: element.part(0, zone_at.unwrap_or(end)),
            zone: zone_at.map(|at| element.part(at + 1, end)),
            days,
            calendar,
        })
    }

    /// Adds the ranges of a day of [`Ticks::expand_days`].
    fn expand_day(&mut self, element: Span, suffix: &Suffix, days: u8) -> Parsed<()> {
        let mut parts = self.parts_of(element)?;
        // Java takes the filter of a day for a part of its zone
        parts.zone = parts.zone.map(|zone| Span { to: element.to, ..zone });
        let from = self.end();
        self.put(parts.date)?;
        self.put_suffix(suffix, suffix.text.from, parts.calendar.is_some())?;
        self.finish_element(self.since(from), &parts, suffix, days, true)?;
        // Java counts the ranges of all days, not those since the last union
        if self.buffers.ranges.len() >= self.settings.merge_threshold {
            self.unite(0);
            self.note_union();
            self.check_count(0)?;
        }
        Ok(())
    }

    /// Adds the ranges of an element of a list, a date with what follows the
    /// list. A date without a day stands for each of its days when a time or a
    /// duration does.
    fn expand_element(&mut self, element: Span, suffix: &Suffix, days: u8) -> Parsed<()> {
        let mut parts = self.parts_of(element)?;
        let has_own_time = has_time(self.units(parts.date));
        let is_split = !has_own_time && (suffix.has_time || suffix.duration.is_some());
        if is_split && !has_day(self.units(parts.date)) {
            parts.date = self.with_days(parts.date)?;
        }
        let has_day = has_day(self.units(parts.date));
        let from = self.end();
        self.put(parts.date)?;
        let start = if has_own_time {
            suffix.time_end
        } else {
            suffix.text.from
        };
        self.put_suffix(suffix, start, parts.calendar.is_some())?;
        self.finish_element(self.since(from), &parts, suffix, days, has_day)?;
        if self.is_merge_due() {
            self.unite(0);
            self.note_union();
            self.check_count(0)?;
        }
        Ok(())
    }

    /// A date with a list of the days of its month, or of the months of its
    /// year; the same date when it has a list already.
    fn with_days(&mut self, date: Span) -> Parsed<Span> {
        let units = self.units(date);
        if find(units, b'[').is_some() {
            return Ok(date);
        }
        let from = self.end();
        match find(units, b'-') {
            None => {
                self.put(date)?;
                self.put_ascii(b"-[01..12]")?;
            }
            Some(0) => return Ok(date),
            Some(_) => {
                let (_, _, days) = spelled(parse_month(units))?;
                self.put(date)?;
                self.put_ascii(b"-[01..")?;
                self.put_number(days, 2)?;
                self.put_ascii(b"]")?;
            }
        }
        Ok(self.since(from))
    }

    /// Puts what follows a list from `start` on without its zone, and without
    /// its duration when a calendar filters the element.
    fn put_suffix(&mut self, suffix: &Suffix, start: usize, has_calendar: bool) -> Parsed<()> {
        let end = match suffix.duration {
            Some(at) if has_calendar => at,
            _ => suffix.text.to,
        };
        let Some(zone) = suffix.zone else {
            return self.put(Span { from: start.min(end), to: end });
        };
        if start < zone.from - 1 {
            self.put(Span { from: start, to: zone.from - 1 })?;
        }
        if zone.to < end {
            self.put(Span { from: zone.to, to: end })?;
        }
        Ok(())
    }

    /// Adds the ranges of `text`, an element with what follows its list, and
    /// applies its filter, its zone and its calendar, or those of the list.
    /// `has_day` says whether its date has a day.
    fn finish_element(
        &mut self,
        text: Span,
        parts: &Element,
        suffix: &Suffix,
        days: u8,
        has_day: bool,
    ) -> Parsed<()> {
        let days = match (parts.calendar, parts.days) {
            (Some(_), _) => 0,
            (None, 0) => days,
            (None, days) => days,
        };
        let mut zone = parts.zone.or(suffix.zone);
        let count = self.buffers.ranges.len();
        let has_brackets = find(self.units(text), b'[').is_some();
        if has_brackets {
            let date_end = find(self.units(text), b';').map_or(text.to, |at| text.from + at);
            // a filter, a zone and a calendar change the ranges of this
            // element alone, so that none may join those before it
            let has_own_ranges =
                zone.is_some() || parts.calendar.is_some() || days != 0 && !has_day;
            let united = self.merge.united;
            self.merge.days = if has_day { days } else { 0 };
            self.merge.filtered = count;
            if has_own_ranges {
                (self.merge.base, self.merge.united) = (count, count);
            }
            let sink = self.end();
            if self.expand_brackets(text, text.from, date_end, sink, 0, zone)? {
                zone = None;
            }
            if has_own_ranges {
                (self.merge.base, self.merge.united) = (0, united);
            }
        } else {
            self.add(text, true)?;
        }
        if days != 0 {
            if has_brackets && self.merge.days != 0 {
                self.finish_filter()?;
            } else {
                self.filter_days(count, days, has_day)?;
            }
        }
        if let Some(zone) = zone {
            self.convert_to_utc(count, zone)?;
        }
        if let Some(calendar) = parts.calendar {
            let duration = suffix
                .duration
                .map(|at| Span { from: at + 1, to: suffix.text.to });
            self.filter_sessions(calendar, count, duration)?;
        }
        Ok(())
    }
}

/// The parts of an element of a list of dates.
struct Element<'a> {
    date: Span,
    zone: Option<Span>,
    /// The days of the week its own filter keeps, or 0.
    days: u8,
    calendar: Option<&'a TickCalendar>,
}

/// What follows a list of dates.
struct Suffix {
    text: Span,
    /// Whether it starts with a time.
    has_time: bool,
    /// The end of what starts with a `T`, which an element with a time of its
    /// own does not take.
    time_end: usize,
    zone: Option<Span>,
    /// The place of the first `;`.
    duration: Option<usize>,
}

impl Suffix {
    fn of<S: TickScale>(ticks: &Ticks<S>, text: Span) -> Self {
        let units = ticks.units(text);
        let place = |at: Option<usize>| at.map(|at| text.from + at);
        let is_time = is(peek(units, 0), b'T');
        let is_end = |unit: &[u8; 2]| *unit == [b';', 0] || *unit == [b'@', 0];
        let time_end = if is_time {
            place(units.iter().position(is_end)).unwrap_or(text.to)
        } else {
            text.from
        };
        let zone = find_zone(units).map(|at| {
            let end = find(&units[at..], b';').map_or(units.len(), |end| at + end);
            text.part(at + 1, end)
        });
        Self {
            text,
            has_time: is_time && (is_digit(peek(units, 1)) || is(peek(units, 1), b'[')),
            time_end,
            zone,
            duration: place(find(units, b';')),
        }
    }
}

/// `IntervalUtils.parseTickExpr` of the text in the buffers, which it replaces
/// by its ranges, ascending ones that do not overlap. An expression with
/// digits finer than microseconds expands in nanoseconds, and holds the
/// microseconds within its ranges.
fn parse_ticks<S: TickScale>(settings: &Settings, now: i64, buffers: &mut Buffers) -> Parsed<()> {
    let whole = Span { from: 0, to: buffers.text.len() };
    if <S as LiteralScale>::PRECISION == Precision::Micros && has_nanos(&buffers.text) {
        let now = spelled(now.checked_mul(Nanos::MICRO))?;
        Ticks::<Nanos>::new(settings, now, buffers).expand(whole)?;
        let mut count = 0;
        for at in 0..buffers.ranges.len() {
            let [first, last] = buffers.ranges[at];
            let bounds = |instant| <Micros as LiteralScale>::bounds(instant, Precision::Nanos);
            let (Some(first), Some(last)) = (bounds(first), bounds(last)) else {
                return Err(Rejected::Malformed);
            };
            if first.ceil <= last.floor {
                buffers.ranges[count] = [first.ceil, last.floor];
                count += 1;
            }
        }
        buffers.ranges.truncate(count);
        return Ok(());
    }
    Ticks::<S>::new(settings, now, buffers).expand(whole)
}

/// Whether `text` has a date variable, `DateExpressionEvaluator.isDateVariable`
/// at any place.
fn has_variable(text: &Units) -> bool {
    let names: [&[u8]; 4] = [b"now", b"today", b"tomorrow", b"yesterday"];
    let is_variable = |at: usize| {
        names.iter().any(|name| {
            let Some(rest) = text.get(at + 1..).filter(|rest| rest.len() >= name.len()) else {
                return false;
            };
            let next = rest.get(name.len()..).unwrap_or_default();
            let is_letter = matches!(next.first(), Some([b'A'..=b'Z' | b'a'..=b'z', 0]));
            // the time that a digit after a T starts is no part of the name
            let is_time = matches!(next.first(), Some([b'T' | b't', 0])) && is_digit(peek(next, 1));
            is_name(&rest[..name.len()], name) && (!is_letter || is_time)
        })
    };
    (0..text.len()).any(|at| is(text.at(at), b'$') && is_variable(at))
}

/// A precision a key of an IN has: that of the text it compares with, `Ticks`
/// the timestamp type its ranges have.
trait KeyScale: LiteralScale {
    type Ticks: TickScale;
}

impl KeyScale for Millis {
    type Ticks = Micros;
}

impl KeyScale for Micros {
    type Ticks = Micros;
}

impl KeyScale for Nanos {
    type Ticks = Nanos;
}

/// What an IN takes the text of a row for.
#[derive(Copy, Clone, PartialEq, Eq)]
enum Role {
    /// The only element: the ranges the text spells, a literal too. Text that
    /// spells none holds no instant.
    Intervals,
    /// An element of a list: the instant the text spells, or ranges without
    /// date variables. Text that spells none fails, or stands for NULL when it
    /// is lenient.
    Element { is_lenient: bool },
}

/// The kernel of an IN over the text of each row, a text of `E` over a key of
/// the precision `K`.
struct TextSearch<K, E> {
    settings: Settings,
    dates: &'static PostgresDates,
    role: Role,
    now: i64,
    /// The type of the text.
    source: SqlType,
    position: i64,
    types: std::marker::PhantomData<fn(K, E)>,
}

impl<K, E> TextSearch<K, E>
where
    K: KeyScale,
    E: Encoding,
    for<'a> &'a [E::Unit]: Text,
{
    /// `IntervalSearch.parseIntervals` and `parseElement`: replaces the ranges
    /// by those of `text`, `IntervalSearch.addInstant` for the text of an
    /// instant.
    fn search(&self, text: &[E::Unit], buffers: &mut Buffers) -> Parsed<()> {
        buffers.ranges.clear();
        let spelling = parse_compared::<K>(text, self.dates);
        let bounds = match spelling {
            Spelled::Literal(_) if self.role == Role::Intervals => None,
            Spelled::Literal(bounds) => Some(spelled(bounds)?),
            Spelled::Instant(instant) => Some(Bounds::at(instant)),
            Spelled::Other => None,
        };
        let ticks = <K::Ticks as Unit>::TYPE;
        if let Some(bounds) = bounds {
            if bounds.ceil == bounds.floor {
                let instant = rescale(bounds.ceil, self.settings.epoch, ticks);
                let instant = instant.map_err(Rejected::Instant)?;
                buffers.ranges.push([instant; 2])?;
            }
            return Ok(());
        }
        load::<E>(text, &mut buffers.text)?;
        if self.role != Role::Intervals && has_variable(&buffers.text) {
            return Err(Rejected::Malformed);
        }
        parse_ticks::<K::Ticks>(&self.settings, self.now, buffers)
    }

    /// The error of a text that is no element.
    fn error(&self, text: View) -> RowError {
        inconvertible_text(
            text,
            E::TYPE,
            self.source,
            self.settings.epoch,
            self.position,
        )
    }
}

/// Reads a text as UTF-16, and the bytes of one that is no UTF-8 as characters.
fn load<E: Encoding>(text: &[E::Unit], units: &mut AcVec<[u8; 2]>) -> KernelResult<()>
where
    for<'a> &'a [E::Unit]: Text,
{
    units.clear();
    units.resize(Chars::len(text), [0; 2])?;
    let count = if E::TYPE == SqlType::VARCHAR {
        decode(E::bytes(text), units)
    } else {
        None
    };
    match count {
        Some(count) => units.truncate(count),
        None => {
            for (at, unit) in units.iter_mut().enumerate() {
                *unit = text.at(at).to_le_bytes();
            }
        }
    }
    Ok(())
}

/// `IntervalUtils.isInIntervals`. A range that wraps around the ends of the 64
/// bits ends before it starts, so the search follows the starts.
fn is_within(ranges: &[[i64; 2]], instant: i64) -> bool {
    let after = ranges.partition_point(|range| range[0] <= instant);
    after > 0 && instant <= ranges[after - 1][1]
}

impl<K, E> PreparedKernel for TextSearch<K, E>
where
    K: KeyScale,
    E: Encoding,
    for<'a> &'a [E::Unit]: Text,
{
    type Scratch = Buffers;

    fn scratch(&self, allocator: &QdbAllocator) -> KernelResult<Buffers> {
        Ok(Buffers {
            text: AcVec::new_in(allocator.clone()),
            ranges: AcVec::new_in(allocator.clone()),
        })
    }

    fn run(
        &self,
        cx: &mut Cx,
        args: &Args,
        buffers: &mut Buffers,
        out: &mut Vector,
    ) -> KernelResult<()> {
        let keys = args.get(0)?.per_row::<i64>(cx.rows)?;
        let texts = args.get(1)?.per_row::<View>(cx.rows)?;
        // the text whose ranges the buffers hold
        let mut last = View::NULL;
        let mut holds = |row: usize| -> KernelResult<Result<bool, RowError>> {
            let (key, text) = (keys.at(row), texts.at(row));
            if text.is_null() {
                return Ok(Ok(key == LONG_NULL));
            }
            // SAFETY: the row and the one of `last` are selected, and the
            // operand a text of `E`.
            let units = unsafe { text.units::<E>() };
            if last.is_null() || unsafe { last.units::<E>() } != units {
                last = View::NULL;
                match (self.search(units, buffers), self.role) {
                    (Ok(()), _) => last = text,
                    (Err(Rejected::Kernel(error)), _) => return Err(error),
                    (Err(Rejected::Malformed), Role::Intervals) => return Ok(Ok(false)),
                    (Err(Rejected::Instant(error)), Role::Intervals) => return Ok(Err(error)),
                    (Err(_), Role::Element { is_lenient: true }) => {
                        return Ok(Ok(key == LONG_NULL));
                    }
                    (Err(_), Role::Element { is_lenient: false }) => {
                        return Ok(Err(self.error(text)));
                    }
                }
            }
            Ok(Ok(is_within(&buffers.ranges, key)))
        };
        let (sel, failures) = (cx.sel, &mut *cx.failures);
        if let (PerRow::Shared(_), PerRow::Shared(_)) = (keys, texts) {
            return match holds(0)? {
                Ok(value) => out.set_scalar(value as u8),
                Err(error) => {
                    out.set_scalar(0u8)?;
                    sel.try_for_each(|row| failures.fail(row, error))
                }
            };
        }
        let out = out.dense::<u8>(cx.rows)?;
        sel.try_for_each(|row| {
            match holds(row)? {
                Ok(value) => out[row] = value as u8,
                Err(error) => failures.fail(row, error)?,
            }
            Ok(())
        })
    }
}

/// The immediates of either operation after the types of its arguments: the
/// position of the text, whether it is lenient, the type of the key, the
/// numbers of the locale and of the tick calendars, and the limits of a tick
/// expression as [`Settings`] names them.
const IMMEDIATES: usize = 8;

fn prepare<K, E>(cx: &SetupCx, args: &Args) -> Result<Prepared, Fault>
where
    K: KeyScale,
    E: Encoding,
    for<'a> &'a [E::Unit]: Text,
{
    let declared = args.len();
    let imm = |index| imm(cx.imms, declared + index);
    let limit = |index| imm(index).map(|limit| limit.max(0) as usize);
    let is_only = declared > 2;
    let kernel = TextSearch::<K, E> {
        settings: Settings {
            locale: locale(imm(3)?)?,
            calendars: tick_calendars(imm(4)?)?,
            max_depth: limit(5)?,
            // a merge after no range at all would never end
            merge_threshold: limit(6)?.max(1),
            max_ranges: limit(7)?,
            epoch: SqlType::of(imm(2)? as i32),
        },
        dates: postgres_dates()?,
        role: if is_only {
            Role::Intervals
        } else {
            Role::Element { is_lenient: imm(1)? != 0 }
        },
        // no element has a date variable
        now: if is_only {
            args.get(2)?.first::<i64>()?
        } else {
            0
        },
        source: SqlType::of(super::imm(cx.imms, 1)? as i32),
        position: imm(0)?,
        types: std::marker::PhantomData,
    };
    Ok(Prepared::new(kernel, cx.allocator)?)
}

/// `IN_INTERVAL_TEXT(key, text, now)`, the text of an IN that has no other
/// element, and `IN_ELEMENT_TEXT(key, text)`, an element of a list.
fn resolve(
    raw: &RawInstr,
    cx: &Context,
    conversions: &mut AcVec<Option<Conversion>>,
) -> KernelResult<Option<Op>> {
    let count = raw.args.len();
    if !matches!(
        (raw.name, count),
        ("IN_INTERVAL_TEXT", 3) | ("IN_ELEMENT_TEXT", 2)
    ) {
        return Ok(None);
    }
    if raw.imms.len() < count + IMMEDIATES {
        return Ok(None);
    }
    let key = SqlType::of(imm(raw.imms, count + 2)? as i32);
    let ticks = timestamp_arg(raw, cx, 0, conversions)?;
    let source = if cx.arg_type(raw, 1)?.tag() == tag::VARCHAR {
        SqlType::VARCHAR
    } else {
        SqlType::STRING
    };
    let is_utf8 = source == SqlType::VARCHAR;
    if !text_arg(raw, cx, 1, source, conversions)? || count > 2 && cx.arg_type(raw, 2)? != ticks {
        return Ok(None);
    }
    let prepare: PrepareFn = match (key, is_utf8) {
        (SqlType::DATE, false) => prepare::<Millis, Utf16>,
        (SqlType::DATE, true) => prepare::<Millis, Utf8>,
        (SqlType::TIMESTAMP_MICRO, false) => prepare::<Micros, Utf16>,
        (SqlType::TIMESTAMP_MICRO, true) => prepare::<Micros, Utf8>,
        (SqlType::TIMESTAMP_NANO, false) => prepare::<Nanos, Utf16>,
        (SqlType::TIMESTAMP_NANO, true) => prepare::<Nanos, Utf8>,
        _ => return Ok(None),
    };
    let can_fail = if count > 2 {
        // a number in an expression in nanoseconds may be beyond them
        key != SqlType::TIMESTAMP_NANO
    } else {
        imm(raw.imms, count + 1)? == 0
    };
    let setup = if count > 2 {
        SetupArgs::at(2)
    } else {
        SetupArgs::NONE
    };
    Ok(Some(Op::Prepared(Preparer {
        can_fail,
        ..Preparer::new(prepare, setup)
    })))
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn business_days_skip_weekends() {
        const DAY: i64 = <Micros as Scale>::DAY;
        // three weeks of days before and after 1970, each with a time
        for start in (-21..21).map(|day| day * DAY + 5) {
            for count in -40..=40i32 {
                let (mut day, mut left) = (start, count.abs());
                while left > 0 {
                    day += DAY * count.signum() as i64;
                    left -= (weekday::<Micros>(day) < 5) as i32;
                }
                assert_eq!(
                    add_business_days::<Micros>(start, count),
                    Some(day),
                    "{start} {count}"
                );
            }
        }
        assert_eq!(add_business_days::<Nanos>(0, i32::MAX), None);
    }

    fn utf16(text: &str) -> Vec<[u8; 2]> {
        text.encode_utf16().map(u16::to_le_bytes).collect()
    }

    fn test_settings(epoch: SqlType) -> Settings {
        crate::kernel::expr::tests::time::register();
        Settings {
            locale: locale(ENGLISH).unwrap(),
            calendars: Arc::default(),
            max_depth: 16,
            merge_threshold: 1_000,
            max_ranges: 100_000,
            epoch,
        }
    }

    #[test]
    fn tick_intervals_do_not_overflow_at_i64_boundaries() {
        use crate::allocator::TestAllocatorState;

        let tas = TestAllocatorState::new();
        let alloc = tas.allocator();

        // 1. `parse_span::<Nanos>("1677", "")`: `from == to == i64::MIN`, `to - 1` must wrap, not panic.
        let span = parse_span::<Nanos>(&utf16("1677"), &utf16("")).unwrap();
        assert_eq!(span, [i64::MIN, i64::MAX]);

        // 2. Repeating interval whose `period * width` overflows i64 (Nanos and Micros).
        // Exact expectations computed from Java `IntervalUtils.addLinearInterval` wrapping arithmetic.
        // 2024-01-01 is 19,723 days after 1970-01-01 (54 years + 13 leap days).
        const DAYS_2024_01_01: i64 = 19_723;
        let expected_linear_pair = |base_lo: i64, hour: i64, step: i64| -> [[i64; 2]; 2] {
            let base_hi = base_lo + hour - 1;
            if step < 0 {
                [
                    [base_lo.wrapping_add(step), base_hi.wrapping_add(step)],
                    [base_lo, base_hi],
                ]
            } else {
                [
                    [base_lo, base_hi],
                    [base_lo.wrapping_add(step), base_hi.wrapping_add(step)],
                ]
            }
        };

        let nano_base_lo = DAYS_2024_01_01 * <Nanos as Scale>::DAY;
        for (expr, period_days) in [
            ("2024-01-01;1h;200000d;2", 200_000i64),
            ("2024-01-01;1h;-200000d;2", -200_000i64),
        ] {
            let settings = test_settings(SqlType::TIMESTAMP_NANO);
            let mut buffers = Buffers {
                text: AcVec::new_in(alloc.clone()),
                ranges: AcVec::new_in(alloc.clone()),
            };
            buffers.text.extend_from_slice(&utf16(expr)).unwrap();
            parse_ticks::<Nanos>(&settings, 0, &mut buffers).unwrap();
            let step = period_days.wrapping_mul(<Nanos as Scale>::DAY);
            assert_eq!(
                buffers.ranges.as_slice(),
                &expected_linear_pair(nano_base_lo, <Nanos as Scale>::HOUR, step),
                "{expr}"
            );
        }
        {
            let settings = test_settings(SqlType::TIMESTAMP_MICRO);
            let mut buffers = Buffers {
                text: AcVec::new_in(alloc.clone()),
                ranges: AcVec::new_in(alloc.clone()),
            };
            buffers
                .text
                .extend_from_slice(&utf16("2024-01-01;1h;200000000d;2"))
                .unwrap();
            parse_ticks::<Micros>(&settings, 0, &mut buffers).unwrap();
            let micro_base_lo = DAYS_2024_01_01 * <Micros as Scale>::DAY;
            let step = 200_000_000i64.wrapping_mul(<Micros as Scale>::DAY);
            assert_eq!(
                buffers.ranges.as_slice(),
                &expected_linear_pair(micro_base_lo, <Micros as Scale>::HOUR, step)
            );
        }

        // 3. `filter_days` reaching the last representable day (`start_of_day(i64::MAX)`),
        // where `start + day - 1` wraps past `i64::MAX` (2262-04-11 in Nanos, 294247-01-10 in Micros).
        fn check_filter_days_at_max<S: TickScale>(alloc: &QdbAllocator, epoch: SqlType) {
            let settings = test_settings(epoch);
            let mut buffers = Buffers {
                text: AcVec::new_in(alloc.clone()),
                ranges: AcVec::new_in(alloc.clone()),
            };
            let day = <S as Scale>::DAY;
            let last_day = start_of_day::<S>(i64::MAX);
            buffers.ranges.push([last_day - day, i64::MAX]).unwrap();
            let mut ticks = Ticks::<S>::new(&settings, 0, &mut buffers);
            // Keep all 7 days of the week so `last_day` is guaranteed to pass `is_kept`.
            ticks.filter_days(0, 0x7f, false).unwrap();
            assert_eq!(
                buffers.ranges.as_slice(),
                &[
                    [last_day - day, last_day - 1],
                    [last_day, last_day.wrapping_add(day - 1)],
                ]
            );
        }
        check_filter_days_at_max::<Nanos>(&alloc, SqlType::TIMESTAMP_NANO);
        check_filter_days_at_max::<Micros>(&alloc, SqlType::TIMESTAMP_MICRO);

        assert_eq!(tas.rss_mem_used(), 0);
    }
}
