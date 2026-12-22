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

//! What the JVM knows about zones and languages: the rules of the time zones,
//! and the names a `DateLocale` has for them, for months, for days and for
//! the halves of a day and the eras. And the tick calendars of the server:
//! the sessions of the exchanges that `TickCalendarService` knows.
//!
//! Java registers the zones once per process, and each locale the first time
//! a program of it needs it, see [`register_time_zones`] and
//! [`register_date_locale`]. Programs name a locale by the number the
//! registration returned. What Java registers never changes and is never
//! freed, as the JVM's own copy.

use std::sync::{Arc, OnceLock, PoisonError, RwLock};

use crate::kernel::error::{KernelError, KernelResult};
use crate::kernel::expr::ops::time::calendar::{Micros, Nanos};
use crate::kernel::expr::ops::time::number::{digit, is, parse_int, Chars};
use crate::kernel::expr::ops::time::scalar::{Millis, Scale};
use crate::kernel::expr::ops::time::zone::{
    Definition, ParserZone, TransitionRule, Zone, ZoneRules, ZoneScale,
};

/// The bytes Java writes for a registration, little-endian.
struct Reader<'a> {
    bytes: &'a [u8],
}

impl Reader<'_> {
    fn take<const N: usize>(&mut self) -> KernelResult<[u8; N]> {
        let (&value, rest) = self
            .bytes
            .split_first_chunk::<N>()
            .ok_or_else(|| KernelError::invalid("the registration is cut short"))?;
        self.bytes = rest;
        Ok(value)
    }

    fn unit(&mut self) -> KernelResult<u16> {
        self.take().map(u16::from_le_bytes)
    }

    fn int(&mut self) -> KernelResult<i32> {
        self.take().map(i32::from_le_bytes)
    }

    fn long(&mut self) -> KernelResult<i64> {
        self.take().map(i64::from_le_bytes)
    }

    fn list<T>(
        &mut self,
        mut read: impl FnMut(&mut Self) -> KernelResult<T>,
    ) -> KernelResult<Vec<T>> {
        let count = self.int()?;
        // a count that is wrong runs out of bytes before it runs out of memory
        let mut values = Vec::new();
        for _ in 0..count {
            values.push(read(self)?);
        }
        Ok(values)
    }

    fn text(&mut self) -> KernelResult<Vec<u16>> {
        self.list(Self::unit)
    }

    fn end(&self) -> KernelResult<()> {
        if self.bytes.is_empty() {
            Ok(())
        } else {
            Err(KernelError::invalid("the registration is too long"))
        }
    }
}

/// A time zone, in each precision a query asked for.
struct ZoneEntry {
    rules: ZoneRules,
    micros: OnceLock<Zone<Micros>>,
    nanos: OnceLock<Zone<Nanos>>,
    parser_millis: OnceLock<ParserZone<Millis>>,
    parser_micros: OnceLock<ParserZone<Micros>>,
    parser_nanos: OnceLock<ParserZone<Nanos>>,
}

/// The zones, by the index Java's `TimeZoneRuleFactory` gives them, and the
/// letters whose upper case differs, as `Character.toUpperCase` maps them.
struct ZoneTable {
    zones: Vec<ZoneEntry>,
    upper: Vec<(u16, u16)>,
    first_year_of_century: i32,
}

/// The number of the English locale, which Java registers with the zones: the
/// conversions between text and time know no other.
pub const ENGLISH: i64 = 0;

static ZONES: OnceLock<ZoneTable> = OnceLock::new();
static LOCALES: RwLock<Vec<Arc<Locale>>> = RwLock::new(Vec::new());

fn read_rules(reader: &mut Reader) -> KernelResult<ZoneRules> {
    let is_fixed = reader.int()? != 0;
    let fixed = reader.int()?;
    let standard = reader.int()?;
    let transitions = reader.list(Reader::long)?;
    let local_transitions = reader.list(Reader::long)?;
    let offsets = reader.list(Reader::int)?;
    let rules = reader.list(|reader| {
        Ok(TransitionRule {
            before: reader.int()?,
            after: reader.int()?,
            standard: reader.int()?,
            day_of_week: reader.int()?,
            day_of_month: reader.int()?,
            // the months index tables
            month: reader.int()?.clamp(1, 12),
            is_end_of_day: reader.int()? != 0,
            time: reader.int()?,
            definition: match reader.int()? {
                0 => Definition::Utc,
                1 => Definition::Standard,
                _ => Definition::Wall,
            },
        })
    })?;
    Ok(ZoneRules {
        fixed: is_fixed.then_some(fixed),
        standard,
        transitions,
        local_transitions,
        offsets,
        rules,
    })
}

/// Registers the rules of every zone. The first registration stays.
///
/// The bytes hold the first year of the century that two digits of a year
/// mean, the upper-case letters that differ, a count and pairs of characters,
/// then the zones: the numbers [`read_rules`] reads, and a count before every
/// list.
pub fn register_time_zones(bytes: &[u8]) -> KernelResult<()> {
    let mut reader = Reader { bytes };
    let first_year_of_century = reader.int()?;
    let mut upper = reader.list(|reader| Ok((reader.unit()?, reader.unit()?)))?;
    upper.sort_unstable();
    let zones = reader.list(|reader| {
        Ok(ZoneEntry {
            rules: read_rules(reader)?,
            micros: OnceLock::new(),
            nanos: OnceLock::new(),
            parser_millis: OnceLock::new(),
            parser_micros: OnceLock::new(),
            parser_nanos: OnceLock::new(),
        })
    })?;
    reader.end()?;
    // a second registration holds the same zones
    let _ = ZONES.set(ZoneTable { zones, upper, first_year_of_century });
    Ok(())
}

/// `DateFormatUtils.adjustYear(0)`: the first year of the century that two
/// digits of a year mean.
pub fn first_year_of_century() -> KernelResult<i32> {
    ZONES
        .get()
        .map(|table| table.first_year_of_century)
        .ok_or_else(|| KernelError::invalid("no time zones are registered"))
}

fn upper_case(unit: u16) -> u16 {
    if unit < 0x80 {
        return (unit as u8).to_ascii_uppercase() as u16;
    }
    ZONES
        .get()
        .and_then(|table| {
            let at = table
                .upper
                .binary_search_by_key(&unit, |&(lower, _)| lower)
                .ok()?;
            Some(table.upper[at].1)
        })
        .unwrap_or(unit)
}

/// A name in upper case, and what it stands for.
struct Token {
    first: u16,
    index: i32,
    text: Vec<u16>,
}

/// The names of one kind, in the order Java compares them.
struct Tokens(Vec<Token>);

impl Tokens {
    fn read(reader: &mut Reader) -> KernelResult<Self> {
        let mut tokens = reader.list(|reader| {
            Ok(Token {
                first: reader.unit()?,
                index: reader.int()?,
                text: reader.text()?,
            })
        })?;
        // keeps the order of the names with the same first letter
        tokens.sort_by_key(|token| token.first);
        Ok(Self(tokens))
    }

    /// `DateLocale.findToken`: the name `text` starts with, as its index and
    /// its length.
    fn find(&self, text: impl Chars) -> Option<(i32, usize)> {
        if text.len() == 0 {
            return None;
        }
        let first = upper_case(text.at(0));
        let from = self.0.partition_point(|token| token.first < first);
        self.0[from..]
            .iter()
            .take_while(|token| token.first == first)
            .find(|token| {
                // Java compares neither the first character again
                token.text.len() <= text.len()
                    && (1..token.text.len()).all(|at| upper_case(text.at(at)) == token.text[at])
            })
            .map(|token| (token.index, token.text.len()))
    }
}

/// The names of a kind by their index, as Java prints them.
pub struct Names(Vec<Vec<u16>>);

impl Names {
    fn read(reader: &mut Reader) -> KernelResult<Self> {
        reader.list(Reader::text).map(Self)
    }

    /// The name `index`, or the empty text.
    pub fn get(&self, index: i32) -> &[u16] {
        self.0.get(index as usize).map_or(&[], |name| name)
    }

    /// The units of the longest name.
    pub fn longest(&self) -> usize {
        self.0.iter().map(Vec::len).max().unwrap_or(0)
    }

    /// Whether every name is ASCII.
    pub fn is_ascii(&self) -> bool {
        self.0.iter().flatten().all(|&unit| unit < 0x80)
    }
}

/// `DateLocale`.
pub struct Locale {
    zones: Tokens,
    months: Tokens,
    weekdays: Tokens,
    halves: Tokens,
    eras: Tokens,
    /// The months from 0.
    pub month_names: Names,
    pub short_month_names: Names,
    /// The days of the week from 1 for Sunday.
    pub weekday_names: Names,
    pub short_weekday_names: Names,
    /// AM and PM.
    pub half_names: Names,
    /// BC and AD.
    pub era_names: Names,
}

/// Registers a locale and returns its number.
///
/// The bytes hold the lists of the names `DateLocale` matches, of zones,
/// months, weekdays, halves of the day and eras, each name with its first
/// letter and its index, then the names it prints: months, short months,
/// weekdays, short weekdays, halves of the day and eras.
pub fn register_date_locale(bytes: &[u8]) -> KernelResult<i32> {
    let reader = &mut Reader { bytes };
    let locale = Locale {
        zones: Tokens::read(reader)?,
        months: Tokens::read(reader)?,
        weekdays: Tokens::read(reader)?,
        halves: Tokens::read(reader)?,
        eras: Tokens::read(reader)?,
        month_names: Names::read(reader)?,
        short_month_names: Names::read(reader)?,
        weekday_names: Names::read(reader)?,
        short_weekday_names: Names::read(reader)?,
        half_names: Names::read(reader)?,
        era_names: Names::read(reader)?,
    };
    reader.end()?;
    let mut locales = LOCALES.write().unwrap_or_else(PoisonError::into_inner);
    locales.push(Arc::new(locale));
    Ok(locales.len() as i32 - 1)
}

/// The locale `number`.
pub fn locale(number: i64) -> KernelResult<Arc<Locale>> {
    let locales = LOCALES.read().unwrap_or_else(PoisonError::into_inner);
    usize::try_from(number)
        .ok()
        .and_then(|number| locales.get(number))
        .cloned()
        .ok_or_else(|| KernelError::invalid(format!("no date locale {number}")))
}

/// The sessions of an exchange.
pub struct TickCalendar {
    name: Vec<u16>,
    /// The first and the last microsecond of each session, ascending.
    pub sessions: Vec<[i64; 2]>,
}

/// The calendars of the exchanges a server knows.
#[derive(Default)]
pub struct TickCalendars {
    bytes: Vec<u8>,
    calendars: Vec<TickCalendar>,
}

impl TickCalendars {
    /// `TickCalendarService.getSchedule`: the calendar of the exchange `text`
    /// names, in either case.
    pub fn find(&self, text: impl Chars) -> Option<&TickCalendar> {
        self.calendars.iter().find(|calendar| {
            calendar.name.len() == text.len()
                && calendar
                    .name
                    .iter()
                    .enumerate()
                    .all(|(at, &unit)| upper_case(unit) == upper_case(text.at(at)))
        })
    }
}

static TICK_CALENDARS: RwLock<Vec<Arc<TickCalendars>>> = RwLock::new(Vec::new());

/// Registers the calendars of a server, or finds the same ones among those
/// registered before, and returns their number. They stay for good: a server
/// has one set, and another one only when its exchanges publish new sessions.
///
/// The bytes hold a list of exchanges: their names, and the first and the last
/// microsecond of each session.
pub fn register_tick_calendars(bytes: &[u8]) -> KernelResult<i32> {
    let mut known = TICK_CALENDARS
        .write()
        .unwrap_or_else(PoisonError::into_inner);
    if let Some(number) = known.iter().position(|calendars| calendars.bytes == bytes) {
        return Ok(number as i32);
    }
    let mut reader = Reader { bytes };
    let calendars = reader.list(|reader| {
        Ok(TickCalendar {
            name: reader.text()?,
            sessions: reader.list(|reader| Ok([reader.long()?, reader.long()?]))?,
        })
    })?;
    reader.end()?;
    known.push(Arc::new(TickCalendars { bytes: bytes.to_vec(), calendars }));
    Ok(known.len() as i32 - 1)
}

/// The number that stands for no calendars.
pub const NO_CALENDARS: i64 = -1;

/// The calendars `number`.
pub fn tick_calendars(number: i64) -> KernelResult<Arc<TickCalendars>> {
    if number == NO_CALENDARS {
        return Ok(Arc::default());
    }
    let known = TICK_CALENDARS
        .read()
        .unwrap_or_else(PoisonError::into_inner);
    usize::try_from(number)
        .ok()
        .and_then(|number| known.get(number))
        .cloned()
        .ok_or_else(|| KernelError::invalid(format!("no tick calendars {number}")))
}

/// A precision with zones for the parsers of formats.
pub trait ParserScale: Scale {
    fn parser_zone(index: i32) -> Option<&'static ParserZone<Self>>;
}

/// A precision with zones for the kernels.
pub trait KernelScale: ZoneScale {
    fn zone(index: i32) -> Option<&'static Zone<Self>>;
}

fn entry(index: i32) -> Option<&'static ZoneEntry> {
    ZONES.get()?.zones.get(index as usize)
}

impl ParserScale for Millis {
    fn parser_zone(index: i32) -> Option<&'static ParserZone<Self>> {
        entry(index).map(|entry| {
            entry
                .parser_millis
                .get_or_init(|| ParserZone::<Millis>::new(&entry.rules))
        })
    }
}

impl ParserScale for Micros {
    fn parser_zone(index: i32) -> Option<&'static ParserZone<Self>> {
        entry(index).map(|entry| {
            entry
                .parser_micros
                .get_or_init(|| ParserZone::<Micros>::new(&entry.rules))
        })
    }
}

impl ParserScale for Nanos {
    fn parser_zone(index: i32) -> Option<&'static ParserZone<Self>> {
        entry(index).map(|entry| {
            entry
                .parser_nanos
                .get_or_init(|| ParserZone::<Nanos>::new(&entry.rules))
        })
    }
}

impl KernelScale for Micros {
    fn zone(index: i32) -> Option<&'static Zone<Self>> {
        entry(index).map(|entry| entry.micros.get_or_init(|| Zone::new(&entry.rules)))
    }
}

impl KernelScale for Nanos {
    fn zone(index: i32) -> Option<&'static Zone<Self>> {
        entry(index).map(|entry| entry.nanos.get_or_init(|| Zone::new(&entry.rules)))
    }
}

/// The zone a text names, in the precision `S`.
pub enum ZoneRef<S: ZoneScale + 'static> {
    /// An offset, or a zone that never changed its own.
    Fixed(i64),
    Rules(&'static Zone<S>),
}

impl<S: ZoneScale> Copy for ZoneRef<S> {}

impl<S: ZoneScale> Clone for ZoneRef<S> {
    fn clone(&self) -> Self {
        *self
    }
}

impl<S: ZoneScale> PartialEq for ZoneRef<S> {
    fn eq(&self, other: &Self) -> bool {
        match (self, other) {
            (Self::Fixed(a), Self::Fixed(b)) => a == b,
            (Self::Rules(a), Self::Rules(b)) => std::ptr::eq(*a, *b),
            _ => false,
        }
    }
}

impl Locale {
    /// `matchZone`.
    pub fn match_zone(&self, text: impl Chars) -> Option<(i32, usize)> {
        self.zones.find(text)
    }

    /// `matchMonth`.
    pub fn match_month(&self, text: impl Chars) -> Option<(i32, usize)> {
        self.months.find(text)
    }

    /// `matchWeekday`.
    pub fn match_weekday(&self, text: impl Chars) -> Option<(i32, usize)> {
        self.weekdays.find(text)
    }

    /// `matchAMPM`.
    pub fn match_half(&self, text: impl Chars) -> Option<(i32, usize)> {
        self.halves.find(text)
    }

    /// `matchEra`.
    pub fn match_era(&self, text: impl Chars) -> Option<(i32, usize)> {
        self.eras.find(text)
    }

    /// `getTimezoneRules` of a timestamp driver: the zone a text names, an
    /// offset before the name of a zone, or `None` when it names neither.
    pub fn zone<S: KernelScale>(&self, text: impl Chars) -> Option<ZoneRef<S>> {
        if let Some((minutes, _)) = parse_offset(text) {
            return Some(ZoneRef::Fixed(minutes as i64 * S::MINUTE));
        }
        let (index, _) = self.match_zone(text)?;
        let zone = S::zone(index)?;
        Some(
            zone.fixed_offset()
                .map_or(ZoneRef::Rules(zone), ZoneRef::Fixed),
        )
    }
}

/// `Dates.parseOffset`: the minutes of an offset such as `+02:00`, `UTC-7`
/// without its minutes, or `Z`, and its length.
pub fn parse_offset(text: impl Chars) -> Option<(i32, usize)> {
    let len = text.len();
    if len == 0 {
        return None;
    }
    let lower = |at: usize| (text.get(at) as u8 as char).to_ascii_lowercase() as u16;
    let is_ascii = |at: usize| text.get(at) < 0x80;
    let first = lower(0);
    let mut at = 0;
    if is_ascii(0) && is(first, b'z') {
        return (len == 1).then_some((0, 1));
    }
    let mut has_sign = true;
    if is_ascii(0) && (is(first, b'u') || is(first, b'g')) {
        let name: &[u8; 2] = if is(first, b'u') { b"tc" } else { b"mt" };
        if len < 3 || !(1..3).all(|at| is_ascii(at) && is(lower(at), name[at - 1])) {
            return None;
        }
        at = 3;
    } else {
        has_sign = false;
    }
    let is_negative = is(text.get(at), b'-');
    if is_negative || is(text.get(at), b'+') {
        at += 1;
    } else if has_sign || digit(text.get(at)).is_none() {
        return None;
    }
    let two_digits = |at: usize| {
        digit(text.get(at))?;
        if at + 2 > len {
            return None;
        }
        parse_int(text.part(at, at + 2))
    };
    let hours = two_digits(at)?;
    at += 2;
    let mut minutes = 0;
    if at < len {
        if is(text.at(at), b':') {
            at += 1;
        }
        if at >= len {
            return None;
        }
        minutes = two_digits(at)?;
        at += 2;
    }
    if hours > 23 || minutes > 59 {
        return None;
    }
    let minutes = hours * 60 + minutes;
    Some((if is_negative { -minutes } else { minutes }, at))
}
