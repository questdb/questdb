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

//! The operations over time against a calendar that counts days and months
//! one by one, on every tier. `NativeTimeExpressionTest` compares the whole
//! range of the instants with Java, whose instants wrap at its ends; the
//! instants here stay where no result leaves the 64 bits.

use super::layouts::{read, utf16, Column};
use super::symbols::Dictionary;
use super::*;
use crate::allocator::AcVec;
use crate::kernel::expr::ops::time::buckets::{Buckets, Clock, GridSpec};
use crate::kernel::expr::ops::time::locale::{
    register_date_locale, register_tick_calendars, register_time_zones,
};
use crate::kernel::simd::Isa;
use std::sync::OnceLock;

/// `ColumnType.INTERVAL_RAW`.
const INTERVAL_RAW: SqlType = SqlType::of(39);
const MICRO: SqlType = SqlType::TIMESTAMP_MICRO;
const NANO: SqlType = SqlType::TIMESTAMP_NANO;
const SECOND: i64 = 1_000_000;
const HOUR: i64 = 3_600 * SECOND;
const DAY: i64 = 24 * HOUR;

fn on_every_tier(writer: &Writer, columns: &[ColumnDesc], rows: usize, check: impl Fn(&mut State)) {
    let tas = TestAllocatorState::new();
    for isa in Isa::ALL {
        let Ok(tier) = Tier::new(*isa) else { continue };
        let program = parse(writer, &tas).unwrap_or_else(|e| panic!("{e}"));
        let mut state = State::new(shared(program, &tas), tier, tas.allocator()).unwrap();
        state.open().unwrap();
        assert!(state.errors().is_empty());
        // SAFETY: the columns borrow vectors that outlive the evaluation.
        unsafe { state.evaluate(columns, rows) }.unwrap();
        check(&mut state);
    }
}

/// Checks that each root of `writer` holds the values of `expected` at its
/// place, and that no row fails.
fn assert_values<T>(writer: &Writer, columns: &[ColumnDesc], expected: &[Vec<T>])
where
    T: Copy + PartialEq + std::fmt::Debug,
{
    let rows = expected[0].len();
    on_every_tier(writer, columns, rows, |state| {
        assert!(state.errors().is_empty());
        for (root, expected) in expected.iter().enumerate() {
            let actual = values::<T>(&state.outputs()[root], rows);
            for row in 0..rows {
                assert_eq!(actual[row], expected[row], "root {root}, row {row}");
            }
        }
    });
}

fn is_leap(year: i64) -> bool {
    year % 4 == 0 && (year % 100 != 0 || year % 400 == 0)
}

fn month_length(year: i64, month: i64) -> i64 {
    match month {
        2 => 28 + is_leap(year) as i64,
        4 | 6 | 9 | 11 => 30,
        _ => 31,
    }
}

/// The year, the month and the day of the month of a day since 1970.
fn civil(day: i64) -> (i64, i64, i64) {
    // the calendar repeats every 400 years
    let mut year = 1970 + 400 * day.div_euclid(146_097);
    let mut day = day.rem_euclid(146_097);
    while day >= 365 + is_leap(year) as i64 {
        day -= 365 + is_leap(year) as i64;
        year += 1;
    }
    let mut month = 1;
    while day >= month_length(year, month) {
        day -= month_length(year, month);
        month += 1;
    }
    (year, month, day + 1)
}

/// The day since 1970 of a date.
fn day_of(year: i64, month: i64, day: i64) -> i64 {
    let cycles = (year - 1970).div_euclid(400);
    let base = 1970 + (year - 1970).rem_euclid(400);
    let years: i64 = (1970..base).map(|year| 365 + is_leap(year) as i64).sum();
    let months: i64 = (1..month).map(|month| month_length(base, month)).sum();
    cycles * 146_097 + years + months + day - 1
}

/// Every day of the years around 1970, the days around each end of a month in
/// 800 years, and days up to both ends of the range of microseconds.
fn days() -> Vec<i64> {
    let mut days: Vec<i64> = (-1_500..1_500).collect();
    for month in 0..800 * 12 {
        let start = day_of(1500 + month / 12, month % 12 + 1, 1);
        days.extend([start - 1, start]);
    }
    let mut random = 17u64;
    for _ in 0..2_000 {
        random = random
            .wrapping_mul(0x5851_f42d_4c95_7f2d)
            .wrapping_add(0x1405_7b7e_f767_814f);
        days.push((random >> 33) as i64 % 200_000_000 - 100_000_000);
    }
    days
}

/// The times of the day that the days of [`days`] take turns with.
const TIMES: [i64; 7] = [0, DAY - 1, 1, HOUR - 1, 12 * HOUR, 999_999, 45_296_789_012];

/// The instants of [`days`] in microseconds, and in nanoseconds those that
/// fit, each with a nanosecond more than the microsecond before the last.
fn instants() -> (Vec<i64>, Vec<i64>) {
    let at = |(row, day): (usize, i64)| day * DAY + TIMES[row % TIMES.len()];
    let micros: Vec<i64> = days().into_iter().enumerate().map(at).collect();
    let nanos = micros
        .iter()
        .filter_map(|micros| {
            micros
                .checked_mul(1_000)?
                .checked_add(micros.rem_euclid(1_000))
        })
        .collect();
    (micros, nanos)
}

fn text(writer: &mut Writer, text: &str) -> u16 {
    writer.constant(SqlType::STRING, &utf16(text))
}

/// `values` with NULL as the last one.
fn with_null<T: Copy>(values: impl Iterator<Item = T>, null: T) -> Vec<T> {
    values.chain([null]).collect()
}

#[test]
fn parts_agree_with_a_calendar_that_counts_days() {
    type Part = fn(i64, i64) -> i64;
    // of a day and a time of the day in nanoseconds
    const PARTS: [(&str, Part); 12] = [
        ("YEAR", |day, _| civil(day).0),
        ("MONTH", |day, _| civil(day).1),
        ("DAY", |day, _| civil(day).2),
        ("HOUR", |_, time| time / 3_600_000_000_000),
        ("MINUTE", |_, time| time / 60_000_000_000 % 60),
        ("SECOND", |_, time| time / 1_000_000_000 % 60),
        ("MILLIS", |_, time| time / 1_000_000 % 1_000),
        ("MICROS", |_, time| time / 1_000 % 1_000),
        ("NANOS", |_, time| time % 1_000),
        ("DAYS_IN_MONTH", |day, _| {
            let (year, month, _) = civil(day);
            month_length(year, month)
        }),
        // 1970 started on a Thursday
        ("DAY_OF_WEEK", |day, _| (day + 3).rem_euclid(7) + 1),
        ("DAY_OF_WEEK_SUNDAY_FIRST", |day, _| {
            (day + 4).rem_euclid(7) + 1
        }),
    ];
    let (micros, nanos) = instants();
    for (ty, values, unit) in [(MICRO, micros, 1_000), (NANO, nanos, 1)] {
        let mut w = Writer::default();
        let mut expected = vec![];
        for (name, part) in PARTS {
            let instant = w.column(0, ty);
            let call = w.call(name, SqlType::INT, &[instant]);
            w.root(call);
            let of = |value: &i64| {
                let length = DAY * 1_000 / unit;
                part(value.div_euclid(length), value.rem_euclid(length) * unit) as i32
            };
            expected.push(with_null(values.iter().map(of), INT_NULL));
        }
        let column = with_null(values.iter().copied(), LONG_NULL);
        assert_values(&w, &[fixed(ty, &column)], &expected);
    }
}

/// The year and the week of a day in the ISO calendar: those of the Thursday
/// of its week.
fn iso_week(day: i64) -> (i64, i64) {
    let thursday = day - (day + 3).rem_euclid(7) + 3;
    let year = civil(thursday).0;
    (year, (thursday - day_of(year, 1, 1)) / 7 + 1)
}

#[test]
fn extract_agrees_with_a_calendar_that_counts_days() {
    type Part = fn(i64, i64) -> i64;
    const PARTS: [(&str, Part); 12] = [
        ("century", |day, _| (civil(day).0 + 99) / 100),
        ("DECADE", |day, _| civil(day).0 / 10),
        ("dow", |day, _| (day + 4).rem_euclid(7)),
        ("doy", |day, _| day - day_of(civil(day).0, 1, 1) + 1),
        ("isodow", |day, _| (day + 3).rem_euclid(7) + 1),
        ("isoyear", |day, _| iso_week(day).0),
        // without the seconds, unlike PostgreSQL
        ("microseconds", |_, time| time % SECOND),
        ("Millennium", |day, _| (civil(day).0 + 999) / 1_000),
        ("milliseconds", |_, time| time % SECOND / 1_000),
        ("quarter", |day, _| (civil(day).1 + 2) / 3),
        ("week", |day, _| iso_week(day).1),
        ("second", |_, time| time / SECOND % 60),
    ];
    // the years from 1, the first one of a century and of a millennium; Java
    // counts the weeks of a year before 0 wrong
    let first = day_of(1, 1, 1) * DAY;
    let values: Vec<i64> = instants()
        .0
        .into_iter()
        .filter(|&instant| instant >= first)
        .collect();
    let mut w = Writer::default();
    let mut expected = vec![];
    for (name, part) in PARTS {
        let name = text(&mut w, name);
        let instant = w.column(0, MICRO);
        let call = w.call("EXTRACT", SqlType::INT, &[name, instant]);
        w.root(call);
        let of = |value: &i64| part(value.div_euclid(DAY), value.rem_euclid(DAY)) as i32;
        expected.push(with_null(values.iter().map(of), INT_NULL));
    }
    let column = with_null(values.iter().copied(), LONG_NULL);
    assert_values(&w, &[fixed(MICRO, &column)], &expected);
}

/// The start of a month so many months from January of the year 0.
fn month_start(month: i64) -> i64 {
    day_of(month.div_euclid(12), month.rem_euclid(12) + 1, 1) * DAY
}

fn month_of(instant: i64) -> i64 {
    let (year, month, _) = civil(instant.div_euclid(DAY));
    year * 12 + month - 1
}

#[test]
fn truncation_finds_the_start_of_each_bucket() {
    let values = instants().0;
    let grid = |width: i64, origin: i64| {
        move |instant: i64| instant - (instant - origin).rem_euclid(width)
    };
    let months = |count: i64, origin: i64| {
        move |instant: i64| {
            let month = month_of(instant);
            month_start(month - (month - origin).rem_euclid(count))
        }
    };
    type Floor = Box<dyn Fn(i64) -> i64>;
    let floors: Vec<(&str, &str, Floor)> = vec![
        ("DATE_TRUNC", "second", Box::new(grid(SECOND, 0))),
        ("DATE_TRUNC", "days", Box::new(grid(DAY, 0))),
        // the Monday before 1970
        ("DATE_TRUNC", "week", Box::new(grid(7 * DAY, -3 * DAY))),
        ("DATE_TRUNC", "month", Box::new(months(1, 0))),
        ("DATE_TRUNC", "quarter", Box::new(months(3, 0))),
        ("DATE_TRUNC", "year", Box::new(months(12, 0))),
        ("DATE_TRUNC", "decade", Box::new(months(120, 0))),
        ("DATE_TRUNC", "century", Box::new(months(1_200, 12))),
        ("DATE_TRUNC", "millennium", Box::new(months(12_000, 12))),
        ("TIMESTAMP_FLOOR", "7T", Box::new(grid(7_000, 0))),
        (
            "TIMESTAMP_FLOOR",
            "15m",
            Box::new(grid(15 * 60 * SECOND, 0)),
        ),
        ("TIMESTAMP_FLOOR", "5d", Box::new(grid(5 * DAY, 0))),
        ("TIMESTAMP_FLOOR", "2w", Box::new(grid(14 * DAY, -3 * DAY))),
        ("TIMESTAMP_FLOOR", "2M", Box::new(months(2, 0))),
        ("TIMESTAMP_FLOOR", "4M", Box::new(months(4, 0))),
        ("TIMESTAMP_FLOOR", "5M", Box::new(months(5, 1970 * 12))),
        ("TIMESTAMP_FLOOR", "6M", Box::new(months(6, 0))),
        ("TIMESTAMP_FLOOR", "7y", Box::new(months(84, 1970 * 12))),
        (
            "TIMESTAMP_CEIL",
            "h",
            Box::new(move |instant| grid(HOUR, 0)(instant) + HOUR),
        ),
        (
            "TIMESTAMP_CEIL",
            "M",
            Box::new(|instant| month_start(month_of(instant) + 1)),
        ),
        (
            "TIMESTAMP_CEIL",
            "y",
            Box::new(|instant| {
                let month = month_of(instant);
                month_start(month - month.rem_euclid(12) + 12)
            }),
        ),
    ];
    let mut w = Writer::default();
    let mut expected = vec![];
    for (name, unit, floor) in &floors {
        let unit = text(&mut w, unit);
        let instant = w.column(0, MICRO);
        let call = w.call(name, MICRO, &[unit, instant]);
        w.root(call);
        expected.push(with_null(
            values.iter().map(|&value| floor(value)),
            LONG_NULL,
        ));
    }
    let column = with_null(values.iter().copied(), LONG_NULL);
    assert_values(&w, &[fixed(MICRO, &column)], &expected);
}

/// An instant so many months later, on the last day of a shorter month.
fn add_months(instant: i64, count: i64) -> i64 {
    let month = month_of(instant) + count;
    let (year, month) = (month.div_euclid(12), month.rem_euclid(12) + 1);
    let day = civil(instant.div_euclid(DAY))
        .2
        .min(month_length(year, month));
    day_of(year, month, day) * DAY + instant.rem_euclid(DAY)
}

/// The months from one instant to the other, whichever comes first, without the
/// last one when its day and time do not come to those of the earlier instant.
fn whole_months(a: i64, b: i64) -> i64 {
    let (from, to) = (a.min(b), a.max(b));
    let place = |instant: i64| {
        let day = civil(instant.div_euclid(DAY)).2;
        (day, instant.rem_euclid(DAY))
    };
    month_of(to) - month_of(from) - (place(from) > place(to)) as i64
}

#[test]
fn arithmetic_moves_instants_by_units_and_counts_them_back() {
    let values = instants().0;
    let counts: Vec<i32> = (0..values.len())
        .map(|row| (row * 37 % 2_001) as i32 - 1_000)
        .collect();
    let units: [(u8, i64); 7] = [
        (b'u', 1),
        (b'T', 1_000),
        (b's', SECOND),
        (b'm', 60 * SECOND),
        (b'h', HOUR),
        (b'd', DAY),
        (b'w', 7 * DAY),
    ];
    let mut w = Writer::default();
    let mut expected = vec![];
    let moved = |f: &dyn Fn(i64, i64) -> i64| {
        let rows = values.iter().zip(&counts);
        with_null(
            rows.map(|(&instant, &count)| f(instant, count as i64)),
            LONG_NULL,
        )
    };
    let add = |w: &mut Writer, unit: u8| {
        let unit = w.constant(SqlType::CHAR, &[unit, 0]);
        let (count, instant) = (w.column(1, SqlType::INT), w.column(0, MICRO));
        w.call("DATEADD", MICRO, &[unit, count, instant])
    };
    for (unit, width) in units {
        let sum = add(&mut w, unit);
        w.root(sum);
        expected.push(moved(&|instant, count| instant + count * width));
        let sum = add(&mut w, unit);
        let unit = w.constant(SqlType::CHAR, &[unit, 0]);
        let instant = w.column(0, MICRO);
        let difference = w.call("DATEDIFF", SqlType::LONG, &[unit, sum, instant]);
        w.root(difference);
        expected.push(moved(&|_, count| count.abs()));
    }
    for (unit, months) in [(b'M', 1), (b'y', 12)] {
        let sum = add(&mut w, unit);
        w.root(sum);
        expected.push(moved(&|instant, count| add_months(instant, count * months)));
        let sum = add(&mut w, unit);
        let unit = w.constant(SqlType::CHAR, &[unit, 0]);
        let instant = w.column(0, MICRO);
        let difference = w.call("DATEDIFF", SqlType::LONG, &[unit, sum, instant]);
        w.root(difference);
        expected.push(moved(&|instant, count| {
            whole_months(instant, add_months(instant, count * months)) / months
        }));
    }
    let instants = with_null(values.iter().copied(), LONG_NULL);
    let strides = with_null(counts.iter().copied(), 1);
    let columns = [fixed(MICRO, &instants), fixed(SqlType::INT, &strides)];
    assert_values(&w, &columns, &expected);
}

#[test]
fn a_unit_per_row_is_any_a_constant_may_be() {
    // the last is none, and the sum NULL
    let units = b"nuUTsmhHdwMyx";
    let instant = 1_709_201_472_123_456;
    let chars: Vec<u16> = units.iter().map(|&unit| unit as u16).collect();
    let instants = vec![instant; units.len()];
    let mut w = Writer::default();
    let (unit, count) = (w.column(0, SqlType::CHAR), w.int(3));
    let x = w.column(1, MICRO);
    let imms = [SqlType::CHAR, SqlType::INT, MICRO].map(|ty| ty.code() as i64);
    let imms = [&imms[..], &[7]].concat();
    let sum = w.instr("DATEADD", 0, MICRO, &[unit, count, x], &imms);
    w.root(sum);
    let moved = [
        instant,
        instant + 3,
        instant + 3,
        instant + 3_000,
        instant + 3 * SECOND,
        instant + 180 * SECOND,
        instant + 3 * HOUR,
        instant + 3 * HOUR,
        instant + 3 * DAY,
        instant + 21 * DAY,
        add_months(instant, 3),
        add_months(instant, 36),
        LONG_NULL,
    ];
    let columns = [fixed(SqlType::CHAR, &chars), fixed(MICRO, &instants)];
    assert_values(&w, &columns, &[moved.to_vec()]);
}

/// The bytes of a registration.
#[derive(Default)]
struct Registration(Vec<u8>);

impl Registration {
    fn ints(&mut self, values: &[i32]) -> &mut Self {
        self.0
            .extend(values.iter().flat_map(|value| value.to_le_bytes()));
        self
    }

    fn longs(&mut self, values: &[i64]) -> &mut Self {
        self.ints(&[values.len() as i32]);
        self.0
            .extend(values.iter().flat_map(|value| value.to_le_bytes()));
        self
    }

    fn text(&mut self, text: &str) -> &mut Self {
        self.ints(&[text.encode_utf16().count() as i32]);
        self.0.extend(utf16(text));
        self
    }

    fn names(&mut self, names: &[&str]) -> &mut Self {
        self.ints(&[names.len() as i32]);
        for name in names {
            self.text(name);
        }
        self
    }

    fn tokens(&mut self, names: &[(&str, i32)]) -> &mut Self {
        self.ints(&[names.len() as i32]);
        for (name, index) in names {
            let name = name.to_ascii_uppercase();
            self.0.extend(&utf16(&name)[..2]);
            self.ints(&[*index]).text(&name);
        }
        self
    }
}

/// 2024-03-31T01:00Z, when the zone `Test/Zone` moves from an hour ahead of
/// UTC to two, and 2024-10-27T01:00Z, when it moves back.
const SPRING: i64 = 1_711_846_800 * SECOND;
const AUTUMN: i64 = 1_729_990_800 * SECOND;

/// 2011-12-30T10:00Z, when the zone `Test/Samoa` moves from ten hours behind
/// UTC to fourteen ahead and skips a day, and 2012-03-31T14:00Z, when it moves
/// back by an hour.
const SKIP: i64 = 1_325_239_200;
const BACK: i64 = 1_333_202_400;

/// Registers what Java registers: three zones, the English locale, and the
/// calendar of an exchange with one session. Returns the number of the last.
pub(crate) fn register() -> i64 {
    static CALENDARS: OnceLock<i64> = OnceLock::new();
    *CALENDARS.get_or_init(|| {
        let mut zones = Registration::default();
        // the century of 20, and no letters
        zones.ints(&[2_000, 0, 3]);
        zones.ints(&[1, 0, 0]).longs(&[]).longs(&[]).ints(&[0, 0]);
        let transitions = [SPRING / SECOND, AUTUMN / SECOND];
        let local = [
            transitions[0] + 3_600,
            transitions[0] + 7_200,
            transitions[1] + 3_600,
            transitions[1] + 7_200,
        ];
        zones.ints(&[0, 0, 3_600]).longs(&transitions).longs(&local);
        zones.ints(&[3, 3_600, 7_200, 3_600, 0]);
        let hour = |instant: i64, ahead: i64| instant + ahead * 3_600;
        let local = [
            hour(SKIP, -10),
            hour(SKIP, 14),
            hour(BACK, 13),
            hour(BACK, 14),
        ];
        zones
            .ints(&[0, 0, 13 * 3_600])
            .longs(&[SKIP, BACK])
            .longs(&local);
        zones.ints(&[3, -10 * 3_600, 14 * 3_600, 13 * 3_600, 0]);
        register_time_zones(&zones.0).unwrap();
        let months = [
            "January",
            "February",
            "March",
            "April",
            "May",
            "June",
            "July",
            "August",
            "September",
            "October",
            "November",
            "December",
        ];
        let days = [
            "",
            "Sunday",
            "Monday",
            "Tuesday",
            "Wednesday",
            "Thursday",
            "Friday",
            "Saturday",
        ];
        let short = |names: &[&'static str]| -> Vec<&'static str> {
            names
                .iter()
                .map(|name| &name[..name.len().min(3)])
                .collect()
        };
        let numbered = |names: &[&'static str]| -> Vec<(&'static str, i32)> {
            let names = names
                .iter()
                .enumerate()
                .filter(|(_, name)| !name.is_empty());
            names.map(|(at, name)| (*name, at as i32)).collect()
        };
        let mut locale = Registration::default();
        locale.tokens(&[("UTC", 0), ("Test/Zone", 1), ("Test/Samoa", 2), ("Z", 0)]);
        // a short name matches where the long one does not
        let with_short = |names: &[&'static str]| -> Vec<(&'static str, i32)> {
            [numbered(names), numbered(&short(names))].concat()
        };
        locale
            .tokens(&with_short(&months))
            .tokens(&with_short(&days));
        locale
            .tokens(&[("AM", 0), ("PM", 1)])
            .tokens(&[("BC", 0), ("AD", 1)]);
        locale
            .names(&months)
            .names(&short(&months))
            .names(&days)
            .names(&short(&days));
        locale.names(&["AM", "PM"]).names(&["BC", "AD"]);
        assert_eq!(register_date_locale(&locale.0).unwrap(), 0);
        let mut calendars = Registration::default();
        let session = day_of(2024, 2, 29) * DAY;
        calendars.ints(&[1]).text("XTST").ints(&[1]);
        calendars.0.extend((session + 14 * HOUR).to_le_bytes());
        calendars.0.extend((session + 21 * HOUR - 1).to_le_bytes());
        register_tick_calendars(&calendars.0).unwrap() as i64
    })
}

/// The microseconds of a date and a time in UTC.
fn at(date: (i64, i64, i64), time: i64) -> i64 {
    day_of(date.0, date.1, date.2) * DAY + time
}

#[test]
fn zones_shift_instants_around_their_changes() {
    register();
    let mut w = Writer::default();
    for name in ["TO_TIMEZONE", "TO_UTC"] {
        let instant = w.column(0, MICRO);
        let zone = text(&mut w, "test/zone");
        let types = [MICRO.code() as i64, SqlType::STRING.code() as i64, 0, 7];
        let constant = w.instr(name, 0, MICRO, &[instant, zone], &types);
        w.root(constant);
        let (instant, zone) = (w.column(0, MICRO), w.column(1, SqlType::STRING));
        let by_row = w.instr(name, 0, MICRO, &[instant, zone], &types);
        w.root(by_row);
    }
    // each instant, its local time, and the instant of that time as a local one
    let rows = [
        (SPRING - 1, SPRING - 1 + HOUR, SPRING - 1 - HOUR),
        (SPRING, SPRING + 2 * HOUR, SPRING - HOUR),
        // a time the zone skips is as long after the change as after the gap
        (SPRING + HOUR, SPRING + 3 * HOUR, SPRING),
        (
            SPRING + 2 * HOUR - 1,
            SPRING + 4 * HOUR - 1,
            SPRING + HOUR - 1,
        ),
        (SPRING + 2 * HOUR, SPRING + 4 * HOUR, SPRING),
        (AUTUMN - 1, AUTUMN - 1 + 2 * HOUR, AUTUMN - 1 - 2 * HOUR),
        (AUTUMN, AUTUMN + HOUR, AUTUMN - 2 * HOUR),
        // of the two instants of a time that repeats, the earlier one
        (AUTUMN + HOUR, AUTUMN + 2 * HOUR, AUTUMN - HOUR),
        (AUTUMN + 2 * HOUR, AUTUMN + 3 * HOUR, AUTUMN + HOUR),
        (LONG_NULL, LONG_NULL, LONG_NULL),
    ];
    let instants: Vec<i64> = rows.iter().map(|row| row.0).collect();
    let zones = Column::strings(&vec![Some(utf16("Test/Zone")); rows.len()]);
    let local: Vec<i64> = rows.iter().map(|row| row.1).collect();
    let utc: Vec<i64> = rows.iter().map(|row| row.2).collect();
    let expected = [local.clone(), local, utc.clone(), utc];
    assert_values(&w, &[fixed(MICRO, &instants), zones.desc()], &expected);
}

#[test]
fn between_reads_no_endpoint_after_null_and_takes_them_in_either_order() {
    let mut w = Writer::default();
    let [key, a, b] = [0, 1, 2].map(|index| w.column(index, MICRO));
    let between = w.call("BETWEEN", SqlType::BOOLEAN, &[key, a, b]);
    w.root(between);
    let rows = [
        (5, 1, 9, 1),
        (5, 9, 1, 1),
        (5, 5, 5, 1),
        (5, 6, 9, 0),
        (9, 1, 9, 1),
        (10, 1, 9, 0),
        (LONG_NULL, 1, 9, 0),
        (LONG_NULL, LONG_NULL, LONG_NULL, 0),
        (5, LONG_NULL, 9, 0),
        (5, 1, LONG_NULL, 0),
    ];
    let columns: Vec<Vec<i64>> = vec![
        rows.iter().map(|row| row.0).collect(),
        rows.iter().map(|row| row.1).collect(),
        rows.iter().map(|row| row.2).collect(),
    ];
    let columns: Vec<ColumnDesc> = columns.iter().map(|column| fixed(MICRO, column)).collect();
    let expected = vec![rows.iter().map(|row| row.3 as u8).collect()];
    assert_values(&w, &columns, &expected);
}

#[test]
fn a_column_compares_with_endpoints_that_all_rows_share() {
    const INTERVAL: SqlType = SqlType::of(39 | 1 << 17);
    let keys = with_null(-3..30, LONG_NULL);
    let ranges = [
        [LONG_NULL; 2],
        [0, 0],
        [4, 9],
        [9, 4],
        [-1, i64::MAX],
        [LONG_NULL, 7],
    ];
    let mut w = Writer::default();
    let mut expected: Vec<Vec<u8>> = vec![];
    for a in ranges {
        for (is_flipped, is_negated) in [(false, false), (false, true), (true, false), (true, true)]
        {
            let mut args = [
                w.column(0, MICRO),
                w.constant(INTERVAL, &a.map(i64::to_le_bytes).concat()),
            ];
            let mut imms = [MICRO, INTERVAL, MICRO].map(|ty| ty.code() as i64);
            if is_flipped {
                args.reverse();
                imms.swap(0, 1);
            }
            let flags = if is_negated { flags::NEGATED } else { 0 };
            let equal = w.instr("EQ_TEMPORAL", flags, SqlType::BOOLEAN, &args, &imms);
            w.root(equal);
            let holds = |&key: &i64| ((a[0] <= key && key <= a[1]) != is_negated) as u8;
            expected.push(keys.iter().map(holds).collect());
        }
        for b in ranges {
            let args = [
                w.column(0, MICRO),
                w.constant(INTERVAL, &a.map(i64::to_le_bytes).concat()),
                w.constant(INTERVAL, &b.map(i64::to_le_bytes).concat()),
            ];
            let between = w.call("BETWEEN", SqlType::BOOLEAN, &args);
            w.root(between);
            let holds = |&key: &i64| {
                let has_null = [key, a[0], b[0]].contains(&LONG_NULL);
                (!has_null && a[0].min(b[0]) <= key && key <= a[1].max(b[1])) as u8
            };
            expected.push(keys.iter().map(holds).collect());
        }
    }
    assert_values(&w, &[fixed(MICRO, &keys)], &expected);
}

#[test]
fn an_interval_is_null_where_it_equals_an_untyped_null() {
    const INTERVAL: SqlType = SqlType::of(39 | 1 << 17);
    let rows = [
        [LONG_NULL; 2],
        [0, 5],
        [LONG_NULL; 2],
        [5, LONG_NULL],
        [0; 2],
    ];
    let intervals: Vec<i64> = rows.concat();
    let is_null: Vec<u8> = rows
        .iter()
        .map(|row| (*row == [LONG_NULL; 2]) as u8)
        .collect();
    let mut w = Writer::default();
    let mut expected = vec![];
    for is_first in [false, true] {
        for flags in [0, flags::NEGATED] {
            let mut args = [w.column(0, INTERVAL), w.constant(SqlType::NULL, &[0])];
            if is_first {
                args.reverse();
            }
            let equal = w.instr("EQ_INTERVAL", flags, SqlType::BOOLEAN, &args, &[]);
            w.root(equal);
            expected.push(
                is_null
                    .iter()
                    .map(|&value| value ^ (flags != 0) as u8)
                    .collect(),
            );
        }
    }
    assert_values(&w, &[fixed(INTERVAL, &intervals)], &expected);
}

#[test]
fn an_interval_of_microseconds_converts_to_nanoseconds() {
    const FROM: SqlType = SqlType::of(39 | 1 << 17);
    const TO: SqlType = SqlType::of(39 | 1 << 18);
    const LAST: i64 = i64::MAX / 1_000;
    let mut ranges = vec![
        [LONG_NULL; 2],
        [0, 5],
        [-7, LONG_NULL],
        [LONG_NULL, 9],
        [-LAST, LAST],
    ];
    // rows past the last whole vector
    ranges.extend((0..14).map(|row| [row, row * SECOND]));
    let nanos = |instant: i64| {
        if instant == LONG_NULL {
            LONG_NULL
        } else {
            instant * 1_000
        }
    };
    let expected: Vec<[i64; 2]> = ranges.iter().map(|range| range.map(nanos)).collect();
    let mut w = Writer::default();
    let column = w.column(0, FROM);
    let cast = w.call("CAST", TO, &[column]);
    w.root(cast);
    assert_values(&w, &[fixed(FROM, &ranges.concat())], &[expected]);

    let mut w = Writer::default();
    let column = w.column(0, FROM);
    let shared = w.bind(0, FROM);
    for range in [column, shared] {
        let cast = w.call("CAST", TO, &[range]);
        w.root(cast);
    }
    let tas = TestAllocatorState::new();
    let mut s = slotted(&w, &tas);
    let beyond = [[3, 4], [LAST + 1, 0], [0, -LAST - 1], [5, 6]];
    for (shared, failed) in [
        ([1i64, 2], vec![1, 2]),
        ([0, LAST + 1], vec![0, 1, 1, 2, 2, 3]),
    ] {
        s.bind_value(0, Some(&shared.map(i64::to_le_bytes).concat()));
        s.open().unwrap();
        // SAFETY: the column outlives the evaluation.
        unsafe { s.evaluate(&[fixed(FROM, &beyond.concat())], 4) }.unwrap();
        let mut rows: Vec<u32> = s.errors().iter().map(|error| error.row).collect();
        rows.sort();
        assert_eq!(rows, failed);
        for error in s.errors() {
            assert_eq!(error.kind, ErrorKind::InconvertibleLong as u16);
            assert_eq!(error.a.abs(), LAST + 1);
        }
        let converted = values::<[i64; 2]>(&s.outputs()[0], 4);
        assert_eq!(
            [converted[0], converted[3]],
            [[3_000, 4_000], [5_000, 6_000]]
        );
    }
}

#[test]
fn a_shared_endpoint_that_fails_fails_the_rows_that_read_it() {
    // more microseconds than nanoseconds can hold
    let beyond = i64::MAX.to_le_bytes();
    let keys = [5_000, LONG_NULL, 7_000];
    for (endpoints, failed) in [([true, false], [0, 2]), ([false, true], [0, 2])] {
        let mut w = Writer::default();
        let mut args = vec![w.column(0, NANO)];
        for is_beyond in endpoints {
            args.push(if is_beyond {
                w.constant(MICRO, &beyond)
            } else {
                w.constant(MICRO, &6i64.to_le_bytes())
            });
        }
        let between = w.call("BETWEEN", SqlType::BOOLEAN, &args);
        w.root(between);
        on_every_tier(&w, &[fixed(NANO, &keys)], 3, |state| {
            let mut rows: Vec<u32> = state.errors().iter().map(|e| e.row).collect();
            rows.sort();
            assert_eq!(rows, failed);
            assert!(state.errors().iter().all(|e| e.a == i64::MAX as u64 as i64));
        });
    }
}

#[test]
fn a_failing_endpoint_fails_only_the_rows_that_read_it() {
    for ty in [MICRO, SqlType::DATE] {
        let mut w = Writer::default();
        let key = w.column(0, NANO);
        let a = w.column(1, NANO);
        let b = w.column(2, ty);
        let between = w.call("BETWEEN", SqlType::BOOLEAN, &[key, a, b]);
        w.root(between);
        let keys = [5_000, LONG_NULL, 5_000, 5_000];
        let first = [1, 1, LONG_NULL, 1];
        // more than nanoseconds can hold, but for the last row
        let second = [i64::MAX, i64::MAX, i64::MAX, 6];
        let columns = [fixed(NANO, &keys), fixed(NANO, &first), fixed(ty, &second)];
        on_every_tier(&w, &columns, 4, |state| {
            let failed: Vec<[i64; 4]> = state
                .errors()
                .iter()
                .map(|e| [e.row as i64, e.kind as i64, e.a, e.b])
                .collect();
            let kind = ErrorKind::InconvertibleLong as i64;
            assert_eq!(failed, [[0, kind, i64::MAX, ty.code() as i64]]);
            assert_eq!(values::<u8>(&state.outputs()[0], 4), [0, 0, 0, 1]);
        });
    }
}

/// Checks the ranges of texts in an IN: that exactly the given instants, each
/// the first or the last one of a range, and their neighbours inside are in.
fn assert_ranges(rows: &[(&str, &[[i64; 2]])], now: i64) {
    let calendars = register();
    let (mut names, mut texts) = (vec![], vec![]);
    let (mut keys, mut expected) = (vec![], vec![]);
    // keys that a text would hold if it spelled the ranges it only seems to
    let others = [
        LONG_NULL,
        0,
        now,
        at((2024, 1, 1), HOUR),
        at((2024, 2, 29), 12 * HOUR),
        at((2024, 3, 1), HOUR),
    ];
    for (text, ranges) in rows {
        let ends = ranges.iter().flatten();
        for key in ends.flat_map(|&end| [end - 1, end, end + 1]).chain(others) {
            names.push(*text);
            texts.push(Some(utf16(text)));
            keys.push(key);
            expected.push(ranges.iter().any(|&[from, to]| (from..=to).contains(&key)) as u8);
        }
    }
    let mut w = Writer::default();
    let key = w.column(0, MICRO);
    let text = w.column(1, SqlType::STRING);
    let now = w.constant(MICRO, &now.to_le_bytes());
    let types = [MICRO, SqlType::STRING, MICRO].map(|ty| ty.code() as i64);
    // the position, lenient, the type of the key, the locale, the calendars,
    // and the limits: of the depth, of the ranges before a union and after it
    let imms = [&types[..], &[0, 0, types[0], 0, calendars, 8, 4, 64]].concat();
    let call = w.instr(
        "IN_INTERVAL_TEXT",
        0,
        SqlType::BOOLEAN,
        &[key, text, now],
        &imms,
    );
    w.root(call);
    let texts = Column::strings(&texts);
    let rows = expected.len();
    on_every_tier(&w, &[fixed(MICRO, &keys), texts.desc()], rows, |state| {
        assert!(state.errors().is_empty());
        let actual = values::<u8>(&state.outputs()[0], rows);
        for row in 0..rows {
            assert_eq!(
                actual[row], expected[row],
                "{} IN '{}'",
                keys[row], names[row]
            );
        }
    });
}

#[test]
fn tick_expressions_spell_ranges() {
    // Thursday 2024-02-29T10:11:12.123456Z
    let leap = (2024, 2, 29);
    let now = at(leap, 36_672_123_456);
    let day = |date| [at(date, 0), at(date, DAY - 1)];
    let hours = |date, from: i64, to: i64| [at(date, from * HOUR), at(date, to * HOUR - 1)];
    let minute = 60 * SECOND;
    assert_ranges(
        &[
            ("2024-02", &[[at((2024, 2, 1), 0), at((2024, 3, 1), -1)]]),
            ("2024-W09", &[[at((2024, 2, 26), 0), at((2024, 3, 4), -1)]]),
            ("2024-02-29T10", &[hours(leap, 10, 11)]),
            ("2024-02-29T10:11:12.1234567", &[]),
            (
                "2024-02-29T10:11",
                &[[at(leap, 611 * minute), at(leap, 612 * minute) - 1]],
            ),
            // a space before the time makes it an instant
            ("2024-02-29 10:11", &[[at(leap, 611 * minute); 2]]),
            // a duration does not include its last instant, in either direction
            (
                "2024-02-29T10;1h30m",
                &[[at(leap, 10 * HOUR), at(leap, 690 * minute) - 1]],
            ),
            ("2024-02-29;-2d", &[[at((2024, 2, 27), 0), at(leap, -1)]]),
            (
                "2024-02-29;1h;1d;3",
                &[
                    hours(leap, 0, 1),
                    hours((2024, 3, 1), 0, 1),
                    hours((2024, 3, 2), 0, 1),
                ],
            ),
            (
                "2024-01-31;1h;1M;2",
                &[hours((2024, 1, 31), 0, 1), hours(leap, 0, 1)],
            ),
            // the lists, whose ranges join when they touch
            (
                "2024-02-[28,29]",
                &[[at((2024, 2, 28), 0), at((2024, 3, 1), -1)]],
            ),
            (
                "2024-[1..3]-01",
                &[day((2024, 1, 1)), day((2024, 2, 1)), day((2024, 3, 1))],
            ),
            (
                "[2024-02-29,2024-01-01]T[09,14]",
                &[
                    hours((2024, 1, 1), 9, 10),
                    hours((2024, 1, 1), 14, 15),
                    hours(leap, 9, 10),
                    hours(leap, 14, 15),
                ],
            ),
            (
                "2024-02-29T[09:00,14:30];30m",
                &[
                    [at(leap, 9 * HOUR), at(leap, 570 * minute) - 1],
                    [at(leap, 870 * minute), at(leap, 15 * HOUR) - 1],
                ],
            ),
            // the filters
            (
                "2024-02-[23..27]#Mon,Fri",
                &[day((2024, 2, 23)), day((2024, 2, 26))],
            ),
            (
                "2024-02-[23..27]#weekend",
                &[[at((2024, 2, 24), 0), at((2024, 2, 26), -1)]],
            ),
            (
                "2024-02#thursday",
                &[
                    day((2024, 2, 1)),
                    day((2024, 2, 8)),
                    day((2024, 2, 15)),
                    day((2024, 2, 22)),
                    day(leap),
                ],
            ),
            ("2024-02#xtst", &[hours(leap, 14, 21)]),
            ("2024-02-29T20#XTST;1h", &[hours(leap, 20, 22)]),
            // the zones, and a time in a gap, half an hour after its start
            ("2024-02-29T10@+02:00", &[hours(leap, 8, 9)]),
            ("2024-02-29T10@Test/Zone", &[hours(leap, 9, 10)]),
            (
                "2024-03-31T02:30@Test/Zone;1h",
                &[[SPRING, SPRING + HOUR - 1]],
            ),
            (
                "[2024-02-29@+01:00,2024-02-28]T10",
                &[hours((2024, 2, 28), 10, 11), hours(leap, 9, 10)],
            ),
            // the clock
            ("$now", &[[now, now]]),
            ("$today", &[day(leap)]),
            ("$today + 2bd", &[day((2024, 3, 4))]),
            (
                "$yesterday..$tomorrow",
                &[[at((2024, 2, 28), 0), at((2024, 3, 2), -1)]],
            ),
            ("[$today - 3bd..$today]#Mon", &[day((2024, 2, 26))]),
            ("$now - 1h..$now", &[[now - HOUR, now]]),
            ("$today + 1M", &[day((2024, 3, 29))]),
            // no expressions
            ("", &[]),
            ("2024-[01", &[]),
            ("2024-02-30", &[]),
            ("2024-[02..01]", &[]),
            ("2024-02-29@nowhere", &[]),
            ("2024-02-29#noday", &[]),
            ("2024-02-29;1x", &[]),
            ("$tomorrow..$today", &[]),
            ("$noon", &[]),
            ("2024-01-01T[[[[[[[[[1]]]]]]]]]", &[]),
        ],
        now,
    );
}

#[test]
fn a_tick_expression_with_too_many_ranges_spells_none() {
    let days = |count: i64| -> Vec<[i64; 2]> {
        (0..count)
            .map(|day| {
                [
                    at((2024, 1, 1), day * 2 * DAY),
                    at((2024, 1, 2), day * 2 * DAY) - 1,
                ]
            })
            .collect()
    };
    let list = |count: i64| {
        let dates: Vec<String> = (0..count)
            .map(|day| civil(day_of(2024, 1, 1) + day * 2))
            .map(|(year, month, day)| format!("{year}-{month:02}-{day:02}"))
            .collect();
        format!("[{}]", dates.join(","))
    };
    // the limit of the ranges after a union is 64
    assert_ranges(&[(&list(64), &days(64)), (&list(65), &[])], 0);
    // the ranges of these join to one or two, but reading them takes steps, and
    // tests may take 4,096 of them
    let noon = at((2024, 2, 29), 12 * HOUR);
    assert_ranges(
        &[
            ("2024-02-29T12:00:00.[0..999]", &[[noon, noon + SECOND - 1]]),
            ("2024-02-29T12:00:00.[0..5000]", &[]),
            ("$today..$today + 1000d", &[[0, 1_001 * DAY - 1]]),
            ("$today..$today + 5000d", &[]),
        ],
        0,
    );
}

#[test]
fn an_element_of_a_list_that_spells_no_time_fails_or_is_null() {
    let calendars = register();
    for is_lenient in [false, true] {
        let mut w = Writer::default();
        let key = w.column(0, MICRO);
        let text = w.column(1, SqlType::VARCHAR);
        let types = [MICRO, SqlType::VARCHAR].map(|ty| ty.code() as i64);
        let imms = [
            &types[..],
            &[3, is_lenient as i64, types[0], 0, calendars, 8, 256, 1_000],
        ]
        .concat();
        let call = w.instr("IN_ELEMENT_TEXT", 0, SqlType::BOOLEAN, &[key, text], &imms);
        w.root(call);
        let rows: [(&str, i64, u8, bool); 9] = [
            // a literal is an instant, not all of its day
            ("2024-02-29", at((2024, 2, 29), 0), 1, false),
            ("2024-02-29", at((2024, 2, 29), 1), 0, false),
            (
                "2024-02-29T10;1h",
                at((2024, 2, 29), 10 * HOUR + 1),
                1,
                false,
            ),
            ("12", 12, 1, false),
            // between two microseconds
            (
                "2024-02-29T00:00:00.0000001",
                at((2024, 2, 29), 0),
                0,
                false,
            ),
            ("no time", 0, 0, true),
            ("no time", LONG_NULL, 1, true),
            ("$today", 0, 0, true),
            ("\u{e9}", 0, 0, true),
        ];
        let keys: Vec<i64> = rows.iter().map(|row| row.1).collect();
        let texts: Vec<_> = rows
            .iter()
            .map(|row| Some(row.0.as_bytes().to_vec()))
            .collect();
        let texts = Column::varchar(&texts);
        on_every_tier(
            &w,
            &[fixed(MICRO, &keys), texts.desc()],
            rows.len(),
            |state| {
                let failed: Vec<usize> = state
                    .errors()
                    .iter()
                    .map(|error| error.row as usize)
                    .collect();
                let actual = values::<u8>(&state.outputs()[0], rows.len());
                for (row, &(text, _, expected, fails)) in rows.iter().enumerate() {
                    assert_eq!(failed.contains(&row), fails && !is_lenient, "{text}");
                    if !fails || is_lenient {
                        assert_eq!(actual[row], expected, "{text}");
                    }
                }
            },
        );
    }
}

#[test]
fn an_in_over_ranges_agrees_with_a_scan_of_them() {
    const INTERVAL: SqlType = SqlType::of(39 | 1 << 17);
    let mut random = 3u64;
    let mut next = |bound: u64| {
        random = random
            .wrapping_mul(0x5851_f42d_4c95_7f2d)
            .wrapping_add(0x1405_7b7e_f767_814f);
        ((random >> 33) % bound) as i64
    };
    let keys = with_null(-5..200, LONG_NULL);
    for count in 1..24 {
        // ranges that overlap, repeat and nest, and NULL among some of them
        let mut ranges: Vec<[i64; 2]> = (0..count)
            .map(|_| {
                let from = next(190);
                [from, from + next(9)]
            })
            .collect();
        if count % 3 == 0 {
            ranges[0] = [LONG_NULL; 2];
        }
        let mut w = Writer::default();
        let mut args = vec![w.column(0, MICRO)];
        for range in &ranges {
            args.push(w.constant(INTERVAL, &range.map(i64::to_le_bytes).concat()));
        }
        let call = w.call("IN_RANGES", SqlType::BOOLEAN, &args);
        w.root(call);
        let is_in = |key: &i64| ranges.iter().any(|&[from, to]| (from..=to).contains(key)) as u8;
        let expected = vec![keys.iter().map(is_in).collect()];
        assert_values(&w, &[fixed(MICRO, &keys)], &expected);
    }
}

#[test]
fn formats_print_the_parts_of_an_instant_and_read_them_back() {
    register();
    let values: Vec<i64> = instants()
        .0
        .into_iter()
        .filter(|&instant| (month_start(12)..month_start(120_000)).contains(&instant))
        .collect();
    let pattern = "yyyy-MM-ddTHH:mm:ss.SSSUUU, d MMM";
    let days = [
        "Monday",
        "Tuesday",
        "Wednesday",
        "Thursday",
        "Friday",
        "Saturday",
        "Sunday",
    ];
    let months = "JanFebMarAprMayJunJulAugSepOctNovDec";
    let types = |ty: SqlType| [ty.code() as i64, SqlType::STRING.code() as i64];
    let mut w = Writer::default();
    for pattern in [pattern, "EE h a"] {
        let instant = w.column(0, MICRO);
        let pattern = text(&mut w, pattern);
        let imms = [&types(MICRO)[..], &[0]].concat();
        let printed = w.instr("TO_STR", 0, SqlType::STRING, &[instant, pattern], &imms);
        w.root(printed);
    }
    let instant = w.column(0, MICRO);
    let format = text(&mut w, pattern);
    let imms = [&types(MICRO)[..], &[0]].concat();
    let printed = w.instr("TO_STR", 0, SqlType::STRING, &[instant, format], &imms);
    let format = text(&mut w, pattern);
    let imms = [&types(SqlType::STRING)[..], &[0, 2_000, 0]].concat();
    let parsed = w.instr("TO_TIMESTAMP", 0, MICRO, &[printed, format], &imms);
    w.root(parsed);
    let column = with_null(values.iter().copied(), LONG_NULL);
    on_every_tier(&w, &[fixed(MICRO, &column)], column.len(), |state| {
        assert!(state.errors().is_empty());
        let [dates, times] = [0, 1].map(|root| read(&state.outputs()[root], column.len()));
        for (row, &value) in values.iter().enumerate() {
            let (day, time) = (value.div_euclid(DAY), value.rem_euclid(DAY));
            let (year, month, date) = civil(day);
            let (hour, minute, second) = (time / HOUR, time / 60_000_000 % 60, time / SECOND % 60);
            let name = &months[month as usize * 3 - 3..month as usize * 3];
            let expected = format!(
                "{year:04}-{month:02}-{date:02}T{hour:02}:{minute:02}:{second:02}.{:06}, {date} {name}",
                time % SECOND
            );
            assert_eq!(dates[row], Some(utf16(&expected)), "{expected}");
            let half = if hour < 12 { "AM" } else { "PM" };
            let weekday = days[(day + 3).rem_euclid(7) as usize];
            let expected = format!("{weekday} {} {half}", (hour + 11) % 12 + 1);
            assert_eq!(times[row], Some(utf16(&expected)), "{expected}");
        }
        assert_eq!(dates[values.len()], None);
        let parsed = super::values::<i64>(&state.outputs()[2], column.len());
        for (row, &value) in column.iter().enumerate() {
            assert_eq!(parsed[row], value, "row {row}");
        }
    });
}

#[test]
fn patterns_of_digits_print_at_every_length() {
    register();
    let (micros, nanos) = instants();
    let is_common = |instant: &i64| {
        let year = civil(instant.div_euclid(DAY)).0;
        (1_000..=9_999).contains(&year)
    };
    // the years of four digits first, then a few among others
    let (common, others): (Vec<i64>, Vec<i64>) = micros.into_iter().partition(is_common);
    let others = others
        .into_iter()
        .filter(|&instant| instant >= month_start(12));
    let column: Vec<i64> = common.iter().copied().chain(others.take(700)).collect();
    let column = with_null(column.into_iter(), LONG_NULL);
    let nanos: Vec<i64> = nanos.into_iter().take(column.len() - 1).collect();
    let nanos = with_null(nanos.into_iter(), LONG_NULL);
    let expected = |pattern: &str, instant: i64, nano: i64| {
        let (day, time) = (instant.div_euclid(DAY), instant.rem_euclid(DAY));
        let (year, month, date) = civil(day);
        [
            ("yyyy", format!("{year:04}")),
            ("MM", format!("{month:02}")),
            ("dd", format!("{date:02}")),
            ("HH", format!("{:02}", time / HOUR)),
            ("mm", format!("{:02}", time / 60_000_000 % 60)),
            ("ss", format!("{:02}", time / SECOND % 60)),
            ("SSS", format!("{:03}", time / 1_000 % 1_000)),
            ("UUU", format!("{:03}", time % 1_000)),
            ("NNN", format!("{nano:03}")),
        ]
        .iter()
        .fold(pattern.to_string(), |text, (part, digits)| {
            text.replace(part, digits)
        })
    };
    let mut w = Writer::default();
    let patterns = [
        "HH:mm",
        "yyyyMMdd",
        "yyyy-MM-dd",
        "yyyy-MM-ddTHH:mm:ss.SSSUUUZ",
        "yyyy-MM-dd ------------------------------ HH:mm:ss",
        "HH ------------------------------------ mm",
        "yyyy-MM-dd\u{20ac}HH:mm:ss",
    ];
    for pattern in patterns {
        let args = [w.column(0, MICRO), text(&mut w, pattern)];
        let imms = [MICRO.code() as i64, SqlType::STRING.code() as i64, 0];
        let printed = w.instr("TO_STR", 0, SqlType::STRING, &args, &imms);
        w.root(printed);
    }
    for (index, ty) in [(0, MICRO), (1, NANO)] {
        for text in [SqlType::STRING, SqlType::VARCHAR] {
            let instant = w.column(index, ty);
            let printed = w.instr("CAST", 0, text, &[instant], &[ty.code() as i64]);
            w.root(printed);
        }
    }
    for rows in [column.len(), 1, 7, 65] {
        let from = column.len() - rows;
        let (column, nanos) = (&column[from..], &nanos[nanos.len().saturating_sub(rows)..]);
        let nanos: Vec<i64> = nanos
            .iter()
            .copied()
            .chain([0; 1])
            .cycle()
            .take(rows)
            .collect();
        on_every_tier(
            &w,
            &[fixed(MICRO, column), fixed(NANO, &nanos)],
            rows,
            |state| {
                assert!(state.errors().is_empty());
                for (root, output) in state.outputs().iter().enumerate() {
                    let printed = read(output, rows);
                    for (row, printed) in printed.iter().enumerate() {
                        let is_nano = root >= patterns.len() + 2;
                        let instant = if is_nano { nanos[row] } else { column[row] };
                        if instant == LONG_NULL {
                            assert_eq!(*printed, None);
                            continue;
                        }
                        let text = if is_nano {
                            let (micros, nano) =
                                (instant.div_euclid(1_000), instant.rem_euclid(1_000));
                            expected("yyyy-MM-ddTHH:mm:ss.SSSUUUNNNZ", micros, nano)
                        } else {
                            let pattern = patterns.get(root).unwrap_or(&patterns[3]);
                            expected(pattern, instant, 0)
                        };
                        let is_utf8 = root == patterns.len() + 1 || root == patterns.len() + 3;
                        let text = if is_utf8 {
                            text.into_bytes()
                        } else {
                            utf16(&text)
                        };
                        assert_eq!(*printed, Some(text), "root {root}, row {row}");
                    }
                }
            },
        );
    }
}

#[test]
fn text_for_an_instant_fails_or_is_null() {
    register();
    let rows: [(&str, i64); 7] = [
        ("2024-02-29", at((2024, 2, 29), 0)),
        ("2024-02-29T10:11:12.5", at((2024, 2, 29), 36_672_500_000)),
        (
            "2024-02-29 10:11:12+01:00",
            at((2024, 2, 29), 33_072_000_000),
        ),
        ("-5", -5),
        ("no time", LONG_NULL),
        ("", LONG_NULL),
        ("2024-02-30", LONG_NULL),
    ];
    let texts: Vec<_> = rows.iter().map(|row| Some(utf16(row.0))).collect();
    let texts = Column::strings(&texts);
    for is_lenient in [false, true] {
        let mut w = Writer::default();
        let text = w.column(0, SqlType::STRING);
        // the position, no comparison that reads it, and whether it is lenient
        let imms = [SqlType::STRING.code() as i64, 0, 0, is_lenient as i64];
        let call = w.instr("TEMPORAL_TEXT", 0, MICRO, &[text], &imms);
        w.root(call);
        on_every_tier(&w, &[texts.desc()], rows.len(), |state| {
            let failed: Vec<u32> = state.errors().iter().map(|error| error.row).collect();
            assert_eq!(failed, if is_lenient { vec![] } else { vec![4, 5, 6] });
            let expected: Vec<i64> = rows.iter().map(|row| row.1).collect();
            assert_eq!(values::<i64>(&state.outputs()[0], rows.len()), expected);
        });
    }
}

/// The getter of a TIMESTAMP returns the nanoseconds of a text, also to a reader
/// that declares microseconds, such as `arg_max(x, symbol)`.
#[test]
fn a_reader_of_an_instant_gets_the_nanoseconds_of_a_text() {
    register();
    let texts = ["2024-02-29T10:11:12.5", "-5", "no time"].map(String::from);
    let dictionary = Dictionary::new(&texts, 1);
    let strings: Vec<_> = texts.iter().map(|text| Some(utf16(text))).collect();
    let strings = Column::strings(&[&strings[..], &[None]].concat());
    let symbols = dictionary.column(&[0, 1, 2, INT_NULL]);
    let instant = at((2024, 2, 29), 36_672_500_000) * 1_000;
    for reader in [MICRO, NANO] {
        let mut w = Writer::default();
        for (column, ty) in [(0, SqlType::SYMBOL), (1, SqlType::STRING)] {
            let text = w.column(column, ty);
            let read = w.call("READ", reader, &[text]);
            w.root(read);
        }
        on_every_tier(&w, &[symbols, strings.desc()], 4, |state| {
            for output in state.outputs() {
                assert_eq!(
                    values::<i64>(output, 4),
                    [instant, -5, LONG_NULL, LONG_NULL]
                );
            }
            // the types are those of the text and of the value
            let failed: Vec<_> = state.errors().iter().map(|e| (e.row, e.b)).collect();
            let expected = [SqlType::SYMBOL, SqlType::STRING]
                .map(|ty| (2, ty.code() as i64 | (NANO.code() as i64) << 32));
            assert_eq!(failed, expected);
        });
    }
}

/// Checks `name` of a symbol and a DATE or an instant of `ty`, and its
/// negation, against the values the symbols spell: none for a symbol that
/// fails.
fn check_symbol_equality(
    ty: SqlType,
    rows: &[(Option<&str>, i64, Option<bool>)],
    is_lenient: bool,
) {
    register();
    let texts: Vec<String> = rows
        .iter()
        .filter_map(|row| row.0)
        .map(String::from)
        .collect();
    let dictionary = Dictionary::new(&texts, 1);
    let mut next = 0..;
    let keys: Vec<i32> = rows
        .iter()
        .map(|row| row.0.map_or(INT_NULL, |_| next.next().unwrap()))
        .collect();
    let values_of: Vec<i64> = rows.iter().map(|row| row.1).collect();
    let mut w = Writer::default();
    for flags in [0, flags::NEGATED] {
        let symbol = w.column(0, SqlType::SYMBOL);
        let code = ty.code() as i64;
        let imms = [
            SqlType::SYMBOL.code() as i64,
            0,
            code,
            code,
            is_lenient as i64,
        ];
        let range = w.instr("SYMBOL_RANGE", 0, INTERVAL_RAW, &[symbol], &imms);
        let value = w.column(1, ty);
        let imms = [INTERVAL_RAW.code() as i64, code, code];
        let root = w.instr(
            "EQ_TEMPORAL",
            flags,
            SqlType::BOOLEAN,
            &[range, value],
            &imms,
        );
        w.root(root);
    }
    let columns = [dictionary.column(&keys), fixed(ty, &values_of)];
    on_every_tier(&w, &columns, rows.len(), |state| {
        for (root, is_equal) in [(0, true), (1, false)] {
            let actual = values::<u8>(&state.outputs()[root], rows.len());
            for (row, (text, value, expected)) in rows.iter().enumerate() {
                let expected = expected.map_or(0, |expected| (expected == is_equal) as u8);
                assert_eq!(
                    actual[row], expected,
                    "{text:?} and {value} of {ty}, root {root}"
                );
            }
        }
        let failed: Vec<u32> = state
            .errors()
            .iter()
            .filter(|error| error.root == 0)
            .map(|error| {
                assert_eq!(error.kind, ErrorKind::InconvertibleText as u16);
                let types = SqlType::SYMBOL.code() as i64 | (ty.code() as i64) << 32;
                assert_eq!((error.b, error.c), (types, 0));
                error.row
            })
            .collect();
        let expected: Vec<u32> = (0..rows.len() as u32)
            .filter(|&row| rows[row as usize].2.is_none())
            .collect();
        assert_eq!(failed, expected);
    });
}

#[test]
fn a_symbol_equals_the_instant_its_text_spells() {
    let leap = at((2024, 2, 29), 0);
    let rows = |unit: i64| {
        [
            (Some("2024-02-29"), leap * unit / 1_000, Some(true)),
            (
                Some("2024-02-29T00:00:00.000Z"),
                leap * unit / 1_000 + 1,
                Some(false),
            ),
            (
                Some("2024-02-29T01:00:00+01:00"),
                leap * unit / 1_000,
                Some(true),
            ),
            // the epoch in the unit of the operand
            (Some("5"), 5, Some(true)),
            (Some("-5"), 5, Some(false)),
            (None, LONG_NULL, Some(true)),
            (None, 0, Some(false)),
            (Some("2024-02-29 "), LONG_NULL, None),
            (Some("no time"), 0, None),
            (Some(""), LONG_NULL, None),
        ]
    };
    for (ty, unit) in [(SqlType::DATE, 1), (MICRO, 1_000)] {
        check_symbol_equality(ty, &rows(unit), false);
        // a policy reads what spells no instant as NULL
        let lenient = rows(unit)
            .map(|(text, value, expected)| (text, value, expected.or(Some(value == LONG_NULL))));
        check_symbol_equality(ty, &lenient, true);
    }
    // an instant between two microseconds equals neither, and is a nanosecond
    let text = Some("2024-02-29T00:00:00.000000500Z");
    let between = [(text, leap, Some(false)), (text, leap + 1, Some(false))];
    check_symbol_equality(MICRO, &between, false);
    check_symbol_equality(NANO, &[(text, leap * 1_000 + 500, Some(true))], false);
}

/// A text of the execution that spells no instant fails the query as it opens,
/// but for that of a symbol, which fails the rows.
#[test]
fn a_symbol_of_the_execution_reads_with_the_rows() {
    register();
    let tas = TestAllocatorState::new();
    for (name, is_opened) in [("TEMPORAL_RANGE", true), ("SYMBOL_RANGE", false)] {
        let mut w = Writer::default();
        let text = w.bind(0, SqlType::STRING);
        let code = MICRO.code() as i64;
        let imms = [SqlType::STRING.code() as i64, 17, code, code, 0];
        let range = w.instr(name, 0, INTERVAL_RAW, &[text], &imms);
        let value = w.column(0, MICRO);
        let imms = [INTERVAL_RAW.code() as i64, code, code];
        let root = w.instr("EQ_TEMPORAL", 0, SqlType::BOOLEAN, &[range, value], &imms);
        w.root(root);
        let mut s = slotted(&w, &tas);
        s.bind_value(0, Some(&utf16("no time")));
        s.open().unwrap();
        let errors = |s: &State| {
            s.errors()
                .iter()
                .map(|error| (error.kind, error.c))
                .collect::<Vec<_>>()
        };
        let failure = (ErrorKind::InconvertibleText as u16, 17);
        assert_eq!(
            errors(&s),
            if is_opened { vec![failure] } else { vec![] },
            "{name}"
        );
        if !is_opened {
            for rows in [0, 2] {
                // SAFETY: the column outlives the evaluation.
                unsafe { s.evaluate(&[fixed(MICRO, &[5i64, 6])], rows) }.unwrap();
                assert_eq!(errors(&s), vec![failure; rows], "{name}");
            }
        }
        s.bind_value(0, Some(&utf16("5")));
        s.open().unwrap();
        assert_eq!(
            evaluate::<u8>(&mut s, &[fixed(MICRO, &[5i64, 6])], 2),
            [[1, 0]]
        );
    }
}

/// The range of a text in nanoseconds holds the coarser instants of the
/// comparison between its bounds: none for a text between two of them. A
/// BETWEEN takes such an endpoint inward from either side.
#[test]
fn a_text_finer_than_the_comparison_rounds_inward() {
    register();
    let tas = TestAllocatorState::new();
    let keys = with_null(-3..4, LONG_NULL);
    // nanoseconds from the epoch, and the text of the instant
    let endpoints = [
        (-2_001, "1969-12-31T23:59:59.999997999Z"),
        (-2_000, "1969-12-31T23:59:59.999998000Z"),
        (-1_999, "1969-12-31T23:59:59.999998001Z"),
        (-1, "1969-12-31T23:59:59.999999999Z"),
        (0, "1970-01-01T00:00:00.000000000Z"),
        (1, "1970-01-01T00:00:00.000000001Z"),
        (1_999, "1970-01-01T00:00:00.000001999Z"),
        (2_001, "1970-01-01T00:00:00.000002001Z"),
    ];
    // a text of the execution, and one of each row
    for is_bound in [true, false] {
        let mut w = Writer::default();
        let mut range = |index: u32| {
            let text = if is_bound {
                w.bind(index, SqlType::STRING)
            } else {
                w.column(index + 1, SqlType::STRING)
            };
            let types = [SqlType::STRING, NANO, MICRO].map(|ty| ty.code() as i64);
            let imms = [types[0], 0, types[1], types[2], 0];
            w.instr("TEMPORAL_RANGE", 0, INTERVAL_RAW, &[text], &imms)
        };
        let [a, b, compared] = [0, 1, 0].map(&mut range);
        let key = w.column(0, MICRO);
        let between = w.call("BETWEEN", SqlType::BOOLEAN, &[key, a, b]);
        w.root(between);
        let codes = [INTERVAL_RAW, MICRO, MICRO].map(|ty| ty.code() as i64);
        let key = w.column(0, MICRO);
        let equal = w.instr("EQ_TEMPORAL", 0, SqlType::BOOLEAN, &[compared, key], &codes);
        w.root(equal);
        let mut s = slotted(&w, &tas);
        for (a, a_text) in endpoints {
            for (b, b_text) in endpoints {
                let texts = [a_text, b_text].map(utf16);
                let columns = texts
                    .clone()
                    .map(|text| Column::strings(&vec![Some(text); keys.len()]));
                if is_bound {
                    s.bind_value(0, Some(&texts[0]));
                    s.bind_value(1, Some(&texts[1]));
                }
                s.open().unwrap();
                let columns = [fixed(MICRO, &keys), columns[0].desc(), columns[1].desc()];
                let nanos = |key: i64| (key != LONG_NULL).then(|| key * 1_000);
                let holds = |f: &dyn Fn(i64) -> bool| -> Vec<u8> {
                    keys.iter()
                        .map(|&key| nanos(key).is_some_and(f) as u8)
                        .collect()
                };
                assert_eq!(
                    evaluate::<u8>(&mut s, &columns, keys.len()),
                    [
                        holds(&|key| a.min(b) <= key && key <= a.max(b)),
                        holds(&|key| key == a),
                    ],
                    "{a_text} and {b_text}, bound {is_bound}"
                );
            }
        }
    }
}

/// The side of an equality that no row changes converts as the execution opens,
/// so a value the other precision cannot hold fails the query, even one without
/// rows. An order converts it with each row.
#[test]
fn an_equality_converts_a_value_of_the_execution_once() {
    let tas = TestAllocatorState::new();
    let keys = [5_000, 5_001, LONG_NULL];
    let columns = [fixed(NANO, &keys)];
    for (name, is_opened) in [("EQ_TIMESTAMP", true), ("LT_TIMESTAMP", false)] {
        for is_swapped in [false, true] {
            let mut w = Writer::default();
            let mut args = [w.column(0, NANO), w.bind(0, MICRO)];
            if is_swapped {
                args.reverse();
            }
            let root = w.call(name, SqlType::BOOLEAN, &args);
            w.root(root);
            let mut s = slotted(&w, &tas);
            s.bind_value(0, Some(&i64::MAX.to_le_bytes()));
            s.open().unwrap();
            let failure = (ErrorKind::InconvertibleLong as u16, i64::MAX);
            let errors = |s: &State| {
                s.errors()
                    .iter()
                    .map(|error| (error.kind, error.a))
                    .collect::<Vec<_>>()
            };
            if is_opened {
                assert_eq!(errors(&s), [failure], "{name}");
            } else {
                assert_eq!(errors(&s), [], "{name}");
                // SAFETY: the column outlives the evaluation.
                unsafe { s.evaluate(&columns, 3) }.unwrap();
                assert!(errors(&s).contains(&failure), "{name}");
            }
            let mut run = |value: i64| {
                s.bind_value(0, Some(&value.to_le_bytes()));
                s.open().unwrap();
                evaluate::<u8>(&mut s, &columns, 3).remove(0)
            };
            // 5 microseconds are 5_000 nanoseconds
            let (five, null) = (run(5), run(LONG_NULL));
            match (name, is_swapped) {
                ("EQ_TIMESTAMP", _) => assert_eq!((five, null), (vec![1, 0, 0], vec![0, 0, 1])),
                (_, false) => assert_eq!((five, null), (vec![0, 0, 0], vec![0, 0, 0])),
                (_, true) => assert_eq!((five, null), (vec![0, 1, 0], vec![0, 0, 0])),
            }
        }
    }
}

/// The DATE a symbol casts to has the one form of `DateFormatUtils.UTC_FORMAT`;
/// that of a STRING has any an instant has.
#[test]
fn a_date_reads_a_symbol_in_one_form() {
    register();
    let texts: Vec<String> = [
        "2024-02-29T10:11:12.345Z",
        "2024-02-29",
        "5",
        "2024-02-30T10:11:12.345Z",
        "",
    ]
    .map(String::from)
    .to_vec();
    let dictionary = Dictionary::new(&texts, 1);
    let strings: Vec<_> = texts
        .iter()
        .map(|text| Some(utf16(text)))
        .chain([None])
        .collect();
    let strings = Column::strings(&strings);
    let mut w = Writer::default();
    for (column, ty) in [(0, SqlType::SYMBOL), (1, SqlType::STRING)] {
        let text = w.column(column, ty);
        let cast = w.call("CAST", SqlType::DATE, &[text]);
        w.root(cast);
    }
    let leap = at((2024, 2, 29), 0) / 1_000;
    let instant = leap + 36_672_345;
    let null = LONG_NULL;
    let columns = [
        dictionary.column(&[0, 1, 2, 3, 4, INT_NULL]),
        strings.desc(),
    ];
    let expected = [
        vec![instant, null, null, null, null, null],
        vec![instant, leap, null, null, null, null],
    ];
    assert_values(&w, &columns, &expected);
}

#[test]
fn a_batch_after_the_first_allocates_nothing() {
    let calendars = register();
    let codes =
        |types: &[SqlType]| -> Vec<i64> { types.iter().map(|ty| ty.code() as i64).collect() };
    let mut w = Writer::default();
    let instant = w.column(0, MICRO);
    let pattern = text(&mut w, "EEEE, d MMMM yyyy");
    let imms = [&codes(&[MICRO, SqlType::STRING])[..], &[0]].concat();
    let printed = w.instr("TO_STR", 0, SqlType::STRING, &[instant, pattern], &imms);
    w.root(printed);
    let (instant, zone) = (w.column(0, MICRO), w.column(2, SqlType::STRING));
    let imms = [&codes(&[MICRO, SqlType::STRING])[..], &[0, 7]].concat();
    let local = w.instr("TO_TIMEZONE", 0, MICRO, &[instant, zone], &imms);
    w.root(local);
    let [key, a, b] = [0, 0, 0].map(|index| w.column(index, MICRO));
    let between = w.call("BETWEEN", SqlType::BOOLEAN, &[key, a, b]);
    w.root(between);
    let (key, ticks) = (w.column(0, MICRO), w.column(1, SqlType::STRING));
    let now = w.constant(MICRO, &SPRING.to_le_bytes());
    let imms = [
        &codes(&[MICRO, SqlType::STRING, MICRO])[..],
        &[0, 0, MICRO.code() as i64, 0, calendars, 8, 4, 64],
    ]
    .concat();
    let within = w.instr(
        "IN_INTERVAL_TEXT",
        0,
        SqlType::BOOLEAN,
        &[key, ticks, now],
        &imms,
    );
    w.root(within);

    const ROWS: usize = 60;
    let instants: Vec<i64> = (0..ROWS as i64).map(|row| SPRING + row * HOUR).collect();
    let expressions = [
        "[2024-03-[01..31],$today - 5bd]T[09:00,14:30]@Test/Zone#workday;1h",
        "2024#XTST",
        "2024-W[10..20]",
        "x",
    ];
    let texts: Vec<_> = (0..ROWS)
        .map(|row| Some(utf16(expressions[row % 4])))
        .collect();
    let zones: Vec<_> = (0..ROWS)
        .map(|row| Some(utf16(["Test/Zone", "+01:00", "UTC", "x"][row % 4])))
        .collect();
    let (texts, zones) = (Column::strings(&texts), Column::strings(&zones));
    let columns = [fixed(MICRO, &instants), texts.desc(), zones.desc()];
    let tas = TestAllocatorState::new();
    let mut state = state(&w, &tas);
    state.open().unwrap();
    let mut allocated = (0, 0);
    for batch in 0..4 {
        // SAFETY: the columns borrow vectors that outlive the evaluation.
        unsafe { state.evaluate(&columns, ROWS) }.unwrap();
        let count = (tas.malloc_count(), tas.realloc_count());
        // the second batch may join the blocks that the first one filled
        assert!(batch < 2 || count == allocated, "batch {batch}");
        allocated = count;
    }
}

#[test]
fn no_text_breaks_a_parser() {
    const ROWS: usize = 2_000;
    const PIECES: [&str; 40] = [
        "[",
        "]",
        "..",
        ",",
        ";",
        "@",
        "#",
        "$",
        "T",
        "Z",
        "-",
        ":",
        ".",
        " ",
        "+",
        "W",
        "2024",
        "02",
        "29",
        "1",
        "00",
        "123456789",
        "2147483648",
        "$today",
        "$now",
        "bd",
        "1h",
        "1d",
        "3",
        "wd",
        "Mon",
        "XTST",
        "Test/Zone",
        "+01:00",
        "BC",
        "PM",
        "March",
        "\u{e9}",
        "\u{1f600}",
        "9223372036854775807",
    ];
    let calendars = register();
    let mut random = 11u64;
    let mut next = |bound: usize| {
        random = random
            .wrapping_mul(0x5851_f42d_4c95_7f2d)
            .wrapping_add(0x1405_7b7e_f767_814f);
        (random >> 33) as usize % bound
    };
    let mut texts: Vec<Vec<u8>> = vec![];
    for row in 0..ROWS {
        let mut text = String::new();
        for _ in 0..next(12) {
            text.push_str(PIECES[next(PIECES.len())]);
        }
        let mut bytes = text.into_bytes();
        if row % 16 == 0 && !bytes.is_empty() {
            // no UTF-8 any more
            let at = next(bytes.len());
            bytes[at] = 0x80 | next(128) as u8;
        }
        texts.push(bytes);
    }
    let strings: Vec<_> = texts
        .iter()
        .map(|text| Some(utf16(&String::from_utf8_lossy(text))))
        .collect();
    let varchars: Vec<_> = texts.into_iter().map(Some).collect();
    let (strings, varchars) = (Column::strings(&strings), Column::varchar(&varchars));
    let keys: Vec<i64> = (0..ROWS).map(|row| at((2024, 2, 29), row as i64)).collect();
    for (ty, texts) in [(SqlType::STRING, &strings), (SqlType::VARCHAR, &varchars)] {
        let code = ty.code() as i64;
        let mut w = Writer::default();
        for (index, key_ty) in [(0, MICRO), (2, NANO), (3, SqlType::DATE)] {
            let precision = key_ty.code() as i64;
            let ticks_ty = if key_ty == NANO { NANO } else { MICRO };
            for is_lenient in [0, 1] {
                let (key, source) = (w.column(index, key_ty), w.column(1, ty));
                let settings = [0, is_lenient, precision, 0, calendars, 8, 4, 64];
                let imms = [&[precision, code][..], &settings].concat();
                let call = w.instr(
                    "IN_ELEMENT_TEXT",
                    0,
                    SqlType::BOOLEAN,
                    &[key, source],
                    &imms,
                );
                w.root(call);
            }
            let (key, source) = (w.column(index, key_ty), w.column(1, ty));
            let now = w.constant(ticks_ty, &SPRING.to_le_bytes());
            let types = [precision, code, ticks_ty.code() as i64];
            let imms = [&types[..], &[0, 0, precision, 0, calendars, 8, 4, 64]].concat();
            let args = [key, source, now];
            let call = w.instr("IN_INTERVAL_TEXT", 0, SqlType::BOOLEAN, &args, &imms);
            w.root(call);
            let source = w.column(1, ty);
            let call = w.instr("TEMPORAL_TEXT", 0, key_ty, &[source], &[code, 0, 0, 1]);
            w.root(call);
            let source = w.column(1, ty);
            let call = w.call("CAST", key_ty, &[source]);
            w.root(call);
            for pattern in [
                "yyyy-MM-ddTHH:mm:ss.SSSUUUz",
                "y-M-d h a G",
                "EEEE d MMMM yy",
                "YYYY-ww U+Z",
            ] {
                let source = w.column(1, ty);
                let pattern = text(&mut w, pattern);
                let imms = [code, SqlType::STRING.code() as i64, 0, 2_000, 0];
                let name = if key_ty == SqlType::DATE {
                    "TO_DATE"
                } else {
                    "TO_TIMESTAMP"
                };
                let call = w.instr(name, 0, key_ty, &[source, pattern], &imms);
                w.root(call);
            }
        }
        let columns = [
            fixed(MICRO, &keys),
            texts.desc(),
            fixed(NANO, &keys),
            fixed(SqlType::DATE, &keys),
        ];
        on_every_tier(&w, &columns, ROWS, |state| {
            // the texts that spell nothing fail the elements that are not lenient
            assert!(!state.errors().is_empty());
        });
    }
}

/// The start of the bucket at the local time `line` in `Test/Zone`: the first instant at
/// which its clock reads that or more.
fn start_in_zone(line: i64) -> i64 {
    if line < SPRING + HOUR {
        line - HOUR
    } else if line < SPRING + 2 * HOUR {
        SPRING
    } else if line < AUTUMN + 2 * HOUR {
        line - 2 * HOUR
    } else {
        line - HOUR
    }
}

/// Checks the buckets of `spec`, in microseconds, whose lines are `lines` in local time and
/// start where `start` tells, in either precision and in calls of several sizes.
fn assert_buckets(spec: GridSpec, lines: impl Iterator<Item = i64>, start: impl Fn(i64) -> i64) {
    let mut expected: Vec<i64> = lines.map(start).take_while(|&at| at < spec.end).collect();
    expected.dedup();
    let tas = TestAllocatorState::new();
    for (is_nano, scale) in [(false, 1), (true, 1_000)] {
        let instant = |at: i64| if at == LONG_NULL { at } else { at * scale };
        let clock = match spec.clock {
            Clock::Ahead(offset) => Clock::Ahead(offset * scale),
            zone => zone,
        };
        let spec = GridSpec {
            is_nano,
            clock,
            origin: instant(spec.origin),
            first: instant(spec.first),
            end: instant(spec.end),
            ..spec
        };
        let grid = Buckets::new(&spec).unwrap();
        for size in [1, 7, 10_000] {
            let mut buckets = AcVec::new_in(tas.allocator());
            for from in (0..grid.lines()).step_by(size) {
                grid.append(from..from + size as u64, &mut buckets).unwrap();
            }
            let expected: Vec<i64> = expected.iter().map(|&at| instant(at)).collect();
            assert_eq!(buckets[..], expected, "{spec:?} by {size}");
        }
        // the first and the last instant of each bucket, and a NULL
        let mut cells = vec![(LONG_NULL, LONG_NULL)];
        for pair in expected.windows(2) {
            let (bucket, next) = (instant(pair[0]), instant(pair[1]));
            cells.extend([bucket, bucket + (next - bucket) / 2, next - 1].map(|at| (at, bucket)));
        }
        let assert_floors = |spec: GridSpec, cells: &[(i64, i64)]| {
            let grid = Buckets::new(&spec).unwrap();
            let (instants, expected): (Vec<i64>, Vec<i64>) = cells.iter().copied().unzip();
            for isa in Isa::ALL {
                let Ok(tier) = Tier::new(*isa) else { continue };
                let mut floors = instants.clone();
                grid.floor(tier, &mut floors);
                assert_eq!(floors, expected, "{spec:?}");
            }
        };
        // the first bucket has the instants before it too
        let before = grid.before(spec.first);
        let early = [before - 1, before, spec.first - 1];
        cells.extend(early.map(|at| (at, spec.first)));
        assert_floors(spec, &cells);
        // without one, the origin tells where the buckets start
        let is_aligned = match spec.clock {
            Clock::Ahead(ahead) if !matches!(spec.unit, b'M' | b'y') => {
                spec.origin == spec.first + ahead
            }
            _ => true,
        };
        if is_aligned {
            cells.truncate(cells.len() - early.len());
            cells.extend([before, spec.first - 1].map(|at| (at, before)));
            assert_floors(GridSpec { first: LONG_NULL, ..spec }, &cells);
        }
    }
}

#[test]
fn a_grid_steps_from_bucket_to_bucket() {
    let first = at((2024, 1, 31), 5 * HOUR);
    let spec = GridSpec {
        is_nano: false,
        unit: b'd',
        stride: 1,
        clock: Clock::Ahead(0),
        origin: first,
        first,
        end: first + 1_000 * DAY,
    };
    for (unit, stride, width) in [
        (b's', 86_400, DAY),
        (b'm', 7 * 60, 7 * HOUR),
        (b'h', 50, 50 * HOUR),
        (b'd', 1, DAY),
        (b'd', 3, 3 * DAY),
        (b'w', 2, 14 * DAY),
    ] {
        let lines = (0..).map(|line| first + line * width);
        // the steps of a fixed width need no origin, and the clock moves them all
        for (origin, ahead) in [
            (first, 0),
            (LONG_NULL, 0),
            (first, 9 * HOUR),
            (first + 9 * HOUR, 9 * HOUR),
            (0, -HOUR),
        ] {
            let spec = GridSpec {
                unit,
                stride,
                origin,
                clock: Clock::Ahead(ahead),
                ..spec
            };
            assert_buckets(spec, lines.clone(), |line| line);
        }
    }
    let strides = (1..=12).map(|months| (b'M', months, months));
    for (unit, stride, months) in strides.chain([(b'y', 1, 12), (b'y', 3, 36)]) {
        // from the last day of a month: a shorter one ends the bucket earlier
        let line = |line: i64| {
            let month = 2024 * 12 + line * months;
            let (year, month) = (month / 12, month % 12 + 1);
            at((year, month, month_length(year, month).min(31)), 5 * HOUR)
        };
        let spec = GridSpec { unit, stride, end: first + 9_000 * DAY, ..spec };
        assert_buckets(spec, (0..).map(line), |line| line);
        let ahead = GridSpec {
            clock: Clock::Ahead(6 * HOUR),
            origin: first,
            first: first - 6 * HOUR,
            ..spec
        };
        assert_buckets(ahead, (0..).map(line), |line| line - 6 * HOUR);
        // the calendar's own months, and those moved by an offset before the first day
        for offset in [0, -2 * HOUR] {
            let line = |line: i64| {
                let month = 2023 * 12 + line * months;
                at((month / 12, month % 12 + 1, 1), offset)
            };
            let first = line(0);
            let origin = if offset == 0 { LONG_NULL } else { offset };
            let is_aligned = (2023 * 12 - 1970 * 12) % months == 0;
            if is_aligned {
                assert_buckets(
                    GridSpec { origin, first, ..spec },
                    (0..).map(line),
                    |line| line,
                );
            }
        }
    }
    // nanoseconds, which the buckets of microseconds have whole ones of
    let nanos = GridSpec {
        unit: b'n',
        stride: 7_000,
        end: first + 700,
        ..spec
    };
    assert_buckets(nanos, (0..).map(|line| first + line * 7), |line| line);
    // the first day has no midnight that is an instant
    let calendar = GridSpec {
        is_nano: true,
        origin: LONG_NULL,
        first: LONG_NULL,
        ..spec
    };
    let day = DAY * 1_000;
    let midnight = LONG_NULL / day * day;
    let mut floors = [
        LONG_NULL + 1,
        midnight - 1,
        midnight,
        midnight + day + 1,
        LONG_NULL,
    ];
    let grid = Buckets::new(&calendar).unwrap();
    grid.floor(Tier::detect(), &mut floors);
    assert_eq!(
        floors,
        [LONG_NULL, LONG_NULL, midnight, midnight + day, LONG_NULL]
    );
    // an end at a bucket, right after it, and none at all
    for (end, buckets) in [(0, 0), (1, 1), (DAY, 1), (DAY + 1, 2), (-DAY, 0)] {
        let spec = GridSpec { end: first + end, ..spec };
        assert_eq!(Buckets::new(&spec).unwrap().lines(), buckets, "{end}");
    }
    let last = i64::MAX - DAY / 2;
    let spec = GridSpec {
        first: last - DAY,
        origin: LONG_NULL,
        end: i64::MAX,
        ..spec
    };
    assert_eq!(Buckets::new(&spec).unwrap().lines(), 2);
    let error = |spec: GridSpec| Buckets::new(&spec).err().unwrap().message().to_owned();
    assert_eq!(error(GridSpec { unit: b'q', ..spec }), "no grid of 1 'q'");
    let spec = GridSpec { clock: Clock::Zone("Nowhere"), ..spec };
    assert_eq!(error(spec), "no time zone Nowhere");
}

#[test]
fn a_grid_follows_the_clocks_of_its_zone() {
    register();
    for (name, start) in [
        ("test/zone", start_in_zone as fn(i64) -> i64),
        ("UTC", |line| line),
        ("+02:00", |line| line - 2 * HOUR),
    ] {
        // half an hour past two is no local time in spring and two instants in autumn
        for (unit, stride, width, time) in [
            (b'd', 1, DAY, 0),
            (b'd', 1, DAY, 5 * HOUR / 2),
            (b'd', 7, 7 * DAY, 5 * HOUR / 2),
            (b'w', 1, 7 * DAY, 5 * HOUR / 2),
            // several lines in the hour that spring skips
            (b'm', 20, HOUR / 3, 0),
        ] {
            let line = at((2024, 3, 24), time);
            let spec = GridSpec {
                is_nano: false,
                unit,
                stride,
                clock: Clock::Zone(name),
                origin: line,
                first: start(line),
                end: start(line) + if unit == b'm' { 9 * DAY } else { 400 * DAY },
            };
            assert_buckets(spec, (0..).map(|at| line + at * width), start);
        }
        for (unit, stride, months) in [(b'M', 1, 1), (b'M', 7, 7), (b'y', 1, 12)] {
            let line = |line: i64| {
                let month = 2023 * 12 + 9 + line * months;
                at(
                    (
                        month / 12,
                        month % 12 + 1,
                        31.min(month_length(month / 12, month % 12 + 1)),
                    ),
                    5 * HOUR / 2,
                )
            };
            let spec = GridSpec {
                is_nano: false,
                unit,
                stride,
                clock: Clock::Zone(name),
                origin: line(0),
                first: start(line(0)),
                end: start(line(0)) + 2_000 * DAY,
            };
            assert_buckets(spec, (0..).map(line), start);
        }
    }
}

#[test]
fn sorted_batch_span_fast_paths_and_dst_guards() {
    register();
    let tas = TestAllocatorState::new();
    // Helper: evaluate a program on a full batch and compare EVERY row against
    // evaluating each row individually in a 1-row batch (where `batch_span` never runs).
    let check_parity_i64 = |w: &Writer, ts: &[i64], ty: SqlType, label: &str| {
        let rows = ts.len();
        let col = fixed(ty, ts);
        let program = parse(w, &tas).unwrap_or_else(|e| panic!("{label}: {e}"));
        let shared_prog = shared(program, &tas);
        for isa in Isa::ALL {
            let Ok(tier) = Tier::new(*isa) else { continue };
            let mut batch_st = State::new(shared_prog.clone(), tier, tas.allocator()).unwrap();
            batch_st.open().unwrap();
            // SAFETY: `ts` outlives evaluation.
            unsafe { batch_st.evaluate(&[col], rows) }.unwrap();
            assert!(batch_st.errors().is_empty(), "{label}");
            let mut single_st = State::new(shared_prog.clone(), tier, tas.allocator()).unwrap();
            single_st.open().unwrap();
            let root_count = batch_st.outputs().len();
            let batch_vals: Vec<Vec<i64>> = (0..root_count)
                .map(|r| values::<i64>(&batch_st.outputs()[r], rows))
                .collect();
            for (row, &val) in ts.iter().enumerate() {
                let one = [val];
                let one_col = fixed(ty, &one);
                // SAFETY: `one` outlives evaluation.
                unsafe { single_st.evaluate(&[one_col], 1) }.unwrap();
                for (r, root_vals) in batch_vals.iter().enumerate() {
                    let expected = values::<i64>(&single_st.outputs()[r], 1)[0];
                    assert_eq!(
                        root_vals[row], expected,
                        "{label}: root {r}, row {row}, ts={val}"
                    );
                }
            }
        }
    };

    // 1. DATE_TRUNC / TIMESTAMP_FLOOR / TIMESTAMP_FLOOR_FROM / TO_TIMEZONE / TO_UTC /
    //    TIMESTAMP_FLOOR_OFFSET / TIMESTAMP_FLOOR_OFFSET_UTC across micros & nanos.
    for (ty, scale) in [(MICRO, 1i64), (NANO, 1_000i64)] {
        let mut w = Writer::default();
        let add_trunc = |w: &mut Writer, op: &str, unit: &str| {
            let u = text(w, unit);
            let c = w.column(0, ty);
            let r = w.call(op, ty, &[u, c]);
            w.root(r);
        };
        add_trunc(&mut w, "DATE_TRUNC", "hour");
        add_trunc(&mut w, "DATE_TRUNC", "day");
        add_trunc(&mut w, "DATE_TRUNC", "month");
        add_trunc(&mut w, "DATE_TRUNC", "quarter");
        add_trunc(&mut w, "DATE_TRUNC", "year");
        add_trunc(&mut w, "TIMESTAMP_FLOOR", "15m");
        add_trunc(&mut w, "TIMESTAMP_FLOOR", "1h");
        add_trunc(&mut w, "TIMESTAMP_FLOOR", "1d");
        add_trunc(&mut w, "TIMESTAMP_CEIL", "h");
        // TIMESTAMP_FLOOR_FROM with origin clamping
        {
            let u = text(&mut w, "1h");
            let c = w.column(0, ty);
            let origin_val = at((2024, 6, 15), 10 * HOUR) * scale;
            let orig = w.constant(ty, &origin_val.to_le_bytes());
            let r = w.call("TIMESTAMP_FLOOR_FROM", ty, &[u, c, orig]);
            w.root(r);
        }
        // TO_TIMEZONE & TO_UTC on DST zone "test/zone"
        for op in ["TO_TIMEZONE", "TO_UTC"] {
            let c = w.column(0, ty);
            let z = text(&mut w, "test/zone");
            let imms = [ty.code() as i64, SqlType::STRING.code() as i64, 0, 7];
            let r = w.instr(op, 0, ty, &[c, z], &imms);
            w.root(r);
        }
        // TIMESTAMP_FLOOR_OFFSET & TIMESTAMP_FLOOR_OFFSET_UTC (both sub-day 3h and day 1d)
        for (op, unit) in [
            ("TIMESTAMP_FLOOR_OFFSET", "3h"),
            ("TIMESTAMP_FLOOR_OFFSET_UTC", "3h"),
            ("TIMESTAMP_FLOOR_OFFSET", "1d"),
            ("TIMESTAMP_FLOOR_OFFSET_UTC", "1d"),
        ] {
            let u = text(&mut w, unit);
            let c = w.column(0, ty);
            let orig = w.constant(ty, &LONG_NULL.to_le_bytes());
            let off = w.null(SqlType::STRING);
            let z = text(&mut w, "test/zone");
            let imms = [
                SqlType::STRING.code() as i64,
                ty.code() as i64,
                ty.code() as i64,
                SqlType::STRING.code() as i64,
                SqlType::STRING.code() as i64,
                0,
                1,
                2,
            ];
            let r = w.instr(op, 0, ty, &[u, c, orig, off, z], &imms);
            w.root(r);
        }

        let base_summer = at((2024, 6, 15), 10 * HOUR + 10 * 60 * SECOND);
        let sorted_one_hour: Vec<i64> = (0..67)
            .map(|i| (base_summer + i * 20 * SECOND) * scale)
            .collect();
        let mut with_hidden_null = sorted_one_hour.clone();
        with_hidden_null[33] = LONG_NULL;
        let pre_1970: Vec<i64> = (0..35)
            .map(|i| (at((1969, 6, 15), 10 * HOUR + 5 * 60 * SECOND) + i * 30 * SECOND) * scale)
            .collect();
        // Crossing DST spring-forward gap and fall-back overlap
        let across_spring: Vec<i64> = (0..40)
            .map(|i| (SPRING - HOUR + i * 6 * 60 * SECOND) * scale)
            .collect();
        let across_autumn: Vec<i64> = (0..40)
            .map(|i| (AUTUMN - HOUR + i * 6 * 60 * SECOND) * scale)
            .collect();
        // Single-bucket batch right after SPRING where 3h floor lands inside the skipped 02:00..03:00 gap
        let after_spring_gap: Vec<i64> = (0..25)
            .map(|i| (SPRING + 10 * 60 * SECOND + i * 30 * SECOND) * scale)
            .collect();
        // Unsorted endpoints in same hour, middle row in a different day
        let mut same_ends_diff_mid = sorted_one_hour.clone();
        same_ends_diff_mid[19] = (base_summer + 5 * DAY) * scale;

        for (name, data) in [
            ("sorted_one_hour", sorted_one_hour.as_slice()),
            ("with_hidden_null", with_hidden_null.as_slice()),
            ("pre_1970", pre_1970.as_slice()),
            ("across_spring", across_spring.as_slice()),
            ("across_autumn", across_autumn.as_slice()),
            ("after_spring_gap", after_spring_gap.as_slice()),
            ("same_ends_diff_mid", same_ends_diff_mid.as_slice()),
        ] {
            check_parity_i64(&w, data, ty, name);
        }
    }

    // 2. Parts: cyclic-part trap (`2024-01-01 05:00`, `12:00`, `18:00`, `2024-01-02 05:00`),
    //    sorted same-hour/day/month/year, hidden NULL, pre-1970, and Sel::Rows selection.
    let mut wp = Writer::default();
    for op in [
        "YEAR",
        "MONTH",
        "DAY",
        "HOUR",
        "MINUTE",
        "SECOND",
        "DAY_OF_WEEK",
        "DAY_OF_WEEK_SUNDAY_FIRST",
        "DAYS_IN_MONTH",
        "WEEK_OF_YEAR",
    ] {
        let c = wp.column(0, MICRO);
        let r = wp.call(op, SqlType::INT, &[c]);
        wp.root(r);
    }
    for part in [
        "quarter",
        "decade",
        "century",
        "millennium",
        "isoyear",
        "doy",
        "dow",
    ] {
        let p = text(&mut wp, part);
        let c = wp.column(0, MICRO);
        let r = wp.call("EXTRACT", SqlType::INT, &[p, c]);
        wp.root(r);
    }
    let cyclic_trap = vec![
        at((2024, 1, 1), 5 * HOUR),
        at((2024, 1, 1), 12 * HOUR),
        at((2024, 1, 1), 18 * HOUR),
        at((2024, 1, 1), 23 * HOUR),
        at((2024, 1, 2), 5 * HOUR),
    ];
    let sorted_same_min: Vec<i64> = (0..50)
        .map(|i| at((2024, 2, 29), 14 * HOUR + 30 * 60 * SECOND) + i * 500_000)
        .collect();
    let mut hidden_null_parts = sorted_same_min.clone();
    hidden_null_parts[27] = LONG_NULL;
    let pre_1970_parts: Vec<i64> = (0..32)
        .map(|i| at((1968, 2, 29), 8 * HOUR) + i * 10 * SECOND)
        .collect();

    let prog_parts = shared(parse(&wp, &tas).unwrap(), &tas);
    for (label, ts) in [
        ("cyclic_trap", cyclic_trap.as_slice()),
        ("sorted_same_min", sorted_same_min.as_slice()),
        ("hidden_null_parts", hidden_null_parts.as_slice()),
        ("pre_1970_parts", pre_1970_parts.as_slice()),
    ] {
        let rows = ts.len();
        let mut batch_st = State::new(prog_parts.clone(), Tier::detect(), tas.allocator()).unwrap();
        let mut single_st =
            State::new(prog_parts.clone(), Tier::detect(), tas.allocator()).unwrap();
        batch_st.open().unwrap();
        single_st.open().unwrap();
        // SAFETY: `ts` outlives evaluation.
        unsafe { batch_st.evaluate(&[fixed(MICRO, ts)], rows) }.unwrap();
        for root in 0..batch_st.outputs().len() {
            let actual = values::<i32>(&batch_st.outputs()[root], rows);
            for (row, &v) in ts.iter().enumerate() {
                let one = [v];
                // SAFETY: `one` outlives evaluation.
                unsafe { single_st.evaluate(&[fixed(MICRO, &one)], 1) }.unwrap();
                let exp = values::<i32>(&single_st.outputs()[root], 1)[0];
                assert_eq!(actual[row], exp, "{label}: root {root}, row {row}");
            }
        }
    }

    // 3. Sel::Rows: selected rows all in one hour while unselected rows contain NULL / other days.
    let mut ws = Writer::default();
    let flag = ws.column(0, SqlType::BOOLEAN);
    let u = text(&mut ws, "hour");
    let ts_col = ws.column(1, MICRO);
    let trunc = ws.call("DATE_TRUNC", MICRO, &[u, ts_col]);
    let zero = ws.constant(MICRO, &0i64.to_le_bytes());
    let guarded = ws.call("CASE", MICRO, &[flag, trunc, zero]);
    ws.root(guarded);
    let base = at((2024, 8, 1), 9 * HOUR);
    let n = 40;
    let flags: Vec<u8> = (0..n).map(|i| u8::from(i % 2 == 0)).collect();
    let ts_mixed: Vec<i64> = (0..n)
        .map(|i| {
            if i % 2 == 0 {
                base + (i as i64) * SECOND
            } else if i % 4 == 1 {
                LONG_NULL
            } else {
                base + 10 * DAY
            }
        })
        .collect();
    let expected: Vec<i64> = (0..n).map(|i| if i % 2 == 0 { base } else { 0 }).collect();
    assert_values(
        &ws,
        &[fixed(SqlType::BOOLEAN, &flags), fixed(MICRO, &ts_mixed)],
        &[expected],
    );
}

/// Covers Review Round-1 Test Gaps #17-#21 for once-per-batch time fast paths:
/// - #17: Extreme instant bounds (`i64::MIN + 1`, `i64::MAX`) in Micros & Nanos through `batch_span`
/// - #18: All-NULL batch (>= 4 rows), single NULL at index 1 and len-2, batch sizes 0,1,3,4,7,8,15,16,17
/// - #19: Calendar boundaries: Feb 29 (1900 non-leap, 2000 leap, 2024 leap), ISO week/isoyear across Dec 31 -> Jan 1
/// - #20: `TIMESTAMP_FLOOR_OFFSET` with custom stride + offset + origin straddling DST spring/fall (incl. origin in gap)
/// - #21: `Sel::Rows`: empty, < 4 rows, and on `Convert::run`, `FloorOffset::run`, and `Parts::run`
#[test]
fn review_round1_time_batch_span_edge_cases() {
    register();
    let tas = TestAllocatorState::new();

    // Helper comparing batch output against per-row 1-element evaluation across all ISAs.
    let assert_batch_matches_single_i64 = |w: &Writer, ts: &[i64], ty: SqlType, label: &str| {
        let rows = ts.len();
        let prog = shared(
            parse(w, &tas).unwrap_or_else(|e| panic!("{label}: {e}")),
            &tas,
        );
        for isa in Isa::ALL {
            let Ok(tier) = Tier::new(*isa) else { continue };
            let mut batch_st = State::new(prog.clone(), tier, tas.allocator()).unwrap();
            let mut single_st = State::new(prog.clone(), tier, tas.allocator()).unwrap();
            batch_st.open().unwrap();
            single_st.open().unwrap();
            // SAFETY: `ts` outlives evaluation.
            unsafe { batch_st.evaluate(&[fixed(ty, ts)], rows) }.unwrap();
            assert!(
                batch_st.errors().is_empty(),
                "{label} errors: {:?}",
                batch_st.errors()
            );
            let root_count = batch_st.outputs().len();
            let batch_vals: Vec<Vec<i64>> = (0..root_count)
                .map(|r| values::<i64>(&batch_st.outputs()[r], rows))
                .collect();
            for (row, &val) in ts.iter().enumerate() {
                let one = [val];
                // SAFETY: `one` outlives evaluation.
                unsafe { single_st.evaluate(&[fixed(ty, &one)], 1) }.unwrap();
                for (r, root_vals) in batch_vals.iter().enumerate() {
                    let expected = values::<i64>(&single_st.outputs()[r], 1)[0];
                    assert_eq!(
                        root_vals[row], expected,
                        "{label} root={r} row={row} val={val}"
                    );
                }
            }
        }
    };

    // Gap #17 & #18: Extreme bounds (`i64::MIN + 1`, `i64::MAX`), all-NULL batches, NULL at index 1
    // and len-2 with identical non-NULL endpoints, and batch sizes 0, 1, 3, 4, 7, 8, 15, 16, 17.
    for (ty, scale) in [(MICRO, 1i64), (NANO, 1_000i64)] {
        let mut w = Writer::default();
        for (op, unit) in [
            ("DATE_TRUNC", "hour"),
            ("DATE_TRUNC", "day"),
            ("DATE_TRUNC", "year"),
            ("TIMESTAMP_FLOOR", "1h"),
            ("TIMESTAMP_FLOOR", "1d"),
            ("TIMESTAMP_CEIL", "h"),
        ] {
            let u = text(&mut w, unit);
            let c = w.column(0, ty);
            let r = w.call(op, ty, &[u, c]);
            w.root(r);
        }
        for op in ["TO_TIMEZONE", "TO_UTC"] {
            let c = w.column(0, ty);
            let z = text(&mut w, "test/zone");
            let imms = [ty.code() as i64, SqlType::STRING.code() as i64, 0, 7];
            let r = w.instr(op, 0, ty, &[c, z], &imms);
            w.root(r);
        }
        {
            let u = text(&mut w, "3h");
            let c = w.column(0, ty);
            let orig = w.constant(ty, &LONG_NULL.to_le_bytes());
            let off = w.null(SqlType::STRING);
            let z = text(&mut w, "test/zone");
            let imms = [
                SqlType::STRING.code() as i64,
                ty.code() as i64,
                ty.code() as i64,
                SqlType::STRING.code() as i64,
                SqlType::STRING.code() as i64,
                0,
                1,
                2,
            ];
            let r = w.instr(
                "TIMESTAMP_FLOOR_OFFSET",
                0,
                ty,
                &[u, c, orig, off, z],
                &imms,
            );
            w.root(r);
        }

        let extreme_min = vec![
            i64::MIN + 1,
            i64::MIN + 2,
            i64::MIN + 3,
            i64::MIN + 4,
            i64::MIN + 100,
        ];
        let extreme_max = vec![
            i64::MAX - 100,
            i64::MAX - 4,
            i64::MAX - 3,
            i64::MAX - 2,
            i64::MAX,
        ];
        let extreme_both = vec![i64::MIN + 1, 0, i64::MAX, i64::MIN + 1, i64::MAX];
        let all_null = vec![LONG_NULL; 16];
        let base = at((2024, 6, 15), 10 * HOUR + 5 * 60 * SECOND) * scale;
        let mut null_at_1 = vec![base; 16];
        null_at_1[1] = LONG_NULL;
        let mut null_at_len_minus_2 = vec![base; 16];
        null_at_len_minus_2[14] = LONG_NULL;

        for (name, data) in [
            ("extreme_min", extreme_min.as_slice()),
            ("extreme_max", extreme_max.as_slice()),
            ("extreme_both", extreme_both.as_slice()),
            ("all_null", all_null.as_slice()),
            ("null_at_1", null_at_1.as_slice()),
            ("null_at_len_minus_2", null_at_len_minus_2.as_slice()),
        ] {
            assert_batch_matches_single_i64(&w, data, ty, name);
        }

        for sz in [0usize, 1, 3, 4, 7, 8, 15, 16, 17] {
            let uniform: Vec<i64> = (0..sz)
                .map(|i| base + (i as i64) * SECOND * scale)
                .collect();
            assert_batch_matches_single_i64(&w, &uniform, ty, &format!("size_{sz}"));
        }

        // Also EXTRACT on extreme bounds (both Micros and Nanos)
        let mut we = Writer::default();
        for part in [
            "year", "month", "day", "hour", "week", "isoyear", "doy", "epoch",
        ] {
            let p = text(&mut we, part);
            let c = we.column(0, ty);
            let out_ty = if part == "epoch" {
                SqlType::LONG
            } else {
                SqlType::INT
            };
            let r = we.call("EXTRACT", out_ty, &[p, c]);
            we.root(r);
        }
        let prog_e = shared(parse(&we, &tas).unwrap(), &tas);
        let mut bs = State::new(prog_e.clone(), Tier::detect(), tas.allocator()).unwrap();
        let mut ss = State::new(prog_e, Tier::detect(), tas.allocator()).unwrap();
        bs.open().unwrap();
        ss.open().unwrap();
        for data in [
            &extreme_min,
            &extreme_max,
            &extreme_both,
            &all_null,
            &null_at_1,
        ] {
            // SAFETY: `data` outlives evaluation.
            unsafe { bs.evaluate(&[fixed(ty, data)], data.len()) }.unwrap();
            for root in 0..bs.outputs().len() {
                if root == 7 {
                    let got = values::<i64>(&bs.outputs()[root], data.len());
                    for (row, &v) in data.iter().enumerate() {
                        let one = [v];
                        unsafe { ss.evaluate(&[fixed(ty, &one)], 1) }.unwrap();
                        assert_eq!(got[row], values::<i64>(&ss.outputs()[root], 1)[0]);
                    }
                } else {
                    let got = values::<i32>(&bs.outputs()[root], data.len());
                    for (row, &v) in data.iter().enumerate() {
                        let one = [v];
                        unsafe { ss.evaluate(&[fixed(ty, &one)], 1) }.unwrap();
                        assert_eq!(got[row], values::<i32>(&ss.outputs()[root], 1)[0]);
                    }
                }
            }
        }
    }

    // Gap #19: Calendar boundaries: Feb 29 (1900 non-leap, 2000 leap, 2024 leap) + ISO week/isoyear
    // crossing Dec 31 -> Jan 1 (post-1970, pre-1970, and 1969-12-31 -> 1970-01-01).
    {
        let mut wc = Writer::default();
        for op in ["YEAR", "MONTH", "DAY", "DAYS_IN_MONTH", "WEEK_OF_YEAR"] {
            let c = wc.column(0, MICRO);
            let r = wc.call(op, SqlType::INT, &[c]);
            wc.root(r);
        }
        for part in ["isoyear", "doy", "dow"] {
            let p = text(&mut wc, part);
            let c = wc.column(0, MICRO);
            let r = wc.call("EXTRACT", SqlType::INT, &[p, c]);
            wc.root(r);
        }
        for op in ["IS_LEAP_YEAR", "IS_END_OF_MONTH"] {
            let c = wc.column(0, MICRO);
            let r = wc.call(op, SqlType::BOOLEAN, &[c]);
            wc.root(r);
        }
        let prog_c = shared(parse(&wc, &tas).unwrap(), &tas);
        let mut bs = State::new(prog_c.clone(), Tier::detect(), tas.allocator()).unwrap();
        let mut ss = State::new(prog_c, Tier::detect(), tas.allocator()).unwrap();
        bs.open().unwrap();
        ss.open().unwrap();

        let batches: Vec<(&str, Vec<i64>)> = vec![
            (
                "feb_1900_non_leap",
                vec![
                    at((1900, 2, 27), 12 * HOUR),
                    at((1900, 2, 28), 0),
                    at((1900, 2, 28), 23 * HOUR),
                    at((1900, 3, 1), 0),
                    at((1900, 3, 1), 12 * HOUR),
                ],
            ),
            (
                "feb_2000_leap",
                vec![
                    at((2000, 2, 28), 23 * HOUR),
                    at((2000, 2, 29), 0),
                    at((2000, 2, 29), 12 * HOUR),
                    at((2000, 2, 29), 23 * HOUR),
                    at((2000, 3, 1), 0),
                ],
            ),
            (
                "feb_2024_leap_single_day",
                (0..16).map(|i| at((2024, 2, 29), i * HOUR)).collect(),
            ),
            (
                "iso_2024_2025",
                vec![
                    at((2024, 12, 29), 12 * HOUR),
                    at((2024, 12, 30), 12 * HOUR),
                    at((2024, 12, 31), 23 * HOUR),
                    at((2025, 1, 1), 0),
                    at((2025, 1, 2), 12 * HOUR),
                ],
            ),
            (
                "iso_1968_1969",
                vec![
                    at((1968, 12, 29), 12 * HOUR),
                    at((1968, 12, 30), 12 * HOUR),
                    at((1968, 12, 31), 23 * HOUR),
                    at((1969, 1, 1), 0),
                    at((1969, 1, 2), 12 * HOUR),
                ],
            ),
            (
                "iso_1969_1970_epoch",
                vec![
                    at((1969, 12, 29), 0),
                    at((1969, 12, 30), 12 * HOUR),
                    at((1969, 12, 31), 23 * HOUR + 59 * 60 * SECOND),
                    at((1970, 1, 1), 0),
                    at((1970, 1, 1), 12 * HOUR),
                    at((1970, 1, 2), 0),
                ],
            ),
        ];
        for (label, ts) in batches {
            unsafe { bs.evaluate(&[fixed(MICRO, &ts)], ts.len()) }.unwrap();
            for root in 0..bs.outputs().len() {
                if root < 8 {
                    let got = values::<i32>(&bs.outputs()[root], ts.len());
                    for (row, &v) in ts.iter().enumerate() {
                        let one = [v];
                        unsafe { ss.evaluate(&[fixed(MICRO, &one)], 1) }.unwrap();
                        assert_eq!(
                            got[row],
                            values::<i32>(&ss.outputs()[root], 1)[0],
                            "{label} root={root} row={row}"
                        );
                    }
                } else {
                    let got = values::<u8>(&bs.outputs()[root], ts.len());
                    for (row, &v) in ts.iter().enumerate() {
                        let one = [v];
                        unsafe { ss.evaluate(&[fixed(MICRO, &one)], 1) }.unwrap();
                        assert_eq!(
                            got[row],
                            values::<u8>(&ss.outputs()[root], 1)[0],
                            "{label} root={root} row={row}"
                        );
                    }
                }
            }
        }
    }

    // Gap #20: TIMESTAMP_FLOOR_OFFSET / TIMESTAMP_FLOOR_OFFSET_UTC with custom stride + non-null
    // offset + custom origin (including origin inside DST spring-forward gap & HighWater keep==0).
    {
        let mut w = Writer::default();
        let origins = [
            at((2024, 1, 1), 0),
            SPRING + 30 * 60 * SECOND, // origin inside DST spring-forward gap!
            AUTUMN + 30 * 60 * SECOND, // origin inside DST fall-back ambiguous hour!
        ];
        for op in ["TIMESTAMP_FLOOR_OFFSET", "TIMESTAMP_FLOOR_OFFSET_UTC"] {
            for (unit, offset_str) in [("3h", "00:30"), ("2h", "01:15"), ("1d", "02:30")] {
                for &origin_val in &origins {
                    let u = text(&mut w, unit);
                    let c = w.column(0, MICRO);
                    let orig = w.constant(MICRO, &origin_val.to_le_bytes());
                    let off = text(&mut w, offset_str);
                    let z = text(&mut w, "test/zone");
                    let imms = [
                        SqlType::STRING.code() as i64,
                        MICRO.code() as i64,
                        MICRO.code() as i64,
                        SqlType::STRING.code() as i64,
                        SqlType::STRING.code() as i64,
                        0,
                        1,
                        2,
                    ];
                    let r = w.instr(op, 0, MICRO, &[u, c, orig, off, z], &imms);
                    w.root(r);
                }
            }
        }
        // Straddle spring-forward gap, fall-back ambiguous hour, and stay inside the hour right after gap
        let spring_straddle: Vec<i64> = (0..32)
            .map(|i| SPRING - 2 * HOUR + i * 10 * 60 * SECOND)
            .collect();
        let autumn_straddle: Vec<i64> = (0..32)
            .map(|i| AUTUMN - 2 * HOUR + i * 10 * 60 * SECOND)
            .collect();
        let right_after_spring: Vec<i64> = (0..16)
            .map(|i| SPRING + 5 * 60 * SECOND + i * 60 * SECOND)
            .collect();
        let inside_autumn_ambig: Vec<i64> = (0..16)
            .map(|i| AUTUMN + 5 * 60 * SECOND + i * 60 * SECOND)
            .collect();
        for (name, data) in [
            ("spring_straddle", spring_straddle.as_slice()),
            ("autumn_straddle", autumn_straddle.as_slice()),
            ("right_after_spring", right_after_spring.as_slice()),
            ("inside_autumn_ambig", inside_autumn_ambig.as_slice()),
        ] {
            assert_batch_matches_single_i64(&w, data, MICRO, name);
        }
    }

    // Gap #21: Sel::Rows coverage: empty Sel::Rows, < 4 selected rows, and Sel::Rows on
    // Convert::run, FloorOffset::run, and Parts::run (Epoch, IsLeapYear, IsEndOfMonth, Micros, Nanos).
    {
        let mut ws = Writer::default();
        let fl_col = |w: &mut Writer| w.column(0, SqlType::BOOLEAN);
        // 0: TO_TIMEZONE (MICRO)
        {
            let fl = fl_col(&mut ws);
            let c = ws.column(1, MICRO);
            let z = text(&mut ws, "test/zone");
            let imms = [MICRO.code() as i64, SqlType::STRING.code() as i64, 0, 7];
            let conv = ws.instr("TO_TIMEZONE", 0, MICRO, &[c, z], &imms);
            let z0 = ws.constant(MICRO, &0i64.to_le_bytes());
            let r = ws.call("CASE", MICRO, &[fl, conv, z0]);
            ws.root(r);
        }
        // 1: TIMESTAMP_FLOOR_OFFSET (MICRO)
        {
            let fl = fl_col(&mut ws);
            let u = text(&mut ws, "3h");
            let c = ws.column(1, MICRO);
            let orig = ws.constant(MICRO, &LONG_NULL.to_le_bytes());
            let off = text(&mut ws, "00:30");
            let z = text(&mut ws, "test/zone");
            let imms = [
                SqlType::STRING.code() as i64,
                MICRO.code() as i64,
                MICRO.code() as i64,
                SqlType::STRING.code() as i64,
                SqlType::STRING.code() as i64,
                0,
                1,
                2,
            ];
            let fo = ws.instr(
                "TIMESTAMP_FLOOR_OFFSET",
                0,
                MICRO,
                &[u, c, orig, off, z],
                &imms,
            );
            let z0 = ws.constant(MICRO, &0i64.to_le_bytes());
            let r = ws.call("CASE", MICRO, &[fl, fo, z0]);
            ws.root(r);
        }
        // 2: EXTRACT('epoch', ts) (LONG)
        {
            let fl = fl_col(&mut ws);
            let p = text(&mut ws, "epoch");
            let c = ws.column(1, MICRO);
            let ep = ws.call("EXTRACT", SqlType::LONG, &[p, c]);
            let z0 = ws.constant(SqlType::LONG, &0i64.to_le_bytes());
            let r = ws.call("CASE", SqlType::LONG, &[fl, ep, z0]);
            ws.root(r);
        }
        // 3: IS_LEAP_YEAR (BOOLEAN)
        {
            let fl = fl_col(&mut ws);
            let c = ws.column(1, MICRO);
            let ly = ws.call("IS_LEAP_YEAR", SqlType::BOOLEAN, &[c]);
            let f0 = ws.constant(SqlType::BOOLEAN, &[0u8]);
            let r = ws.call("CASE", SqlType::BOOLEAN, &[fl, ly, f0]);
            ws.root(r);
        }
        // 4: IS_END_OF_MONTH (BOOLEAN)
        {
            let fl = fl_col(&mut ws);
            let c = ws.column(1, MICRO);
            let eom = ws.call("IS_END_OF_MONTH", SqlType::BOOLEAN, &[c]);
            let f0 = ws.constant(SqlType::BOOLEAN, &[0u8]);
            let r = ws.call("CASE", SqlType::BOOLEAN, &[fl, eom, f0]);
            ws.root(r);
        }
        // 5: MICROS (INT) on MICRO
        {
            let fl = fl_col(&mut ws);
            let c = ws.column(1, MICRO);
            let mi = ws.call("MICROS", SqlType::INT, &[c]);
            let z0 = ws.constant(SqlType::INT, &0i32.to_le_bytes());
            let r = ws.call("CASE", SqlType::INT, &[fl, mi, z0]);
            ws.root(r);
        }
        // 6: NANOS (INT) on NANO
        {
            let fl = fl_col(&mut ws);
            let c = ws.column(2, NANO);
            let na = ws.call("NANOS", SqlType::INT, &[c]);
            let z0 = ws.constant(SqlType::INT, &0i32.to_le_bytes());
            let r = ws.call("CASE", SqlType::INT, &[fl, na, z0]);
            ws.root(r);
        }

        let n = 20usize;
        let base_us = at((2024, 2, 29), 10 * HOUR) + 123_456;
        let base_ns = base_us * 1_000 + 789;
        let ts_us: Vec<i64> = (0..n)
            .map(|i| if i % 2 == 0 { base_us } else { LONG_NULL })
            .collect();
        let ts_ns: Vec<i64> = (0..n)
            .map(|i| if i % 2 == 0 { base_ns } else { LONG_NULL })
            .collect();

        // Test 3 selection shapes: empty Sel::Rows (0 selected), < 4 selected (2 rows), and >= 4 selected (10 rows)!
        let flag_cases: Vec<(&str, Vec<u8>)> = vec![
            ("empty_sel", vec![0u8; n]),
            (
                "two_rows_sel",
                (0..n).map(|i| u8::from(i == 0 || i == 4)).collect(),
            ),
            (
                "ten_rows_sel",
                (0..n).map(|i| u8::from(i % 2 == 0)).collect(),
            ),
        ];
        let prog_s = shared(parse(&ws, &tas).unwrap(), &tas);
        let mut bs = State::new(prog_s.clone(), Tier::detect(), tas.allocator()).unwrap();
        let mut ss = State::new(prog_s, Tier::detect(), tas.allocator()).unwrap();
        bs.open().unwrap();
        ss.open().unwrap();
        for (label, fl) in flag_cases {
            let cols = [
                fixed(SqlType::BOOLEAN, &fl),
                fixed(MICRO, &ts_us),
                fixed(NANO, &ts_ns),
            ];
            // SAFETY: columns outlive evaluation.
            unsafe { bs.evaluate(&cols, n) }.unwrap();
            for row in 0..n {
                let one_fl = [fl[row]];
                let one_us = [ts_us[row]];
                let one_ns = [ts_ns[row]];
                let one_cols = [
                    fixed(SqlType::BOOLEAN, &one_fl),
                    fixed(MICRO, &one_us),
                    fixed(NANO, &one_ns),
                ];
                unsafe { ss.evaluate(&one_cols, 1) }.unwrap();
                for root in 0..3 {
                    assert_eq!(
                        values::<i64>(&bs.outputs()[root], n)[row],
                        values::<i64>(&ss.outputs()[root], 1)[0],
                        "Gap #21 {label} root={root} row={row}"
                    );
                }
                for root in 3..5 {
                    assert_eq!(
                        values::<u8>(&bs.outputs()[root], n)[row],
                        values::<u8>(&ss.outputs()[root], 1)[0],
                        "Gap #21 {label} root={root} row={row}"
                    );
                }
                for root in 5..7 {
                    assert_eq!(
                        values::<i32>(&bs.outputs()[root], n)[row],
                        values::<i32>(&ss.outputs()[root], 1)[0],
                        "Gap #21 {label} root={root} row={row}"
                    );
                }
            }
        }
    }
}

/// Regression tests for `Buckets` fixed-offset overflow near `i64::MAX`, timestamps before
/// `first` (`line`/`before`/`after`), `WriteStarts` wraparound protection, and clean termination
/// of `neighbor()` (`after`/`before`) at `Nanos` 2262/1677, `Micros` 294247/-290307, `LONG_NULL`,
/// and DST spring-forward gaps.
#[test]
fn buckets_handle_boundary_offsets_pre_first_and_limits() {
    register();

    // 1. `Clock::Ahead(±HOUR)` near `i64::MAX` for both Fixed and Months, Micros & Nanos:
    //    must not overflow into 213M bogus buckets or wrap `WriteStarts` to negative instants.
    for (is_nano, scale) in [(false, 1i64), (true, 1_000)] {
        let hour = HOUR * scale;
        let day = DAY * scale;
        for offset in [hour, -hour] {
            for (unit, width) in [(b'd', day), (b'h', hour)] {
                let first = i64::MAX - hour / 2;
                let spec = GridSpec {
                    is_nano,
                    unit,
                    stride: 1,
                    clock: Clock::Ahead(offset),
                    origin: 0,
                    first,
                    end: i64::MAX,
                };
                let grid = Buckets::new(&spec).unwrap();
                assert_eq!(grid.lines(), 1, "{spec:?}");
                let mut starts = [0i64; 3];
                grid.starts(0, &mut starts);
                assert_eq!(starts, [first, LONG_NULL, LONG_NULL], "{spec:?}");
                assert_eq!(grid.after(first), LONG_NULL, "{spec:?}");
                assert_eq!(grid.before(first), first - width, "{spec:?}");
                assert_eq!(grid.line(first), 0, "{spec:?}");
                assert_eq!(grid.line(i64::MAX), 0, "{spec:?}");
                assert_eq!(grid.line(LONG_NULL), 0, "{spec:?}");

                let mut floors = [first, i64::MAX, first - 1, LONG_NULL];
                grid.floor(Tier::detect(), &mut floors);
                assert_eq!(floors, [first, first, first, LONG_NULL], "{spec:?}");
            }

            // Month grid near `i64::MAX` with `Clock::Ahead(±HOUR)`.
            let first = i64::MAX - hour / 2;
            let spec = GridSpec {
                is_nano,
                unit: b'M',
                stride: 1,
                clock: Clock::Ahead(offset),
                origin: LONG_NULL,
                first,
                end: i64::MAX,
            };
            let grid = Buckets::new(&spec).unwrap();
            assert_eq!(grid.lines(), 1, "{spec:?}");
            let mut starts = [0i64; 2];
            grid.starts(0, &mut starts);
            assert_ne!(starts[0], LONG_NULL, "{spec:?}");
            assert_eq!(starts[1], LONG_NULL, "{spec:?}");
            assert_eq!(grid.after(starts[0]), LONG_NULL, "{spec:?}");
        }
    }

    // 2. `line`, `before`, and `after` for timestamps before `first` (no `abs_diff` mirroring).
    let first = at((2024, 4, 1), 0);
    for offset in [0, HOUR, -HOUR] {
        let fixed_spec = GridSpec {
            is_nano: false,
            unit: b'd',
            stride: 1,
            clock: Clock::Ahead(offset),
            origin: LONG_NULL,
            first,
            end: first + 10 * DAY,
        };
        let grid = Buckets::new(&fixed_spec).unwrap();
        assert_eq!(grid.line(first - 1), 0);
        assert_eq!(grid.line(first - 10 * DAY), 0);
        assert_eq!(grid.line(LONG_NULL + 1), 0);
        assert_eq!(grid.line(LONG_NULL), 0);
        assert_eq!(grid.before(first - DAY), first - 2 * DAY);
        assert_eq!(grid.after(first - 2 * DAY), first - DAY);
        assert_eq!(grid.after(first - DAY), first);
    }

    let month_spec = GridSpec {
        is_nano: false,
        unit: b'M',
        stride: 3,
        clock: Clock::Ahead(0),
        origin: LONG_NULL,
        first,
        end: at((2025, 1, 1), 0),
    };
    let grid = Buckets::new(&month_spec).unwrap();
    let q4_2023 = at((2023, 10, 1), 0);
    let q1_2024 = at((2024, 1, 1), 0);
    assert_eq!(grid.line(q1_2024), 0);
    assert_eq!(grid.line(q4_2023), 0);
    assert_eq!(grid.line(LONG_NULL), 0);
    assert_eq!(grid.before(q1_2024), q4_2023);
    assert_eq!(grid.after(q4_2023), q1_2024);
    assert_eq!(grid.after(q1_2024), first);

    // 3. `after` and `before` at `Nanos` 2262/1677, `Micros` 294247/-290307, and `LONG_NULL`
    //    must terminate cleanly without spinning infinitely.
    for is_nano in [false, true] {
        let scale = if is_nano { 1_000 } else { 1 };
        let clocks = [
            Clock::Ahead(0),
            Clock::Ahead(HOUR * scale),
            Clock::Ahead(-HOUR * scale),
            Clock::Zone("test/zone"),
        ];
        for clock in clocks {
            for unit in *b"Mdn" {
                let spec = GridSpec {
                    is_nano,
                    unit,
                    stride: 1,
                    clock,
                    origin: LONG_NULL,
                    first: 0,
                    end: 10 * DAY * scale,
                };
                let grid = Buckets::new(&spec).unwrap();
                assert_eq!(grid.after(LONG_NULL), LONG_NULL, "{spec:?}");
                assert_eq!(grid.before(LONG_NULL), LONG_NULL, "{spec:?}");
                assert_eq!(grid.after(i64::MAX), LONG_NULL, "{spec:?}");
                assert_eq!(grid.before(LONG_NULL + 1), LONG_NULL, "{spec:?}");

                // Last representable month in Nanos (2262-04) / Micros (294247-01), and first
                // representable month in Nanos (1677-10) / Micros (-290307-01).
                let mut upper = [i64::MAX - DAY * scale];
                grid.floor(Tier::detect(), &mut upper);
                let _ = grid.after(upper[0]);
                let mut lower = [LONG_NULL + 1 + 32 * DAY * scale];
                grid.floor(Tier::detect(), &mut lower);
                let _ = grid.before(lower[0]);
                if unit == b'M' {
                    assert_eq!(
                        grid.after(i64::MAX - 2 * DAY * scale),
                        LONG_NULL,
                        "{spec:?}"
                    );
                    assert_eq!(
                        grid.before(LONG_NULL + 1 + 15 * DAY * scale),
                        LONG_NULL,
                        "{spec:?}"
                    );
                }
            }
        }
    }

    // 4. `before` across a DST spring-forward gap with tiny strides (1s micros, 1n nanos)
    //    jumps straight past the gap in O(1) rather than iterating through every skipped line.
    let gap_end_us = start_in_zone(at((2024, 3, 31), 3 * HOUR));
    let sec_grid = Buckets::new(&GridSpec {
        is_nano: false,
        unit: b's',
        stride: 1,
        clock: Clock::Zone("test/zone"),
        origin: LONG_NULL,
        first: gap_end_us - DAY,
        end: gap_end_us + DAY,
    })
    .unwrap();
    assert_eq!(sec_grid.before(gap_end_us), gap_end_us - SECOND);

    let gap_end_ns = gap_end_us * 1_000;
    let nano_grid = Buckets::new(&GridSpec {
        is_nano: true,
        unit: b'n',
        stride: 1,
        clock: Clock::Zone("test/zone"),
        origin: LONG_NULL,
        first: gap_end_ns - DAY * 1_000,
        end: gap_end_ns + DAY * 1_000,
    })
    .unwrap();
    assert_eq!(nano_grid.before(gap_end_ns), gap_end_ns - 1);

    // 5. `first == LONG_NULL` boundaries with `Clock::Ahead`:
    //    - `[LONG_NULL, LONG_NULL + 1)` contains no valid timestamp (`end - 1 == LONG_NULL`), so
    //      `lines()` must be 0.
    //    - `[LONG_NULL, i64::MAX)` with `Clock::Ahead(2 * HOUR)` for `1h` and `1u` must clamp
    //      local time via `shift_within_range` so `lines()` never wraps and the last line has a
    //      valid non-NULL start.
    let empty_null_range = Buckets::new(&GridSpec {
        is_nano: false,
        unit: b's',
        stride: 1,
        clock: Clock::Ahead(HOUR),
        origin: LONG_NULL,
        first: LONG_NULL,
        end: LONG_NULL + 1,
    })
    .unwrap();
    assert_eq!(empty_null_range.lines(), 0);

    let full_hour = Buckets::new(&GridSpec {
        is_nano: false,
        unit: b'h',
        stride: 1,
        clock: Clock::Ahead(2 * HOUR),
        origin: LONG_NULL,
        first: LONG_NULL,
        end: i64::MAX,
    })
    .unwrap();
    assert!(full_hour.lines() > 0);
    let mut last_hour = [0i64];
    full_hour.starts(full_hour.lines() - 1, &mut last_hour);
    assert_ne!(last_hour[0], LONG_NULL);
    assert_eq!(full_hour.line(i64::MAX), full_hour.lines() - 1);

    let full_micro = Buckets::new(&GridSpec {
        is_nano: false,
        unit: b'U',
        stride: 1,
        clock: Clock::Ahead(2 * HOUR),
        origin: LONG_NULL,
        first: LONG_NULL,
        end: i64::MAX,
    })
    .unwrap();
    assert_eq!(full_micro.lines(), u64::MAX);
    let mut last_micro = [0i64];
    full_micro.starts(full_micro.lines() - 1, &mut last_micro);
    assert_eq!(last_micro[0], i64::MAX - 2 * HOUR);
    assert_eq!(full_micro.line(i64::MAX), full_micro.lines() - 1);
}

#[test]
fn date_between_shared_endpoints_matches_wrapping_micros_without_conversion() {
    use SqlType as T;

    const INTERVAL: SqlType = SqlType::of(39 | 1 << 17);
    const MAX_MICROS_DATE: i64 = i64::MAX / 1_000;
    // Compute modular inverse of 125 mod 2^64 so `wrap_to_8.wrapping_mul(1_000) == 8`.
    let mut inv125: u64 = 1;
    for _ in 0..6 {
        inv125 = inv125.wrapping_mul(2u64.wrapping_sub(125u64.wrapping_mul(inv125)));
    }
    let wrap_to_8 = inv125 as i64;
    assert_eq!(wrap_to_8.wrapping_mul(1_000), 8);

    // 1. Verify resolve inserts no DATE -> TIMESTAMP_MICRO conversion instruction when both
    //    endpoints are shared (constant, bind, or INTERVAL).
    let tas = TestAllocatorState::new();
    {
        let mut w = Writer::default();
        let d = w.column(0, T::DATE);
        let lo = w.constant(MICRO, &1_000i64.to_le_bytes());
        let hi = w.constant(MICRO, &5_000i64.to_le_bytes());
        let b = w.call("BETWEEN", T::BOOLEAN, &[d, lo, hi]);
        w.root(b);
        let program = parse(&w, &tas).unwrap();
        // 3 leaves + 1 BETWEEN = 4 instructions (no DATE->TIMESTAMP cast!).
        assert_eq!(program.instrs().len(), 4);
    }

    // 2. Comprehensive bound matrix covering sub-ms positive, sub-ms pre-1970 negative, exact ms,
    //    equal, reversed, empty sub-ms, NULL endpoints, and i64 extremes.
    let bound_pairs: [(i64, i64); 24] = [
        // Sub-ms positive bounds
        (1, 999),
        (1, 1_000),
        (0, 999),
        (999, 1_001),
        (1_000, 2_999),
        (1_001, 2_999),
        // Sub-ms negative (pre-1970) bounds -- tests div_euclid/rem_euclid inward rounding
        (-999, -1),
        (-1_000, -1),
        (-1_001, -999),
        (-2_999, -1_000),
        (-2_999, -1_001),
        (-500, 500),
        (-1_001, 1_001),
        // Exact ms bounds & equal bounds
        (0, 0),
        (-1_000, -1_000),
        (1_000, 5_000),
        (-5_000, -1_000),
        // Reversed bounds (BETWEEN accepts endpoints in either order)
        (5_000, 1_000),
        (-1, -1_000),
        (999, 1),
        // NULL endpoints
        (LONG_NULL, 1_000),
        (1_000, LONG_NULL),
        // Extreme bounds
        (i64::MIN + 1, i64::MAX),
        (i64::MAX - 500, i64::MAX),
    ];

    // Normal in-range dates (pure fast path: no NULLs, all within [-2^52, 2^52 - 1]).
    let safe_dates: [i64; 14] = [
        -1_000_000, -10, -3, -2, -1, 0, 1, 2, 3, 4, 5, 6, 10, 1_000_000,
    ];
    // Dates including NULL and extreme wrapping values matching Java's MicrosTimestampDriver.
    let extreme_dates: [i64; 24] = [
        LONG_NULL,
        i64::MIN + 1,
        LONG_NULL + 3, // wrapping_mul(1000) == 3000
        -MAX_MICROS_DATE - 1,
        -MAX_MICROS_DATE,
        -(1i64 << 52) - 1,
        -(1i64 << 52),
        -3,
        -2,
        -1,
        0,
        1,
        2,
        3,
        5,
        (1i64 << 52) - 1,
        1i64 << 52,
        MAX_MICROS_DATE,
        MAX_MICROS_DATE + 1,
        1i64 << 60, // wrapping_mul(1000) == LONG_NULL
        wrap_to_8,  // wrapping_mul(1000) == 8 (hits [1, 999]!)
        i64::MAX - 1,
        i64::MAX,
        -5,
    ];

    let oracle = |d: i64, a: i64, b: i64| -> u8 {
        if d == LONG_NULL || a == LONG_NULL || b == LONG_NULL {
            return 0;
        }
        let us = d.wrapping_mul(1_000);
        let lo = a.min(b);
        let hi = a.max(b);
        (us != LONG_NULL && lo <= us && us <= hi) as u8
    };

    let mut w = Writer::default();
    for &(a, b) in &bound_pairs {
        for is_sparse in [false, true] {
            let d = w.column(0, T::DATE);
            let lo = w.constant(MICRO, &a.to_le_bytes());
            let hi = w.constant(MICRO, &b.to_le_bytes());
            let mut expr = w.call("BETWEEN", T::BOOLEAN, &[d, lo, hi]);
            if is_sparse {
                let m = w.column(1, T::BOOLEAN);
                expr = w.call("AND", T::BOOLEAN, &[m, expr]);
            }
            w.root(expr);
        }
    }
    // Also test INTERVAL endpoints and TIMESTAMP_NANO endpoints against a DATE column.
    let extra_base = w.roots.len();
    {
        // INTERVAL [-1500, -500] and [500, 2500] -> combined [-1500, 2500] -> ms [-1, 2]
        let d = w.column(0, T::DATE);
        let iv0 = w.constant(INTERVAL, &[-1_500i64, -500].map(i64::to_le_bytes).concat());
        let iv1 = w.constant(INTERVAL, &[500i64, 2_500].map(i64::to_le_bytes).concat());
        let r = w.call("BETWEEN", T::BOOLEAN, &[d, iv0, iv1]);
        w.root(r);
        // TIMESTAMP_NANO endpoints: 1_000_001 ns (ceil to 1001 us -> ceil to 2 ms) .. 3_000_500 ns
        // (floor to 3000 us -> floor to 3 ms)
        let d2 = w.column(0, T::DATE);
        let ns0 = w.constant(NANO, &1_000_001i64.to_le_bytes());
        let ns1 = w.constant(NANO, &3_000_500i64.to_le_bytes());
        let r2 = w.call("BETWEEN", T::BOOLEAN, &[d2, ns0, ns1]);
        w.root(r2);
        // Scalar DATE constant with shared bounds
        let sd = w.constant(T::DATE, &(LONG_NULL + 3).to_le_bytes());
        let lo = w.constant(MICRO, &1_000i64.to_le_bytes());
        let hi = w.constant(MICRO, &5_000i64.to_le_bytes());
        let r3 = w.call("BETWEEN", T::BOOLEAN, &[sd, lo, hi]);
        w.root(r3);
        let sd_null = w.constant(T::DATE, &LONG_NULL.to_le_bytes());
        let lo2 = w.constant(MICRO, &1_000i64.to_le_bytes());
        let hi2 = w.constant(MICRO, &5_000i64.to_le_bytes());
        let r4 = w.call("BETWEEN", T::BOOLEAN, &[sd_null, lo2, hi2]);
        w.root(r4);
    }

    let program = shared(parse(&w, &tas).unwrap(), &tas);
    for tier in tiers() {
        let mut s = State::new(program.clone(), tier, tas.allocator()).unwrap();
        for dataset in [&safe_dates[..], &extreme_dates[..]] {
            for len in [0usize, 1, 7, 8, 31, 32, 33, 64, 67] {
                let ds: Vec<i64> = dataset.iter().copied().cycle().take(len).collect();
                let mask: Vec<u8> = (0..len).map(|i| (i % 4 == 1) as u8).collect();
                let columns = [fixed(T::DATE, &ds), fixed(T::BOOLEAN, &mask)];
                // SAFETY: columns outlive evaluation.
                unsafe { s.evaluate(&columns, len) }.unwrap();
                let out = s.outputs();
                for (idx, &(a, b)) in bound_pairs.iter().enumerate() {
                    let exp_dense: Vec<u8> = ds.iter().map(|&d| oracle(d, a, b)).collect();
                    let exp_sparse: Vec<u8> = ds
                        .iter()
                        .zip(&mask)
                        .map(|(&d, &m)| if m == 1 { oracle(d, a, b) } else { 0 })
                        .collect();
                    assert_eq!(
                        values::<u8>(&out[2 * idx], len),
                        exp_dense,
                        "dense tier={tier:?} len={len} bounds=({a},{b})"
                    );
                    assert_eq!(
                        values::<u8>(&out[2 * idx + 1], len),
                        exp_sparse,
                        "sparse tier={tier:?} len={len} bounds=({a},{b})"
                    );
                }
                // Check INTERVAL, TIMESTAMP_NANO, and scalar DATE roots
                let exp_iv: Vec<u8> = ds.iter().map(|&d| oracle(d, -1_500, 2_500)).collect();
                let exp_ns: Vec<u8> = ds.iter().map(|&d| oracle(d, 1_001, 3_000)).collect();
                assert_eq!(values::<u8>(&out[extra_base], len), exp_iv);
                assert_eq!(values::<u8>(&out[extra_base + 1], len), exp_ns);
                assert_eq!(values::<u8>(&out[extra_base + 2], len), vec![1u8; len]);
                assert_eq!(values::<u8>(&out[extra_base + 3], len), vec![0u8; len]);
            }
        }
    }
}

/// Regression test for `keep_bounded` stage indexing on `DATE BETWEEN`:
/// - On stage 2 (`stages = 1..2`), `keep_bounded` must NOT multiply `args[1]` (`1i64 << 60`) by
///   1000 as a DATE (which would wrap to `LONG_NULL` and silently suppress `args[2]`'s error).
/// - On stage 1 (`stages = 0..1`), `args[0]` equal to `LONG_NULL` or `1i64 << 60` (wrapping to
///   `LONG_NULL` in microseconds) MUST suppress `args[1]`'s error.
#[test]
fn date_between_staged_fallible_endpoints_preserve_stage_indexing() {
    use SqlType as T;

    let tas = TestAllocatorState::new();
    let mut w = Writer::default();
    let date = w.column(0, T::DATE);
    let b0 = w.bind(0, T::VARCHAR);
    let ep1 = w.call("READ", T::LONG, &[b0]);
    let b1 = w.bind(1, T::VARCHAR);
    let ep2 = w.call("READ", T::LONG, &[b1]);
    let between = w.call("BETWEEN", T::BOOLEAN, &[date, ep1, ep2]);
    w.root(between);

    let program = shared(parse(&w, &tas).unwrap(), &tas);
    let wrap_null = 1i64 << 60;
    assert_eq!(wrap_null.wrapping_mul(1_000), LONG_NULL);
    let wrap_null_str = wrap_null.to_string();

    for tier in tiers() {
        let mut st = SlottedState::new(State::new(program.clone(), tier, tas.allocator()).unwrap());

        // Case A: arg1 = 1 << 60 (valid non-NULL micros), arg2 fails.
        // Rows 0 and 3 (d = 5, 7) MUST fail on arg2; rows 1 (LONG_NULL) and 2 (1 << 60) stay clean.
        let dates_a = [5i64, LONG_NULL, wrap_null, 7];
        let cols_a = [fixed(T::DATE, &dates_a)];
        st.bind_value(0, Some(wrap_null_str.as_bytes()));
        st.bind_value(1, Some(b"not_a_number"));
        // SAFETY: cols_a outlive evaluation.
        unsafe { st.evaluate(&cols_a, dates_a.len()) }.unwrap();
        let mut err_rows: Vec<u32> = st.errors().iter().map(|e| e.row).collect();
        err_rows.sort();
        assert_eq!(
            err_rows,
            vec![0, 3],
            "stage 2 must not multiply arg1 (1<<60) by 1000, tier={tier:?}"
        );

        // Case B: arg1 fails, arg2 is valid.
        // Rows 0 (LONG_NULL) and 1 (1 << 60 -> wraps to LONG_NULL) MUST suppress arg1's error;
        // row 2 (d = 5) MUST fail on arg1.
        let dates_b = [LONG_NULL, wrap_null, 5];
        let cols_b = [fixed(T::DATE, &dates_b)];
        st.bind_value(0, Some(b"bad_ep1"));
        st.bind_value(1, Some(b"1000"));
        // SAFETY: cols_b outlive evaluation.
        unsafe { st.evaluate(&cols_b, dates_b.len()) }.unwrap();
        let mut err_rows: Vec<u32> = st.errors().iter().map(|e| e.row).collect();
        err_rows.sort();
        assert_eq!(
            err_rows,
            vec![2],
            "stage 1 must suppress arg1 error on LONG_NULL and 1<<60, tier={tier:?}"
        );

        // Case C: both endpoints valid after previous failures on the same State.
        let dates_c = [5i64, LONG_NULL, wrap_null, 1, 6];
        let cols_c = [fixed(T::DATE, &dates_c)];
        st.bind_value(0, Some(b"1000"));
        st.bind_value(1, Some(b"5000"));
        // SAFETY: cols_c outlive evaluation.
        unsafe { st.evaluate(&cols_c, dates_c.len()) }.unwrap();
        assert!(st.errors().is_empty(), "tier={tier:?}");
        assert_eq!(
            values::<u8>(&st.outputs()[0], dates_c.len()),
            vec![1, 0, 0, 1, 0],
            "tier={tier:?}"
        );
    }
}

#[test]
fn date_between_binds_date_endpoints_and_negation() {
    use SqlType as T;

    let tas = TestAllocatorState::new();
    let oracle = |d: i64, a: i64, b: i64| -> u8 {
        if d == LONG_NULL || a == LONG_NULL || b == LONG_NULL {
            return 0;
        }
        let us = d.wrapping_mul(1_000);
        let lo = a.min(b);
        let hi = a.max(b);
        (us != LONG_NULL && lo <= us && us <= hi) as u8
    };

    let dates: Vec<i64> = [
        LONG_NULL,
        i64::MIN + 1,
        LONG_NULL + 3,
        -10,
        -3,
        -2,
        -1,
        0,
        1,
        2,
        3,
        5,
        10,
        1i64 << 60,
        i64::MAX,
    ]
    .into_iter()
    .cycle()
    .take(67)
    .collect();

    // 1. Bind-variable endpoints (`date BETWEEN $0 AND $1`) and `NOT(date BETWEEN $0 AND $1)`
    //    mutated across re-executions on the same State.
    let mut wb = Writer::default();
    let d0 = wb.column(0, T::DATE);
    let b0 = wb.bind(0, MICRO);
    let b1 = wb.bind(1, MICRO);
    let btw = wb.call("BETWEEN", T::BOOLEAN, &[d0, b0, b1]);
    wb.root(btw);
    let d1 = wb.column(0, T::DATE);
    let b2 = wb.bind(0, MICRO);
    let b3 = wb.bind(1, MICRO);
    let btw2 = wb.call("BETWEEN", T::BOOLEAN, &[d1, b2, b3]);
    let not_btw = wb.call("NOT", T::BOOLEAN, &[btw2]);
    wb.root(not_btw);
    let prog_b = shared(parse(&wb, &tas).unwrap(), &tas);

    let bind_pairs = [
        (1i64, 999i64),           // sub-ms empty
        (-2_999, -1_000),         // pre-1970 negative
        (1_000, 1_999),           // single-ms
        (5_000, 1_000),           // reversed
        (LONG_NULL, 5_000),       // NULL
        (i64::MIN + 1, i64::MAX), // full range
    ];
    let cols = [fixed(T::DATE, &dates)];
    for tier in tiers() {
        let mut st = SlottedState::new(State::new(prog_b.clone(), tier, tas.allocator()).unwrap());
        for &(lo, hi) in &bind_pairs {
            st.bind_value(0, Some(&lo.to_le_bytes()));
            st.bind_value(1, Some(&hi.to_le_bytes()));
            // SAFETY: cols outlive evaluation.
            unsafe { st.evaluate(&cols, dates.len()) }.unwrap();
            let exp: Vec<u8> = dates.iter().map(|&d| oracle(d, lo, hi)).collect();
            let exp_not: Vec<u8> = exp.iter().map(|&v| 1 - v).collect();
            assert_eq!(
                values::<u8>(&st.outputs()[0], dates.len()),
                exp,
                "bind BETWEEN ({lo},{hi}) tier={tier:?}"
            );
            assert_eq!(
                values::<u8>(&st.outputs()[1], dates.len()),
                exp_not,
                "bind NOT BETWEEN ({lo},{hi}) tier={tier:?}"
            );
        }
    }

    // 2. DATE constant endpoints (`date BETWEEN date_const1 AND date_const2`), including
    //    reversed order and NULL DATE endpoint.
    let date_ep_pairs = [(-2i64, 3i64), (3, -2), (0, 0), (LONG_NULL, 3)];
    let mut wd = Writer::default();
    for &(a, b) in &date_ep_pairs {
        let d = wd.column(0, T::DATE);
        let ca = wd.constant(T::DATE, &a.to_le_bytes());
        let cb = wd.constant(T::DATE, &b.to_le_bytes());
        let r = wd.call("BETWEEN", T::BOOLEAN, &[d, ca, cb]);
        wd.root(r);
    }
    let prog_d = shared(parse(&wd, &tas).unwrap(), &tas);
    for tier in tiers() {
        let mut s = State::new(prog_d.clone(), tier, tas.allocator()).unwrap();
        // SAFETY: cols outlive evaluation.
        unsafe { s.evaluate(&cols, dates.len()) }.unwrap();
        for (i, &(a, b)) in date_ep_pairs.iter().enumerate() {
            let a_us = if a == LONG_NULL {
                LONG_NULL
            } else {
                a.wrapping_mul(1_000)
            };
            let b_us = if b == LONG_NULL {
                LONG_NULL
            } else {
                b.wrapping_mul(1_000)
            };
            let exp: Vec<u8> = dates.iter().map(|&d| oracle(d, a_us, b_us)).collect();
            assert_eq!(
                values::<u8>(&s.outputs()[i], dates.len()),
                exp,
                "DATE endpoints ({a},{b}) tier={tier:?}"
            );
        }
    }
}

/// M3 & H7: `DATE` / `TIMESTAMP` `BETWEEN` with infallible shared endpoints lowers to fast
/// vectorized `Op::Kernel` (even behind another condition under `Sel::Rows` and with NULLs),
/// while fallible endpoint conversions (e.g. bad text endpoint) stay `Op::Staged`.
#[test]
fn round2_between_fast_kernel_and_fallible_endpoint_staging() {
    use SqlType as T;
    let tas = TestAllocatorState::new();

    // 1. Infallible DATE BETWEEN with shared TIMESTAMP bounds lowers to `Op::Kernel` (not Staged)
    //    and handles NULLs + out-of-range wrapping dates cleanly under both `Sel::All` and `Sel::Rows`.
    let mut w = Writer::default();
    let j = w.column(0, T::INT);
    let five = w.constant(T::INT, &5i32.to_le_bytes());
    let ne = w.instr(
        "EQ_INT",
        crate::kernel::expr::program::flags::NEGATED,
        T::BOOLEAN,
        &[j, five],
        &[],
    );
    let d = w.column(1, T::DATE);
    let lo = w.constant(MICRO, &1_000_000i64.to_le_bytes());
    let hi = w.constant(MICRO, &5_000_000i64.to_le_bytes());
    let btw = w.call("BETWEEN", T::BOOLEAN, &[d, lo, hi]);
    let both = w.call("AND", T::BOOLEAN, &[ne, btw]);
    w.root(both);

    let prog = parse(&w, &tas).unwrap();
    assert!(
        prog.instrs()
            .iter()
            .all(|i| !matches!(i.op, Op::Staged { .. })),
        "infallible shared DATE BETWEEN must lower to Op::Kernel, not Op::Staged"
    );

    let js = [1i32, 5, 2, 3, 4, 6, 7];
    let ds = [
        1_000i64,     // in range, j != 5 -> true
        2_000,        // in range, j == 5 -> false
        LONG_NULL,    // NULL date -> false
        5_000,        // upper bound -> true
        5_001,        // out of range -> false
        i64::MAX / 2, // wrapping out-of-range positive date -> false
        i64::MIN / 2, // wrapping out-of-range negative date -> false
    ];
    for tier in tiers() {
        let mut st = state_on(&w, tier, &tas);
        let out = evaluate::<u8>(
            &mut st,
            &[fixed(T::INT, &js), fixed(T::DATE, &ds)],
            js.len(),
        );
        assert_eq!(out[0], [1, 0, 0, 1, 0, 0, 0], "M3 DATE BETWEEN on {tier:?}");
    }

    // 2. H7: DATE BETWEEN with a fallible STRING endpoint conversion (`'not-a-timestamp'`) must
    //    stay `Op::Staged` rather than lowering to infallible `Op::Kernel`.
    let mut wf = Writer::default();
    let df = wf.column(0, T::DATE);
    let bad = wf.constant(T::STRING, &utf16("not-a-timestamp"));
    let ok = wf.constant(MICRO, &5_000_000i64.to_le_bytes());
    let btw_f = wf.call("BETWEEN", T::BOOLEAN, &[df, bad, ok]);
    wf.root(btw_f);
    let prog_f = parse(&wf, &tas).unwrap();
    assert!(
        prog_f
            .instrs()
            .iter()
            .any(|i| matches!(i.op, Op::Staged { .. })),
        "H7: BETWEEN with fallible STRING endpoint conversion must stay Op::Staged"
    );
}
