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
        ("TIMESTAMP_FLOOR", "5M", Box::new(months(5, 1970 * 12))),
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

/// Registers what Java registers: two zones, the English locale, and the
/// calendar of an exchange with one session. Returns the number of the last.
fn register() -> i64 {
    static CALENDARS: OnceLock<i64> = OnceLock::new();
    *CALENDARS.get_or_init(|| {
        let mut zones = Registration::default();
        // the century of 20, and no letters
        zones.ints(&[2_000, 0, 2]);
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
        locale.tokens(&[("UTC", 0), ("Test/Zone", 1), ("Z", 0)]);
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
    let mut w = Writer::default();
    let key = w.column(0, NANO);
    let a = w.column(1, NANO);
    let b = w.column(2, MICRO);
    let between = w.call("BETWEEN", SqlType::BOOLEAN, &[key, a, b]);
    w.root(between);
    let keys = [5_000, LONG_NULL, 5_000, 5_000];
    let first = [1, 1, LONG_NULL, 1];
    // more microseconds than nanoseconds can hold, but for the last row
    let second = [i64::MAX, i64::MAX, i64::MAX, 6];
    let columns = [
        fixed(NANO, &keys),
        fixed(NANO, &first),
        fixed(MICRO, &second),
    ];
    on_every_tier(&w, &columns, 4, |state| {
        let failed: Vec<(u32, u16)> = state.errors().iter().map(|e| (e.row, e.kind)).collect();
        assert_eq!(failed, [(0, ErrorKind::InconvertibleLong as u16)]);
        assert_eq!(values::<u8>(&state.outputs()[0], 4), [0, 0, 0, 1]);
    });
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
        let mut s = state(&w, &tas);
        s.set_bind(0, Some(&utf16("no time"))).unwrap();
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
        s.set_bind(0, Some(&utf16("5"))).unwrap();
        s.open().unwrap();
        assert_eq!(
            evaluate::<u8>(&mut s, &[fixed(MICRO, &[5i64, 6])], 2),
            [[1, 0]]
        );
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
            let mut s = state(&w, &tas);
            s.set_bind(0, Some(&i64::MAX.to_le_bytes())).unwrap();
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
                s.set_bind(0, Some(&value.to_le_bytes())).unwrap();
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
