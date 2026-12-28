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

//! Prints instants by a pattern: what the `format` methods of Java's
//! generated `DateFormat` classes write.
//!
//! [`Printer::print`] takes the instants of a batch in chunks of [`ROWS`]. It
//! computes the parts of their dates the pattern names as vectors, and then
//! runs the pattern one part at a time, each over all rows of the chunk. Every
//! row has room for the longest text of the pattern, and a position of its
//! own there.
//!
//! The first parts, as long as each has one length in all rows, make columns
//! of characters instead, and 8 columns at a time turn into 8 characters of
//! each row. A pattern of digits has no other parts.

use std::marker::PhantomData;
use std::simd::cmp::{SimdPartialEq, SimdPartialOrd};
use std::simd::num::{SimdInt, SimdUint};
use std::simd::{Select, Simd};
use std::sync::Arc;

use crate::kernel::error::{KernelError, KernelResult};
use crate::kernel::expr::ops::kernels::{splat, LANES, V};
use crate::kernel::expr::ops::time::calendar::{
    quotient, split, Civil, Micros, Nanos, Unit, LONG_NULL,
};
use crate::kernel::expr::ops::time::locale::{Locale, Names};
use crate::kernel::expr::ops::time::parts::{day_of_week_from_sunday, iso_week};
use crate::kernel::expr::ops::time::pattern::{
    Clock, Part, Pattern, PatternScale, Precision, Width,
};
use crate::kernel::expr::ops::time::rows::Chunks;
use crate::kernel::expr::ops::time::scalar::{Date, Millis, Scale};
use crate::kernel::expr::registry::{text_arena, Cx};
use crate::kernel::expr::vector::{PerRow, Sel, Vector};
use crate::kernel::expr::view::{Encoding, Utf16, Utf8, View};
use crate::kernel::simd::{dispatch, Simd as Isa, SimdTask};

/// The rows of a chunk.
pub const ROWS: usize = 64;

/// The most columns of a chunk, more than a time in nanoseconds has.
const COLUMNS: usize = 32;
/// The columns that turn into rows at once.
const TURNED: usize = 8;

/// One number for each row of a chunk.
type Numbers = [i32; ROWS];

/// The parts of the dates of a chunk.
pub struct Fields {
    year: Numbers,
    month: Numbers,
    day: Numbers,
    day_of_year: Numbers,
    /// From 1 for Sunday.
    weekday: Numbers,
    iso_year: Numbers,
    iso_week: Numbers,
    hour: Numbers,
    minute: Numbers,
    second: Numbers,
    /// The instants since the last whole second.
    fraction: Numbers,
}

/// Which parts of the dates a pattern reads.
#[derive(Copy, Clone, Default)]
pub struct Needs {
    has_date: bool,
    has_week: bool,
    has_time: bool,
}

/// A number a pattern prints.
#[derive(Copy, Clone)]
enum Number {
    Year,
    /// The last two digits of the year, with the sign of the year.
    YearOfCentury,
    YearOfMillennium,
    IsoYear,
    Month,
    Day,
    DayOfYear,
    Weekday,
    WeekOfYear,
    WeekOfMonth,
    IsoWeek,
    Hour,
    /// The hour of one of the other clocks.
    HourOf(Clock),
    Minute,
    Second,
    /// The three digits after the seconds.
    Milli,
    /// The three digits after the milliseconds.
    Micro,
    /// The three digits after the microseconds.
    Nano,
    /// The instants since the last whole second.
    Fraction,
}

/// A name a pattern prints.
#[derive(Copy, Clone)]
enum Name {
    ShortMonth,
    LongMonth,
    ShortWeekday,
    LongWeekday,
    Half,
    Era,
}

/// A step of a pattern, which appends to the text of every row.
#[derive(Copy, Clone)]
enum Step {
    /// The units of a range of the printer's text.
    Text {
        from: usize,
        to: usize,
    },
    /// A number from 0 of this many digits: 2, 3, 6 or 9.
    Digits(Number, usize),
    /// A number from 0 to 999 without zeros before it.
    Plain(Number),
    /// A number of any sign after zeros that make up for the digits it has
    /// less than `digits`. A year 0 prints as 1 with `is_never_zero`.
    Signed {
        number: Number,
        digits: usize,
        is_never_zero: bool,
    },
    Name(Name),
}

/// The units a number of any sign takes.
const SIGNED_UNITS: usize = 11;

/// An encoding the printer writes.
pub trait Ink: Encoding {
    fn unit(unit: u16) -> Self::Unit;

    /// The units of characters of ASCII.
    fn units_of(row: [u8; TURNED]) -> [Self::Unit; TURNED];

    /// Room of `count` units in `bytes`.
    fn units(bytes: &mut [u8]) -> &mut [Self::Unit];

    /// The units `bytes` holds.
    fn written(bytes: &[u8]) -> &[Self::Unit];
}

impl Ink for Utf8 {
    #[inline(always)]
    fn unit(unit: u16) -> u8 {
        unit as u8
    }

    #[inline(always)]
    fn units_of(row: [u8; TURNED]) -> [u8; TURNED] {
        row
    }

    #[inline(always)]
    fn units(bytes: &mut [u8]) -> &mut [u8] {
        bytes
    }

    #[inline(always)]
    fn written(bytes: &[u8]) -> &[u8] {
        bytes
    }
}

impl Ink for Utf16 {
    #[inline(always)]
    fn unit(unit: u16) -> [u8; 2] {
        unit.to_le_bytes()
    }

    #[inline(always)]
    fn units_of(row: [u8; TURNED]) -> [[u8; 2]; TURNED] {
        let units = Simd::from_array(row).cast::<u16>();
        units.to_array().map(u16::to_le_bytes)
    }

    #[inline(always)]
    fn units(bytes: &mut [u8]) -> &mut [[u8; 2]] {
        bytes.as_chunks_mut::<2>().0
    }

    #[inline(always)]
    fn written(bytes: &[u8]) -> &[[u8; 2]] {
        bytes.as_chunks::<2>().0
    }
}

/// A pattern to print the instants of the precision `S` by.
pub struct Printer<S> {
    steps: Vec<Step>,
    text: Vec<u16>,
    /// The names of the pattern, which then has some.
    locale: Option<Arc<Locale>>,
    /// The units of the longest text.
    stride: usize,
    /// Whether every text is ASCII.
    is_ascii: bool,
    needs: Needs,
    precision: PhantomData<S>,
}

impl<S: PrintScale> Printer<S> {
    /// The printer of `pattern` with the names of `locale`. The zone prints
    /// as `Z`.
    pub fn new(pattern: &Pattern, locale: Option<Arc<Locale>>) -> KernelResult<Self> {
        let mut printer = Self {
            steps: Vec::new(),
            text: pattern.text.clone(),
            locale: None,
            stride: 0,
            is_ascii: true,
            needs: Needs::default(),
            precision: PhantomData,
        };
        for &part in &pattern.parts {
            printer.add(part);
        }
        for index in 0..printer.steps.len() {
            let step = printer.steps[index];
            let (units, is_ascii) = match step {
                Step::Text { from, to } => (
                    to - from,
                    printer.text[from..to].iter().all(|&unit| unit < 0x80),
                ),
                Step::Digits(_, digits) => (digits, true),
                Step::Plain(_) => (3, true),
                Step::Signed { digits, .. } => (SIGNED_UNITS + digits, true),
                Step::Name(name) => {
                    let locale = locale.as_ref().ok_or_else(|| {
                        KernelError::invalid("a pattern with names has no date locale")
                    })?;
                    printer.locale = Some(locale.clone());
                    let names = names_of(locale, name);
                    (names.longest(), names.is_ascii())
                }
            };
            printer.stride += units;
            printer.is_ascii &= is_ascii;
        }
        Ok(printer)
    }

    fn add(&mut self, part: Part) {
        let number = |number, width| match width {
            Width::Two => Step::Digits(number, 2),
            Width::Three => Step::Digits(number, 3),
            _ => Step::Plain(number),
        };
        let is_date = S::PRECISION == Precision::Millis;
        let is_nano = S::PRECISION == Precision::Nanos;
        let step = match part {
            Part::Literal { from, to } => Step::Text { from, to },
            Part::Zone => self.constant("Z"),
            Part::Era => Step::Name(Name::Era),
            Part::Year(width) => {
                let (number, digits) = match width {
                    Width::One | Width::Any => (Number::Year, 1),
                    Width::Two => (Number::YearOfCentury, 2),
                    Width::Three => (Number::YearOfMillennium, 3),
                    Width::Four => (Number::Year, 4),
                };
                // a DATE has the year 0 unless it prints four digits
                let is_never_zero = !is_date || width == Width::Four;
                Step::Signed { number, digits, is_never_zero }
            }
            Part::IsoYear => Step::Signed {
                number: Number::IsoYear,
                digits: 4,
                is_never_zero: true,
            },
            Part::Month(width) => number(Number::Month, width),
            Part::ShortMonth => Step::Name(Name::ShortMonth),
            Part::LongMonth => Step::Name(Name::LongMonth),
            Part::Day(width) => number(Number::Day, width),
            Part::ShortWeekday => Step::Name(Name::ShortWeekday),
            Part::LongWeekday => Step::Name(Name::LongWeekday),
            Part::DayOfWeek => Step::Plain(Number::Weekday),
            Part::DayOfYear => Step::Plain(Number::DayOfYear),
            Part::WeekOfYear => Step::Plain(Number::WeekOfYear),
            Part::WeekOfMonth => Step::Plain(Number::WeekOfMonth),
            Part::IsoWeek => Step::Digits(Number::IsoWeek, 2),
            Part::HalfOfDay => Step::Name(Name::Half),
            Part::Hour(Clock::From0To23, width) => number(Number::Hour, width),
            Part::Hour(clock, width) => number(Number::HourOf(clock), width),
            Part::Minute(width) => number(Number::Minute, width),
            Part::Second(width) => number(Number::Second, width),
            Part::Milli(width) => number(Number::Milli, width),
            Part::Micro(width) => number(Number::Micro, width),
            Part::Nano(width) if is_nano => number(Number::Nano, width),
            // microseconds have no nanoseconds
            Part::Nano(Width::Three) => self.constant("000"),
            Part::Nano(_) => self.constant("0"),
            Part::SixDigits { is_optional } | Part::NineDigits { is_optional } => {
                if is_optional {
                    let dot = self.constant(".");
                    self.steps.push(dot);
                }
                Step::Digits(Number::Fraction, if is_nano { 9 } else { 6 })
            }
        };
        match step {
            Step::Text { .. } => {}
            Step::Name(Name::Half) => self.needs.has_time = true,
            Step::Name(_) => self.needs.has_date = true,
            Step::Digits(number, _) | Step::Plain(number) | Step::Signed { number, .. } => {
                match number {
                    Number::IsoYear | Number::IsoWeek => self.needs.has_week = true,
                    Number::Hour
                    | Number::HourOf(_)
                    | Number::Minute
                    | Number::Second
                    | Number::Milli
                    | Number::Micro
                    | Number::Nano
                    | Number::Fraction => self.needs.has_time = true,
                    _ => self.needs.has_date = true,
                }
            }
        }
        self.steps.push(step);
    }

    fn constant(&mut self, text: &str) -> Step {
        let from = self.text.len();
        self.text.extend(text.encode_utf16());
        Step::Text { from, to: self.text.len() }
    }

    /// Prints the instant of each selected row, and NULL as NULL.
    pub fn print<E: Ink>(
        &self,
        cx: &mut Cx,
        instants: &Vector,
        out: &mut Vector,
    ) -> KernelResult<()> {
        let tier = cx.tier;
        dispatch(
            tier,
            Print {
                printer: self,
                cx,
                instants,
                out,
                encoding: PhantomData::<E>,
            },
        )
    }

    /// The units of the longest text.
    pub fn stride(&self) -> usize {
        self.stride
    }

    /// Prints the instants of a chunk into `texts`, each text at the multiple
    /// of the stride of its row, and returns their lengths.
    #[inline(always)]
    pub fn fill<E: Ink>(&self, instants: &[i64], texts: &mut [E::Unit]) -> [u32; ROWS] {
        let count = instants.len();
        let mut fields = Fields {
            year: [0; ROWS],
            month: [0; ROWS],
            day: [0; ROWS],
            day_of_year: [0; ROWS],
            weekday: [0; ROWS],
            iso_year: [0; ROWS],
            iso_week: [0; ROWS],
            hour: [0; ROWS],
            minute: [0; ROWS],
            second: [0; ROWS],
            fraction: [0; ROWS],
        };
        for (at, chunk) in instants.chunks(LANES).enumerate() {
            let mut lanes = [0; LANES];
            lanes[..chunk.len()].copy_from_slice(chunk);
            S::fields(V::from_array(lanes), self.needs, &mut fields, at);
        }
        let mut columns = Columns { units: [[0; ROWS]; COLUMNS], count: 0 };
        let mut steps = self.steps.iter();
        while let Some(&step) = steps.as_slice().first() {
            if !columns.add::<S>(step, &self.text, &fields, count) {
                break;
            }
            steps.next();
        }
        columns.write::<E>(texts, self.stride, count);
        let mut lines = Lines::<E> {
            units: texts,
            stride: self.stride,
            lengths: [columns.count as u32; ROWS],
            count,
        };
        for &step in steps {
            match step {
                Step::Text { from, to } => match self.text[from..to] {
                    [unit] => lines.each(
                        #[inline(always)]
                        |_| [E::unit(unit)],
                    ),
                    ref text => lines.texts(
                        #[inline(always)]
                        |_| text,
                    ),
                },
                Step::Digits(number, 2) => lines.digits::<2>(&fields.number::<S>(number)),
                Step::Digits(number, 3) => lines.digits::<3>(&fields.number::<S>(number)),
                Step::Digits(number, 6) => lines.digits::<6>(&fields.number::<S>(number)),
                Step::Digits(number, _) => lines.digits::<9>(&fields.number::<S>(number)),
                Step::Plain(number) => lines.plain(&fields.number::<S>(number)),
                Step::Signed { number, digits, is_never_zero } => {
                    lines.signed(&fields.number::<S>(number), digits, is_never_zero)
                }
                Step::Name(name) => {
                    if let Some(locale) = &self.locale {
                        let (names, numbers) = (names_of(locale, name), fields.name(name));
                        lines.texts(
                            #[inline(always)]
                            |row| names.get(numbers[row]),
                        );
                    }
                }
            }
        }
        lines.lengths
    }
}

fn names_of(locale: &Locale, name: Name) -> &Names {
    match name {
        Name::ShortMonth => &locale.short_month_names,
        Name::LongMonth => &locale.month_names,
        Name::ShortWeekday => &locale.short_weekday_names,
        Name::LongWeekday => &locale.weekday_names,
        Name::Half => &locale.half_names,
        Name::Era => &locale.era_names,
    }
}

struct Print<'a, 'c, S, E> {
    printer: &'a Printer<S>,
    cx: &'a mut Cx<'c>,
    instants: &'a Vector,
    out: &'a mut Vector,
    encoding: PhantomData<E>,
}

impl<S: PrintScale, E: Ink> SimdTask for Print<'_, '_, S, E> {
    type Output = KernelResult<()>;

    #[inline(always)]
    fn run<I: Isa>(self, _: I) -> KernelResult<()> {
        let Self { printer, cx, instants, out, .. } = self;
        let instants = instants.per_row::<i64>(cx.rows)?;
        let is_shared = matches!(instants, PerRow::Shared(_));
        let (rows, sel) = if is_shared {
            (1, Sel::All(1))
        } else {
            (cx.rows, cx.sel)
        };
        let views = out.dense::<View>(rows)?;
        let arena = text_arena(&mut cx.texts)?;
        let mut chunks = Chunks::<i64, ROWS>::new(sel, 0);
        while chunks.next(
            #[inline(always)]
            |row| {
                let instant = instants.at(row);
                if instant == LONG_NULL {
                    views[row] = View::NULL;
                    return None;
                }
                Some(instant)
            },
        ) {
            let (rows, instants) = chunks.rows();
            let size = instants.len() * printer.stride * size_of::<E::Unit>();
            let texts = E::units(arena.reserve(size, 1)?);
            let lengths = printer.fill::<E>(instants, texts);
            let texts = E::written(arena.commit(size)?);
            for (index, (&row, length)) in rows.iter().zip(lengths).enumerate() {
                let from = index * printer.stride;
                let text = &texts[from..from + length as usize];
                views[row as usize] = View::text::<E>(text, printer.is_ascii)?;
            }
        }
        if is_shared {
            out.share_first()?;
        }
        Ok(())
    }
}

/// The characters of ASCII at the first positions of the texts of a chunk, as
/// long as the texts are as long as each other: a column for each position.
struct Columns {
    units: [[u8; ROWS]; COLUMNS],
    count: usize,
}

impl Columns {
    /// Appends what a step prints, and returns whether that makes columns of
    /// the first `rows` rows.
    #[inline(always)]
    fn add<S: PrintScale>(
        &mut self,
        step: Step,
        text: &[u16],
        fields: &Fields,
        rows: usize,
    ) -> bool {
        let is_year = |number: &i32| (1000..=9999).contains(number);
        let (numbers, count) = match step {
            Step::Text { from, to } => {
                let text = &text[from..to];
                let Some(columns) = self.units.get_mut(self.count..self.count + text.len()) else {
                    return false;
                };
                if text.iter().any(|&unit| unit >= 0x80) {
                    return false;
                }
                for (column, &unit) in columns.iter_mut().zip(text) {
                    *column = [unit as u8; ROWS];
                }
                self.count += text.len();
                return true;
            }
            Step::Digits(number, count) => (fields.number::<S>(number), count),
            Step::Signed { number, digits: 4, .. } => {
                let numbers = fields.number::<S>(number);
                if !numbers.iter().take(rows).all(is_year) {
                    return false;
                }
                (numbers, 4)
            }
            _ => return false,
        };
        let Some(columns) = self.units.get_mut(self.count..self.count + count) else {
            return false;
        };
        let mut rest = numbers.map(|number| number as u32);
        for columns in columns.rchunks_mut(4) {
            let mut digits = rest.map(|number| (number % 10_000) as u16);
            rest = rest.map(|number| number / 10_000);
            for column in columns.iter_mut().rev() {
                for (unit, digits) in column.iter_mut().zip(&mut digits) {
                    *unit = b'0' + (*digits % 10) as u8;
                    *digits /= 10;
                }
            }
        }
        self.count += count;
        true
    }

    /// Writes the columns to the first `rows` lines of `stride` units.
    #[inline(always)]
    fn write<E: Ink>(&self, lines: &mut [E::Unit], stride: usize, rows: usize) {
        if self.count == 0 {
            return;
        }
        let blocks = lines.chunks_mut(LANES * stride).take(rows.div_ceil(LANES));
        for (block, lines) in blocks.enumerate() {
            for at in (0..self.count).step_by(TURNED) {
                // the last columns overlap those before
                let at = at.min(self.count.saturating_sub(TURNED));
                let Some(columns) = self.units[at..].first_chunk() else {
                    continue;
                };
                for (line, row) in lines.chunks_exact_mut(stride).zip(turn(columns, block)) {
                    let line = &mut line[at..self.count];
                    let units = E::units_of(row);
                    if let Some(line) = line.first_chunk_mut() {
                        *line = units;
                        continue;
                    }
                    for (to, unit) in line.iter_mut().zip(units) {
                        *to = unit;
                    }
                }
            }
        }
    }
}

/// The rows of the block `block` of [`LANES`] rows of columns.
#[inline(always)]
fn turn(columns: &[[u8; ROWS]; TURNED], block: usize) -> [[u8; TURNED]; LANES] {
    let half = |columns: &[[u8; ROWS]]| {
        let mut bytes = [0; LANES * TURNED / 2];
        for (to, column) in bytes.as_chunks_mut().0.iter_mut().zip(columns) {
            *to = column.as_chunks::<LANES>().0[block];
        }
        Simd::from_array(bytes)
    };
    let (first, last) = columns.split_at(TURNED / 2);
    let (mut first, mut last) = (half(first), half(last));
    // the index of a byte is that of its column, then of its row: each round
    // moves the first bit of the column behind the row
    for _ in 0..TURNED.ilog2() {
        (first, last) = first.interleave(last);
    }
    let mut rows = [[0; TURNED]; LANES];
    let (to_first, to_last) = rows.split_at_mut(LANES / 2);
    to_first
        .as_flattened_mut()
        .copy_from_slice(first.as_array());
    to_last.as_flattened_mut().copy_from_slice(last.as_array());
    rows
}

/// The texts of a chunk as they grow.
struct Lines<'a, E: Ink> {
    units: &'a mut [E::Unit],
    stride: usize,
    lengths: [u32; ROWS],
    count: usize,
}

impl<E: Ink> Lines<'_, E> {
    #[inline(always)]
    fn put<const K: usize>(&mut self, row: usize, units: [E::Unit; K]) {
        let at = row * self.stride + self.lengths[row] as usize;
        // the stride has room for the longest text
        self.units[at..at + K].copy_from_slice(&units);
        self.lengths[row] += K as u32;
    }

    #[inline(always)]
    fn each<const K: usize>(&mut self, f: impl Fn(usize) -> [E::Unit; K]) {
        for row in 0..self.count.min(ROWS) {
            self.put(row, f(row));
        }
    }

    #[inline(always)]
    fn texts<'t>(&mut self, text: impl Fn(usize) -> &'t [u16]) {
        for row in 0..self.count.min(ROWS) {
            let text = text(row);
            let at = row * self.stride + self.lengths[row] as usize;
            for (slot, &unit) in self.units[at..at + text.len()].iter_mut().zip(text) {
                *slot = E::unit(unit);
            }
            self.lengths[row] += text.len() as u32;
        }
    }

    /// The last `K` digits of numbers from 0.
    #[inline(always)]
    fn digits<const K: usize>(&mut self, numbers: &Numbers) {
        self.each(
            #[inline(always)]
            |row| digits::<E, K>(numbers[row] as u32),
        );
    }

    /// Numbers from 0 to 999.
    #[inline(always)]
    fn plain(&mut self, numbers: &Numbers) {
        for (row, &number) in numbers.iter().enumerate().take(self.count) {
            let number = number as u32;
            if number < 10 {
                self.put(row, digits::<E, 1>(number));
            } else if number < 100 {
                self.put(row, digits::<E, 2>(number));
            } else {
                self.put(row, digits::<E, 3>(number));
            }
        }
    }

    #[inline(always)]
    fn signed(&mut self, numbers: &Numbers, count: usize, is_never_zero: bool) {
        for (row, &number) in numbers.iter().enumerate().take(self.count) {
            if count == 4 && (1000..=9999).contains(&number) {
                self.put(row, digits::<E, 4>(number as u32));
            } else {
                self.rare(row, number, count, is_never_zero);
            }
        }
    }

    /// As [`Step::Signed`].
    #[inline(never)]
    fn rare(&mut self, row: usize, number: i32, count: usize, is_never_zero: bool) {
        let number = if number == 0 && is_never_zero {
            1
        } else {
            number
        };
        let mut magnitude = number.unsigned_abs();
        let size = magnitude.checked_ilog10().map_or(1, |log| log as usize + 1);
        for _ in size..count {
            self.put(row, [E::unit(b'0' as u16)]);
        }
        if number < 0 {
            self.put(row, [E::unit(b'-' as u16)]);
        }
        let mut reversed = [0u8; SIGNED_UNITS];
        for slot in &mut reversed[..size] {
            *slot = b'0' + (magnitude % 10) as u8;
            magnitude /= 10;
        }
        for &digit in reversed[..size].iter().rev() {
            self.put(row, [E::unit(digit as u16)]);
        }
    }
}

/// The last `K` digits of `number`.
#[inline(always)]
fn digits<E: Ink, const K: usize>(mut number: u32) -> [E::Unit; K] {
    let mut units = [E::unit(b'0' as u16); K];
    for unit in units.iter_mut().rev() {
        *unit = E::unit(b'0' as u16 + (number % 10) as u16);
        number /= 10;
    }
    units
}

/// `f` of each number.
#[inline(always)]
fn map(numbers: &Numbers, f: impl Fn(i32) -> i32) -> Numbers {
    let mut out = *numbers;
    for number in &mut out {
        *number = f(*number);
    }
    out
}

impl Fields {
    #[inline(always)]
    fn number<S: PrintScale>(&self, number: Number) -> Numbers {
        match number {
            Number::Year => self.year,
            Number::YearOfCentury => map(&self.year, |year| year % 100),
            Number::YearOfMillennium => map(&self.year, |year| year % 1000),
            Number::IsoYear => self.iso_year,
            Number::Month => self.month,
            Number::Day => self.day,
            Number::DayOfYear => self.day_of_year,
            Number::Weekday => self.weekday,
            Number::WeekOfYear => map(&self.day_of_year, |day| day / 7 + 1),
            Number::WeekOfMonth => map(&self.day, |day| day / 7 + 1),
            Number::IsoWeek => self.iso_week,
            Number::Hour | Number::HourOf(Clock::From0To23) => self.hour,
            Number::HourOf(Clock::From1To24) => map(&self.hour, |hour| (hour + 23) % 24 + 1),
            Number::HourOf(Clock::From0To11) => map(&self.hour, |hour| hour % 12),
            Number::HourOf(Clock::From1To12) => map(&self.hour, |hour| (hour + 11) % 12 + 1),
            Number::Minute => self.minute,
            Number::Second => self.second,
            Number::Milli => map(&self.fraction, |instants| instants / S::MILLI),
            Number::Micro => map(&self.fraction, |instants| instants / S::MICRO % 1000),
            Number::Nano => map(&self.fraction, |instants| instants % 1000),
            Number::Fraction => self.fraction,
        }
    }

    /// The indexes of `name` in its names.
    #[inline(always)]
    fn name(&self, name: Name) -> Numbers {
        match name {
            Name::ShortMonth | Name::LongMonth => map(&self.month, |month| month - 1),
            Name::ShortWeekday | Name::LongWeekday => self.weekday,
            Name::Half => map(&self.hour, |hour| (hour >= 12) as i32),
            Name::Era => map(&self.year, |year| (year >= 0) as i32),
        }
    }

    /// Sets the parts of the instants of vector `at` of the chunk from their
    /// days and the times of those days.
    #[inline(always)]
    fn set<S: Scale>(&mut self, day: V<i32>, time: V<i64>, needs: Needs, at: usize) {
        if needs.has_date || needs.has_week {
            let civil = Civil::of(day);
            set(&mut self.year, at, civil.year);
            set(&mut self.month, at, civil.month);
            set(&mut self.day, at, civil.day);
            set(&mut self.day_of_year, at, civil.day_of_year);
            set(
                &mut self.weekday,
                at,
                day_of_week_from_sunday(day) + splat(1),
            );
            if needs.has_week {
                let (year, week) = iso_week(day, &civil);
                set(&mut self.iso_year, at, year);
                set(&mut self.iso_week, at, week);
            }
        }
        if needs.has_time {
            let units = |width: i64| quotient(time.cast::<u64>(), width as u64);
            let (hours, minutes, seconds) = (units(S::HOUR), units(S::MINUTE), units(S::SECOND));
            set(&mut self.hour, at, hours);
            set(&mut self.minute, at, minutes - hours * splat(60));
            set(&mut self.second, at, seconds - minutes * splat(60));
            let fraction = time - seconds.cast::<i64>() * splat(S::SECOND);
            set(&mut self.fraction, at, fraction.cast::<i32>());
        }
    }
}

/// Sets vector `at` of `numbers`.
#[inline(always)]
fn set(numbers: &mut Numbers, at: usize, value: V<i32>) {
    numbers.as_chunks_mut::<LANES>().0[at] = value.to_array();
}

/// A precision whose instants print.
pub trait PrintScale: PatternScale {
    /// The instants of a millisecond.
    const MILLI: i32;
    /// The instants of a microsecond.
    const MICRO: i32;

    /// Sets the parts of the instants of vector `at` of a chunk.
    fn fields(instants: V<i64>, needs: Needs, fields: &mut Fields, at: usize);
}

impl PrintScale for Micros {
    const MILLI: i32 = <Self as Unit>::MILLI as i32;
    const MICRO: i32 = <Self as Unit>::MICRO as i32;

    #[inline(always)]
    fn fields(instants: V<i64>, needs: Needs, fields: &mut Fields, at: usize) {
        let (day, time) = split::<Self>(instants);
        fields.set::<Self>(day, time, needs, at);
    }
}

impl PrintScale for Nanos {
    const MILLI: i32 = <Self as Unit>::MILLI as i32;
    const MICRO: i32 = <Self as Unit>::MICRO as i32;

    #[inline(always)]
    fn fields(instants: V<i64>, needs: Needs, fields: &mut Fields, at: usize) {
        let (day, time) = split::<Self>(instants);
        fields.set::<Self>(day, time, needs, at);
    }
}

/// The days from 1970 of a DATE whose parts the vectors compute, about the
/// year 275,000.
const MAX_VECTOR_DAY: i64 = 100_000_000;

impl PrintScale for Millis {
    const MILLI: i32 = 1;
    // a DATE prints no microseconds
    const MICRO: i32 = 1;

    #[inline(always)]
    fn fields(instants: V<i64>, needs: Needs, fields: &mut Fields, at: usize) {
        const SHIFT: u32 = Millis::DAY.trailing_zeros();
        let limit = splat(MAX_VECTOR_DAY * Self::DAY);
        // a NULL prints nothing, and must not send its vector the long way
        let is_null = instants.simd_eq(splat(LONG_NULL));
        let instants = is_null.select(splat(0), instants);
        if (instants.simd_lt(limit) & instants.simd_gt(-limit)).all() {
            // as calendar::split
            let sign = instants >> splat(63);
            let magnitude = (instants ^ sign).cast::<u64>() >> splat(SHIFT as u64);
            let day = quotient(magnitude, (Self::DAY >> SHIFT) as u64) ^ sign.cast::<i32>();
            let time = instants - day.cast::<i64>() * splat(Self::DAY);
            fields.set::<Self>(day, time, needs, at);
        } else {
            fields.set_far_dates(instants.to_array(), at);
        }
    }
}

impl Fields {
    /// [`Fields::set`] for the whole range of DATE.
    #[inline(never)]
    fn set_far_dates(&mut self, instants: [i64; LANES], at: usize) {
        for (lane, instant) in instants.into_iter().enumerate() {
            let row = at * LANES + lane;
            let date = Date::of::<Millis>(instant);
            self.year[row] = date.year;
            self.month[row] = date.month;
            self.day[row] = date.day;
            self.day_of_year[row] = date.day_of_year;
            // the day before 1970 that Java computes wraps for the first
            // instants of the range
            let day = if instant < 0 {
                instant.wrapping_sub(Millis::DAY - 1) / Millis::DAY
            } else {
                instant / Millis::DAY
            };
            self.weekday[row] = (day + 4).rem_euclid(7) as i32 + 1;
            self.hour[row] = date.hour::<Millis>();
            self.minute[row] = date.minute::<Millis>();
            self.second[row] = date.second::<Millis>();
            self.fraction[row] = date.fraction::<Millis>() as i32;
        }
    }
}
