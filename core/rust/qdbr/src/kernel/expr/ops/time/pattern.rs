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

//! The patterns of `to_str`, `to_date` and `to_timestamp`, such as
//! `yyyy-MM-ddTHH:mm`, as the lists of the parts they name: what Java's
//! `DateFormatCompiler`, `MicrosFormatCompiler` and `NanosFormatCompiler` read
//! in them.
//!
//! [`parse`](super::parse) and [`print`](super::print) run such a list over
//! the rows of a batch one part at a time, so that nothing decides per row
//! what a pattern asks for.

use std::ops::Range;

use crate::kernel::expr::ops::time::calendar::{Micros, Nanos};
use crate::kernel::expr::ops::time::scalar::{Millis, Scale};

/// The digits a part of a pattern reads or writes.
#[derive(Copy, Clone, PartialEq, Eq, Debug)]
pub enum Width {
    One,
    Two,
    Three,
    Four,
    /// As many as there are: what one digit becomes before text, and at the
    /// end of the pattern.
    Any,
}

/// How a part counts the hours.
#[derive(Copy, Clone, PartialEq, Eq, Debug)]
pub enum Clock {
    From0To23,
    From1To24,
    From0To11,
    From1To12,
}

/// A part of a pattern.
#[derive(Copy, Clone, PartialEq, Eq, Debug)]
pub enum Part {
    /// Text that stands for itself: the range of its units in the pattern.
    Literal {
        from: usize,
        to: usize,
    },
    Era,
    Year(Width),
    /// The four digits of the year of the ISO week.
    IsoYear,
    Month(Width),
    ShortMonth,
    LongMonth,
    Day(Width),
    ShortWeekday,
    LongWeekday,
    DayOfWeek,
    DayOfYear,
    WeekOfYear,
    IsoWeek,
    WeekOfMonth,
    HalfOfDay,
    Hour(Clock, Width),
    Minute(Width),
    Second(Width),
    /// The three digits after the seconds.
    Milli(Width),
    /// The three digits after the milliseconds.
    Micro(Width),
    /// The three digits after the microseconds.
    Nano(Width),
    /// The fraction of the second in up to six digits; an optional one brings
    /// its dot.
    SixDigits {
        is_optional: bool,
    },
    /// The fraction of the second in up to nine digits.
    NineDigits {
        is_optional: bool,
    },
    Zone,
}

/// The precision of a pattern, which decides the parts it has.
#[derive(Copy, Clone, PartialEq, Eq)]
pub enum Precision {
    Millis,
    Micros,
    Nanos,
}

/// A precision of time with patterns.
pub trait PatternScale: Scale {
    const PRECISION: Precision;
}

impl PatternScale for Millis {
    const PRECISION: Precision = Precision::Millis;
}

impl PatternScale for Micros {
    const PRECISION: Precision = Precision::Micros;
}

impl PatternScale for Nanos {
    const PRECISION: Precision = Precision::Nanos;
}

/// The texts that stand for parts.
const SYMBOLS: &[(&str, Part)] = &[
    ("G", Part::Era),
    ("y", Part::Year(Width::One)),
    ("yy", Part::Year(Width::Two)),
    ("yyy", Part::Year(Width::Three)),
    ("yyyy", Part::Year(Width::Four)),
    ("YYYY", Part::IsoYear),
    ("M", Part::Month(Width::One)),
    ("MM", Part::Month(Width::Two)),
    ("MMM", Part::ShortMonth),
    ("MMMM", Part::LongMonth),
    ("d", Part::Day(Width::One)),
    ("dd", Part::Day(Width::Two)),
    ("E", Part::ShortWeekday),
    ("EE", Part::LongWeekday),
    ("u", Part::DayOfWeek),
    ("D", Part::DayOfYear),
    ("w", Part::WeekOfYear),
    ("ww", Part::IsoWeek),
    ("W", Part::WeekOfMonth),
    ("a", Part::HalfOfDay),
    ("H", Part::Hour(Clock::From0To23, Width::One)),
    ("HH", Part::Hour(Clock::From0To23, Width::Two)),
    ("k", Part::Hour(Clock::From1To24, Width::One)),
    ("kk", Part::Hour(Clock::From1To24, Width::Two)),
    ("K", Part::Hour(Clock::From0To11, Width::One)),
    ("KK", Part::Hour(Clock::From0To11, Width::Two)),
    ("h", Part::Hour(Clock::From1To12, Width::One)),
    ("hh", Part::Hour(Clock::From1To12, Width::Two)),
    ("m", Part::Minute(Width::One)),
    ("mm", Part::Minute(Width::Two)),
    ("s", Part::Second(Width::One)),
    ("ss", Part::Second(Width::Two)),
    ("S", Part::Milli(Width::One)),
    ("SSS", Part::Milli(Width::Three)),
    ("U", Part::Micro(Width::One)),
    ("UUU", Part::Micro(Width::Three)),
    ("U+", Part::SixDigits { is_optional: false }),
    ("N", Part::Nano(Width::One)),
    ("NNN", Part::Nano(Width::Three)),
    ("N+", Part::NineDigits { is_optional: false }),
    ("z", Part::Zone),
    ("zz", Part::Zone),
    ("zzz", Part::Zone),
    ("Z", Part::Zone),
    ("x", Part::Zone),
    ("xx", Part::Zone),
    ("xxx", Part::Zone),
];

impl Precision {
    fn knows(self, part: Part) -> bool {
        match part {
            Part::WeekOfMonth => self == Self::Millis,
            Part::SixDigits { .. } => self == Self::Micros,
            Part::IsoYear
            | Part::IsoWeek
            | Part::Micro(_)
            | Part::Nano(_)
            | Part::NineDigits { .. } => self != Self::Millis,
            _ => true,
        }
    }
}

/// `makeGreedy`: the part as it is before text.
fn greedy(part: Part) -> Part {
    match part {
        Part::Year(Width::One) => Part::Year(Width::Any),
        Part::Month(Width::One) => Part::Month(Width::Any),
        Part::Day(Width::One) => Part::Day(Width::Any),
        Part::Hour(clock, Width::One) => Part::Hour(clock, Width::Any),
        Part::Minute(Width::One) => Part::Minute(Width::Any),
        Part::Second(Width::One) => Part::Second(Width::Any),
        Part::Milli(Width::One) => Part::Milli(Width::Any),
        Part::Micro(Width::One) => Part::Micro(Width::Any),
        Part::Nano(Width::One) => Part::Nano(Width::Any),
        part => part,
    }
}

/// A pattern, compiled for one precision of time.
pub struct Pattern {
    pub parts: Vec<Part>,
    /// The units of UTF-16 of the pattern.
    pub text: Vec<u16>,
}

impl Pattern {
    pub fn new(text: &[u16], precision: Precision) -> Self {
        let mut parts: Vec<Part> = Vec::new();
        let mut tokens = Tokens { text, precision, at: 0, next: None };
        let widen_last = |parts: &mut Vec<Part>| {
            if let Some(last) = parts.last_mut() {
                *last = greedy(*last);
            }
        };
        while let Some((range, part)) = tokens.next() {
            match part {
                Some(part) => {
                    if part == Part::HalfOfDay || is(&text[range], "z") {
                        widen_last(&mut parts);
                    }
                    parts.push(part);
                }
                None => {
                    widen_last(&mut parts);
                    parts.push(Part::Literal { from: range.start, to: range.end });
                }
            }
        }
        widen_last(&mut parts);
        // a fraction with the dot before it is optional
        let mut index = 0;
        while index + 1 < parts.len() {
            if matches!(parts[index], Part::Literal { from, to } if is(&text[from..to], ".")) {
                let fraction = match parts[index + 1] {
                    Part::SixDigits { .. } => Some(Part::SixDigits { is_optional: true }),
                    Part::NineDigits { .. } => Some(Part::NineDigits { is_optional: true }),
                    _ => None,
                };
                if let Some(fraction) = fraction {
                    parts[index] = fraction;
                    parts.remove(index + 1);
                }
            }
            index += 1;
        }
        Self { parts, text: text.to_vec() }
    }

    /// The pattern `text`, of ASCII.
    pub fn of(text: &str, precision: Precision) -> Self {
        let units: Vec<u16> = text.encode_utf16().collect();
        Self::new(&units, precision)
    }

    /// `VarcharDateFunctionUtils.isAsciiOnlyPattern`: whether only ASCII
    /// matches the pattern, whatever the locale. It compares letters, not
    /// parts, as Java does.
    pub fn is_ascii_only(&self) -> bool {
        let mut months = 0;
        self.text.iter().all(|&unit| match u8::try_from(unit) {
            Ok(b'M') => {
                months += 1;
                months <= 2
            }
            Ok(b'E' | b'G' | b'Z' | b'a' | b'x' | b'z') => false,
            Ok(0..=0x7F) => {
                months = 0;
                true
            }
            _ => false,
        })
    }
}

fn is(units: &[u16], text: &str) -> bool {
    units.iter().copied().eq(text.encode_utf16())
}

/// The tokens of a pattern, as `GenericLexer` cuts them: the names of parts
/// and white space, quoted text, and the text between them.
struct Tokens<'a> {
    text: &'a [u16],
    precision: Precision,
    at: usize,
    next: Option<(Range<usize>, Option<Part>)>,
}

impl Tokens<'_> {
    /// The longest symbol at `at`, and its part unless it is white space.
    fn symbol(&self, at: usize) -> Option<(usize, Option<Part>)> {
        let rest = &self.text[at..];
        if b" \t\n\r".map(u16::from).contains(&rest[0]) {
            return Some((1, None));
        }
        SYMBOLS
            .iter()
            .filter(|(symbol, part)| {
                rest.len() >= symbol.len()
                    && is(&rest[..symbol.len()], symbol)
                    && self.precision.knows(*part)
            })
            .max_by_key(|(symbol, _)| symbol.len())
            .map(|&(symbol, part)| (symbol.len(), Some(part)))
    }

    /// The next token, and its part when it names one.
    ///
    /// Text runs into the quoted text after it, which ends the token. A quote
    /// that nothing closes stands for itself, and so do the parts after it.
    fn next(&mut self) -> Option<(Range<usize>, Option<Part>)> {
        if let Some(next) = self.next.take() {
            return Some(next);
        }
        let len = self.text.len();
        if self.at >= len {
            return None;
        }
        let from = self.at;
        let mut quote = None;
        while self.at < len {
            let at = self.at;
            let unit = self.text[at];
            self.at += 1;
            match quote {
                None if b"'\"`".map(u16::from).contains(&unit) => {
                    quote = Some((unit, at));
                }
                None => {
                    if let Some((size, part)) = self.symbol(at) {
                        self.at = at + size;
                        let symbol = (at..self.at, part);
                        if at == from {
                            return Some(symbol);
                        }
                        self.next = Some(symbol);
                        return Some((from..at, None));
                    }
                }
                Some((open, _)) if unit == open => {
                    // two quotes stand for one, but for back quotes
                    if open != b'`' as u16 && self.text.get(self.at) == Some(&open) {
                        self.at += 1;
                    } else {
                        return Some((from..self.at, None));
                    }
                }
                Some(_) => {}
            }
        }
        match quote {
            None => Some((from..len, None)),
            Some((_, open)) if open == from => {
                self.at = open + 1;
                Some((from..self.at, None))
            }
            Some((_, open)) => {
                self.at = open;
                Some((from..open, None))
            }
        }
    }
}
