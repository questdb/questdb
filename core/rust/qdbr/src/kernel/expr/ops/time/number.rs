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

//! The numbers inside of a text, as the parsers of Java's `Numbers` read
//! them, with what they let pass: a sign, `_` between digits, and sums that
//! wrap without the parser noticing.
//!
//! The parsers take a text of either encoding. They read a VARCHAR byte by
//! byte, as Java does through `asAsciiCharSequence`: all they accept is
//! ASCII.

use std::simd::cmp::SimdOrd;
use std::simd::num::SimdUint;
use std::simd::Simd;

/// The units of a text: the UTF-16 characters of a STRING, or the bytes of a
/// VARCHAR.
pub trait Chars: Copy {
    fn len(self) -> usize;

    /// The unit at `index`, which is less than [`Chars::len`].
    fn at(self, index: usize) -> u16;

    fn part(self, from: usize, to: usize) -> Self;

    /// The `N` units from `from` on, those of ASCII as they are, any other as
    /// more than 0x7F.
    fn ascii<const N: usize>(self, from: usize) -> Option<[u8; N]>;

    /// The unit at `index`, or 0 past the end, which no parser accepts.
    #[inline(always)]
    fn get(self, index: usize) -> u16 {
        if index < self.len() {
            self.at(index)
        } else {
            0
        }
    }
}

impl Chars for &[u8] {
    #[inline(always)]
    fn len(self) -> usize {
        self.len()
    }

    #[inline(always)]
    fn at(self, index: usize) -> u16 {
        // a byte that is no ASCII extends its sign, as a cast from Java's
        self[index] as i8 as u16
    }

    #[inline(always)]
    fn part(self, from: usize, to: usize) -> Self {
        &self[from..to]
    }

    #[inline(always)]
    fn ascii<const N: usize>(self, from: usize) -> Option<[u8; N]> {
        self.get(from..)?.first_chunk().copied()
    }
}

impl Chars for &[[u8; 2]] {
    #[inline(always)]
    fn len(self) -> usize {
        self.len()
    }

    #[inline(always)]
    fn at(self, index: usize) -> u16 {
        u16::from_le_bytes(self[index])
    }

    #[inline(always)]
    fn part(self, from: usize, to: usize) -> Self {
        &self[from..to]
    }

    #[inline(always)]
    fn ascii<const N: usize>(self, from: usize) -> Option<[u8; N]> {
        let units = self.get(from..)?.first_chunk::<N>()?;
        let units = Simd::from_array(units.map(u16::from_le_bytes));
        Some(units.simd_min(Simd::splat(0xFF)).cast().to_array())
    }
}

/// Whether the unit is the ASCII character `c`.
#[inline(always)]
pub fn is(unit: u16, c: u8) -> bool {
    unit == c as u16
}

/// The digit a unit is.
#[inline(always)]
pub fn digit(unit: u16) -> Option<i32> {
    let digit = unit.wrapping_sub(b'0' as u16);
    (digit < 10).then_some(digit as i32)
}

/// `Numbers.parseInt`.
#[inline]
pub fn parse_int(text: impl Chars) -> Option<i32> {
    let is_negative = is(text.get(0), b'-');
    let mut value = 0i32;
    let mut has_digit = false;
    for index in (is_negative || is(text.get(0), b'+')) as usize..text.len() {
        let unit = text.at(index);
        if is(unit, b'_') {
            if !has_digit {
                return None;
            }
            has_digit = false;
            continue;
        }
        // Java counts down, as there is one more negative number
        value = value.checked_mul(10)?.checked_sub(digit(unit)?)?;
        has_digit = true;
    }
    if !has_digit {
        None
    } else if is_negative {
        Some(value)
    } else {
        value.checked_neg()
    }
}

/// `Numbers.parseLong`, which takes an `l` at the end, DEL for a `_`, and a
/// number whose sum wraps past the digit before, when it wraps downwards.
#[inline]
pub fn parse_long(text: impl Chars) -> Option<i64> {
    let is_negative = is(text.get(0), b'-');
    let len = text.len();
    let mut value = 0i64;
    let mut has_digit = false;
    for index in is_negative as usize..len {
        let unit = text.at(index);
        if let Some(digit) = digit(unit) {
            let next = value.wrapping_mul(10).wrapping_sub(digit as i64);
            if next > value {
                return None;
            }
            value = next;
            has_digit = true;
        } else if is(unit | 32, b'l') {
            if index == 0 || index + 1 < len {
                return None;
            }
        } else if is(unit | 32, 127) {
            if !has_digit {
                return None;
            }
            has_digit = false;
        } else {
            return None;
        }
    }
    if !has_digit {
        None
    } else if is_negative {
        Some(value)
    } else {
        value.checked_neg()
    }
}

/// The number at the start of `text`, up to the first unit that is no digit,
/// and its length with its sign, as `parseIntSafely` and its variants read it:
/// the number negated unless it has a sign.
#[inline(always)]
fn leading(text: impl Chars) -> Option<(i32, usize, bool)> {
    let is_negative = is(text.get(0), b'-');
    let from = is_negative as usize;
    let mut value = 0i32;
    let mut index = from;
    while index < text.len() {
        let Some(digit) = digit(text.at(index)) else {
            break;
        };
        let next = value.wrapping_mul(10).wrapping_sub(digit);
        if next > value {
            return None;
        }
        value = next;
        index += 1;
    }
    (index > from).then_some((value, index, is_negative))
}

/// `Numbers.parseIntSafely`: the number at the start of `text`, and its
/// length.
#[inline]
pub fn parse_leading_int(text: impl Chars) -> Option<(i32, usize)> {
    let (value, len, is_negative) = leading(text)?;
    let value = if is_negative {
        value
    } else {
        value.checked_neg()?
    };
    Some((value, len))
}

/// The fraction at the start of `text`, of up to `DIGITS` digits with its
/// sign, in units of its last digit, and its length: `parseInt000Greedy`,
/// `parseLong000000Greedy` and `parseNanosAsMicrosGreedy`.
#[inline]
pub fn parse_leading_fraction<const DIGITS: usize>(text: impl Chars) -> Option<(i32, usize)> {
    let (mut value, len, is_negative) = leading(text)?;
    if len > DIGITS || (value == i32::MIN && !is_negative) {
        return None;
    }
    for _ in len..DIGITS {
        value = value.wrapping_mul(10);
    }
    let value = if is_negative {
        value
    } else {
        value.wrapping_neg()
    };
    Some((value, len))
}
