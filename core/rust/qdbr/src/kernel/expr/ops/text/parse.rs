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

//! Text as numbers, as `Numbers` and `FastDoubleParser` read it. A function
//! returns `None` where its Java counterpart throws; what that means is the
//! caller's to decide.
//!
//! A UTF-8 text reads byte by byte: a character outside of ASCII is no part of
//! a number.

use crate::kernel::expr::ops::digits::{nearest, Float};
use crate::kernel::expr::ops::text::units::{first_eight, Units};

/// A type whose numbers a text spells in the grammar of Java's `Float` or
/// `Double`.
pub trait Parsed: Float + std::str::FromStr {
    const NAN: Self;
    /// The lower-case letter that may follow a number.
    const SUFFIX: u8;
}

impl Parsed for f64 {
    const NAN: Self = f64::NAN;
    const SUFFIX: u8 = b'd';
}

impl Parsed for f32 {
    const NAN: Self = f32::NAN;
    const SUFFIX: u8 = b'f';
}

/// The powers of ten up to that of the digits a `u64` always holds.
const POWERS: [u64; MAX_DIGITS + 1] = {
    let mut out = [1; MAX_DIGITS + 1];
    let mut at = 1;
    while at < out.len() {
        out[at] = out[at - 1] * 10;
        at += 1;
    }
    out
};

const fn each(byte: u8) -> u64 {
    u64::from_le_bytes([byte; 8])
}

/// The value of each of eight characters that is a digit, and more than 9 for
/// any other.
#[inline(always)]
fn digit_values(characters: u64) -> u64 {
    characters ^ each(b'0')
}

/// The high bit of each byte above 9; one may carry into those after it.
#[inline(always)]
fn above_nine(digits: u64) -> u64 {
    (digits.wrapping_add(each(0x7F - 9)) | digits) & each(0x80)
}

/// The number eight digits spell, the first in the lowest byte.
#[inline(always)]
fn number_of(digits: u64) -> u64 {
    // pairs of digits, then of pairs, then of fours
    let pairs = digits.wrapping_mul(10).wrapping_add(digits >> 8);
    const LOW: u64 = 0x0000_00FF_0000_00FF;
    let first = (pairs & LOW).wrapping_mul(100 + (1_000_000 << 32));
    let last = (pairs >> 16 & LOW).wrapping_mul(1 + (10_000 << 32));
    first.wrapping_add(last) >> 32
}

/// How many of eight characters are digits before the first that is none, and
/// the number they spell. The first character is the lowest byte.
#[inline(always)]
fn leading_digits(characters: u64) -> (usize, u64) {
    let digits = digit_values(characters);
    let count = above_nine(digits).trailing_zeros() / 8;
    // zeros before the digits, which take the place of the other characters
    (
        count as usize,
        number_of(digits.unbounded_shl(64 - 8 * count)),
    )
}

#[inline(always)]
fn digit<E: Units>(unit: E::Unit) -> Option<u64> {
    let digit = E::ascii(unit).wrapping_sub(b'0');
    (digit < 10).then_some(digit as u64)
}

/// The magnitude of an integer, at most `limit`, itself at most `2^63`.
/// `SEPARATED`: a `_` may stand between two digits.
#[inline(always)]
fn magnitude<E: Units, const SEPARATED: bool>(units: &[E::Unit], limit: u64) -> Option<u64> {
    let mut value = 0u64;
    let mut rest = units;
    let mut follows_digit = false;
    loop {
        let (count, number) = leading_digits(first_eight::<E>(rest));
        value = value.checked_mul(POWERS[count])?.checked_add(number)?;
        follows_digit |= count > 0;
        rest = &rest[count..];
        match rest.split_first() {
            None => return (follows_digit && value <= limit).then_some(value),
            Some(_) if count == 8 => {}
            Some((&unit, after)) if SEPARATED && follows_digit && E::ascii(unit) == b'_' => {
                follows_digit = false;
                rest = after;
            }
            _ => return None,
        }
    }
}

/// The integer whose magnitude is `magnitude`, up to `2^63` for a negative
/// one.
#[inline(always)]
fn signed(magnitude: u64, is_negative: bool) -> i64 {
    if is_negative {
        magnitude.wrapping_neg() as i64
    } else {
        magnitude as i64
    }
}

/// Whether `text` starts with `sign`, and what follows it.
#[inline(always)]
fn after_sign<E: Units>(text: &[E::Unit], sign: u8) -> (bool, &[E::Unit]) {
    match text.split_first() {
        Some((&first, rest)) if E::ascii(first) == sign => (true, rest),
        _ => (false, text),
    }
}

/// `Numbers.parseInt`. The least INT, which is NULL, parses.
#[inline]
pub fn int<E: Units>(text: &[E::Unit]) -> Option<i32> {
    let (is_negative, mut digits) = after_sign::<E>(text, b'-');
    if !is_negative {
        digits = after_sign::<E>(text, b'+').1;
    }
    let limit = i32::MAX as u64 + is_negative as u64;
    Some(signed(magnitude::<E, true>(digits, limit)?, is_negative) as i32)
}

/// `Numbers.parseLong`: an `L` may follow the digits, but no `+` precede them.
/// A number beyond the range of a LONG does not parse, though some of them
/// overflow to one in Java.
#[inline]
pub fn long<E: Units>(text: &[E::Unit]) -> Option<i64> {
    let (is_negative, mut digits) = after_sign::<E>(text, b'-');
    if let Some((&last, before)) = digits.split_last() {
        if E::ascii(last) | 0x20 == b'l' {
            digits = before;
        }
    }
    let limit = i64::MAX as u64 + is_negative as u64;
    Some(signed(magnitude::<E, true>(digits, limit)?, is_negative))
}

/// `Numbers.parseShort`: digits alone, after a `-`.
#[inline]
pub fn short<E: Units>(text: &[E::Unit]) -> Option<i16> {
    let (is_negative, digits) = after_sign::<E>(text, b'-');
    let limit = i16::MAX as u64 + is_negative as u64;
    Some(signed(magnitude::<E, false>(digits, limit)?, is_negative) as i16)
}

/// `SqlKeywords.isTrueKeyword`.
#[inline]
pub fn is_true<E: Units>(text: &[E::Unit]) -> bool {
    is_word::<E>(text, b"true", 0x20)
}

/// Whether `text` is `word`, each of its letters once `case` is added.
#[inline(always)]
fn is_word<E: Units>(text: &[E::Unit], word: &[u8], case: u8) -> bool {
    text.len() == word.len()
        && text
            .iter()
            .zip(word)
            .all(|(&unit, &letter)| E::ascii(unit) | case == letter)
}

/// `Numbers.parseDouble`, or the parse of a FLOAT: a number in the grammar of
/// Java's `Double.valueOf`, with spaces and control characters around it. A
/// number other than zero that rounds to zero or to infinity does not parse.
#[inline]
pub fn float<E: Units, F: Parsed>(text: &[E::Unit]) -> Option<F> {
    let is_space = |&unit: &E::Unit| E::ascii(unit) <= b' ';
    let start = text.iter().position(|unit| !is_space(unit))?;
    let end = text.iter().rposition(|unit| !is_space(unit))? + 1;
    let text = text.get(start..end)?;
    let sign = E::ascii(*text.first()?);
    let is_negative = sign == b'-';
    let number = &text[(is_negative | (sign == b'+')) as usize..];
    let magnitude = plain::<E>(number)
        .and_then(|(digits, fraction)| nearest(digits, -(fraction as i32), false));
    let magnitude: F = match magnitude {
        Some(magnitude) => magnitude,
        None => return any_spelling::<E, F>(number, is_negative),
    };
    Some(if is_negative {
        magnitude.negated()
    } else {
        magnitude
    })
}

/// [`float`] of a number in any spelling, after its sign.
#[inline(never)]
fn any_spelling<E: Units, F: Parsed>(number: &[E::Unit], is_negative: bool) -> Option<F> {
    let magnitude = match E::ascii(*number.first()?) {
        b'0' if number.get(1).is_some_and(|&x| E::ascii(x) | 0x20 == b'x') => {
            hexadecimal::<E, F>(&number[2..])
        }
        b'0'..=b'9' | b'.' => decimal::<E, F>(number),
        b'N' if is_word::<E>(number, b"NaN", 0) => return Some(F::NAN),
        b'I' if is_word::<E>(number, b"Infinity", 0) => {
            Some(F::of_bits((F::INFINITY as u64) << F::FRACTION_BITS))
        }
        _ => None,
    }?;
    Some(if is_negative {
        magnitude.negated()
    } else {
        magnitude
    })
}

/// The exponent after its letter and whatever follows it, or `None` when it
/// has no digit. An exponent too large for any number stays so.
#[inline(always)]
fn exponent<E: Units>(units: &[E::Unit]) -> Option<(i64, &[E::Unit])> {
    let (is_negative, mut rest) = after_sign::<E>(units, b'-');
    if !is_negative {
        rest = after_sign::<E>(rest, b'+').1;
    }
    let mut value = digit::<E>(*rest.first()?)? as i64;
    rest = &rest[1..];
    while let Some(digit) = rest.first().and_then(|&unit| digit::<E>(unit)) {
        // no text is long enough to make up for an exponent past the cap
        value = (value * 10 + digit as i64).min(1 << 40);
        rest = &rest[1..];
    }
    Some((if is_negative { -value } else { value }, rest))
}

/// Reads digits into `value`, which wraps around when they are many, and
/// returns what follows them.
#[inline(always)]
fn digits<'a, E: Units>(mut units: &'a [E::Unit], value: &mut u64) -> &'a [E::Unit] {
    loop {
        let (count, number) = leading_digits(first_eight::<E>(units));
        *value = value.wrapping_mul(POWERS[count]).wrapping_add(number);
        units = &units[count..];
        if count < 8 {
            return units;
        }
    }
}

/// The digits of `number` as one number, and how many of them follow the point,
/// of what most numbers are: up to eight digits, or up to [`MAX_DIGITS`] with a
/// point among the first eight characters, and nothing else. `None` for any
/// other. The length and the point tell where each block of digits lies, so the
/// blocks read side by side, and no branch asks how many digits follow the
/// eighth: numbers computed at random end at the 15th, the 16th or the 17th.
#[inline(always)]
fn plain<E: Units>(number: &[E::Unit]) -> Option<(u64, usize)> {
    let len = number.len();
    let first = first_eight::<E>(number);
    let count = above_nine(digit_values(first)).trailing_zeros() as usize / 8;
    let (digits, total) = if count == len {
        (first, len)
    } else if count < 8 && (first >> (8 * count)) as u8 == b'.' {
        // the characters after the point take its place
        let after = match number.get(1..).and_then(|number| number.first_chunk::<8>()) {
            Some(after) => u64::from_le_bytes(E::ascii_each(after)),
            None => first >> 8,
        };
        let before = (1 << (8 * count)) - 1;
        (first & before | after & !before, len - 1)
    } else {
        return None;
    };
    let fraction = total - count;
    let digits = digit_values(digits);
    if total <= 8 {
        let digits = digits.unbounded_shl(64 - 8 * total as u32);
        let is_number = total > 0 && above_nine(digits) == 0;
        return is_number.then_some((number_of(digits), fraction));
    }
    if total > MAX_DIGITS {
        return None;
    }
    // the digits after the first eight, up to eight of which are the last
    let rest = total - 8;
    let middle = last_digits::<E>(&number[..len - 8], rest.saturating_sub(8));
    let end = last_digits::<E>(number, rest.min(8));
    if above_nine(digits) | above_nine(middle) | above_nine(end) != 0 {
        return None;
    }
    let value = number_of(digits) * POWERS[rest] + number_of(middle) * POWERS[8] + number_of(end);
    Some((value, fraction))
}

/// The values of the last `count` characters of `units`, at most eight, behind
/// zeros. A text of fewer than eight characters has none.
#[inline(always)]
fn last_digits<E: Units>(units: &[E::Unit], count: usize) -> u64 {
    let characters = match units.last_chunk::<8>() {
        Some(last) => u64::from_le_bytes(E::ascii_each(last)),
        None => 0,
    };
    digit_values(characters) & u64::MAX.unbounded_shl(64 - 8 * count as u32)
}

/// The magnitude of a number of decimal digits.
#[inline(always)]
fn decimal<E: Units, F: Parsed>(number: &[E::Unit]) -> Option<F> {
    let mut value = 0;
    let mut rest = digits::<E>(number, &mut value);
    let mut count = number.len() - rest.len();
    let mut power = 0i64;
    if let Some((&point, fraction)) = rest.split_first() {
        if E::ascii(point) == b'.' {
            rest = digits::<E>(fraction, &mut value);
            power = -((fraction.len() - rest.len()) as i64);
            count += fraction.len() - rest.len();
        }
    }
    if count == 0 {
        return None;
    }
    let mantissa = &number[..number.len() - rest.len()];
    if let Some((&letter, after)) = rest.split_first() {
        if E::ascii(letter) | 0x20 == b'e' {
            let (exponent, after) = exponent::<E>(after)?;
            power += exponent;
            rest = after;
        }
    }
    if !is_suffix::<E>(rest, &[F::SUFFIX]) {
        return None;
    }
    // a value of more digits wrapped around, unless the first are zeros
    let (value, first_power, is_truncated) = if count > MAX_DIGITS {
        first_digits::<E>(mantissa, power)
    } else {
        (value, power, false)
    };
    if value == 0 {
        return Some(F::of_bits(0));
    }
    let value = match i32::try_from(first_power)
        .ok()
        .and_then(|power| nearest(value, power, is_truncated))
    {
        Some(value) => value,
        None => decimal_slowly::<E, F>(mantissa, power)?,
    };
    is_finite_nonzero(value).then_some(value)
}

/// The digits a `u64` always holds.
const MAX_DIGITS: usize = 19;

/// Whether `rest` is empty, or one of the `letters` in either case.
#[inline(always)]
fn is_suffix<E: Units>(rest: &[E::Unit], letters: &[u8]) -> bool {
    match rest {
        [] => true,
        [letter] => letters.contains(&(E::ascii(*letter) | 0x20)),
        _ => false,
    }
}

#[inline(always)]
fn is_finite_nonzero<F: Float>(value: F) -> bool {
    let bits = value.magnitude_bits();
    bits != 0 && bits < (F::INFINITY as u64) << F::FRACTION_BITS
}

/// The first [`MAX_DIGITS`] digits of `mantissa` that are no leading zeros,
/// the exponent of the last of them when that of the last digit is `power`,
/// and whether a digit after them is not zero.
fn first_digits<E: Units>(mantissa: &[E::Unit], power: i64) -> (u64, i64, bool) {
    let (mut value, mut count, mut dropped, mut is_truncated) = (0, 0, 0, false);
    for digit in mantissa.iter().filter_map(|&unit| digit::<E>(unit)) {
        if count == MAX_DIGITS {
            dropped += 1;
            is_truncated |= digit != 0;
        } else if value != 0 || digit != 0 {
            value = value * 10 + digit;
            count += 1;
        }
    }
    (value, power + dropped, is_truncated)
}

/// The number `mantissa * 10^power`, whose last digit has the exponent
/// `power`, by all of its digits, as the standard library reads them.
#[cold]
#[inline(never)]
fn decimal_slowly<E: Units, F: Parsed>(mantissa: &[E::Unit], power: i64) -> Option<F> {
    use std::io::Write;
    /// More digits than the middle of two values can have, 767.
    const ROOM: usize = 800;
    let mut text = [0; ROOM + 32];
    let (mut len, mut dropped, mut is_truncated) = (0, 0, false);
    for digit in mantissa.iter().filter_map(|&unit| digit::<E>(unit)) {
        if len == ROOM {
            dropped += 1;
            is_truncated |= digit != 0;
        } else if len > 0 || digit != 0 {
            text[len] = b'0' + digit as u8;
            len += 1;
        }
    }
    let mut power = power + dropped;
    if is_truncated {
        // the digits lie above those kept, but below the next number
        text[len] = b'1';
        len += 1;
        power -= 1;
    }
    let mut rest = &mut text[len..];
    let room = rest.len();
    write!(rest, "e{power}").ok()?;
    len += room - rest.len();
    std::str::from_utf8(&text[..len]).ok()?.parse().ok()
}

/// The magnitude of a number of hexadecimal digits, after its `0x`: digits, a
/// binary exponent, which it must have, and a suffix of either type.
#[cold]
fn hexadecimal<E: Units, F: Parsed>(number: &[E::Unit]) -> Option<F> {
    /// The digits a `u64` holds.
    const MAX_DIGITS: i32 = 16;
    let mut value = 0u64;
    // the digits from the first that is not zero, all of them, and those
    // after the point
    let (mut count, mut total, mut fraction) = (0, 0, 0i64);
    let mut has_point = false;
    let mut is_truncated = false;
    let mut rest = number;
    while let Some((&unit, after)) = rest.split_first() {
        let byte = E::ascii(unit);
        if let Some(digit) = (byte as char).to_digit(16) {
            total += 1;
            fraction += has_point as i64;
            if count == MAX_DIGITS {
                is_truncated |= digit != 0;
                fraction -= 1;
            } else if value != 0 || digit != 0 {
                value = value << 4 | digit as u64;
                count += 1;
            }
        } else if byte == b'.' && !has_point {
            has_point = true;
        } else {
            break;
        }
        rest = after;
    }
    let (&letter, after) = rest.split_first()?;
    if total == 0 || E::ascii(letter) | 0x20 != b'p' {
        return None;
    }
    let (power, rest) = exponent::<E>(after)?;
    if !is_suffix::<E>(rest, b"df") {
        return None;
    }
    if value == 0 {
        return Some(F::of_bits(0));
    }
    let power = power - 4 * fraction;
    let rounded = of_binary::<F>(value, power, is_truncated);
    // Java multiplies such a number by a power of two and does not look
    // whether that overflows
    let is_product =
        value < 1 << 53 && !is_truncated && (1 - F::BIAS as i64..=F::BIAS as i64).contains(&power);
    (is_product || is_finite_nonzero(rounded)).then_some(rounded)
}

/// `value * 2^power`, rounded to the nearest value, and to the even one of two
/// as near. `is_truncated`: the number lies above `value`, but below the next.
fn of_binary<F: Float>(value: u64, power: i64, is_truncated: bool) -> F {
    let zeros = value.leading_zeros();
    let value = value << zeros;
    let infinity = (F::INFINITY as u64) << F::FRACTION_BITS;
    // the biased exponent of the first bit
    let biased = power - zeros as i64 + 63 + F::BIAS as i64;
    if biased >= F::INFINITY as i64 {
        return F::of_bits(infinity);
    }
    // a subnormal value has fewer bits
    let shift = (63 - F::FRACTION_BITS) as i64 + (1 - biased).max(0);
    if shift > 64 {
        return F::of_bits(0);
    }
    let kept = value.checked_shr(shift as u32).unwrap_or(0);
    let half = 1 << (shift - 1);
    let dropped = value & (half | (half - 1));
    let is_up = dropped > half || dropped == half && (is_truncated || kept & 1 != 0);
    // the first bit of a normal value, and a carry, add to the exponent
    let bits = ((biased.max(1) - 1) as u64) << F::FRACTION_BITS;
    F::of_bits(bits + kept + is_up as u64)
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::kernel::expr::view::{Utf16, Utf8};
    use rand::rngs::StdRng;
    use rand::{RngExt, SeedableRng};
    use std::fmt::Debug;

    fn utf16(text: &str) -> Vec<[u8; 2]> {
        text.encode_utf16().map(u16::to_le_bytes).collect()
    }

    /// Asserts that `text` reads as `expected` in both encodings.
    fn check<T: PartialEq + Debug>(
        text: &str,
        expected: Option<T>,
        utf8: impl Fn(&[u8]) -> Option<T>,
        units: impl Fn(&[[u8; 2]]) -> Option<T>,
    ) {
        assert_eq!(utf8(text.as_bytes()), expected, "{text:?}");
        assert_eq!(units(&utf16(text)), expected, "{text:?}");
    }

    #[test]
    fn digits_read_eight_at_a_time() {
        let check = |text: &[u8]| {
            let window = &text[..text.len().min(8)];
            let count = window
                .iter()
                .take_while(|byte| byte.is_ascii_digit())
                .count();
            let digits = std::str::from_utf8(&window[..count]).unwrap();
            let expected = (count, digits.parse().unwrap_or(0));
            let units: Vec<[u8; 2]> = text.iter().map(|&byte| [byte, 0]).collect();
            assert_eq!(
                leading_digits(first_eight::<Utf8>(text)),
                expected,
                "{text:?}"
            );
            assert_eq!(
                leading_digits(first_eight::<Utf16>(&units)),
                expected,
                "{text:?}"
            );
            // a unit whose low byte alone is a digit is none
            for at in 0..count {
                let mut units = units.clone();
                units[at][1] = 1;
                let (found, _) = leading_digits(first_eight::<Utf16>(&units));
                assert_eq!(found, at, "{units:?}");
            }
        };
        let mut rng = StdRng::seed_from_u64(crate::kernel::test_seed());
        for len in 0..=10 {
            for number in [
                0,
                1,
                9_999_999_999,
                1_234_567_890,
                rng.random_range(0..10_000_000_000u64),
            ] {
                let digits = format!("{number:010}").into_bytes();
                check(&digits[10 - len..]);
                for at in 0..len {
                    for byte in 0..=u8::MAX {
                        let mut text = digits[10 - len..].to_vec();
                        text[at] = byte;
                        check(&text);
                    }
                }
            }
        }
    }

    #[test]
    fn integers_read_as_java_reads_them() {
        let int = |text, expected| check(text, expected, int::<Utf8>, int::<Utf16>);
        let long = |text, expected| check(text, expected, long::<Utf8>, long::<Utf16>);
        let short = |text, expected| check(text, expected, short::<Utf8>, short::<Utf16>);
        for (text, value) in [
            ("0", Some(0i64)),
            ("-0", Some(0)),
            ("7", Some(7)),
            ("-42", Some(-42)),
            ("00000000000000000000000012", Some(12)),
            ("32767", Some(32_767)),
            ("-32768", Some(-32_768)),
            ("", None),
            ("-", None),
            ("+", None),
            ("--1", None),
            (" 1", None),
            ("1 ", None),
            ("1.0", None),
            ("1a", None),
            ("\u{661}", None),
            ("1\u{ff11}", None),
            ("1\u{131}", None),
        ] {
            int(text, value.map(|v| v as i32));
            long(text, value);
            short(text, value.map(|v| v as i16));
        }
        for (text, value) in [
            ("1_000", Some(1_000i64)),
            ("-12_345_678_9", Some(-123_456_789)),
            ("12345678_9", Some(123_456_789)),
            ("_1", None),
            ("1_", None),
            ("12345678_", None),
            ("1__0", None),
            ("-_1", None),
            ("_", None),
        ] {
            int(text, value.map(|v| v as i32));
            long(text, value);
            short(text, None);
        }
        for text in ["32768", "-32769", "65536", "99999999999999999999"] {
            short(text, None);
        }
        for (text, value) in [
            ("+5", Some(5)),
            ("+-5", None),
            ("-+5", None),
            ("2147483647", Some(i32::MAX)),
            ("-2147483647", Some(-i32::MAX)),
            ("-2147483648", Some(i32::MIN)),
            ("2147483648", None),
            ("-2147483649", None),
            ("4294967296", None),
            ("100000000000000000000000", None),
            ("5L", None),
        ] {
            int(text, value);
        }
        for (text, value) in [
            ("+5", None),
            ("5L", Some(5)),
            ("-5l", Some(-5)),
            ("L", None),
            ("-l", None),
            ("5LL", None),
            ("5_L", None),
            ("5L5", None),
            ("9223372036854775807", Some(i64::MAX)),
            ("9_223_372_036_854_775_807L", Some(i64::MAX)),
            ("-9223372036854775808", Some(i64::MIN)),
            ("9223372036854775808", None),
            ("-9223372036854775809", None),
            // Java overflows to 2053255926290448384
            ("20500000000000000000", None),
            ("18446744073709551617", None),
        ] {
            long(text, value);
        }
    }

    #[test]
    fn true_is_a_word_in_any_case() {
        for (text, expected) in [
            ("true", true),
            ("TrUE", true),
            ("true ", false),
            ("t", false),
            ("", false),
            // these have the bits of a letter in another case
            ("\u{14}rue", false),
            ("tr\u{155}e", false),
        ] {
            assert_eq!(is_true::<Utf8>(text.as_bytes()), expected, "{text:?}");
            assert_eq!(is_true::<Utf16>(&utf16(text)), expected, "{text:?}");
        }
    }

    fn double(text: &str, expected: Option<f64>) {
        let bits = |value: Option<f64>| value.map(f64::to_bits);
        check(
            text,
            bits(expected),
            |text| bits(float::<Utf8, f64>(text)),
            |text| bits(float::<Utf16, f64>(text)),
        );
    }

    fn single(text: &str, expected: Option<f32>) {
        let bits = |value: Option<f32>| value.map(f32::to_bits);
        check(
            text,
            bits(expected),
            |text| bits(float::<Utf8, f32>(text)),
            |text| bits(float::<Utf16, f32>(text)),
        );
    }

    /// Numbers of every length with a point at every place, and with any other
    /// character at every place.
    #[test]
    fn digits_and_a_point_read_at_any_length() {
        let mut rng = StdRng::seed_from_u64(crate::kernel::test_seed());
        for len in 0..=24 {
            for point in 0..=len {
                let digit = |_| char::from(b'0' + rng.random_range(0..10u8));
                let mut text: Vec<char> = (0..len).map(digit).collect();
                if point < len {
                    text[point] = '.';
                }
                let number: String = text.iter().collect();
                let expected = number.parse::<f64>().ok();
                double(&number, expected);
                double(&format!("-{number}"), expected.map(|value| -value));
                single(&number, number.parse().ok());
                for at in 0..len {
                    // the characters around the digits, and one whose low byte is
                    // a digit
                    for other in ['/', ':', '_', '-', '\u{7f}', '\u{131}'] {
                        let mut text = text.clone();
                        text[at] = other;
                        let text: String = text.iter().collect();
                        let is_sign = other == '-' && at == 0;
                        double(&text, text.parse().ok().filter(|_| is_sign));
                    }
                    if at != point && point < len {
                        let mut text = text.clone();
                        text[at] = '.';
                        double(&text.iter().collect::<String>(), None);
                    }
                }
            }
        }
    }

    #[test]
    fn doubles_read_in_the_grammar_of_java() {
        for (text, expected) in [
            ("0", Some(0.0)),
            ("-0", Some(-0.0)),
            ("+1", Some(1.0)),
            ("1.", Some(1.0)),
            (".5", Some(0.5)),
            ("00012.50", Some(12.5)),
            ("1e3", Some(1e3)),
            ("1.5E+3", Some(1.5e3)),
            ("15e-1", Some(1.5)),
            (" \t\n1.5\r ", Some(1.5)),
            ("\u{0}1\u{1f}", Some(1.0)),
            ("1d", Some(1.0)),
            ("1.5D ", Some(1.5)),
            ("0e99999999999999999999", Some(0.0)),
            ("0.0000000000000000000000000000000001e34", Some(1.0)),
            ("10000000000000000000000000000000000e-34", Some(1.0)),
            ("1.7976931348623157e308", Some(f64::MAX)),
            ("4.9e-324", Some(5e-324)),
            ("NaN", Some(f64::NAN)),
            ("-NaN", Some(f64::NAN)),
            (" Infinity ", Some(f64::INFINITY)),
            ("-Infinity", Some(f64::NEG_INFINITY)),
            ("0x1p4", Some(16.0)),
            ("-0X1.8P1", Some(-3.0)),
            ("0x.8p0", Some(0.5)),
            ("0xAp0f", Some(10.0)),
            ("0xap0D", Some(10.0)),
            ("0x0p0", Some(0.0)),
            // Java rounds these as it reads them, and looks at the result
            ("0x1.fffffffffffff8p1023", None),
            ("0x1p1024", None),
            ("0x1p-1074", Some(5e-324)),
            ("0x1p-1075", None),
            ("0x1.8p-1075", Some(5e-324)),
            ("0x1.00000000000008p0", Some(1.0)),
            ("0x1.00000000000008000000001p0", Some(1.0000000000000002)),
            // and these not, as their exponent is that of a value
            ("0x1fp1023", Some(f64::INFINITY)),
            ("0x1p4294967296", None),
            ("", None),
            (" ", None),
            ("-", None),
            ("- 1", None),
            (".", None),
            ("e5", None),
            (".e5", None),
            ("1e", None),
            ("1e+", None),
            ("1e5.5", None),
            ("1..5", None),
            ("1.5.", None),
            ("1 5", None),
            ("1f", None),
            ("1dd", None),
            ("1d5", None),
            ("1_000", None),
            ("nan", None),
            ("NaN1", None),
            ("Infinityd", None),
            ("infinity", None),
            ("Inf", None),
            ("0x1", None),
            ("0xp1", None),
            ("0x1.p", None),
            ("0x1..1p1", None),
            ("0x", None),
            ("1e400", None),
            ("1e-400", None),
            ("1.8e308", None),
            ("2e-324", None),
            ("1\u{ff11}", None),
            ("\u{a0}1", None),
        ] {
            double(text, expected);
        }
    }

    #[test]
    fn floats_read_in_the_grammar_of_java() {
        for (text, expected) in [
            ("0", Some(0.0)),
            ("1.5f", Some(1.5)),
            ("1.5F", Some(1.5)),
            ("1.5d", None),
            ("0x1.8p0d", Some(1.5)),
            ("3.4028235e38", Some(f32::MAX)),
            ("3.4028236e38", None),
            ("1.4e-45", Some(1e-45)),
            ("1e-46", None),
            ("16777217", Some(16_777_216.0)),
            // rounding to a DOUBLE first would lose the last digit
            ("16777217.0000000000000000001", Some(16_777_218.0)),
            ("0x1.000001p0", Some(1.0)),
            ("0x1.0000010001p0", Some(1.000_000_1)),
            ("0x1fp127", Some(f32::INFINITY)),
            ("0x1p128", None),
            ("0x1p-149", Some(1e-45)),
            ("0x1p-150", None),
            ("-NaN", Some(f32::NAN)),
        ] {
            single(text, expected);
        }
    }

    #[test]
    fn a_number_of_many_digits_rounds_once() {
        // the middle of 1 and the next DOUBLE, 1 + 2^-53, and numbers beside
        // it whose first difference is far away
        let middle = "1.00000000000000011102230246251565404236316680908203125";
        for zeros in [0, 20, 700, 800, 5_000] {
            let zeros = "0".repeat(zeros);
            double(&format!("{middle}{zeros}"), Some(1.0));
            double(&format!("{middle}{zeros}1"), Some(1.0 + f64::EPSILON));
            double(
                &format!("{}4{zeros}9", &middle[..middle.len() - 1]),
                Some(1.0),
            );
            double(&format!("0{zeros}{middle}"), Some(1.0));
            double(&format!("{zeros}1{zeros}e-{}", zeros.len()), Some(1.0));
        }
        let mut random = StdRng::seed_from_u64(0x5EED);
        for _ in 0..50_000 {
            let mut text = String::new();
            for _ in 0..random.random_range(1..40) {
                text.push((b'0' + random.random_range(0..10)) as char);
            }
            let point = random.random_range(0..=text.len());
            text.insert(point, '.');
            let is_zero = !text.contains(|c| matches!(c, '1'..='9'));
            text += &format!("e{}", random.random_range(-60..60));
            let value: f64 = text.parse().unwrap();
            double(&text, Some(value));
            let value: f32 = text.parse().unwrap();
            single(
                &text,
                Some(value).filter(|&v| v.is_finite() && (is_zero || v != 0.0)),
            );
        }
    }

    #[test]
    fn hexadecimal_digits_round_once() {
        let mut random = StdRng::seed_from_u64(0x5EED);
        for _ in 0..100_000 {
            // the standard library rounds an integer of 128 bits once
            let digits = random.random::<u128>() >> random.random_range(0..127);
            let power = random.random_range(-1_100i32..900);
            let (value, scale) = if power < -900 {
                (digits as f64 * 2f64.powi(-900), 2f64.powi(power + 900))
            } else {
                (digits as f64, 2f64.powi(power))
            };
            let expected = value * scale;
            if !expected.is_normal() || digits == 0 {
                continue;
            }
            double(&format!("0x{digits:X}p{power}"), Some(expected));
        }
    }
}
