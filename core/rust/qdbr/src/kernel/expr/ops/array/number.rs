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

//! DOUBLE elements as text: how `Numbers.append` prints one, and how
//! `Numbers.parseDouble` reads one.

use crate::kernel::expr::ops::digits::{shortest, Decimal};

/// The most characters of a number: a sign, 17 digits, a point and `E-308`.
pub const MAX_LEN: usize = 24;

/// The characters of a number.
struct Text {
    bytes: [u8; MAX_LEN],
    len: usize,
}

impl Text {
    #[inline]
    fn put(&mut self, byte: u8) {
        if let Some(slot) = self.bytes.get_mut(self.len) {
            *slot = byte;
            self.len += 1;
        }
    }

    fn put_all(&mut self, bytes: &[u8]) {
        bytes.iter().for_each(|&byte| self.put(byte));
    }
}

/// Calls `put` with the characters of `value`, finite, as `Numbers.append`
/// prints them: the shortest digits that read as the value, with an exponent
/// when the value is less than 0.001, or 10_000_000 and more.
#[inline]
pub fn print(value: f64, put: impl FnMut(u8)) {
    let mut text = Text { bytes: [0; MAX_LEN], len: 0 };
    if value.is_sign_negative() {
        text.put(b'-');
    }
    match shortest(value) {
        Decimal { digits: 0, .. } => text.put_all(b"0.0"),
        Decimal { digits, exponent } => print_digits(digits, exponent, &mut text),
    }
    let bytes = text.bytes.get(..text.len).unwrap_or_default();
    bytes.iter().copied().for_each(put);
}

fn print_digits(digits: u64, exponent: i32, out: &mut Text) {
    let mut buffer = [0u8; 20];
    let mut start = buffer.len();
    let mut rest = digits;
    while rest != 0 && start > 0 {
        start -= 1;
        buffer[start] = b'0' + (rest % 10) as u8;
        rest /= 10;
    }
    let digits = &buffer[start..];
    // the value is 0.digits * 10^point
    let point = exponent + digits.len() as i32;
    match point {
        1..8 => {
            let whole = point as usize;
            if digits.len() <= whole {
                out.put_all(digits);
                (digits.len()..whole).for_each(|_| out.put(b'0'));
                out.put_all(b".0");
            } else {
                let (whole, fraction) = digits.split_at(whole);
                out.put_all(whole);
                out.put(b'.');
                out.put_all(fraction);
            }
        }
        -2..=0 => {
            out.put_all(b"0.");
            (0..-point).for_each(|_| out.put(b'0'));
            out.put_all(digits);
        }
        _ => {
            let (first, fraction) = digits.split_at(1);
            out.put_all(first);
            out.put(b'.');
            out.put_all(if fraction.is_empty() { b"0" } else { fraction });
            out.put(b'E');
            let exponent = point - 1;
            if exponent < 0 {
                out.put(b'-');
            }
            let exponent = exponent.unsigned_abs();
            if exponent >= 100 {
                out.put(b'0' + (exponent / 100) as u8);
            }
            if exponent >= 10 {
                out.put(b'0' + (exponent / 10 % 10) as u8);
            }
            out.put(b'0' + (exponent % 10) as u8);
        }
    }
}

/// One character of a UTF-16 text.
pub type Unit = [u8; 2];

/// The unit as ASCII, or a byte no number holds.
#[inline(always)]
fn ascii(unit: &Unit) -> u8 {
    match *unit {
        [byte, 0] => byte,
        _ => 0xFF,
    }
}

/// `Numbers.parseDouble`: a number in the grammar of Java's `Double.valueOf`,
/// or `None`. A number other than zero that rounds to zero or to infinity is
/// none.
pub fn parse(text: &[Unit]) -> Option<f64> {
    let is_space = |unit: &Unit| u16::from_le_bytes(*unit) <= b' ' as u16;
    let start = text.iter().position(|unit| !is_space(unit))?;
    let end = text.iter().rposition(|unit| !is_space(unit))? + 1;
    let mut text = text.get(start..end)?;
    let is_negative = ascii(text.first()?) == b'-';
    if is_negative || ascii(text.first()?) == b'+' {
        text = &text[1..];
    }
    let value = match (ascii(text.first()?), text.get(1).map(ascii)) {
        (b'N', _) => return is_word(text, b"NaN").then_some(f64::NAN),
        (b'I', _) => is_word(text, b"Infinity").then_some(f64::INFINITY)?,
        (b'0', Some(b'x' | b'X')) => parse_hex(&text[2..])?,
        _ => parse_decimal(text)?,
    };
    Some(if is_negative { -value } else { value })
}

fn is_word(text: &[Unit], word: &[u8]) -> bool {
    text.iter().map(ascii).eq(word.iter().copied())
}

/// The exponent at the start of `text`, past its letter, and what follows.
fn parse_exponent(text: &[Unit]) -> Option<(i64, &[Unit])> {
    // no text has as many digits as this exponent shifts
    const MAX: i64 = 1 << 40;
    let is_negative = ascii(text.first()?) == b'-';
    let digits = if is_negative || ascii(text.first()?) == b'+' {
        &text[1..]
    } else {
        text
    };
    let mut value = 0i64;
    let mut count = 0;
    for byte in digits.iter().map(ascii).take_while(u8::is_ascii_digit) {
        value = (value * 10 + (byte - b'0') as i64).min(MAX);
        count += 1;
    }
    if count == 0 {
        return None;
    }
    Some((if is_negative { -value } else { value }, &digits[count..]))
}

/// The digits of a number that count: the last ones of a longer number only
/// tell whether it lies past the middle of two DOUBLEs, which end within 767
/// digits.
const MAX_DIGITS: usize = 770;

/// A magnitude `digits [. digits] [e exponent] [d]`.
fn parse_decimal(text: &[Unit]) -> Option<f64> {
    // the digits, one more for those left out, and the exponent
    let mut buffer = [0u8; MAX_DIGITS + 32];
    let mut len = 0;
    let (mut exponent, mut count) = (0i64, 0usize);
    let (mut has_point, mut has_more) = (false, false);
    let mut at = 0;
    while let Some(byte) = text.get(at).map(ascii) {
        match byte {
            b'0'..=b'9' => {
                count += 1;
                exponent -= has_point as i64;
                if len == MAX_DIGITS {
                    has_more |= byte != b'0';
                    exponent += 1;
                } else if len > 0 || byte != b'0' {
                    buffer[len] = byte;
                    len += 1;
                }
            }
            b'.' if !has_point => has_point = true,
            _ => break,
        }
        at += 1;
    }
    let mut rest = text.get(at..)?;
    if count == 0 {
        return None;
    }
    if let Some(b'e' | b'E') = rest.first().map(ascii) {
        let (value, after) = parse_exponent(&rest[1..])?;
        exponent += value;
        rest = after;
    }
    if !matches!(rest, [] | [[b'd' | b'D', 0]]) {
        return None;
    }
    if len == 0 {
        return Some(0.0);
    }
    if has_more {
        buffer[len] = b'1';
        len += 1;
        exponent -= 1;
    }
    let mut tail = Text { bytes: [0; MAX_LEN], len: 0 };
    tail.put(b'e');
    if exponent < 0 {
        tail.put(b'-');
    }
    let mut unit = 1_000_000_000_000_000u64;
    while unit != 0 {
        tail.put(b'0' + (exponent.unsigned_abs() / unit % 10) as u8);
        unit /= 10;
    }
    let end = len + tail.len;
    buffer
        .get_mut(len..end)?
        .copy_from_slice(&tail.bytes[..tail.len]);
    let value: f64 = std::str::from_utf8(buffer.get(..end)?).ok()?.parse().ok()?;
    (value.is_finite() && value != 0.0).then_some(value)
}

/// A magnitude `digits [. digits] p exponent [d]` in base 16, past its `0x`.
fn parse_hex(text: &[Unit]) -> Option<f64> {
    let (mut mantissa, mut exponent, mut count) = (0u64, 0i64, 0usize);
    let (mut has_point, mut has_more) = (false, false);
    let mut at = 0;
    while let Some(byte) = text.get(at).map(ascii) {
        if let Some(digit) = (byte as char).to_digit(16) {
            count += 1;
            exponent -= 4 * has_point as i64;
            if mantissa >> 60 == 0 {
                mantissa = mantissa << 4 | digit as u64;
            } else {
                has_more |= digit != 0;
                exponent += 4;
            }
        } else if byte == b'.' && !has_point {
            has_point = true;
        } else {
            break;
        }
        at += 1;
    }
    let rest = text.get(at..)?;
    if count == 0 || !matches!(rest.first().map(ascii), Some(b'p' | b'P')) {
        return None;
    }
    let (value, rest) = parse_exponent(&rest[1..])?;
    if !matches!(rest, [] | [[b'd' | b'D' | b'f' | b'F', 0]]) {
        return None;
    }
    if mantissa == 0 {
        return Some(0.0);
    }
    round(mantissa, exponent + value, has_more)
}

/// `mantissa * 2^exponent`, and more when `has_more`, to the closest DOUBLE, or
/// to the even one of two; `None` for one that rounds to zero or to infinity.
fn round(mantissa: u64, exponent: i64, has_more: bool) -> Option<f64> {
    let zeros = mantissa.leading_zeros();
    let mantissa = mantissa << zeros;
    // the value is 1.x * 2^power
    let power = exponent + 63 - zeros as i64;
    if !(-1075..=1023).contains(&power) {
        return None;
    }
    // a subnormal value has fewer bits
    let bits = (power + 1075).min(53) as u32;
    let (kept, half, rest) = if bits == 0 {
        (0, mantissa >> 63 != 0, mantissa << 1 != 0)
    } else {
        (
            mantissa >> (64 - bits),
            mantissa << bits >> 63 != 0,
            mantissa << bits << 1 != 0,
        )
    };
    let up = half && (rest || has_more || kept & 1 != 0);
    let magnitude = kept + up as u64;
    // the first bit of a normal value adds one to the biased exponent
    let biased = (power + 1022).max(0) as u64;
    let value = f64::from_bits((biased << 52) + magnitude);
    (value.is_finite() && value != 0.0).then_some(value)
}

#[cfg(test)]
mod tests {
    use super::*;

    fn printed(value: f64) -> String {
        let mut out = String::new();
        print(value, |byte| out.push(byte as char));
        out
    }

    fn parsed(text: &str) -> Option<f64> {
        let units: Vec<Unit> = text.encode_utf16().map(u16::to_le_bytes).collect();
        parse(&units)
    }

    #[test]
    fn prints_as_the_documentation_of_append_says() {
        for (value, text) in [
            (0.0, "0.0"),
            (-0.0, "-0.0"),
            (1.0, "1.0"),
            (-12.5, "-12.5"),
            (100.0, "100.0"),
            (1_234_567.0, "1234567.0"),
            (9_999_999.0, "9999999.0"),
            (10_000_000.0, "1.0E7"),
            (12_345_678.0, "1.2345678E7"),
            (0.1, "0.1"),
            (0.01, "0.01"),
            (0.001, "0.001"),
            (0.0001, "1.0E-4"),
            (0.000_123, "1.23E-4"),
            (0.001_23, "0.00123"),
            (f64::MAX, "1.7976931348623157E308"),
            (f64::MIN_POSITIVE, "2.2250738585072014E-308"),
            // `Double.toString` prints 4.9E-324, with a digit more than it needs
            (5e-324, "5.0E-324"),
            (1.0 / 3.0, "0.3333333333333333"),
        ] {
            assert_eq!(printed(value), text);
        }
    }

    #[test]
    fn every_printed_number_reads_as_the_value() {
        let mut bits = 0x9E37_79B9_7F4A_7C15u64;
        for _ in 0..20_000 {
            bits ^= bits << 13;
            bits ^= bits >> 7;
            bits ^= bits << 17;
            let value = f64::from_bits(bits);
            if value.is_finite() {
                let text = printed(value);
                assert!(text.len() <= MAX_LEN, "{text}");
                assert_eq!(parsed(&text).map(f64::to_bits), Some(bits), "{text}");
            }
        }
    }

    #[test]
    fn reads_the_grammar_of_java() {
        let long = format!("1{}", "0".repeat(1_000));
        let digits = "9007199254740993".to_owned() + &"0".repeat(900) + "1";
        for (text, value) in [
            ("1", Some(1.0)),
            (" \t+1.5e2 ", Some(150.0)),
            ("-1.", Some(-1.0)),
            (".5", Some(0.5)),
            ("5e-1D", Some(0.5)),
            ("0", Some(0.0)),
            ("0e400", Some(0.0)),
            ("0x1p4", Some(16.0)),
            ("0x.8p0f", Some(0.5)),
            ("0X1.8P1d", Some(3.0)),
            ("0x1p-1074", Some(5e-324)),
            ("0x1.8p-1075", Some(5e-324)),
            ("0x1p-1075", None),
            ("0x1.fffffffffffff8p1023", None),
            ("0x1.fffffffffffff7p1023", Some(f64::MAX)),
            ("0x20000000000001p0", Some(9_007_199_254_740_992.0)),
            ("0x20000000000003p0", Some(9_007_199_254_740_996.0)),
            (
                "0x20000000000001000000001p0",
                Some(9_007_199_254_740_994.0 * 68_719_476_736.0),
            ),
            ("Infinity", Some(f64::INFINITY)),
            ("-Infinity", Some(f64::NEG_INFINITY)),
            (&format!("{long}e-1000"), Some(1.0)),
            (&format!("{digits}e-901"), Some(9_007_199_254_740_994.0)),
            ("1e309", None),
            ("1e-400", None),
            ("", None),
            (" ", None),
            ("+", None),
            (".", None),
            ("1f", None),
            ("1e", None),
            ("1e+", None),
            ("1 2", None),
            ("1.2.3", None),
            ("0x1", None),
            ("0xp1", None),
            ("nan", None),
            ("infinity", None),
            ("\u{661}", None),
        ] {
            assert_eq!(parsed(text), value, "{text}");
        }
        assert!(parsed("NaN").is_some_and(f64::is_nan));
        assert!(parsed("-NaN").is_some_and(f64::is_nan));
    }
}
