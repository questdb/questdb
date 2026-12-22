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

//! Numbers as text, as `Numbers.append` prints them. Every number is ASCII
//! and fits a buffer on the stack, whose size is the room its text takes at
//! most.

use crate::kernel::error::KernelResult;
use crate::kernel::expr::ops::digits::{shortest, Decimal, Float};
use crate::kernel::expr::ops::text::units::Ascii;

/// The room for the text of a LONG, a FLOAT or a DOUBLE.
pub const NUMBER_ROOM: usize = 32;

/// The text of a LONG, a FLOAT or a DOUBLE: up to 20 characters for an
/// integer, 24 for a DOUBLE.
pub type Number = Ascii<NUMBER_ROOM>;

/// A reader of the texts of an operand, which computes a text from a row in a
/// loop of its own for each type.
pub trait ReadTexts {
    /// Reads the text of each row it needs; `None` stands for NULL.
    fn read<const N: usize>(
        self,
        text: impl Fn(usize) -> Option<Ascii<N>> + Copy,
    ) -> KernelResult<()>;
}

/// The most digits of a `u64`.
const MAX_DIGITS: usize = 20;

/// The room for the digits of a number, those skipped before a copy, and those
/// a copy takes.
const PADDED: usize = 48;

/// The two digits of each number below 100.
const PAIRS: [[u8; 2]; 100] = {
    let mut out = [[0; 2]; 100];
    let mut at = 0;
    while at < 100 {
        out[at] = [b'0' + (at / 10) as u8, b'0' + (at % 10) as u8];
        at += 1;
    }
    out
};

/// The digits of `value` at the end of a buffer, and where they start.
#[inline(always)]
pub fn digits_of(value: u64) -> ([u8; MAX_DIGITS], usize) {
    padded_digits_of(value)
}

/// [`digits_of`] with zeros behind the digits.
#[inline(always)]
fn padded_digits_of<const N: usize>(mut value: u64) -> ([u8; N], usize) {
    let mut out = [b'0'; N];
    let mut at = MAX_DIGITS;
    while value >= 100 {
        at = at.saturating_sub(2);
        if let Some(pair) = out[at..].first_chunk_mut::<2>() {
            *pair = PAIRS[(value % 100) as usize];
        }
        value /= 100;
    }
    at = at.saturating_sub(2);
    if let Some(pair) = out[at..].first_chunk_mut::<2>() {
        *pair = PAIRS[value as usize % 100];
    }
    (out, at + (value < 10) as usize)
}

/// Copies [`MAX_DIGITS`] characters from `from` to `to`, as many as a number has
/// at most, which takes no loop.
#[inline(always)]
fn copy_digits(from: &[u8], to: &mut [u8]) {
    if let (Some(from), Some(to)) = (from.first_chunk(), to.first_chunk_mut::<MAX_DIGITS>()) {
        *to = *from;
    }
}

/// `Numbers.append` of an integer other than NULL.
#[inline(always)]
pub fn integer(value: i64) -> Number {
    let (digits, from) = padded_digits_of::<PADDED>(value.unsigned_abs());
    let mut out = Number::EMPTY;
    let at = (value < 0) as usize;
    out.bytes[0] = b'-';
    copy_digits(&digits[from..], &mut out.bytes[at..]);
    out.len = at + MAX_DIGITS - from;
    out
}

/// `Numbers.append` of a DOUBLE, and of a FLOAT, which prints as
/// `Float.toString`: the shortest digits, as a plain number from a thousandth
/// up to ten millions, else as one in scientific notation.
#[inline(always)]
pub fn float<F: Float>(value: F, is_negative: bool) -> Number {
    let mut out = Number::EMPTY;
    let at = is_negative as usize;
    out.bytes[0] = b'-';
    let infinity = (F::INFINITY as u64) << F::FRACTION_BITS;
    let bits = value.magnitude_bits();
    if bits >= infinity {
        let text: &[u8] = match bits > infinity {
            true => b"NaN",
            false if is_negative => b"-Infinity",
            false => b"Infinity",
        };
        out.bytes[..text.len()].copy_from_slice(text);
        out.len = text.len();
        return out;
    }
    let Decimal { digits, exponent } = shortest(value);
    let (text, from) = padded_digits_of::<PADDED>(digits);
    let (digits, count) = (&text[from..], MAX_DIGITS - from);
    // the digits before the point, or minus the zeros after it
    let point = count as i32 + exponent;
    // the rest of the buffer holds zeros
    let to = &mut out.bytes[at..];
    let len = match point {
        _ if bits == 0 => {
            to[1] = b'.';
            to[0] = b'0';
            3
        }
        1..=7 => {
            let whole = point as usize;
            copy_digits(digits, to);
            to[whole] = b'.';
            copy_digits(&digits[whole..], &mut to[whole + 1..]);
            whole + 1 + count.saturating_sub(whole).max(1)
        }
        -2..=0 => {
            let zeros = -point as usize;
            to[0] = b'0';
            to[1] = b'.';
            copy_digits(digits, &mut to[2 + zeros..]);
            2 + zeros + count
        }
        _ => {
            copy_digits(digits, &mut to[1..]);
            to[0] = digits[0];
            to[1] = b'.';
            let mut at = 2 + (count - 1).max(1);
            to[at] = b'E';
            at += 1;
            let power = point - 1;
            if power < 0 {
                to[at] = b'-';
                at += 1;
            }
            let (text, from) = digits_of(power.unsigned_abs() as u64);
            for (to, &digit) in to[at..].iter_mut().zip(&text[from..]) {
                *to = digit;
            }
            at + MAX_DIGITS - from
        }
    };
    out.len = at + len;
    out
}

/// `Numbers.intToIPv4Sink`.
#[inline(always)]
pub fn ipv4(address: u32) -> Ascii<16> {
    let mut out = Ascii::EMPTY;
    let mut at = 0;
    for (index, octet) in address.to_be_bytes().into_iter().enumerate() {
        if index > 0 {
            out.bytes[at] = b'.';
            at += 1;
        }
        let (digits, from) = digits_of(octet as u64);
        for (to, &digit) in out.bytes[at..].iter_mut().zip(&digits[from..]) {
            *to = digit;
        }
        at += digits.len() - from;
    }
    out.len = at;
    out
}

#[cfg(test)]
mod tests {
    use super::*;

    fn text(number: Number) -> String {
        String::from_utf8(number.as_bytes().to_vec()).unwrap()
    }

    #[test]
    fn integers_print_their_digits() {
        let mut values = vec![0, i64::MAX, i64::MIN + 1, i64::MIN];
        let mut power = 1i64;
        for _ in 0..18 {
            power *= 10;
            values.extend([power - 1, power, power + 1, 1 - power, -power]);
        }
        for value in values {
            assert_eq!(text(integer(value)), value.to_string());
        }
    }

    #[test]
    fn addresses_print_their_octets() {
        for (octets, expected) in [
            ([0, 0, 0, 0], "0.0.0.0"),
            ([1, 20, 100, 9], "1.20.100.9"),
            ([255, 255, 255, 255], "255.255.255.255"),
        ] {
            assert_eq!(
                ipv4(u32::from_be_bytes(octets)).as_bytes(),
                expected.as_bytes()
            );
        }
    }

    #[test]
    fn doubles_print_as_java_prints_them() {
        // the texts of `Double.toString` in the specification of Java, but
        // for the smallest value, which QuestDB prints with one digit
        for (value, expected) in [
            (0.0, "0.0"),
            (-0.0, "-0.0"),
            (1.0, "1.0"),
            (-1.5, "-1.5"),
            (0.001, "0.001"),
            (0.01, "0.01"),
            (0.1, "0.1"),
            (0.001234, "0.001234"),
            (9.99e-4, "9.99E-4"),
            (1e-4, "1.0E-4"),
            (100.0, "100.0"),
            (123456.789, "123456.789"),
            (9_999_999.0, "9999999.0"),
            (9_999_999.5, "9999999.5"),
            (1e7, "1.0E7"),
            (12_345_678.0, "1.2345678E7"),
            (1e23, "1.0E23"),
            (2e23, "2.0E23"),
            (1.7976931348623157e308, "1.7976931348623157E308"),
            (2.2250738585072014e-308, "2.2250738585072014E-308"),
            (-2.2250738585072014e-308, "-2.2250738585072014E-308"),
            (5e-324, "5.0E-324"),
            (f64::NAN, "NaN"),
            (f64::INFINITY, "Infinity"),
            (f64::NEG_INFINITY, "-Infinity"),
        ] {
            assert_eq!(text(float(value, value.is_sign_negative())), expected);
        }
        // the sign of a NaN does not print
        assert_eq!(text(float(-f64::NAN, true)), "NaN");
    }

    #[test]
    fn doubles_print_the_digits_of_the_standard_library() {
        /// The text of the shortest digits, which `{:e}` prints as `d.dde-7`.
        fn expected(value: f64) -> String {
            let text = format!("{value:e}");
            let (digits, exponent) = text.split_once('e').unwrap();
            let digits = digits.replace('.', "");
            let exponent: i32 = exponent.parse().unwrap();
            let (whole, fraction) = match exponent {
                0..=6 => {
                    let padded = format!("{digits:0<8}");
                    let whole = exponent as usize + 1;
                    let fraction = digits.get(whole..).unwrap_or_default();
                    (padded[..whole].to_string(), fraction.to_string())
                }
                -3..=-1 => {
                    let zeros = "0".repeat(-exponent as usize - 1);
                    ("0".to_string(), zeros + &digits)
                }
                _ => (digits[..1].to_string(), digits[1..].to_string()),
            };
            let point = if fraction.is_empty() { ".0" } else { "." };
            let power = if (-3..=6).contains(&exponent) {
                String::new()
            } else {
                format!("E{exponent}")
            };
            format!("{whole}{point}{fraction}{power}")
        }
        let mut random = 5u64;
        for _ in 0..200_000 {
            random = random
                .wrapping_mul(0x5851_f42d_4c95_7f2d)
                .wrapping_add(0x1405_7b7e_f767_814f);
            let bits = random ^ random >> 31;
            // any exponent, those of plain numbers, and few digits
            for value in [
                f64::from_bits(bits >> 2),
                (bits >> 11) as f64 / 2f64.powi(30 + (bits % 40) as i32),
                (bits >> 44) as f64 / 10f64.powi((bits % 11) as i32),
            ] {
                if value != 0.0 && value.is_normal() {
                    assert_eq!(text(float(value, false)), expected(value));
                    assert_eq!(text(float(value, true)), format!("-{}", expected(value)));
                }
            }
        }
    }

    #[test]
    fn floats_print_as_java_prints_them() {
        for (value, expected) in [
            (0.0f32, "0.0"),
            (-0.0, "-0.0"),
            (0.1, "0.1"),
            (16_777_216.0, "1.6777216E7"),
            (3.4028235e38, "3.4028235E38"),
            (f32::MIN_POSITIVE, "1.1754944E-38"),
            // two digits, where one tells the value apart
            (1.4e-45, "1.4E-45"),
            (2.8e-45, "2.8E-45"),
            (9.8e-45, "9.8E-45"),
            (f32::NAN, "NaN"),
            (f32::NEG_INFINITY, "-Infinity"),
        ] {
            assert_eq!(text(float(value, value.is_sign_negative())), expected);
        }
    }
}
