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
//!
//! Integers and addresses take shape in registers, 16 characters in a `u128`.
//! The digits of a DOUBLE go through a buffer instead, which takes less time than
//! to shift all of them by the place of their point.

use crate::kernel::error::KernelResult;
use crate::kernel::expr::ops::digits::{shortest, Decimal, Float};
use crate::kernel::expr::ops::text::units::Ascii;

/// The room for the text of a LONG, a FLOAT or a DOUBLE.
pub const NUMBER_ROOM: usize = 32;

/// The text of a LONG, a FLOAT or a DOUBLE: up to 20 characters for an
/// integer, 24 for a DOUBLE.
pub type Number = Ascii<NUMBER_ROOM>;

/// The text of an integer: up to 20 characters.
pub type Integer = Ascii<24>;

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

/// Where the digits of a number end in their buffer, which has room for three
/// times eight.
const END: usize = 24;

/// The room for the digits of a number, those skipped before a copy, and those
/// a copy takes.
const PADDED: usize = 56;

const EIGHT: u64 = 100_000_000;

/// The eight digits of `value`, which is less than 10^8, a byte each, the first
/// in the lowest: halves of four digits, then pairs, then digits, each in bits
/// of its own.
#[inline(always)]
fn eight_digits(value: u64) -> u64 {
    let halves = (value / 10_000) | ((value % 10_000) << 32);
    // the products are the quotients by 100 and by 10 of all such values
    let hundreds = (halves * 10_486) >> 20 & 0x0000_007F_0000_007F;
    let pairs = hundreds | (halves - hundreds * 100) << 16;
    let tens = (pairs * 103) >> 10 & 0x000F_000F_000F_000F;
    tens | (pairs - tens * 10) << 8
}

const ZEROS: u64 = u64::from_le_bytes([b'0'; 8]);

/// The digits of `value`, which is less than 10^8, as text, the first in the
/// lowest byte and 0 past the last, and their number.
#[inline(always)]
pub fn short_digits(value: u64) -> (u64, usize) {
    let digits = eight_digits(value);
    // zero has a digit too
    let zeros = (digits | 1 << 56).trailing_zeros() / 8;
    ((digits | ZEROS) >> (8 * zeros), 8 - zeros as usize)
}

/// The digits of `value` at the end of a buffer, and where they start.
#[inline(always)]
pub fn digits_of(value: u64) -> ([u8; END], usize) {
    padded_digits_of(value)
}

/// [`digits_of`] with zeros behind the digits.
#[inline(always)]
fn padded_digits_of<const N: usize>(value: u64) -> ([u8; N], usize) {
    let mut out = [b'0'; N];
    let (mut rest, mut at) = (value, END);
    loop {
        at -= 8;
        let digits = eight_digits(rest % EIGHT);
        if let Some(to) = out[at..].first_chunk_mut() {
            *to = (digits | ZEROS).to_le_bytes();
        }
        rest /= EIGHT;
        if rest == 0 || at == 0 {
            // zero has a digit too
            let zeros = (digits | 1 << 56).trailing_zeros() / 8;
            return (out, at + zeros as usize);
        }
    }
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
pub fn integer(value: i64) -> Integer {
    let magnitude = value.unsigned_abs();
    // the sign and the digits before the last eight, or all of them
    let (first, last) = if magnitude < EIGHT {
        (magnitude, None)
    } else {
        (magnitude / EIGHT, Some(magnitude % EIGHT))
    };
    let (text, len) = if first < EIGHT {
        let (digits, count) = short_digits(first);
        signed(digits as u128, count, value < 0)
    } else {
        let (start, count) = short_digits(first / EIGHT);
        let rest = eight_digits(first % EIGHT) | ZEROS;
        // of at most twelve digits, no more than four are in the start
        let digits = start as u128 | (rest as u128) << (8 * count);
        signed(digits, count + 8, value < 0)
    };
    let mut out = Integer::EMPTY;
    let (low, high) = out.bytes.split_at_mut(16);
    let Some(last) = last else {
        low.copy_from_slice(&text.to_le_bytes());
        out.len = len;
        return out;
    };
    let last = eight_digits(last) | ZEROS;
    low.copy_from_slice(&(text | (last as u128) << (8 * len)).to_le_bytes());
    high.copy_from_slice(&last.unbounded_shr(8 * (16 - len) as u32).to_le_bytes());
    out.len = len + 8;
    out
}

/// A text of `len` characters, less than 16, after a `-` when the number
/// `is_negative`, and its length.
#[inline(always)]
pub fn signed(text: u128, len: usize, is_negative: bool) -> (u128, usize) {
    if is_negative {
        (text << 8 | b'-' as u128, len + 1)
    } else {
        (text, len)
    }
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
    let (digits, count) = (&text[from..], END - from);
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
            at + END - from
        }
    };
    out.len = at + len;
    out
}

/// `Numbers.intToIPv4Sink`.
#[inline(always)]
pub fn ipv4(address: u32) -> Ascii<16> {
    /// The text of each number of an address, and the point after it.
    static NUMBERS: [u32; 256] = {
        let mut out = [0; 256];
        let mut value = 0;
        while value < 256 {
            let (mut text, mut rest) = (b'.' as u32, value as u32);
            loop {
                text = text << 8 | (b'0' as u32 + rest % 10);
                rest /= 10;
                if rest == 0 {
                    break;
                }
            }
            out[value] = text;
            value += 1;
        }
        out
    };
    let (mut text, mut len) = (0, 0);
    for number in address.to_be_bytes() {
        let part = NUMBERS[number as usize];
        text |= (part as u128) << (8 * len);
        len += 4 - part.leading_zeros() as usize / 8;
    }
    Ascii { bytes: text.to_le_bytes(), len: len - 1 }
}

#[cfg(test)]
mod tests {
    use super::*;

    fn text<const N: usize>(number: Ascii<N>) -> String {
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
        let mut seed = 42u64;
        for shift in (0..64).cycle().take(10_000) {
            seed = seed
                .wrapping_mul(6364136223846793005)
                .wrapping_add(1442695040888963407);
            values.push(seed as i64 >> shift);
        }
        for value in values {
            assert_eq!(text(integer(value)), value.to_string());
        }
    }

    #[test]
    fn digits_end_their_buffer() {
        for value in [
            0,
            9,
            10,
            99_999_999,
            100_000_000,
            10u64.pow(16) - 1,
            10u64.pow(16),
            u64::MAX,
        ] {
            let (digits, from) = digits_of(value);
            assert_eq!(digits[from..], *value.to_string().as_bytes());
            assert!(digits[..from].iter().all(|&digit| digit == b'0'), "{value}");
        }
    }

    #[test]
    fn addresses_print_their_octets() {
        for (octets, expected) in [
            ([0, 0, 0, 0], "0.0.0.0"),
            ([0, 0, 0, 1], "0.0.0.1"),
            ([1, 20, 100, 9], "1.20.100.9"),
            ([10, 99, 100, 255], "10.99.100.255"),
            ([200, 200, 0, 9], "200.200.0.9"),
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
