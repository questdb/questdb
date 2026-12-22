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
//! Between decimals and floating point: the shortest decimal of a DOUBLE or a
//! FLOAT, as Java prints it, and the DOUBLE or the FLOAT closest to a decimal.
//!
//! Most values convert with a multiplication and a division, which
//! `ops/decimal/cast.rs` does in vectors where it can. The functions here
//! take the values whose rounding those leave open: [`shortest`] finds the
//! digits of a number, and the standard library parses the digits of a decimal
//! from a buffer on the stack.

use std::fmt::Write;

use crate::kernel::expr::ops::digits::{shortest, Decimal, Float};

use super::wide::{pow10, pow10_u64, I256, MAX_DIGITS, U256};

/// The integers up to which every one is a DOUBLE.
pub const EXACT_INTEGER: f64 = 9_007_199_254_740_992.0;

/// The largest power of ten that is exactly a DOUBLE.
pub const EXACT_POWER: u32 = 22;

/// The powers of ten up to [`EXACT_POWER`].
pub const POW10_F64: [f64; EXACT_POWER as usize + 1] = [
    1e0, 1e1, 1e2, 1e3, 1e4, 1e5, 1e6, 1e7, 1e8, 1e9, 1e10, 1e11, 1e12, 1e13, 1e14, 1e15, 1e16,
    1e17, 1e18, 1e19, 1e20, 1e21, 1e22,
];

/// The bytes of the longest number written here: a sign, 77 digits, `e-` and
/// a scale of up to three digits.
const TEXT_SIZE: usize = 96;

/// A number written on the stack.
struct Text {
    bytes: [u8; TEXT_SIZE],
    length: usize,
}

impl Text {
    fn new() -> Self {
        Self { bytes: [0; TEXT_SIZE], length: 0 }
    }

    fn as_str(&self) -> &str {
        let bytes = self.bytes.get(..self.length).unwrap_or_default();
        std::str::from_utf8(bytes).unwrap_or_default()
    }
}

impl Write for Text {
    fn write_str(&mut self, text: &str) -> std::fmt::Result {
        let end = self.length + text.len();
        let target = self.bytes.get_mut(self.length..end);
        target
            .ok_or(std::fmt::Error)?
            .copy_from_slice(text.as_bytes());
        self.length = end;
        Ok(())
    }
}

/// The magnitude of the shortest decimal of `value`, finite, `scale` digits
/// after its point, truncated, or `None` when it has more digits than any
/// decimal.
fn shortest_at<F: Float>(value: F, scale: u32) -> Option<U256> {
    let Decimal { digits, exponent } = shortest(value);
    if digits == 0 {
        return Some(U256::ZERO);
    }
    let shift = exponent + scale as i32;
    if shift < 0 {
        let removed = shift.unsigned_abs();
        return Some(if removed > 19 {
            U256::ZERO
        } else {
            U256::of((digits / pow10_u64(removed)) as u128)
        });
    }
    let shift = shift as u32;
    if shift > MAX_DIGITS {
        return None;
    }
    // a value of 256 bits need not be a decimal, nor keep its sign
    U256::of(digits as u128)
        .checked_mul(pow10(shift))
        .filter(|&value| value < pow10(MAX_DIGITS))
}

/// The shortest decimal of `value`, finite, truncated to `scale` digits after
/// its point, as `Numbers.doubleToDecimal` reads it, or `None` when it has
/// more digits than any decimal.
#[inline(always)]
pub fn double_to_decimal(value: f64, scale: u32) -> Option<I256> {
    if scale <= EXACT_POWER {
        let power = POW10_F64[scale as usize % POW10_F64.len()];
        let scaled = value * power;
        let nearest = scaled.round_ties_even();
        if scaled.abs() < EXACT_INTEGER {
            if nearest.abs() <= 1e15 && nearest / power == value {
                return Some(I256::of(nearest as i64 as i128));
            }
            if (scaled - nearest).abs() > scaled.abs() * (4.0 * f64::EPSILON) {
                return Some(I256::of(scaled as i64 as i128));
            }
        }
    }
    Some(shortest_at(value, scale)?.signed(value < 0.0))
}

/// The shortest decimal of `value`, finite, truncated to `scale` digits after
/// its point, as `Float.toString` prints and a decimal parses it, or `None`
/// when it has more digits than any decimal.
#[inline(always)]
pub fn float_to_decimal(value: f32, scale: u32) -> Option<I256> {
    // 10^10 is the largest power of ten that is exactly a FLOAT
    if scale <= 10 {
        let power = POW10_F64[scale as usize % POW10_F64.len()];
        let scaled = value as f64 * power;
        let nearest = scaled.round_ties_even();
        // an integer of 6 digits whose quotient is the value is its shortest
        // decimal: no two of them read as the same FLOAT
        if nearest.abs() <= 1e6 && nearest as f32 / power as f32 == value {
            return Some(I256::of(nearest as i64 as i128));
        }
        if scaled.abs() < EXACT_INTEGER
            && (scaled - nearest).abs() > scaled.abs() * (4.0 * f32::EPSILON as f64)
        {
            return Some(I256::of(scaled as i64 as i128));
        }
    }
    Some(shortest_at(value, scale)?.signed(value < 0.0))
}

/// `value / 10^scale` as the standard library reads a number.
fn text_of(value: I256, scale: u32) -> Text {
    let mut text = Text::new();
    // three groups of 19 digits and one of up to 20, the least significant
    // first; a value of more digits than a decimal has would lose the rest
    let mut groups = [0u64; 5];
    let mut count = 0;
    let mut left = value.magnitude();
    for group in &mut groups {
        let quotient = left.div_pow10(19);
        *group = left.wrapping_sub(quotient.wrapping_mul(pow10(19))).lo as u64;
        count += 1;
        left = quotient;
        if left.is_zero() {
            break;
        }
    }
    let mut write = || -> std::fmt::Result {
        if value.is_negative() {
            text.write_char('-')?;
        }
        for (index, group) in groups.iter().enumerate().take(count).rev() {
            if index + 1 == count {
                write!(text, "{group}")?;
            } else {
                write!(text, "{group:019}")?;
            }
        }
        write!(text, "e-{scale}")
    };
    // the buffer has room for the longest number: a write never fails
    let is_written = write().is_ok();
    debug_assert!(is_written);
    text
}

/// The DOUBLE closest to `value / 10^scale`: `DecimalUtil.toDouble`.
#[inline(always)]
pub fn double_of(value: I256, scale: u32) -> f64 {
    match quotient_of(value, scale) {
        Some(quotient) => quotient,
        None => parse_double(value, scale),
    }
}

#[cold]
fn parse_double(value: I256, scale: u32) -> f64 {
    text_of(value, scale)
        .as_str()
        .parse::<f64>()
        .unwrap_or(f64::NAN)
}

/// `value / 10^scale`, rounded once, when both are exactly doubles.
#[inline(always)]
fn quotient_of(value: I256, scale: u32) -> Option<f64> {
    let narrow = value.narrow()?;
    if scale > EXACT_POWER || narrow.unsigned_abs() > EXACT_INTEGER as u128 {
        return None;
    }
    Some(narrow as i64 as f64 / POW10_F64[scale as usize % POW10_F64.len()])
}

/// The FLOAT closest to `value / 10^scale`, or NULL past the largest one:
/// `DecimalUtil.toFloat`.
#[inline(always)]
pub fn float_of(value: I256, scale: u32) -> f32 {
    match quotient_of(value, scale) {
        // a DOUBLE half way between two floats can hide on which side of the
        // half the decimal lies
        Some(quotient) if quotient.to_bits() & HALF_FLOAT_MASK != HALF_FLOAT => quotient as f32,
        _ => parse_float(value, scale),
    }
}

/// The bits of a DOUBLE that a FLOAT has not, and those of half a FLOAT's
/// last place.
pub const HALF_FLOAT_MASK: u64 = (1 << 29) - 1;
pub const HALF_FLOAT: u64 = 1 << 28;

#[cold]
fn parse_float(value: I256, scale: u32) -> f32 {
    let text = text_of(value, scale);
    let float = text.as_str().parse::<f32>().unwrap_or(f32::NAN);
    let is_past = float.is_infinite()
        || float.abs() == f32::MAX && parse_double(value, scale).abs() > f32::MAX as f64;
    if is_past {
        f32::NAN
    } else {
        float
    }
}
