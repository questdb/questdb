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

//! ROUND, ROUND_DOWN, ROUND_HALF_EVEN and ROUND_UP of a DOUBLE to a number
//! of decimal places, as the methods of `Numbers` round, bit for bit.
//!
//! A value that is not finite rounds to itself; a scale outside the range
//! of the rounding rounds every value to NULL. A constant scale binds as Java
//! binds it: a NULL scale, or one outside the range, makes the call the
//! constant NULL, and ROUND to a constant 0 places rounds as `Math.round`.

use std::simd::cmp::{SimdOrd, SimdPartialEq, SimdPartialOrd};
use std::simd::num::{SimdFloat, SimdInt};
use std::simd::{Mask, Select, StdFloat};

use crate::allocator::AcVec;
use crate::kernel::error::KernelResult;
use crate::kernel::expr::ops::arith::{LONG_END, ROUND_DOUBLE_ZERO_SCALE};
use crate::kernel::expr::ops::kernels::{kernel2, per_lane1, splat, LANES, V};
use crate::kernel::expr::ops::{convert_arg, Family};
use crate::kernel::expr::program::{Context, RawInstr};
use crate::kernel::expr::registry::{Conversion, Kernel, Mode, Op};
use crate::kernel::expr::rows;
use crate::kernel::expr::types::{nulls, tag, SqlType};

/// `Numbers.pow10max`.
pub const POW10_MAX: i32 = 18;
/// `Numbers.TOLERANCE`.
const TOLERANCE: f64 = 1e-15;
/// `Numbers.pow10`, as far as a scale reaches.
const POW10: [i64; 19] = {
    let mut table = [1i64; 19];
    let mut i = 1;
    while i < 19 {
        table[i] = table[i - 1] * 10;
        i += 1;
    }
    table
};
/// `Numbers.pow10dNeg`, as far as a scale reaches: the literals, whose
/// doubles are the closest to the powers.
const POW10_NEG: [f64; 18] = [
    1.0, 1e-1, 1e-2, 1e-3, 1e-4, 1e-5, 1e-6, 1e-7, 1e-8, 1e-9, 1e-10, 1e-11, 1e-12, 1e-13, 1e-14,
    1e-15, 1e-16, 1e-17,
];

/// What a value multiplies by to round at a scale from -17 to 17, and what
/// the rounded number multiplies by, `Numbers.pow10` or `Numbers.pow10dNeg`
/// of the scale each. The entries after those are of no scale, and a power of
/// two of them has the lookup check no bounds.
const FACTORS: [[f64; 2]; 64] = {
    let mut table = [[1.0; 2]; 64];
    let zero = POW10_MAX as usize - 1;
    let mut i = 1;
    while i < POW10_MAX as usize {
        let (power, inverse) = (POW10[i] as f64, POW10_NEG[i]);
        table[zero + i] = [power, inverse];
        table[zero - i] = [inverse, power];
        i += 1;
    }
    table
};

/// The two factors of each scale, 1 for a scale out of range.
#[inline(always)]
fn factors(scale: V<i32>) -> [V<f64>; 2] {
    let last = FACTORS.len() - 1;
    let index = (scale + splat(POW10_MAX - 1))
        .cast::<u32>()
        .simd_min(splat(last as u32));
    let of = |index: u32| FACTORS[index as usize & last];
    // most calls round every value to the same scale
    let first = index.as_array()[0];
    if index == splat(first) {
        let [factor, inverse] = of(first);
        return [splat(factor), splat(inverse)];
    }
    let mut factors = [[0.0; LANES]; 2];
    for (lane, &index) in index.as_array().iter().enumerate() {
        [factors[0][lane], factors[1][lane]] = of(index);
    }
    let [factor, inverse] = factors;
    [V::from_array(factor), V::from_array(inverse)]
}

/// The double of `value as i64`, for a value that is not negative.
#[inline(always)]
fn whole(value: V<f64>) -> V<f64> {
    value.trunc().simd_min(splat(LONG_END))
}

/// The last two decimal digits of `value as i64`, for a value that is not
/// negative.
#[inline(always)]
fn last_digits(value: V<f64>) -> V<f64> {
    let whole = value.trunc();
    // a NaN has no digits, and the rounding of one ignores them
    if !whole.simd_ge(splat((1u64 << 52) as f64)).any() {
        // the double 0.01 is above 1/100, so no quotient truncates too low; and
        // it is too close, with the rounding of a product below 2^46, to lift one
        // by the 0.01 that a value lacks to the next multiple of 100
        whole - (whole * splat(0.01)).trunc() * splat(100.0)
    } else {
        per_lane1(value, |value| (value as i64 % 100) as f64)
    }
}

/// A rounding of the generated kernels: the magnitude that `magnitude` makes
/// of a value's, its scale and the two factors of the scale, with the sign of
/// `sign`. A value that is not finite rounds to itself, and a scale out of
/// range makes NULL of the others.
#[inline(always)]
fn round(
    value: V<f64>,
    scale: V<i32>,
    end: i32,
    sign: V<f64>,
    magnitude: impl Fn(V<f64>, [V<f64>; 2]) -> V<f64>,
) -> V<f64> {
    let is_in_range = scale.simd_gt(splat(-POW10_MAX)) & scale.simd_lt(splat(end));
    if !is_in_range.any() {
        return value.is_finite().select(splat(f64::NAN), value);
    }
    let rounded = magnitude(value.abs(), factors(scale)).copysign(sign);
    let rounded = is_in_range.cast::<i64>().select(rounded, splat(f64::NAN));
    value.is_finite().select(rounded, value)
}

/// `Numbers.roundDown00PosScale` and `roundDown00NegScale`.
#[inline(always)]
fn down(value: V<f64>, [factor, inverse]: [V<f64>; 2]) -> V<f64> {
    whole((value + splat(TOLERANCE)) * factor) * inverse
}

/// `Numbers.roundUp00PosScale` and `roundUp00NegScale`.
#[inline(always)]
fn up(value: V<f64>, [factor, inverse]: [V<f64>; 2]) -> V<f64> {
    whole(value * factor + splat(1.0) - splat(TOLERANCE)) * inverse
}

/// `RoundDouble`: half up, for a scale in (-18, 16).
#[inline(always)]
pub fn half_up(a: V<f64>, scale: V<i32>) -> V<f64> {
    half_up_where(a, scale, scale.simd_gt(splat(0)))
}

/// `Numbers.roundHalfUpPosScale`: half up, for a scale from 0 to 15. It
/// differs from [`half_up`] at the scale 0, in the last bits.
#[inline(always)]
pub fn half_up_fraction(a: V<f64>, scale: V<i32>) -> V<f64> {
    half_up_where(a, scale, scale.simd_ge(splat(0)))
}

/// Half up, as `Numbers.roundHalfUp0PosScale` at the scales of `is_fraction`
/// and as `Numbers.roundHalfUp0NegScale` at the others.
#[inline(always)]
fn half_up_where(a: V<f64>, scale: V<i32>, is_fraction: Mask<i32, LANES>) -> V<f64> {
    let is_fraction = is_fraction.cast::<i64>();
    round(
        a,
        scale,
        POW10_MAX - 2,
        a,
        #[inline(always)]
        |x, by| {
            let [finer, _] = factors(scale + splat(2));
            let digits = last_digits(is_fraction.select(
                (x + splat(TOLERANCE)) * finer,
                x * by[0] * splat(100.0) + splat(TOLERANCE),
            ));
            digits.simd_lt(splat(50.0)).select(down(x, by), up(x, by))
        },
    )
}

/// `RoundHalfEvenDouble`: half to even, for a scale in (-18, 16). A zero of
/// either sign rounds to -0.0.
#[inline(always)]
fn half_even(a: V<f64>, scale: V<i32>) -> V<f64> {
    let sign = a.simd_gt(splat(0.0)).select(splat(1.0), splat(-1.0));
    round(
        a,
        scale,
        POW10_MAX - 2,
        sign,
        #[inline(always)]
        |x, by| {
            let digits = last_digits(x * by[0] * splat(100.0) + splat(TOLERANCE));
            let half = whole(x * by[0]) * splat(0.5);
            // the largest long, which saturated, is odd
            let is_even = half.trunc().simd_eq(half) & half.simd_lt(splat(LONG_END / 2.0));
            let is_down = digits.simd_lt(splat(50.0)) | (digits.simd_eq(splat(50.0)) & is_even);
            is_down.select(down(x, by), up(x, by))
        },
    )
}

kernel2!(slow ROUND_DOUBLE: f64, i32 => f64, |a, b| half_up(a, b));
kernel2!(slow ROUND_HALF_EVEN_DOUBLE: f64, i32 => f64, |a, b| half_even(a, b));
kernel2!(slow ROUND_DOWN_DOUBLE: f64, i32 => f64, |a, b| round(a, b, POW10_MAX, a, down));
kernel2!(slow ROUND_UP_DOUBLE: f64, i32 => f64, |a, b| round(a, b, POW10_MAX, a, up));

/// The value Java's `ConstantExpression.getLongValue` holds for a constant
/// of a fixed-width integral type, or None for another argument.
pub(super) fn constant_long(
    cx: &Context,
    raw: &RawInstr,
    index: usize,
) -> KernelResult<Option<i64>> {
    let Some(value) = cx.constant(raw, index)? else {
        return Ok(None);
    };
    let [a, b, c, d, ..] = value;
    Ok(match cx.arg_type(raw, index)?.tag() {
        tag::BYTE => Some(a as i8 as i64),
        tag::SHORT => Some(i16::from_le_bytes([a, b]) as i64),
        // the number a digit reads as; another character fails at the row that reads it
        tag::CHAR => (a.is_ascii_digit() && b == 0).then(|| (a - b'0') as i64),
        tag::INT => Some(i32::from_le_bytes([a, b, c, d]) as i64),
        tag::LONG => value.first_chunk().map(|&bytes| i64::from_le_bytes(bytes)),
        _ => None,
    })
}

pub(super) const FAMILY: Family = Family::new(resolve);

fn resolve(
    raw: &RawInstr,
    cx: &Context,
    conversions: &mut AcVec<Option<Conversion>>,
) -> KernelResult<Option<Op>> {
    let (kernel, max_scale_exclusive): (Kernel, i64) = match raw.name {
        "ROUND_DOUBLE" => (ROUND_DOUBLE, (POW10_MAX - 2) as i64),
        "ROUND_HALF_EVEN_DOUBLE" => (ROUND_HALF_EVEN_DOUBLE, (POW10_MAX - 2) as i64),
        "ROUND_DOWN_DOUBLE" => (ROUND_DOWN_DOUBLE, POW10_MAX as i64),
        "ROUND_UP_DOUBLE" => (ROUND_UP_DOUBLE, POW10_MAX as i64),
        _ => return Ok(None),
    };
    if raw.args.len() != 2 {
        return Ok(None);
    }
    let mut null = [0u8; 32];
    null[..8].copy_from_slice(&nulls::DOUBLE_BITS.to_le_bytes());
    if cx.arg_type(raw, 1)?.tag() == tag::NULL && cx.constant(raw, 1)?.is_some() {
        return Ok(Some(cx.fixed(null)?));
    }
    let mut is_zero_scale = false;
    if let Some(places) = constant_long(cx, raw, 1)? {
        if places <= -(POW10_MAX as i64) || places >= max_scale_exclusive {
            return Ok(Some(cx.fixed(null)?));
        }
        is_zero_scale = raw.name == "ROUND_DOUBLE" && places == 0;
    }
    convert_arg(raw, cx, 0, SqlType::DOUBLE, Mode::Implicit, conversions)?;
    convert_arg(raw, cx, 1, SqlType::INT, Mode::Implicit, conversions)?;
    Ok(Some(if is_zero_scale {
        Op::Kernel(ROUND_DOUBLE_ZERO_SCALE)
    } else {
        // as Java does, read the scale only where the value is finite
        let guard = rows::keep_present::<{ SqlType::DOUBLE.code() }>;
        Op::Guarded { kernel, first: 0, guard }
    }))
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::kernel::expr::ops::arith::is_finite;
    use rand::rngs::StdRng;
    use rand::{RngExt, SeedableRng};

    const SIGN_BIT: u64 = 1 << 63;

    /// Next to the multiples of 100, where a quotient a little off truncates to
    /// another one, up to the largest double with a fraction and past it.
    #[test]
    fn last_digits_are_those_of_the_integer() {
        let mut rng = StdRng::seed_from_u64(7);
        let end = 1i64 << 53;
        for bits in 1..=53 {
            for _ in 0..2_000 {
                let near = rng.random_range(0..1i64 << bits) / 100 * 100;
                let values: [i64; LANES] = std::array::from_fn(|lane| {
                    (near + [-1, 0, 1, 49, 50, 51, 98, 99][lane]).clamp(0, end)
                });
                let digits = last_digits(V::from_array(values.map(|value| value as f64)));
                assert_eq!(
                    digits.to_array(),
                    values.map(|value| (value % 100) as f64),
                    "{values:?}"
                );
            }
        }
    }

    // The scalar ports of the `Numbers` methods, which specify the vector
    // code.

    #[inline(always)]
    fn pow10(scale: i32) -> f64 {
        POW10[scale as usize] as f64
    }

    #[inline(always)]
    fn pow10_neg(scale: i32) -> f64 {
        POW10_NEG[scale as usize]
    }

    /// Applies `f` to the magnitude of `value` and gives the result the sign
    /// of `value`.
    #[inline(always)]
    fn signed(value: f64, f: impl Fn(f64) -> f64) -> f64 {
        let bits = value.to_bits();
        let sign = bits & SIGN_BIT;
        f64::from_bits(f(f64::from_bits(bits & !SIGN_BIT)).to_bits() | sign)
    }

    #[inline(always)]
    fn round_down00_neg(value: f64, scale: i32) -> f64 {
        (((value + TOLERANCE) * pow10_neg(scale)) as i64 as f64) * pow10(scale)
    }

    #[inline(always)]
    fn round_down00_pos(value: f64, scale: i32) -> f64 {
        (((value + TOLERANCE) * pow10(scale)) as i64 as f64) * pow10_neg(scale)
    }

    #[inline(always)]
    fn round_up00_neg(value: f64, scale: i32) -> f64 {
        ((value * pow10_neg(scale) + 1.0 - TOLERANCE) as i64 as f64) * pow10(scale)
    }

    #[inline(always)]
    fn round_up00_pos(value: f64, scale: i32) -> f64 {
        ((value * pow10(scale) + 1.0 - TOLERANCE) as i64 as f64) * pow10_neg(scale)
    }

    fn round_half_up0_neg(value: f64, scale: i32) -> f64 {
        let val = (value * pow10_neg(scale) * pow10(2) + TOLERANCE) as i64;
        if val % 100 < 50 {
            signed(value, |a| round_down00_neg(a, scale))
        } else {
            signed(value, |a| round_up00_neg(a, scale))
        }
    }

    fn round_half_up0_pos(value: f64, scale: i32) -> f64 {
        let val = ((value + TOLERANCE) * pow10(scale + 2)) as i64;
        if val % 100 < 50 {
            round_down00_pos(value, scale)
        } else {
            round_up00_pos(value, scale)
        }
    }

    fn round_half_even0_neg(value: f64, scale: i32) -> f64 {
        let val = (value * pow10_neg(scale) * pow10(2) + TOLERANCE) as i64;
        let remainder = val % 100;
        if remainder < 50 || remainder == 50 && ((value * pow10_neg(scale)) as i64) & 1 == 0 {
            round_down00_neg(value, scale)
        } else {
            round_up00_neg(value, scale)
        }
    }

    fn round_half_even0_pos(value: f64, scale: i32) -> f64 {
        let val = (value * pow10(scale) * pow10(2) + TOLERANCE) as i64;
        let remainder = val % 100;
        if remainder < 50 || remainder == 50 && ((value * pow10(scale)) as i64) & 1 == 0 {
            round_down00_pos(value, scale)
        } else {
            round_up00_pos(value, scale)
        }
    }

    /// `Numbers.roundHalfUpPosScale`: half up, for a scale from 0 to 15, of a
    /// finite value.
    fn round_half_up_pos(a: f64, b: i32) -> f64 {
        signed(a, |x| round_half_up0_pos(x, b))
    }

    /// [`round_half_up_pos`] at a scale from 0 to 15, else [`round_half_up`].
    fn round_half_up_fraction(a: f64, b: i32) -> f64 {
        if is_finite(a) && (0..POW10_MAX - 2).contains(&b) {
            round_half_up_pos(a, b)
        } else {
            round_half_up(a, b)
        }
    }

    /// `RoundDouble`: half up, for a scale in (-18, 16).
    fn round_half_up(a: f64, b: i32) -> f64 {
        if !is_finite(a) {
            a
        } else if b <= -POW10_MAX || b >= POW10_MAX - 2 {
            f64::NAN
        } else if b > 0 {
            round_half_up_pos(a, b)
        } else {
            signed(a, |x| round_half_up0_neg(x, -b))
        }
    }

    /// `RoundHalfEvenDouble`: half to even, for a scale in (-18, 16).
    fn round_half_even(a: f64, b: i32) -> f64 {
        if !is_finite(a) {
            a
        } else if b <= -POW10_MAX || b >= POW10_MAX - 2 {
            f64::NAN
        } else if b > 0 {
            if a > 0.0 {
                round_half_even0_pos(a, b)
            } else {
                -round_half_even0_pos(-a, b)
            }
        } else if a > 0.0 {
            round_half_even0_neg(a, -b)
        } else {
            -round_half_even0_neg(-a, -b)
        }
    }

    /// `RoundDownDouble`: toward zero, for a scale in (-18, 18).
    fn round_down(a: f64, b: i32) -> f64 {
        if !is_finite(a) {
            a
        } else if b <= -POW10_MAX || b >= POW10_MAX {
            f64::NAN
        } else if b >= 0 {
            signed(a, |x| round_down00_pos(x, b))
        } else {
            signed(a, |x| round_down00_neg(x, -b))
        }
    }

    /// `RoundUpDouble`: away from zero, for a scale in (-18, 18).
    fn round_up(a: f64, b: i32) -> f64 {
        if !is_finite(a) {
            a
        } else if b <= -POW10_MAX || b >= POW10_MAX {
            f64::NAN
        } else if b >= 0 {
            signed(a, |x| round_up00_pos(x, b))
        } else {
            signed(a, |x| round_up00_neg(x, -b))
        }
    }

    #[test]
    fn rounds_as_numbers_does() {
        // the values jshell prints for the `Numbers` methods the kernels port
        assert_eq!(round_half_up(1.25, 1), 1.3);
        assert_eq!(round_half_up(-1.25, 1), -1.3);
        assert_eq!(round_half_up(1250.0, -2), 1300.0);
        assert_eq!(round_half_even(1.25, 1), 1.2000000000000002);
        assert_eq!(round_half_even(1.35, 1), 1.4000000000000001);
        assert_eq!(round_half_even(1250.0, -2), 1200.0);
        assert_eq!(round_down(1.29, 1), 1.2000000000000002);
        assert_eq!(round_down(-1.29, 1), -1.2000000000000002);
        assert_eq!(round_up(1.21, 1), 1.3);
        assert_eq!(round_up(-1.21, 1), -1.3);
        assert_eq!(round_up(1.0, 17), 1.0);
        assert_eq!(round_half_even(0.0, 1).to_bits(), (-0.0f64).to_bits());
        // the ranges of the kernels
        assert!(round_half_up(1.0, 16).is_nan());
        assert!(round_up(1.0, 18).is_nan());
        assert_eq!(round_half_up(f64::INFINITY, 1), f64::INFINITY);
    }

    #[test]
    fn vectors_round_as_scalars() {
        type Rounding = (
            &'static str,
            fn(f64, i32) -> f64,
            fn(V<f64>, V<i32>) -> V<f64>,
        );
        let roundings: [Rounding; 5] = [
            ("half up", round_half_up, |a, b| half_up(a, b)),
            ("half up of a fraction", round_half_up_fraction, |a, b| {
                half_up_fraction(a, b)
            }),
            ("half even", round_half_even, |a, b| half_even(a, b)),
            ("down", round_down, |a, b| round(a, b, POW10_MAX, a, down)),
            ("up", round_up, |a, b| round(a, b, POW10_MAX, a, up)),
        ];
        let mut rng = StdRng::seed_from_u64(crate::kernel::test_seed());
        let special = [
            0.0,
            -0.0,
            f64::NAN,
            f64::INFINITY,
            f64::MAX,
            5e-324,
            -1e17,
            9.3e18,
        ];
        for _ in 0..100_000 {
            let spread = rng.random_range(0..3);
            let scale = rng.random_range(-19..20);
            let (mut values, mut scales) = ([0.0; LANES], [scale; LANES]);
            for (value, scale) in values.iter_mut().zip(&mut scales) {
                // decimals of a few digits lie on the ties
                *value = rng.random_range(-100_000..100_000) as f64
                    / [1.0, 2.0, 10.0, 100.0, 1_000.0][rng.random_range(0..5)];
                if spread > 0 {
                    *value *= 10f64.powi(rng.random_range(-20..20));
                    *scale = rng.random_range(-19..20);
                }
                if spread > 1 && rng.random_range(0..4) == 0 {
                    *value = special[rng.random_range(0..special.len())];
                    *scale = [i32::MIN, i32::MAX, *scale][rng.random_range(0..3)];
                }
            }
            for (name, scalar, vector) in roundings {
                let rounded = vector(V::from_array(values), V::from_array(scales));
                for lane in 0..LANES {
                    let expected = scalar(values[lane], scales[lane]);
                    assert!(
                        rounded[lane].to_bits() == expected.to_bits()
                            || rounded[lane].is_nan() && expected.is_nan(),
                        "{:e} rounds {name} at {} to {expected:e}, not {:e}",
                        values[lane],
                        scales[lane],
                        rounded[lane]
                    );
                }
            }
        }
    }
}
