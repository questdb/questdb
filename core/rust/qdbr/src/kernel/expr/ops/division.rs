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

//! Division and remainder of vectors of numbers, which no instruction set
//! has for integers, nor for the remainder of doubles. They compute with the
//! division of doubles, whose results are exact where the operands are small
//! enough, and leave the other lanes to scalar code. AArch64 processors divide
//! a pair of longs as fast as a pair of doubles, so there scalar code divides
//! all of them.

use std::simd::cmp::SimdPartialOrd;
use std::simd::num::{SimdFloat, SimdInt, SimdUint};
use std::simd::{Mask, Select, StdFloat};

use crate::kernel::expr::ops::kernels::{per_lane2, splat, LANES, V};

/// Up to this magnitude, a double holds an integer in its low bits once it
/// adds [`SHIFT`], and the quotient of two integers truncates exactly.
pub const SMALL: i64 = 1 << 51;
const SHIFT: f64 = 1.5 * (1u64 << 52) as f64;
/// The least double without a fraction in its unit.
const INTEGRAL: f64 = (1u64 << 52) as f64;

/// `a / b`, truncated, and `null` in the lanes of `is_null`, which hold every
/// divisor 0.
#[inline(always)]
pub fn div_int(a: V<i32>, b: V<i32>, is_null: Mask<i32, LANES>, null: i32) -> V<i32> {
    // A quotient lies at least 1 / b below the next integer, and its rounding
    // moves it by less, since `a` has fewer than 53 bits.
    let quotient = (a.cast::<f64>() / b.cast::<f64>()).cast::<i32>();
    is_null.select(splat(null), quotient)
}

/// The remainder of [`div_int`], which has the sign of `a`.
#[inline(always)]
pub fn rem_int(a: V<i32>, b: V<i32>, is_null: Mask<i32, LANES>, null: i32) -> V<i32> {
    let quotient = (a.cast::<f64>() / b.cast::<f64>()).cast::<i32>();
    is_null.select(splat(null), a - quotient * b)
}

/// `a / b`, truncated, and `null` in the lanes of `is_null`, which hold every
/// divisor 0.
#[inline(always)]
pub fn div_long(a: V<i64>, b: V<i64>, is_null: Mask<i64, LANES>, null: i64) -> V<i64> {
    if !cfg!(target_arch = "aarch64") {
        let (a, b) = (is_null.select(splat(0), a), is_null.select(splat(1), b));
        if (is_small(a) & is_small(b)).all() {
            let quotient = to_long((to_double(a) / to_double(b)).trunc());
            return is_null.select(splat(null), quotient);
        }
    }
    let quotient = per_lane2(a, b, |a, b| if b == 0 { 0 } else { a.wrapping_div(b) });
    is_null.select(splat(null), quotient)
}

/// The remainder of [`div_long`], which has the sign of `a`.
#[inline(always)]
pub fn rem_long(a: V<i64>, b: V<i64>, is_null: Mask<i64, LANES>, null: i64) -> V<i64> {
    if !cfg!(target_arch = "aarch64") {
        let (a, b) = (is_null.select(splat(0), a), is_null.select(splat(1), b));
        if (is_small(a) & is_small(b)).all() {
            let (a, b) = (to_double(a), to_double(b));
            // the product is an integer no larger than `a`, thus exact
            let remainder = to_long(a - (a / b).trunc() * b);
            return is_null.select(splat(null), remainder);
        }
    }
    let remainder = per_lane2(a, b, |a, b| if b == 0 { 0 } else { a.wrapping_rem(b) });
    is_null.select(splat(null), remainder)
}

/// Java's `a % b`, C's `fmod`.
#[inline(always)]
pub fn rem_double(a: V<f64>, b: V<f64>) -> V<f64> {
    let (x, y) = (a.abs(), b.abs());
    let quotient = x / y;
    // false for a NaN, a divisor 0 and an infinite dividend too
    if (quotient.simd_lt(splat(INTEGRAL)) & y.is_finite()).all() {
        // The quotient may round up to the next integer, which makes the
        // difference negative. Either difference is a multiple of the unit of
        // `y` no larger than `y`, or is `x`, so that the multiply-add and the
        // sum below are exact.
        let rest = quotient.trunc().mul_add(-y, x);
        let rest = rest.simd_lt(splat(0.0)).select(rest + y, rest);
        rest.copysign(a)
    } else {
        per_lane2(a, b, |a, b| a % b)
    }
}

/// The lanes whose value has a magnitude of at most [`SMALL`].
#[inline(always)]
pub fn is_small(x: V<i64>) -> Mask<i64, LANES> {
    (x + splat(SMALL))
        .cast::<u64>()
        .simd_le(splat(2 * SMALL as u64))
}

/// The double of each value, of a magnitude of at most [`SMALL`].
#[inline(always)]
pub fn to_double(x: V<i64>) -> V<f64> {
    V::<f64>::from_bits((x + splat(SHIFT.to_bits() as i64)).cast()) - splat(SHIFT)
}

/// The long of each value, an integer of a magnitude of at most [`SMALL`].
#[inline(always)]
pub fn to_long(x: V<f64>) -> V<i64> {
    (x + splat(SHIFT)).to_bits().cast::<i64>() - splat(SHIFT.to_bits() as i64)
}

#[cfg(test)]
mod tests {
    use super::*;
    use rand::rngs::StdRng;
    use rand::{Rng, RngExt, SeedableRng};
    use std::simd::cmp::SimdPartialEq;

    const ROUNDS: usize = 100_000;

    /// Values of every magnitude, and pairs around exact multiples.
    fn longs(rng: &mut StdRng) -> (V<i64>, V<i64>) {
        let (mut a, mut b) = ([0; LANES], [0; LANES]);
        let bits = rng.random_range(1..64);
        for (a, b) in a.iter_mut().zip(&mut b) {
            *a = rng.next_u64() as i64 >> (63 - bits.min(rng.random_range(1..64)));
            *b = rng.next_u64() as i64 >> (63 - bits.min(rng.random_range(1..64)));
            if rng.random_range(0..3) == 0 {
                let factor = rng.next_u64() as i64 >> rng.random_range(33..64);
                *a = b.wrapping_mul(factor).wrapping_add(rng.random_range(-1..2));
            }
        }
        (V::from_array(a), V::from_array(b))
    }

    #[test]
    fn integers_divide_as_scalars() {
        let mut rng = StdRng::seed_from_u64(crate::kernel::test_seed());
        for _ in 0..ROUNDS {
            let (a, b) = longs(&mut rng);
            let is_null = b.simd_eq(splat(0));
            let (quotients, remainders) =
                (div_long(a, b, is_null, 77), rem_long(a, b, is_null, 77));
            for lane in 0..LANES {
                let (a, b) = (a[lane], b[lane]);
                let expected = if b == 0 {
                    (77, 77)
                } else {
                    (a.wrapping_div(b), a.wrapping_rem(b))
                };
                assert_eq!((quotients[lane], remainders[lane]), expected, "{a} {b}");
            }
            // the smallest INT is NULL, and never divided by -1
            let (a, b) = (a.cast::<i32>(), b.cast::<i32>());
            let is_null = b.simd_eq(splat(0)) | a.simd_eq(splat(i32::MIN));
            let (quotients, remainders) = (div_int(a, b, is_null, 77), rem_int(a, b, is_null, 77));
            for lane in 0..LANES {
                let (a, b) = (a[lane], b[lane]);
                let expected = if b == 0 || a == i32::MIN {
                    (77, 77)
                } else {
                    (a / b, a % b)
                };
                assert_eq!((quotients[lane], remainders[lane]), expected, "{a} {b}");
            }
        }
    }

    #[test]
    fn doubles_leave_the_remainder_of_fmod() {
        let mut rng = StdRng::seed_from_u64(crate::kernel::test_seed());
        let special = [
            0.0,
            -0.0,
            1.0,
            5e-324,
            -1.5e-323,
            f64::MIN_POSITIVE,
            f64::MAX,
            f64::INFINITY,
            f64::NEG_INFINITY,
            f64::NAN,
            9_007_199_254_740_993.0,
            0.1,
        ];
        for round in 0..ROUNDS {
            let (mut a, mut b) = ([0.0; LANES], [1.0; LANES]);
            for (a, b) in a.iter_mut().zip(&mut b) {
                match rng.random_range(0..if round % 2 == 0 { 3 } else { 4 }) {
                    // any quotient below the limit
                    0 => {
                        *b = f64::from_bits(rng.next_u64() >> 2 | (rng.next_u64() & 1) << 63);
                        *a = *b * (rng.next_u64() >> rng.random_range(12..64)) as f64;
                    }
                    // a quotient just below or above an integer
                    1 => {
                        *b = rng.random_range(-1_000..1_000) as f64 / 7.0;
                        *a = *b * rng.random_range(0..100_000) as f64;
                        *a = f64::from_bits(a.to_bits() ^ rng.random_range(0..4));
                    }
                    2 => {
                        *a = rng.random_range(-1e6..1e6);
                        *b = rng.random_range(-1e3..1e3);
                    }
                    _ => {
                        *a = special[rng.random_range(0..special.len())];
                        *b = special[rng.random_range(0..special.len())];
                    }
                }
            }
            let out = rem_double(V::from_array(a), V::from_array(b));
            for lane in 0..LANES {
                let expected = a[lane] % b[lane];
                assert!(
                    out[lane].to_bits() == expected.to_bits()
                        || out[lane].is_nan() && expected.is_nan(),
                    "{:e} % {:e} is {expected:e}, not {:e}",
                    a[lane],
                    b[lane],
                    out[lane]
                );
            }
        }
    }
}
