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
//! all of them. A divisor that all rows share is a [`Divisor`], which multiplies.
//!
//! A constant divisor of 32-bit numbers is an [`IntDivisor`], or that of
//! [`div_small`] where the numbers are small. The operators `/` and `%` of
//! vectors are no substitute: the compiler leaves them out of a long formula,
//! and there they divide by an unknown number, lane by lane.

use std::simd::cmp::SimdPartialOrd;
use std::simd::num::{SimdFloat, SimdInt, SimdUint};
use std::simd::{Mask, Select, Simd, StdFloat};

use crate::kernel::expr::ops::cast::d2i;
use crate::kernel::expr::ops::kernels::{per_lane1, per_lane2, splat, LANES, V};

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
    let quotient = d2i(a.cast::<f64>() / b.cast::<f64>());
    is_null.select(splat(null), quotient)
}

/// The remainder of [`div_int`], which has the sign of `a`.
#[inline(always)]
pub fn rem_int(a: V<i32>, b: V<i32>, is_null: Mask<i32, LANES>, null: i32) -> V<i32> {
    let quotient = d2i(a.cast::<f64>() / b.cast::<f64>());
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

/// `a / 2^bits`, truncated, for up to 62 bits.
#[inline(always)]
pub fn div_power_of_two(a: V<i64>, bits: u32) -> V<i64> {
    // a shift rounds down: a negative number adds the divisor less 1 first
    let below = splat((1i64 << bits) - 1);
    (a + ((a >> splat(63)) & below)) >> splat(bits as i64)
}

/// `a / 2^bits`, truncated, for up to 30 bits.
#[inline(always)]
pub fn div_power_of_two_int<const N: usize>(a: Simd<i32, N>, bits: u32) -> Simd<i32, N> {
    // a shift rounds down: a negative number adds the divisor less 1 first
    let below = Simd::splat((1i32 << bits) - 1);
    (a + ((a >> Simd::splat(31)) & below)) >> Simd::splat(bits as i32)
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
    let is_exact = quotient.simd_lt(splat(INTEGRAL)) & y.is_finite();
    // the remainder is a NaN, which the formula computes too
    let is_undefined = !x.is_finite() | !y.simd_gt(splat(0.0));
    if (is_exact | is_undefined).all() {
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
    if cfg!(target_arch = "aarch64") {
        return x.cast();
    }
    V::<f64>::from_bits((x + splat(SHIFT.to_bits() as i64)).cast()) - splat(SHIFT)
}

/// The long of each value, an integer of a magnitude of at most [`SMALL`].
#[inline(always)]
pub fn to_long(x: V<f64>) -> V<i64> {
    if cfg!(target_arch = "aarch64") {
        return x.cast();
    }
    (x + splat(SHIFT)).to_bits().cast::<i64>() - splat(SHIFT.to_bits() as i64)
}

/// A divisor from 1 to 2^63 - 1 that a query chooses.
#[derive(Copy, Clone, Debug)]
pub struct Divisor {
    pub value: i64,
    /// `2^(63 + bits) / value`, rounded up, where `2^bits` is the smallest
    /// power of two not below `value`. It exceeds the quotient by less than
    /// 1, and so errs by less than `1 / value` on a dividend of 63 bits.
    multiplier: u64,
    /// `bits - 1`.
    shift: u32,
}

impl Divisor {
    /// The divisor `value`, or `None` when it is not positive.
    pub const fn new(value: i64) -> Option<Self> {
        if value <= 0 {
            return None;
        }
        if value == 1 {
            // the high half of the product with 2^64 - 1 is the dividend
            // less 1, or 0, so `floor_mod` asks for no quotient by 1
            return Some(Self { value, multiplier: 0, shift: 0 });
        }
        let bits = 64 - (value as u64 - 1).leading_zeros();
        let multiplier = (1u128 << (63 + bits)) / value as u128 + 1;
        Some(Self {
            value,
            multiplier: multiplier as u64,
            shift: bits - 1,
        })
    }

    /// The constant divisor `value`, which is positive.
    pub const fn of(value: i64) -> Self {
        match Self::new(value) {
            Some(divisor) => divisor,
            None => panic!("a divisor is positive"),
        }
    }

    /// The quotient of each lane, rounded down.
    #[inline(always)]
    pub fn floor_div(self, dividend: V<i64>) -> V<i64> {
        if self.value == 1 {
            return dividend;
        }
        let sign = dividend >> splat(63);
        let magnitude = (dividend ^ sign).cast::<u64>();
        let quotient = multiply_high(magnitude, self.multiplier) >> splat(self.shift as u64);
        quotient.cast::<i64>() ^ sign
    }

    /// The quotient of each lane, rounded towards 0, as Java's `/`.
    #[inline(always)]
    pub fn div(self, dividend: V<i64>) -> V<i64> {
        if self.value == 1 {
            return dividend;
        }
        if cfg!(target_arch = "aarch64") {
            // as in `floor_mod`
            return per_lane1(dividend, |dividend| {
                let sign = dividend >> 63;
                let quotient = high_product(dividend.unsigned_abs(), self.multiplier) >> self.shift;
                (quotient as i64 ^ sign) - sign
            });
        }
        let sign = dividend >> splat(63);
        // 2^63 for the smallest LONG, whose quotient is exact as well when
        // the divisor is even: its remainder is even, so not the largest
        let magnitude = ((dividend ^ sign) - sign).cast::<u64>();
        let quotient = multiply_high(magnitude, self.multiplier) >> splat(self.shift as u64);
        (quotient.cast::<i64>() ^ sign) - sign
    }

    /// The remainder of [`Self::div`] in each lane, as Java's `%`.
    #[inline(always)]
    pub fn rem(self, dividend: V<i64>) -> V<i64> {
        if cfg!(target_arch = "aarch64") {
            // as in `floor_mod`
            return per_lane1(dividend, |dividend| self.rem_one(dividend));
        }
        dividend - self.div(dividend) * splat(self.value)
    }

    /// Java's `%` of one number.
    #[inline(always)]
    pub fn rem_one(self, dividend: i64) -> i64 {
        if self.value == 1 {
            return 0;
        }
        let sign = dividend >> 63;
        let magnitude = dividend.unsigned_abs();
        let quotient = high_product(magnitude, self.multiplier) >> self.shift;
        let remainder = magnitude - quotient * self.value as u64;
        (remainder as i64 ^ sign) - sign
    }

    /// `Math.floorMod` of each lane, from 0 to the divisor less 1.
    #[inline(always)]
    pub fn floor_mod(self, dividend: V<i64>) -> V<i64> {
        if cfg!(target_arch = "aarch64") && self.value != 1 {
            // both products are scalar there, so the lanes stay in those
            // registers between them
            return per_lane1(dividend, |dividend| {
                let sign = dividend >> 63;
                let magnitude = (dividend ^ sign) as u64;
                let quotient = high_product(magnitude, self.multiplier) >> self.shift;
                dividend.wrapping_sub((quotient as i64 ^ sign).wrapping_mul(self.value))
            });
        }
        dividend - self.floor_div(dividend) * splat(self.value)
    }
}

/// The high 64 bits of the product.
#[inline(always)]
fn high_product(a: u64, b: u64) -> u64 {
    ((a as u128 * b as u128) >> 64) as u64
}

/// The high 64 bits of each product. No instruction set multiplies vectors of
/// 64-bit numbers to 128 bits: AArch64 has an instruction for one lane, which
/// takes less than products of 32-bit halves.
#[inline(always)]
fn multiply_high(a: V<u64>, b: u64) -> V<u64> {
    if cfg!(target_arch = "aarch64") {
        return per_lane1(a, |a| high_product(a, b));
    }
    let low = splat(0xFFFF_FFFFu64);
    let half = splat(32);
    let (a_low, a_high) = (a & low, a >> half);
    let (b_low, b_high) = (splat(b & 0xFFFF_FFFF), splat(b >> 32));
    let middle = a_high * b_low + ((a_low * b_low) >> half);
    let carry = a_low * b_high + (middle & low);
    a_high * b_high + (middle >> half) + (carry >> half)
}

/// A constant divisor of 32-bit numbers.
#[derive(Copy, Clone, Debug)]
pub struct IntDivisor {
    value: u32,
    /// `2^(31 + bits) / value`, rounded up, where `2^bits` is the smallest
    /// power of two not below `value`. As that of a [`Divisor`], it errs by
    /// less than `1 / value` on a dividend of up to 2^31.
    multiplier: u32,
    /// `bits - 1`.
    shift: u32,
}

impl IntDivisor {
    /// The divisor `value`, from 1 to 2^31, or `None` outside that range.
    pub const fn new(value: u32) -> Option<Self> {
        if value == 0 || value > 1 << 31 {
            return None;
        }
        if value == 1 {
            // `quotient` is the dividend
            return Some(Self { value, multiplier: 0, shift: 0 });
        }
        let bits = 32 - (value - 1).leading_zeros();
        Some(Self {
            value,
            multiplier: ((1u64 << (31 + bits)) / value as u64 + 1) as u32,
            shift: bits - 1,
        })
    }

    /// The divisor `value`, from 1 to 2^31.
    pub const fn of(value: u32) -> Self {
        match Self::new(value) {
            Some(divisor) => divisor,
            None => panic!("an int divisor is in 1..=2^31"),
        }
    }

    /// The unsigned divisor magnitude.
    pub const fn value(self) -> u32 {
        self.value
    }

    /// The quotient of each lane, from 0 to 2^31.
    #[inline(always)]
    pub fn quotient<const N: usize>(self, dividend: Simd<u32, N>) -> Simd<u32, N> {
        if self.value == 1 {
            return dividend;
        }
        multiply_high_int(dividend, self.multiplier) >> Simd::splat(self.shift)
    }

    /// The remainder of [`Self::quotient`].
    #[inline(always)]
    pub fn remainder<const N: usize>(self, dividend: Simd<u32, N>) -> Simd<u32, N> {
        dividend - self.quotient(dividend) * Simd::splat(self.value)
    }

    /// The quotient of any INT, rounded towards 0, as Java's `/`.
    #[inline(always)]
    pub fn div<const N: usize>(self, dividend: Simd<i32, N>) -> Simd<i32, N> {
        let sign = dividend >> Simd::splat(31);
        let magnitude = dividend.abs().cast::<u32>();
        (self.quotient(magnitude).cast::<i32>() ^ sign) - sign
    }

    /// The negated quotient `-(dividend / self)`, rounded towards 0, folding the sign flip
    /// into the two's-complement negation of the unsigned quotient.
    #[inline(always)]
    pub fn div_neg<const N: usize>(self, dividend: Simd<i32, N>) -> Simd<i32, N> {
        let sign = !(dividend >> Simd::splat(31));
        let magnitude = dividend.abs().cast::<u32>();
        (self.quotient(magnitude).cast::<i32>() ^ sign) - sign
    }

    /// The remainder of [`Self::div`] in each lane, as Java's `%`.
    #[inline(always)]
    pub fn rem<const N: usize>(self, dividend: Simd<i32, N>) -> Simd<i32, N> {
        dividend - self.div(dividend) * Simd::splat(self.value as i32)
    }
}

/// Each lane, of a magnitude of at most 2^22, divided by the constant
/// `divisor`, from 2 on, and rounded towards 0, as Java's `/`. It takes half
/// the instructions of an [`IntDivisor`].
///
/// The reciprocal and the product exceed the quotient by a relative error of
/// less than 2^-22, and so by less than `1 / divisor`, the least distance of
/// a quotient from the next integer.
#[inline(always)]
pub fn div_small(dividend: V<i32>, divisor: i32) -> V<i32> {
    let reciprocal = (1.0 / divisor as f32).next_up();
    // SAFETY: the quotient of any INT by 2 or more is an INT.
    unsafe { (dividend.cast::<f32>() * splat(reciprocal)).to_int_unchecked() }
}

/// The high 32 bits of each product.
#[inline(always)]
fn multiply_high_int<const N: usize>(a: Simd<u32, N>, b: u32) -> Simd<u32, N> {
    if cfg!(target_arch = "aarch64") {
        return ((a.cast::<u64>() * Simd::splat(b as u64)) >> Simd::splat(32)).cast();
    }
    // x86 multiplies the even 32-bit lanes to 64 bits (`vpmuludq`), so widening
    // lanes would only move them back and forth.
    if const { N == 16 } {
        multiply_high_pairs::<8, N>(a, b)
    } else if const { N == 8 } {
        multiply_high_pairs::<4, N>(a, b)
    } else {
        ((a.cast::<u64>() * Simd::splat(b as u64)) >> Simd::splat(32)).cast()
    }
}

/// Reinterprets `N` 32-bit lanes as `PAIRS` (`N / 2`) 64-bit lanes and computes
/// the high 32 bits of each `u32 * b` product on even and odd halves.
#[inline(always)]
fn multiply_high_pairs<const PAIRS: usize, const N: usize>(
    a: Simd<u32, N>,
    b: u32,
) -> Simd<u32, N> {
    assert!(const { PAIRS * 2 == N });
    let (half, low) = (Simd::<u64, PAIRS>::splat(32), Simd::splat(0xFFFF_FFFF));
    let b = Simd::<u64, PAIRS>::splat(b as u64);
    // SAFETY: `PAIRS * 2 == N` guarantees `Simd<u64, PAIRS>` and `Simd<u32, N>` have
    // identical size and layout.
    let pairs: Simd<u64, PAIRS> = unsafe { std::mem::transmute_copy(&a) };
    let even = ((pairs & low) * b) >> half;
    let odd = ((pairs >> half) * b) & !low;
    let out = even | odd;
    // SAFETY: inverse of the layout-identical cast above.
    unsafe { std::mem::transmute_copy(&out) }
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

    #[test]
    fn an_int_divisor_divides_as_scalars() {
        const LAST: u32 = 1 << 31;
        let mut rng = StdRng::seed_from_u64(crate::kernel::test_seed());
        let mut divisors = vec![1, 2, 3, 7, 10, 12, 60, 100, 1_000, 146_097, 1_000_000];
        divisors.extend([LAST / 2 - 1, LAST / 2, LAST / 2 + 1, LAST - 1, LAST]);
        divisors.extend((0..2_000).map(|_| (rng.next_u32() >> rng.random_range(1..32)).max(1)));
        for value in divisors {
            let divisor = IntDivisor::of(value);
            for round in 0..200 {
                // The error grows with the dividend, so that the last multiple
                // and the dividend before it are the first to go wrong.
                let multiple = match round {
                    0 => LAST / value,
                    1 => LAST / value - 1,
                    2 => 1,
                    _ => rng.random_range(0..=LAST / value),
                } * value;
                let mut lanes = [0, 1, LAST - 1, LAST, 0, 0, 0, 0];
                for (at, lane) in lanes[4..].iter_mut().enumerate() {
                    *lane = (multiple + at as u32).saturating_sub(1).min(LAST);
                }
                let dividend = V::from_array(lanes);
                let quotients = divisor.quotient(dividend);
                let remainders = divisor.remainder(dividend);
                let positive = divisor.div(dividend.cast());
                let negative = divisor.div(-dividend.cast::<i32>());
                for (lane, n) in lanes.into_iter().enumerate() {
                    assert_eq!(quotients[lane], n / value, "{n} / {value}");
                    assert_eq!(remainders[lane], n % value, "{n} % {value}");
                    let (n, value) = (n as i32, value as i32);
                    if value > 0 {
                        assert_eq!(positive[lane], n / value, "{n} / {value}");
                        let n = n.wrapping_neg();
                        assert_eq!(negative[lane], n / value, "{n} / {value}");
                    }
                }
            }
        }
    }

    #[test]
    fn small_ints_divide_as_scalars() {
        const LAST: i32 = 1 << 22;
        for divisor in [2, 3, 7, 10, 60, 100, 1_000, 1_461, LAST - 1, LAST] {
            for multiple in (0..=LAST).step_by(divisor as usize) {
                let near = [multiple - 1, multiple, (multiple + 1).min(LAST)];
                let mut lanes = [LAST; LANES];
                lanes[..3].copy_from_slice(&near);
                lanes[3..6].copy_from_slice(&near.map(|lane| -lane));
                let quotients = div_small(V::from_array(lanes), divisor);
                for (lane, n) in lanes.into_iter().enumerate() {
                    assert_eq!(quotients[lane], n / divisor, "{n} / {divisor}");
                }
            }
        }
    }

    #[test]
    fn a_divisor_divides_as_scalars() {
        let mut rng = StdRng::seed_from_u64(crate::kernel::test_seed());
        let mut divisors = vec![1, 2, 3, 7, 1_000, 86_400_000_000, 604_800_000_000_000];
        divisors.extend([1 << 32, (1 << 62) - 1, 1 << 62, i64::MAX - 1, i64::MAX]);
        divisors
            .extend((0..2_000).map(|_| (rng.next_u64() >> rng.random_range(1..64)).max(1) as i64));
        for value in divisors {
            let divisor = Divisor::of(value);
            for round in 0..20 {
                let lanes = std::array::from_fn(|lane| match (round, lane) {
                    (0, _) => [i64::MIN, i64::MIN + 1, -2, -1, 0, 1, i64::MAX - 1, i64::MAX][lane],
                    // around a multiple of the divisor
                    (1..10, _) => (rng.next_u64() as i64 / value * value)
                        .wrapping_add(rng.random_range(-1..2)),
                    _ => rng.next_u64() as i64 >> rng.random_range(0..64),
                });
                let dividend = V::from_array(lanes);
                let expected = lanes.map(|lane| lane.div_euclid(value));
                assert_eq!(
                    divisor.floor_div(dividend).to_array(),
                    expected,
                    "{lanes:?} / {value}"
                );
                let expected = lanes.map(|lane| lane.rem_euclid(value));
                assert_eq!(
                    divisor.floor_mod(dividend).to_array(),
                    expected,
                    "{lanes:?} % {value}"
                );
                let expected = lanes.map(|lane| lane % value);
                assert_eq!(
                    divisor.rem(dividend).to_array(),
                    expected,
                    "{lanes:?} % {value}"
                );
                assert_eq!(
                    lanes.map(|lane| divisor.rem_one(lane)),
                    expected,
                    "{lanes:?} % {value}"
                );
                let expected = lanes.map(|lane| lane / value);
                assert_eq!(
                    divisor.div(dividend).to_array(),
                    expected,
                    "{lanes:?} / {value}"
                );
            }
        }
    }

    #[test]
    fn int_divisor_and_power_of_two_match_scalars_across_widths() {
        assert!(IntDivisor::new(0).is_none());
        assert!(IntDivisor::new((1u32 << 31) + 1).is_none());
        assert!(IntDivisor::new(u32::MAX).is_none());
        assert_eq!(IntDivisor::new(1).unwrap().value(), 1);
        assert_eq!(IntDivisor::new(1u32 << 31).unwrap().value(), 1u32 << 31);

        let dividends: [i32; 16] = [
            i32::MIN + 1,
            i32::MIN + 2,
            -(1 << 30) - 1,
            -(1 << 30),
            -(1 << 30) + 1,
            -100,
            -7,
            -2,
            -1,
            0,
            1,
            2,
            7,
            (1 << 30),
            i32::MAX - 1,
            i32::MAX,
        ];
        let divisors: [u32; 16] = [
            1,
            2,
            3,
            4,
            5,
            7,
            8,
            10,
            16,
            100,
            1_000,
            65_536,
            (1 << 30) - 1,
            1 << 30,
            i32::MAX as u32 - 1,
            i32::MAX as u32,
        ];

        fn check_width<const N: usize>(dividends: &[i32], divisors: &[u32]) {
            for &d in divisors {
                let div = IntDivisor::new(d).unwrap();
                let d_i32 = d as i32;
                for chunk in dividends.chunks(N) {
                    let mut arr = [0i32; N];
                    arr[..chunk.len()].copy_from_slice(chunk);
                    let v = Simd::<i32, N>::from_array(arr);
                    let q_pos = div.div(v).to_array();
                    let q_neg = div.div_neg(v).to_array();
                    let r = div.rem(v).to_array();
                    for i in 0..chunk.len() {
                        let a = arr[i];
                        assert_eq!(q_pos[i], a / d_i32, "N={N} {a} / {d_i32}");
                        assert_eq!(q_neg[i], a / -d_i32, "N={N} {a} / {}", -d_i32);
                        assert_eq!(r[i], a % d_i32, "N={N} {a} % {d_i32}");
                        assert_eq!(r[i], a % -d_i32, "N={N} {a} % {}", -d_i32);
                    }
                    if d.is_power_of_two() && d > 1 {
                        let bits = d.trailing_zeros();
                        let qp = div_power_of_two_int(v, bits).to_array();
                        for i in 0..chunk.len() {
                            assert_eq!(
                                qp[i],
                                arr[i] / d_i32,
                                "N={N} pow2 {a} / {d_i32}",
                                a = arr[i]
                            );
                        }
                    }
                }
            }
        }

        check_width::<8>(&dividends, &divisors);
        check_width::<16>(&dividends, &divisors);
    }
}
