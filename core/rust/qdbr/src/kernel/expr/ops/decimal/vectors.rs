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
//! Vectors of decimals of any width, for the operations that fit no 64-bit
//! integer.
//!
//! No instruction set computes with integers of 128 bits, and none divides
//! integers, so a formula takes [`LANES`] decimals in one of three forms:
//!
//! - [`Words`], the words of the values, which compare word by word: this form
//!   holds every value.
//! - [`Small`], doubles, which are exact below [`LIMIT`], as nearly every
//!   decimal of a real column is. A multiplication by a power of ten, a
//!   division and a rounding take one instruction each. The rows that hold or
//!   compute a larger number stay with scalar code.
//! - [`Pairs`], sums of two doubles, for a cast to a DOUBLE or a FLOAT of a
//!   decimal of any size.
//!
//! The quotient of two integers below [`LIMIT`] rounds as the exact one does:
//! `n / d` lies at least `1 / 2d` away from every other integer and half, and
//! the DOUBLE closest to it is less than `n / d / 2^53`, thus less than
//! `1 / 4d`, away from `n / d`.

use std::simd::cmp::{SimdPartialEq, SimdPartialOrd};
use std::simd::num::{SimdFloat, SimdInt, SimdUint};
use std::simd::{Select, StdFloat};

use crate::kernel::expr::ops::blocks::{each_word, Lanes64, Words};
use crate::kernel::expr::ops::cast::{d2l, l2d};
use crate::kernel::expr::ops::division::{is_small, to_double, to_long, SMALL};
use crate::kernel::expr::ops::kernels::{splat, V};
#[cfg(target_arch = "x86_64")]
use crate::kernel::simd::Isa;
use crate::kernel::simd::Tier;

use super::float::POW10_F64;
use super::operand::{lanes_of, Class, Form, Lanes, Longs};

/// The first word of a wide decimal that is NULL, and of no other.
const NULL_WORD: u64 = 1 << 63;

/// The doubles of a formula of [`Small`] are integers below it.
pub const LIMIT: f64 = SMALL as f64;
/// The digits of integers that are all below [`LIMIT`].
pub const EXACT_DIGITS: u32 = 15;

impl<const W: usize> Form for Words<W> {
    #[inline(always)]
    fn of_longs(Longs { value, is_null }: Longs) -> Self {
        let mut words = [(value >> splat(63)).cast::<u64>(); W];
        words[W - 1] = value.cast();
        or_null(is_null, words)
    }

    /// The words of the values in more words, or in fewer, which hold them.
    #[inline(always)]
    fn of_words<const FROM: usize>(words: Words<FROM>) -> Self {
        let sign = (words[0].cast::<i64>() >> splat(63)).cast::<u64>();
        let mut resized = [sign; W];
        each_word::<W>(
            #[inline(always)]
            |word| {
                if let Some(at) = (word + FROM).checked_sub(W) {
                    resized[word] = words[at];
                }
            },
        );
        if FROM == W {
            resized
        } else {
            or_null(is_null(words), resized)
        }
    }
}

/// The lanes of a wide decimal that are NULL.
#[inline(always)]
pub fn is_null<const W: usize>(words: Words<W>) -> Lanes64 {
    words[0].simd_eq(splat(NULL_WORD))
}

/// NULL in the lanes of `is_null`, `words` in the others.
#[inline(always)]
pub fn or_null<const W: usize>(is_null: Lanes64, mut words: Words<W>) -> Words<W> {
    each_word::<W>(
        #[inline(always)]
        |word| {
            let null = splat(if word == 0 { NULL_WORD } else { 0 });
            words[word] = is_null.select(null, words[word]);
        },
    );
    words
}

/// `-a`; the smallest value, NULL, wraps to itself.
#[inline(always)]
pub fn negate<const W: usize>(a: Words<W>) -> Words<W> {
    let mut negated = a;
    // the words below are all zeros
    let mut is_zero = Lanes64::splat(true);
    each_word::<W>(
        #[inline(always)]
        |word| {
            negated[word] = !a[word] - is_zero.to_simd().cast();
            is_zero &= a[word].simd_eq(splat(0));
        },
    );
    negated
}

/// The magnitude of `a`; that of NULL is NULL.
#[inline(always)]
pub fn magnitude<const W: usize>(a: Words<W>) -> Words<W> {
    // `(a ^ sign) - sign`: the words below had a borrow while they were zeros
    let is_negative = a[0].cast::<i64>().simd_lt(splat(0));
    let sign = is_negative.to_simd().cast::<u64>();
    let mut value = a;
    let mut carries = is_negative;
    each_word::<W>(
        #[inline(always)]
        |word| {
            let flipped = a[word] ^ sign;
            value[word] = flipped - carries.to_simd().cast::<u64>();
            // the sum with the carry passes the word
            carries &= flipped.simd_eq(splat(u64::MAX));
        },
    );
    value
}

/// `a + b`, or `a - b` with `IS_SUB`, in as many words, NULL where either is.
#[inline(always)]
pub fn sum<const IS_SUB: bool, const W: usize>(a: Words<W>, b: Words<W>) -> Words<W> {
    let mut sum = a;
    // the carry, or the borrow, of the word below
    let mut carries = Lanes64::splat(false);
    each_word::<W>(
        #[inline(always)]
        |word| {
            let (a, b, carry) = (a[word], b[word], carries.to_simd().cast::<u64>());
            let (value, has_carry) = if IS_SUB {
                let value = a - b;
                (
                    value + carry,
                    a.simd_lt(b) | carries & value.simd_eq(splat(0)),
                )
            } else {
                let value = a + b;
                (
                    value - carry,
                    value.simd_lt(a) | carries & value.simd_eq(splat(u64::MAX)),
                )
            };
            sum[word] = value;
            carries = has_carry;
        },
    );
    or_null(is_null(a) | is_null(b), sum)
}

/// The lanes where `a` is less than `b`, and those where they are equal. NULL
/// is the smallest value, and equals itself.
#[inline(always)]
pub fn compare<const W: usize>(a: Words<W>, b: Words<W>) -> (Lanes64, Lanes64) {
    // of the words from here down
    let mut is_less = Lanes64::splat(false);
    let mut is_equal = Lanes64::splat(true);
    each_word::<W>(
        #[inline(always)]
        |word| {
            let (a, b) = (a[word], b[word]);
            let is_less_here = if word == 0 {
                // the highest word is signed
                a.cast::<i64>().simd_lt(b.cast())
            } else {
                a.simd_lt(b)
            };
            let is_equal_here = a.simd_eq(b);
            is_less = is_less_here | is_equal_here & is_less;
            is_equal &= is_equal_here;
        },
    );
    (is_less, is_equal)
}

/// The instruction sets with at least four lanes of 64 bits.
#[cfg(target_arch = "x86_64")]
fn is_wide(tier: Tier) -> bool {
    matches!(tier.isa(), Isa::Avx2 | Isa::Avx512)
}

/// The instruction sets with at least four lanes of 64 bits.
#[cfg(not(target_arch = "x86_64"))]
fn is_wide(_: Tier) -> bool {
    false
}

/// Whether [`product`] pays on `tier`: one instruction multiplies the halves of
/// four or eight rows there. SSE2 multiplies those of two, and neither SSE2
/// nor NEON computes the 128 bits of a row with fewer instructions than the
/// multiplication of the scalar registers.
pub fn multiplies(tier: Tier) -> bool {
    is_wide(tier)
}

/// Whether [`compare`] and a choice between values of 128 bits pay on `tier`:
/// two lanes order fewer rows than the borrow of the scalar registers does.
pub fn orders_words(tier: Tier) -> bool {
    is_wide(tier)
}

/// Whether `tier` multiplies and adds with one rounding in an instruction. All
/// but SSE2 do; there it is a call for each lane.
pub fn fuses(tier: Tier) -> bool {
    is_wide(tier) || cfg!(target_arch = "aarch64")
}

/// `a * b` in 128 bits, NULL where either is.
#[inline(always)]
pub fn product(a: Longs, b: Longs) -> Words<2> {
    let is_null = a.is_null | b.is_null;
    let present = |value: V<i64>| is_null.select(splat(0), value);
    let (a, b) = (present(a.value), present(b.value));
    let low = |value: V<i64>| value.cast::<i32>().cast::<i64>();
    let (small_a, small_b) = (low(a), low(b));
    let words = if (a.simd_eq(small_a) & b.simd_eq(small_b)).all() {
        let product = small_a * small_b;
        [(product >> splat(63)).cast(), product.cast()]
    } else {
        long_product(a, b)
    };
    or_null(is_null, words)
}

/// `a * b` in 128 bits, from the products of their halves: with `a = p * 2^32
/// + q` and `b = r * 2^32 + s`, unsigned, it is `pr * 2^64 + (ps + qr) * 2^32
/// + qs`, less `b * 2^64` for a negative `a` and `a * 2^64` for a negative `b`.
#[inline(always)]
fn long_product(a: V<i64>, b: V<i64>) -> Words<2> {
    let half = splat(32);
    let is_negative = |value: V<i64>| (value >> splat(63)).cast::<u64>();
    let (minus_a, minus_b) = (is_negative(a), is_negative(b));
    let (a, b) = (a.cast::<u64>(), b.cast::<u64>());
    let low = |value: V<u64>| value & splat(u32::MAX as u64);
    let (p, q, r, s) = (a >> half, low(a), b >> half, low(b));
    // no sum passes 64 bits: (2^32 - 1)^2 + 2 * (2^32 - 1) = 2^64 - 1
    let lowest = q * s;
    let first = q * r + (lowest >> half);
    let second = p * s + low(first);
    let high = p * r + (first >> half) + (second >> half);
    [
        high - (minus_a & b) - (minus_b & a),
        second << half | low(lowest),
    ]
}

/// [`LANES`] decimals as doubles.
#[derive(Copy, Clone)]
pub struct Small {
    /// The integer of a lane of `is_known`, below [`LIMIT`]; any number in the
    /// others.
    pub value: V<f64>,
    pub is_known: Lanes64,
    pub is_null: Lanes64,
}

impl Small {
    #[inline(always)]
    fn of(values: V<i64>, is_known: Lanes64, is_null: Lanes64) -> Self {
        Self {
            value: to_double(values),
            is_known: is_small(values) & is_known,
            is_null,
        }
    }

    /// The values times `power`.
    #[inline(always)]
    pub fn times(self, power: f64) -> Self {
        let value = self.value * splat(power);
        Self {
            value,
            is_known: self.is_known & is_exact(value),
            is_null: self.is_null,
        }
    }
}

impl Form for Small {
    #[inline(always)]
    fn of_longs(Longs { value, is_null }: Longs) -> Self {
        Self::of(value, Lanes64::splat(true), is_null)
    }

    #[inline(always)]
    fn of_words<const W: usize>(words: Words<W>) -> Self {
        let values = words[W - 1].cast::<i64>();
        let sign = (values >> splat(63)).cast::<u64>();
        let mut rest = splat(0);
        each_word::<W>(
            #[inline(always)]
            |word| {
                if word < W - 1 {
                    rest |= words[word] ^ sign;
                }
            },
        );
        Self::of(values, rest.simd_eq(splat(0)), is_null(words))
    }
}

/// [`LANES`] decimals, each the sum of two doubles: the closest one and what it
/// lacks. The sum of a decimal past `2^106` errs by less than `2^-103` of it.
#[derive(Copy, Clone)]
pub struct Pairs {
    pub high: V<f64>,
    pub low: V<f64>,
}

impl Form for Pairs {
    #[inline(always)]
    fn of_longs(Longs { value, .. }: Longs) -> Self {
        let high = l2d(value);
        // For `value` in `[2^63 - 512, 2^63 - 1]`, `high == 2^63` and `d2l(high)` wraps to
        // `i64::MIN`, so wrapping subtraction `value - d2l(high)` yields exact `value - 2^63`.
        Self { high, low: to_double(value - d2l(high)) }
    }

    #[inline(always)]
    fn of_words<const W: usize>(words: Words<W>) -> Self {
        const HALF: f64 = (1u64 << 32) as f64;
        // the unit of the higher half of the first word
        let mut unit = (1..W).fold(HALF, |unit, _| unit * HALF * HALF);
        let (mut high, mut low) = (splat(0.0), splat(0.0));
        let mut add = |half: V<i64>| {
            // `high` is 0 or no less than a whole unit of the halves before,
            // which `part` is below, so its sum tells exactly what it lacks
            let part = to_double(half) * splat(unit);
            let sum = high + part;
            low += part - (sum - high);
            high = sum;
            unit /= HALF;
        };
        each_word::<W>(
            #[inline(always)]
            |index| {
                // `each_word` starts with the last word, the sum with the first
                let word = W - 1 - index;
                add(if word == 0 {
                    // the sign is in the highest half
                    words[0].cast::<i64>() >> splat(32)
                } else {
                    (words[word] >> splat(32)).cast()
                });
                add((words[word] & splat(u32::MAX as u64)).cast());
            },
        );
        Self { high, low }
    }
}

impl Pairs {
    /// The doubles closest to the quotients by `power`, and the lanes where they
    /// are known: where an error far above that of the quotient, less than
    /// `2^-101` of it, changes nothing. It does next to a value half way between
    /// two doubles alone.
    #[inline(always)]
    pub fn quotient(self, power: V<f64>) -> (V<f64>, Lanes64) {
        let first = self.high / power;
        let rest = (first.mul_add(-power, self.high) + self.low) / power;
        let error = first.abs() * splat(1.0 / (1u128 << 100) as f64);
        let quotient = first + (rest - error);
        (quotient, quotient.simd_eq(first + (rest + error)))
    }
}

/// The lanes whose integers a formula of [`Small`] computed exactly.
#[inline(always)]
pub fn is_exact(value: V<f64>) -> Lanes64 {
    value.abs().simd_lt(splat(LIMIT))
}

/// `a * power / b`, rounded half to even, of integers `a` and `b` below [`LIMIT`]
/// and a power that is a double; `estimate` divides by `b`, within three roundings.
/// It is exact below half of [`LIMIT`], and NaN beyond.
///
/// The estimate of such a quotient is less than half a unit off before it rounds,
/// so it is the quotient or the integer next to it: the remainder tells. The dividend
/// and the product of quotient and divisor are integers below `2^102`, each the sum
/// of two doubles, whose differences are integers a double holds, as the remainder
/// is, of the magnitude of `b` at most.
#[inline(always)]
pub fn rounded_quotient(
    a: V<f64>,
    power: V<f64>,
    b: V<f64>,
    estimate: impl Fn(V<f64>) -> V<f64>,
) -> V<f64> {
    let dividend = a * power;
    let quotient = estimate(dividend).round_ties_even();
    let product = quotient * b;
    let rest = a.mul_add(power, -dividend) - quotient.mul_add(b, -product);
    let remainder = (dividend - product) + rest;
    let (twice, whole) = (remainder.abs() * splat(2.0), b.abs());
    let half = quotient * splat(0.5);
    let is_odd = half.simd_ne(half.trunc());
    let is_next = twice.simd_gt(whole) | twice.simd_eq(whole) & is_odd;
    let next = quotient + splat(1.0).copysign(remainder * b);
    let is_known = quotient.abs().simd_le(splat(LIMIT / 2.0));
    is_known.select(is_next.select(next, quotient), splat(f64::NAN))
}

/// `10^k` for a formula of [`Small`]: NaN, which leaves every lane unknown,
/// for a power that is no DOUBLE.
pub fn power(k: u32) -> f64 {
    POW10_F64.get(k as usize).copied().unwrap_or(f64::NAN)
}

/// A power of ten that divides the integers of a [`Small`], by a multiplication
/// with its reciprocal: x86-64 divides doubles in the time of ten products.
///
/// A quotient `x / d` below an integer or a half is at least `1 / d` below it.
/// The reciprocal is above `1 / d`, by less than one part in 2^52, and the product
/// rounds by at most one in 2^53. So for `x` up to [`LIMIT`] it stays below that
/// DOUBLE too, and is no less than the one before, which the quotient may equal.
#[derive(Copy, Clone)]
pub struct PowerOfTen {
    pub value: f64,
    reciprocal: f64,
}

impl PowerOfTen {
    /// `10^k`, one of [`POW10_F64`], or NaN.
    pub fn new(k: u32) -> Self {
        let value = power(k);
        let nearest = 1.0 / value;
        // the error of a quotient is a DOUBLE
        let is_below = nearest.mul_add(value, -1.0) < 0.0;
        let reciprocal = if is_below { nearest.next_up() } else { nearest };
        Self { value, reciprocal }
    }

    /// The quotients of integers up to [`LIMIT`], truncated.
    #[inline(always)]
    pub fn truncated(self, x: V<f64>) -> V<f64> {
        (x * splat(self.reciprocal)).trunc()
    }

    /// The integers closest to the quotients of integers up to [`LIMIT`], a half
    /// away from zero.
    #[inline(always)]
    pub fn rounded(self, x: V<f64>) -> V<f64> {
        (x * splat(self.reciprocal)).round()
    }
}

/// The decimals of the integers `value`, exact and no larger than [`LIMIT`] where
/// `is_known`, and NULL where `is_null`, in the class `T`, and the bits of those
/// lanes.
#[inline(always)]
pub fn stored<T: Class>(value: V<f64>, is_known: Lanes64, is_null: Lanes64) -> (Lanes<T>, u64) {
    // x86-64 converts no larger double, AArch64 would not tell
    debug_assert!((!is_known | is_null | value.abs().simd_le(splat(LIMIT))).all());
    let values = Longs { value: to_long(value), is_null };
    (lanes_of::<T>(values), (is_known | is_null).to_bitmask())
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::kernel::expr::ops::kernels::LANES;
    use rand::rngs::StdRng;
    use rand::{Rng, RngExt, SeedableRng};

    /// `a * power / b`, rounded half to even, in integers.
    fn quotient_of(a: i64, power: i128, b: i64) -> i128 {
        let (dividend, divisor) = (a as i128 * power, b as i128);
        let (floor, rest) = (
            dividend.div_euclid(divisor),
            dividend.rem_euclid(divisor) * 2,
        );
        // the remainder is not negative: the next quotient is on the side of `b`
        let is_next = rest > divisor.abs() || rest == divisor.abs() && floor % 2 != 0;
        floor + if is_next { divisor.signum() } else { 0 }
    }

    #[test]
    fn powers_of_ten_divide_and_round() {
        let mut rng = StdRng::seed_from_u64(crate::kernel::test_seed());
        for k in 0..POW10_F64.len() as u32 {
            let (power, by) = (10i128.pow(k), PowerOfTen::new(k));
            assert_eq!(by.value as i128, power);
            for _ in 0..20_000 {
                let integers: [i64; LANES] = std::array::from_fn(|_| {
                    // around a multiple of half the power, up to the limit
                    let any = rng.next_u64() as i64 >> rng.random_range(12..64);
                    let half = (power / 2).clamp(1, SMALL as i128) as i64;
                    let near = any / half * half + rng.random_range(-1..2);
                    let integer = if rng.random() { any } else { near };
                    let edge = rng.random_range(0..100) == 0;
                    let integer = if edge {
                        SMALL * integer.signum()
                    } else {
                        integer
                    };
                    integer.clamp(-SMALL, SMALL)
                });
                let x = V::from_array(integers.map(|integer| integer as f64));
                let truncated = by.truncated(x).to_array();
                let rounded = by.rounded(x).to_array();
                for (lane, integer) in integers.into_iter().enumerate() {
                    let integer = integer as i128;
                    let expected = integer / power;
                    assert_eq!(truncated[lane] as i128, expected, "{integer} / 10^{k}");
                    let magnitude = (integer.abs() * 2 + power) / (power * 2);
                    let expected = magnitude * integer.signum();
                    assert_eq!(rounded[lane] as i128, expected, "{integer} / 10^{k}");
                }
            }
        }
    }

    #[test]
    fn quotients_round_half_to_even() {
        const SMALL_BITS: u32 = 51;
        let mut rng = StdRng::seed_from_u64(crate::kernel::test_seed());
        let mut known = 0;
        for round in 0..100_000 {
            let power = 10i128.pow(rng.random_range(0..19));
            let (mut a, mut b) = ([0i64; LANES], [0i64; LANES]);
            for (a, b) in a.iter_mut().zip(&mut b) {
                let mut below = |bits| rng.next_u64() as i64 >> (63 - rng.random_range(0..=bits));
                (*a, *b) = (below(SMALL_BITS), below(SMALL_BITS));
                if round % 2 == 0 {
                    // next to a tie of its quotient, or one
                    let half = below(20) | 1;
                    (*a, *b) = ((2 * below(28) + 1) * half + below(1), 2 * half);
                }
                *b = if *b == 0 { 1 } else { *b };
            }
            let [x, y] = [a, b].map(|values| V::from_array(values.map(|value| value as f64)));
            let inverse = splat(1.0) / y;
            let power_of_ten = splat(power as f64);
            for quotients in [
                rounded_quotient(x, power_of_ten, y, |dividend| dividend / y),
                rounded_quotient(x, power_of_ten, y, |dividend| dividend * inverse),
            ] {
                for (lane, quotient) in quotients.to_array().into_iter().enumerate() {
                    let expected = quotient_of(a[lane], power, b[lane]);
                    if quotient.is_nan() {
                        assert!(expected.abs() >= (SMALL / 2 - 1) as i128);
                        continue;
                    }
                    known += 1;
                    assert_eq!(
                        quotient as i128, expected,
                        "{} * {power} / {}",
                        a[lane], b[lane]
                    );
                }
            }
        }
        assert!(known > 100_000, "{known}");
    }

    #[test]
    fn pairs_of_longs_exact_near_i64_bounds() {
        let mut samples = Vec::new();
        samples.extend((i64::MAX - 1024)..=i64::MAX);
        samples.extend(i64::MIN..=(i64::MIN + 1024));
        samples.extend([
            0i64,
            1,
            -1,
            (1i64 << 53) - 1,
            1i64 << 53,
            (1i64 << 53) + 1,
            9_223_372_036_854_775_679_i64,
            9_223_372_036_854_775_625_i64,
            9_223_372_036_854_775_579_i64,
        ]);
        for chunk in samples.chunks(LANES) {
            let mut arr = [0i64; LANES];
            arr[..chunk.len()].copy_from_slice(chunk);
            let pair = Pairs::of_longs(Longs {
                value: V::from_array(arr),
                is_null: Lanes64::splat(false),
            });
            for lane in 0..chunk.len() {
                let high = pair.high[lane];
                let low = pair.low[lane];
                let exact = (high as i128) + (low as i128);
                assert_eq!(
                    exact, arr[lane] as i128,
                    "value={} high={high} low={low}",
                    arr[lane]
                );
            }
        }
    }
}
