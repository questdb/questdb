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

//! Between floating point and decimal digits: the shortest digits that read
//! as a DOUBLE or a FLOAT, and the DOUBLE or the FLOAT closest to digits.
//!
//! Both directions multiply by a power of ten of 128 bits. [`POW5`] holds the
//! powers, which the compiler computes: a power of ten and the power of five
//! with the same exponent differ in their binary exponent alone.
//!
//! [`shortest`] is Schubfach, the algorithm of the JDK's `Double.toString`: R.
//! Giulietti, "The Schubfach way to render doubles". It takes three
//! multiplications and no loop. [`nearest`] is the algorithm of Eisel and
//! Lemire, see D. Lemire, "Number Parsing at a Gigabyte per Second".

/// The least and the largest exponent of ten [`POW5`] covers: those of the
/// digits that read as a DOUBLE, and of the ones a DOUBLE scales by.
const MIN_POWER: i32 = -342;
const MAX_POWER: i32 = 324;

const POWERS: usize = (MAX_POWER - MIN_POWER + 1) as usize;

/// The first 128 bits of `5^e` for each exponent `e` from [`MIN_POWER`] on,
/// the first of them set, truncated.
static POW5: [u128; POWERS] = powers_of_five();

const fn powers_of_five() -> [u128; POWERS] {
    /// Words of 32 bits, the least significant first, that hold `5^324`, and
    /// `2^960`, of which the quotient by `5^342` has 128 bits and more.
    const WORDS: usize = 31;

    const fn first_bits(number: &[u32; WORDS]) -> u128 {
        let mut top = WORDS - 1;
        while number[top] == 0 {
            top -= 1;
        }
        let shift = number[top].leading_zeros();
        let mut out = 0u128;
        let mut word = 0;
        while word < 5 {
            let value = if top >= word {
                number[top - word] as u128
            } else {
                0
            };
            // word 0 ends at the first bit of the result once shifted left
            let left = 96 - 32 * word as i32 + shift as i32;
            out |= if left >= 0 {
                value << left
            } else {
                value >> -left
            };
            word += 1;
        }
        out
    }

    let mut out = [0; POWERS];
    let zero = -MIN_POWER as usize;
    let mut number = [0u32; WORDS];
    number[0] = 1;
    let mut at = zero;
    while at < POWERS {
        out[at] = first_bits(&number);
        let mut carry = 0u64;
        let mut word = 0;
        while word < WORDS {
            let product = number[word] as u64 * 5 + carry;
            number[word] = product as u32;
            carry = product >> 32;
            word += 1;
        }
        at += 1;
    }
    // a quotient of a quotient, each truncated, is the truncated quotient by
    // the product of the divisors
    number = [0; WORDS];
    number[WORDS - 1] = 1;
    at = zero;
    while at > 0 {
        at -= 1;
        let mut remainder = 0u64;
        let mut word = WORDS;
        while word > 0 {
            word -= 1;
            let dividend = remainder << 32 | number[word] as u64;
            number[word] = (dividend / 5) as u32;
            remainder = dividend % 5;
        }
        out[at] = first_bits(&number);
    }
    out
}

/// The entry of `power` in [`POW5`]; one outside of it is zero.
#[inline(always)]
fn pow5(power: i32) -> u128 {
    POW5.get(power.wrapping_sub(MIN_POWER) as usize)
        .copied()
        .unwrap_or(0)
}

#[inline(always)]
fn high(a: u64, b: u64) -> u64 {
    ((a as u128 * b as u128) >> 64) as u64
}

/// A binary floating-point type.
pub trait Float: Copy + PartialEq + 'static {
    /// The bits of the fraction.
    const FRACTION_BITS: u32;
    /// The biased exponent of the infinities.
    const INFINITY: i32;
    /// The biased exponent of 1.
    const BIAS: i32 = Self::INFINITY / 2;
    /// The exponents of ten outside of which every digits read as zero, or as
    /// infinity.
    const MIN_POWER: i32;
    const MAX_POWER: i32;
    /// The exponents of ten between which digits may lie half way between two
    /// values.
    const MIN_TIE: i32;
    const MAX_TIE: i32;
    /// The largest exponent of ten whose power is exactly a value.
    const EXACT_POWER: i32;
    /// The fewest digits [`shortest`] tells a value by: Java prints the
    /// closest number of two digits for a FLOAT that one digit tells apart.
    const MIN_DIGITS: u32;

    /// The value of the bits, which a `u64` holds.
    fn of_bits(bits: u64) -> Self;

    /// The bits of the magnitude.
    fn magnitude_bits(self) -> u64;

    /// The value with the other sign.
    fn negated(self) -> Self;

    /// `digits * 10^power`, rounded once: `digits` has at most
    /// `FRACTION_BITS + 1` bits, and `power` is at most [`Self::EXACT_POWER`]
    /// away from 0.
    fn exact(digits: u64, power: i32) -> Self;
}

impl Float for f64 {
    const FRACTION_BITS: u32 = 52;
    const INFINITY: i32 = 0x7FF;
    const MIN_POWER: i32 = -342;
    const MAX_POWER: i32 = 308;
    const MIN_TIE: i32 = -4;
    const MAX_TIE: i32 = 23;
    const EXACT_POWER: i32 = 22;
    const MIN_DIGITS: u32 = 1;

    #[inline(always)]
    fn of_bits(bits: u64) -> Self {
        Self::from_bits(bits)
    }

    #[inline(always)]
    fn magnitude_bits(self) -> u64 {
        self.to_bits() & (u64::MAX >> 1)
    }

    #[inline(always)]
    fn negated(self) -> Self {
        -self
    }

    #[inline(always)]
    fn exact(digits: u64, power: i32) -> Self {
        const POW10: [f64; 32] = {
            let mut out = [1.0; 32];
            let mut at = 1;
            // 10^22 is the last whose bits a DOUBLE holds
            while at < 23 {
                out[at] = out[at - 1] * 10.0;
                at += 1;
            }
            out
        };
        let digits = digits as f64;
        let scale = POW10[power.unsigned_abs() as usize % POW10.len()];
        if power < 0 {
            digits / scale
        } else {
            digits * scale
        }
    }
}

impl Float for f32 {
    const FRACTION_BITS: u32 = 23;
    const INFINITY: i32 = 0xFF;
    const MIN_POWER: i32 = -65;
    const MAX_POWER: i32 = 38;
    const MIN_TIE: i32 = -17;
    const MAX_TIE: i32 = 10;
    const EXACT_POWER: i32 = 10;
    const MIN_DIGITS: u32 = 2;

    #[inline(always)]
    fn of_bits(bits: u64) -> Self {
        Self::from_bits(bits as u32)
    }

    #[inline(always)]
    fn magnitude_bits(self) -> u64 {
        (self.to_bits() & (u32::MAX >> 1)) as u64
    }

    #[inline(always)]
    fn negated(self) -> Self {
        -self
    }

    #[inline(always)]
    fn exact(digits: u64, power: i32) -> Self {
        const POW10: [f32; 16] = {
            let mut out = [1.0; 16];
            let mut at = 1;
            while at < 11 {
                out[at] = out[at - 1] * 10.0;
                at += 1;
            }
            out
        };
        let digits = digits as f32;
        let scale = POW10[power.unsigned_abs() as usize % POW10.len()];
        if power < 0 {
            digits / scale
        } else {
            digits * scale
        }
    }
}

/// The number `digits * 10^exponent`.
#[derive(Copy, Clone, Debug, PartialEq, Eq)]
pub struct Decimal {
    pub digits: u64,
    pub exponent: i32,
}

/// The shortest decimal that reads as the magnitude of `value`, finite: of
/// several the closest, and of two as close the one whose last digit is even.
/// Its digits end in no zero, but for the value 0.
#[inline]
pub fn shortest<F: Float>(value: F) -> Decimal {
    let bits = value.magnitude_bits();
    if bits == 0 {
        return Decimal { digits: 0, exponent: 0 };
    }
    let hidden = 1u64 << F::FRACTION_BITS;
    let fraction = bits & (hidden - 1);
    let biased = (bits >> F::FRACTION_BITS) as i32;
    // the exponent of the last bit of a subnormal value
    let least = 1 - F::BIAS - F::FRACTION_BITS as i32;
    let decimal = if biased == 0 {
        if F::MIN_DIGITS > 1 && fraction < 8 {
            // a step of ten times the precision gives such a value two digits
            schubfach::<F>(fraction * 10, least, false, -1)
        } else {
            schubfach::<F>(fraction, least, false, 0)
        }
    } else {
        let mantissa = fraction | hidden;
        let exponent = least + biased - 1;
        let shift = exponent.unsigned_abs();
        if exponent < 0 && shift <= F::FRACTION_BITS && mantissa.trailing_zeros() >= shift {
            // an integer below 2^FRACTION_BITS+1, which no shorter one reads as
            Decimal { digits: mantissa >> shift, exponent: 0 }
        } else {
            schubfach::<F>(mantissa, exponent, fraction == 0 && biased > 1, 0)
        }
    };
    without_zeros(decimal)
}

/// The shortest decimal of `mantissa * 2^q`, times `10^scale`. `is_uneven`:
/// the value below is half as far as the one above.
#[inline(always)]
fn schubfach<F: Float>(mantissa: u64, q: i32, is_uneven: bool, scale: i32) -> Decimal {
    const LOW_63: u64 = u64::MAX >> 1;
    // floor(log10(2^q)), or of 3/4 of it, and floor(log2(10^-k))
    let offset = if is_uneven { -274_743_187_321 } else { 0 };
    let k = ((q as i64 * 661_971_961_083 + offset) >> 41) as i32;
    let log2 = ((-k as i64 * 913_124_641_741) >> 38) as i32;
    let shift = (q + log2 + 2) as u32 & 63;
    // 10^-k, rounded up to 126 bits
    let power = (pow5(-k) >> 2) + 1;
    let (g1, g0) = ((power >> 63) as u64, power as u64 & LOW_63);
    // the product with 10^-k, whose last bit tells whether it is truncated
    let scaled = |value: u64| {
        let value = value << shift;
        let product = g1 as u128 * value as u128;
        let sum = (product as u64 >> 1) + high(g0, value);
        ((product >> 64) as u64 + (sum >> 63)) | ((sum & LOW_63) + LOW_63) >> 63
    };
    // the value and the ends of the interval that reads as it, four times
    let is_odd = mantissa & 1;
    let value = scaled(mantissa << 2);
    let low = scaled((mantissa << 2) - if is_uneven { 1 } else { 2 }) + is_odd;
    let high_end = scaled((mantissa << 2) + 2);
    let holds = |digits: u64| (low <= digits << 2, (digits << 2) + is_odd <= high_end);

    let below = value >> 2;
    if below >= 10u64.pow(F::MIN_DIGITS) {
        // one digit fewer
        let (tens, more_tens) = (below / 10 * 10, below / 10 * 10 + 10);
        let (is_down, is_up) = (holds(tens).0, holds(more_tens).1);
        if is_down != is_up {
            let digits = if is_down { tens } else { more_tens };
            return Decimal { digits, exponent: k + scale };
        }
    }
    let above = below + 1;
    let (is_down, is_up) = (holds(below).0, holds(above).1);
    let is_below = if is_down != is_up {
        is_down
    } else {
        // the closer one
        let middle = (below + above) << 1;
        value < middle || value == middle && below & 1 == 0
    };
    Decimal {
        digits: if is_below { below } else { above },
        exponent: k + scale,
    }
}

/// `decimal` with its trailing zeros in the exponent.
#[inline(always)]
fn without_zeros(decimal: Decimal) -> Decimal {
    let Decimal { mut digits, mut exponent } = decimal;
    // digits is no 0, so the loops end
    if digits.is_multiple_of(100_000_000) {
        digits /= 100_000_000;
        exponent += 8;
    }
    if digits.is_multiple_of(10_000) {
        digits /= 10_000;
        exponent += 4;
    }
    while digits.is_multiple_of(10) && digits != 0 {
        digits /= 10;
        exponent += 1;
    }
    Decimal { digits, exponent }
}

/// The value closest to `digits * 10^exponent`, or `None` where the digits lie
/// too close to the middle of two values for 128 bits of the power to tell.
/// `is_truncated`: more digits follow the last one, not all of them zero.
#[inline(always)]
pub fn nearest<F: Float>(digits: u64, exponent: i32, is_truncated: bool) -> Option<F> {
    if digits == 0 {
        return Some(F::of_bits(0));
    }
    if !is_truncated
        && exponent.unsigned_abs() <= F::EXACT_POWER as u32
        && digits < (2 << F::FRACTION_BITS).min(1 << 32)
    {
        // Clinger: two values without an error, rounded once. That holds for more
        // digits of a DOUBLE, but numbers computed at random lie on both sides of
        // 2^53, and a branch between them costs more than it saves
        return Some(F::exact(digits, exponent));
    }
    let value = eisel_lemire::<F>(digits, exponent)?;
    if is_truncated && eisel_lemire::<F>(digits + 1, exponent)? != value {
        return None;
    }
    Some(value)
}

#[inline(always)]
fn eisel_lemire<F: Float>(digits: u64, exponent: i32) -> Option<F> {
    let infinity = Some(F::of_bits((F::INFINITY as u64) << F::FRACTION_BITS));
    if exponent < F::MIN_POWER {
        return Some(F::of_bits(0));
    }
    if exponent > F::MAX_POWER {
        return infinity;
    }
    let zeros = digits.leading_zeros();
    let digits = digits << zeros;
    // 5^-27 to 5^-1 round up, so that digits half way between two values
    // give a product that ends in zeros
    let power = pow5(exponent) + u128::from((-27..0).contains(&exponent));
    let mut product = digits as u128 * (power >> 64);
    if (product >> 64) as u64 & (u64::MAX >> (F::FRACTION_BITS + 3))
        == u64::MAX >> (F::FRACTION_BITS + 3)
    {
        // the low half of the power may carry into the bits of the result
        product = product.wrapping_add((digits as u128 * (power as u64 as u128)) >> 64);
    }
    let (upper, lower) = ((product >> 64) as u64, product as u64);
    if lower == u64::MAX && !(-27..=55).contains(&exponent) {
        return None;
    }
    let has_top_bit = (upper >> 63) as u32;
    let shift = has_top_bit + 64 - F::FRACTION_BITS - 3;
    // the bits of the mantissa and one more to round by
    let mut mantissa = upper >> shift;
    // floor(log2(10^exponent)) + 63
    let log2 = ((exponent * (152_170 + 65_536)) >> 16) + 63;
    let mut biased = log2 + has_top_bit as i32 - zeros as i32 + F::BIAS;
    let round = |mantissa: u64| (mantissa + (mantissa & 1)) >> 1;
    if biased <= 0 {
        // a subnormal value, or zero
        let shift = 1 - biased;
        if shift >= 64 {
            return Some(F::of_bits(0));
        }
        // a mantissa that rounds up to a normal value carries into the
        // exponent
        return Some(F::of_bits(round(mantissa >> shift)));
    }
    if lower <= 1
        && (F::MIN_TIE..=F::MAX_TIE).contains(&exponent)
        && mantissa & 3 == 1
        && mantissa << shift == upper
    {
        // half way between two values: the even one is below
        mantissa &= !1;
    }
    mantissa = round(mantissa);
    if mantissa >= 2 << F::FRACTION_BITS {
        mantissa = 1 << F::FRACTION_BITS;
        biased += 1;
    }
    if biased >= F::INFINITY {
        return infinity;
    }
    let fraction = mantissa & ((1 << F::FRACTION_BITS) - 1);
    Some(F::of_bits((biased as u64) << F::FRACTION_BITS | fraction))
}

#[cfg(test)]
mod tests {
    use super::*;
    use rand::rngs::StdRng;
    use rand::{RngExt, SeedableRng};

    /// Values on both sides of every power of two and of ten, and random bits
    /// of every exponent.
    fn doubles() -> Vec<f64> {
        let mut out = Vec::new();
        for exponent in 0..0x7FFu64 {
            for fraction in [0, 1, 2, (1 << 52) - 1, 1 << 51] {
                out.push(f64::from_bits(exponent << 52 | fraction));
            }
        }
        for power in -323..=308 {
            let value: f64 = format!("1e{power}").parse().unwrap();
            for bits in value.to_bits() - 2..=value.to_bits() + 2 {
                out.push(f64::from_bits(bits));
            }
        }
        out.extend((0..5_000).map(f64::from_bits));
        let mut random = StdRng::seed_from_u64(0x5EED);
        for _ in 0..200_000 {
            out.push(f64::from_bits(random.random::<u64>() >> 1));
            out.push(random.random_range(0..1u64 << 53) as f64 / 1e4);
        }
        out.retain(|value| value.is_finite() && *value != 0.0);
        out
    }

    fn floats() -> Vec<f32> {
        // a prime step reaches every exponent with many fractions
        (0..0x7F80_0000)
            .step_by(7_919)
            .chain(0..5_000)
            .chain((0..0xFF).flat_map(|e: u32| [e << 23, e << 23 | 1, (e << 23) + 0x7F_FFFF]))
            .map(f32::from_bits)
            .filter(|&value| value != 0.0)
            .collect()
    }

    /// The digits of `text`, `d.ddde±x`, as the standard library prints them.
    fn parse(text: &str) -> Decimal {
        let (digits, exponent) = text.split_once('e').unwrap();
        let fraction = digits.split_once('.').map_or(0, |(_, f)| f.len()) as i32;
        let digits = digits.replace('.', "").parse().unwrap();
        without_zeros(Decimal {
            digits,
            exponent: exponent.parse::<i32>().unwrap() - fraction,
        })
    }

    #[test]
    fn the_powers_hold_the_first_bits_of_powers_of_five() {
        for power in 0..=55 {
            let exact = 5u128.pow(power as u32);
            assert_eq!(pow5(power), exact << exact.leading_zeros(), "{power}");
        }
        // the product of a power and its inverse is just below a power of two
        for power in 1..=324 {
            let (a, b) = (pow5(power) >> 64, pow5(-power) >> 64);
            let missing = (1 << 63) - ((a * b) >> 64);
            assert!((1..=2).contains(&missing), "{power} {missing}");
        }
    }

    #[test]
    fn the_shortest_digits_read_as_the_value() {
        for value in doubles() {
            let decimal = shortest(value);
            let text = format!("{}e{}", decimal.digits, decimal.exponent);
            assert_eq!(text.parse::<f64>(), Ok(value), "{text}");
            // the standard library prints the closest of the shortest too,
            // but the larger of two as close
            let other = parse(&format!("{value:e}"));
            if other != decimal {
                assert_eq!(decimal.exponent, other.exponent, "{value:e}");
                assert_eq!(decimal.digits & 1, 0, "{value:e}");
                assert_eq!(decimal.digits.abs_diff(other.digits), 1, "{value:e}");
            }
        }
    }

    #[test]
    fn zero_has_the_digit_zero() {
        let zero = Decimal { digits: 0, exponent: 0 };
        assert_eq!([shortest(0.0), shortest(-0.0), shortest(0f32)], [zero; 3]);
    }

    #[test]
    fn a_float_has_two_digits_at_least() {
        for value in floats() {
            let decimal = shortest(value);
            let text = format!("{}e{}", decimal.digits, decimal.exponent);
            assert_eq!(text.parse::<f32>(), Ok(value), "{text}");
            let other = parse(&format!("{value:e}"));
            let other = if other.digits < 10 {
                parse(&format!("{value:.1e}"))
            } else {
                other
            };
            if other != decimal {
                assert_eq!(decimal.exponent, other.exponent, "{value:e}");
                assert_eq!(decimal.digits & 1, 0, "{value:e}");
                assert_eq!(decimal.digits.abs_diff(other.digits), 1, "{value:e}");
            }
        }
    }

    /// Asserts that `digits * 10^exponent` reads as the standard library
    /// reads it, where it reads at all, and returns whether it does.
    fn reads(digits: u64, exponent: i32) -> bool {
        let text = format!("{digits}e{exponent}");
        let double = nearest::<f64>(digits, exponent, false);
        let float = nearest::<f32>(digits, exponent, false);
        if let Some(value) = double {
            assert_eq!(text.parse(), Ok(value), "{text}");
        }
        if let Some(value) = float {
            assert_eq!(text.parse(), Ok(value), "{text}");
        }
        double.is_some() && float.is_some()
    }

    #[test]
    fn digits_read_as_the_nearest_value() {
        let mut random = StdRng::seed_from_u64(0x5EED);
        let mut read = 0;
        let count = 300_000;
        for _ in 0..count {
            let digits = random.random::<u64>() >> random.random_range(0..64);
            read += reads(digits, random.random_range(-345..=310)) as u32;
        }
        // hardly any digits lie too close to a middle
        assert!(read > count - 10, "{read}");
        // the middles themselves: values with one bit more than the type
        for exponent in -30..30 {
            for _ in 0..1_000 {
                let digits = (random.random::<u64>() >> 10 | 1 << 53) | 1;
                reads(digits, exponent);
                reads(digits >> 29 | 1, exponent);
                if (0..=4).contains(&-exponent) {
                    reads(digits * 5u64.pow(-exponent as u32), exponent);
                }
            }
        }
        for value in doubles() {
            let decimal = shortest(value);
            assert!(reads(decimal.digits, decimal.exponent));
        }
    }

    #[test]
    fn digits_after_the_last_count() {
        // 2^53 + 1 is half way between two values: with more digits it is
        // closer to the one above
        let digits = (1 << 53) + 1;
        assert_eq!(nearest(digits, 0, false), Some(9_007_199_254_740_992f64));
        assert_eq!(nearest::<f64>(digits, 0, true), None);
        assert_eq!(nearest(1, 0, true), None::<f64>);
        assert_eq!(nearest(12, 1, false), Some(120f32));
    }
}
