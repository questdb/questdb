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
//! 256-bit integers and the powers of ten, for the decimals wider than a
//! machine word.
//!
//! A decimal computes on its magnitude, a [`U256`], and a sign: [`I256`]
//! holds the two's complement value that DECIMAL256 stores. Every function
//! is total: a caller that breaks a precondition gets a wrong number, never
//! a panic.
//!
//! No instruction set divides by a power of ten, so nothing here divides
//! where it can multiply: a 64-bit magnitude divides by 10^k through one
//! high multiplication ([`div_pow10_u64`]), and a wider one limb by limb
//! through the reciprocal of 10^k (Moller and Granlund, "Improved division
//! by invariant integers"). A division by a divisor known only at run time
//! computes that reciprocal once, from one 128-bit division.

use std::cmp::Ordering;

/// The largest number of digits, and the largest scale, of a decimal.
pub const MAX_DIGITS: u32 = 76;

const LIMB: u32 = 64;

/// An unsigned 256-bit integer.
#[derive(Copy, Clone, PartialEq, Eq, PartialOrd, Ord, Debug, Default)]
pub struct U256 {
    pub hi: u128,
    pub lo: u128,
}

/// A signed 256-bit integer in two's complement, the value of a DECIMAL256.
#[derive(Copy, Clone, PartialEq, Eq, PartialOrd, Ord, Debug, Default)]
pub struct I256 {
    pub hi: i128,
    pub lo: u128,
}

/// `10^k` for every scale and precision of a decimal.
pub const POW10: [U256; MAX_DIGITS as usize + 1] = {
    let mut table = [U256 { hi: 0, lo: 1 }; MAX_DIGITS as usize + 1];
    let mut k = 1;
    while k < table.len() {
        table[k] = table[k - 1].times_ten();
        k += 1;
    }
    table
};

/// `10^k` for the powers a `u64` holds.
pub const POW10_U64: [u64; 20] = {
    let mut table = [1u64; 20];
    let mut k = 1;
    while k < table.len() {
        table[k] = table[k - 1] * 10;
        k += 1;
    }
    table
};

/// The greatest power of ten a limb holds.
const LIMB_DIGITS: u32 = 19;

/// `(ceil(2^(64 + s) / 10^k), s)` with `s = floor(log2(10^k))`: the
/// multiplier and the shift of [`div_pow10_u64`]. The entry of `k = 0` is
/// not a division.
const MAGIC: [(u64, u32); 19] = {
    let mut table = [(0u64, 0u32); 19];
    let mut k = 1;
    while k < table.len() {
        let divisor = POW10_U64[k];
        let shift = divisor.ilog2();
        table[k] = (
            (((1u128 << (LIMB + shift)) - 1) / divisor as u128 + 1) as u64,
            shift,
        );
        k += 1;
    }
    table
};

/// The reciprocals of `10^k` for the powers a limb holds.
const POW10_RECIPROCAL: [Reciprocal; LIMB_DIGITS as usize + 1] = {
    let mut table = [Reciprocal::new(1); LIMB_DIGITS as usize + 1];
    let mut k = 1;
    while k < table.len() {
        table[k] = Reciprocal::new(POW10_U64[k]);
        k += 1;
    }
    table
};

/// `10^k`, or 1 past the largest precision of a decimal.
#[inline(always)]
pub fn pow10(k: u32) -> U256 {
    POW10.get(k as usize).copied().unwrap_or(U256::ONE)
}

/// `10^k`, or 1 past the powers a `u64` holds.
#[inline(always)]
pub fn pow10_u64(k: u32) -> u64 {
    POW10_U64.get(k as usize).copied().unwrap_or(1)
}

/// `n / 10^k` for `n < 2^63` and `k <= 18`: the error of the multiplier is
/// at most `2^(s + 1)`, so the product is exact for every such `n`.
#[inline(always)]
pub fn div_pow10_u64(n: u64, k: u32) -> u64 {
    match MAGIC.get(k as usize) {
        Some(&(multiplier, shift)) if k > 0 => {
            (((n as u128 * multiplier as u128) >> LIMB) as u64) >> (shift & 63)
        }
        _ => n,
    }
}

/// `n / 10^k`, rounded down, for `k <= 38`.
#[inline(always)]
pub fn div_pow10_u128(n: u128, k: u32) -> u128 {
    U256::of(n).div_pow10(k).lo
}

/// `a * b`, all 256 bits of it.
#[inline(always)]
pub fn mul_wide(a: u128, b: u128) -> U256 {
    let (a0, a1) = (a as u64 as u128, a >> LIMB);
    let (b0, b1) = (b as u64 as u128, b >> LIMB);
    let low = a0 * b0;
    let (cross1, cross2) = (a0 * b1, a1 * b0);
    // three values below 2^64: no carry leaves the sum
    let middle = (low >> LIMB) + (cross1 as u64 as u128) + (cross2 as u64 as u128);
    U256 {
        hi: a1 * b1 + (cross1 >> LIMB) + (cross2 >> LIMB) + (middle >> LIMB),
        lo: (middle << LIMB) | (low as u64 as u128),
    }
}

impl U256 {
    pub const ONE: Self = Self { hi: 0, lo: 1 };
    pub const ZERO: Self = Self { hi: 0, lo: 0 };

    #[inline(always)]
    pub const fn of(lo: u128) -> Self {
        Self { hi: 0, lo }
    }

    #[inline(always)]
    pub const fn is_zero(self) -> bool {
        self.hi | self.lo == 0
    }

    #[inline(always)]
    pub const fn is_odd(self) -> bool {
        self.lo & 1 != 0
    }

    /// The limbs, the least significant first.
    #[inline(always)]
    const fn limbs(self) -> [u64; 4] {
        [
            self.lo as u64,
            (self.lo >> LIMB) as u64,
            self.hi as u64,
            (self.hi >> LIMB) as u64,
        ]
    }

    #[inline(always)]
    const fn of_limbs(limbs: [u64; 4]) -> Self {
        Self {
            hi: ((limbs[3] as u128) << LIMB) | limbs[2] as u128,
            lo: ((limbs[1] as u128) << LIMB) | limbs[0] as u128,
        }
    }

    const fn times_ten(self) -> Self {
        let mut limbs = self.limbs();
        let mut carry = 0u128;
        let mut i = 0;
        while i < 4 {
            let product = limbs[i] as u128 * 10 + carry;
            limbs[i] = product as u64;
            carry = product >> LIMB;
            i += 1;
        }
        Self::of_limbs(limbs)
    }

    #[inline(always)]
    pub const fn wrapping_add(self, other: Self) -> Self {
        let (lo, carry) = self.lo.overflowing_add(other.lo);
        Self {
            hi: self.hi.wrapping_add(other.hi).wrapping_add(carry as u128),
            lo,
        }
    }

    #[inline(always)]
    pub const fn wrapping_sub(self, other: Self) -> Self {
        let (lo, borrow) = self.lo.overflowing_sub(other.lo);
        Self {
            hi: self.hi.wrapping_sub(other.hi).wrapping_sub(borrow as u128),
            lo,
        }
    }

    /// The low 256 bits of `self * other`.
    #[inline(always)]
    pub fn wrapping_mul(self, other: Self) -> Self {
        let mut product = mul_wide(self.lo, other.lo);
        product.hi = product
            .hi
            .wrapping_add(self.hi.wrapping_mul(other.lo))
            .wrapping_add(self.lo.wrapping_mul(other.hi));
        product
    }

    /// `self * other`, or `None` when it takes more than 256 bits.
    #[inline(always)]
    pub fn checked_mul(self, other: Self) -> Option<Self> {
        if self.hi == 0 && other.hi == 0 {
            return Some(mul_wide(self.lo, other.lo));
        }
        if self.hi != 0 && other.hi != 0 {
            return None;
        }
        // one factor has a high half, whose product shifts by 128 bits
        let cross = if self.hi != 0 {
            mul_wide(self.hi, other.lo)
        } else {
            mul_wide(other.hi, self.lo)
        };
        let mut product = mul_wide(self.lo, other.lo);
        let (hi, overflows) = product.hi.overflowing_add(cross.lo);
        product.hi = hi;
        (cross.hi == 0 && !overflows).then_some(product)
    }

    /// `self / 10^k`, rounded down.
    #[inline(always)]
    pub fn div_pow10(self, k: u32) -> Self {
        if self.hi == 0 && self.lo >> 63 == 0 && k < MAGIC.len() as u32 {
            return Self::of(div_pow10_u64(self.lo as u64, k) as u128);
        }
        let mut quotient = self;
        let mut left = k;
        // floor(floor(n / a) / b) = floor(n / (a * b))
        while left > 0 {
            let digits = left.min(LIMB_DIGITS);
            left -= digits;
            if let Some(reciprocal) = POW10_RECIPROCAL.get(digits as usize) {
                quotient = reciprocal.divide(quotient).0;
            }
        }
        quotient
    }

    /// The quotient and the remainder of `self / divisor`; a division by
    /// zero, which no caller asks for, returns zeros.
    #[inline(always)]
    pub fn div_rem(self, divisor: Self) -> (Self, Self) {
        if self.hi | divisor.hi == 0 {
            if (self.lo | divisor.lo) >> LIMB == 0 {
                // the division instruction of the CPU
                let (n, d) = (self.lo as u64, divisor.lo as u64);
                return (
                    Self::of(n.checked_div(d).unwrap_or(0) as u128),
                    Self::of(n.checked_rem(d).unwrap_or(0) as u128),
                );
            }
            // the compiler divides twice for a quotient and a remainder
            let Some(quotient) = self.lo.checked_div(divisor.lo) else {
                return (Self::ZERO, Self::ZERO);
            };
            let remainder = self.lo.wrapping_sub(quotient.wrapping_mul(divisor.lo));
            return (Self::of(quotient), Self::of(remainder));
        }
        self.div_rem_wide(divisor)
    }

    fn div_rem_wide(self, divisor: Self) -> (Self, Self) {
        if self < divisor {
            return (Self::ZERO, self);
        }
        if divisor.hi == 0 && divisor.lo >> LIMB == 0 {
            if divisor.lo == 0 {
                return (Self::ZERO, Self::ZERO);
            }
            let (quotient, remainder) = Reciprocal::new(divisor.lo as u64).divide(self);
            return (quotient, Self::of(remainder as u128));
        }
        divide_limbs(self.limbs(), divisor.limbs())
    }

    /// The two's complement of `self` when `is_negative`, else `self`.
    #[inline(always)]
    pub const fn signed(self, is_negative: bool) -> I256 {
        let mask = (is_negative as u128).wrapping_neg();
        let (lo, carry) = (self.lo ^ mask).overflowing_add(is_negative as u128);
        I256 {
            hi: (self.hi ^ mask).wrapping_add(carry as u128) as i128,
            lo,
        }
    }
}

impl I256 {
    /// NULL as DECIMAL256 stores it: the smallest value, which no decimal is.
    pub const NULL: Self = Self { hi: i128::MIN, lo: 0 };

    #[inline(always)]
    pub const fn of(value: i128) -> Self {
        Self { hi: value >> 127, lo: value as u128 }
    }

    /// `a * b`. The high limbs multiply with their signs and the low ones without
    /// one, which takes half the time of a product of the magnitudes that turns
    /// negative afterwards.
    #[inline(always)]
    pub const fn product(a: i128, b: i128) -> Self {
        let (a0, a1) = (a as u64, (a >> LIMB) as i64 as i128);
        let (b0, b1) = (b as u64, (b >> LIMB) as i64 as i128);
        let low = a0 as u128 * b0 as u128;
        let (cross1, cross2) = (a0 as i128 * b1, b0 as i128 * a1);
        // three values below 2^64: no carry leaves the sum
        let middle = (low >> LIMB) + (cross1 as u64 as u128) + (cross2 as u64 as u128);
        Self {
            hi: a1 * b1 + (cross1 >> LIMB) + (cross2 >> LIMB) + (middle >> LIMB) as i128,
            lo: (middle << LIMB) | (low as u64 as u128),
        }
    }

    /// [`I256::product`] by a factor of 64 bits.
    #[inline(always)]
    pub const fn product_64(a: i128, b: i64) -> Self {
        let low = a as u64 as i128 * b as i128;
        // below 2^127: the product of two limbs leaves room for a third
        let high = (a >> LIMB) * b as i128 + (low >> LIMB);
        Self {
            hi: high >> LIMB,
            lo: (high as u128) << LIMB | low as u64 as u128,
        }
    }

    /// The highest 64 bits tell: the values with those of NULL have more than
    /// the 76 digits of a decimal.
    #[inline(always)]
    pub const fn is_null(self) -> bool {
        (self.hi >> 64) as i64 == i64::MIN
    }

    #[inline(always)]
    pub const fn is_negative(self) -> bool {
        self.hi < 0
    }

    #[inline(always)]
    pub const fn is_zero(self) -> bool {
        self.hi as u128 | self.lo == 0
    }

    #[inline(always)]
    pub const fn magnitude(self) -> U256 {
        let signed = U256 { hi: self.hi as u128, lo: self.lo }.signed(self.is_negative());
        U256 { hi: signed.hi as u128, lo: signed.lo }
    }

    /// The value as an `i128`, when it fits one.
    #[inline(always)]
    pub const fn narrow(self) -> Option<i128> {
        let lo = self.lo as i128;
        if self.hi == lo >> 127 {
            Some(lo)
        } else {
            None
        }
    }

    #[inline(always)]
    pub const fn wrapping_neg(self) -> Self {
        U256 { hi: self.hi as u128, lo: self.lo }.signed(true)
    }

    #[inline(always)]
    pub const fn wrapping_add(self, other: Self) -> Self {
        let (lo, carry) = self.lo.overflowing_add(other.lo);
        Self {
            hi: self.hi.wrapping_add(other.hi).wrapping_add(carry as i128),
            lo,
        }
    }

    #[inline(always)]
    pub const fn wrapping_sub(self, other: Self) -> Self {
        let (lo, borrow) = self.lo.overflowing_sub(other.lo);
        Self {
            hi: self.hi.wrapping_sub(other.hi).wrapping_sub(borrow as i128),
            lo,
        }
    }

    /// The words of a DECIMAL256, the most significant first.
    #[inline(always)]
    pub const fn words(self) -> [u64; 4] {
        [
            (self.hi >> LIMB) as u64,
            self.hi as u64,
            (self.lo >> LIMB) as u64,
            self.lo as u64,
        ]
    }

    #[inline(always)]
    pub const fn of_words(words: [u64; 4]) -> Self {
        Self {
            hi: (((words[0] as u128) << LIMB) | words[1] as u128) as i128,
            lo: ((words[2] as u128) << LIMB) | words[3] as u128,
        }
    }
}

/// A 64-bit divisor, normalized, and its reciprocal, which turn a division
/// of two limbs by one into two multiplications.
#[derive(Copy, Clone)]
struct Reciprocal {
    /// The divisor shifted left until its top bit is set.
    divisor: u64,
    /// `floor((2^128 - 1) / divisor) - 2^64`.
    inverse: u64,
    shift: u32,
}

impl Reciprocal {
    /// The reciprocal of `divisor`, which is not zero.
    const fn new(divisor: u64) -> Self {
        let shift = (divisor | 1).leading_zeros();
        let divisor = divisor << shift | (divisor == 0) as u64;
        let inverse = (((!divisor as u128) << LIMB) | u64::MAX as u128) / divisor as u128;
        Self { divisor, inverse: inverse as u64, shift }
    }

    /// The quotient and the remainder of `high * 2^64 + low` by the
    /// normalized divisor, which is above `high`.
    #[inline(always)]
    const fn divide_limb(&self, high: u64, low: u64) -> (u64, u64) {
        let estimate = (self.inverse as u128 * high as u128)
            .wrapping_add(((high as u128) << LIMB) | low as u128);
        let mut quotient = ((estimate >> LIMB) as u64).wrapping_add(1);
        let mut remainder = low.wrapping_sub(quotient.wrapping_mul(self.divisor));
        if remainder > estimate as u64 {
            quotient = quotient.wrapping_sub(1);
            remainder = remainder.wrapping_add(self.divisor);
        }
        if remainder >= self.divisor {
            quotient = quotient.wrapping_add(1);
            remainder -= self.divisor;
        }
        (quotient, remainder)
    }

    /// The quotient and the remainder of `n` by the divisor.
    #[inline(always)]
    fn divide(&self, n: U256) -> (U256, u64) {
        let limbs = n.limbs();
        let mut quotient = [0u64; 4];
        let mut remainder = 0u64;
        let shift = self.shift;
        // the limbs shifted left as the divisor is; the bits above the top
        // limb are its first remainder
        let above = |i: usize| -> u64 {
            let low = if i > 0 { limbs[i - 1] } else { 0 };
            (((limbs[i] as u128) << LIMB | low as u128) >> (LIMB - shift)) as u64
        };
        let count = if n.hi >> LIMB != 0 {
            4
        } else if n.hi != 0 {
            3
        } else if n.lo >> LIMB != 0 {
            2
        } else {
            1
        };
        if shift > 0 {
            remainder = limbs[count - 1] >> (LIMB - shift);
        }
        for i in (0..count).rev() {
            let limb = if shift > 0 { above(i) } else { limbs[i] };
            (quotient[i], remainder) = self.divide_limb(remainder, limb);
        }
        (U256::of_limbs(quotient), remainder >> shift)
    }
}

/// A divisor of many dividends.
#[derive(Copy, Clone)]
pub struct Divisor {
    value: U256,
    /// The reciprocal of a divisor of one limb, when the divisor serves
    /// enough dividends to pay for it.
    reciprocal: Option<Reciprocal>,
}

impl Divisor {
    /// The divisor of one dividend.
    #[inline(always)]
    pub fn of(value: U256) -> Self {
        Self { value, reciprocal: None }
    }

    /// The divisor of the rows of a batch.
    pub fn prepared(value: U256) -> Self {
        let is_limb = value.hi == 0 && value.lo >> LIMB == 0 && value.lo != 0;
        Self {
            value,
            reciprocal: is_limb.then(|| Reciprocal::new(value.lo as u64)),
        }
    }

    #[inline(always)]
    pub fn value(&self) -> U256 {
        self.value
    }

    #[inline(always)]
    pub fn is_zero(&self) -> bool {
        self.value.is_zero()
    }

    /// The quotient and the remainder of `n`, see [`U256::div_rem`].
    #[inline(always)]
    pub fn div_rem(&self, n: U256) -> (U256, U256) {
        match &self.reciprocal {
            Some(reciprocal) => {
                let (quotient, remainder) = reciprocal.divide(n);
                (quotient, U256::of(remainder as u128))
            }
            None => n.div_rem(self.value),
        }
    }
}

/// Knuth's algorithm D over 64-bit limbs: `n / d` for a `d` of at least two
/// limbs that is at most `n`.
fn divide_limbs(n: [u64; 4], d: [u64; 4]) -> (U256, U256) {
    let size = d.iter().rposition(|&limb| limb != 0).unwrap_or(0) + 1;
    if size < 2 {
        return (U256::ZERO, U256::ZERO);
    }
    let shift = d[size - 1].leading_zeros();
    // both operands shifted left until the divisor's top bit is set
    let shifted = |limbs: &[u64; 4], i: usize| -> u64 {
        let low = if i > 0 { limbs[i - 1] } else { 0 };
        let high = limbs.get(i).copied().unwrap_or(0);
        ((((high as u128) << LIMB | low as u128) << shift) >> LIMB) as u64
    };
    let mut u = [0u64; 5];
    let mut v = [0u64; 4];
    for (i, limb) in u.iter_mut().enumerate() {
        *limb = shifted(&n, i);
    }
    for (i, limb) in v.iter_mut().enumerate().take(size) {
        *limb = shifted(&d, i);
    }
    let top = Reciprocal::new(v[size - 1]);
    let next = v[size - 2];
    let mut quotient = [0u64; 4];
    for j in (0..=4 - size).rev() {
        // estimate the limb of the quotient from the top limbs, at most two
        // too large, and correct it with the next limb of the divisor
        let (mut digit, mut rest) = if u[j + size] >= top.divisor {
            (
                u64::MAX,
                u[j + size - 1] as u128
                    + top.divisor as u128
                    + (((u[j + size] - top.divisor) as u128) << LIMB),
            )
        } else {
            let (digit, rest) = top.divide_limb(u[j + size], u[j + size - 1]);
            (digit, rest as u128)
        };
        while rest >> LIMB == 0
            && digit as u128 * next as u128 > (rest << LIMB | u[j + size - 2] as u128)
        {
            digit -= 1;
            rest += top.divisor as u128;
        }
        // subtract the digit's multiple of the divisor
        let mut borrow = 0u128;
        for i in 0..size {
            let product = digit as u128 * v[i] as u128 + borrow;
            let (limb, borrows) = u[i + j].overflowing_sub(product as u64);
            u[i + j] = limb;
            borrow = (product >> LIMB) + borrows as u128;
        }
        let (limb, is_short) = u[j + size].overflowing_sub(borrow as u64);
        u[j + size] = limb;
        if is_short {
            // the digit was one too large: add the divisor back
            digit -= 1;
            let mut carry = 0u128;
            for i in 0..size {
                let sum = u[i + j] as u128 + v[i] as u128 + carry;
                u[i + j] = sum as u64;
                carry = sum >> LIMB;
            }
            u[j + size] = u[j + size].wrapping_add(carry as u64);
        }
        quotient[j] = digit;
    }
    let mut remainder = [0u64; 4];
    for (i, limb) in remainder.iter_mut().enumerate().take(size) {
        *limb = ((u[i + 1] as u128) << LIMB | u[i] as u128).wrapping_shr(shift) as u64;
    }
    (U256::of_limbs(quotient), U256::of_limbs(remainder))
}

/// Twice `remainder` against `divisor`, below it: which half of the way to
/// the next quotient a division left.
#[inline(always)]
pub fn compare_half(remainder: U256, divisor: U256) -> Ordering {
    // remainder - (divisor - remainder), without the overflow of doubling
    remainder.cmp(&divisor.wrapping_sub(remainder))
}

/// The functions against long arithmetic on decimal digits.
#[cfg(test)]
mod tests {
    use super::*;
    use crate::kernel::expr::tests::decimal::Paper;
    use rand::rngs::StdRng;
    use rand::{RngExt, SeedableRng};

    /// An unsigned number on paper: a leading zero word keeps its top bit
    /// from reading as a sign.
    fn paper(value: U256) -> Paper {
        let [a, b, c, d] = value.limbs();
        Paper::of_words(&[0, d, c, b, a])
    }

    /// A number of any length, with runs of zeros and of ones, which take
    /// the carries and the corrections of the divisions.
    fn random(rng: &mut StdRng) -> U256 {
        let mut limbs = [0u64; 4];
        let size = rng.random_range(1..=4);
        for limb in limbs.iter_mut().take(size) {
            *limb = match rng.random_range(0..6) {
                0 => 0,
                1 => u64::MAX,
                2 => 1 << 63,
                3 => rng.random_range(0..10),
                _ => rng.random(),
            };
        }
        let shift = rng.random_range(0..64);
        limbs[size - 1] >>= shift;
        U256::of_limbs(limbs)
    }

    fn rng() -> StdRng {
        StdRng::seed_from_u64(crate::kernel::test_seed())
    }

    #[test]
    fn tables_hold_the_powers_of_ten() {
        for k in 0..=MAX_DIGITS {
            assert_eq!(paper(pow10(k)), Paper::power(k as usize), "10^{k}");
        }
        for k in 0..20 {
            assert_eq!(U256::of(pow10_u64(k) as u128), pow10(k));
        }
        // past the tables, no panic
        assert_eq!(pow10(77), U256::ONE);
        assert_eq!(pow10_u64(20), 1);
    }

    #[test]
    fn products_match_paper() {
        let mut rng = rng();
        for _ in 0..20_000 {
            let (a, b) = (random(&mut rng), random(&mut rng));
            let expected = paper(a).times(&paper(b));
            let words: [u64; 9] = expected.words();
            let low = U256 {
                hi: (words[5] as u128) << 64 | words[6] as u128,
                lo: (words[7] as u128) << 64 | words[8] as u128,
            };
            let fits = words[..5] == [0; 5];
            assert_eq!(a.wrapping_mul(b), low, "{a:?} * {b:?}");
            assert_eq!(a.checked_mul(b), fits.then_some(low), "{a:?} * {b:?}");
            let expected = paper(U256::of(a.lo)).times(&paper(U256::of(b.lo)));
            assert_eq!(paper(mul_wide(a.lo, b.lo)), expected);
        }
    }

    #[test]
    fn signed_products_match_paper() {
        let signed = |value: I256| Paper::of_words(&value.words());
        let product_of = |a: i128, b: i128| {
            let product =
                paper(U256::of(a.unsigned_abs())).times(&paper(U256::of(b.unsigned_abs())));
            if (a < 0) == (b < 0) {
                product
            } else {
                product.negated()
            }
        };
        let edges = [
            0,
            1,
            -1,
            i64::MAX as i128,
            i64::MIN as i128,
            1 << 64,
            -(1 << 64),
            i128::MAX,
            i128::MIN,
        ];
        for a in edges {
            for b in edges {
                assert_eq!(signed(I256::product(a, b)), product_of(a, b), "{a} * {b}");
                let long = b as i64;
                let expected = product_of(a, long as i128);
                assert_eq!(signed(I256::product_64(a, long)), expected, "{a} * {long}");
            }
        }
        let mut rng = rng();
        for _ in 0..20_000 {
            let mut any = || random(&mut rng).lo as i128 >> rng.random_range(0..127);
            let (a, b) = (any(), any());
            assert_eq!(signed(I256::product(a, b)), product_of(a, b), "{a} * {b}");
            let long = b as i64;
            let expected = product_of(a, long as i128);
            assert_eq!(signed(I256::product_64(a, long)), expected, "{a} * {long}");
        }
    }

    #[test]
    fn quotients_match_paper() {
        let mut rng = rng();
        for _ in 0..20_000 {
            let (n, d) = (random(&mut rng), random(&mut rng));
            if d.is_zero() {
                assert_eq!(n.div_rem(d), (U256::ZERO, U256::ZERO));
                continue;
            }
            let (quotient, remainder) = n.div_rem(d);
            assert_eq!(Divisor::prepared(d).div_rem(n), (quotient, remainder));
            assert_eq!(
                (paper(quotient), paper(remainder)),
                paper(n).divided(&paper(d)),
                "{n:?} / {d:?}"
            );
            let twice = paper(remainder).plus(&paper(remainder));
            assert_eq!(compare_half(remainder, d), twice.compare(&paper(d)));
        }
    }

    #[test]
    fn quotients_by_powers_of_ten_match_paper() {
        let mut rng = rng();
        for _ in 0..200 {
            for k in 0..=MAX_DIGITS {
                let n = random(&mut rng);
                let (quotient, _) = paper(n).divided(&Paper::power(k as usize));
                assert_eq!(paper(n.div_pow10(k)), quotient, "{n:?} / 10^{k}");
                if k <= 38 {
                    let (quotient, _) = paper(U256::of(n.lo)).divided(&Paper::power(k as usize));
                    assert_eq!(paper(U256::of(div_pow10_u128(n.lo, k))), quotient);
                }
            }
        }
        // around every multiple the multiplier could miss
        for k in 0..=18 {
            let power = pow10_u64(k);
            for _ in 0..2_000 {
                let multiple = rng.random_range(0..=(i64::MAX as u64 / power)) * power;
                for n in [multiple, multiple.saturating_sub(1), i64::MAX as u64] {
                    assert_eq!(div_pow10_u64(n, k), n / power, "{n} / 10^{k}");
                }
            }
        }
    }

    #[test]
    fn signed_values_match_paper() {
        let mut rng = rng();
        for _ in 0..20_000 {
            // a decimal leaves the top bits free
            let of = |value: U256| U256 { hi: value.hi >> 2, lo: value.lo };
            let (a, b) = (of(random(&mut rng)), of(random(&mut rng)));
            let (a, b) = (a.signed(rng.random()), b.signed(rng.random()));
            let signed = |value: I256| Paper::of_words(&value.words());
            assert_eq!(I256::of_words(a.words()), a);
            assert_eq!(a.cmp(&b), signed(a).compare(&signed(b)));
            assert_eq!(signed(a.wrapping_add(b)), signed(a).plus(&signed(b)));
            assert_eq!(signed(a.wrapping_neg()), signed(a).negated());
            assert_eq!(paper(a.magnitude()), signed(a).abs());
            assert_eq!(a.is_zero(), signed(a) == Paper::of(0));
            assert_eq!(a.is_negative(), a < I256::of(0));
            match a.narrow() {
                Some(narrow) => assert_eq!(I256::of(narrow), a),
                None => assert!(a > I256::of(i128::MAX) || a < I256::of(i128::MIN)),
            }
        }
        assert!(I256::NULL.is_null());
        assert_eq!(I256::NULL.wrapping_neg(), I256::NULL);
        assert_eq!(I256::NULL.words(), [1 << 63, 0, 0, 0]);
    }
}
