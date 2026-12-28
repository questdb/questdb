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

//! `min` and `max` of values of a fixed size.
//!
//! What a group keeps orders NULL behind any value, so no row needs a test for it. An integer
//! type stores NULL as its smallest value: that is so for `max`, and `min` keeps the values
//! less one, which wraps NULL to the largest. Of floats `min` keeps the value with its sign
//! turned over, so that both look for the largest one.
//!
//! No update branches on the values. Of a DOUBLE that takes 15 instructions per row on SSE2,
//! an estimate, where a comparison that orders the zeros takes 17 to 22 and up to three
//! branches. A DECIMAL(76) compares by a subtraction with borrow and selects each half of its
//! words: 0.8 ns per row of 100 groups on an Apple M4. A branch takes 0.75 ns where the CPU
//! predicts it and 2.7 to 3.3 where it cannot, and a select of all words together goes
//! through the stack and takes 2.2.

use crate::kernel::agg::fold::Fold;
use crate::kernel::agg::limbs::{extreme_number, SIGN};
use crate::kernel::agg::runs::{any, reduce};
use crate::kernel::agg::types::{
    numbers, Bool, Char, Decimal128, Decimal256, Ipv4, Nullable, Short,
};
use crate::kernel::expr::ops::decimal::wide::U256;
use crate::kernel::expr::vector::Value;
use crate::kernel::simd::Simd as IsaSimd;
use std::hint::select_unpredictable;
use std::marker::PhantomData;
use std::simd::cmp::{SimdOrd, SimdPartialEq, SimdPartialOrd};
use std::simd::num::{SimdFloat, SimdInt, SimdUint};
use std::simd::{Select, Simd, SimdElement};

/// A value that `max` for `IS_MAX`, or else `min`, compares.
pub trait Extremal: Value + Send + Sync {
    /// What a group keeps of a value.
    type Kept: Copy;
    type Out: Value;

    /// What a group without values keeps, as for NULL.
    fn none<const IS_MAX: bool>() -> Self::Kept;

    fn keep<const IS_MAX: bool>(self) -> Self::Kept;

    fn better<const IS_MAX: bool>(a: Self::Kept, b: Self::Kept) -> Self::Kept;

    /// The best one of a dense run, compiled for the CPU's SIMD tier.
    fn best<const IS_MAX: bool, S: IsaSimd>(simd: S, values: &[Self]) -> Self::Kept;

    fn out<const IS_MAX: bool>(kept: Self::Kept) -> Self::Out;
}

/// The best one of `values`, compared one by one.
#[inline(always)]
fn each<T: Extremal, const IS_MAX: bool>(values: &[T]) -> T::Kept {
    let mut best = T::none::<IS_MAX>();
    for value in values {
        best = T::better::<IS_MAX>(best, value.keep::<IS_MAX>());
    }
    best
}

/// [`each`] with four bests that take turns, so that no comparison waits for the last one: of
/// one best, the compiler makes a branch per value.
#[inline(always)]
fn each_by_four<T: Extremal, const IS_MAX: bool>(values: &[T]) -> T::Kept {
    let (blocks, tail) = values.as_chunks::<4>();
    let mut best = [T::none::<IS_MAX>(); 4];
    for block in blocks {
        for (best, value) in best.iter_mut().zip(block) {
            *best = T::better::<IS_MAX>(*best, value.keep::<IS_MAX>());
        }
    }
    best.into_iter()
        .fold(each::<T, IS_MAX>(tail), T::better::<IS_MAX>)
}

/// `$value` is the number of a value, `$out` makes the result of one, and `$numbers` those
/// of a slice.
macro_rules! extremal_integer {
    ($(
        $ty:ty as $number:ty, $lanes:expr, |$this:ident| $value:expr, |$slice:ident| $numbers:expr;
    )*) => {$(
        impl Extremal for $ty {
            type Kept = $number;
            type Out = $number;

            #[inline(always)]
            fn none<const IS_MAX: bool>() -> $number {
                <$number>::MIN.wrapping_sub(!IS_MAX as $number)
            }

            #[inline(always)]
            fn keep<const IS_MAX: bool>(self) -> $number {
                let $this = self;
                $value.wrapping_sub(!IS_MAX as $number)
            }

            #[inline(always)]
            fn better<const IS_MAX: bool>(a: $number, b: $number) -> $number {
                if IS_MAX {
                    a.max(b)
                } else {
                    a.min(b)
                }
            }

            #[inline(always)]
            fn best<const IS_MAX: bool, S: IsaSimd>(simd: S, values: &[$ty]) -> $number {
                if size_of::<$number>() == 8 && !S::COMPARES_WORDS {
                    return each_by_four::<_, IS_MAX>(values);
                }
                let less = Simd::<$number, $lanes>::splat(!IS_MAX as $number);
                let $slice = values;
                let best = reduce(
                    simd,
                    $numbers,
                    <$number>::MIN,
                    Simd::splat(Self::none::<IS_MAX>()),
                    #[inline(always)]
                    |best: Simd<$number, $lanes>, values| match IS_MAX {
                        true => best.simd_max(values),
                        false => best.simd_min(values - less),
                    },
                    #[inline(always)]
                    |a, b| match IS_MAX {
                        true => a.simd_max(b),
                        false => a.simd_min(b),
                    },
                );
                match IS_MAX {
                    true => best.reduce_max(),
                    false => best.reduce_min(),
                }
            }

            #[inline(always)]
            fn out<const IS_MAX: bool>(kept: $number) -> $number {
                kept.wrapping_add(!IS_MAX as $number)
            }
        }
    )*};
}

extremal_integer! {
    i8 as i8, 64, |value| value, |values| values;
    i16 as i16, 32, |value| value, |values| values;
    i32 as i32, 16, |value| value, |values| values;
    i64 as i64, 8, |value| value, |values| values;
    Char as u16, 32, |value| value.0, |values| numbers(values);
    Ipv4 as u32, 16, |value| value.0, |values| numbers(values);
}

/// The extreme of SHORT values is an INT, whose NULL a SHORT lacks.
impl Extremal for Short {
    type Kept = i32;
    type Out = i32;

    #[inline(always)]
    fn none<const IS_MAX: bool>() -> i32 {
        i32::none::<IS_MAX>()
    }

    #[inline(always)]
    fn keep<const IS_MAX: bool>(self) -> i32 {
        (self.0 as i32).keep::<IS_MAX>()
    }

    #[inline(always)]
    fn better<const IS_MAX: bool>(a: i32, b: i32) -> i32 {
        i32::better::<IS_MAX>(a, b)
    }

    #[inline(always)]
    fn best<const IS_MAX: bool, S: IsaSimd>(simd: S, values: &[Self]) -> i32 {
        if values.is_empty() {
            return Self::none::<IS_MAX>();
        }
        let start = if IS_MAX { i16::MIN } else { i16::MAX };
        let best = reduce::<_, i16, Simd<i16, 32>, 32>(
            simd,
            numbers(values),
            start,
            Simd::splat(start),
            #[inline(always)]
            |best, values| match IS_MAX {
                true => best.simd_max(values),
                false => best.simd_min(values),
            },
            #[inline(always)]
            |a, b| match IS_MAX {
                true => a.simd_max(b),
                false => a.simd_min(b),
            },
        );
        let best = match IS_MAX {
            true => best.reduce_max(),
            false => best.reduce_min(),
        };
        Self(best).keep::<IS_MAX>()
    }

    #[inline(always)]
    fn out<const IS_MAX: bool>(kept: i32) -> i32 {
        i32::out::<IS_MAX>(kept)
    }
}

/// The extreme of BOOLEAN values is a DOUBLE, 0 or 1. A group keeps an INT.
impl Extremal for Bool {
    type Kept = i32;
    type Out = f64;

    #[inline(always)]
    fn none<const IS_MAX: bool>() -> i32 {
        i32::none::<IS_MAX>()
    }

    #[inline(always)]
    fn keep<const IS_MAX: bool>(self) -> i32 {
        ((self.0 == 1) as i32).keep::<IS_MAX>()
    }

    #[inline(always)]
    fn better<const IS_MAX: bool>(a: i32, b: i32) -> i32 {
        i32::better::<IS_MAX>(a, b)
    }

    #[inline(always)]
    fn best<const IS_MAX: bool, S: IsaSimd>(simd: S, values: &[Self]) -> i32 {
        if values.is_empty() {
            return Self::none::<IS_MAX>();
        }
        // any value that is not `IS_MAX` as a number
        let other = !IS_MAX as u8;
        let is_one = any(
            simd,
            numbers(values),
            other,
            #[inline(always)]
            |values: Simd<u8, 64>| match IS_MAX {
                true => values.simd_eq(Simd::splat(1)),
                false => values.simd_ne(Simd::splat(1)),
            },
        );
        ((is_one == IS_MAX) as i32).keep::<IS_MAX>()
    }

    #[inline(always)]
    fn out<const IS_MAX: bool>(kept: i32) -> f64 {
        match i32::out::<IS_MAX>(kept) {
            i32::NULL => f64::NAN,
            value => value as f64,
        }
    }
}

/// NaN and the infinities are NULL, and -0.0 is smaller than 0.0.
macro_rules! extremal_float {
    ($ty:ident, $lanes:expr) => {
        impl Extremal for $ty {
            type Kept = $ty;
            type Out = $ty;

            #[inline(always)]
            fn none<const IS_MAX: bool>() -> $ty {
                Self::NONE
            }

            #[inline(always)]
            fn keep<const IS_MAX: bool>(self) -> $ty {
                if IS_MAX { self } else { -self }.finite()
            }

            #[inline(always)]
            fn better<const IS_MAX: bool>(a: $ty, b: $ty) -> $ty {
                a.larger(b)
            }

            #[inline(always)]
            fn best<const IS_MAX: bool, S: IsaSimd>(simd: S, values: &[$ty]) -> $ty {
                Self::largest_of(
                    simd,
                    values,
                    #[inline(always)]
                    |value: Simd<$ty, $lanes>| if IS_MAX { value } else { -value },
                )
            }

            #[inline(always)]
            fn out<const IS_MAX: bool>(kept: $ty) -> $ty {
                if kept.is_nan() {
                    <$ty>::NAN
                } else if IS_MAX {
                    kept
                } else {
                    -kept
                }
            }
        }
    };
}

/// A float of which a group keeps the largest, without a branch per row.
pub trait Largest: SimdElement {
    type Lanes: Copy;

    /// What a group keeps for NULL, a NaN with every bit set: an AND with it leaves the
    /// other value.
    const NONE: Self;

    /// The value, or [`Self::NONE`] for NaN and the infinities.
    fn finite(self) -> Self;

    /// [`Largest::finite`] of each lane.
    fn finite_lanes<const N: usize>(values: Simd<Self, N>) -> Simd<Self, N>;

    /// The larger one of two finite values, 0.0 of both zeros. [`Self::NONE`] leaves the
    /// other one.
    fn larger(self, other: Self) -> Self;

    /// [`Largest::larger`] of each two lanes.
    fn larger_lanes<const N: usize>(a: Simd<Self, N>, b: Simd<Self, N>) -> Simd<Self, N>;

    /// The largest finite value of `map(value)`, or [`Self::NONE`] without one.
    fn largest_of<S: IsaSimd>(
        simd: S,
        values: &[Self],
        map: impl Fn(Self::Lanes) -> Self::Lanes,
    ) -> Self;
}

macro_rules! largest_float {
    ($ty:ident, $lanes:expr, $max:ident, $dup:ident, $get:ident, $not_less:ident) => {
        impl Largest for $ty {
            type Lanes = Simd<$ty, $lanes>;

            const NONE: Self = <$ty>::from_bits(!0);

            #[inline(always)]
            fn finite(self) -> $ty {
                #[cfg(target_arch = "x86_64")]
                {
                    use std::arch::x86_64::$not_less;
                    let value = Simd::<$ty, { 16 / size_of::<$ty>() }>::splat(self);
                    let infinity = Simd::splat(<$ty>::INFINITY);
                    // SAFETY: SSE2 is part of x86-64.
                    let is_null = unsafe { $not_less(value.abs().into(), infinity.into()) };
                    let is_null: Simd<$ty, { 16 / size_of::<$ty>() }> = is_null.into();
                    Simd::from_bits(value.to_bits() | is_null.to_bits())[0]
                }
                #[cfg(not(target_arch = "x86_64"))]
                {
                    if self.is_finite() {
                        self
                    } else {
                        Self::NONE
                    }
                }
            }

            #[inline(always)]
            fn finite_lanes<const N: usize>(values: Simd<$ty, N>) -> Simd<$ty, N> {
                let is_value = values.abs().simd_lt(Simd::splat(<$ty>::INFINITY));
                Simd::from_bits(values.to_bits() | (!is_value).to_simd().cast())
            }

            #[inline(always)]
            fn larger(self, other: $ty) -> $ty {
                #[cfg(target_arch = "aarch64")]
                {
                    use std::arch::aarch64::{$dup, $get, $max};
                    // SAFETY: NEON is part of AArch64. FMAXNM ignores a quiet NaN and orders
                    // the zeros.
                    unsafe { $get::<0>($max($dup(self), $dup(other))) }
                }
                #[cfg(not(target_arch = "aarch64"))]
                {
                    // the compiler makes branches of the same comparisons of scalars
                    let a = Simd::<$ty, { 16 / size_of::<$ty>() }>::splat(self);
                    Self::larger_lanes(a, Simd::splat(other))[0]
                }
            }

            #[inline(always)]
            fn larger_lanes<const N: usize>(a: Simd<$ty, N>, b: Simd<$ty, N>) -> Simd<$ty, N> {
                if cfg!(target_arch = "aarch64") {
                    // FMAXNM, as above
                    return a.simd_max(b);
                }
                // of a NaN and a number, and of two zeros, MAXPD gives its second operand
                let first = a.simd_gt(b).select(a, b);
                let second = b.simd_gt(a).select(b, a);
                Simd::from_bits(first.to_bits() & second.to_bits())
            }

            /// One comparison per value skips NaN. It takes an infinity for a value, and
            /// either zero, so a result of either kind, which few runs have, reads the
            /// values again.
            #[inline(always)]
            fn largest_of<S: IsaSimd>(
                simd: S,
                values: &[$ty],
                map: impl Fn(Self::Lanes) -> Self::Lanes,
            ) -> $ty {
                #[inline(always)]
                fn larger(most: Simd<$ty, $lanes>, values: Simd<$ty, $lanes>) -> Simd<$ty, $lanes> {
                    values.simd_gt(most).select(values, most)
                }
                #[inline(always)]
                fn largest_lane(most: Simd<$ty, $lanes>) -> $ty {
                    let mut largest = <$ty>::NEG_INFINITY;
                    for lane in most.to_array() {
                        largest = if lane > largest { lane } else { largest };
                    }
                    largest
                }
                let least = Self::Lanes::splat(<$ty>::NEG_INFINITY);
                let mut most = largest_lane(reduce(
                    simd,
                    values,
                    <$ty>::NAN,
                    least,
                    #[inline(always)]
                    |most, values| larger(most, map(values)),
                    larger,
                ));
                if most == <$ty>::INFINITY {
                    most = largest_lane(reduce(
                        simd,
                        values,
                        <$ty>::NAN,
                        least,
                        #[inline(always)]
                        |most, values| {
                            let values = map(values);
                            let is_value = values.simd_lt(Simd::splat(<$ty>::INFINITY));
                            larger(most, is_value.select(values, least))
                        },
                        larger,
                    ));
                }
                if most == 0.0 {
                    let zero = map(Simd::splat(0.0))[0].to_bits();
                    let has_zero = values.iter().any(|value| value.to_bits() == zero);
                    return if has_zero { 0.0 } else { -0.0 };
                }
                if most == <$ty>::NEG_INFINITY {
                    Self::NONE
                } else {
                    most
                }
            }
        }
    };
}

largest_float!(f64, 8, vmaxnm_f64, vdup_n_f64, vget_lane_f64, _mm_cmpnlt_sd);
largest_float!(
    f32,
    16,
    vmaxnm_f32,
    vdup_n_f32,
    vget_lane_f32,
    _mm_cmpnlt_ss
);
extremal_float!(f64, 8);
extremal_float!(f32, 16);

/// Whether vectors find the extreme of `values` of several words. The end of their loop, a
/// comparison between the lanes, takes as long as some 20 rows.
#[inline(always)]
fn has_vectors<S: IsaSimd, T>(values: &[T]) -> bool {
    S::COMPARES_WORDS && values.len() >= 32
}

/// The value of a DECIMAL128, whose NULL is the smallest.
#[inline(always)]
pub fn wide(value: [u64; 2]) -> i128 {
    ((value[0] as i64 as i128) << 64) | value[1] as i128
}

#[inline(always)]
pub fn words(value: i128) -> [u64; 2] {
    [(value >> 64) as u64, value as u64]
}

impl Extremal for Decimal128 {
    type Kept = i128;
    type Out = Self;

    #[inline(always)]
    fn none<const IS_MAX: bool>() -> i128 {
        Self::NULL.keep::<IS_MAX>()
    }

    #[inline(always)]
    fn keep<const IS_MAX: bool>(self) -> i128 {
        wide(self.0).wrapping_sub(!IS_MAX as i128)
    }

    #[inline(always)]
    fn better<const IS_MAX: bool>(a: i128, b: i128) -> i128 {
        if IS_MAX {
            a.max(b)
        } else {
            a.min(b)
        }
    }

    #[inline(always)]
    fn best<const IS_MAX: bool, S: IsaSimd>(simd: S, values: &[Self]) -> i128 {
        if !has_vectors::<S, _>(values) {
            return each::<_, IS_MAX>(values);
        }
        let best = extreme_number::<S, IS_MAX, 2>(simd, numbers(values), Self::NULL.0);
        Self(best).keep::<IS_MAX>()
    }

    #[inline(always)]
    fn out<const IS_MAX: bool>(kept: i128) -> Self {
        Self(words(kept.wrapping_add(!IS_MAX as i128)))
    }
}

/// A group keeps the value with its sign bit turned over, so that unsigned numbers compare,
/// and in two halves, which the compiler selects in registers: whole arrays of words go
/// through memory.
impl Extremal for Decimal256 {
    type Kept = U256;
    type Out = Self;

    #[inline(always)]
    fn none<const IS_MAX: bool>() -> U256 {
        Self::NULL.keep::<IS_MAX>()
    }

    #[inline(always)]
    fn keep<const IS_MAX: bool>(self) -> U256 {
        let [first, second, third, fourth] = self.0;
        let value = U256 {
            hi: wide([first ^ SIGN, second]) as u128,
            lo: wide([third, fourth]) as u128,
        };
        value.wrapping_sub(U256::of(!IS_MAX as u128))
    }

    #[inline(always)]
    fn better<const IS_MAX: bool>(a: U256, b: U256) -> U256 {
        // one chain of subtractions
        let (smaller, larger) = if IS_MAX { (a, b) } else { (b, a) };
        let (_, borrow) = smaller.lo.borrowing_sub(larger.lo, false);
        let (_, is_b) = smaller.hi.borrowing_sub(larger.hi, borrow);
        select_unpredictable(is_b, b, a)
    }

    #[inline(always)]
    fn best<const IS_MAX: bool, S: IsaSimd>(simd: S, values: &[Self]) -> U256 {
        if !has_vectors::<S, _>(values) {
            return each::<_, IS_MAX>(values);
        }
        let best = extreme_number::<S, IS_MAX, 4>(simd, numbers(values), Self::NULL.0);
        Self(best).keep::<IS_MAX>()
    }

    #[inline(always)]
    fn out<const IS_MAX: bool>(kept: U256) -> Self {
        let value = kept.wrapping_add(U256::of(!IS_MAX as u128));
        let [first, second] = words(value.hi as i128);
        let [third, fourth] = words(value.lo as i128);
        Self([first ^ SIGN, second, third, fourth])
    }
}

/// `max` for `IS_MAX`, or else `min`.
#[derive(Copy, Clone, Default)]
pub struct Extreme<T, const IS_MAX: bool>(PhantomData<T>);

pub type Min<T> = Extreme<T, false>;
pub type Max<T> = Extreme<T, true>;

impl<T: Extremal, const IS_MAX: bool> Fold for Extreme<T, IS_MAX> {
    type State = T::Kept;
    type Row = T;
    type Out = T::Out;

    const HAS_RUNS: bool = true;

    fn empty(self) -> T::Kept {
        T::none::<IS_MAX>()
    }

    #[inline(always)]
    fn add(self, state: T::Kept, value: T) -> T::Kept {
        T::better::<IS_MAX>(state, value.keep::<IS_MAX>())
    }

    #[inline(always)]
    fn add_run<S: IsaSimd>(self, simd: S, state: T::Kept, values: &[T]) -> T::Kept {
        T::better::<IS_MAX>(state, T::best::<IS_MAX, S>(simd, values))
    }

    #[inline(always)]
    fn merge(self, into: T::Kept, from: T::Kept) -> T::Kept {
        T::better::<IS_MAX>(into, from)
    }

    #[inline(always)]
    fn finish(self, state: T::Kept) -> T::Out {
        T::out::<IS_MAX>(state)
    }
}
