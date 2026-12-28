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

//! The physical types whose NULL differs from that of the number that stores
//! them.

use crate::kernel::agg::limbs::count_numbers;
use crate::kernel::agg::runs::count;
use crate::kernel::error::KernelResult;
use crate::kernel::expr::vector::Value;
use crate::kernel::expr::view::{Encoding, View};
use crate::kernel::simd::Simd;
use std::simd::cmp::SimdPartialEq;
use std::simd::Simd as Lanes;

/// A value of a physical type that knows its NULL. An `i8` to `i64` is a DECIMAL
/// of its width, an INT, LONG, DATE, TIMESTAMP or the key of a SYMBOL.
pub trait Nullable: Value + PartialEq {
    /// What a column stores for NULL, or the value an aggregate of no rows has for
    /// a type without one.
    const NULL: Self;

    /// Whether any value of this type can be NULL.
    const CAN_BE_NULL: bool = true;

    fn is_null(self) -> bool;

    /// The values of `values` that are not NULL.
    #[inline(always)]
    fn count_run<S: Simd>(_simd: S, values: &[Self]) -> i64 {
        values.iter().filter(|value| !value.is_null()).count() as i64
    }

    /// Returns whether no element of `values` is NULL, compiled for the CPU's SIMD tier.
    #[inline(always)]
    fn has_no_nulls<S: Simd>(_simd: S, values: &[Self]) -> bool {
        if !Self::CAN_BE_NULL {
            return true;
        }
        values.iter().all(|value| !value.is_null())
    }
}

macro_rules! newtypes {
    ($($(#[$doc:meta])* $name:ident($stored:ty);)*) => {$(
        $(#[$doc])*
        #[derive(Copy, Clone, Default, PartialEq, Debug)]
        #[repr(transparent)]
        pub struct $name(pub $stored);

        // SAFETY: the type is the number it wraps.
        unsafe impl Value for $name {}

        impl Wrapper for $name {
            type Number = $stored;
        }
    )*};
}

/// A transparent struct of a number.
pub trait Wrapper: Value {
    type Number: Value;
}

/// The numbers that `values` wrap.
#[inline(always)]
pub fn numbers<T: Wrapper>(values: &[T]) -> &[T::Number] {
    const { assert!(size_of::<T>() == size_of::<T::Number>()) };
    // SAFETY: a wrapper is as its number in memory.
    unsafe { std::slice::from_raw_parts(values.as_ptr() as *const T::Number, values.len()) }
}

newtypes! {
    Bool(u8);
    Byte(i8);
    Short(i16);
    Char(u16);
    Ipv4(u32);
    GeoByte(i8);
    GeoShort(i16);
    GeoInt(i32);
    GeoLong(i64);
    /// Low, high.
    Uuid([u64; 2]);
    /// High, low.
    Decimal128([u64; 2]);
    /// The lowest word first.
    Long256([u64; 4]);
    /// The highest word first.
    Decimal256([u64; 4]);
}

/// Two unsigned halves, the high one first.
impl PartialOrd for Uuid {
    #[inline(always)]
    fn partial_cmp(&self, other: &Self) -> Option<std::cmp::Ordering> {
        let order = |uuid: &Self| (uuid.0[1] as u128) << 64 | uuid.0[0] as u128;
        order(self).partial_cmp(&order(other))
    }
}

/// The NULL of a 64-bit integer.
pub const LONG_NULL: i64 = i64::MIN;
const NULL_WORD: u64 = LONG_NULL as u64;

/// Whether the words are equal, without a branch.
#[inline(always)]
fn is_same<const W: usize>(a: [u64; W], b: [u64; W]) -> bool {
    a.iter().zip(&b).fold(0, |any, (a, b)| any | (a ^ b)) == 0
}

macro_rules! nullable {
    ($($ty:ty: $can_be_null:expr, $null:expr, $value:ident => $is_null:expr, $nulls:expr;)*) => {$(
        impl Nullable for $ty {
            const NULL: Self = $null;
            const CAN_BE_NULL: bool = $can_be_null;

            #[inline(always)]
            fn is_null(self) -> bool {
                let $value = self;
                $is_null
            }

            #[inline(always)]
            fn count_run<S: Simd>(_simd: S, values: &[Self]) -> i64 {
                (values.len() - $nulls(numbers(values), Self::NULL.0)) as i64
            }

            #[inline(always)]
            fn has_no_nulls<S: Simd>(_simd: S, values: &[Self]) -> bool {
                if !Self::CAN_BE_NULL {
                    return true;
                }
                $nulls(numbers(values), Self::NULL.0) == 0
            }
        }
    )*};
}

nullable! {
    Bool: false, Self(0), _value => false, |_, _| 0;
    Byte: false, Self(0), _value => false, |_, _| 0;
    Short: false, Self(0), _value => false, |_, _| 0;
    Uuid: true, Self([NULL_WORD; 2]), value => is_same(value.0, Self::NULL.0), count_numbers;
    Decimal128: true, Self([NULL_WORD, 0]), value => is_same(value.0, Self::NULL.0), count_numbers;
    Long256: true, Self([NULL_WORD; 4]), value => is_same(value.0, Self::NULL.0), count_numbers;
    Decimal256: true, Self([NULL_WORD, 0, 0, 0]), value => is_same(value.0, Self::NULL.0), count_numbers;
}

macro_rules! nullable_number {
    ($($ty:ty as $stored:ty: $null:expr;)*) => {$(
        impl Nullable for $ty {
            const NULL: Self = $null;

            #[inline(always)]
            fn is_null(self) -> bool {
                self == Self::NULL
            }

            #[inline(always)]
            fn count_run<S: Simd>(simd: S, values: &[Self]) -> i64 {
                // SAFETY: the type is the number it wraps.
                let values = unsafe {
                    std::slice::from_raw_parts(values.as_ptr() as *const $stored, values.len())
                };
                // SAFETY: as above.
                let null: $stored = unsafe { std::mem::transmute_copy(&Self::NULL) };
                let nulls = count::<S, $stored, { 64 / size_of::<$stored>() }>(
                    simd,
                    values,
                    !null,
                    #[inline(always)]
                    |values| values.simd_eq(Lanes::splat(null)),
                );
                values.len() as i64 - nulls
            }

            #[inline(always)]
            fn has_no_nulls<S: Simd>(_simd: S, values: &[Self]) -> bool {
                const N: usize = 64 / size_of::<$stored>();
                // SAFETY: the type is the number it wraps.
                let raw = unsafe {
                    std::slice::from_raw_parts(values.as_ptr() as *const $stored, values.len())
                };
                // SAFETY: as above.
                let null: $stored = unsafe { std::mem::transmute_copy(&Self::NULL) };
                let splat = Lanes::<$stored, N>::splat(null);
                let (chunks, tail) = raw.as_chunks::<N>();
                let mut found = std::simd::Mask::splat(false);
                for chunk in chunks {
                    found |= Lanes::from_array(*chunk).simd_eq(splat);
                }
                if found.any() {
                    return false;
                }
                for &v in tail {
                    if v == null {
                        return false;
                    }
                }
                true
            }
        }
    )*};
}

nullable_number! {
    i8 as i8: i8::MIN;
    i16 as i16: i16::MIN;
    i32 as i32: i32::MIN;
    i64 as i64: i64::MIN;
    Char as u16: Self(0);
    Ipv4 as u32: Self(0);
    GeoByte as i8: Self(-1);
    GeoShort as i16: Self(-1);
    GeoInt as i32: Self(-1);
    GeoLong as i64: Self(-1);
}

macro_rules! nullable_float {
    ($($ty:ty, $is_finite:ident, $is_nonfinite:ident;)*) => {$(
        /// An infinity is NULL too, as `Numbers.isNull()` of Java has it.
        impl Nullable for $ty {
            const NULL: Self = <$ty>::NAN;

            #[inline(always)]
            fn is_null(self) -> bool {
                !self.is_finite()
            }

            #[inline(always)]
            fn count_run<S: Simd>(simd: S, values: &[Self]) -> i64 {
                const N: usize = 64 / size_of::<$ty>();
                if S::COUNTS_FINITE {
                    return count::<S, $ty, N>(
                        simd,
                        values,
                        <$ty>::NAN,
                        #[inline(always)]
                        |values| simd.$is_finite(values),
                    );
                }
                let nulls = count::<S, $ty, N>(
                    simd,
                    values,
                    0.0,
                    #[inline(always)]
                    |values| simd.$is_nonfinite(values),
                );
                values.len() as i64 - nulls
            }

            #[inline(always)]
            fn has_no_nulls<S: Simd>(simd: S, values: &[Self]) -> bool {
                const N: usize = 64 / size_of::<$ty>();
                let (chunks, tail) = values.as_chunks::<N>();
                for block in chunks.chunks(32) {
                    let mut nonfinite = std::simd::Mask::splat(false);
                    for chunk in block {
                        nonfinite |= simd.$is_nonfinite(Lanes::from_array(*chunk));
                    }
                    if nonfinite.any() {
                        return false;
                    }
                }
                tail.iter().all(|v| v.is_finite())
            }
        }
    )*};
}

nullable_float! {
    f32, is_finite_f32, is_nonfinite_f32;
    f64, is_finite_f64, is_nonfinite_f64;
}

impl Nullable for View {
    const NULL: Self = View::NULL;

    #[inline(always)]
    fn is_null(self) -> bool {
        View::is_null(self)
    }
}

/// What a batch holds of a text or an array: its [`View`], or anything else that tells
/// where the value is.
pub trait Source: Nullable + Send + Sync {
    /// The view of the value.
    ///
    /// # Safety
    /// The value is readable: it is one of the batch of the call.
    unsafe fn view(self) -> KernelResult<View>;

    /// The bytes of a text in the encoding `E`, empty for NULL, and whether it is ASCII for
    /// certain.
    ///
    /// # Safety
    /// As for [`Source::view`], for as long as `'a`.
    #[inline(always)]
    unsafe fn text<'a, E: Encoding>(self) -> KernelResult<(&'a [u8], bool)> {
        // SAFETY: forwarded to the caller.
        unsafe {
            let view = self.view()?;
            Ok((E::bytes(view.units::<E>()), view.is_ascii()))
        }
    }
}

impl Source for View {
    #[inline(always)]
    unsafe fn view(self) -> KernelResult<View> {
        Ok(self)
    }
}

/// The [`Source`]s of a caller of the kernels.
pub trait Layout {
    type Varchar: Source;
    type Str: Source;
    type Array: Source;
}

/// The layout of the expressions.
pub struct Views;

impl Layout for Views {
    type Varchar = View;
    type Str = View;
    type Array = View;
}
