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

//! `bit_and`, `bit_or`, `bit_xor`, `bool_and` and `bool_or`.

use crate::kernel::agg::fold::{Fold, RUN};
use crate::kernel::agg::runs::{any, reduce};
use crate::kernel::agg::types::{numbers, Bool, Byte, Nullable, Short};
use crate::kernel::expr::vector::Value;
use crate::kernel::simd::Simd;
use std::marker::PhantomData;
use std::ops::{BitAnd, BitOr, BitXor, Not};
use std::simd::cmp::SimdPartialEq;
use std::simd::num::SimdInt;
use std::simd::{Mask, Select, Simd as Lanes, SimdElement};

/// An integer with bits.
pub trait Bits:
    Copy
    + PartialEq
    + BitAnd<Output = Self>
    + BitOr<Output = Self>
    + BitXor<Output = Self>
    + Not<Output = Self>
    + Send
    + Sync
    + 'static
{
    const ZERO: Self;
    const ONES: Self;

    fn reduce_op<S: Simd, O: BitOp>(simd: S, values: &[Self]) -> Self;

    fn reduce_nullable<S: Simd, O: BitOp>(
        simd: S,
        values: &[Self],
        null: Self,
    ) -> (Self, Self, bool);
}

macro_rules! bits {
    ($($ty:ty: $lanes:literal;)*) => {$(
        impl Bits for $ty {
            const ZERO: Self = 0;
            const ONES: Self = -1;

            #[inline(always)]
            fn reduce_op<S: Simd, O: BitOp>(simd: S, values: &[Self]) -> Self {
                let identity = Lanes::<$ty, $lanes>::splat(O::identity());
                let reduced = reduce::<S, $ty, Lanes<$ty, $lanes>, $lanes>(
                    simd,
                    values,
                    O::identity(),
                    identity,
                    #[inline(always)]
                    |acc, chunk| O::apply_simd(acc, chunk),
                    #[inline(always)]
                    |a, b| O::apply_simd(a, b),
                );
                O::reduce_simd(reduced)
            }

            #[inline(always)]
            fn reduce_nullable<S: Simd, O: BitOp>(
                simd: S,
                values: &[Self],
                null: Self,
            ) -> (Self, Self, bool) {
                let null_vec = Lanes::<$ty, $lanes>::splat(null);
                let identity = Lanes::<$ty, $lanes>::splat(O::identity());
                let zero = Lanes::<$ty, $lanes>::splat(0);
                let start = (identity, zero, Mask::splat(false));
                let (all, signs, has_value) = reduce::<
                    S,
                    $ty,
                    (Lanes<$ty, $lanes>, Lanes<$ty, $lanes>, Mask<$ty, $lanes>),
                    $lanes,
                >(
                    simd,
                    values,
                    null,
                    start,
                    #[inline(always)]
                    |(all, signs, has_value), chunk| {
                        let is_value = chunk.simd_ne(null_vec);
                        let added = is_value.select(chunk, identity);
                        let sign = is_value.select(chunk, zero);
                        (O::apply_simd(all, added), signs | sign, has_value | is_value)
                    },
                    #[inline(always)]
                    |(all_a, signs_a, has_a), (all_b, signs_b, has_b)| {
                        (O::apply_simd(all_a, all_b), signs_a | signs_b, has_a | has_b)
                    },
                );
                (O::reduce_simd(all), signs.reduce_or(), has_value.any())
            }
        }
    )*};
}

bits! {
    i8: 64;
    i16: 32;
    i32: 16;
    i64: 8;
}

/// AND, OR or XOR.
pub trait BitOp: Copy + Default + Send + Sync + 'static {
    /// The value of the operation over no values, in the bits of `T`.
    fn identity<T: Bits>() -> T;

    fn apply<T: Bits>(a: T, b: T) -> T;

    fn apply_simd<T: SimdElement, const N: usize>(a: Lanes<T, N>, b: Lanes<T, N>) -> Lanes<T, N>
    where
        Lanes<T, N>: BitAnd<Output = Lanes<T, N>>
            + BitOr<Output = Lanes<T, N>>
            + BitXor<Output = Lanes<T, N>>;

    fn reduce_simd<T: SimdElement, const N: usize>(v: Lanes<T, N>) -> T
    where
        Lanes<T, N>: SimdInt<Scalar = T>;

    /// Whether every operation from `state` on gives `state`.
    fn is_final<T: Bits>(state: T) -> bool;

    /// Whether no part of the operation can have given `null` when all of it gave
    /// `result`, from values that are not `null`, the integer of the sign bit alone, and
    /// of which some have that bit if `has_sign`.
    fn is_never_null<T: Bits>(result: T, null: T, has_sign: bool) -> bool;
}

#[derive(Copy, Clone, Default)]
pub struct And;

#[derive(Copy, Clone, Default)]
pub struct Or;

#[derive(Copy, Clone, Default)]
pub struct Xor;

impl BitOp for And {
    fn identity<T: Bits>() -> T {
        T::ONES
    }

    #[inline(always)]
    fn apply<T: Bits>(a: T, b: T) -> T {
        a & b
    }

    #[inline(always)]
    fn apply_simd<T: SimdElement, const N: usize>(a: Lanes<T, N>, b: Lanes<T, N>) -> Lanes<T, N>
    where
        Lanes<T, N>: BitAnd<Output = Lanes<T, N>>
            + BitOr<Output = Lanes<T, N>>
            + BitXor<Output = Lanes<T, N>>,
    {
        a & b
    }

    #[inline(always)]
    fn reduce_simd<T: SimdElement, const N: usize>(v: Lanes<T, N>) -> T
    where
        Lanes<T, N>: SimdInt<Scalar = T>,
    {
        v.reduce_and()
    }

    #[inline(always)]
    fn is_final<T: Bits>(state: T) -> bool {
        state == T::ZERO
    }

    #[inline(always)]
    fn is_never_null<T: Bits>(result: T, null: T, _has_sign: bool) -> bool {
        // what follows a part of the sign bit alone keeps that or nothing
        result != null && result != T::ZERO
    }
}

impl BitOp for Or {
    fn identity<T: Bits>() -> T {
        T::ZERO
    }

    #[inline(always)]
    fn apply<T: Bits>(a: T, b: T) -> T {
        a | b
    }

    #[inline(always)]
    fn apply_simd<T: SimdElement, const N: usize>(a: Lanes<T, N>, b: Lanes<T, N>) -> Lanes<T, N>
    where
        Lanes<T, N>: BitAnd<Output = Lanes<T, N>>
            + BitOr<Output = Lanes<T, N>>
            + BitXor<Output = Lanes<T, N>>,
    {
        a | b
    }

    #[inline(always)]
    fn reduce_simd<T: SimdElement, const N: usize>(v: Lanes<T, N>) -> T
    where
        Lanes<T, N>: SimdInt<Scalar = T>,
    {
        v.reduce_or()
    }

    #[inline(always)]
    fn is_final<T: Bits>(_state: T) -> bool {
        false
    }

    #[inline(always)]
    fn is_never_null<T: Bits>(_result: T, _null: T, _has_sign: bool) -> bool {
        // a value with the sign bit has another one, which stays
        true
    }
}

impl BitOp for Xor {
    fn identity<T: Bits>() -> T {
        T::ZERO
    }

    #[inline(always)]
    fn apply<T: Bits>(a: T, b: T) -> T {
        a ^ b
    }

    #[inline(always)]
    fn apply_simd<T: SimdElement, const N: usize>(a: Lanes<T, N>, b: Lanes<T, N>) -> Lanes<T, N>
    where
        Lanes<T, N>: BitAnd<Output = Lanes<T, N>>
            + BitOr<Output = Lanes<T, N>>
            + BitXor<Output = Lanes<T, N>>,
    {
        a ^ b
    }

    #[inline(always)]
    fn reduce_simd<T: SimdElement, const N: usize>(v: Lanes<T, N>) -> T
    where
        Lanes<T, N>: SimdInt<Scalar = T>,
    {
        v.reduce_xor()
    }

    #[inline(always)]
    fn is_final<T: Bits>(_state: T) -> bool {
        false
    }

    #[inline(always)]
    fn is_never_null<T: Bits>(_result: T, _null: T, has_sign: bool) -> bool {
        !has_sign
    }
}

/// The operation over INT or LONG values: NULL adds nothing, and a state that
/// becomes NULL starts again at the next value.
#[derive(Copy, Clone, Default)]
pub struct NullableBits<T, O>(PhantomData<(T, O)>);

/// What a value adds: the identity for NULL.
#[inline(always)]
fn added<T: Bits + Nullable, O: BitOp>(value: T) -> T {
    if value == T::NULL {
        O::identity()
    } else {
        value
    }
}

impl<T: Bits + Nullable, O: BitOp> Fold for NullableBits<T, O> {
    type State = T;
    type Row = T;
    type Out = T;

    const HAS_RUNS: bool = true;

    fn empty(self) -> T {
        T::NULL
    }

    #[inline(always)]
    fn add(self, state: T, value: T) -> T {
        let both = if state == T::NULL {
            value
        } else {
            O::apply(state, value)
        };
        if value == T::NULL {
            state
        } else {
            both
        }
    }

    #[inline(always)]
    fn add_run<S: Simd>(self, simd: S, mut state: T, values: &[T]) -> T {
        for values in values.chunks(RUN) {
            let start = if state == T::NULL {
                O::identity()
            } else {
                state
            };
            let (chunk_all, chunk_signs, chunk_has_value) =
                T::reduce_nullable::<S, O>(simd, values, T::NULL);
            let has_value = state != T::NULL || chunk_has_value;
            if !has_value {
                continue;
            }
            let all = O::apply(start, chunk_all);
            let signs = (if state != T::NULL { state } else { T::ZERO }) | chunk_signs;
            if O::is_never_null(all, T::NULL, signs & T::NULL != T::ZERO) {
                state = all;
                continue;
            }
            // most parts are not NULL
            let mut part = start;
            let mut is_null = false;
            for &value in values {
                part = O::apply(part, added::<T, O>(value));
                is_null |= part == T::NULL;
            }
            if !is_null {
                state = part;
                continue;
            }
            for &value in values {
                state = self.add(state, value);
            }
            if O::is_final(state) {
                return state;
            }
        }
        state
    }

    #[inline(always)]
    fn merge(self, into: T, from: T) -> T {
        self.add(into, from)
    }

    #[inline(always)]
    fn finish(self, state: T) -> T {
        state
    }
}

/// A type that is an integer of up to 16 bits without a NULL.
pub trait Plain: Value + Send + Sync {
    type Number: Bits + Value;
    /// A number with room for [`Plain::HAS_ROWS`] above it.
    type Flagged: Bits + From<Self::Number>;

    const HAS_ROWS: Self::Flagged;

    fn number(self) -> Self::Number;

    fn as_numbers(values: &[Self]) -> &[Self::Number];

    /// The number below the flag.
    fn narrow(state: Self::Flagged) -> Self::Number;
}

macro_rules! plain {
    ($($ty:ty: $number:ty, $flagged:ty;)*) => {$(
        impl Plain for $ty {
            type Number = $number;
            type Flagged = $flagged;

            const HAS_ROWS: $flagged = 1 << <$number>::BITS;

            #[inline(always)]
            fn number(self) -> $number {
                self.0
            }

            #[inline(always)]
            fn as_numbers(values: &[Self]) -> &[$number] {
                numbers(values)
            }

            #[inline(always)]
            fn narrow(state: $flagged) -> $number {
                state as $number
            }
        }
    )*};
}

plain! {
    Byte: i8, i16;
    Short: i16, i32;
}

/// `bit_or` or `bit_xor` of BYTE or SHORT values, which have no NULL: over no values it is 0.
#[derive(Copy, Clone, Default)]
pub struct PlainBits<T, O>(PhantomData<(T, O)>);

impl<T: Plain, O: BitOp> Fold for PlainBits<T, O> {
    type State = T::Number;
    type Row = T;
    type Out = T::Number;

    const HAS_RUNS: bool = true;

    fn empty(self) -> T::Number {
        O::identity()
    }

    #[inline(always)]
    fn add(self, state: T::Number, value: T) -> T::Number {
        O::apply(state, value.number())
    }

    #[inline(always)]
    fn add_run<S: Simd>(self, simd: S, state: T::Number, values: &[T]) -> T::Number {
        if values.is_empty() {
            return state;
        }
        O::apply(
            state,
            T::Number::reduce_op::<S, O>(simd, T::as_numbers(values)),
        )
    }

    #[inline(always)]
    fn merge(self, into: T::Number, from: T::Number) -> T::Number {
        O::apply(into, from)
    }

    #[inline(always)]
    fn finish(self, state: T::Number) -> T::Number {
        state
    }
}

/// `bit_and` of BYTE or SHORT values: over no values it is 0 as well, which is not what it
/// starts from, so the state tells whether there were any.
#[derive(Copy, Clone, Default)]
pub struct PlainAnd<T>(PhantomData<T>);

impl<T: Plain> Fold for PlainAnd<T> {
    type State = T::Flagged;
    type Row = T;
    type Out = T::Number;

    const HAS_RUNS: bool = true;

    fn empty(self) -> T::Flagged {
        T::Flagged::ONES & !T::HAS_ROWS
    }

    #[inline(always)]
    fn add(self, state: T::Flagged, value: T) -> T::Flagged {
        (state & value.number().into()) | T::HAS_ROWS
    }

    #[inline(always)]
    fn add_run<S: Simd>(self, simd: S, state: T::Flagged, values: &[T]) -> T::Flagged {
        if values.is_empty() {
            return state;
        }
        let all = T::Number::reduce_op::<S, And>(simd, T::as_numbers(values));
        (state & all.into()) | T::HAS_ROWS
    }

    #[inline(always)]
    fn merge(self, into: T::Flagged, from: T::Flagged) -> T::Flagged {
        // a state without rows has all bits but the flag
        (into & from & !T::HAS_ROWS) | ((into | from) & T::HAS_ROWS)
    }

    #[inline(always)]
    fn finish(self, state: T::Flagged) -> T::Number {
        if state & T::HAS_ROWS == T::Flagged::ZERO {
            T::Number::ZERO
        } else {
            T::narrow(state)
        }
    }
}

/// `bool_and`, or `bool_or` for `IS_OR`: false over no rows.
///
/// A state is 0 without rows, else 1, or 2 once a value decided the result: false for
/// `bool_and` and true for `bool_or`.
#[derive(Copy, Clone)]
pub struct Bools<const IS_OR: bool>;

const UNDECIDED: u8 = 1;
const DECIDED: u8 = 2;

impl<const IS_OR: bool> Bools<IS_OR> {
    #[inline(always)]
    fn state_of(Bool(value): Bool) -> u8 {
        UNDECIDED + ((value == 1) == IS_OR) as u8
    }
}

impl<const IS_OR: bool> Fold for Bools<IS_OR> {
    type State = u8;
    type Row = Bool;
    type Out = u8;

    const HAS_RUNS: bool = true;

    fn empty(self) -> u8 {
        0
    }

    #[inline(always)]
    fn add(self, state: u8, value: Bool) -> u8 {
        state.max(Self::state_of(value))
    }

    #[inline(always)]
    fn add_run<S: Simd>(self, simd: S, state: u8, values: &[Bool]) -> u8 {
        if values.is_empty() || state == DECIDED {
            return state;
        }
        let one = Lanes::<u8, 64>::splat(1);
        let is_decided = if IS_OR {
            let is_true = |values: Lanes<u8, 64>| values.simd_eq(one);
            any(simd, numbers(values), 0, is_true)
        } else {
            let is_false = |values: Lanes<u8, 64>| values.simd_ne(one);
            any(simd, numbers(values), 1, is_false)
        };
        UNDECIDED + is_decided as u8
    }

    #[inline(always)]
    fn merge(self, into: u8, from: u8) -> u8 {
        into.max(from)
    }

    #[inline(always)]
    fn finish(self, state: u8) -> u8 {
        (state == if IS_OR { DECIDED } else { UNDECIDED }) as u8
    }

    /// Once the result is known, the values change nothing.
    #[inline(always)]
    fn reads(self, state: u8) -> bool {
        state != DECIDED
    }
}
