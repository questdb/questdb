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

//! `sum` and `avg` of decimals, and results of a wider type than the values need.
//!
//! A sum has a wider type than its values: 64 bits for those of 8 and 16 bits, 128
//! for 32 and 64, 256 for 128, and 320 for 256. It holds more rows than any group has, so
//! a sum never wraps, and whether it passes the 256 bits of the widest decimal, for which
//! the query fails, does not depend on the order of the rows.
//!
//! The type of a call says what its result looks like, not how to compute it: over values
//! that are known to have few digits the narrow kernel computes a DECIMAL(76, s) too, and
//! [`DecimalKernel`] widens it as the group finishes.

use crate::allocator::AcVec;
use crate::kernel::agg::extreme::{wide, words};
use crate::kernel::agg::fold::{
    fits_i64_simd, tally_fold, update_all_fold, update_fold, Fold, FoldKernel,
};
use crate::kernel::agg::heap::Heap;
use crate::kernel::agg::limbs::{sum_words, SIGN};
use crate::kernel::agg::ranges::{add_each_fold, add_rising_fold, OverRanges};
use crate::kernel::agg::runs::BLOCK;
use crate::kernel::agg::sum::{sum_exactly, sum_shorts, Whole};
use crate::kernel::agg::types::{numbers, Decimal128, Decimal256, Nullable};
use crate::kernel::agg::{fail_cell, Aggregate, Finish, SharedStates, State, States, Tally};
use crate::kernel::error::{KernelError, KernelResult};
use crate::kernel::expr::errors::CellErrors;
use crate::kernel::expr::ops::decimal::wide::{
    compare_half, mul_wide, pow10, Divisor, I256, MAX_DIGITS, U256,
};
use crate::kernel::expr::types::SqlType;
use crate::kernel::expr::vector::{OwnedVector, Sel, Vector};
use crate::kernel::simd::{Simd as IsaSimd, Tier};
use std::borrow::Cow;
use std::hint::select_unpredictable;
use std::marker::PhantomData;
use std::mem::offset_of;
use std::ops::Range;
use std::simd::num::SimdInt;
use std::simd::Simd;

/// Runs `$body` with `$D` as the type that holds the decimals of the type `$ty`.
macro_rules! with_decimal {
    ($ty:expr, $D:ident => $body:expr, $otherwise:expr) => {
        with_decimal!(
            @ $ty, $D => $body, $otherwise;
            DECIMAL8 => i8,
            DECIMAL16 => i16,
            DECIMAL32 => i32,
            DECIMAL64 => i64,
            DECIMAL128 => $crate::kernel::agg::types::Decimal128,
            DECIMAL256 => $crate::kernel::agg::types::Decimal256,
        )
    };
    (@ $ty:expr, $D:ident => $body:expr, $otherwise:expr; $($tag:ident => $type:ty,)+) => {
        match $ty.tag() {
            $($crate::kernel::expr::types::tag::$tag => {
                type $D = $type;
                $body
            })+
            _ => $otherwise,
        }
    };
}
pub(in crate::kernel) use with_decimal;

/// The type of a sum.
pub trait Total: Copy + Send + Sync + 'static {
    const ZERO: Self;

    fn plus(self, other: Self) -> Self;

    /// Adds the value to a sum in memory.
    #[inline(always)]
    fn add_to(self, sum: State) {
        sum.write(sum.read::<Self>().plus(self));
    }

    /// The sum without `other`, which it has.
    fn minus(self, other: Self) -> Self;

    /// The sum, unless it takes more than 256 bits.
    fn wide(self) -> Option<I256>;

    /// A sum from a 128-bit signed value, such as the exact sum of a compact 64-bit run.
    fn of_i128(value: i128) -> Self;
}

/// The type of a sum that a column can store. It holds more than any sum takes, so its NULL
/// tells a sum of no values.
pub trait StoredTotal: Total + PartialEq {
    type Out: Stored;
    const NULL: Self;

    fn store(self) -> Self::Out;

    /// Returns whether the stored sum in `state` is [`Self::NULL`], comparing only the high
    /// 64-bit word first so non-empty wide states skip reading lower words.
    #[inline(always)]
    fn is_null_in(state: State) -> bool {
        state.read::<Self>() == Self::NULL
    }

    /// The sum with one value more, for a sum that is NULL until it has one.
    #[inline(always)]
    fn with(self, value: Self) -> Self {
        let sum = if self == Self::NULL { Self::ZERO } else { self };
        sum.plus(value)
    }
}

macro_rules! total {
    ($($ty:ty),*) => {$(
        impl Total for $ty {
            const ZERO: Self = 0;

            #[inline(always)]
            fn plus(self, other: Self) -> Self {
                self.wrapping_add(other)
            }

            #[inline(always)]
            fn minus(self, other: Self) -> Self {
                self.wrapping_sub(other)
            }

            #[inline(always)]
            fn wide(self) -> Option<I256> {
                Some(I256::of(self as i128))
            }

            #[inline(always)]
            fn of_i128(value: i128) -> Self {
                value as Self
            }
        }
    )*};
}

total!(i64, i128);

impl Total for I256 {
    const ZERO: Self = I256::of(0);

    #[inline(always)]
    fn plus(self, other: Self) -> Self {
        self.wrapping_add(other)
    }

    #[inline(always)]
    fn minus(self, other: Self) -> Self {
        self.wrapping_sub(other)
    }

    #[inline(always)]
    fn wide(self) -> Option<I256> {
        Some(self)
    }

    #[inline(always)]
    fn of_i128(value: i128) -> Self {
        I256::of(value)
    }

    /// Few values change the high half of a sum: the others leave it alone.
    #[inline(always)]
    fn add_to(self, sum: State) {
        // SAFETY: a sum has both halves.
        let (high, low) = unsafe {
            (
                sum.part(offset_of!(I256, hi)),
                sum.part(offset_of!(I256, lo)),
            )
        };
        let (half, carry) = low.read::<u128>().overflowing_add(self.lo);
        low.write(half);
        let change = self.hi.wrapping_add(carry as i128);
        if change != 0 {
            high.write(high.read::<i128>().wrapping_add(change));
        }
    }
}

impl StoredTotal for i64 {
    type Out = i64;
    const NULL: Self = i64::MIN;

    #[inline(always)]
    fn store(self) -> i64 {
        self
    }
}

impl StoredTotal for i128 {
    type Out = Decimal128;
    const NULL: Self = i128::MIN;

    #[inline(always)]
    fn store(self) -> Decimal128 {
        Decimal128(words(self))
    }

    #[inline(always)]
    fn is_null_in(state: State) -> bool {
        // SAFETY: `i128` is 16 bytes; on little-endian targets the high `i64` word is at offset 8.
        let high = unsafe { state.part(8).read::<i64>() };
        if high != i64::MIN {
            return false;
        }
        state.read::<u64>() == 0
    }
}

impl StoredTotal for I256 {
    type Out = Decimal256;
    const NULL: Self = I256::NULL;

    #[inline(always)]
    fn store(self) -> Decimal256 {
        Decimal256(self.words())
    }

    #[inline(always)]
    fn is_null_in(state: State) -> bool {
        // SAFETY: `I256::hi` is a 16-byte `i128` whose high `i64` sits at `+8` on little-endian.
        let high = unsafe { state.part(offset_of!(I256, hi) + 8).read::<i64>() };
        if high != i64::MIN {
            return false;
        }
        state.read::<I256>() == I256::NULL
    }
}

/// The sum of 256-bit decimals.
#[derive(Copy, Clone)]
#[repr(C, packed)]
pub struct Long320 {
    low: u128,
    middle: u128,
    high: i64,
}

impl Long320 {
    /// `value`, with its sign in the highest word.
    #[inline(always)]
    fn of(value: I256) -> Self {
        Self {
            low: value.lo,
            middle: value.hi as u128,
            high: (value.hi >> 64) as i64 >> 63,
        }
    }
}

impl Total for Long320 {
    const ZERO: Self = Self { low: 0, middle: 0, high: 0 };

    #[inline(always)]
    fn plus(self, other: Self) -> Self {
        let (low, carry) = self.low.overflowing_add(other.low);
        let (middle, is_over) = self.middle.overflowing_add(other.middle);
        let (middle, is_carried) = middle.overflowing_add(carry as u128);
        let high = self.high.wrapping_add(other.high);
        Self {
            low,
            middle,
            high: high.wrapping_add((is_over | is_carried) as i64),
        }
    }

    #[inline(always)]
    fn minus(self, other: Self) -> Self {
        let (low, borrow) = self.low.overflowing_sub(other.low);
        let (middle, is_under) = self.middle.overflowing_sub(other.middle);
        let (middle, is_borrowed) = middle.overflowing_sub(borrow as u128);
        let high = self.high.wrapping_sub(other.high);
        Self {
            low,
            middle,
            high: high.wrapping_sub((is_under | is_borrowed) as i64),
        }
    }

    #[inline(always)]
    fn wide(self) -> Option<I256> {
        let value = I256 { hi: self.middle as i128, lo: self.low };
        (Self::of(value).high == self.high).then_some(value)
    }

    #[inline(always)]
    fn of_i128(value: i128) -> Self {
        Self::of(I256::of(value))
    }

    /// Few values change the upper words of a sum: the others leave them alone.
    #[inline(always)]
    fn add_to(self, sum: State) {
        // SAFETY: a sum has all three parts.
        let (low_part, mid_part, high_part) = unsafe {
            (
                sum.part(offset_of!(Long320, low)),
                sum.part(offset_of!(Long320, middle)),
                sum.part(offset_of!(Long320, high)),
            )
        };
        let (low, carry) = low_part.read::<u128>().overflowing_add(self.low);
        low_part.write(low);
        let (d_mid, c1) = self.middle.overflowing_add(carry as u128);
        let mut d_high = self.high.wrapping_add(c1 as i64);
        if d_mid != 0 {
            let (middle, c2) = mid_part.read::<u128>().overflowing_add(d_mid);
            mid_part.write(middle);
            d_high = d_high.wrapping_add(c2 as i64);
        }
        if d_high != 0 {
            high_part.write(high_part.read::<i64>().wrapping_add(d_high));
        }
    }
}

/// A decimal that adds up.
pub trait Decimal: Nullable + Send + Sync {
    type Total: Total;

    fn total(self) -> Self::Total;

    /// The value if it always fits 64 bits, see [`Fold::integer`].
    #[inline(always)]
    fn integer(self) -> i64 {
        i64::MIN
    }

    /// What the value adds to a sum, 0 for NULL.
    #[inline(always)]
    fn added(self) -> Self::Total {
        select_unpredictable(self.is_null(), Self::Total::ZERO, self.total())
    }

    /// The sum of the values that are not NULL, and their number.
    fn sum_run<S: IsaSimd>(simd: S, values: &[Self]) -> (Self::Total, i64);
}

macro_rules! small {
    ($($ty:ident, $widen:expr;)*) => {$(
        impl Decimal for $ty {
            type Total = i64;

            #[inline(always)]
            fn total(self) -> i64 {
                self as i64
            }

            #[inline(always)]
            fn integer(self) -> i64 {
                select_unpredictable(self.is_null(), i64::MIN, self as i64)
            }

            /// NULL adds up like any number, and the count of the NULLs takes it back.
            #[inline(always)]
            fn sum_run<S: IsaSimd>(simd: S, values: &[Self]) -> (i64, i64) {
                let mut sum = 0;
                let mut count = 0;
                for values in values.chunks(BLOCK) {
                    count += Self::count_run(simd, values);
                    sum += sum_shorts(simd, values, $widen);
                }
                let nulls = values.len() as i64 - count;
                (sum - nulls * Self::NULL as i64, count)
            }
        }
    )*};
}

small! {
    i8, #[inline(always)] |values: Simd<i8, 32>| values.cast();
    i16, #[inline(always)] |values: Simd<i16, 32>| values;
}

impl Decimal for i32 {
    type Total = i128;

    #[inline(always)]
    fn total(self) -> i128 {
        self as i128
    }

    #[inline(always)]
    fn integer(self) -> i64 {
        select_unpredictable(self.is_null(), i64::MIN, self as i64)
    }

    #[inline(always)]
    fn sum_run<S: IsaSimd>(simd: S, values: &[Self]) -> (i128, i64) {
        // 2^32 values add up in 64 bits, more than a batch has
        let (sum, count) = <i32 as Whole>::sum_run(simd, values);
        (sum as i128, count)
    }
}

impl Decimal for i64 {
    type Total = i128;

    #[inline(always)]
    fn total(self) -> i128 {
        self as i128
    }

    /// NULL is the least value.
    #[inline(always)]
    fn integer(self) -> i64 {
        self
    }

    #[inline(always)]
    fn sum_run<S: IsaSimd>(simd: S, values: &[Self]) -> (i128, i64) {
        sum_exactly(simd, values)
    }
}

impl Decimal for Decimal128 {
    type Total = I256;

    #[inline(always)]
    fn total(self) -> I256 {
        I256::of(wide(self.0))
    }

    /// Selects the 128 bits, not the 256.
    #[inline(always)]
    fn added(self) -> I256 {
        I256::of(select_unpredictable(self.is_null(), 0, wide(self.0)))
    }

    #[inline(always)]
    fn sum_run<S: IsaSimd>(_simd: S, values: &[Self]) -> (I256, i64) {
        let ([high, low], count) = sum_signed(numbers(values));
        let high = high + (low >> 64);
        let sum = I256 {
            hi: high >> 64,
            lo: (high as u128) << 64 | low as u64 as u128,
        };
        (sum, count)
    }
}

impl Decimal for Decimal256 {
    type Total = Long320;

    #[inline(always)]
    fn total(self) -> Long320 {
        Long320::of(I256::of_words(self.0))
    }

    /// Selects the 256 bits, which registers hold, not the packed 320.
    #[inline(always)]
    fn added(self) -> Long320 {
        let value = I256::of_words(self.0);
        Long320::of(select_unpredictable(self.is_null(), I256::of(0), value))
    }

    #[inline(always)]
    fn sum_run<S: IsaSimd>(_simd: S, values: &[Self]) -> (Long320, i64) {
        let ([first, second, third, fourth], count) = sum_signed(numbers(values));
        let third = third + (fourth >> 64);
        let second = second + (third >> 64);
        let first = first + (second >> 64);
        let words = [first, second, third, fourth].map(|word| word as u64);
        let sum = Long320 {
            high: (first >> 64) as i64,
            ..Long320::of(I256::of_words(words))
        };
        (sum, count)
    }
}

/// The sum of the words of each rank of signed numbers with the highest word first, of
/// which the first one is a signed sum, and the number of those that are not NULL.
///
/// With the sign bit turned over all words of NULL are 0 and add nothing.
#[inline(always)]
fn sum_signed<const W: usize>(values: &[[u64; W]]) -> ([i128; W], i64) {
    let null = std::array::from_fn(|rank| if rank == 0 { SIGN } else { 0 });
    let (sums, nulls) = sum_words(values, null, null);
    let count = (values.len() - nulls) as i64;
    let mut sums = sums.map(|sum| sum as i128);
    sums[0] -= count as i128 * SIGN as i128;
    (sums, count)
}

/// `sum` of a decimal of up to 128 bits.
#[derive(Copy, Clone, Default)]
pub struct SumDecimal<D>(PhantomData<D>);

impl<D: Decimal<Total: StoredTotal>> Fold for SumDecimal<D> {
    type State = D::Total;
    type Row = D;
    type Out = <D::Total as StoredTotal>::Out;

    const HAS_RUNS: bool = true;
    const TAKES_COMPACT: bool = size_of::<D>() > size_of::<i64>();
    const SUMS_INTEGERS: bool = size_of::<D>() <= size_of::<i64>();
    const HAS_NO_NULL_UPDATE: bool = true;

    #[inline(always)]
    fn has_no_nulls<S: IsaSimd>(simd: S, rows: &[D]) -> bool {
        D::has_no_nulls(simd, rows)
    }

    #[inline(always)]
    fn is_null_row(row: D) -> bool {
        row.is_null()
    }

    #[inline(always)]
    fn add_to_present(self, state: State, value: D) {
        if !D::Total::is_null_in(state) {
            value.total().add_to(state);
        } else {
            state.write(value.total());
        }
    }

    #[inline(always)]
    fn integer(value: D) -> i64 {
        value.integer()
    }

    #[inline(always)]
    fn of_sum(self, sum: i64, _count: i64) -> D::Total {
        D::Total::of_i128(sum as i128)
    }

    fn empty(self) -> D::Total {
        D::Total::NULL
    }

    #[inline(always)]
    fn add(self, state: D::Total, value: D) -> D::Total {
        select_unpredictable(value.is_null(), state, state.with(value.total()))
    }

    #[inline(always)]
    fn add_to(self, state: State, value: D) {
        if !D::Total::is_null_in(state) {
            value.added().add_to(state);
        } else if !value.is_null() {
            state.write(value.total());
        }
    }

    #[inline(always)]
    fn add_run<S: IsaSimd>(self, simd: S, state: D::Total, values: &[D]) -> D::Total {
        match D::sum_run(simd, values) {
            (_, 0) => state,
            (sum, _) => state.with(sum),
        }
    }

    #[inline(always)]
    fn merge(self, into: D::Total, from: D::Total) -> D::Total {
        if from == D::Total::NULL {
            into
        } else {
            into.with(from)
        }
    }

    #[inline(always)]
    fn finish(self, state: D::Total) -> Self::Out {
        state.store()
    }

    fn update_compact(
        self,
        tier: Tier,
        args: &[Vector],
        sel: Sel,
        states: States,
    ) -> KernelResult<()> {
        update_fold(CompactSumDecimal::<D>(PhantomData), tier, args, sel, states)
    }

    fn update_all_compact(
        self,
        tier: Tier,
        args: &[Vector],
        sel: Sel,
        state: State,
    ) -> KernelResult<()> {
        update_all_fold(CompactSumDecimal::<D>(PhantomData), tier, args, sel, state)
    }

    fn add_each_compact(
        self,
        tier: Tier,
        args: &[Vector],
        rows: usize,
        ranges: &[Range<usize>],
        states: States,
    ) -> KernelResult<()> {
        add_each_fold(
            CompactSumDecimal::<D>(PhantomData),
            tier,
            args,
            rows,
            ranges,
            states,
        )
    }

    fn add_rising_compact(
        self,
        tier: Tier,
        args: &[Vector],
        rows: usize,
        ranges: &[Range<usize>],
        states: States,
        front: &mut AcVec<u64>,
    ) -> KernelResult<()> {
        add_rising_fold(
            CompactSumDecimal::<D>(PhantomData),
            tier,
            args,
            rows,
            ranges,
            states,
            front,
        )
    }

    fn tally_compact(
        self,
        tier: Tier,
        args: &[Vector],
        group_bytes: &[u8],
        counts: &[u32],
        states: States,
    ) -> KernelResult<bool> {
        tally_fold(
            CompactSumDecimal::<D>(PhantomData),
            tier,
            args,
            group_bytes,
            counts,
            states,
        )
    }
}

/// [`SumDecimal`] over a compact 64-bit decimal vector, sharing the exact same state.
#[derive(Copy, Clone)]
struct CompactSumDecimal<D>(PhantomData<D>);

impl<D: Decimal<Total: StoredTotal>> Fold for CompactSumDecimal<D> {
    type State = D::Total;
    type Row = i64;
    type Out = <D::Total as StoredTotal>::Out;

    const HAS_RUNS: bool = true;
    const SUMS_INTEGERS: bool = true;
    const HAS_NO_NULL_UPDATE: bool = true;

    #[inline(always)]
    fn has_no_nulls<S: IsaSimd>(simd: S, rows: &[i64]) -> bool {
        i64::has_no_nulls(simd, rows)
    }

    #[inline(always)]
    fn is_null_row(row: i64) -> bool {
        row == i64::MIN
    }

    #[inline(always)]
    fn fits_tally<S: IsaSimd>(_simd: S, rows: &[i64]) -> bool {
        fits_i64_simd(rows)
    }

    #[inline(always)]
    fn add_to_present(self, state: State, value: i64) {
        if !D::Total::is_null_in(state) {
            D::Total::of_i128(value as i128).add_to(state);
        } else {
            state.write(D::Total::of_i128(value as i128));
        }
    }

    /// NULL is the least value.
    #[inline(always)]
    fn integer(value: i64) -> i64 {
        value
    }

    #[inline(always)]
    fn of_sum(self, sum: i64, _count: i64) -> D::Total {
        D::Total::of_i128(sum as i128)
    }

    fn empty(self) -> D::Total {
        D::Total::NULL
    }

    #[inline(always)]
    fn add(self, state: D::Total, value: i64) -> D::Total {
        select_unpredictable(
            value == i64::MIN,
            state,
            state.with(D::Total::of_i128(value as i128)),
        )
    }

    #[inline(always)]
    fn add_to(self, state: State, value: i64) {
        if !D::Total::is_null_in(state) {
            let added = select_unpredictable(value == i64::MIN, 0, value);
            D::Total::of_i128(added as i128).add_to(state);
        } else if value != i64::MIN {
            state.write(D::Total::of_i128(value as i128));
        }
    }

    #[inline(always)]
    fn add_run<S: IsaSimd>(self, simd: S, state: D::Total, values: &[i64]) -> D::Total {
        match sum_exactly(simd, values) {
            (_, 0) => state,
            (sum, _) => state.with(D::Total::of_i128(sum)),
        }
    }

    #[inline(always)]
    fn merge(self, into: D::Total, from: D::Total) -> D::Total {
        if from == D::Total::NULL {
            into
        } else {
            into.with(from)
        }
    }

    #[inline(always)]
    fn finish(self, state: D::Total) -> Self::Out {
        state.store()
    }
}

/// The sum of the values of a group and their number, both 0 without values.
#[derive(Copy, Clone)]
#[repr(C, packed)]
pub struct DecimalMean<T: Copy> {
    pub sum: T,
    pub count: i64,
}

/// The state of `avg` of a decimal, which a [`Quotient`] divides, and of a sum that takes
/// more bits than a column has.
#[derive(Copy, Clone, Default)]
pub struct SumAndCount<D>(PhantomData<D>);

impl<D: Decimal> Fold for SumAndCount<D> {
    type State = DecimalMean<D::Total>;
    type Row = D;
    type Out = i64;

    const HAS_RUNS: bool = true;
    const TAKES_COMPACT: bool = size_of::<D>() > size_of::<i64>();
    const SUMS_INTEGERS: bool = size_of::<D>() <= size_of::<i64>();
    const HAS_NO_NULL_UPDATE: bool = true;

    #[inline(always)]
    fn has_no_nulls<S: IsaSimd>(simd: S, rows: &[D]) -> bool {
        D::has_no_nulls(simd, rows)
    }

    #[inline(always)]
    fn is_null_row(row: D) -> bool {
        row.is_null()
    }

    #[inline(always)]
    fn add_to_present(self, state: State, value: D) {
        // SAFETY: the state is a `DecimalMean`.
        let (sum, count) = unsafe {
            (
                state.part(offset_of!(Self::State, sum)),
                state.part(offset_of!(Self::State, count)),
            )
        };
        value.total().add_to(sum);
        count.write(count.read::<i64>() + 1);
    }

    #[inline(always)]
    fn integer(value: D) -> i64 {
        value.integer()
    }

    #[inline(always)]
    fn of_sum(self, sum: i64, count: i64) -> Self::State {
        DecimalMean { sum: D::Total::of_i128(sum as i128), count }
    }

    fn empty(self) -> Self::State {
        DecimalMean { sum: D::Total::ZERO, count: 0 }
    }

    #[inline(always)]
    fn add(self, state: Self::State, value: D) -> Self::State {
        let sum = state.sum;
        DecimalMean {
            sum: sum.plus(value.added()),
            count: state.count + !value.is_null() as i64,
        }
    }

    #[inline(always)]
    fn add_to(self, state: State, value: D) {
        // SAFETY: the state is a `DecimalMean`.
        let (sum, count) = unsafe {
            (
                state.part(offset_of!(Self::State, sum)),
                state.part(offset_of!(Self::State, count)),
            )
        };
        value.added().add_to(sum);
        count.write(count.read::<i64>() + !value.is_null() as i64);
    }

    #[inline(always)]
    fn add_run<S: IsaSimd>(self, simd: S, state: Self::State, values: &[D]) -> Self::State {
        let (sum, count) = D::sum_run(simd, values);
        self.merge(state, DecimalMean { sum, count })
    }

    #[inline(always)]
    fn merge(self, into: Self::State, from: Self::State) -> Self::State {
        let (sum, added) = (into.sum, from.sum);
        DecimalMean {
            sum: sum.plus(added),
            count: into.count + from.count,
        }
    }

    #[inline(always)]
    fn finish(self, state: Self::State) -> i64 {
        state.count
    }

    fn update_compact(
        self,
        tier: Tier,
        args: &[Vector],
        sel: Sel,
        states: States,
    ) -> KernelResult<()> {
        update_fold(
            CompactSumAndCount::<D>(PhantomData),
            tier,
            args,
            sel,
            states,
        )
    }

    fn update_all_compact(
        self,
        tier: Tier,
        args: &[Vector],
        sel: Sel,
        state: State,
    ) -> KernelResult<()> {
        update_all_fold(CompactSumAndCount::<D>(PhantomData), tier, args, sel, state)
    }

    fn add_each_compact(
        self,
        tier: Tier,
        args: &[Vector],
        rows: usize,
        ranges: &[Range<usize>],
        states: States,
    ) -> KernelResult<()> {
        add_each_fold(
            CompactSumAndCount::<D>(PhantomData),
            tier,
            args,
            rows,
            ranges,
            states,
        )
    }

    fn add_rising_compact(
        self,
        tier: Tier,
        args: &[Vector],
        rows: usize,
        ranges: &[Range<usize>],
        states: States,
        front: &mut AcVec<u64>,
    ) -> KernelResult<()> {
        add_rising_fold(
            CompactSumAndCount::<D>(PhantomData),
            tier,
            args,
            rows,
            ranges,
            states,
            front,
        )
    }

    fn tally_compact(
        self,
        tier: Tier,
        args: &[Vector],
        group_bytes: &[u8],
        counts: &[u32],
        states: States,
    ) -> KernelResult<bool> {
        tally_fold(
            CompactSumAndCount::<D>(PhantomData),
            tier,
            args,
            group_bytes,
            counts,
            states,
        )
    }
}

/// [`SumAndCount`] over a compact 64-bit decimal vector, sharing the exact same state.
#[derive(Copy, Clone)]
struct CompactSumAndCount<D>(PhantomData<D>);

impl<D: Decimal> Fold for CompactSumAndCount<D> {
    type State = DecimalMean<D::Total>;
    type Row = i64;
    type Out = i64;

    const HAS_RUNS: bool = true;
    const SUMS_INTEGERS: bool = true;
    const HAS_NO_NULL_UPDATE: bool = true;

    #[inline(always)]
    fn has_no_nulls<S: IsaSimd>(simd: S, rows: &[i64]) -> bool {
        i64::has_no_nulls(simd, rows)
    }

    #[inline(always)]
    fn is_null_row(row: i64) -> bool {
        row == i64::MIN
    }

    #[inline(always)]
    fn fits_tally<S: IsaSimd>(_simd: S, rows: &[i64]) -> bool {
        fits_i64_simd(rows)
    }

    #[inline(always)]
    fn add_to_present(self, state: State, value: i64) {
        // SAFETY: the state is a `DecimalMean`.
        let (sum, count) = unsafe {
            (
                state.part(offset_of!(Self::State, sum)),
                state.part(offset_of!(Self::State, count)),
            )
        };
        D::Total::of_i128(value as i128).add_to(sum);
        count.write(count.read::<i64>() + 1);
    }

    /// NULL is the least value.
    #[inline(always)]
    fn integer(value: i64) -> i64 {
        value
    }

    #[inline(always)]
    fn of_sum(self, sum: i64, count: i64) -> Self::State {
        DecimalMean { sum: D::Total::of_i128(sum as i128), count }
    }

    fn empty(self) -> Self::State {
        DecimalMean { sum: D::Total::ZERO, count: 0 }
    }

    #[inline(always)]
    fn add(self, state: Self::State, value: i64) -> Self::State {
        let is_valid = value != i64::MIN;
        let added = select_unpredictable(is_valid, value, 0);
        let sum = state.sum;
        DecimalMean {
            sum: sum.plus(D::Total::of_i128(added as i128)),
            count: state.count + is_valid as i64,
        }
    }

    #[inline(always)]
    fn add_to(self, state: State, value: i64) {
        // SAFETY: the state is a `DecimalMean`.
        let (sum, count) = unsafe {
            (
                state.part(offset_of!(Self::State, sum)),
                state.part(offset_of!(Self::State, count)),
            )
        };
        let is_valid = value != i64::MIN;
        let added = select_unpredictable(is_valid, value, 0);
        D::Total::of_i128(added as i128).add_to(sum);
        count.write(count.read::<i64>() + is_valid as i64);
    }

    #[inline(always)]
    fn add_run<S: IsaSimd>(self, simd: S, state: Self::State, values: &[i64]) -> Self::State {
        let (sum, count) = sum_exactly(simd, values);
        self.merge(state, DecimalMean { sum: D::Total::of_i128(sum), count })
    }

    #[inline(always)]
    fn merge(self, into: Self::State, from: Self::State) -> Self::State {
        let (sum, added) = (into.sum, from.sum);
        DecimalMean {
            sum: sum.plus(added),
            count: into.count + from.count,
        }
    }

    #[inline(always)]
    fn finish(self, state: Self::State) -> i64 {
        state.count
    }
}

/// How `avg` divides a sum at one scale by a count into a decimal of another scale.
#[derive(Copy, Clone)]
pub struct Quotient {
    /// The powers of ten that raise the sum and the count.
    up: u32,
    down: u32,
    /// Whether a scale passes that of any decimal, so that no sum divides.
    is_refused: bool,
}

impl Quotient {
    /// Of values of type `ty` into `result`.
    pub fn new(ty: SqlType, result: SqlType) -> Self {
        let (from, to) = (ty.decimal_scale(), result.decimal_scale());
        let (up, down) = (to.saturating_sub(from), from.saturating_sub(to));
        // the count has the scale 0
        let is_refused = up > 0 && from + up >= MAX_DIGITS || down >= MAX_DIGITS;
        Self { up, down, is_refused }
    }

    /// The mean of `count` values, more than 0, whose sum is `sum`, half to even, or
    /// why there is none.
    #[inline(always)]
    pub fn of(&self, sum: I256, count: u64) -> Result<I256, Reason> {
        if self.is_refused {
            return Err(format!(
                "Overflow in division: resulting scale would exceed maximum ({MAX_DIGITS})"
            )
            .into());
        }
        let dividend = scale_up(sum.magnitude(), self.up)?;
        let divisor = scale_up(U256::of(count as u128), self.down)?;
        // most sums take one word, which the hardware divides
        let (quotient, remainder) = match (narrow(dividend), narrow(divisor)) {
            (Some(dividend), Some(divisor)) => {
                // the divisor is a count of at least 1, times a power of ten
                let divisor = divisor.max(1);
                (
                    U256::of((dividend / divisor) as u128),
                    U256::of((dividend % divisor) as u128),
                )
            }
            _ => Divisor::of(divisor).div_rem(dividend),
        };
        let half = compare_half(remainder, divisor);
        let is_up = half.is_gt() || half.is_eq() && quotient.is_odd();
        let rounded = quotient.wrapping_add(U256::of(is_up as u128));
        Ok(rounded.signed(sum.is_negative()))
    }
}

fn narrow(value: U256) -> Option<u64> {
    if value.hi == 0 {
        u64::try_from(value.lo).ok()
    } else {
        None
    }
}

/// `value * 10^k`, when it has no more digits than a decimal.
#[inline(always)]
fn scale_up(value: U256, k: u32) -> Result<U256, Reason> {
    if k == 0 || value.is_zero() {
        return Ok(value);
    }
    if k >= MAX_DIGITS || value >= pow10(MAX_DIGITS - k) {
        return Err(format!(
            "Overflow in scale adjustment: multiplying by 10^{k} exceeds 256-bit capacity"
        )
        .into());
    }
    Ok(if value.hi == 0 && pow10(k).hi == 0 {
        mul_wide(value.lo, pow10(k).lo)
    } else {
        value.wrapping_mul(pow10(k))
    })
}

/// A decimal as its column stores it.
pub trait Stored: Nullable {
    /// The low bits of `value`, which has no more digits than the type of the column.
    fn of(value: I256) -> Self;

    /// The value, which is not NULL.
    fn wide(self) -> I256;
}

macro_rules! stored {
    ($($ty:ty),*) => {$(
        impl Stored for $ty {
            #[inline(always)]
            fn of(value: I256) -> Self {
                value.lo as Self
            }

            #[inline(always)]
            fn wide(self) -> I256 {
                I256::of(self as i128)
            }
        }
    )*};
}

stored!(i8, i16, i32, i64);

impl Stored for Decimal128 {
    #[inline(always)]
    fn of(value: I256) -> Self {
        Self(words(value.lo as i128))
    }

    #[inline(always)]
    fn wide(self) -> I256 {
        self.total()
    }
}

impl Stored for Decimal256 {
    #[inline(always)]
    fn of(value: I256) -> Self {
        Self(value.words())
    }

    #[inline(always)]
    fn wide(self) -> I256 {
        I256::of_words(self.0)
    }
}

/// Why a group has no result.
pub enum Failure {
    /// The result fails.
    Group(Reason),
    /// The query fails, whoever reads the result.
    Query(Reason),
}

/// A text that takes memory only where it names a number.
pub type Reason = Cow<'static, str>;

impl From<Reason> for Failure {
    fn from(reason: Reason) -> Self {
        Self::Group(reason)
    }
}

/// How the states of `F` become decimals.
pub trait Results<F: Fold>: Send + Sync + 'static {
    /// The result of a group, `None` for NULL.
    fn result(&self, state: F::State) -> Result<Option<I256>, Failure>;
}

/// The results of a fold as they are.
impl<F: Fold<Out: Stored>> Results<F> for F {
    #[inline(always)]
    fn result(&self, state: F::State) -> Result<Option<I256>, Failure> {
        let result = self.finish(state);
        Ok((!result.is_null()).then(|| result.wide()))
    }
}

/// The sum of a [`SumAndCount`].
pub struct CheckedSum;

impl<D: Decimal> Results<SumAndCount<D>> for CheckedSum {
    #[inline(always)]
    fn result(&self, state: DecimalMean<D::Total>) -> Result<Option<I256>, Failure> {
        match state.count {
            0 => Ok(None),
            _ => checked(state.sum).map(Some),
        }
    }
}

impl<D: Decimal> Results<SumAndCount<D>> for Quotient {
    #[inline(always)]
    fn result(&self, state: DecimalMean<D::Total>) -> Result<Option<I256>, Failure> {
        match state.count {
            0 => Ok(None),
            count => Ok(Some(self.of(checked(state.sum)?, count as u64)?)),
        }
    }
}

/// The sum of a group, which fails when it has more digits than any decimal.
#[inline(always)]
fn checked(sum: impl Total) -> Result<I256, Failure> {
    let Some(sum) = sum.wide() else {
        let reason = "Overflow in addition: result exceeds 256-bit capacity";
        return Err(Failure::Query(reason.into()));
    };
    if sum.magnitude() >= pow10(MAX_DIGITS) {
        return Err(Failure::Group("an overflow occurred".into()));
    }
    Ok(sum)
}

/// An aggregate of decimals: a fold, and the results of its states as values of the type
/// of the call.
pub struct DecimalKernel<F, R> {
    fold: FoldKernel<F>,
    results: R,
    ty: SqlType,
    /// The function, for errors.
    name: &'static str,
    /// Where errors point at in the query.
    position: i32,
}

impl<F: Fold, R: Results<F>> DecimalKernel<F, R> {
    pub fn new(
        fold: F,
        results: R,
        ty: SqlType,
        (name, position): (&'static str, i32),
        tier: Tier,
    ) -> Self {
        let fold = FoldKernel::new(fold, tier);
        Self { fold, results, ty, name, position }
    }
}

impl<F: Fold, R: Results<F>> Aggregate for DecimalKernel<F, R> {
    fn state_size(&self) -> usize {
        self.fold.state_size()
    }

    fn init(&self, states: States) {
        self.fold.init(states);
    }

    fn update(
        &self,
        args: &[Vector],
        sel: Sel,
        states: States,
        heap: &mut Heap,
    ) -> KernelResult<()> {
        self.fold.update(args, sel, states, heap)
    }

    fn update_all(
        &self,
        args: &[Vector],
        sel: Sel,
        state: State,
        heap: &mut Heap,
    ) -> KernelResult<()> {
        self.fold.update_all(args, sel, state, heap)
    }

    fn takes_long_runs(&self) -> bool {
        self.fold.takes_long_runs()
    }

    fn takes_compact(&self) -> bool {
        self.fold.takes_compact()
    }

    fn over_ranges(&self) -> Option<&dyn OverRanges> {
        self.fold.over_ranges()
    }

    fn tally(&self) -> Option<&dyn Tally> {
        Aggregate::tally(&self.fold)
    }

    fn merge(&self, into: States, from: SharedStates, heap: &mut Heap) -> KernelResult<()> {
        self.fold.merge(into, from, heap)
    }
}

impl<F: Fold, R: Results<F>> Finish for DecimalKernel<F, R> {
    fn finish(
        &self,
        states: States,
        out: &mut OwnedVector,
        _heap: &mut Heap,
        errors: &mut CellErrors,
    ) -> KernelResult<()> {
        with_decimal!(self.ty, D => {
            let out = out.dense::<D>(states.len())?;
            for (row, (state, out)) in states.iter().zip(out).enumerate() {
                *out = Nullable::NULL;
                let message = |reason| format!("{} aggregation failed: {reason}", self.name);
                match self.results.result(state.read()) {
                    Ok(None) => {}
                    Ok(Some(value)) => *out = D::of(value),
                    Err(Failure::Group(reason)) => {
                        fail_cell(errors, row, self.position, &message(reason))?;
                    }
                    Err(Failure::Query(reason)) => {
                        return Err(KernelError::query(message(reason)));
                    }
                }
            }
            Ok(())
        }, Err(KernelError::invalid(format!("{} of decimals as {}", self.name, self.ty))))
    }
}
