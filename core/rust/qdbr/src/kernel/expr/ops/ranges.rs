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

//! Comparisons of a column with a value that every row shares: a constant, a bind
//! variable, or a value an execution computes once.
//!
//! The values that pass one are a range of the column's type, or all outside of it.
//! A batch finds the range first, by the rule of the general comparison, and then
//! tests its rows against the ends: with one or two instructions, and in the type
//! the column stores, while the general kernels convert each value to the type of the
//! comparison, and test it for NULL and doubles for their tolerance.

use crate::allocator::AcVec;
use crate::kernel::error::{KernelError, KernelResult};
#[cfg(target_arch = "x86_64")]
use crate::kernel::expr::ops::arith::hide_mask64x8;
use crate::kernel::expr::ops::arith::DOUBLE_TOLERANCE;
use crate::kernel::expr::ops::kernels::{
    map1_by_width, run_map1, run_map1_n, run_wide1_n, splat, Lane, LANES, V,
};
use crate::kernel::expr::program::{flags, Context, RawInstr};
use crate::kernel::expr::registry::{Args, Conversion, Cx, Kernel, KernelFn, Scope};
use crate::kernel::expr::types::{tag, SqlType};
use crate::kernel::expr::vector::{Value, Vector};
#[cfg(target_arch = "x86_64")]
use crate::kernel::simd::Isa;
use std::cmp::Ordering;
use std::simd::cmp::{SimdPartialEq, SimdPartialOrd};
use std::simd::num::SimdFloat;
use std::simd::Mask;

/// What a comparison asks of a value of the column, on whichever side it stands.
#[derive(Copy, Clone, PartialEq, Eq, Debug)]
pub enum Test {
    Equal,
    NotEqual,
    Less,
    AtMost,
    Greater,
    AtLeast,
}

impl Test {
    /// That of `a < b` when `is_less`, and else of `a = b`, or of the complement of
    /// either, where `column` tells which of the two is the column.
    pub fn of(is_less: bool, is_negated: bool, column: usize) -> Self {
        match (is_less, is_negated) {
            (false, false) => Self::Equal,
            (false, true) => Self::NotEqual,
            (true, false) if column == 0 => Self::Less,
            (true, false) => Self::Greater,
            (true, true) if column == 0 => Self::AtLeast,
            (true, true) => Self::AtMost,
        }
    }

    const fn from_u8(code: u8) -> Self {
        match code {
            0 => Self::Equal,
            1 => Self::NotEqual,
            2 => Self::Less,
            3 => Self::AtMost,
            4 => Self::Greater,
            _ => Self::AtLeast,
        }
    }
}

/// The stored column type of a range kernel produced by [`with_shared`].
#[derive(Copy, Clone, PartialEq, Eq, Debug)]
pub enum StoredKind {
    Byte,
    Short,
    Int,
    Long,
    Ipv4,
    Float,
    Double,
}

#[derive(Copy, Clone, PartialEq, Eq, Debug)]
enum ComparedKind {
    Int,
    Long,
    Ipv4,
    Double,
}

/// Metadata identifying a single-column comparison kernel produced by [`with_shared`].
#[derive(Copy, Clone, PartialEq, Eq, Debug)]
pub struct BoundSpec {
    stored: StoredKind,
    compared: ComparedKind,
    /// Which operand (0 or 1) is the column.
    pub column: usize,
    pub test: Test,
}

impl BoundSpec {
    pub fn stored(self) -> StoredKind {
        self.stored
    }
}

/// The value all rows share.
#[derive(Copy, Clone, PartialEq, Debug)]
enum Shared {
    /// NULL, and how every value compares with it: as neither less nor greater, but
    /// for an infinite DOUBLE, which only equals NULL.
    Null(Ordering),
    Integer(i128),
    /// A finite one.
    Double(f64),
}

/// The values of a column that pass a test.
#[derive(Copy, Clone, PartialEq, Debug)]
struct Passing<T> {
    /// The first and the last value of a range, or `None` for an empty one.
    range: Option<(T, T)>,
    /// Whether the values of the range pass, or all others, NULL among them.
    is_inside: bool,
}

impl<T: Stored> Passing<T> {
    /// Those of a column whose type has a NULL when `has_null`.
    fn new(test: Test, shared: Shared, has_null: bool) -> Self {
        let range = match shared {
            Shared::Null(order) => return Self::of_null(test, order, has_null),
            Shared::Integer(value) => integers(test, value, T::ends(has_null)),
            Shared::Double(value) => near(test, value, T::ends(has_null)),
        };
        Self { range, is_inside: test != Test::NotEqual }
    }

    /// Those that pass a test against a NULL that every value compares with as `order`.
    fn of_null(test: Test, order: Ordering, has_null: bool) -> Self {
        let (are_values, are_nulls) = match test {
            Test::Equal => (false, true),
            Test::NotEqual => (true, false),
            Test::Less => (order.is_lt(), false),
            Test::AtMost => (order.is_lt(), true),
            Test::Greater => (order.is_gt(), false),
            Test::AtLeast => (order.is_gt(), true),
        };
        if are_values == are_nulls {
            return Self { range: None, is_inside: !are_values };
        }
        let nulls = T::nulls(has_null);
        Self { is_inside: nulls.is_inside == are_nulls, ..nulls }
    }

    /// Intersects two passing sets, returning `None` when a single contiguous range cannot
    /// represent the result (e.g. a non-finite-only float test against a runtime `NaN`/`+-Inf`
    /// bind variable).
    fn intersect(self, other: Self) -> Option<Self> {
        // Empty intersected with anything is empty.
        if (self.range.is_none() && self.is_inside) || (other.range.is_none() && other.is_inside) {
            return Some(Self { range: None, is_inside: true });
        }
        // Universal set (`range: None, is_inside: false`) is the identity.
        if self.range.is_none() && !self.is_inside {
            return Some(other);
        }
        if other.range.is_none() && !other.is_inside {
            return Some(self);
        }
        // Complement of a non-empty range (`NotEqual`, or non-finite-only floats) does not
        // intersect cleanly into a single range in general.
        if !self.is_inside || !other.is_inside {
            return None;
        }
        let (a0, a1) = self.range?;
        let (b0, b1) = other.range?;
        let from = a0.key().max(b0.key());
        let to = a1.key().min(b1.key());
        let range = (from <= to).then(|| (T::of_key(from), T::of_key(to)));
        Some(Self { range, is_inside: true })
    }
}

/// A type a column stores its values in, which compare as numbers.
trait Stored: Lane {
    /// The first and the last value that is not NULL.
    fn ends(has_null: bool) -> (Self, Self);
    fn nulls(has_null: bool) -> Passing<Self>;

    /// The place of the value in the order of its type.
    fn key(self) -> i64;
    fn of_key(key: i64) -> Self;
    /// The value as a comparison of doubles reads it.
    fn to_double(self) -> f64;
    /// A value at `double` or next to it.
    fn of_double(double: f64) -> Self;

    /// Tests each selected row.
    fn test(cx: &Cx, column: &Vector, passing: Passing<Self>, out: &mut Vector)
        -> KernelResult<()>;
}

/// A type the shared value of a comparison has.
trait Compared: Value {
    fn shared(self) -> Shared;
}

macro_rules! compared {
    ($($ty:ty),*) => {$(
        impl Compared for $ty {
            fn shared(self) -> Shared {
                if self == <$ty>::MIN {
                    Shared::Null(Ordering::Equal)
                } else {
                    Shared::Integer(self as i128)
                }
            }
        }
    )*};
}

// the address 0 is NULL, and the others compare unsigned
compared!(i32, i64, u32);

impl Compared for f64 {
    fn shared(self) -> Shared {
        if self.is_finite() {
            Shared::Double(self)
        } else {
            // NaN is neither
            Shared::Null(0f64.partial_cmp(&self).unwrap_or(Ordering::Equal))
        }
    }
}

/// [`select`] of the values that pass a test, written as a formula of a vector:
/// `byte` (32 / 64 lanes), `short` (16 / 32 lanes), `narrow` (8 / 16 lanes), or `whole` (8 lanes).
macro_rules! select {
    (byte $ty:ty, $cx:ident, $column:ident, $out:ident, $is_inside:ident, |$x:ident| $test:expr) => {
        match ($cx.tier.wide(), $is_inside) {
            (Some(tier), true) => run_wide1_n::<$ty, u8, _, _, 64>(
                tier,
                $cx,
                $column,
                $out,
                #[inline(always)]
                move |$x| $test,
            ),
            (Some(tier), false) => run_wide1_n::<$ty, u8, _, _, 64>(
                tier,
                $cx,
                $column,
                $out,
                #[inline(always)]
                move |$x| !($test),
            ),
            (None, true) => run_map1_n::<$ty, u8, _, _, true, 32>(
                $cx,
                $column,
                $out,
                #[inline(always)]
                move |$x| $test,
            ),
            (None, false) => run_map1_n::<$ty, u8, _, _, true, 32>(
                $cx,
                $column,
                $out,
                #[inline(always)]
                move |$x| !($test),
            ),
        }
    };
    (short $ty:ty, $cx:ident, $column:ident, $out:ident, $is_inside:ident, |$x:ident| $test:expr) => {
        match ($cx.tier.wide(), $is_inside) {
            (Some(tier), true) => run_wide1_n::<$ty, u8, _, _, 32>(
                tier,
                $cx,
                $column,
                $out,
                #[inline(always)]
                move |$x| $test,
            ),
            (Some(tier), false) => run_wide1_n::<$ty, u8, _, _, 32>(
                tier,
                $cx,
                $column,
                $out,
                #[inline(always)]
                move |$x| !($test),
            ),
            (None, true) => run_map1_n::<$ty, u8, _, _, true, 16>(
                $cx,
                $column,
                $out,
                #[inline(always)]
                move |$x| $test,
            ),
            (None, false) => run_map1_n::<$ty, u8, _, _, true, 16>(
                $cx,
                $column,
                $out,
                #[inline(always)]
                move |$x| !($test),
            ),
        }
    };
    (narrow $ty:ty, $cx:ident, $column:ident, $out:ident, $is_inside:ident, |$x:ident| $test:expr) => {
        if $is_inside {
            map1_by_width!($ty => u8, $cx, $column, $out, |$x| $test)
        } else {
            map1_by_width!($ty => u8, $cx, $column, $out, |$x| !($test))
        }
    };
    (whole $ty:ty, $cx:ident, $column:ident, $out:ident, $is_inside:ident, |$x:ident| $test:expr) => {
        select::<$ty>(
            $cx,
            $column,
            $out,
            $is_inside,
            #[inline(always)]
            move |$x| $test,
        )
    };
}

macro_rules! stored_integer {
    ($($width:ident $ty:ty as $signed:ident),*) => {$(
        impl Stored for $ty {
            fn ends(has_null: bool) -> (Self, Self) {
                (<$ty>::MIN + has_null as $ty, <$ty>::MAX)
            }

            fn nulls(has_null: bool) -> Passing<Self> {
                let range = has_null.then_some((<$ty>::MIN, <$ty>::MIN));
                Passing { range, is_inside: true }
            }

            fn key(self) -> i64 {
                self as i64
            }

            fn of_key(key: i64) -> Self {
                key as $ty
            }

            fn to_double(self) -> f64 {
                self as f64
            }

            fn of_double(double: f64) -> Self {
                double as $ty
            }

            fn test(
                cx: &Cx,
                column: &Vector,
                Passing { range, is_inside }: Passing<Self>,
                out: &mut Vector,
            ) -> KernelResult<()> {
                let Some((first, last)) = range else {
                    return out.set_scalar(!is_inside as u8);
                };
                // no tier orders unsigned lanes in one instruction
                let (first, last) = (first as $signed, last as $signed);
                if first == last {
                    return select!($width $signed, cx, column, out, is_inside, |x| x.simd_eq(splat(first)));
                }
                if last == $signed::MAX && first > $signed::MIN {
                    let below = first - 1;
                    return select!($width $signed, cx, column, out, is_inside, |x| x.simd_gt(splat(below)));
                }
                // the range moves to the smallest value on, those outside wrap past its end
                let start = first.wrapping_sub($signed::MIN);
                match last.wrapping_sub(start).checked_add(1) {
                    Some(end) => select!($width $signed, cx, column, out, is_inside, |x| {
                        (x - splat(start)).simd_lt(splat(end))
                    }),
                    // every value of the type
                    None => out.set_scalar(is_inside as u8),
                }
            }
        }
    )*};
}

// NULL is the smallest value, of an address too
stored_integer!(byte i8 as i8, short i16 as i16, narrow i32 as i32, whole i64 as i64, narrow u32 as i32);

macro_rules! stored_float {
    ($($width:ident $ty:ident as $bits:ident),*) => {$(
        impl Stored for $ty {
            fn ends(_: bool) -> (Self, Self) {
                ($ty::NEG_INFINITY, $ty::INFINITY)
            }

            // a value that is not finite is NULL
            fn nulls(_: bool) -> Passing<Self> {
                Passing { range: Some(($ty::MIN, $ty::MAX)), is_inside: false }
            }

            fn key(self) -> i64 {
                // the bits order the magnitudes
                let bits = self.to_bits() as $bits;
                (if bits < 0 { bits ^ $bits::MAX } else { bits }) as i64
            }

            fn of_key(key: i64) -> Self {
                let bits = key as $bits;
                Self::from_bits((if bits < 0 { bits ^ $bits::MAX } else { bits }) as _)
            }

            fn to_double(self) -> f64 {
                self as f64
            }

            fn of_double(double: f64) -> Self {
                double as $ty
            }

            fn test(
                cx: &Cx,
                column: &Vector,
                Passing { range, is_inside }: Passing<Self>,
                out: &mut Vector,
            ) -> KernelResult<()> {
                let Some((first, last)) = range else {
                    return out.set_scalar(!is_inside as u8);
                };
                // no comparison holds for a NaN
                if first == last {
                    select!($width $ty, cx, column, out, is_inside, |x| x.simd_eq(splat(first)))
                } else if first == Self::NEG_INFINITY {
                    select!($width $ty, cx, column, out, is_inside, |x| x.simd_le(splat(last)))
                } else if last == Self::INFINITY {
                    select!($width $ty, cx, column, out, is_inside, |x| x.simd_ge(splat(first)))
                } else if (first, last) == (Self::MIN, Self::MAX) {
                    select!($width $ty, cx, column, out, is_inside, |x| x.abs().simd_le(splat(last)))
                } else {
                    float_between!($width $ty, cx, column, first, last, is_inside, out)
                }
            }
        }
    )*};
}

macro_rules! float_between {
    (narrow f32, $cx:ident, $column:ident, $first:ident, $last:ident, $is_inside:ident, $out:ident) => {
        select!(narrow f32, $cx, $column, $out, $is_inside, |x| {
            x.simd_ge(splat($first)) & x.simd_le(splat($last))
        })
    };
    (whole f64, $cx:ident, $column:ident, $first:ident, $last:ident, $is_inside:ident, $out:ident) => {
        test_f64_range($cx, $column, $first, $last, $is_inside, $out)
    };
}

fn test_f64_range(
    cx: &Cx,
    column: &Vector,
    first: f64,
    last: f64,
    is_inside: bool,
    out: &mut Vector,
) -> KernelResult<()> {
    #[cfg(target_arch = "x86_64")]
    if cx.tier.isa() == Isa::Avx2 {
        return if is_inside {
            run_map1::<f64, u8, _, _, true>(
                cx,
                column,
                out,
                #[inline(always)]
                move |x: V<f64>| {
                    // SAFETY: `cx.tier.isa() == Isa::Avx2` proves AVX2 support; every lane of
                    // `hide_mask64x8` is all-0 or all-1 so bitwise `&` produces a valid mask.
                    unsafe {
                        let a = hide_mask64x8(x.simd_ge(splat(first)));
                        let b = hide_mask64x8(x.simd_le(splat(last)));
                        Mask::from_simd_unchecked(a & b)
                    }
                },
            )
        } else {
            run_map1::<f64, u8, _, _, true>(
                cx,
                column,
                out,
                #[inline(always)]
                move |x: V<f64>| {
                    // SAFETY: `cx.tier.isa() == Isa::Avx2` proves AVX2 support; every lane of
                    // `hide_mask64x8` is all-0 or all-1 so bitwise `!` and `&` produce a valid mask.
                    unsafe {
                        let a = hide_mask64x8(x.simd_ge(splat(first)));
                        let b = hide_mask64x8(x.simd_le(splat(last)));
                        Mask::from_simd_unchecked(!(a & b))
                    }
                },
            )
        };
    }
    select::<f64>(
        cx,
        column,
        out,
        is_inside,
        #[inline(always)]
        move |x| x.simd_ge(splat(first)) & x.simd_le(splat(last)),
    )
}

stored_float!(narrow f32 as i32, whole f64 as i64);

/// The BOOLEAN of each selected row: whether its value is one of the range that
/// `is_within` tests for, or whether it is not.
fn select<T: Lane>(
    cx: &Cx,
    column: &Vector,
    out: &mut Vector,
    is_inside: bool,
    is_within: impl Fn(V<T>) -> Mask<T::Mask, LANES> + Copy,
) -> KernelResult<()> {
    if is_inside {
        run_map1::<T, u8, _, _, true>(cx, column, out, is_within)
    } else {
        run_map1::<T, u8, _, _, true>(
            cx,
            column,
            out,
            #[inline(always)]
            move |x| !is_within(x),
        )
    }
}

/// The range of the values from the first to the last of `ends` that pass a test
/// against the integer `value`.
fn integers<T: Stored>(test: Test, value: i128, ends: (T, T)) -> Option<(T, T)> {
    let range = match test {
        Test::Equal | Test::NotEqual => (value, value),
        Test::Less => (i128::MIN, value - 1),
        Test::AtMost => (i128::MIN, value),
        Test::Greater => (value + 1, i128::MAX),
        Test::AtLeast => (value, i128::MAX),
    };
    within(range, ends)
}

/// The integers from `from` to `to` that are none past the `ends`.
fn within<T: Stored>((from, to): (i128, i128), (first, last): (T, T)) -> Option<(T, T)> {
    let (from, to) = (from.max(first.key() as i128), to.min(last.key() as i128));
    (from <= to).then(|| (T::of_key(from as i64), T::of_key(to as i64)))
}

/// The range of the values from the first to the last of `ends` that pass a test
/// against the finite `value`, which equals those within the tolerance of a comparison
/// of doubles.
///
/// The difference of a value of the column and `value` never falls from one value of
/// the column to the next, rounded as it is, so a search finds the last value whose
/// difference passes. It starts where an exact difference has it, which is at most a
/// value or two away, unless `value` is about as small as the tolerance.
fn near<T: Stored>(test: Test, value: f64, ends: (T, T)) -> Option<(T, T)> {
    let ends = (ends.0.key(), ends.1.key());
    let difference = |key: i64| T::of_key(key).to_double() - value;
    let is_at_least = |key: i64| difference(key) >= -DOUBLE_TOLERANCE;
    let is_at_most = |key: i64| difference(key) <= DOUBLE_TOLERANCE;
    let low = T::of_double(value - DOUBLE_TOLERANCE).key();
    let high = T::of_double(value + DOUBLE_TOLERANCE).key();
    let from = match test {
        Test::Less | Test::AtMost => ends.0,
        Test::Greater => first_where(ends, high, |key| !is_at_most(key))?,
        _ => first_where(ends, low, is_at_least)?,
    };
    let to = match test {
        Test::Greater | Test::AtLeast => ends.1,
        Test::Less => last_where(ends, low, |key| !is_at_least(key))?,
        _ => last_where(ends, high, is_at_most)?,
    };
    (from <= to).then(|| (T::of_key(from), T::of_key(to)))
}

/// The last of the keys from `first` to `last` for which `holds`, which is so for none
/// after one for which it is not. The search goes from `guess` in steps that double,
/// and then halves the last one.
fn last_where((first, last): (i64, i64), guess: i64, holds: impl Fn(i64) -> bool) -> Option<i64> {
    let guess = guess.clamp(first, last);
    let mut step = 1u64;
    let (mut held, mut failed) = (guess, guess);
    if holds(guess) {
        loop {
            if held == last {
                return Some(last);
            }
            failed = held.saturating_add_unsigned(step).min(last);
            if !holds(failed) {
                break;
            }
            held = failed;
            step = step.saturating_mul(2);
        }
    } else {
        loop {
            if failed == first {
                return None;
            }
            held = failed.saturating_sub_unsigned(step).max(first);
            if holds(held) {
                break;
            }
            failed = held;
            step = step.saturating_mul(2);
        }
    }
    while held.abs_diff(failed) > 1 {
        let middle = held.wrapping_add_unsigned(held.abs_diff(failed) / 2);
        if holds(middle) {
            held = middle;
        } else {
            failed = middle;
        }
    }
    Some(held)
}

/// The first of the keys from `first` to `last` for which `holds`, which is so for
/// every one after it.
fn first_where((first, last): (i64, i64), guess: i64, holds: impl Fn(i64) -> bool) -> Option<i64> {
    // `!` reverses the order
    last_where((!last, !first), !guess, |key| holds(!key)).map(|key| !key)
}

/// Reads the shared bound value of `bound`: from index 0 when held as a scalar,
/// or from the first selected non-failed row when evaluated as a dense vector
/// (for example, a fallible expression with `Scope < Row` that was not held).
/// Returns `Ok(None)` when no active selected row exists.
#[inline(always)]
fn shared_value<C: Compared>(cx: &Cx, bound: &Vector) -> KernelResult<Option<Shared>> {
    if bound.is_scalar() {
        return Ok(Some(bound.first::<C>()?.shared()));
    }
    let row = if !cx.failures.has_root_failures() {
        if cx.sel.is_empty() {
            return Ok(None);
        }
        cx.sel.row(0)
    } else {
        let mut found = None;
        for i in 0..cx.sel.len() {
            let r = cx.sel.row(i);
            if !cx.failures.is_failed(r) {
                found = Some(r);
                break;
            }
        }
        match found {
            Some(r) => r,
            None => return Ok(None),
        }
    };
    let value =
        bound.values::<C>()?.get(row).copied().ok_or_else(|| {
            KernelError::invalid("shared bound vector is shorter than selected row")
        })?;
    Ok(Some(value.shared()))
}

/// Compares argument `column`, whose values are of the type `T`, with the other one, a
/// value of the type `C` that all rows share.
fn run<T: Stored, C: Compared>(
    cx: &Cx,
    args: &Args,
    out: &mut Vector,
    column: usize,
    test: Test,
) -> KernelResult<()> {
    let Some(shared) = shared_value::<C>(cx, args.get(1 - column)?)? else {
        return out.set_scalar(0u8);
    };
    // the types of 1 and 2 bytes that compare as a wider one have no NULL
    let has_null = size_of::<T>() > 2;
    T::test(
        cx,
        args.get(column)?,
        Passing::new(test, shared, has_null),
        out,
    )
}

/// [`run`] of doubles. Their distance tells which are equal in one comparison, where a
/// range takes two.
fn run_doubles(
    cx: &Cx,
    args: &Args,
    out: &mut Vector,
    column: usize,
    test: Test,
) -> KernelResult<()> {
    let Some(shared) = shared_value::<f64>(cx, args.get(1 - column)?)? else {
        return out.set_scalar(0u8);
    };
    match (test, shared) {
        (Test::Equal | Test::NotEqual, Shared::Double(value)) => {
            let (value, tolerance) = (splat(value), splat(DOUBLE_TOLERANCE));
            select(
                cx,
                args.get(column)?,
                out,
                test == Test::Equal,
                #[inline(always)]
                move |x: V<f64>| (x - value).abs().simd_le(tolerance),
            )
        }
        (_, shared) => f64::test(cx, args.get(column)?, Passing::new(test, shared, true), out),
    }
}

fn run_bound<T: Stored, C: Compared, const COL: usize, const TEST: u8>(
    cx: &mut Cx,
    args: &Args,
    out: &mut Vector,
) -> KernelResult<()> {
    run::<T, C>(cx, args, out, COL, Test::from_u8(TEST))
}

fn run_doubles_bound<const COL: usize, const TEST: u8>(
    cx: &mut Cx,
    args: &Args,
    out: &mut Vector,
) -> KernelResult<()> {
    run_doubles(cx, args, out, COL, Test::from_u8(TEST))
}

macro_rules! bound_entries {
    ($fn_path:ident $(<$($ty:ty),*>)?, $stored:ident, $compared:ident) => {
        [
            bound_entries!(@one $fn_path $(<$($ty),*>)?, $stored, $compared, 0, 0, Equal),
            bound_entries!(@one $fn_path $(<$($ty),*>)?, $stored, $compared, 0, 1, NotEqual),
            bound_entries!(@one $fn_path $(<$($ty),*>)?, $stored, $compared, 0, 2, Less),
            bound_entries!(@one $fn_path $(<$($ty),*>)?, $stored, $compared, 0, 3, AtMost),
            bound_entries!(@one $fn_path $(<$($ty),*>)?, $stored, $compared, 0, 4, Greater),
            bound_entries!(@one $fn_path $(<$($ty),*>)?, $stored, $compared, 0, 5, AtLeast),
            bound_entries!(@one $fn_path $(<$($ty),*>)?, $stored, $compared, 1, 0, Equal),
            bound_entries!(@one $fn_path $(<$($ty),*>)?, $stored, $compared, 1, 1, NotEqual),
            bound_entries!(@one $fn_path $(<$($ty),*>)?, $stored, $compared, 1, 2, Less),
            bound_entries!(@one $fn_path $(<$($ty),*>)?, $stored, $compared, 1, 3, AtMost),
            bound_entries!(@one $fn_path $(<$($ty),*>)?, $stored, $compared, 1, 4, Greater),
            bound_entries!(@one $fn_path $(<$($ty),*>)?, $stored, $compared, 1, 5, AtLeast),
        ]
    };
    (@one $fn_path:ident $(<$($ty:ty),*>)?, $stored:ident, $compared:ident, $col:literal, $t:literal, $test:ident) => {
        (
            $fn_path::<$($($ty,)*)? $col, $t> as KernelFn,
            BoundSpec {
                stored: StoredKind::$stored,
                compared: ComparedKind::$compared,
                column: $col,
                test: Test::$test,
            },
        )
    };
}

/// All `(KernelFn, BoundSpec)` entries emitted by [`with_shared`]. Both [`with_shared`] and
/// [`bound_spec`] read from this single static table so function-pointer lookup is exact across
/// codegen units.
static KERNELS: [[(KernelFn, BoundSpec); 12]; 14] = [
    bound_entries!(run_bound<i8, i32>, Byte, Int),
    bound_entries!(run_bound<i16, i32>, Short, Int),
    bound_entries!(run_bound<i32, i32>, Int, Int),
    bound_entries!(run_bound<i8, i64>, Byte, Long),
    bound_entries!(run_bound<i16, i64>, Short, Long),
    bound_entries!(run_bound<i32, i64>, Int, Long),
    bound_entries!(run_bound<i64, i64>, Long, Long),
    bound_entries!(run_bound<u32, u32>, Ipv4, Ipv4),
    bound_entries!(run_bound<i8, f64>, Byte, Double),
    bound_entries!(run_bound<i16, f64>, Short, Double),
    bound_entries!(run_bound<i32, f64>, Int, Double),
    bound_entries!(run_bound<i64, f64>, Long, Double),
    bound_entries!(run_bound<f32, f64>, Float, Double),
    bound_entries!(run_doubles_bound, Double, Double),
];

/// A resolved single-column integer comparison test ready for direct SIMD bitmask or in-place
/// sparse evaluation in [`crate::kernel::expr::filter`].
#[derive(Copy, Clone, Debug)]
pub(crate) enum DirectIntTest<T> {
    Always(bool),
    Eq(T),
    Ne(T),
    /// Matches signed `x > below` when `is_inside`, or `x <= below` otherwise.
    Gt {
        below: T,
        is_inside: bool,
    },
    /// Matches signed `x.wrapping_sub(start) < end` when `is_inside`, or its complement otherwise.
    Range {
        start: T,
        end: T,
        is_inside: bool,
    },
}

/// Width-erased resolved direct integer comparison test.
#[derive(Copy, Clone, Debug)]
pub(crate) enum DirectTest {
    I8(DirectIntTest<i8>),
    I16(DirectIntTest<i16>),
    I32(DirectIntTest<i32>),
    I64(DirectIntTest<i64>),
}

macro_rules! resolve_direct_int {
    ($ty:ty as $signed:ident, $passing:expr) => {{
        let Passing { range, is_inside } = $passing;
        let Some((first, last)) = range else {
            return DirectIntTest::Always(!is_inside);
        };
        let (first, last) = (first as $signed, last as $signed);
        if first == last {
            if is_inside {
                DirectIntTest::Eq(first)
            } else {
                DirectIntTest::Ne(first)
            }
        } else if last == <$signed>::MAX && first > <$signed>::MIN {
            DirectIntTest::Gt { below: first - 1, is_inside }
        } else {
            let start = first.wrapping_sub(<$signed>::MIN);
            match last.wrapping_sub(start).checked_add(1) {
                Some(end) => DirectIntTest::Range { start, end, is_inside },
                None => DirectIntTest::Always(is_inside),
            }
        }
    }};
}

fn direct_int_i8(passing: Passing<i8>) -> DirectIntTest<i8> {
    resolve_direct_int!(i8 as i8, passing)
}
fn direct_int_i16(passing: Passing<i16>) -> DirectIntTest<i16> {
    resolve_direct_int!(i16 as i16, passing)
}
fn direct_int_i32(passing: Passing<i32>) -> DirectIntTest<i32> {
    resolve_direct_int!(i32 as i32, passing)
}
fn direct_int_u32(passing: Passing<u32>) -> DirectIntTest<i32> {
    resolve_direct_int!(u32 as i32, passing)
}
fn direct_int_i64(passing: Passing<i64>) -> DirectIntTest<i64> {
    resolve_direct_int!(i64 as i64, passing)
}

/// Resolves a single integer [`BoundSpec`] and its held shared scalar vector into a [`DirectTest`],
/// returning `Ok(None)` for floating-point bounds.
pub(crate) fn direct_test(
    spec: BoundSpec,
    shared_vec: &Vector,
) -> KernelResult<Option<DirectTest>> {
    if !shared_vec.is_scalar() {
        return Ok(None);
    }
    let shared = shared_of(spec.compared, shared_vec)?;
    Ok(match spec.stored {
        StoredKind::Byte => Some(DirectTest::I8(direct_int_i8(Passing::<i8>::new(
            spec.test, shared, false,
        )))),
        StoredKind::Short => Some(DirectTest::I16(direct_int_i16(Passing::<i16>::new(
            spec.test, shared, false,
        )))),
        StoredKind::Int => Some(DirectTest::I32(direct_int_i32(Passing::<i32>::new(
            spec.test, shared, true,
        )))),
        StoredKind::Ipv4 => Some(DirectTest::I32(direct_int_u32(Passing::<u32>::new(
            spec.test, shared, true,
        )))),
        StoredKind::Long => Some(DirectTest::I64(direct_int_i64(Passing::<i64>::new(
            spec.test, shared, true,
        )))),
        StoredKind::Float | StoredKind::Double => None,
    })
}

/// Resolves a merged integer bound group into a single [`DirectTest`], returning `Ok(None)` for
/// floats or when any runtime bound cannot intersect into a single range.
pub(crate) fn direct_test_merged(
    stored: StoredKind,
    bounds: &[(BoundSpec, &Vector)],
) -> KernelResult<Option<DirectTest>> {
    fn fold<T: Stored>(
        bounds: &[(BoundSpec, &Vector)],
        has_null: bool,
    ) -> KernelResult<Option<Passing<T>>> {
        let mut combined = Passing::<T> { range: None, is_inside: false };
        for &(spec, shared_vec) in bounds {
            if !shared_vec.is_scalar() {
                return Ok(None);
            }
            let shared = shared_of(spec.compared, shared_vec)?;
            let next = Passing::<T>::new(spec.test, shared, has_null);
            let Some(merged) = combined.intersect(next) else {
                return Ok(None);
            };
            combined = merged;
        }
        Ok(Some(combined))
    }

    Ok(match stored {
        StoredKind::Byte => fold::<i8>(bounds, false)?.map(|p| DirectTest::I8(direct_int_i8(p))),
        StoredKind::Short => {
            fold::<i16>(bounds, false)?.map(|p| DirectTest::I16(direct_int_i16(p)))
        }
        StoredKind::Int => fold::<i32>(bounds, true)?.map(|p| DirectTest::I32(direct_int_i32(p))),
        StoredKind::Ipv4 => fold::<u32>(bounds, true)?.map(|p| DirectTest::I32(direct_int_u32(p))),
        StoredKind::Long => fold::<i64>(bounds, true)?.map(|p| DirectTest::I64(direct_int_i64(p))),
        StoredKind::Float | StoredKind::Double => None,
    })
}

/// Returns the [`BoundSpec`] of `run` when it is a range kernel from [`with_shared`].
pub fn bound_spec(run: KernelFn) -> Option<BoundSpec> {
    for group in &KERNELS {
        for &(entry_fn, spec) in group {
            if std::ptr::fn_addr_eq(entry_fn, run) {
                return Some(spec);
            }
        }
    }
    None
}

fn shared_of(compared: ComparedKind, vector: &Vector) -> KernelResult<Shared> {
    Ok(match compared {
        ComparedKind::Int => vector.first::<i32>()?.shared(),
        ComparedKind::Long => vector.first::<i64>()?.shared(),
        ComparedKind::Ipv4 => vector.first::<u32>()?.shared(),
        ComparedKind::Double => vector.first::<f64>()?.shared(),
    })
}

fn shared_of_cx(cx: &Cx, compared: ComparedKind, vector: &Vector) -> KernelResult<Option<Shared>> {
    match compared {
        ComparedKind::Int => shared_value::<i32>(cx, vector),
        ComparedKind::Long => shared_value::<i64>(cx, vector),
        ComparedKind::Ipv4 => shared_value::<u32>(cx, vector),
        ComparedKind::Double => shared_value::<f64>(cx, vector),
    }
}

/// Tests `column` against the intersection of `bounds`, all of which share `stored`.
/// Writes the BOOLEAN result to `out` and returns `Ok(true)`, or returns `Ok(false)` (leaving
/// `out` unwritten) when a runtime bound cannot fold into a single range (such as `DOUBLE >= NaN`).
pub fn test_merged(
    cx: &Cx,
    column: &Vector,
    stored: StoredKind,
    bounds: &[(BoundSpec, &Vector)],
    out: &mut Vector,
) -> KernelResult<bool> {
    fn run_merged<T: Stored>(
        cx: &Cx,
        column: &Vector,
        bounds: &[(BoundSpec, &Vector)],
        out: &mut Vector,
    ) -> KernelResult<bool> {
        let has_null = size_of::<T>() > 2;
        let mut combined = Passing::<T> { range: None, is_inside: false };
        for &(spec, shared_vec) in bounds {
            let Some(shared) = shared_of_cx(cx, spec.compared, shared_vec)? else {
                out.set_scalar(0u8)?;
                return Ok(true);
            };
            let next = Passing::<T>::new(spec.test, shared, has_null);
            let Some(merged) = combined.intersect(next) else {
                return Ok(false);
            };
            combined = merged;
        }
        T::test(cx, column, combined, out)?;
        Ok(true)
    }

    match stored {
        StoredKind::Byte => run_merged::<i8>(cx, column, bounds, out),
        StoredKind::Short => run_merged::<i16>(cx, column, bounds, out),
        StoredKind::Int => run_merged::<i32>(cx, column, bounds, out),
        StoredKind::Long => run_merged::<i64>(cx, column, bounds, out),
        StoredKind::Ipv4 => run_merged::<u32>(cx, column, bounds, out),
        StoredKind::Float => run_merged::<f32>(cx, column, bounds, out),
        StoredKind::Double => run_merged::<f64>(cx, column, bounds, out),
    }
}

/// `general`, a kernel that compares the two arguments of `raw` as values of `ty`,
/// `a < b` when `is_less` and else `a = b`, or the complement of either. Where all rows
/// share one argument, a kernel that tests the other one for a range takes its place,
/// and drops its conversion to `ty` from `conversions`.
pub fn with_shared(
    general: Kernel,
    raw: &RawInstr,
    cx: &Context,
    ty: SqlType,
    is_less: bool,
    conversions: &mut AcVec<Option<Conversion>>,
) -> KernelResult<Kernel> {
    let column = match (cx.arg(raw, 0)?.scope, cx.arg(raw, 1)?.scope) {
        (Scope::Row, Scope::Row) => return Ok(general),
        (Scope::Row, _) => 0,
        (_, Scope::Row) => 1,
        _ => return Ok(general),
    };
    let stored = match conversions.get(column) {
        Some(Some(conversion)) if conversion.target == ty => cx.arg_type(raw, column)?,
        Some(Some(_)) => return Ok(general),
        _ => ty,
    };
    let test = Test::of(is_less, raw.flags & flags::NEGATED != 0, column);
    let pair = match (ty.tag(), stored.tag()) {
        // one comparison as it is
        (tag::INT, tag::INT) | (tag::LONG, tag::LONG) | (tag::IPV4, tag::IPV4) if !is_less => {
            return Ok(general)
        }
        (tag::INT, tag::BYTE) => 0,
        (tag::INT, tag::SHORT) => 1,
        (tag::INT, tag::INT) => 2,
        (tag::LONG, tag::BYTE) => 3,
        (tag::LONG, tag::SHORT) => 4,
        (tag::LONG, tag::INT) => 5,
        (tag::LONG, tag::LONG) => 6,
        (tag::IPV4, tag::IPV4) => 7,
        (tag::DOUBLE, tag::BYTE) => 8,
        (tag::DOUBLE, tag::SHORT) => 9,
        (tag::DOUBLE, tag::INT) => 10,
        (tag::DOUBLE, tag::LONG) => 11,
        (tag::DOUBLE, tag::FLOAT) => 12,
        (tag::DOUBLE, tag::DOUBLE) => 13,
        _ => return Ok(general),
    };
    let run = KERNELS[pair][column * 6 + test as usize].0;
    if let Some(conversion) = conversions.get_mut(column) {
        *conversion = None;
    }
    Ok(Kernel {
        run,
        role: crate::kernel::expr::registry::Role::Any,
        ..general
    })
}

/// How a column of integers, or of decimals, stores its values.
#[derive(Copy, Clone)]
pub enum Integers {
    Byte { has_null: bool },
    Short { has_null: bool },
    Int,
    Long,
}

/// Evaluates `$body` with `$t` the type that stores `$integers`, and `$has_null`
/// whether it has a NULL.
macro_rules! stored_as {
    ($integers:expr, ($t:ident, $has_null:ident) => $body:expr) => {{
        macro_rules! with {
            ($ty:ty, $null:expr) => {{
                type $t = $ty;
                let $has_null = $null;
                $body
            }};
        }
        match $integers {
            Integers::Byte { has_null } => with!(i8, has_null),
            Integers::Short { has_null } => with!(i16, has_null),
            Integers::Int => with!(i32, true),
            Integers::Long => with!(i64, true),
        }
    }};
}

/// Whether each selected value of `column`, stored as `integers`, passes `test`
/// against `value`, or against NULL.
pub fn compare(
    cx: &Cx,
    column: &Vector,
    integers: Integers,
    test: Test,
    value: Option<i128>,
    out: &mut Vector,
) -> KernelResult<()> {
    let shared = value.map_or(Shared::Null(Ordering::Equal), Shared::Integer);
    stored_as!(integers, (T, has_null) => {
        T::test(cx, column, Passing::new(test, shared, has_null), out)
    })
}

/// Whether each selected value of `column`, stored as `integers`, is one from `first`
/// to `last`.
pub fn is_between(
    cx: &Cx,
    column: &Vector,
    integers: Integers,
    [first, last]: [i128; 2],
    out: &mut Vector,
) -> KernelResult<()> {
    stored_as!(integers, (T, has_null) => {
        let range = within((first, last), T::ends(has_null));
        T::test(cx, column, Passing { range, is_inside: true }, out)
    })
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::kernel::expr::ops::arith::{
        double_equals, less_than_double, less_than_int, less_than_long,
    };
    use crate::kernel::expr::ops::compare::less_than_ipv4;
    use crate::kernel::expr::types::nulls;
    use crate::kernel::test_seed;
    use rand::rngs::StdRng;
    use rand::{RngExt, SeedableRng};
    use std::fmt::Debug;

    trait Tested: Stored + PartialOrd + Debug {}

    impl<T: Stored + PartialOrd + Debug> Tested for T {}

    const TESTS: [Test; 6] = [
        Test::Equal,
        Test::NotEqual,
        Test::Less,
        Test::AtMost,
        Test::Greater,
        Test::AtLeast,
    ];

    /// The test of `x` against `value` by the rule of the general comparison, whose
    /// `less_than(a, b, true)` is `a >= b`.
    fn holds<C: Copy>(
        test: Test,
        x: C,
        value: C,
        equals: impl Fn(C, C) -> bool,
        less_than: impl Fn(C, C, bool) -> bool,
    ) -> bool {
        match test {
            Test::Equal => equals(x, value),
            Test::NotEqual => !equals(x, value),
            Test::Less => less_than(x, value, false),
            Test::AtMost => less_than(value, x, true),
            Test::Greater => less_than(value, x, false),
            Test::AtLeast => less_than(x, value, true),
        }
    }

    fn passes<T: Tested>(passing: Passing<T>, x: T) -> bool {
        let is_within = |(first, last)| first <= x && x <= last;
        passing.range.is_some_and(is_within) == passing.is_inside
    }

    /// `x`, and the values of its type up to `count` places from it.
    fn neighbours<T: Stored>(x: T, count: i64, has_null: bool) -> impl Iterator<Item = T> {
        let (first, last) = T::ends(has_null);
        (-count..=count)
            .map(move |by| x.key().saturating_add(by))
            .filter(move |key| (first.key()..=last.key()).contains(key))
            .map(T::of_key)
    }

    /// Doubles with every kind of tolerance around them: one that is many values wide,
    /// one that is no wider than a value, and one that rounds away.
    fn doubles() -> Vec<f64> {
        let mut doubles = vec![
            f64::NAN,
            f64::INFINITY,
            0.0,
            5e-324,
            1e-310,
            f64::MIN_POSITIVE,
            DOUBLE_TOLERANCE,
            DOUBLE_TOLERANCE.next_up(),
            DOUBLE_TOLERANCE.next_down(),
            DOUBLE_TOLERANCE * 2.0,
            0.05,
            0.07,
            0.1,
            1.0,
            1.0 + DOUBLE_TOLERANCE,
            1.5,
            127.0,
            128.0,
            32_767.5,
            32_768.0,
            1e5,
            // the values of FLOAT, INT, DOUBLE and LONG are this far apart, or end here
            16_777_216.0,
            16_777_217.0,
            i32::MAX as f64,
            i32::MAX as f64 + 1.0,
            9_007_199_254_740_992.0,
            9_007_199_254_740_994.0,
            i64::MAX as f64,
            (i64::MAX as f64).next_down(),
            f32::MIN_POSITIVE as f64,
            f32::from_bits(1) as f64,
            f32::MAX as f64,
            (f32::MAX as f64).next_up(),
            f32::MAX as f64 * 2.0,
            f64::MAX.next_down(),
            f64::MAX,
        ];
        let mut rng = StdRng::seed_from_u64(test_seed());
        for _ in 0..400 {
            let magnitude = rng.random_range(-14.0..20.0f64);
            doubles.push(10f64.powf(magnitude));
            // a decimal, as a query writes it
            doubles.push(rng.random_range(0..1_000_000) as f64 / 10_000.0);
            doubles.push(f64::from_bits(rng.random()));
        }
        doubles.iter().flat_map(|&x| [x, -x]).collect()
    }

    /// Compares every value of `T` around the ends of a range, and around those of the
    /// type, with the shared doubles by the rule that converts it with `to_double`.
    fn check_doubles<T: Tested>(nulls: &[T], to_double: impl Fn(T) -> f64) {
        let has_null = !nulls.is_empty();
        let (first, last) = T::ends(has_null);
        for value in doubles() {
            let mut xs = nulls.to_vec();
            for near in [
                first,
                last,
                T::of_key(0),
                T::of_double(value),
                T::of_double(value - DOUBLE_TOLERANCE),
                T::of_double(value + DOUBLE_TOLERANCE),
                T::of_double(value - 2.0 * DOUBLE_TOLERANCE),
                T::of_double(value + 2.0 * DOUBLE_TOLERANCE),
            ] {
                xs.extend(neighbours(near, 6, has_null));
            }
            for test in TESTS {
                let passing = Passing::<T>::new(test, value.shared(), has_null);
                for &x in &xs {
                    assert_eq!(
                        passes(passing, x),
                        holds(test, to_double(x), value, double_equals, less_than_double),
                        "{x:?} {test:?} {value:e}: {passing:?}"
                    );
                }
            }
        }
    }

    #[test]
    fn a_range_holds_the_values_a_comparison_of_doubles_passes() {
        let infinite = [f64::NAN, -f64::NAN, f64::INFINITY, f64::NEG_INFINITY];
        check_doubles::<f64>(&infinite, |x| x);
        check_doubles::<f32>(&infinite.map(|x| x as f32), |x| x as f64);
        check_doubles::<i8>(&[], |x| x as f64);
        check_doubles::<i16>(&[], |x| x as f64);
        let or_null = |x: f64, is_null: bool| if is_null { f64::NAN } else { x };
        check_doubles::<i32>(&[nulls::INT], |x| or_null(x as f64, x == nulls::INT));
        check_doubles::<i64>(&[nulls::LONG], |x| or_null(x as f64, x == nulls::LONG));
    }

    #[test]
    fn a_range_holds_every_double_and_float_around_its_ends() {
        // the ends of the ranges themselves, wherever the tolerance puts them
        fn check<T: Tested>() {
            for value in doubles() {
                for test in TESTS {
                    let passing = Passing::<T>::new(test, value.shared(), true);
                    let Some((first, last)) = passing.range else {
                        continue;
                    };
                    for x in neighbours(first, 40, true).chain(neighbours(last, 40, true)) {
                        assert_eq!(
                            passes(passing, x),
                            holds(test, x.to_double(), value, double_equals, less_than_double),
                            "{x:?} {test:?} {value:e}: {passing:?}"
                        );
                    }
                }
            }
        }
        check::<f64>();
        check::<f32>();
    }

    /// The integers where one of the types ends, and those next to them.
    fn integers_at_ends() -> impl Iterator<Item = i64> {
        [
            0,
            10,
            i8::MIN as i64,
            i8::MAX as i64,
            i16::MIN as i64,
            i16::MAX as i64,
            i32::MIN as i64,
            i32::MAX as i64,
            u32::MAX as i64,
            i64::MIN,
            i64::MAX,
        ]
        .into_iter()
        .flat_map(|end| (-2..=2).filter_map(move |by: i64| end.checked_add(by)))
    }

    /// Compares each of `xs` as `widen` converts it to a LONG.
    fn check_longs<T: Tested>(has_null: bool, widen: impl Fn(T) -> i64) {
        let (first, last) = T::ends(has_null);
        for value in integers_at_ends() {
            let shared = value.shared();
            for test in TESTS {
                let passing = Passing::<T>::new(test, shared, has_null);
                let ends = integers_at_ends()
                    .filter(|x| (first.key()..=last.key()).contains(x))
                    .map(T::of_key);
                let null = T::nulls(has_null).range.map(|(null, _)| null);
                for x in ends.chain(null) {
                    assert_eq!(
                        passes(passing, x),
                        holds(test, widen(x), value, |a, b| a == b, less_than_long),
                        "{x:?} {test:?} {value}: {passing:?}"
                    );
                }
            }
        }
    }

    #[test]
    fn a_range_holds_the_values_a_comparison_of_integers_passes() {
        check_longs::<i8>(false, |x| x as i64);
        check_longs::<i16>(false, |x| x as i64);
        check_longs::<i32>(true, |x| {
            if x == nulls::INT {
                nulls::LONG
            } else {
                x as i64
            }
        });
        check_longs::<i64>(true, |x| x);
        // decimals of the narrow widths, whose smallest value is NULL
        check_longs::<i8>(true, |x| if x == i8::MIN { nulls::LONG } else { x as i64 });
        check_longs::<i16>(true, |x| if x == i16::MIN { nulls::LONG } else { x as i64 });
        for value in integers_at_ends().filter_map(|x| i32::try_from(x).ok()) {
            for x in integers_at_ends().filter_map(|x| i32::try_from(x).ok()) {
                for test in TESTS {
                    let equals = |a, b| a == b;
                    let passing = Passing::<i32>::new(test, value.shared(), true);
                    let expected = holds(test, x, value, equals, less_than_int);
                    assert_eq!(passes(passing, x), expected, "{x} {test:?} {value}");
                    // the bits of an address
                    let (x, value) = (x as u32, value as u32);
                    let passing = Passing::<u32>::new(test, value.shared(), true);
                    let expected = holds(test, x as i32, value as i32, equals, less_than_ipv4);
                    assert_eq!(passes(passing, x), expected, "{x} {test:?} {value}");
                }
            }
        }
    }

    #[test]
    fn a_search_finds_the_last_key_from_any_guess() {
        for (first, last) in [(-3, 9), (i64::MIN, i64::MAX), (5, 5)] {
            for end in [i64::MIN, -4, -3, 0, 4, 5, 8, 9, 10, i64::MAX] {
                for guess in [i64::MIN, -100, -4, 0, 5, 9, 100, i64::MAX] {
                    let expected = (end >= first).then_some(end.min(last));
                    assert_eq!(last_where((first, last), guess, |key| key <= end), expected);
                    let expected = (end <= last).then_some(end.max(first));
                    assert_eq!(
                        first_where((first, last), guess, |key| key >= end),
                        expected
                    );
                }
            }
        }
    }

    #[test]
    fn byte_and_short_range_execution_matches_scalar_across_tiers() {
        use crate::allocator::TestAllocatorState;
        use crate::kernel::expr::errors::Failures;
        use crate::kernel::expr::services::Services;
        use crate::kernel::expr::vector::{OwnedVector, Sel};
        use crate::kernel::simd::{Isa, Tier};

        let tas = TestAllocatorState::new();
        let sizes = [0, 1, 7, 15, 16, 31, 32, 33, 63, 64, 65, 127, 128, 131];
        let i8_vals = [
            i8::MIN,
            i8::MIN + 1,
            -42,
            -1,
            0,
            1,
            42,
            i8::MAX - 1,
            i8::MAX,
        ];
        let i16_vals = [
            i16::MIN,
            i16::MIN + 1,
            -1000,
            -1,
            0,
            1,
            1000,
            i16::MAX - 1,
            i16::MAX,
        ];

        fn verify_int<T: Tested>(
            tas: &TestAllocatorState,
            pool: &[T],
            bounds: &[i64],
            sizes: &[usize],
        ) {
            for has_null in [false, true] {
                for &bound in bounds {
                    let shared = bound.shared();
                    for test in TESTS {
                        let passing = Passing::<T>::new(test, shared, has_null);
                        for &len in sizes {
                            let mut col = OwnedVector::new(size_of::<T>(), tas.allocator());
                            for (i, slot) in col.dense::<T>(len).unwrap().iter_mut().enumerate() {
                                *slot = pool[i % pool.len()];
                            }
                            let sparse: Vec<u32> = (0..len as u32).filter(|r| r % 3 == 0).collect();
                            for tier in Isa::ALL.iter().filter_map(|&isa| Tier::new(isa).ok()) {
                                for sel in [Sel::All(len), Sel::Rows(&sparse)] {
                                    let mut failures = Failures::new(tas.allocator());
                                    let cx = Cx {
                                        tier,
                                        rows: len,
                                        sel,
                                        failures: &mut failures,
                                        ty: SqlType::BOOLEAN,
                                        imms: &[],
                                        services: Services::NONE,
                                        texts: None,
                                    };
                                    let mut out = OwnedVector::new(1, tas.allocator());
                                    T::test(&cx, &col, passing, out.with_room(len.max(1)).unwrap())
                                        .unwrap();
                                    for idx in 0..sel.len() {
                                        let r = sel.row(idx);
                                        let actual = if out.is_scalar() {
                                            out.first::<u8>().unwrap()
                                        } else {
                                            out.values::<u8>().unwrap()[r]
                                        };
                                        let expected = passes(passing, pool[r % pool.len()]) as u8;
                                        assert_eq!(
                                            actual,
                                            expected,
                                            "{}: has_null={has_null} bound={bound} test={test:?} len={len} r={r}",
                                            tier.isa().name()
                                        );
                                    }
                                }
                            }
                        }
                        // Scalar column input (`col.set_scalar(v)`)
                        for &val in pool {
                            let mut scol = OwnedVector::new(size_of::<T>(), tas.allocator());
                            scol.set_scalar(val).unwrap();
                            for tier in Isa::ALL.iter().filter_map(|&isa| Tier::new(isa).ok()) {
                                let mut failures = Failures::new(tas.allocator());
                                let cx = Cx {
                                    tier,
                                    rows: 73,
                                    sel: Sel::All(73),
                                    failures: &mut failures,
                                    ty: SqlType::BOOLEAN,
                                    imms: &[],
                                    services: Services::NONE,
                                    texts: None,
                                };
                                let mut out = OwnedVector::new(1, tas.allocator());
                                T::test(&cx, &scol, passing, out.with_room(73).unwrap()).unwrap();
                                assert!(out.is_scalar());
                                assert_eq!(
                                    out.first::<u8>().unwrap(),
                                    passes(passing, val) as u8,
                                    "{}: scalar val={val:?} has_null={has_null} bound={bound} test={test:?}",
                                    tier.isa().name()
                                );
                            }
                        }
                    }
                }
            }
        }

        verify_int::<i8>(
            &tas,
            &i8_vals,
            &[i8::MIN as i64, -10, 0, 10, i8::MAX as i64],
            &sizes,
        );
        verify_int::<i16>(
            &tas,
            &i16_vals,
            &[i16::MIN as i64, -500, 0, 500, i16::MAX as i64],
            &sizes,
        );
    }

    #[test]
    fn f64_two_bound_range_matches_oracle_for_both_inside_and_outside() {
        use crate::allocator::TestAllocatorState;
        use crate::kernel::expr::errors::Failures;
        use crate::kernel::expr::services::Services;
        use crate::kernel::expr::vector::{OwnedVector, Sel};
        use crate::kernel::simd::{Isa, Tier};

        let tas = TestAllocatorState::new();
        let pool: [f64; 17] = [
            f64::NAN,
            -f64::NAN,
            f64::NEG_INFINITY,
            f64::INFINITY,
            f64::MIN,
            -10.0,
            -1.0,
            -0.0,
            0.0,
            f64::MIN_POSITIVE,
            5e-324,
            0.05,
            0.06,
            0.07,
            1.0,
            10.0,
            f64::MAX,
        ];
        let ranges = [
            (-1.0f64, 1.0f64),
            (0.05, 0.07),
            (-0.0, 0.0),
            (f64::MIN_POSITIVE, 1.0),
        ];
        let sizes = [0usize, 1, 7, 8, 9, 15, 16, 31, 32, 33, 63, 64, 65, 67];
        let tiers: Vec<Tier> = Isa::ALL
            .iter()
            .filter_map(|&isa| Tier::new(isa).ok())
            .collect();

        for &(lo, hi) in &ranges {
            for is_inside in [true, false] {
                let passing = Passing { range: Some((lo, hi)), is_inside };
                for &tier in &tiers {
                    for &len in &sizes {
                        let mut col = OwnedVector::new(size_of::<f64>(), tas.allocator());
                        for (i, slot) in col.dense::<f64>(len).unwrap().iter_mut().enumerate() {
                            *slot = pool[i % pool.len()];
                        }
                        // Dense Sel::All
                        {
                            let mut failures = Failures::new(tas.allocator());
                            let cx = Cx {
                                tier,
                                rows: len,
                                sel: Sel::All(len),
                                failures: &mut failures,
                                ty: SqlType::BOOLEAN,
                                imms: &[],
                                services: Services::NONE,
                                texts: None,
                            };
                            let mut out = OwnedVector::new(1, tas.allocator());
                            f64::test(&cx, &col, passing, out.with_room(len.max(1)).unwrap())
                                .unwrap();
                            for r in 0..len {
                                let actual = if out.is_scalar() {
                                    out.first::<u8>().unwrap()
                                } else {
                                    out.values::<u8>().unwrap()[r]
                                };
                                let expected = passes(passing, pool[r % pool.len()]) as u8;
                                assert_eq!(
                                    actual, expected,
                                    "dense tier={tier:?} ({lo},{hi}) inside={is_inside} len={len} r={r}"
                                );
                            }
                        }
                        // Sparse Sel::Rows
                        let selected: Vec<u32> = (0..len as u32).filter(|r| r % 3 == 1).collect();
                        if !selected.is_empty() {
                            let mut failures = Failures::new(tas.allocator());
                            let cx = Cx {
                                tier,
                                rows: len,
                                sel: Sel::Rows(&selected),
                                failures: &mut failures,
                                ty: SqlType::BOOLEAN,
                                imms: &[],
                                services: Services::NONE,
                                texts: None,
                            };
                            let mut out = OwnedVector::new(1, tas.allocator());
                            f64::test(&cx, &col, passing, out.with_room(len.max(1)).unwrap())
                                .unwrap();
                            for &r in &selected {
                                let r = r as usize;
                                let actual = if out.is_scalar() {
                                    out.first::<u8>().unwrap()
                                } else {
                                    out.values::<u8>().unwrap()[r]
                                };
                                let expected = passes(passing, pool[r % pool.len()]) as u8;
                                assert_eq!(
                                    actual, expected,
                                    "sparse tier={tier:?} ({lo},{hi}) inside={is_inside} len={len} r={r}"
                                );
                            }
                        }
                    }
                    // Scalar column input
                    for &val in &pool {
                        let mut scol = OwnedVector::new(size_of::<f64>(), tas.allocator());
                        scol.set_scalar(val).unwrap();
                        let mut failures = Failures::new(tas.allocator());
                        let cx = Cx {
                            tier,
                            rows: 37,
                            sel: Sel::All(37),
                            failures: &mut failures,
                            ty: SqlType::BOOLEAN,
                            imms: &[],
                            services: Services::NONE,
                            texts: None,
                        };
                        let mut out = OwnedVector::new(1, tas.allocator());
                        f64::test(&cx, &scol, passing, out.with_room(37).unwrap()).unwrap();
                        assert!(out.is_scalar());
                        assert_eq!(
                            out.first::<u8>().unwrap(),
                            passes(passing, val) as u8,
                            "scalar tier={tier:?} val={val:?} ({lo},{hi}) inside={is_inside}"
                        );
                    }
                }
            }
        }
    }

    #[test]
    fn all_168_range_kernels_round_trip_uniquely_through_bound_spec() {
        let mut seen = Vec::new();
        for group in &KERNELS {
            for &(entry_fn, spec) in group {
                assert_eq!(
                    bound_spec(entry_fn),
                    Some(spec),
                    "failed round-trip for {spec:?}"
                );
                assert!(
                    !seen.contains(&spec),
                    "duplicate BoundSpec in KERNELS: {spec:?}"
                );
                seen.push(spec);
            }
        }
        assert_eq!(seen.len(), 14 * 12);
        fn unrelated(_: &mut Cx, _: &Args, _: &mut Vector) -> KernelResult<()> {
            Ok(())
        }
        assert_eq!(bound_spec(unrelated), None);
    }

    #[test]
    fn non_scalar_shared_bound_reads_first_selected_non_failed_row() {
        use crate::allocator::TestAllocatorState;
        use crate::kernel::expr::errors::{ErrorKind, Failures, RowError};
        use crate::kernel::expr::services::Services;
        use crate::kernel::expr::vector::{OwnedVector, Sel};
        use crate::kernel::simd::{Isa, Tier};

        let tas = TestAllocatorState::new();
        let tier = Tier::new(Isa::Scalar).unwrap();
        let rows = 8usize;

        // Dense bound vector where row 0 holds stale garbage (0 / NaN), while selected rows
        // [3, 5, 7] hold the actual computed bound value (5000 / 2.5).
        let mut bound_i64 = OwnedVector::new(size_of::<i64>(), tas.allocator());
        bound_i64
            .dense::<i64>(rows)
            .unwrap()
            .copy_from_slice(&[0, 0, 0, 5_000, 0, 5_000, 0, 5_000]);

        let mut col_i64 = OwnedVector::new(size_of::<i64>(), tas.allocator());
        col_i64
            .dense::<i64>(rows)
            .unwrap()
            .copy_from_slice(&[100, 200, 300, 4_000, 5_000, 6_000, 7_000, 8_000]);

        let selected = [3u32, 5, 7];
        {
            let mut failures = Failures::new(tas.allocator());
            let cx = Cx {
                tier,
                rows,
                sel: Sel::Rows(&selected),
                failures: &mut failures,
                ty: SqlType::BOOLEAN,
                imms: &[],
                services: Services::NONE,
                texts: None,
            };
            assert_eq!(
                shared_value::<i64>(&cx, &bound_i64).unwrap(),
                Some(Shared::Integer(5_000))
            );
            let mut out = OwnedVector::new(1, tas.allocator());
            let spec = BoundSpec {
                stored: StoredKind::Long,
                compared: ComparedKind::Long,
                column: 0,
                test: Test::Greater,
            };
            assert!(test_merged(
                &cx,
                &col_i64,
                StoredKind::Long,
                &[(spec, &bound_i64)],
                out.with_room(rows).unwrap(),
            )
            .unwrap());
            let vals = out.values::<u8>().unwrap();
            assert_eq!(vals[3], 0);
            assert_eq!(vals[5], 1);
            assert_eq!(vals[7], 1);
        }

        // Empty selection returns None (and test_merged writes scalar 0 without touching row 0).
        {
            let mut failures = Failures::new(tas.allocator());
            let cx = Cx {
                tier,
                rows,
                sel: Sel::Rows(&[]),
                failures: &mut failures,
                ty: SqlType::BOOLEAN,
                imms: &[],
                services: Services::NONE,
                texts: None,
            };
            assert_eq!(shared_value::<i64>(&cx, &bound_i64).unwrap(), None);
            let mut out = OwnedVector::new(1, tas.allocator());
            let spec = BoundSpec {
                stored: StoredKind::Long,
                compared: ComparedKind::Long,
                column: 0,
                test: Test::Greater,
            };
            assert!(test_merged(
                &cx,
                &col_i64,
                StoredKind::Long,
                &[(spec, &bound_i64)],
                out.with_room(rows).unwrap(),
            )
            .unwrap());
            assert!(out.is_scalar());
            assert_eq!(out.first::<u8>().unwrap(), 0);
        }

        // When the first selected row (3) has a root failure and holds garbage, skip to row 5.
        let mut bound_f64 = OwnedVector::new(size_of::<f64>(), tas.allocator());
        bound_f64.dense::<f64>(rows).unwrap().copy_from_slice(&[
            f64::NAN,
            0.0,
            0.0,
            f64::NAN,
            0.0,
            2.5,
            0.0,
            2.5,
        ]);
        {
            let mut failures = Failures::new(tas.allocator());
            failures
                .fail(3, RowError::new(ErrorKind::InconvertibleLong, [0]))
                .unwrap();
            let cx = Cx {
                tier,
                rows,
                sel: Sel::Rows(&selected),
                failures: &mut failures,
                ty: SqlType::BOOLEAN,
                imms: &[],
                services: Services::NONE,
                texts: None,
            };
            assert_eq!(
                shared_value::<f64>(&cx, &bound_f64).unwrap(),
                Some(Shared::Double(2.5))
            );
            // If all selected rows failed, returns None cleanly.
            failures
                .fail(5, RowError::new(ErrorKind::InconvertibleLong, [0]))
                .unwrap();
            failures
                .fail(7, RowError::new(ErrorKind::InconvertibleLong, [0]))
                .unwrap();
            let cx_all_failed = Cx {
                tier,
                rows,
                sel: Sel::Rows(&selected),
                failures: &mut failures,
                ty: SqlType::BOOLEAN,
                imms: &[],
                services: Services::NONE,
                texts: None,
            };
            assert_eq!(
                shared_value::<f64>(&cx_all_failed, &bound_f64).unwrap(),
                None
            );
        }
    }
}
