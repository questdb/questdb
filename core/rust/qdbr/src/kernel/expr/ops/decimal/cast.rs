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
//! The casts to and from decimals.
//!
//! A cast of a decimal or an integer to a decimal rescales it: it appends
//! zeros, or removes digits, which must be zeros. A cast to an integer
//! truncates. A cast from a DOUBLE or a FLOAT truncates the shortest decimal
//! that reads as the number, as Java prints it, and a cast to one rounds to
//! the closest, see [`super::float`].

use crate::kernel::error::{KernelError, KernelResult};
use crate::kernel::expr::errors::{ErrorKind, RowError};
use crate::kernel::expr::ops::blocks::{Cell, Lanes64, Words};
use crate::kernel::expr::ops::cast::d2l;
use crate::kernel::expr::ops::division::to_long;
use crate::kernel::expr::ops::kernels::{splat, LANES, V};
use crate::kernel::expr::ops::Family;
use crate::kernel::expr::registry::{Args, Conversion, Cx, Kernel, Mode, Op};
use crate::kernel::expr::types::{nulls, tag, SqlType};
use crate::kernel::expr::vector::Vector;
use std::simd::cmp::{SimdPartialEq, SimdPartialOrd};
use std::simd::num::{SimdFloat, SimdInt};
use std::simd::{Select, StdFloat};

use super::arith::{error, Message};
use super::float::{
    double_of, double_to_decimal, float_of, float_to_decimal, EXACT_INTEGER, HALF_FLOAT,
    HALF_FLOAT_MASK, POW10_F64,
};
use super::operand::{
    digits_of, form, in_class, lanes_of, Class, Form, Lanes, Longs, Operand, Stored, DIGITS_128,
    DIGITS_64,
};
use super::strips::{compute, compute_all, compute_rows, convert};
use super::vectors::{self, Pairs, PowerOfTen, Small};
use super::weighed;
use super::wide::{div_pow10_u128, div_pow10_u64, pow10, pow10_u64, I256, MAX_DIGITS};

pub(in crate::kernel::expr::ops) const FAMILY: Family = Family::of_conversions(conversion);

/// A decimal casts, and converts implicitly to another decimal alone: an
/// operation that takes one reads it at its own scale.
fn conversion(source: SqlType, conversion: Conversion) -> Option<Op> {
    let is_cast = match conversion.mode {
        Mode::Cast => true,
        Mode::Candidate => conversion.target.is_decimal(),
        Mode::Implicit => source.is_decimal() && conversion.target.is_decimal(),
        Mode::Compare | Mode::CompareOnce | Mode::Encoded => false,
    };
    if !is_cast {
        return None;
    }
    cast(source, conversion.target).map(Op::Kernel)
}

/// The cast of a `source` to a `target`, one of which is a decimal, or `None`
/// where Java has no such cast, or casts through text.
fn cast(source: SqlType, target: SqlType) -> Option<Kernel> {
    if target.is_decimal() {
        return Some(match source.tag() {
            tag::DOUBLE => Kernel::new(of_double, true),
            tag::FLOAT => Kernel::new(of_float, true),
            _ => {
                let can_fail = !Rescale::of(source, target)?.is_exact;
                let widest = source.fixed_width().max(target.fixed_width());
                weighed(Kernel::new(of_decimal, can_fail).taking_compact(), widest)
            }
        });
    }
    if !source.is_decimal() {
        return None;
    }
    Some(match target.tag() {
        tag::DOUBLE => Kernel::new(to_double, false),
        tag::FLOAT => Kernel::new(to_float, false),
        tag::BYTE | tag::SHORT | tag::INT | tag::LONG => {
            let can_fail = !holds_every(target, source);
            Kernel::new(to_integer, can_fail)
        }
        _ => return None,
    })
}

/// Whether the integer type `target` holds every decimal of the type `source`,
/// truncated.
fn holds_every(target: SqlType, source: SqlType) -> bool {
    let capacity = match target.tag() {
        tag::BYTE => 2,
        tag::SHORT => 4,
        tag::INT => 9,
        _ => DIGITS_64,
    };
    let scale = source.decimal_scale();
    scale < MAX_DIGITS && source.decimal_precision().saturating_sub(scale) <= capacity
}

/// The digits and the scale of a value that a conversion to a decimal
/// rescales: a DATE and a TIMESTAMP are the LONG they hold.
fn digits_of_source(ty: SqlType) -> Option<(u32, u32)> {
    match ty.tag() {
        tag::DATE | tag::TIMESTAMP => digits_of(SqlType::LONG),
        _ => digits_of(ty),
    }
}

/// Whether `target`, a decimal of at least the scale of `source`, holds every
/// value of it; `None` for a `source` that is neither a decimal nor an
/// integer, or that has the larger scale.
pub fn widens(source: SqlType, target: SqlType) -> Option<bool> {
    digits_of(source)?;
    let by = Rescale::of(source, target)?;
    (by.down == 0).then_some(by.is_exact)
}

/// How a cast to a decimal rescales its operand.
#[derive(Copy, Clone)]
struct Rescale {
    /// The zeros to append.
    up: u32,
    /// The digits to remove, which must be zeros.
    down: u32,
    /// The value, before the zeros and after the removal, is below 10^digits;
    /// past the digits of any type, only zero is.
    digits: u32,
    /// Whether every value of the source fits the target.
    is_exact: bool,
}

impl Rescale {
    fn of(source: SqlType, target: SqlType) -> Option<Self> {
        let (source_digits, source_scale) = digits_of_source(source)?;
        let (precision, scale) = (target.decimal_precision(), target.decimal_scale());
        let up = scale.saturating_sub(source_scale);
        let down = source_scale.saturating_sub(scale);
        let digits = precision.saturating_sub(up).min(MAX_DIGITS);
        Some(Self {
            up,
            down,
            digits,
            is_exact: down == 0 && source_digits <= digits,
        })
    }
}

/// An integer that rescales a decimal.
trait Rescaled: Class {
    /// Digits that every value has room in.
    const DIGITS: u32;

    /// `self`, not NULL, rescaled, or `None` when it has a digit to remove
    /// that is not zero, or too many digits.
    fn rescaled(self, by: Rescale) -> Option<Self>;
}

impl Rescaled for i64 {
    const DIGITS: u32 = 19;

    #[inline(always)]
    fn rescaled(self, by: Rescale) -> Option<Self> {
        if self == 0 {
            return Some(0);
        }
        let magnitude = self.unsigned_abs();
        if by.down == 0 {
            return (magnitude < pow10_u64(by.digits))
                .then(|| self.wrapping_mul(pow10_u64(by.up) as i64));
        }
        if by.down > DIGITS_64 {
            return None;
        }
        let quotient = div_pow10_u64(magnitude, by.down);
        let is_exact = quotient.wrapping_mul(pow10_u64(by.down)) == magnitude;
        (is_exact && quotient < pow10_u64(by.digits)).then_some(if self < 0 {
            (quotient as i64).wrapping_neg()
        } else {
            quotient as i64
        })
    }
}

impl Rescaled for i128 {
    const DIGITS: u32 = DIGITS_128;

    #[inline(always)]
    fn rescaled(self, by: Rescale) -> Option<Self> {
        let magnitude = self.unsigned_abs();
        if by.down == 0 {
            return (magnitude < pow10(by.digits).lo)
                .then(|| self.wrapping_mul(pow10(by.up).lo as i128));
        }
        let quotient = div_pow10_u128(magnitude, by.down);
        let is_exact = quotient.wrapping_mul(pow10(by.down).lo) == magnitude;
        (is_exact && quotient < pow10(by.digits).lo).then_some(if self < 0 {
            (quotient as i128).wrapping_neg()
        } else {
            quotient as i128
        })
    }
}

impl Rescaled for I256 {
    const DIGITS: u32 = MAX_DIGITS;

    #[inline(always)]
    fn rescaled(self, by: Rescale) -> Option<Self> {
        if self.is_zero() {
            return Some(self);
        }
        let magnitude = self.magnitude();
        if by.down == 0 {
            return (magnitude < pow10(by.digits)).then(|| self.times_pow10(Self::pow10(by.up)));
        }
        if by.down >= MAX_DIGITS {
            return None;
        }
        let quotient = magnitude.div_pow10(by.down);
        let is_exact = quotient.wrapping_mul(pow10(by.down)) == magnitude;
        (is_exact && quotient < pow10(by.digits)).then(|| quotient.signed(self.is_negative()))
    }
}

/// The types of a cast to a decimal, for the failures of its values.
#[derive(Copy, Clone)]
struct Route {
    from: SqlType,
    to: SqlType,
    /// See [`Mode::Candidate`].
    is_candidate: bool,
}

impl Route {
    #[cold]
    fn error(self, value: I256) -> RowError {
        if self.is_candidate {
            let magnitude = value.magnitude().signed(false);
            return inconvertible(magnitude, self.from, self.to);
        }
        // Java reads a DATE and a TIMESTAMP as a LONG
        let from = match self.from.tag() {
            tag::DATE | tag::TIMESTAMP => SqlType::LONG,
            _ => self.from,
        };
        inconvertible(value, from, self.to)
    }
}

/// The failure of a value of type `from` that `to` does not hold.
#[cold]
fn inconvertible(value: I256, from: SqlType, to: SqlType) -> RowError {
    if !from.is_decimal() {
        return RowError::new(
            ErrorKind::InconvertibleLong,
            [value.lo as i64, from.code() as i64, to.code() as i64],
        );
    }
    let [hh, hl, lh, ll] = value.words().map(|word| word as i64);
    RowError::new(
        ErrorKind::InconvertibleDecimal,
        [hh, hl, lh, ll, types(from, to)],
    )
}

/// The codes of two types, the first in the low half.
fn types(from: SqlType, to: SqlType) -> i64 {
    from.code() as u32 as i64 | (to.code() as i64) << 32
}

/// `10^digits` for a comparison with an integer below [`EXACT_INTEGER`], which
/// is less than any power that is no DOUBLE.
fn limit_of(digits: u32) -> f64 {
    POW10_F64
        .get(digits as usize)
        .copied()
        .unwrap_or(f64::INFINITY)
}

/// The cast of a decimal or an integer to a decimal.
fn of_decimal(cx: &mut Cx, args: &Args, out: &mut Vector) -> KernelResult<()> {
    let a = Operand::of(cx, args, 0)?;
    let (from, to) = (args.ty(0)?, cx.ty);
    let mode = cx
        .imms
        .get(1)
        .copied()
        .and_then(Mode::of)
        .unwrap_or(Mode::Cast);
    let by = Rescale::of(from, to)
        .ok_or_else(|| KernelError::invalid(format!("no cast of {from} to {to}")))?;
    if by.up == 0 && by.is_exact {
        if from.is_decimal() && args.get(0)?.width() <= size_of::<i64>() {
            out.try_compact();
        }
        return convert(cx, a, out);
    }
    let route = Route {
        from: cx.source_type()?,
        to,
        is_candidate: mode == Mode::Candidate,
    };
    let from_width = args.get(0)?.width();
    // whether 64 bits hold every value that fits, at the scale of the target
    let is_long = out.width() <= 8
        || by.up == 0
        || digits_of_source(from).is_some_and(|(digits, _)| digits + by.up <= DIGITS_64);
    if from_width <= 8 && by.down == 0 && is_long {
        return if by.up > 0 {
            raise::<true>(cx, a, out, by, route)
        } else {
            raise::<false>(cx, a, out, by, route)
        };
    }
    if from_width <= 8 && by.down == 0 && by.up <= DIGITS_64 {
        return raise_wide(cx, a, out, by, route);
    }
    let width = if by.up > 0 {
        from_width.max(out.width())
    } else {
        from_width
    };
    match (width, by.up | by.down) {
        (16, 0) => in_class!(out.width(), R => limit::<i128, R, 2>(cx, a, out, by.digits, route)),
        (32, 0) => in_class!(out.width(), R => limit::<I256, R, 4>(cx, a, out, by.digits, route)),
        _ => in_class!(width, T => rescale::<T>(cx, a, out, by, route)),
    }
}

/// The largest magnitude of the 64-bit class that is below `10^digits`.
fn long_limit(digits: u32) -> i64 {
    // 19 digits hold every LONG
    if digits < 19 {
        pow10_u64(digits) as i64 - 1
    } else {
        i64::MAX
    }
}

/// A rescale in the 64-bit class that appends zeros, or none.
fn raise<const IS_SCALED: bool>(
    cx: &mut Cx,
    a: Operand,
    out: &mut Vector,
    by: Rescale,
    route: Route,
) -> KernelResult<()> {
    let power = pow10_u64(by.up) as i64;
    let raised = {
        #[inline(always)]
        move |a: Longs| {
            if IS_SCALED {
                Longs { value: a.value * splat(power), ..a }.or_null()
            } else {
                a.or_null()
            }
        }
    };
    if by.is_exact {
        return compute_all::<i64, i64, 1>(
            cx,
            [a],
            out,
            #[inline(always)]
            move |[a]| raised(form::<i64, _>(a)),
        );
    }
    let limit = long_limit(by.digits);
    compute::<i64, i64, 1>(
        cx,
        [a],
        out,
        #[inline(always)]
        move |[a]| {
            let a: Longs = form::<i64, _>(a);
            let fits = a.value.abs().simd_le(splat(limit)) | a.is_null;
            (raised(a), fits.to_bitmask())
        },
        move |[a]| {
            if a.is_null() {
                return Ok(a);
            }
            if a.unsigned_abs() > limit as u64 {
                return Err(route.error(a.i256()));
            }
            Ok(a.times_pow10(power))
        },
    )
}

/// A rescale of the 64-bit class that appends zeros in 128 bits, which hold the
/// product of two longs.
fn raise_wide(
    cx: &mut Cx,
    a: Operand,
    out: &mut Vector,
    by: Rescale,
    route: Route,
) -> KernelResult<()> {
    let power = pow10_u64(by.up) as i64;
    let limit = long_limit(by.digits);
    let by_row = {
        #[inline(always)]
        move |[a]: [i64; 1]| {
            if a.is_null() {
                return Ok(i128::NULL);
            }
            if a.unsigned_abs() > limit as u64 {
                return Err(route.error(a.i256()));
            }
            Ok(a as i128 * power as i128)
        }
    };
    if !vectors::multiplies(cx.tier) {
        return compute_rows::<i64, i128, 1>(cx, [a], out, by_row);
    }
    compute::<i64, i128, 1>(
        cx,
        [a],
        out,
        #[inline(always)]
        move |[a]| {
            let a: Longs = form::<i64, _>(a);
            let fits = a.value.abs().simd_le(splat(limit)) | a.is_null;
            let power = Longs {
                value: splat(power),
                is_null: Lanes64::splat(false),
            };
            (vectors::product(a, power), fits.to_bitmask())
        },
        by_row,
    )
}

/// A rescale in the class `T`.
fn rescale<T: Rescaled>(
    cx: &mut Cx,
    a: Operand,
    out: &mut Vector,
    by: Rescale,
    route: Route,
) -> KernelResult<()> {
    let limit = limit_of(by.digits);
    let (up, down) = (vectors::power(by.up), PowerOfTen::new(by.down));
    let by = Rescale { digits: by.digits.min(T::DIGITS), ..by };
    let by_row = {
        #[inline(always)]
        move |[a]: [T; 1]| {
            let is_null = a.is_null();
            if is_null && !T::IS_LONG {
                return Ok(a);
            }
            let value = a.rescaled(by);
            let value = if is_null { Some(a) } else { value };
            value.ok_or_else(|| route.error(a.i256()))
        }
    };
    if up.is_nan() || down.value.is_nan() {
        return compute_rows::<T, T, 1>(cx, [a], out, by_row);
    }
    if by.down > 0 {
        return compute::<T, T, 1>(
            cx,
            [a],
            out,
            #[inline(always)]
            move |[a]| {
                let a: Small = form::<T, _>(a);
                let value = down.truncated(a.value);
                // a quotient that is no integer fails
                let is_exact = (value * splat(down.value)).simd_eq(a.value);
                let fits = is_exact & value.abs().simd_lt(splat(limit));
                vectors::stored::<T>(value, a.is_known & fits, a.is_null)
            },
            by_row,
        );
    }
    // the values that fit the target and whose product is exact
    let limit = limit.min(vectors::LIMIT / up);
    compute::<T, T, 1>(
        cx,
        [a],
        out,
        #[inline(always)]
        move |[a]| {
            let a: Small = form::<T, _>(a);
            let fits = a.value.abs().simd_lt(splat(limit));
            vectors::stored::<T>(a.value * splat(up), a.is_known & fits, a.is_null)
        },
        by_row,
    )
}

/// A cast of a wide decimal to fewer digits at its own scale, in the class `R`
/// of the target.
fn limit<T: Class<Cell: Cell<Lanes = Words<W>>>, R: Class, const W: usize>(
    cx: &mut Cx,
    a: Operand,
    out: &mut Vector,
    digits: u32,
    route: Route,
) -> KernelResult<()> {
    let power = I256::pow10(digits);
    let limit = T::Cell::load(&[Stored::of(power); LANES]);
    compute::<T, R, 1>(
        cx,
        [a],
        out,
        #[inline(always)]
        move |[a]| {
            // NULL, its own magnitude, is less than any limit
            let (fits, _) = vectors::compare(vectors::magnitude(a), limit);
            (R::Cell::lanes_of(Form::of_words(a)), fits.to_bitmask())
        },
        move |[a]| {
            let value = a.i256();
            if a.is_null() || value.magnitude() < power.magnitude() {
                Ok(R::of_i256(value))
            } else {
                Err(route.error(value))
            }
        },
    )
}

/// The range of an integer type, and whether it has a NULL other than 0.
fn range_of(ty: SqlType) -> KernelResult<(i64, i64, bool)> {
    Ok(match ty.tag() {
        tag::BYTE => (i8::MIN as i64, i8::MAX as i64, false),
        tag::SHORT => (i16::MIN as i64, i16::MAX as i64, false),
        tag::INT => (i32::MIN as i64, i32::MAX as i64, true),
        tag::LONG => (i64::MIN, i64::MAX, true),
        _ => return Err(KernelError::invalid(format!("{ty} is no integer"))),
    })
}

/// An integer that truncates a decimal.
trait Truncated: Class {
    /// `self` without its `scale` last digits, or `None` past the 64 bits of any
    /// integer; any number for a NULL where [`Class::IS_LONG`].
    fn truncated(self, scale: u32) -> Result<Option<i64>, RowError>;
}

impl Truncated for i64 {
    #[inline(always)]
    fn truncated(self, scale: u32) -> Result<Option<i64>, RowError> {
        let quotient = div_pow10_u64(self.unsigned_abs(), scale) as i64;
        // the magnitude of NULL, at the scale 0, is no LONG
        Ok(Some(if self < 0 {
            quotient.wrapping_neg()
        } else {
            quotient
        }))
    }
}

impl Truncated for i128 {
    #[inline(always)]
    fn truncated(self, scale: u32) -> Result<Option<i64>, RowError> {
        let quotient = div_pow10_u128(self.unsigned_abs(), scale) as i128;
        Ok(i64::try_from(if self < 0 { -quotient } else { quotient }).ok())
    }
}

impl Truncated for I256 {
    #[inline(always)]
    fn truncated(self, scale: u32) -> Result<Option<i64>, RowError> {
        if scale >= MAX_DIGITS && !self.is_zero() {
            // Java lets the exception of the division through
            return Err(error(0, Message::DivisionScale, 0));
        }
        let quotient = self.magnitude().div_pow10(scale);
        Ok(quotient
            .signed(self.is_negative())
            .narrow()
            .and_then(|value| i64::try_from(value).ok()))
    }
}

/// The cast of a decimal to BYTE, SHORT, INT or LONG.
fn to_integer(cx: &mut Cx, args: &Args, out: &mut Vector) -> KernelResult<()> {
    let a = Operand::of(cx, args, 0)?;
    let (min, max, has_null) = range_of(cx.ty)?;
    // the store of the 64-bit class makes its NULL that of an INT
    let null = if has_null { i64::NULL } else { 0 };
    let (from, to, scale) = (cx.source_type()?, cx.ty, a.scale);
    let power = PowerOfTen::new(scale);
    let is_held = holds_every(to, args.ty(0)?);
    in_class!(args.get(0)?.width(), T => {
        let by_row = {
            #[inline(always)]
            move |[a]: [T; 1]| {
                let is_null = a.is_null();
                if is_null && !T::IS_LONG {
                    return Ok(null);
                }
                match a.truncated(scale)? {
                    Some(value) if is_held || is_null || value >= min && value <= max => {
                        Ok(if is_null { null } else { value })
                    }
                    _ => Err(inconvertible(a.i256(), from, to)),
                }
            }
        };
        if power.value.is_nan() {
            return compute_rows::<T, i64, 1>(cx, [a], out, by_row);
        }
        compute::<T, i64, 1>(
            cx,
            [a],
            out,
            #[inline(always)]
            move |[a]| {
                let a: Small = form::<T, _>(a);
                let value = power.truncated(a.value);
                let fits = value.simd_ge(splat(min as f64)) & value.simd_le(splat(max as f64));
                (
                    a.is_null.select(splat(null), to_long(value)),
                    (a.is_known & fits | a.is_null).to_bitmask(),
                )
            },
            by_row,
        )
    })
}

/// The shortest decimals of floating-point numbers at the scale of the target,
/// truncated, where the first digits of `scaled`, their product with a power
/// of ten, tell them, and those lanes. `is_quotient` tells where the integer
/// nearest to a product reads as the number.
#[inline(always)]
fn shortest_decimals(
    scaled: V<f64>,
    is_quotient: impl Fn(V<f64>) -> Lanes64,
    (digits, ambiguity): (f64, f64),
) -> (V<f64>, Lanes64) {
    // the shortest decimal of a number is within half an ulp of it, and the
    // product within half an ulp of its own, so where no integer lies that
    // close to the product, both truncate alike
    let nearest = scaled.round_ties_even();
    let distance = (scaled - nearest).abs();
    let is_clear = distance.simd_gt(scaled.abs() * splat(ambiguity));
    // where one does, an integer of few digits whose quotient is the number is
    // its shortest decimal: no two of them read as the same number
    let is_shortest = nearest.abs().simd_le(splat(digits)) & is_quotient(nearest);
    let in_range = scaled.abs().simd_lt(splat(EXACT_INTEGER));
    (
        is_shortest.select(nearest, scaled.trunc()),
        (is_shortest | is_clear) & in_range,
    )
}

/// The integers of up to 15 digits, all of which are the shortest decimals of
/// their doubles, and four units in the last place, relative to a DOUBLE.
const DOUBLE_DIGITS: (f64, f64) = (1e15, 4.0 * f64::EPSILON);
/// [`DOUBLE_DIGITS`] of a FLOAT, of 6 digits.
const FLOAT_DIGITS: (f64, f64) = (1e6, 4.0 * f32::EPSILON as f64);

/// [`shortest_decimals`] of doubles, times `power`.
#[inline(always)]
fn shortest_of_doubles(value: V<f64>, power: f64) -> (V<f64>, Lanes64) {
    shortest_decimals(
        value * splat(power),
        #[inline(always)]
        move |nearest| (nearest / splat(power)).simd_eq(value),
        DOUBLE_DIGITS,
    )
}

/// The decimals `value` in the class `T`, NULL where the number `is_null`, and
/// the bits of the lanes that are known and below `limit`.
#[inline(always)]
fn stored_below<T: Class>(
    (value, is_known): (V<f64>, Lanes64),
    limit: f64,
    is_null: Lanes64,
) -> (Lanes<T>, u64) {
    let fits = is_known & value.abs().simd_lt(splat(limit)) | is_null;
    let values = Longs { value: d2l(value), is_null };
    (lanes_of::<T>(values), fits.to_bitmask())
}

/// The cast of a DOUBLE to a decimal.
fn of_double(cx: &mut Cx, args: &Args, out: &mut Vector) -> KernelResult<()> {
    let to = cx.ty;
    let (precision, scale) = (to.decimal_precision(), to.decimal_scale());
    let (power, limit) = (vectors::power(scale), limit_of(precision));
    let bits = Operand::of_bits(cx, args.get(0)?)?;
    in_class!(out.width(), T => compute::<i64, T, 1>(
        cx,
        [bits],
        out,
        #[inline(always)]
        move |[bits]: [V<i64>; 1]| {
            let value = V::<f64>::from_bits(bits.cast::<u64>());
            let decimals = shortest_of_doubles(value, power);
            stored_below::<T>(decimals, limit, !value.is_finite())
        },
        move |[bits]| {
            let value = f64::from_bits(bits as u64);
            if !value.is_finite() {
                return Ok(T::NULL);
            }
            match double_to_decimal(value, scale) {
                Some(decimal) if decimal.magnitude() < pow10(precision) => {
                    Ok(T::of_i256(decimal))
                }
                _ => Err(RowError::new(
                    ErrorKind::InconvertibleDouble,
                    [bits, SqlType::DOUBLE.code() as i64, to.code() as i64],
                )),
            }
        },
    ))
}

/// The cast of a FLOAT to a decimal.
fn of_float(cx: &mut Cx, args: &Args, out: &mut Vector) -> KernelResult<()> {
    let to = cx.ty;
    let (precision, scale) = (to.decimal_precision(), to.decimal_scale());
    // 10^10 is the largest power of ten that is exactly a FLOAT
    let power = vectors::power(if scale <= 10 { scale } else { u32::MAX });
    let limit = limit_of(precision);
    let bits = Operand::of_bits(cx, args.get(0)?)?;
    in_class!(out.width(), T => compute::<i32, T, 1>(
        cx,
        [bits],
        out,
        #[inline(always)]
        move |[bits]: [V<i32>; 1]| {
            let value = V::<f32>::from_bits(bits.cast::<u32>());
            let decimals = shortest_decimals(
                value.cast::<f64>() * splat(power),
                #[inline(always)]
                move |nearest| {
                    let quotient = nearest.cast::<f32>() / splat(power as f32);
                    quotient.simd_eq(value).cast()
                },
                FLOAT_DIGITS,
            );
            stored_below::<T>(decimals, limit, !value.is_finite().cast())
        },
        move |[bits]| {
            let value = f32::from_bits(bits as u32);
            if !value.is_finite() {
                return Ok(T::NULL);
            }
            match float_to_decimal(value, scale) {
                Some(decimal) if decimal.magnitude() < pow10(precision) => {
                    Ok(T::of_i256(decimal))
                }
                _ => Err(RowError::new(
                    ErrorKind::InconvertibleFloat,
                    [bits as i64, SqlType::FLOAT.code() as i64, to.code() as i64],
                )),
            }
        },
    ))
}

/// The doubles closest to the quotients of `values`, of up to 18 digits, by
/// `power`, one of up to 10^18.
///
/// A value past 2^53 is the sum of two doubles, and so is its quotient: the
/// second is that of the exact remainder of the first and of the rest of the
/// value. It rounds twice, by less than `2^-52` of itself, which is less than
/// `2^-51` units of the first. Their sum rounds as the quotient does: that is
/// half way between two doubles, and the second one exact, or lies `2^-43`
/// units or more away from there.
#[inline(always)]
fn closest_doubles(values: V<i64>, power: V<f64>) -> V<f64> {
    let Pairs { high, low } =
        Pairs::of_longs(Longs { value: values, is_null: Lanes64::splat(false) });
    let quotient = high / power;
    let is_exact = (values + splat(EXACT_INTEGER as i64))
        .cast::<u64>()
        .simd_le(splat(2 * EXACT_INTEGER as u64));
    if (is_exact | values.simd_eq(splat(i64::NULL))).all() {
        return quotient;
    }
    let rest = quotient.mul_add(-power, high) + low;
    quotient + rest / power
}

/// The doubles closest to the quotients of decimals of any size by `power`, and
/// the lanes where they are known and where the decimals are NULL.
#[inline(always)]
fn quotients<T: Class>(values: Lanes<T>, power: f64, fuses: bool) -> (V<f64>, Lanes64, Lanes64) {
    let power = splat(power);
    let Small { value, is_known, is_null } = form::<T, _>(values);
    if !fuses || (is_known | is_null).all() {
        // the quotient of two exact doubles rounds once
        return (value / power, is_known, is_null);
    }
    let (quotient, is_known) = form::<T, Pairs>(values).quotient(power);
    (quotient, is_known, is_null)
}

/// The cast of a decimal to a DOUBLE.
fn to_double(cx: &mut Cx, args: &Args, out: &mut Vector) -> KernelResult<()> {
    let a = Operand::of(cx, args, 0)?;
    let scale = a.scale;
    let power = vectors::power(scale);
    let null = f64::from_bits(nulls::DOUBLE_BITS);
    let fuses = vectors::fuses(cx.tier);
    let width = args.get(0)?.width();
    in_class!(width, T => {
        let by_row = {
            #[inline(always)]
            move |[a]: [T; 1]| {
                Ok(if a.is_null() {
                    null
                } else {
                    double_of(a.i256(), scale)
                })
            }
        };
        if power.is_nan() {
            return compute_rows::<T, f64, 1>(cx, [a], out, by_row);
        }
        if width <= 8 && scale <= 18 && fuses {
            return compute_all::<i64, f64, 1>(
                cx,
                [a],
                out,
                #[inline(always)]
                move |[a]| {
                    let quotient = closest_doubles(a, splat(power));
                    a.simd_eq(splat(i64::NULL)).select(splat(null), quotient)
                },
            );
        }
        compute::<T, f64, 1>(
            cx,
            [a],
            out,
            #[inline(always)]
            move |[a]| {
                let (quotient, is_known, is_null) = quotients::<T>(a, power, fuses);
                (
                    is_null.select(splat(null), quotient),
                    (is_known | is_null).to_bitmask(),
                )
            },
            by_row,
        )
    })
}

/// The cast of a decimal to a FLOAT.
fn to_float(cx: &mut Cx, args: &Args, out: &mut Vector) -> KernelResult<()> {
    let a = Operand::of(cx, args, 0)?;
    let scale = a.scale;
    let power = vectors::power(scale);
    let null = f32::from_bits(nulls::FLOAT_BITS);
    let fuses = vectors::fuses(cx.tier);
    in_class!(args.get(0)?.width(), T => {
        let by_row = {
            #[inline(always)]
            move |[a]: [T; 1]| {
                Ok(if a.is_null() {
                    null
                } else {
                    float_of(a.i256(), scale)
                })
            }
        };
        if power.is_nan() {
            return compute_rows::<T, f32, 1>(cx, [a], out, by_row);
        }
        compute::<T, f32, 1>(
            cx,
            [a],
            out,
            #[inline(always)]
            move |[a]| {
                let (value, is_known, is_null) = quotients::<T>(a, power, fuses);
                // a DOUBLE half way between two floats can hide on which side
                // of the half the decimal lies
                let is_half =
                    (value.to_bits() & splat(HALF_FLOAT_MASK)).simd_eq(splat(HALF_FLOAT));
                // a decimal past the largest FLOAT is NULL
                let is_float = value.abs().simd_lt(splat(f32::MAX as f64));
                (
                    <f32 as Cell>::select(is_null, splat(null), value.cast()),
                    (is_known & is_float & !is_half | is_null).to_bitmask(),
                )
            },
            by_row,
        )
    })
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::allocator::TestAllocatorState;
    use crate::kernel::expr::tests::{fixed, state_on, values, Writer};
    use crate::kernel::simd::Tier;

    #[test]
    fn decimal128_near_i64_max_casts_to_exact_double() {
        let tas = TestAllocatorState::new();
        let cases: &[(i128, u32, u32, &str)] = &[
            (9_223_372_036_854_775_679, 19, 1, "922337203685477567.9"),
            (9_223_372_036_854_775_625, 19, 4, "922337203685477.5625"),
            (9_223_372_036_854_775_579, 19, 18, "9.223372036854775579"),
            (1, 20, 19, "0.0000000000000000001"),
        ];
        for &(unscaled, precision, scale, text) in cases {
            let expected: f64 = text.parse().unwrap();
            assert_eq!(
                double_of(I256::of_i128(unscaled), scale).to_bits(),
                expected.to_bits(),
                "{text}"
            );
            let ty = SqlType::decimal(precision, scale);
            let words: [u64; 2] = [(unscaled >> 64) as u64, unscaled as u64];
            let mut raw = [0u8; 16];
            raw[..8].copy_from_slice(&words[0].to_ne_bytes());
            raw[8..].copy_from_slice(&words[1].to_ne_bytes());

            // 1. Scalar constant DECIMAL128 -> DOUBLE (used to hit `a.width() <= 8`!).
            let mut w_scalar = Writer::default();
            let c = w_scalar.constant(ty, &raw);
            let cast = w_scalar.call("CAST", SqlType::DOUBLE, &[c]);
            w_scalar.root(cast);
            let mut s = state_on(&w_scalar, Tier::detect(), &tas);
            s.open().unwrap();
            // SAFETY: no column inputs.
            unsafe { s.evaluate(&[], 4) }.unwrap();
            let out = values::<f64>(&s.outputs()[0], 4);
            for &v in &out {
                assert_eq!(v.to_bits(), expected.to_bits(), "scalar {text}: got {v}");
            }

            // 2. Dense column DECIMAL128 -> DOUBLE.
            let mut w_col = Writer::default();
            let col = w_col.column(0, ty);
            let cast = w_col.call("CAST", SqlType::DOUBLE, &[col]);
            w_col.root(cast);
            let mut s = state_on(&w_col, Tier::detect(), &tas);
            s.open().unwrap();
            let col_data = [words; 8];
            // SAFETY: `col_data` outlives `evaluate`.
            unsafe { s.evaluate(&[fixed(ty, &col_data)], col_data.len()) }.unwrap();
            let out = values::<f64>(&s.outputs()[0], col_data.len());
            for &v in &out {
                assert_eq!(v.to_bits(), expected.to_bits(), "dense {text}: got {v}");
            }
        }
    }
}
