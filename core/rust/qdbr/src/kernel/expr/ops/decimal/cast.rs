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
use crate::kernel::expr::ops::blocks::{self, Lanes64, Words};
use crate::kernel::expr::ops::cast::{d2l, l2d};
use crate::kernel::expr::ops::kernels::{per_lane1, splat, ALL_LANES, V};
use crate::kernel::expr::ops::Family;
use crate::kernel::expr::registry::{Args, Conversion, Cx, Kernel, Mode, Op};
use crate::kernel::expr::types::{nulls, tag, SqlType};
use crate::kernel::expr::vector::Vector;
use std::simd::cmp::{SimdPartialEq, SimdPartialOrd};
use std::simd::num::{SimdFloat, SimdInt, SimdUint};
use std::simd::{Select, StdFloat};

use super::arith::{error, Message};
use super::float::{
    double_of, double_to_decimal, float_of, float_to_decimal, EXACT_INTEGER, EXACT_POWER,
    HALF_FLOAT, HALF_FLOAT_MASK, POW10_F64,
};
use super::operand::{
    digits_of, lanes1, reading, rows, storing, Cells, Class, Formula, Operand, Read, Stored,
    DIGITS_64, NULL,
};
use super::vectors::{self, all_small, run_known, small, Small, Vectors};
use super::wide::{div_pow10_u128, div_pow10_u64, pow10, pow10_u64, I256, MAX_DIGITS};

pub(in crate::kernel::expr::ops) const FAMILY: Family = Family::of_conversions(conversion);

/// A decimal casts but never converts implicitly: an operation that takes one
/// reads it at its own scale.
fn conversion(source: SqlType, conversion: Conversion) -> Option<Op> {
    let is_cast = match conversion.mode {
        Mode::Cast => true,
        Mode::Candidate => conversion.target.is_decimal(),
        Mode::Implicit | Mode::Compare | Mode::CompareOnce => false,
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
            tag::DOUBLE => Kernel::new("DECIMAL_OF_DOUBLE", of_double, true),
            tag::FLOAT => Kernel::new("DECIMAL_OF_FLOAT", of_float, true),
            _ => Kernel::new(
                "DECIMAL_OF_DECIMAL",
                of_decimal,
                !Rescale::of(source, target)?.is_exact,
            ),
        });
    }
    if !source.is_decimal() {
        return None;
    }
    let digits =
        source.decimal_precision() - source.decimal_scale().min(source.decimal_precision());
    // the integer digits every value of which the target holds
    let capacity = match target.tag() {
        tag::DOUBLE => return Some(Kernel::new("DOUBLE_OF_DECIMAL", to_double, false)),
        tag::FLOAT => return Some(Kernel::new("FLOAT_OF_DECIMAL", to_float, false)),
        tag::BYTE => 2,
        tag::SHORT => 4,
        tag::INT => 9,
        tag::LONG => 18,
        _ => return None,
    };
    let can_fail = digits > capacity || source.decimal_scale() >= MAX_DIGITS;
    Some(Kernel::new("INTEGER_OF_DECIMAL", to_integer, can_fail))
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
    /// `self`, not NULL, rescaled, or `None` when it has a digit to remove
    /// that is not zero, or too many digits.
    fn rescaled(self, by: Rescale) -> Option<Self>;
}

impl Rescaled for i64 {
    #[inline(always)]
    fn rescaled(self, by: Rescale) -> Option<Self> {
        let magnitude = self.unsigned_abs();
        if by.down == 0 {
            return (magnitude < pow10_u64(by.digits))
                .then(|| self.wrapping_mul(pow10_u64(by.up) as i64));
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

/// A rescale of the 64-bit class by appending zeros.
#[derive(Copy, Clone)]
struct Raise<const IS_SCALED: bool> {
    power: i64,
    /// The largest magnitude that fits the target.
    limit: i64,
    route: Route,
}

impl<const IS_SCALED: bool> Formula<1> for Raise<IS_SCALED> {
    type R = i64;

    #[inline(always)]
    fn apply(self, [a]: [V<i64>; 1]) -> (V<i64>, u64) {
        let is_null = a.simd_eq(splat(NULL));
        // the magnitude of NULL wraps to NULL, below any limit
        let fits = a.abs().simd_le(splat(self.limit));
        let value = if IS_SCALED {
            is_null.select(a, a * splat(self.power))
        } else {
            a
        };
        (value, fits.to_bitmask())
    }

    fn error(self, [a]: [i64; 1]) -> RowError {
        self.route.error(I256::of(a as i128))
    }
}

/// The formula of a rescale of small decimals.
#[inline(always)]
fn rescale_small<S: Stored>(by: Rescale) -> impl Fn([Small; 1]) -> (S::Lanes, u64) + Copy {
    let (up, down) = (vectors::power(by.up), vectors::power(by.down));
    let limit = limit_of(by.digits);
    #[inline(always)]
    move |[a]| {
        let value = a.value / splat(down);
        let is_known =
            a.is_known & value.trunc().simd_eq(value) & value.abs().simd_lt(splat(limit));
        vectors::stored::<S>(value * splat(up), is_known, a.is_null)
    }
}

/// `10^digits` for a comparison with an integer below [`EXACT_INTEGER`], which
/// is less than any power that is no DOUBLE.
fn limit_of(digits: u32) -> f64 {
    POW10_F64
        .get(digits as usize)
        .copied()
        .unwrap_or(f64::INFINITY)
}

/// A rescale of the 64-bit class by removing digits.
#[derive(Copy, Clone)]
struct Lower {
    by: Rescale,
    route: Route,
}

impl Formula<1> for Lower {
    type R = i64;

    #[inline(always)]
    fn apply(self, [a]: [V<i64>; 1]) -> (V<i64>, u64) {
        if let Some(value) = all_small(a, rescale_small::<i64>(self.by)) {
            return (value, ALL_LANES);
        }
        let is_null = a.simd_eq(splat(NULL));
        let value = per_lane1(a, |a: i64| a.rescaled(self.by).unwrap_or(NULL));
        let ok = is_null | value.simd_ne(splat(NULL));
        (is_null.select(a, value), ok.to_bitmask())
    }

    fn error(self, [a]: [i64; 1]) -> RowError {
        self.route.error(I256::of(a as i128))
    }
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
    let route = Route { from, to, is_candidate: mode == Mode::Candidate };
    let from_width = args.get(0)?.width();
    let width = from_width.max(out.width());
    let can_fail = !by.is_exact;
    // whether 64 bits hold every value that fits, at the scale of the target
    let is_long = width <= 8
        || by.up == 0
        || digits_of_source(from).is_some_and(|(digits, _)| digits + by.up <= DIGITS_64);
    if from_width <= 8 && is_long {
        // 19 digits hold every LONG
        let by = Rescale { digits: by.digits.min(19), ..by };
        if by.down > 0 {
            return lanes1(cx, a, out, can_fail, Lower { by, route });
        }
        let limit = if by.digits < 19 {
            pow10_u64(by.digits) as i64 - 1
        } else {
            i64::MAX
        };
        let power = pow10_u64(by.up) as i64;
        return if by.up > 0 {
            lanes1(cx, a, out, can_fail, Raise::<true> { power, limit, route })
        } else {
            lanes1(cx, a, out, can_fail, Raise::<false> { power, limit, route })
        };
    }
    let is_scalar = a.is_scalar();
    if from_width <= 8 && by.down == 0 && by.up <= DIGITS_64 {
        // 128 bits hold the product of two longs
        let power = pow10_u64(by.up) as i64;
        let limit = pow10_u64(by.digits.min(19));
        return storing!(out.width(), S => reading!(a, i64, [W64], |a| {
            rows::<S>(cx, out, is_scalar, |row| {
                let a: i64 = a.read(row);
                if a.is_null() {
                    return Ok(S::of(a));
                }
                if a.unsigned_abs() >= limit {
                    return Err(route.error(a.i256()));
                }
                Ok(S::of(a as i128 * power as i128))
            })
        }));
    }
    /// The value `a` rescaled, as the target stores it.
    #[inline(always)]
    fn rescaled<T: Rescaled, S: Stored>(a: T, by: Rescale, route: Route) -> Result<S, RowError> {
        if a.is_null() {
            return Ok(S::of(a));
        }
        match a.rescaled(by) {
            Some(value) => Ok(S::of(value)),
            None => Err(route.error(a.i256())),
        }
    }
    macro_rules! wide {
        ($t:ty, $w:literal, [$($cells:ident),*]) => {
            storing!(out.width(), S => {
                let by_row = |row: usize| rescaled::<$t, S>(a.cells.at(row), by, route);
                let is_done = if by.up | by.down > 0 {
                    small::<S, 1>(cx, [a], out, rescale_small::<S>(by), by_row)?
                } else {
                    let limit = Vectors::<Words<$w>>::same(I256::pow10(by.digits));
                    run_known::<_, S, 1>(
                        cx,
                        [Vectors::<Words<$w>>::of(&a)?],
                        out,
                        #[inline(always)]
                        |[a]| {
                            let (fits, _) = vectors::compare(vectors::magnitude(a), limit);
                            (S::of_words(a), fits.to_bitmask())
                        },
                        by_row,
                    )?
                };
                if is_done {
                    return Ok(());
                }
                reading!(a, $t, [$($cells),*], |a| {
                    rows(cx, out, is_scalar, |row| rescaled::<$t, S>(a.read(row), by, route))
                })
            })
        };
    }
    if width == 16 {
        wide!(i128, 2, [W64, W128])
    } else {
        wide!(I256, 4, [W128, W256])
    }
}

/// The range of an integer type, and its NULL.
fn range_of(ty: SqlType) -> KernelResult<(i64, i64, i64)> {
    Ok(match ty.tag() {
        tag::BYTE => (i8::MIN as i64, i8::MAX as i64, 0),
        tag::SHORT => (i16::MIN as i64, i16::MAX as i64, 0),
        tag::INT => (i32::MIN as i64, i32::MAX as i64, nulls::INT as i64),
        tag::LONG => (i64::MIN, i64::MAX, nulls::LONG),
        _ => return Err(KernelError::invalid(format!("{ty} is no integer"))),
    })
}

/// An integer that truncates a decimal.
trait Truncated: Class {
    /// `self`, not NULL, without its `scale` last digits, or `None` past the
    /// 64 bits of any integer.
    fn truncated(self, scale: u32) -> Result<Option<i64>, RowError>;
}

impl Truncated for i64 {
    #[inline(always)]
    fn truncated(self, scale: u32) -> Result<Option<i64>, RowError> {
        let quotient = div_pow10_u64(self.unsigned_abs(), scale) as i64;
        Ok(Some(if self < 0 { -quotient } else { quotient }))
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

/// The cast of a decimal to an integer type.
#[derive(Copy, Clone)]
struct ToInteger {
    scale: u32,
    /// The range of the type, and its NULL.
    min: i64,
    max: i64,
    null: i64,
    from: SqlType,
    to: SqlType,
}

impl ToInteger {
    #[inline(always)]
    fn of<T: Truncated>(self, a: T) -> Result<i64, RowError> {
        if a.is_null() {
            return Ok(self.null);
        }
        match a.truncated(self.scale)? {
            Some(value) if value >= self.min && value <= self.max => Ok(value),
            _ => Err(inconvertible(a.i256(), self.from, self.to)),
        }
    }

    /// The formula of the cast of small decimals to an INT or a LONG, whose
    /// NULLs are those of decimals.
    #[inline(always)]
    fn small<S: Stored>(self) -> impl Fn([Small; 1]) -> (S::Lanes, u64) + Copy {
        let power = vectors::power(self.scale);
        let (min, max) = (self.min as f64, self.max as f64);
        #[inline(always)]
        move |[a]| {
            let value = (a.value / splat(power)).trunc();
            let fits = value.simd_ge(splat(min)) & value.simd_le(splat(max));
            vectors::stored::<S>(value, a.is_known & fits, a.is_null)
        }
    }
}

/// The cast of the 64-bit class to an INT or a LONG.
impl Formula<1> for ToInteger {
    type R = i64;

    #[inline(always)]
    fn apply(self, [a]: [V<i64>; 1]) -> (V<i64>, u64) {
        if let Some(value) = all_small(a, self.small::<i64>()) {
            return (value, ALL_LANES);
        }
        let is_null = a.simd_eq(splat(NULL));
        let value = per_lane1(a, |a: i64| {
            let quotient = div_pow10_u64(a.unsigned_abs(), self.scale) as i64;
            // NULL without a scale stays the smallest value
            if a < 0 {
                quotient.wrapping_neg()
            } else {
                quotient
            }
        });
        let fits = value.simd_ge(splat(self.min)) & value.simd_le(splat(self.max));
        (is_null.select(a, value), (fits | is_null).to_bitmask())
    }

    fn error(self, [a]: [i64; 1]) -> RowError {
        inconvertible(I256::of(a as i128), self.from, self.to)
    }
}

/// The cast of a decimal to BYTE, SHORT, INT or LONG.
fn to_integer(cx: &mut Cx, args: &Args, out: &mut Vector) -> KernelResult<()> {
    let a = Operand::of(cx, args, 0)?;
    let (from, to) = (args.ty(0)?, cx.ty);
    let (min, max, null) = range_of(to)?;
    let cast = ToInteger { scale: a.scale, min, max, null, from, to };
    let is_scalar = a.is_scalar();
    if matches!(to.tag(), tag::INT | tag::LONG) {
        if from.fixed_width() <= Some(8) {
            return lanes1(cx, a, out, true, cast);
        }
        let is_done = storing!(out.width(), S => {
            small::<S, 1>(cx, [a], out, cast.small::<S>(), |row| {
                Ok(S::of(cast.of::<I256>(a.cells.at(row))?))
            })
        })?;
        if is_done {
            return Ok(());
        }
    }
    macro_rules! by_row {
        ($t:ty, [$cells:ident]) => {{
            macro_rules! into {
                ($s:ty) => {
                    reading!(a, $t, [$cells], |a| rows::<$s>(cx, out, is_scalar, |row| {
                        Ok(cast.of::<$t>(a.read(row))? as $s)
                    }))
                };
            }
            match to.tag() {
                tag::BYTE => into!(i8),
                tag::SHORT => into!(i16),
                tag::INT => into!(i32),
                _ => into!(i64),
            }
        }};
    }
    match from.tag() {
        tag::DECIMAL256 => by_row!(I256, [W256]),
        tag::DECIMAL128 => by_row!(i128, [W128]),
        _ => by_row!(i64, [W64]),
    }
}

/// The bits of a DOUBLE whose decimal the 64-bit class holds.
#[derive(Copy, Clone)]
struct OfDouble {
    /// `10^scale`, exactly.
    power: f64,
    scale: u32,
    /// The values below it fit the target.
    limit: i64,
    to: SqlType,
}

impl Formula<1> for OfDouble {
    type R = i64;

    #[inline(always)]
    fn apply(self, [bits]: [V<i64>; 1]) -> (V<i64>, u64) {
        let value = V::<f64>::from_bits(bits.cast::<u64>());
        let is_finite = value.is_finite();
        let (decimal, known) = shortest_of_doubles(value, self.power);
        // the lanes past 2^53 are unknown
        let mut decimal = d2l(decimal);
        let is_unknown = is_finite & !known;
        if is_unknown.any() {
            let slow = per_lane1(value, |value: f64| {
                double_to_decimal(value, self.scale)
                    .and_then(|decimal| decimal.narrow())
                    .and_then(|decimal| i64::try_from(decimal).ok())
                    .unwrap_or(i64::MAX)
            });
            decimal = is_unknown.select(slow, decimal);
        }
        let fits = decimal.abs().simd_lt(splat(self.limit)) | !is_finite;
        (is_finite.select(decimal, splat(NULL)), fits.to_bitmask())
    }

    fn error(self, [bits]: [i64; 1]) -> RowError {
        inconvertible_double(bits, self.to)
    }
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
        |nearest| (nearest / splat(power)).simd_eq(value),
        DOUBLE_DIGITS,
    )
}

/// The decimals `value` as `S` stores them, NULL where the number `is_null`,
/// and the bits of the lanes that are known and below `limit`.
#[inline(always)]
fn stored_below<S: Stored>(
    (value, is_known): (V<f64>, Lanes64),
    limit: f64,
    is_null: Lanes64,
) -> (S::Lanes, u64) {
    let fits = is_known & value.abs().simd_lt(splat(limit)) | is_null;
    let values = is_null.select(splat(NULL), d2l(value));
    (S::of_longs(values), fits.to_bitmask())
}

#[cold]
fn inconvertible_double(bits: i64, to: SqlType) -> RowError {
    RowError::new(
        ErrorKind::InconvertibleDouble,
        [bits, SqlType::DOUBLE.code() as i64, to.code() as i64],
    )
}

/// The cast of a DOUBLE to a decimal.
fn of_double(cx: &mut Cx, args: &Args, out: &mut Vector) -> KernelResult<()> {
    let to = cx.ty;
    let vector = args.get(0)?;
    let is_scalar = vector.is_scalar();
    let (precision, scale) = (to.decimal_precision(), to.decimal_scale());
    if out.width() <= 8 && scale <= EXACT_POWER {
        let cells = if is_scalar {
            Cells::Same(I256::of(vector.first::<i64>()? as i128))
        } else {
            Cells::W64(vector.values()?)
        };
        let formula = OfDouble {
            power: POW10_F64[scale as usize % POW10_F64.len()],
            scale,
            limit: pow10_u64(precision) as i64,
            to,
        };
        return lanes1(cx, Operand { cells, scale: 0 }, out, true, formula);
    }
    let values = vector.values::<f64>()?;
    let (power, limit) = (vectors::power(scale), limit_of(precision));
    let doubles = [blocks::Operand::<f64>::of(vector, cx.rows)?];
    storing!(out.width(), S => {
        let by_row = |row: usize| {
            let value = values.get(row).copied().unwrap_or(f64::NAN);
            if !value.is_finite() {
                return Ok(S::of(I256::NULL));
            }
            match double_to_decimal(value, scale) {
                Some(decimal) if decimal.magnitude() < pow10(precision) => Ok(S::of(decimal)),
                _ => Err(inconvertible_double(value.to_bits() as i64, to)),
            }
        };
        let is_done = run_known::<_, S, 1>(
            cx,
            doubles,
            out,
            #[inline(always)]
            |[value]| {
                let decimals = shortest_of_doubles(value, power);
                stored_below::<S>(decimals, limit, !value.is_finite())
            },
            by_row,
        )?;
        if is_done {
            return Ok(());
        }
        rows(cx, out, is_scalar, by_row)
    })
}

/// The cast of a FLOAT to a decimal.
fn of_float(cx: &mut Cx, args: &Args, out: &mut Vector) -> KernelResult<()> {
    let to = cx.ty;
    let vector = args.get(0)?;
    let is_scalar = vector.is_scalar();
    let (precision, scale) = (to.decimal_precision(), to.decimal_scale());
    let values = vector.values::<f32>()?;
    // 10^10 is the largest power of ten that is exactly a FLOAT
    let power = vectors::power(if scale <= 10 { scale } else { u32::MAX });
    let limit = limit_of(precision);
    let floats = [blocks::Operand::<f32>::of(vector, cx.rows)?];
    storing!(out.width(), S => {
        let by_row = |row: usize| {
            let value = values.get(row).copied().unwrap_or(f32::NAN);
            if !value.is_finite() {
                return Ok(S::of(I256::NULL));
            }
            match float_to_decimal(value, scale) {
                Some(decimal) if decimal.magnitude() < pow10(precision) => Ok(S::of(decimal)),
                _ => Err(RowError::new(
                    ErrorKind::InconvertibleFloat,
                    [
                        value.to_bits() as i32 as i64,
                        SqlType::FLOAT.code() as i64,
                        to.code() as i64,
                    ],
                )),
            }
        };
        let is_done = run_known::<_, S, 1>(
            cx,
            floats,
            out,
            #[inline(always)]
            |[value]| {
                let decimals = shortest_decimals(
                    value.cast::<f64>() * splat(power),
                    #[inline(always)]
                    |nearest| {
                        let quotient = nearest.cast::<f32>() / splat(power as f32);
                        quotient.simd_eq(value).cast()
                    },
                    FLOAT_DIGITS,
                );
                stored_below::<S>(decimals, limit, !value.is_finite().cast())
            },
            by_row,
        )?;
        if is_done {
            return Ok(());
        }
        rows(cx, out, is_scalar, by_row)
    })
}

/// The bits of the DOUBLE closest to a decimal of the 64-bit class, whose
/// scale has an exact power of ten.
#[derive(Copy, Clone)]
struct ToDouble {
    power: f64,
    scale: u32,
}

impl Formula<1> for ToDouble {
    type R = i64;

    #[inline(always)]
    fn apply(self, [a]: [V<i64>; 1]) -> (V<i64>, u64) {
        let is_null = a.simd_eq(splat(NULL));
        // the quotient of two exact doubles rounds once
        let is_exact = a.abs().simd_le(splat(EXACT_INTEGER as i64)) & !is_null;
        let mut value = l2d(a) / splat(self.power);
        let is_unknown = !is_exact & !is_null;
        if is_unknown.any() {
            let slow = per_lane1(a, |a: i64| double_of(I256::of(a as i128), self.scale));
            value = is_unknown.select(slow, value);
        }
        let value = is_null.select(splat(f64::from_bits(nulls::DOUBLE_BITS)), value);
        (value.to_bits().cast::<i64>(), ALL_LANES)
    }
}

/// The cast of a decimal to a DOUBLE.
fn to_double(cx: &mut Cx, args: &Args, out: &mut Vector) -> KernelResult<()> {
    let a = Operand::of(cx, args, 0)?;
    let (is_scalar, scale) = (a.is_scalar(), a.scale);
    if args.get(0)?.width() <= 8 && scale <= EXACT_POWER {
        let power = POW10_F64[scale as usize % POW10_F64.len()];
        return lanes1(cx, a, out, false, ToDouble { power, scale });
    }
    let by_row = |row: usize| {
        let a: I256 = a.cells.at(row);
        Ok(if a.is_null() {
            f64::from_bits(nulls::DOUBLE_BITS)
        } else {
            double_of(a, scale)
        })
    };
    let power = vectors::power(scale);
    let is_done = small::<f64, 1>(
        cx,
        [a],
        out,
        #[inline(always)]
        |[a]| {
            // the quotient of two exact doubles rounds once
            let value = a.value / splat(power);
            let is_known = a.is_known & vectors::is_exact(value) | a.is_null;
            let null = splat(f64::from_bits(nulls::DOUBLE_BITS));
            (a.is_null.select(null, value), is_known.to_bitmask())
        },
        by_row,
    )?;
    if is_done {
        return Ok(());
    }
    rows::<f64>(cx, out, is_scalar, by_row)
}

/// The cast of a decimal to a FLOAT.
fn to_float(cx: &mut Cx, args: &Args, out: &mut Vector) -> KernelResult<()> {
    let a = Operand::of(cx, args, 0)?;
    let (is_scalar, scale) = (a.is_scalar(), a.scale);
    let by_row = |row: usize| {
        let a: I256 = a.cells.at(row);
        Ok(if a.is_null() {
            f32::from_bits(nulls::FLOAT_BITS)
        } else {
            float_of(a, scale)
        })
    };
    let power = vectors::power(scale);
    let is_done = small::<f32, 1>(
        cx,
        [a],
        out,
        #[inline(always)]
        |[a]| {
            let value = a.value / splat(power);
            // a DOUBLE half way between two floats can hide on which side of
            // the half the decimal lies
            let is_half = (value.to_bits() & splat(HALF_FLOAT_MASK)).simd_eq(splat(HALF_FLOAT));
            let is_known = a.is_known & vectors::is_exact(value) & !is_half | a.is_null;
            let null = splat(f32::from_bits(nulls::FLOAT_BITS));
            (
                a.is_null.cast::<i32>().select(null, value.cast()),
                is_known.to_bitmask(),
            )
        },
        by_row,
    )?;
    if is_done {
        return Ok(());
    }
    rows::<f32>(cx, out, is_scalar, by_row)
}
