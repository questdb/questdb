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
//! CEIL, FLOOR and the roundings of a decimal to a number of decimal places:
//! the transformers of `RoundDecimalFunctionFactory`.
//!
//! Rounding to `d` places a decimal of scale `s` removes its `s - d` last
//! digits. The result has the scale `d`, or 0 for a negative `d`, when `d` is
//! constant, and the scale `s` when it is not, so the rounded digits multiply
//! by a power of ten where the result still has some of the places removed.

use crate::allocator::AcVec;
use crate::kernel::error::KernelResult;
use crate::kernel::expr::errors::{ErrorKind, RowError};
use crate::kernel::expr::ops::kernels::{per_lane1, splat, ALL_LANES, V};
use crate::kernel::expr::ops::{convert_arg, Family};
use crate::kernel::expr::program::{flags, Context, RawInstr};
use crate::kernel::expr::registry::{Args, Conversion, Cx, Kernel, KernelFn, Mode, Op};
use crate::kernel::expr::rows::keep_present;
use crate::kernel::expr::types::{nulls, tag, SqlType};
use crate::kernel::expr::vector::Vector;
use std::cmp::Ordering;
use std::simd::cmp::SimdPartialEq;
use std::simd::num::SimdFloat;
use std::simd::{Select, StdFloat};

use super::arith::{error, Message};
use super::guarded;
use super::operand::{lanes1, reading, rows, storing, Class, Formula, Operand, Read, Stored, NULL};
use super::vectors::{self, all_small, small, Small};
use super::wide::{
    compare_half, div_pow10_u128, div_pow10_u64, pow10, pow10_u64, I256, MAX_DIGITS, U256,
};

/// The modes of Java's `RoundingMode`.
const HALF_UP: u8 = 0;
const HALF_EVEN: u8 = 1;
const DOWN: u8 = 2;
const UP: u8 = 3;
const CEILING: u8 = 4;
const FLOOR: u8 = 5;

pub(in crate::kernel::expr::ops) const FAMILY: Family = Family::new(resolve);

fn resolve(
    raw: &RawInstr,
    cx: &Context,
    conversions: &mut AcVec<Option<Conversion>>,
) -> KernelResult<Option<Op>> {
    let (name, constant, dynamic, mode): (_, KernelFn, KernelFn, u8) = match raw.name {
        "CEIL_DECIMAL" => (
            "CEIL_DECIMAL",
            to_constant::<CEILING>,
            to_dynamic::<CEILING>,
            CEILING,
        ),
        "FLOOR_DECIMAL" => (
            "FLOOR_DECIMAL",
            to_constant::<FLOOR>,
            to_dynamic::<FLOOR>,
            FLOOR,
        ),
        "ROUND_DECIMAL" => (
            "ROUND_DECIMAL",
            to_constant::<HALF_UP>,
            to_dynamic::<HALF_UP>,
            HALF_UP,
        ),
        "ROUND_DOWN_DECIMAL" => (
            "ROUND_DOWN_DECIMAL",
            to_constant::<DOWN>,
            to_dynamic::<DOWN>,
            DOWN,
        ),
        "ROUND_HALF_EVEN_DECIMAL" => (
            "ROUND_HALF_EVEN_DECIMAL",
            to_constant::<HALF_EVEN>,
            to_dynamic::<HALF_EVEN>,
            HALF_EVEN,
        ),
        "ROUND_UP_DECIMAL" => ("ROUND_UP_DECIMAL", to_constant::<UP>, to_dynamic::<UP>, UP),
        _ => return Ok(None),
    };
    if !raw.ty.is_decimal() || raw.args.is_empty() || raw.args.len() > 2 {
        return Ok(None);
    }
    let from = cx.arg_type(raw, 0)?;
    if !from.is_decimal() {
        return Ok(None);
    }
    // a value rounded away from zero past its integer digits, and one of the
    // most digits, can have more digits than any type
    let is_away = matches!(mode, UP | CEILING | FLOOR);
    let can_fail = is_away || from.decimal_precision() == MAX_DIGITS;
    if raw.args.len() == 1 {
        return Ok(Some(Op::Kernel(Kernel::new(name, constant, can_fail))));
    }
    let places = cx.arg(raw, 1)?;
    let is_constant = places.flags & flags::CONSTANT != 0;
    convert_arg(raw, cx, 1, SqlType::INT, Mode::Implicit, conversions)?;
    Ok(Some(if is_constant {
        // a constant NULL leaves the value unread
        let kernel = Kernel::new(name, constant, can_fail);
        let guard = keep_present::<{ SqlType::INT.code() }>;
        Op::Guarded { kernel, first: 1, guard }
    } else {
        guarded(Kernel::new(name, dynamic, can_fail), from)?
    }))
}

/// How a value rounds: whether its digits past the last one kept, `rest` in
/// units where `half` compares it to half of that last digit, raise the
/// magnitude.
#[inline(always)]
fn is_raised<const MODE: u8>(
    is_negative: bool,
    is_exact: bool,
    is_odd: bool,
    half: Ordering,
) -> bool {
    match MODE {
        HALF_UP => half.is_ge(),
        HALF_EVEN => half.is_gt() || half.is_eq() && is_odd,
        DOWN => false,
        UP => !is_exact,
        CEILING => !is_exact && !is_negative,
        _ => !is_exact && is_negative,
    }
}

/// A rounding: the digits it removes, and those it puts back as zeros.
#[derive(Copy, Clone, Debug)]
enum Plan {
    /// Remove `remove` digits, then append `append` zeros.
    Digits { remove: u32, append: u32 },
    /// Every digit is past the last one kept: a value rounds to zero, or away
    /// from it past the digits of any type.
    PastDigits,
}

impl Plan {
    /// The rounding of a decimal of type `from` to `places`; the result has
    /// `from`'s scale when `is_dynamic`, else the scale of the places.
    #[inline(always)]
    fn of(from: SqlType, places: i32, is_dynamic: bool) -> Self {
        let scale = from.decimal_scale() as i64;
        let places = places as i64;
        let remove = scale - places;
        if remove <= 0 {
            return Plan::Digits { remove: 0, append: 0 };
        }
        if remove > from.decimal_precision() as i64 && places < 0 {
            return Plan::PastDigits;
        }
        let append = if is_dynamic { remove } else { -places.min(0) };
        Plan::Digits { remove: remove as u32, append: append as u32 }
    }
}

/// An integer that rounds a decimal.
trait Round: Class {
    /// `self`, not NULL, rounded by `remove` and `append` digits; `to` is the
    /// type of the result, which a value of the most digits can overflow.
    fn round<const MODE: u8>(self, remove: u32, append: u32, to: SqlType)
        -> Result<Self, RowError>;
}

impl Round for i64 {
    #[inline(always)]
    fn round<const MODE: u8>(self, remove: u32, append: u32, _: SqlType) -> Result<Self, RowError> {
        let magnitude = self.unsigned_abs();
        let power = pow10_u64(remove);
        let quotient = div_pow10_u64(magnitude, remove);
        // at most 10^18: twice the remainder fits
        let rest = magnitude.wrapping_sub(quotient.wrapping_mul(power));
        let half = rest.wrapping_mul(2).cmp(&power);
        let up = remove > 0 && is_raised::<MODE>(self < 0, rest == 0, quotient & 1 != 0, half);
        let rounded = quotient
            .wrapping_add(up as u64)
            .wrapping_mul(pow10_u64(append)) as i64;
        Ok(if self < 0 {
            rounded.wrapping_neg()
        } else {
            rounded
        })
    }
}

impl Round for i128 {
    #[inline(always)]
    fn round<const MODE: u8>(self, remove: u32, append: u32, _: SqlType) -> Result<Self, RowError> {
        let magnitude = self.unsigned_abs();
        let power = pow10(remove).lo;
        let quotient = div_pow10_u128(magnitude, remove);
        // at most 10^38, whose double fits
        let rest = magnitude.wrapping_sub(quotient.wrapping_mul(power));
        let half = rest.wrapping_mul(2).cmp(&power);
        let up = remove > 0 && is_raised::<MODE>(self < 0, rest == 0, quotient & 1 != 0, half);
        let rounded = quotient
            .wrapping_add(up as u128)
            .wrapping_mul(pow10(append).lo) as i128;
        Ok(if self < 0 {
            rounded.wrapping_neg()
        } else {
            rounded
        })
    }
}

impl Round for I256 {
    #[inline(always)]
    fn round<const MODE: u8>(
        self,
        remove: u32,
        append: u32,
        to: SqlType,
    ) -> Result<Self, RowError> {
        if remove == 0 || self.is_zero() {
            return Ok(self);
        }
        if remove >= MAX_DIGITS {
            // Java lets the exception of the division through
            return Err(error(0, Message::DivisionScale, 0));
        }
        let magnitude = self.magnitude();
        let power = pow10(remove);
        let quotient = magnitude.div_pow10(remove);
        let rest = magnitude.wrapping_sub(quotient.wrapping_mul(power));
        let up = is_raised::<MODE>(
            self.is_negative(),
            rest.is_zero(),
            quotient.is_odd(),
            compare_half(rest, power),
        );
        let rounded = quotient.wrapping_add(U256::of(up as u128));
        if append == 0 || rounded.is_zero() {
            return Ok(rounded.signed(self.is_negative()));
        }
        if append >= MAX_DIGITS || rounded >= pow10(MAX_DIGITS - append) {
            return Err(overflow(to));
        }
        Ok(rounded
            .wrapping_mul(pow10(append))
            .signed(self.is_negative()))
    }
}

/// The failure of a rounding whose result has more digits than its type.
#[cold]
fn overflow(to: SqlType) -> RowError {
    RowError::new(ErrorKind::DecimalRounding, [to.code() as i64])
}

/// `value`, not NULL, rounded by `plan`.
#[inline(always)]
fn round<const MODE: u8, T: Round>(value: T, plan: Plan, to: SqlType) -> Result<T, RowError> {
    match plan {
        Plan::Digits { remove, append } => value.round::<MODE>(remove, append, to),
        Plan::PastDigits => {
            let zero = T::of_i64(0);
            let is_away = match MODE {
                UP => value != zero,
                CEILING => value > zero,
                FLOOR => value < zero,
                _ => false,
            };
            if is_away {
                Err(overflow(to))
            } else {
                Ok(zero)
            }
        }
    }
}

/// The formula of a rounding of small decimals by `plan`, which leaves the
/// rows of [`Plan::PastDigits`].
#[inline(always)]
fn round_small<const MODE: u8, S: Stored>(
    plan: Plan,
) -> impl Fn([Small; 1]) -> (S::Lanes, u64) + Copy {
    let (remove, append) = match plan {
        Plan::Digits { remove, append } => (vectors::power(remove), vectors::power(append)),
        Plan::PastDigits => (f64::NAN, f64::NAN),
    };
    #[inline(always)]
    move |[a]| {
        let quotient = a.value / splat(remove);
        let rounded = match MODE {
            HALF_UP => quotient.round(),
            HALF_EVEN => quotient.round_ties_even(),
            DOWN => quotient.trunc(),
            UP => quotient.abs().ceil().copysign(quotient),
            CEILING => quotient.ceil(),
            _ => quotient.floor(),
        };
        vectors::stored::<S>(rounded * splat(append), a.is_known, a.is_null)
    }
}

/// A rounding of the 64-bit class to the places of every row.
#[derive(Copy, Clone)]
struct RoundTo<const MODE: u8> {
    plan: Plan,
    to: SqlType,
}

impl<const MODE: u8> Formula<1> for RoundTo<MODE> {
    type R = i64;

    #[inline(always)]
    fn apply(self, [a]: [V<i64>; 1]) -> (V<i64>, u64) {
        if let Some(value) = all_small(a, round_small::<MODE, i64>(self.plan)) {
            return (value, ALL_LANES);
        }
        let is_null = a.simd_eq(splat(NULL));
        // no instruction set multiplies 64-bit integers into 128 bits
        let value = per_lane1(a, |a: i64| {
            round::<MODE, _>(a, self.plan, self.to).unwrap_or(NULL)
        });
        // only a value past the digits fails, and no rounded value is NULL
        let ok = match self.plan {
            Plan::Digits { .. } => ALL_LANES,
            Plan::PastDigits => (is_null | value.simd_ne(splat(NULL))).to_bitmask(),
        };
        (is_null.select(a, value), ok)
    }

    fn error(self, _: [i64; 1]) -> RowError {
        overflow(self.to)
    }
}

fn to_constant<const MODE: u8>(cx: &mut Cx, args: &Args, out: &mut Vector) -> KernelResult<()> {
    let a = Operand::of(cx, args, 0)?;
    let (from, to) = (args.ty(0)?, cx.ty);
    let places = if args.len() > 1 {
        args.get(1)?.first::<i32>()?
    } else {
        0
    };
    if places == nulls::INT {
        return storing!(out.width(), S => out.set_scalar(S::of(NULL)));
    }
    let plan = Plan::of(from, places, false);
    let is_scalar = a.is_scalar();
    if from.fixed_width() <= Some(8) && out.width() <= 8 {
        let can_fail = matches!(plan, Plan::PastDigits);
        return lanes1(cx, a, out, can_fail, RoundTo::<MODE> { plan, to });
    }
    /// The value `a` rounded by `plan`, as the result stores it.
    #[inline(always)]
    fn rounded<const MODE: u8, T: Round, S: Stored>(
        a: T,
        plan: Plan,
        to: SqlType,
    ) -> Result<S, RowError> {
        if a.is_null() {
            return Ok(S::of(a));
        }
        Ok(S::of(round::<MODE, _>(a, plan, to)?))
    }
    macro_rules! wide {
        ($t:ty, [$cells:ident]) => {
            storing!(out.width(), S => {
                let is_done = small::<S, 1>(cx, [a], out, round_small::<MODE, S>(plan), |row| {
                    rounded::<MODE, $t, S>(a.cells.at(row), plan, to)
                })?;
                if is_done {
                    return Ok(());
                }
                reading!(a, $t, [$cells], |a| {
                    rows(cx, out, is_scalar, |row| {
                        rounded::<MODE, $t, S>(a.read(row), plan, to)
                    })
                })
            })
        };
    }
    match from.tag() {
        tag::DECIMAL256 => wide!(I256, [W256]),
        tag::DECIMAL128 => wide!(i128, [W128]),
        _ => wide!(i64, [W64]),
    }
}

fn to_dynamic<const MODE: u8>(cx: &mut Cx, args: &Args, out: &mut Vector) -> KernelResult<()> {
    let a = Operand::of(cx, args, 0)?;
    let (from, to) = (args.ty(0)?, cx.ty);
    let vector = args.get(1)?;
    let places = vector.values::<i32>()?;
    let is_same = vector.is_scalar();
    let is_scalar = a.is_scalar() && is_same;
    macro_rules! wide {
        ($t:ty, [$cells:ident]) => {
            storing!(out.width(), S => reading!(a, $t, [$cells], |a| {
                rows(cx, out, is_scalar, |row| {
                    let a: $t = a.read(row);
                    let places = places
                        .get(if is_same { 0 } else { row })
                        .copied()
                        .unwrap_or(nulls::INT);
                    if a.is_null() || places == nulls::INT {
                        return Ok(S::of(<$t>::NULL));
                    }
                    let plan = Plan::of(from, places, true);
                    Ok(S::of(round::<MODE, _>(a, plan, to)?))
                })
            }))
        };
    }
    match from.tag() {
        tag::DECIMAL256 => wide!(I256, [W256]),
        tag::DECIMAL128 => wide!(i128, [W128]),
        _ => wide!(i64, [W64]),
    }
}
