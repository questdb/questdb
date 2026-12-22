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
//! The comparisons of decimals, and of decimals with integers, at the larger
//! of their scales.
//!
//! A comparison never fails: an operand that has no room at the larger scale
//! is further from zero than any operand that does.

use crate::allocator::AcVec;
use crate::kernel::error::{KernelError, KernelResult};
use crate::kernel::expr::ops::blocks::{Lanes64, Words};
use crate::kernel::expr::ops::kernels::{boolean, splat, ALL_LANES, LANES, V};
use crate::kernel::expr::ops::Family;
use crate::kernel::expr::program::{flags, Context, RawInstr};
use crate::kernel::expr::registry::{Args, Conversion, Cx, Kernel, KernelFn, Op};
use crate::kernel::expr::types::tag;
use crate::kernel::expr::vector::Vector;
use std::cmp::Ordering;
use std::simd::cmp::{SimdOrd, SimdPartialEq, SimdPartialOrd};
use std::simd::num::SimdFloat;
use std::simd::{Mask, Select};

use super::operand::{
    digits_of, lanes2, lanes3, reading, rows, unscaled, width_at, Class, Formula, Operand, Read,
    Width, NULL,
};
use super::vectors::{self, small, wide};
use super::wide::{pow10, I256, MAX_DIGITS};
use super::{decimal_arg, guarded};

pub(in crate::kernel::expr::ops) const FAMILY: Family = Family::new(resolve);

fn resolve(
    raw: &RawInstr,
    cx: &Context,
    conversions: &mut AcVec<Option<Conversion>>,
) -> KernelResult<Option<Op>> {
    let is_negated = raw.flags & flags::NEGATED != 0;
    let (name, run): (_, KernelFn) = match (raw.name, raw.args.len()) {
        ("EQ_DECIMAL", 2) if is_negated => ("NE_DECIMAL", compare::<NE>),
        ("EQ_DECIMAL", 2) => ("EQ_DECIMAL", compare::<EQ>),
        ("LT_DECIMAL", 2) if is_negated => ("GE_DECIMAL", compare::<GE>),
        ("LT_DECIMAL", 2) => ("LT_DECIMAL", compare::<LT>),
        ("BETWEEN_DECIMAL", 3) if !is_negated => ("BETWEEN_DECIMAL", between),
        _ => return Ok(None),
    };
    if raw.ty.tag() != tag::BOOLEAN {
        return Ok(None);
    }
    for index in 0..raw.args.len() {
        if decimal_arg(raw, cx, index, conversions)?.is_none() {
            return Ok(None);
        }
    }
    let kernel = Kernel::new(name, run, false);
    Ok(Some(if raw.args.len() == 3 {
        // a NULL value is between no bounds, which it leaves unread
        guarded(kernel, cx.arg_type(raw, 0)?)?
    } else {
        Op::Kernel(kernel)
    }))
}

const EQ: u8 = 0;
const NE: u8 = 1;
const LT: u8 = 2;
const GE: u8 = 3;

/// Whether the comparison `OP` selects two values, NULL included: NULL
/// equals NULL, and is neither less nor greater than a value.
#[inline(always)]
fn selects<const OP: u8, T: Class>(a: T, b: T) -> bool {
    match OP {
        EQ => a == b,
        NE => a != b,
        // NULL is the smallest value of its class
        LT => a < b && !a.is_null(),
        _ => a >= b && (!b.is_null() || a.is_null()),
    }
}

/// [`selects`] of the 64-bit class, whose operands multiply by powers of ten
/// first.
#[derive(Copy, Clone)]
struct Compare<const OP: u8, const IS_SCALED: bool>(i64, i64);

/// The values of `a` at the scale of a comparison, NULL apart.
#[inline(always)]
pub fn scaled(a: V<i64>, power: i64) -> V<i64> {
    a.simd_eq(splat(NULL)).select(splat(NULL), a * splat(power))
}

impl<const OP: u8, const IS_SCALED: bool> Formula<2> for Compare<OP, IS_SCALED> {
    type R = u8;

    #[inline(always)]
    fn apply(self, [a, b]: [V<i64>; 2]) -> (V<u8>, u64) {
        let (a, b) = if IS_SCALED {
            (scaled(a, self.0), scaled(b, self.1))
        } else {
            (a, b)
        };
        let null = splat(NULL);
        let selected: Mask<i64, LANES> = match OP {
            EQ => a.simd_eq(b),
            NE => a.simd_ne(b),
            LT => a.simd_lt(b) & a.simd_ne(null),
            _ => a.simd_ge(b) & (b.simd_ne(null) | a.simd_eq(null)),
        };
        (boolean(selected), ALL_LANES)
    }
}

/// [`selects`] of a vector of values, `is_less` where `a` is the smaller one.
#[inline(always)]
fn selected<const OP: u8>(
    (is_less, is_equal): (Lanes64, Lanes64),
    (is_null_a, is_null_b): (Lanes64, Lanes64),
) -> V<u8> {
    let is_null = is_null_a | is_null_b;
    let is_equal = !is_null & is_equal | is_null_a & is_null_b;
    boolean(match OP {
        EQ => is_equal,
        NE => !is_equal,
        LT => is_less & !is_null,
        _ => !(is_less | is_null) | is_equal,
    })
}

/// `Decimal256.compareTo` of two values that are not NULL, `a` times
/// `10^up_a` and `b` times `10^up_b`, one of which is 1.
#[inline(always)]
pub fn compare_at(a: I256, up_a: u32, b: I256, up_b: u32) -> Ordering {
    if up_a | up_b == 0 || a.is_negative() != b.is_negative() {
        return a.cmp(&b);
    }
    // the magnitudes; one that has no room for its power of ten is the larger
    let (x, y) = (a.magnitude(), b.magnitude());
    let (small, other, up) = if up_a > 0 { (x, y, up_a) } else { (y, x, up_b) };
    let order = if small.is_zero() {
        small.cmp(&other)
    } else if up >= MAX_DIGITS || small >= pow10(MAX_DIGITS - up) {
        Ordering::Greater
    } else {
        small.wrapping_mul(pow10(up)).cmp(&other)
    };
    let is_reversed = (up_a == 0) != a.is_negative();
    if is_reversed {
        order.reverse()
    } else {
        order
    }
}

/// `value` at a scale `up` digits larger, where the class holds it.
#[inline(always)]
fn raised<T: Class>(value: T, power: T) -> T {
    if value.is_null() {
        value
    } else {
        value.times_pow10(power)
    }
}

/// The digits of the type of argument `index`.
pub fn digits(args: &Args, index: usize) -> KernelResult<u32> {
    let ty = args.ty(index)?;
    digits_of(ty)
        .map(|(digits, _)| digits)
        .ok_or_else(|| KernelError::invalid(format!("{ty} is no decimal operand")))
}

fn compare<const OP: u8>(cx: &mut Cx, args: &Args, out: &mut Vector) -> KernelResult<()> {
    let (a, b) = (Operand::of(cx, args, 0)?, Operand::of(cx, args, 1)?);
    let is_scalar = a.is_scalar() && b.is_scalar();
    let scale = a.scale.max(b.scale);
    let width = width_at(&[(a, digits(args, 0)?), (b, digits(args, 1)?)], scale);
    if width > Width::W64 && compare_vectors::<OP>(cx, [a, b], scale, width, out)? {
        return Ok(());
    }
    match width {
        Width::W64 => {
            let ((a, up_a), (b, up_b)) = (a.at_scale(scale), b.at_scale(scale));
            if up_a | up_b == 0 {
                return lanes2(cx, a, b, out, false, Compare::<OP, false>(1, 1));
            }
            let formula = Compare::<OP, true>(i64::pow10(up_a), i64::pow10(up_b));
            lanes2(cx, a, b, out, false, formula)
        }
        Width::W128 => {
            let ((a, up_a), (b, up_b)) = (a.at_scale(scale), b.at_scale(scale));
            if up_a | up_b == 0 {
                return reading!(a, i128, [W64, W128], |a| reading!(
                    b,
                    i128,
                    [W64, W128],
                    |b| {
                        rows::<u8>(cx, out, is_scalar, |row| {
                            let (a, b): (i128, i128) = (a.read(row), b.read(row));
                            Ok(selects::<OP, _>(a, b) as u8)
                        })
                    }
                ));
            }
            let (power_a, power_b) = (i128::pow10(up_a), i128::pow10(up_b));
            reading!(a, i128, [W64, W128], |a| reading!(
                b,
                i128,
                [W64, W128],
                |b| {
                    rows::<u8>(cx, out, is_scalar, |row| {
                        let (a, b): (i128, i128) = (a.read(row), b.read(row));
                        Ok(selects::<OP, _>(raised(a, power_a), raised(b, power_b)) as u8)
                    })
                }
            ))
        }
        Width::W256 => {
            let (up_a, up_b) = (scale - a.scale, scale - b.scale);
            reading!(a, I256, [W128, W256], |a| reading!(
                b,
                I256,
                [W128, W256],
                |b| {
                    rows::<u8>(cx, out, is_scalar, |row| {
                        Ok(selects_at::<OP>(a.read(row), up_a, b.read(row), up_b) as u8)
                    })
                }
            ))
        }
    }
}

/// [`selects`] of `a` times `10^up_a` and `b` times `10^up_b`, one of which is
/// 1.
#[inline(always)]
fn selects_at<const OP: u8>(a: I256, up_a: u32, b: I256, up_b: u32) -> bool {
    if a.is_null() || b.is_null() {
        return selects::<OP, _>(a, b);
    }
    let order = compare_at(a, up_a, b, up_b);
    match OP {
        EQ => order.is_eq(),
        NE => order.is_ne(),
        LT => order.is_lt(),
        _ => order.is_ge(),
    }
}

/// Compares wide operands in vectors, if that pays: by their words, or as small
/// decimals when one multiplies by a power of ten.
fn compare_vectors<const OP: u8>(
    cx: &mut Cx,
    [a, b]: [Operand; 2],
    scale: u32,
    width: Width,
    out: &mut Vector,
) -> KernelResult<bool> {
    #[inline(always)]
    fn formula<const OP: u8, const W: usize>([a, b]: [Words<W>; 2]) -> V<u8> {
        let is_null = (vectors::is_null(a), vectors::is_null(b));
        selected::<OP>(vectors::compare(a, b), is_null)
    }
    match unscaled([a, b], scale) {
        Some(operands) if width == Width::W128 => {
            wide::<u8, 2, 2>(cx, operands, out, formula::<OP, 2>)
        }
        Some(operands) => wide::<u8, 4, 2>(cx, operands, out, formula::<OP, 4>),
        None => {
            let (up_a, up_b) = (scale - a.scale, scale - b.scale);
            let (power_a, power_b) = (vectors::power(up_a), vectors::power(up_b));
            small::<u8, 2>(
                cx,
                [a, b],
                out,
                #[inline(always)]
                |[a, b]| {
                    let (a, b) = (a.times(power_a), b.times(power_b));
                    let order = (a.value.simd_lt(b.value), a.value.simd_eq(b.value));
                    let is_read = (a.is_known | a.is_null) & (b.is_known | b.is_null);
                    (
                        selected::<OP>(order, (a.is_null, b.is_null)),
                        is_read.to_bitmask(),
                    )
                },
                |row| Ok(selects_at::<OP>(a.cells.at(row), up_a, b.cells.at(row), up_b) as u8),
            )
        }
    }
}

/// BETWEEN of the 64-bit class: the bounds in either order, both included,
/// and no NULL.
#[derive(Copy, Clone)]
struct Between<const IS_SCALED: bool>(i64, i64, i64);

impl<const IS_SCALED: bool> Formula<3> for Between<IS_SCALED> {
    type R = u8;

    #[inline(always)]
    fn apply(self, [value, a, b]: [V<i64>; 3]) -> (V<u8>, u64) {
        let (value, a, b) = if IS_SCALED {
            (scaled(value, self.0), scaled(a, self.1), scaled(b, self.2))
        } else {
            (value, a, b)
        };
        // NULL is the smallest value: a NULL bound is the lower one, and no
        // value lies below the bound it raises
        let low = a.simd_min(b);
        let is_between = value.simd_ge(low) & value.simd_le(a.simd_max(b));
        (boolean(is_between & low.simd_ne(splat(NULL))), ALL_LANES)
    }
}

fn between(cx: &mut Cx, args: &Args, out: &mut Vector) -> KernelResult<()> {
    let operands = [
        Operand::of(cx, args, 0)?,
        Operand::of(cx, args, 1)?,
        Operand::of(cx, args, 2)?,
    ];
    let [value, a, b] = operands;
    let is_scalar = operands.iter().all(Operand::is_scalar);
    let scale = value.scale.max(a.scale).max(b.scale);
    let width = width_at(
        &[
            (value, digits(args, 0)?),
            (a, digits(args, 1)?),
            (b, digits(args, 2)?),
        ],
        scale,
    );
    if width > Width::W64 && between_vectors(cx, operands, scale, width, out)? {
        return Ok(());
    }
    if width == Width::W256 {
        let scales = [value.scale, a.scale, b.scale];
        return reading!(value, I256, [W128, W256], |value| {
            rows::<u8>(cx, out, is_scalar, |row| {
                let values = [value.read(row), a.cells.at(row), b.cells.at(row)];
                Ok(is_between(values, scales) as u8)
            })
        });
    }
    let ((value, up), (a, up_a), (b, up_b)) =
        (value.at_scale(scale), a.at_scale(scale), b.at_scale(scale));
    let is_scaled = up | up_a | up_b != 0;
    if width == Width::W64 {
        let operands = [value, a, b];
        return if is_scaled {
            let formula = Between::<true>(i64::pow10(up), i64::pow10(up_a), i64::pow10(up_b));
            lanes3(cx, operands, out, false, formula)
        } else {
            lanes3(cx, operands, out, false, Between::<false>(1, 1, 1))
        };
    }
    let (power, power_a, power_b) = (i128::pow10(up), i128::pow10(up_a), i128::pow10(up_b));
    reading!(value, i128, [W64, W128], |value| {
        rows::<u8>(cx, out, is_scalar, |row| {
            let value: i128 = value.read(row);
            let (a, b): (i128, i128) = (a.cells.at(row), b.cells.at(row));
            if value.is_null() || a.is_null() || b.is_null() {
                return Ok(0);
            }
            let (value, a, b) = (
                value.times_pow10(power),
                a.times_pow10(power_a),
                b.times_pow10(power_b),
            );
            Ok((value >= a.min(b) && value <= a.max(b)) as u8)
        })
    })
}

/// Whether the first value, at the first of `scales`, is between the others.
#[inline(always)]
fn is_between([value, a, b]: [I256; 3], [value_scale, a_scale, b_scale]: [u32; 3]) -> bool {
    if value.is_null() || a.is_null() || b.is_null() {
        return false;
    }
    let order_to = |bound: I256, bound_scale: u32| {
        let scale = value_scale.max(bound_scale);
        compare_at(value, scale - value_scale, bound, scale - bound_scale)
    };
    let (to_a, to_b) = (order_to(a, a_scale), order_to(b, b_scale));
    // the value is a bound, or the bounds are on its two sides
    to_a.is_eq() || to_b.is_eq() || to_a != to_b
}

/// [`compare_vectors`] for [`between`].
fn between_vectors(
    cx: &mut Cx,
    operands: [Operand; 3],
    scale: u32,
    width: Width,
    out: &mut Vector,
) -> KernelResult<bool> {
    #[inline(always)]
    fn formula<const W: usize>([value, a, b]: [Words<W>; 3]) -> V<u8> {
        let is_null = vectors::is_null(value) | vectors::is_null(a) | vectors::is_null(b);
        let (is_below_a, is_a) = vectors::compare(value, a);
        let (is_below_b, is_b) = vectors::compare(value, b);
        // the value is a bound, or the bounds are on its two sides
        boolean((is_a | is_b | is_below_a ^ is_below_b) & !is_null)
    }
    match unscaled(operands, scale) {
        Some(operands) if width == Width::W128 => wide::<u8, 2, 3>(cx, operands, out, formula::<2>),
        Some(operands) => wide::<u8, 4, 3>(cx, operands, out, formula::<4>),
        None => {
            let scales = operands.map(|operand| operand.scale);
            let [power, power_a, power_b] = scales.map(|own| vectors::power(scale - own));
            small::<u8, 3>(
                cx,
                operands,
                out,
                #[inline(always)]
                |[value, a, b]| {
                    let (value, a, b) = (value.times(power), a.times(power_a), b.times(power_b));
                    let is_null = value.is_null | a.is_null | b.is_null;
                    let is_known = value.is_known & a.is_known & b.is_known;
                    let is_between = value.value.simd_ge(a.value.simd_min(b.value))
                        & value.value.simd_le(a.value.simd_max(b.value));
                    (
                        boolean(is_between & !is_null),
                        (is_known | is_null).to_bitmask(),
                    )
                },
                |row| {
                    let values = operands.map(|operand| operand.cells.at(row));
                    Ok(is_between(values, scales) as u8)
                },
            )
        }
    }
}
