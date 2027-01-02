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
use crate::kernel::expr::ops::blocks::{Cell, Lanes64, Words};
use crate::kernel::expr::ops::kernels::{boolean, splat, Lane, V};
use crate::kernel::expr::ops::ranges::{self, Integers, Test};
use crate::kernel::expr::ops::Family;
use crate::kernel::expr::program::{flags, Context, RawInstr};
use crate::kernel::expr::registry::{Args, Conversion, Cx, Kernel, KernelFn, Op};
use crate::kernel::expr::types::tag;
use crate::kernel::expr::vector::Vector;
use std::cmp::Ordering;
use std::simd::cmp::{SimdOrd, SimdPartialEq, SimdPartialOrd};
use std::simd::num::SimdFloat;

use super::operand::{
    digits_of, form, unscaled, width_at, Cells, Class, Lanes, Longs, Operand, Width,
};
use super::strips::{compute, compute_all, compute_pairs};
use super::vectors::{self, Small};
use super::wide::{pow10, I256, MAX_DIGITS};
use super::{decimal_arg, guarded, weighed, widest};

pub(in crate::kernel::expr::ops) const FAMILY: Family = Family::new(resolve);

fn resolve(
    raw: &RawInstr,
    cx: &Context,
    conversions: &mut AcVec<Option<Conversion>>,
) -> KernelResult<Option<Op>> {
    let is_negated = raw.flags & flags::NEGATED != 0;
    let run: KernelFn = match (raw.name, raw.args.len()) {
        ("EQ_DECIMAL", 2) if is_negated => compare::<NE>,
        ("EQ_DECIMAL", 2) => compare::<EQ>,
        ("LT_DECIMAL", 2) if is_negated => compare::<GE>,
        ("LT_DECIMAL", 2) => compare::<LT>,
        ("BETWEEN_DECIMAL", 3) if !is_negated => between,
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
    let kernel = weighed(Kernel::new(run, false), widest(raw, cx)?).taking_compact();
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

/// A class of one lane a value.
trait Narrow: Class<Cell = Self> + Cell<Lanes = V<Self>> + Lane {
    /// [`selects`] of vectors.
    fn compare<const OP: u8>(a: V<Self>, b: V<Self>) -> V<u8>;
    /// The lanes whose value is between `a` and `b`, in either order and
    /// included, none of the three NULL.
    fn between(value: V<Self>, a: V<Self>, b: V<Self>) -> V<u8>;
}

macro_rules! narrow {
    ($($t:ty),*) => {$(
        impl Narrow for $t {
            #[inline(always)]
            fn compare<const OP: u8>(a: V<$t>, b: V<$t>) -> V<u8> {
                let null = splat(<$t>::MIN);
                boolean(match OP {
                    EQ => a.simd_eq(b),
                    NE => a.simd_ne(b),
                    LT => a.simd_lt(b) & a.simd_ne(null),
                    _ => a.simd_ge(b) & (b.simd_ne(null) | a.simd_eq(null)),
                })
            }

            #[inline(always)]
            fn between(value: V<$t>, a: V<$t>, b: V<$t>) -> V<u8> {
                // NULL is the smallest value: a NULL bound is the lower one, and
                // no value lies below the bound it raises
                let low = a.simd_min(b);
                let is_between = value.simd_ge(low) & value.simd_le(a.simd_max(b));
                boolean(is_between & low.simd_ne(splat(<$t>::MIN)))
            }
        }
    )*};
}

narrow!(i32, i64);

/// The values of `a` at the scale of a comparison, NULL among them.
#[inline(always)]
fn raised(a: V<i64>, power: i64) -> V<i64> {
    let Longs { value, is_null } = form::<i64, _>(a);
    Longs { value: value * splat(power), is_null }.or_null()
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

/// The digits of the type of argument `index`.
pub fn digits(args: &Args, index: usize) -> KernelResult<u32> {
    let ty = args.ty(index)?;
    digits_of(ty)
        .map(|(digits, _)| digits)
        .ok_or_else(|| KernelError::invalid(format!("{ty} is no decimal operand")))
}

#[expect(
    clippy::redundant_closure,
    reason = "a function might not be inlined into the loop, see `kernels`"
)]
fn compare<const OP: u8>(cx: &mut Cx, args: &Args, out: &mut Vector) -> KernelResult<()> {
    let operands = [Operand::of(cx, args, 0)?, Operand::of(cx, args, 1)?];
    let [a, b] = operands;
    let scale = a.scale.max(b.scale);
    let width = width_at(&[(a, digits(args, 0)?), (b, digits(args, 1)?)], scale);
    let (up_a, up_b) = (scale - a.scale, scale - b.scale);
    let unscaled = unscaled(operands, scale);
    let column = a.is_scalar() as usize;
    if let Some((integers, [value])) = unscaled.and_then(|x| stored(x[column], [x[1 - column]])) {
        let test = Test::of(OP >= LT, OP == NE || OP == GE, column);
        return ranges::compare(cx, args.get(column)?, integers, test, value, out);
    }
    match (width, unscaled) {
        (Width::W32, Some(operands)) => compute_all::<i32, u8, 2>(
            cx,
            operands,
            out,
            #[inline(always)]
            |[a, b]| i32::compare::<OP>(a, b),
        ),
        (Width::W64, Some(operands)) => compute_all::<i64, u8, 2>(
            cx,
            operands,
            out,
            #[inline(always)]
            |[a, b]| i64::compare::<OP>(a, b),
        ),
        (Width::W128, Some(operands)) => compute_pairs::<i128, u8>(
            cx,
            operands,
            out,
            #[inline(always)]
            |a, b| select_words::<OP, 2>(a, b),
        ),
        (Width::W256, Some(operands)) => compute_pairs::<I256, u8>(
            cx,
            operands,
            out,
            #[inline(always)]
            |a, b| select_words::<OP, 4>(a, b),
        ),
        (Width::W32 | Width::W64, None) => {
            let ((a, up_a), (b, up_b)) = (a.at_scale(scale), b.at_scale(scale));
            let (power_a, power_b) = (i64::pow10(up_a), i64::pow10(up_b));
            compute_pairs::<i64, u8>(
                cx,
                [a, b],
                out,
                #[inline(always)]
                move |a, b| i64::compare::<OP>(raised(a, power_a), raised(b, power_b)),
            )
        }
        (Width::W128, None) => {
            let (power_a, power_b) = (i128::pow10(up_a), i128::pow10(up_b));
            select_scaled::<i128, OP>(
                cx,
                operands,
                out,
                [up_a, up_b],
                #[inline(always)]
                move |a, b| {
                    let raised = |value: i128, power| {
                        if value.is_null() {
                            value
                        } else {
                            value.times_pow10(power)
                        }
                    };
                    selects::<OP, _>(raised(a, power_a), raised(b, power_b))
                },
            )
        }
        (Width::W256, None) => select_scaled::<I256, OP>(
            cx,
            operands,
            out,
            [up_a, up_b],
            #[inline(always)]
            move |a, b| selects_at::<OP>(a, up_a, b, up_b),
        ),
    }
}

/// How the values of `column` are stored, when they have 64 bits or fewer, and each of
/// `shared`, or `None` for NULL, when every row shares it. The operands are at one scale.
fn stored<const N: usize>(
    column: Operand,
    shared: [Operand; N],
) -> Option<(Integers, [Option<i128>; N])> {
    let integers = match column.cells {
        Cells::Byte(_) => Integers::Byte { has_null: false },
        Cells::W8(_) => Integers::Byte { has_null: true },
        Cells::Short(_) => Integers::Short { has_null: false },
        Cells::W16(_) => Integers::Short { has_null: true },
        Cells::W32(_) => Integers::Int,
        Cells::W64(_) => Integers::Long,
        _ => return None,
    };
    // no integer of 64 bits is past these
    let (first, last) = (I256::of(-1 << 64), I256::of(1 << 64));
    let mut values = [None; N];
    for (value, operand) in values.iter_mut().zip(shared) {
        let Cells::Same(same) = operand.cells else {
            return None;
        };
        *value = (!same.is_null()).then(|| same.clamp(first, last).i128());
    }
    Some((integers, values))
}

/// [`selects`] of wide decimals at one scale.
#[inline(always)]
fn select_words<const OP: u8, const W: usize>(a: Words<W>, b: Words<W>) -> V<u8> {
    let is_null = (vectors::is_null(a), vectors::is_null(b));
    selected::<OP>(vectors::compare(a, b), is_null)
}

/// [`selects`] of wide decimals, one of which multiplies by a power of ten.
#[inline(always)]
fn select_scaled<T: Class, const OP: u8>(
    cx: &mut Cx,
    operands: [Operand; 2],
    out: &mut Vector,
    [up_a, up_b]: [u32; 2],
    selects: impl Fn(T, T) -> bool + Copy,
) -> KernelResult<()> {
    let (power_a, power_b) = (vectors::power(up_a), vectors::power(up_b));
    compute::<T, u8, 2>(
        cx,
        operands,
        out,
        #[inline(always)]
        move |[a, b]| {
            let (a, b): (Small, Small) = (form::<T, _>(a), form::<T, _>(b));
            let (a, b) = (a.times(power_a), b.times(power_b));
            let order = (a.value.simd_lt(b.value), a.value.simd_eq(b.value));
            let is_known = (a.is_known | a.is_null) & (b.is_known | b.is_null);
            (
                selected::<OP>(order, (a.is_null, b.is_null)),
                is_known.to_bitmask(),
            )
        },
        #[inline(always)]
        move |[a, b]| Ok(selects(a, b) as u8),
    )
}

/// [`selects`] of `a` times `10^up_a` and `b` times `10^up_b`, one of which is
/// 1.
#[inline(always)]
fn selects_at<const OP: u8>(a: I256, up_a: u32, b: I256, up_b: u32) -> bool {
    if a.has_null(b) {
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

#[expect(
    clippy::redundant_closure,
    reason = "a function might not be inlined into the loop, see `kernels`"
)]
fn between(cx: &mut Cx, args: &Args, out: &mut Vector) -> KernelResult<()> {
    let operands = [
        Operand::of(cx, args, 0)?,
        Operand::of(cx, args, 1)?,
        Operand::of(cx, args, 2)?,
    ];
    let scales = operands.map(|operand| operand.scale);
    let scale = scales.into_iter().fold(0, u32::max);
    let mut sized = operands.map(|operand| (operand, 0));
    for (index, (_, own)) in sized.iter_mut().enumerate() {
        *own = digits(args, index)?;
    }
    let width = width_at(&sized, scale);
    let unscaled = unscaled(operands, scale);
    if let Some((integers, bounds)) = unscaled.and_then(|[value, a, b]| stored(value, [a, b])) {
        let [Some(a), Some(b)] = bounds else {
            return out.set_scalar(false as u8);
        };
        let range = [a.min(b), a.max(b)];
        return ranges::is_between(cx, args.get(0)?, integers, range, out);
    }
    match (width, unscaled) {
        (Width::W32, Some(operands)) => compute_all::<i32, u8, 3>(
            cx,
            operands,
            out,
            #[inline(always)]
            |[value, a, b]| i32::between(value, a, b),
        ),
        (Width::W64, Some(operands)) => compute_all::<i64, u8, 3>(
            cx,
            operands,
            out,
            #[inline(always)]
            |[value, a, b]| i64::between(value, a, b),
        ),
        (Width::W128, Some(operands)) => between_all::<i128>(
            cx,
            operands,
            out,
            #[inline(always)]
            |value, a, b| between_words::<2>(value, a, b),
        ),
        (Width::W256, Some(operands)) => between_all::<I256>(
            cx,
            operands,
            out,
            #[inline(always)]
            |value, a, b| between_words::<4>(value, a, b),
        ),
        (Width::W32 | Width::W64, None) => {
            let powers = operands.map(|operand| i64::pow10(operand.at_scale(scale).1));
            let operands = operands.map(|operand| operand.at_scale(scale).0);
            between_all::<i64>(
                cx,
                operands,
                out,
                #[inline(always)]
                move |value, a, b| {
                    let [power, power_a, power_b] = powers;
                    i64::between(raised(value, power), raised(a, power_a), raised(b, power_b))
                },
            )
        }
        (Width::W128, None) => {
            let powers = scales.map(|own| i128::pow10(scale - own));
            between_scaled::<i128>(
                cx,
                operands,
                out,
                scale,
                #[inline(always)]
                move |values| {
                    if values.iter().any(|value| value.is_null()) {
                        return false;
                    }
                    let [value, a, b] = values;
                    let [power, power_a, power_b] = powers;
                    let value = value.times_pow10(power);
                    let (a, b) = (a.times_pow10(power_a), b.times_pow10(power_b));
                    value >= a.min(b) && value <= a.max(b)
                },
            )
        }
        (Width::W256, None) => between_scaled::<I256>(
            cx,
            operands,
            out,
            scale,
            #[inline(always)]
            move |values| is_between(values, scales),
        ),
    }
}

/// BETWEEN that computes every row, with a loop of its own for bounds that serve
/// all of them.
#[inline(always)]
fn between_all<T: Class>(
    cx: &mut Cx,
    operands: [Operand; 3],
    out: &mut Vector,
    between: impl Fn(Lanes<T>, Lanes<T>, Lanes<T>) -> V<u8> + Copy,
) -> KernelResult<()> {
    let [value, a, b] = operands;
    match (a.same::<T>(), b.same::<T>()) {
        (Some(a), Some(b)) => compute_all::<T, u8, 1>(
            cx,
            [value],
            out,
            #[inline(always)]
            move |[value]| between(value, a, b),
        ),
        _ => compute_all::<T, u8, 3>(
            cx,
            operands,
            out,
            #[inline(always)]
            move |[value, a, b]| between(value, a, b),
        ),
    }
}

/// BETWEEN of wide decimals at one scale.
#[inline(always)]
fn between_words<const W: usize>(value: Words<W>, a: Words<W>, b: Words<W>) -> V<u8> {
    let is_null = vectors::is_null(value) | vectors::is_null(a) | vectors::is_null(b);
    let (is_below_a, is_a) = vectors::compare(value, a);
    let (is_below_b, is_b) = vectors::compare(value, b);
    // the value is a bound, or the bounds are on its two sides
    boolean((is_a | is_b | is_below_a ^ is_below_b) & !is_null)
}

/// BETWEEN of wide decimals that multiply by powers of ten to `scale`.
fn between_scaled<T: Class>(
    cx: &mut Cx,
    operands: [Operand; 3],
    out: &mut Vector,
    scale: u32,
    is_between: impl Fn([T; 3]) -> bool + Copy,
) -> KernelResult<()> {
    let scales = operands.map(|operand| operand.scale);
    let [power, power_a, power_b] = scales.map(|own| vectors::power(scale - own));
    compute::<T, u8, 3>(
        cx,
        operands,
        out,
        #[inline(always)]
        move |[value, a, b]| {
            let (value, a, b): (Small, Small, Small) =
                (form::<T, _>(value), form::<T, _>(a), form::<T, _>(b));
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
        #[inline(always)]
        move |values| Ok(is_between(values) as u8),
    )
}

/// Whether the first value, at the first of `scales`, is between the others.
#[inline(always)]
fn is_between([value, a, b]: [I256; 3], [value_scale, a_scale, b_scale]: [u32; 3]) -> bool {
    if value.is_null() || a.has_null(b) {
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
