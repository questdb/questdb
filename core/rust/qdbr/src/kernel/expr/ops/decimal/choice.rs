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
//! The operations that return one of their decimals: NULLIF, GREATEST and
//! LEAST.

use crate::allocator::AcVec;
use crate::kernel::error::KernelResult;
use crate::kernel::expr::ops::blocks::{equal, Cell, Words};
use crate::kernel::expr::ops::extreme::{fold, Extreme};
use crate::kernel::expr::ops::kernels::{dense_values, splat, LANES, V};
use crate::kernel::expr::ops::{convert_arg, Family};
use crate::kernel::expr::program::{Context, RawInstr};
use crate::kernel::expr::registry::{Args, Conversion, Cx, Kernel, KernelFn, Mode, Op};
use crate::kernel::expr::types::tag;
use crate::kernel::expr::vector::Vector;
use std::simd::cmp::SimdPartialEq;
use std::simd::Select;

use super::compare::{compare_at, digits};
use super::operand::{storing, unscaled, width_at, Class, Operand, Stored, Width, NULL};
use super::strips::{compute_all, compute_pairs, compute_rows};
use super::vectors::{self, compare, is_null, or_null};
use super::wide::{I256, MAX_DIGITS};
use super::{cast, decimal_arg, guarded};

pub(in crate::kernel::expr::ops) const FAMILY: Family = Family::new(resolve);

fn resolve(
    raw: &RawInstr,
    cx: &Context,
    conversions: &mut AcVec<Option<Conversion>>,
) -> KernelResult<Option<Op>> {
    if !raw.ty.is_decimal() {
        return Ok(None);
    }
    let run: KernelFn = match raw.name {
        "NULLIF" => return null_if_equal(raw, cx, conversions),
        "GREATEST" => extreme::<true>,
        "LEAST" => extreme::<false>,
        _ => return Ok(None),
    };
    if raw.args.is_empty() {
        return Ok(None);
    }
    for index in 0..raw.args.len() {
        let from = cx.arg_type(raw, index)?;
        // the type of the call has room for every argument, unless its digits
        // are the most a decimal has: Java then fails the values it lacks the
        // room for, as a cast does
        let is_widened = matches!(from.tag(), tag::NULL | tag::DATE | tag::TIMESTAMP)
            || from.is_stored_as(raw.ty)
            || cast::widens(from, raw.ty)
                .is_some_and(|is_exact| is_exact || raw.ty.decimal_precision() == MAX_DIGITS);
        if !is_widened {
            return Ok(None);
        }
        convert_arg(raw, cx, index, raw.ty, Mode::Candidate, conversions)?;
    }
    Ok(Some(Op::Kernel(Kernel::new(run, false))))
}

fn null_if_equal(
    raw: &RawInstr,
    cx: &Context,
    conversions: &mut AcVec<Option<Conversion>>,
) -> KernelResult<Option<Op>> {
    if raw.args.len() != 2 || decimal_arg(raw, cx, 1, conversions)?.is_none() {
        return Ok(None);
    }
    let (left, right) = (cx.arg(raw, 0)?.declared, cx.arg(raw, 1)?.declared);
    if left != raw.declared {
        return Ok(None);
    }
    convert_arg(raw, cx, 0, raw.ty, Mode::Implicit, conversions)?;
    let kernel = Kernel::new(null_if, false);
    // Java reads the second argument of a NULL first one only where both have
    // one storage and one scale
    let is_same = right.tag() == tag::NULL
        || right.tag() == left.tag() && right.decimal_scale() == left.decimal_scale();
    Ok(Some(if is_same {
        Op::Kernel(kernel)
    } else {
        guarded(kernel, raw.ty)?
    }))
}

fn null_if(cx: &mut Cx, args: &Args, out: &mut Vector) -> KernelResult<()> {
    let operands = [Operand::of(cx, args, 0)?, Operand::of(cx, args, 1)?];
    let [a, b] = operands;
    let scale = a.scale.max(b.scale);
    let (up_a, up_b) = (scale - a.scale, scale - b.scale);
    let width = width_at(&[(a, digits(args, 0)?), (b, digits(args, 1)?)], scale);
    // the first operand keeps its own scale, in which NULLIF returns it
    let unscaled = unscaled(operands, scale).filter(|_| up_a == 0);
    match (width, unscaled) {
        (Width::W32, Some(operands)) => compute_pairs::<i32, i32>(
            cx,
            operands,
            out,
            #[inline(always)]
            move |a, b| a.simd_eq(b).select(splat(i32::MIN), a),
        ),
        (Width::W64, Some(operands)) => compute_pairs::<i64, i64>(
            cx,
            operands,
            out,
            #[inline(always)]
            move |a, b| a.simd_eq(b).select(splat(NULL), a),
        ),
        (Width::W128, Some(operands)) => compute_all::<i128, i128, 2>(
            cx,
            operands,
            out,
            #[inline(always)]
            move |[a, b]| or_null(equal(a, b), a),
        ),
        (Width::W256, Some(operands)) => compute_all::<I256, I256, 2>(
            cx,
            operands,
            out,
            #[inline(always)]
            move |[a, b]| or_null(equal(a, b), a),
        ),
        (Width::W32 | Width::W64, None) => {
            let (b, up_b) = b.at_scale(scale);
            let (power_a, power_b) = (splat(i64::pow10(up_a)), splat(i64::pow10(up_b)));
            compute_pairs::<i64, i64>(
                cx,
                [a, b],
                out,
                #[inline(always)]
                move |a: V<i64>, b: V<i64>| {
                    // a NULL first operand is NULL either way
                    let is_equal = (a * power_a).simd_eq(b * power_b) & b.simd_ne(splat(NULL));
                    is_equal.select(splat(NULL), a)
                },
            )
        }
        (Width::W128 | Width::W256, None) => {
            compute_rows::<I256, I256, 2>(cx, operands, out, move |[a, b]| {
                let is_equal = !a.is_null() && !b.is_null() && compare_at(a, up_a, b, up_b).is_eq();
                Ok(if is_equal { I256::NULL } else { a })
            })
        }
    }
}

macro_rules! wide_extreme {
    ($($w:literal),*) => {$(
        impl Extreme for [u64; $w] {
            #[inline(always)]
            fn start<const IS_GREATEST: bool>() -> Words<$w> {
                <Self as Cell>::load(&[Stored::of(I256::NULL); LANES])
            }

            #[inline(always)]
            fn rank<const IS_GREATEST: bool>(value: Words<$w>) -> Words<$w> {
                value
            }

            #[inline(always)]
            fn better<const IS_GREATEST: bool>(a: Words<$w>, b: Words<$w>) -> Words<$w> {
                let (is_less, _) = compare(a, b);
                // NULL is the smallest value
                let is_first = if IS_GREATEST {
                    !is_less
                } else {
                    is_less & !is_null(a) | is_null(b)
                };
                <Self as Cell>::select(is_first, a, b)
            }

            #[inline(always)]
            fn value<const IS_GREATEST: bool>(rank: Words<$w>) -> Words<$w> {
                rank
            }
        }
    )*};
}

wide_extreme!(2, 4);

/// GREATEST or LEAST of decimals of one type, NULL only when all are.
fn extreme<const IS_GREATEST: bool>(
    cx: &mut Cx,
    args: &Args,
    out: &mut Vector,
) -> KernelResult<()> {
    if out.width() == size_of::<i128>() && !vectors::orders_words(cx.tier) {
        return extreme_by_row::<IS_GREATEST>(cx, args, out);
    }
    storing!(out.width(), S => fold::<IS_GREATEST, S, S>(cx, args, out))
}

/// [`extreme`] of 128 bits in the scalar registers, which compare them in two
/// instructions and choose in two more.
fn extreme_by_row<const IS_GREATEST: bool>(
    cx: &mut Cx,
    args: &Args,
    out: &mut Vector,
) -> KernelResult<()> {
    let pick = {
        #[inline(always)]
        |a: [u64; 2], b: [u64; 2]| {
            let (rank_a, rank_b): (i128, i128) = (a.to(), b.to());
            // one below NULL wraps to the largest value
            let is_first = if IS_GREATEST {
                rank_a >= rank_b
            } else {
                rank_a.wrapping_sub(1) <= rank_b.wrapping_sub(1)
            };
            if is_first {
                a
            } else {
                b
            }
        }
    };
    let null: [u64; 2] = Stored::of(I256::NULL);
    let mut shared = null;
    for index in 0..args.len() {
        let vector = args.get(index)?;
        if vector.is_scalar() {
            shared = pick(shared, vector.first()?);
        }
    }
    let mut columns = (0..args.len())
        .filter_map(|index| args.get(index).ok())
        .filter(|vector| !vector.is_scalar());
    let Some(first) = columns.next() else {
        return out.set_scalar(shared);
    };
    let first = dense_values::<[u64; 2]>(cx, first)?;
    let out = out.dense::<[u64; 2]>(cx.rows)?;
    let Some(second) = columns.next() else {
        for (slot, &a) in out.iter_mut().zip(first) {
            *slot = pick(a, shared);
        }
        return Ok(());
    };
    for ((slot, &a), &b) in out.iter_mut().zip(first).zip(dense_values(cx, second)?) {
        *slot = pick(a, b);
    }
    for column in columns {
        for (slot, &b) in out.iter_mut().zip(dense_values(cx, column)?) {
            *slot = pick(*slot, b);
        }
    }
    if shared != null {
        for slot in out {
            *slot = pick(*slot, shared);
        }
    }
    Ok(())
}
