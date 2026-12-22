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
use crate::kernel::expr::ops::blocks::equal;
use crate::kernel::expr::ops::kernels::{dense_values, splat, ALL_LANES, V};
use crate::kernel::expr::ops::{convert_arg, Family};
use crate::kernel::expr::program::{Context, RawInstr};
use crate::kernel::expr::registry::{Args, Conversion, Cx, Kernel, KernelFn, Mode, Op};
use crate::kernel::expr::types::tag;
use crate::kernel::expr::vector::Vector;
use crate::kernel::simd::{dispatch, Simd as Isa, SimdTask};
use std::simd::cmp::SimdPartialEq;
use std::simd::Select;

use super::compare::{compare_at, digits, scaled};
use super::operand::{
    lanes2, reading, rows, storing, unscaled, width_at, Class, Formula, Operand, Read, Stored,
    Width, NULL,
};
use super::vectors::{or_null, wide};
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
    let (name, run): (_, KernelFn) = match raw.name {
        "NULLIF" => return null_if_equal(raw, cx, conversions),
        "GREATEST" => ("GREATEST_DECIMAL", extreme::<true>),
        "LEAST" => ("LEAST_DECIMAL", extreme::<false>),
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
            || from == raw.ty
            || cast::widens(from, raw.ty)
                .is_some_and(|is_exact| is_exact || raw.ty.decimal_precision() == MAX_DIGITS);
        if !is_widened {
            return Ok(None);
        }
        convert_arg(raw, cx, index, raw.ty, Mode::Candidate, conversions)?;
    }
    Ok(Some(Op::Kernel(Kernel::new(name, run, false))))
}

fn null_if_equal(
    raw: &RawInstr,
    cx: &Context,
    conversions: &mut AcVec<Option<Conversion>>,
) -> KernelResult<Option<Op>> {
    if raw.args.len() != 2 || cx.arg_type(raw, 0)? != raw.ty {
        return Ok(None);
    }
    let right = cx.arg_type(raw, 1)?;
    if decimal_arg(raw, cx, 1, conversions)?.is_none() {
        return Ok(None);
    }
    let kernel = Kernel::new("NULLIF_DECIMAL", null_if, false);
    // Java reads the second argument of a NULL first one only where both have
    // one storage and one scale
    let is_same = right.tag() == tag::NULL
        || right.tag() == raw.ty.tag() && right.decimal_scale() == raw.ty.decimal_scale();
    Ok(Some(if is_same {
        Op::Kernel(kernel)
    } else {
        guarded(kernel, raw.ty)?
    }))
}

/// NULLIF of the 64-bit class, whose operands compare times powers of ten.
#[derive(Copy, Clone)]
struct NullIf(i64, i64);

impl Formula<2> for NullIf {
    type R = i64;

    #[inline(always)]
    fn apply(self, [a, b]: [V<i64>; 2]) -> (V<i64>, u64) {
        let is_equal = scaled(a, self.0).simd_eq(scaled(b, self.1));
        (is_equal.select(splat(NULL), a), ALL_LANES)
    }
}

fn null_if(cx: &mut Cx, args: &Args, out: &mut Vector) -> KernelResult<()> {
    let (a, b) = (Operand::of(cx, args, 0)?, Operand::of(cx, args, 1)?);
    let scale = a.scale.max(b.scale);
    let (up_a, up_b) = (scale - a.scale, scale - b.scale);
    let width = width_at(&[(a, digits(args, 0)?), (b, digits(args, 1)?)], scale);
    if width == Width::W64 && out.width() <= 8 {
        // the first operand keeps its own scale, in which NULLIF returns it
        let (b, up_b) = b.at_scale(scale);
        let formula = NullIf(i64::pow10(up_a), i64::pow10(up_b));
        return lanes2(cx, a, b, out, false, formula);
    }
    // the first operand keeps its own scale
    if let Some(operands) = unscaled([a, b], scale).filter(|_| up_a == 0) {
        let is_done = storing!(out.width(), S => if width <= Width::W128 {
            wide::<S, 2, 2>(
                cx,
                operands,
                out,
                #[inline(always)]
                |[a, b]| S::of_words(or_null(equal(a, b), a)),
            )
        } else {
            wide::<S, 4, 2>(
                cx,
                operands,
                out,
                #[inline(always)]
                |[a, b]| S::of_words(or_null(equal(a, b), a)),
            )
        })?;
        if is_done {
            return Ok(());
        }
    }
    let is_scalar = a.is_scalar() && b.is_scalar();
    storing!(out.width(), S => reading!(a, I256, [W128, W256], |a| {
        rows::<S>(cx, out, is_scalar, |row| {
            let a: I256 = a.read(row);
            let b: I256 = b.cells.at(row);
            let is_equal = !a.is_null() && !b.is_null() && compare_at(a, up_a, b, up_b).is_eq();
            Ok(S::of(if is_equal { I256::NULL } else { a }))
        })
    }))
}

/// The greatest or the least of two decimals of one type, NULL only when
/// both are.
trait Extreme: Stored {
    fn pick<const IS_GREATEST: bool>(self, other: Self) -> Self;
}

/// [`Extreme::pick`] of integers, of which NULL is the smallest: no value is
/// less, and an order that starts one above it puts NULL last.
macro_rules! pick {
    ($a:expr, $b:expr, $rank:expr) => {{
        let (a, b) = ($a, $b);
        let is_first = if IS_GREATEST {
            a >= b
        } else {
            $rank(a) <= $rank(b)
        };
        is_first
    }};
}

macro_rules! narrow_extreme {
    ($($t:ty),*) => {$(
        impl Extreme for $t {
            #[inline(always)]
            fn pick<const IS_GREATEST: bool>(self, other: Self) -> Self {
                if pick!(self, other, |v: $t| v.wrapping_sub(1)) {
                    self
                } else {
                    other
                }
            }
        }
    )*};
}

narrow_extreme!(i8, i16, i32, i64);

impl Extreme for [u64; 2] {
    #[inline(always)]
    fn pick<const IS_GREATEST: bool>(self, other: Self) -> Self {
        let (a, b): (i128, i128) = (self.to(), other.to());
        if pick!(a, b, |v: i128| v.wrapping_sub(1)) {
            self
        } else {
            other
        }
    }
}

impl Extreme for [u64; 4] {
    #[inline(always)]
    fn pick<const IS_GREATEST: bool>(self, other: Self) -> Self {
        let (a, b): (I256, I256) = (self.to(), other.to());
        if pick!(a, b, |v: I256| v.sub(I256::of(1))) {
            self
        } else {
            other
        }
    }
}

/// Folds the values of an argument, or one value for every row, into the
/// result.
struct Fold<'a, S, const IS_GREATEST: bool> {
    out: &'a mut [S],
    values: &'a [S],
    is_same: bool,
}

impl<S: Extreme, const IS_GREATEST: bool> SimdTask for Fold<'_, S, IS_GREATEST> {
    type Output = ();

    #[inline(always)]
    fn run<I: Isa>(self, _: I) {
        if self.is_same {
            if let Some(&value) = self.values.first() {
                for slot in self.out.iter_mut() {
                    *slot = slot.pick::<IS_GREATEST>(value);
                }
            }
            return;
        }
        for (slot, &value) in self.out.iter_mut().zip(self.values) {
            *slot = slot.pick::<IS_GREATEST>(value);
        }
    }
}

fn extreme<const IS_GREATEST: bool>(
    cx: &mut Cx,
    args: &Args,
    out: &mut Vector,
) -> KernelResult<()> {
    storing!(out.width(), S => {
        let mut same = S::of(I256::NULL);
        let mut first = None;
        for index in 0..args.len() {
            let vector = args.get(index)?;
            if vector.is_scalar() {
                same = same.pick::<IS_GREATEST>(vector.first::<S>()?);
            } else if first.is_none() {
                first = Some(index);
            }
        }
        let Some(first) = first else {
            return out.set_scalar(same);
        };
        let values = out.dense::<S>(cx.rows)?;
        values.copy_from_slice(dense_values::<S>(cx, args.get(first)?)?);
        for index in first + 1..args.len() {
            let vector = args.get(index)?;
            if !vector.is_scalar() {
                let other = dense_values::<S>(cx, vector)?;
                dispatch(
                    cx.tier,
                    Fold::<S, IS_GREATEST> { out: values, values: other, is_same: false },
                );
            }
        }
        if same != S::of(I256::NULL) {
            dispatch(
                cx.tier,
                Fold::<S, IS_GREATEST> { out: values, values: &[same], is_same: true },
            );
        }
        Ok(())
    })
}
