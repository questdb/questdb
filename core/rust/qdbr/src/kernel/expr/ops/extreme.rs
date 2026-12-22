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

//! GREATEST and LEAST over numbers, DATE and
//! TIMESTAMP; those of decimals are in `ops/decimal`.
//!
//! The arguments read as DOUBLE when the result is a FLOAT or a DOUBLE, else as
//! LONG, and the result narrows to the type of the call. NULL arguments do not
//! count. When all are NULL the result is NULL, a DOUBLE one as the infinity
//! the comparison starts from.

use crate::allocator::AcVec;
use crate::kernel::error::KernelResult;
use crate::kernel::expr::ops::kernels::{splat, Lane, Operand, LANES, V};
use crate::kernel::expr::ops::{convert_arg, Family};
use crate::kernel::expr::program::{Context, RawInstr};
use crate::kernel::expr::registry::{Args, Conversion, Cx, Kernel, KernelFn, Mode, Op};
use crate::kernel::expr::types::{nulls, tag, SqlType};
use crate::kernel::expr::vector::Vector;
use crate::kernel::simd::{dispatch, Simd as Isa, SimdTask};
use std::marker::PhantomData;
use std::simd::cmp::{SimdPartialEq, SimdPartialOrd};
use std::simd::num::{SimdFloat, SimdInt};
use std::simd::{Mask, Select};

pub(super) const FAMILY: Family = Family::new(resolve);

fn resolve(
    raw: &RawInstr,
    cx: &Context,
    conversions: &mut AcVec<Option<Conversion>>,
) -> KernelResult<Option<Op>> {
    let is_greatest = match raw.name {
        "GREATEST" => true,
        "LEAST" => false,
        _ => return Ok(None),
    };
    fn run<A: Extreme, R: Narrowed<A>>(is_greatest: bool) -> KernelFn {
        if is_greatest {
            extreme::<true, A, R>
        } else {
            extreme::<false, A, R>
        }
    }
    let kernel = match raw.ty.tag() {
        tag::BYTE => run::<i64, i8>(is_greatest),
        tag::SHORT => run::<i64, i16>(is_greatest),
        tag::INT => run::<i64, i32>(is_greatest),
        tag::LONG | tag::DATE | tag::TIMESTAMP => run::<i64, i64>(is_greatest),
        tag::FLOAT => run::<f64, f32>(is_greatest),
        tag::DOUBLE => run::<f64, f64>(is_greatest),
        _ => return Ok(None),
    };
    if raw.args.is_empty() {
        return Ok(None);
    }
    let is_floating = matches!(raw.ty.tag(), tag::FLOAT | tag::DOUBLE);
    for index in 0..raw.args.len() {
        let from = cx.arg_type(raw, index)?;
        let (target, mode) = if is_floating && from.is_decimal() {
            (SqlType::DOUBLE, Mode::Cast)
        } else if is_floating {
            (SqlType::DOUBLE, Mode::Implicit)
        } else if raw.ty.is_timestamp() && (from == SqlType::DATE || from.is_timestamp()) {
            // a timestamp compares in the precision of the result
            (raw.ty, Mode::Compare)
        } else {
            (SqlType::LONG, Mode::Implicit)
        };
        convert_arg(raw, cx, index, target, mode, conversions)?;
    }
    let name = if is_greatest { "GREATEST" } else { "LEAST" };
    Ok(Some(Op::Kernel(Kernel::new(name, kernel, false))))
}

/// The type the arguments read as.
trait Extreme: Lane {
    /// What no argument leaves.
    fn start<const IS_GREATEST: bool>() -> V<Self>;

    /// `winner`, unless `value` is present and wins.
    fn pick<const IS_GREATEST: bool>(winner: V<Self>, value: V<Self>) -> V<Self>;
}

impl Extreme for i64 {
    #[inline(always)]
    fn start<const IS_GREATEST: bool>() -> V<i64> {
        splat(nulls::LONG)
    }

    #[inline(always)]
    fn pick<const IS_GREATEST: bool>(winner: V<i64>, value: V<i64>) -> V<i64> {
        // NULL is the smallest value, so no value is less, and an order that
        // starts one above it puts NULL last
        let wins = if IS_GREATEST {
            value.simd_gt(winner)
        } else {
            (value - splat(1)).simd_lt(winner - splat(1))
        };
        wins.select(value, winner)
    }
}

impl Extreme for f64 {
    #[inline(always)]
    fn start<const IS_GREATEST: bool>() -> V<f64> {
        splat(if IS_GREATEST {
            f64::NEG_INFINITY
        } else {
            f64::INFINITY
        })
    }

    /// `Math.max` and `Math.min`, for which 0.0 is greater than -0.0.
    #[inline(always)]
    fn pick<const IS_GREATEST: bool>(winner: V<f64>, value: V<f64>) -> V<f64> {
        let (wins, either) = if IS_GREATEST {
            (
                value.simd_gt(winner),
                V::from_bits(value.to_bits() & winner.to_bits()),
            )
        } else {
            (
                value.simd_lt(winner),
                V::from_bits(value.to_bits() | winner.to_bits()),
            )
        };
        let picked = value
            .simd_eq(winner)
            .select(either, wins.select(value, winner));
        value.is_finite().select(picked, winner)
    }
}

/// The type of the result, to which the extreme narrows as a cast does.
trait Narrowed<A: Lane>: Lane {
    fn narrow(value: V<A>) -> V<Self>;
}

impl Narrowed<i64> for i8 {
    #[inline(always)]
    fn narrow(value: V<i64>) -> V<i8> {
        value.cast()
    }
}

impl Narrowed<i64> for i16 {
    #[inline(always)]
    fn narrow(value: V<i64>) -> V<i16> {
        value.cast()
    }
}

impl Narrowed<i64> for i32 {
    #[inline(always)]
    fn narrow(value: V<i64>) -> V<i32> {
        let is_null: Mask<i32, LANES> = value.simd_eq(splat(nulls::LONG)).cast();
        is_null.select(splat(nulls::INT), value.cast())
    }
}

impl Narrowed<i64> for i64 {
    #[inline(always)]
    fn narrow(value: V<i64>) -> V<i64> {
        value
    }
}

impl Narrowed<f64> for f32 {
    /// A value past the range of a FLOAT is NULL.
    #[inline(always)]
    fn narrow(value: V<f64>) -> V<f32> {
        value
            .abs()
            .simd_le(splat(f32::MAX as f64))
            .select(value, splat(f64::NAN))
            .cast()
    }
}

impl Narrowed<f64> for f64 {
    #[inline(always)]
    fn narrow(value: V<f64>) -> V<f64> {
        value
    }
}

fn extreme<const IS_GREATEST: bool, A: Extreme, R: Narrowed<A>>(
    cx: &mut Cx,
    args: &Args,
    out: &mut Vector,
) -> KernelResult<()> {
    let mut rows = cx.rows;
    let mut is_scalar = true;
    for index in 0..args.len() {
        is_scalar &= args.get(index)?.is_scalar();
    }
    if is_scalar {
        // one value, and a vector of rows no reader has
        rows = 1;
    }
    let values = out.dense::<R>(rows)?;
    dispatch(
        cx.tier,
        Fold::<IS_GREATEST, A, R> { args, out: values, read: PhantomData },
    )?;
    if is_scalar {
        out.share_first()?;
    }
    Ok(())
}

struct Fold<'a, const IS_GREATEST: bool, A, R> {
    args: &'a Args<'a>,
    out: &'a mut [R],
    read: PhantomData<A>,
}

/// The vectors that fold at once: enough that reading an argument costs little
/// against folding it.
const BLOCK: usize = 32;

impl<const IS_GREATEST: bool, A: Extreme, R: Narrowed<A>> SimdTask for Fold<'_, IS_GREATEST, A, R> {
    type Output = KernelResult<()>;

    #[inline(always)]
    fn run<S: Isa>(self, _: S) -> KernelResult<()> {
        let Self { args, out, .. } = self;
        let rows = out.len();
        for (block, out) in out.chunks_mut(BLOCK * LANES).enumerate() {
            let from = block * BLOCK * LANES;
            let mut winners = [A::start::<IS_GREATEST>(); BLOCK];
            for index in 0..args.len() {
                match Operand::<A>::of_rows(args.get(index)?, rows)? {
                    Operand::Scalar(value) => {
                        for winner in winners.iter_mut() {
                            *winner = A::pick::<IS_GREATEST>(*winner, value);
                        }
                    }
                    Operand::Dense(values) => {
                        let values = values.get(from..from + out.len()).unwrap_or_default();
                        for (winner, values) in winners.iter_mut().zip(values.chunks(LANES)) {
                            let value = V::load_or_default(values);
                            *winner = A::pick::<IS_GREATEST>(*winner, value);
                        }
                    }
                }
            }
            for (out, winner) in out.chunks_mut(LANES).zip(winners) {
                R::narrow(winner).store_select(out, Mask::splat(true));
            }
        }
        Ok(())
    }
}
