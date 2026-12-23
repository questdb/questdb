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

//! CASE, CHOOSE and COALESCE over operands that all hold a value at every row:
//! each arm, from the last to the first, replaces the values at the rows it takes,
//! by mask. Where the operands compute with light kernels alone, that costs
//! less than to list the rows of each arm, to compute its operands there and
//! to write them back row by row, which the evaluator does otherwise.

use std::simd::cmp::SimdPartialEq;
use std::simd::num::SimdFloat;
use std::simd::{Mask, MaskElement};

use crate::kernel::error::{KernelError, KernelResult};
use crate::kernel::expr::ops::blocks::{equal, Cell, Operand, Source};
use crate::kernel::expr::ops::kernels::{is_true, splat, LANES, V};
use crate::kernel::expr::registry::{Args, Cx};
use crate::kernel::expr::rows::{null_value, nullify_infinite};
use crate::kernel::expr::types::{nulls, tag};
use crate::kernel::expr::vector::{Sel, Vector, MAX_WIDTH};
use crate::kernel::simd::{dispatch, Simd as Isa, SimdTask, Tier};

/// The value of the first arm whose condition holds, else the last argument
/// when `has_else`, else `null`.
pub fn case(
    cx: &mut Cx,
    args: &Args,
    out: &mut Vector,
    has_else: bool,
    null: &[u8; MAX_WIDTH],
) -> KernelResult<()> {
    match out.width() {
        1 => case_of::<u8>(cx, args, out, has_else, null),
        2 => case_of::<u16>(cx, args, out, has_else, null),
        4 => case_of::<u32>(cx, args, out, has_else, null),
        8 => case_of::<u64>(cx, args, out, has_else, null),
        16 => case_of::<[u64; 2]>(cx, args, out, has_else, null),
        32 => case_of::<[u64; 4]>(cx, args, out, has_else, null),
        width => Err(KernelError::invalid(format!(
            "no value is {width} bytes wide"
        ))),
    }
}

fn case_of<A: Cell>(
    cx: &mut Cx,
    args: &Args,
    out: &mut Vector,
    has_else: bool,
    null: &[u8; MAX_WIDTH],
) -> KernelResult<()> {
    let arms = (args.len() - has_else as usize) / 2;
    let mut rest = Some(if has_else {
        Operand::of(args.get(2 * arms)?, cx.rows)?
    } else {
        Operand::shared(null_value::<A>(null))
    });
    let values = out.dense::<A>(cx.rows)?;
    for arm in (0..arms).rev() {
        let condition = Operand::<u8>::of(args.get(2 * arm)?, cx.rows)?;
        let value = Operand::<A>::of(args.get(2 * arm + 1)?, cx.rows)?;
        replace(
            cx.tier,
            values,
            rest.take(),
            #[inline(always)]
            |block| (is_true(condition.block(block)), value.block(block)),
        )?;
    }
    Ok(())
}

/// The arm whose number the first argument holds, else the last argument when
/// `has_else`, else `null`.
pub fn choose(
    cx: &mut Cx,
    args: &Args,
    out: &mut Vector,
    has_else: bool,
    null: &[u8; MAX_WIDTH],
) -> KernelResult<()> {
    match out.width() {
        1 => choose_of::<u8>(cx, args, out, has_else, null),
        2 => choose_of::<u16>(cx, args, out, has_else, null),
        4 => choose_of::<u32>(cx, args, out, has_else, null),
        8 => choose_of::<u64>(cx, args, out, has_else, null),
        16 => choose_of::<[u64; 2]>(cx, args, out, has_else, null),
        32 => choose_of::<[u64; 4]>(cx, args, out, has_else, null),
        width => Err(KernelError::invalid(format!(
            "no value is {width} bytes wide"
        ))),
    }
}

fn choose_of<A: Cell>(
    cx: &mut Cx,
    args: &Args,
    out: &mut Vector,
    has_else: bool,
    null: &[u8; MAX_WIDTH],
) -> KernelResult<()> {
    let arms = args.len() - 1 - has_else as usize;
    let index = Operand::<i32>::of(args.get(0)?, cx.rows)?;
    let mut rest = Some(if has_else {
        Operand::of(args.get(arms + 1)?, cx.rows)?
    } else {
        Operand::shared(null_value::<A>(null))
    });
    let values = out.dense::<A>(cx.rows)?;
    for arm in 0..arms {
        let value = Operand::<A>::of(args.get(arm + 1)?, cx.rows)?;
        let number = splat(arm as i32);
        replace(
            cx.tier,
            values,
            rest.take(),
            #[inline(always)]
            |block| (index.block(block).simd_eq(number), value.block(block)),
        )?;
    }
    Ok(())
}

/// The first value that is present, as
/// [`split_present`](crate::kernel::expr::rows::split_present) tests it, else
/// the last. Past two values, a FLOAT or DOUBLE that is not finite reads as
/// NULL in the last too.
pub fn coalesce(
    cx: &mut Cx,
    args: &Args,
    out: &mut Vector,
    null: &[u8; MAX_WIDTH],
) -> KernelResult<()> {
    macro_rules! by_null {
        ($t:ty) => {{
            let null = splat(null_value::<$t>(null));
            coalesce_of::<$t, _>(
                cx,
                args,
                out,
                #[inline(always)]
                move |x: V<$t>| x.simd_ne(null),
            )
        }};
    }
    match cx.ty.tag() {
        tag::FLOAT => {
            coalesce_of::<f32, _>(
                cx,
                args,
                out,
                #[inline(always)]
                |x: V<f32>| x.is_finite(),
            )?;
            if args.len() > 2 {
                nullify_infinite(cx.tier, out, Sel::All(cx.rows), f32::NAN)?;
            }
            Ok(())
        }
        tag::DOUBLE => {
            coalesce_of::<f64, _>(
                cx,
                args,
                out,
                #[inline(always)]
                |x: V<f64>| x.is_finite(),
            )?;
            if args.len() > 2 {
                nullify_infinite(cx.tier, out, Sel::All(cx.rows), f64::NAN)?;
            }
            Ok(())
        }
        tag::INTERVAL => coalesce_of::<[u64; 2], _>(
            cx,
            args,
            out,
            #[inline(always)]
            |[start, _]| start.simd_ne(splat(nulls::LONG as u64)),
        ),
        _ => match out.width() {
            1 => by_null!(u8),
            2 => by_null!(u16),
            4 => by_null!(u32),
            8 => by_null!(u64),
            16 => {
                let null = null_value::<[u64; 2]>(null).map(splat);
                coalesce_of::<[u64; 2], _>(
                    cx,
                    args,
                    out,
                    #[inline(always)]
                    move |words| !equal(words, null),
                )
            }
            32 => {
                let null = null_value::<[u64; 4]>(null).map(splat);
                coalesce_of::<[u64; 4], _>(
                    cx,
                    args,
                    out,
                    #[inline(always)]
                    move |words| !equal(words, null),
                )
            }
            width => Err(KernelError::invalid(format!(
                "no value is {width} bytes wide"
            ))),
        },
    }
}

fn coalesce_of<A: Cell, M: MaskElement>(
    cx: &mut Cx,
    args: &Args,
    out: &mut Vector,
    is_present: impl Fn(A::Lanes) -> Mask<M, LANES> + Copy,
) -> KernelResult<()> {
    let last = args.len() - 1;
    let mut rest = Some(Operand::of(args.get(last)?, cx.rows)?);
    let values = out.dense::<A>(cx.rows)?;
    for index in (0..last).rev() {
        let value = Operand::<A>::of(args.get(index)?, cx.rows)?;
        replace(
            cx.tier,
            values,
            rest.take(),
            #[inline(always)]
            |block| {
                let value = value.block(block);
                (is_present(value), value)
            },
        )?;
    }
    Ok(())
}

/// Writes to `values` what `arm` returns for each block of [`LANES`] rows: the
/// rows it takes, and their values. The others take the value of `rest`, or
/// keep theirs without one.
fn replace<A: Cell, M: MaskElement>(
    tier: Tier,
    values: &mut [A],
    rest: Option<Operand<A>>,
    arm: impl Fn(usize) -> (Mask<M, LANES>, A::Lanes) + Copy,
) -> KernelResult<()> {
    dispatch(tier, Replace { values, rest, arm });
    Ok(())
}

struct Replace<'a, A: Cell, F> {
    values: &'a mut [A],
    rest: Option<Operand<'a, A>>,
    arm: F,
}

impl<A, M, F> SimdTask for Replace<'_, A, F>
where
    A: Cell,
    M: MaskElement,
    F: Fn(usize) -> (Mask<M, LANES>, A::Lanes) + Copy,
{
    type Output = ();

    #[inline(always)]
    fn run<S: Isa>(self, _: S) {
        let Self { values, rest, arm } = self;
        match rest {
            Some(rest) => blocks(
                values,
                #[inline(always)]
                |block, _| {
                    let (is_taken, value) = arm(block);
                    A::select(is_taken, value, rest.block(block))
                },
            ),
            None => blocks(
                values,
                #[inline(always)]
                |block, before| {
                    let (is_taken, value) = arm(block);
                    A::select(is_taken, value, before)
                },
            ),
        }
    }
}

/// Replaces each block of `values` with what `f` makes of it.
#[inline(always)]
fn blocks<A: Cell>(values: &mut [A], f: impl Fn(usize, A::Lanes) -> A::Lanes) {
    let (chunks, tail) = values.as_chunks_mut::<LANES>();
    let count = chunks.len();
    for (block, values) in chunks.iter_mut().enumerate() {
        *values = A::store(f(block, A::load(values)));
    }
    if !tail.is_empty() {
        let mut last = [A::default(); LANES];
        last[..tail.len()].copy_from_slice(tail);
        let last = A::store(f(count, A::load(&last)));
        tail.copy_from_slice(&last[..tail.len()]);
    }
}
