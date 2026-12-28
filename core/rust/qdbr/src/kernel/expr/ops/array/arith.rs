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

//! ARRAY_ADD, ARRAY_SUB, ARRAY_MUL and ARRAY_DIV of two arrays, or of an array
//! and a number, ARRAY_NEG and ARRAY_ROUND: Java's `DoubleArrayMath`,
//! `DoubleNegArrayFunctionFactory` and `DoubleArrayRoundFunctionFactory`.
//!
//! Two arrays broadcast: the shapes align at the last dimension, a dimension
//! one array lacks counts as length 1, and an array repeats along its
//! dimensions of length 1.

use std::simd::num::SimdFloat;
use std::simd::Select;

use crate::allocator::AcVec;
use crate::kernel::error::KernelResult;
use crate::kernel::expr::arena::Arena;
use crate::kernel::expr::array::{count, double, int, walk, write, write_1d, Array, Int, Run};
use crate::kernel::expr::errors::{ErrorKind, Fault};
use crate::kernel::expr::ops::array::kernels::{
    is_shared, map1, map1_elems, map2, map2_elems, next, shapes_error, Arrays, Limit, Shape,
};
use crate::kernel::expr::ops::array::{array_arg, check_call, extra, is_declared_array};
use crate::kernel::expr::ops::kernels::{splat, V};
use crate::kernel::expr::ops::round::{half_up, half_up_fraction, POW10_MAX};
use crate::kernel::expr::ops::text::kernels::compute;
use crate::kernel::expr::ops::{convert_arg, Family};
use crate::kernel::expr::program::{Context, RawInstr};
use crate::kernel::expr::registry::{Args, Conversion, Cx, Kernel, KernelFn, Mode, Op};
use crate::kernel::expr::rows;
use crate::kernel::expr::types::{nulls, tag, SqlType};
use crate::kernel::expr::vector::Vector;
use crate::kernel::expr::view::View;

pub(in crate::kernel::expr::ops) const FAMILY: Family = Family::new(resolve);

const ARRAY: i32 = tag::ARRAY as i32;

fn resolve(
    raw: &RawInstr,
    cx: &Context,
    conversions: &mut AcVec<Option<Conversion>>,
) -> KernelResult<Option<Op>> {
    // the kernels of two arrays, of an array and a number, and of a number and
    // an array
    let [both, right, left]: [KernelFn; 3] = match raw.name {
        "ARRAY_ADD" => [binary::<Add>, scalar::<Add>, scalar_first::<Add>],
        "ARRAY_SUB" => [binary::<Sub>, scalar::<Sub>, scalar_first::<Sub>],
        "ARRAY_MUL" => [binary::<Mul>, scalar::<Mul>, scalar_first::<Mul>],
        "ARRAY_DIV" => [binary::<Div>, scalar::<Div>, scalar_first::<Div>],
        "ARRAY_NEG" => {
            check_call(raw, 1, 1)?;
            let kernel = Kernel::new(negate, true);
            return Ok(array_arg(raw, cx, 0, conversions)?.then_some(Op::Kernel(kernel)));
        }
        "ARRAY_ROUND" => return round(raw, cx, conversions),
        _ => return Ok(None),
    };
    check_call(raw, 2, 2)?;
    let (run, first) = match (is_declared_array(raw, 0)?, is_declared_array(raw, 1)?) {
        (true, true) => {
            let is_array =
                array_arg(raw, cx, 0, conversions)? && array_arg(raw, cx, 1, conversions)?;
            let kernel = Kernel::new(both, true);
            return Ok(is_array.then_some(Op::Kernel(kernel)));
        }
        (true, false) => (right, 0),
        (false, true) => (left, 1),
        (false, false) => return Ok(None),
    };
    let number = 1 - first;
    for index in 0..2 {
        if index == number {
            convert_arg(raw, cx, index, SqlType::DOUBLE, Mode::Implicit, conversions)?;
        } else if !array_arg(raw, cx, index, conversions)? {
            return Ok(None);
        }
    }
    Ok(Some(Op::Guarded {
        kernel: Kernel::new(run, true),
        first: first as u8,
        guard: rows::keep_present::<ARRAY>,
    }))
}

/// An operation on two numbers, element by element.
trait Formula: 'static {
    fn apply(a: V<f64>, b: V<f64>) -> V<f64>;
}

macro_rules! formulas {
    ($($name:ident: $op:tt),*) => {$(
        struct $name;
        impl Formula for $name {
            #[inline(always)]
            fn apply(a: V<f64>, b: V<f64>) -> V<f64> {
                a $op b
            }
        }
    )*};
}

formulas!(Add: +, Sub: -, Mul: *, Div: /);

/// Writes the lengths of the array that broadcasts `a` and `b` to `out`, one
/// per dimension of the array of more dimensions. Returns `false` when they do
/// not broadcast.
fn broadcast(a: &Array, b: &Array, out: &mut [Int]) -> bool {
    const ONE: Int = 1i32.to_le_bytes();
    let dims = out.len();
    let length = |array: &Array, dim: usize| match (array.dims() + dim).checked_sub(dims) {
        Some(at) => array.shape().get(at).copied().unwrap_or(ONE),
        None => ONE,
    };
    for (dim, out) in out.iter_mut().enumerate() {
        let (a, b) = (length(a, dim), length(b, dim));
        *out = if a == ONE { b } else { a };
        if a != b && a != ONE && b != ONE {
            return false;
        }
    }
    true
}

fn binary<F: Formula>(cx: &mut Cx, args: &Args, out: &mut Vector) -> KernelResult<()> {
    let (left, right) = (Arrays::of(args, 0, cx.rows)?, Arrays::of(args, 1, cx.rows)?);
    let position = extra(cx, 2, 0)?;
    let limit = Limit::of(cx, -1)?;
    if left.is_1d_double() && right.is_1d_double() {
        return compute(
            cx,
            is_shared(args)?,
            out,
            #[inline(always)]
            |row, arena| {
                if let (Some(a), Some(b)) = (left.at_1d(row), right.at_1d(row)) {
                    let (Some(xs), Some(ys)) = (a, b) else {
                        return Ok(View::NULL);
                    };
                    if xs.len() == ys.len() {
                        limit.check_1d(xs.len(), arena)?;
                        return Ok(write_1d(
                            arena,
                            xs.len(),
                            #[inline(always)]
                            |out| {
                                map2_elems(xs, ys, out, F::apply);
                                Ok(())
                            },
                        )?);
                    }
                    if xs.len() == 1 {
                        let lhs = splat(double(&xs[0]));
                        limit.check_1d(ys.len(), arena)?;
                        return Ok(write_1d(
                            arena,
                            ys.len(),
                            #[inline(always)]
                            |out| {
                                map1_elems(
                                    ys,
                                    out,
                                    #[inline(always)]
                                    |y| F::apply(lhs, y),
                                );
                                Ok(())
                            },
                        )?);
                    }
                    if ys.len() == 1 {
                        let rhs = splat(double(&ys[0]));
                        limit.check_1d(xs.len(), arena)?;
                        return Ok(write_1d(
                            arena,
                            xs.len(),
                            #[inline(always)]
                            |out| {
                                map1_elems(
                                    xs,
                                    out,
                                    #[inline(always)]
                                    |x| F::apply(x, rhs),
                                );
                                Ok(())
                            },
                        )?);
                    }
                }
                std::hint::cold_path();
                binary_row::<F>(&left, &right, row, position, limit, arena)
            },
        );
    }
    compute(
        cx,
        is_shared(args)?,
        out,
        #[inline(always)]
        |row, arena| binary_row::<F>(&left, &right, row, position, limit, arena),
    )
}

#[inline(always)]
fn binary_row<F: Formula>(
    left: &Arrays,
    right: &Arrays,
    row: usize,
    position: i64,
    limit: Limit,
    arena: &mut Arena,
) -> Result<View, Fault> {
    let (Some(a), Some(b)) = (left.at(row)?, right.at(row)?) else {
        return Ok(View::NULL);
    };
    let ty = SqlType::double_array(a.dims().max(b.dims()));
    if a.shape() == b.shape() {
        limit.check(a.len(), a.shape(), arena)?;
        if let (Some(xs), Some(ys)) = (a.contiguous(), b.contiguous()) {
            let len = xs.len();
            let (x, y) = (
                Run { elements: xs, stride: 1, len },
                Run { elements: ys, stride: 1, len },
            );
            return Ok(write(
                arena,
                ty,
                a.shape(),
                #[inline(always)]
                |out| {
                    map2(x, y, out, F::apply);
                    Ok(())
                },
            )?);
        }
    }
    let mut shape = Shape::new(ty.array_dims())?;
    if !broadcast(&a, &b, shape.as_mut_slice()) {
        let kind = ErrorKind::ArrayShapesIncompatible;
        return Err(shapes_error(kind, position, &a, &b, arena));
    }
    let shape = shape.as_slice();
    limit.check(count(shape), shape, arena)?;
    Ok(write(
        arena,
        ty,
        shape,
        #[inline(always)]
        |out| broadcast_binary::<F>(&a, &b, shape, out),
    )?)
}

/// Writes the elements of `a` and `b`, broadcast to `shape`, to `out`.
#[inline(always)]
fn broadcast_binary<F: Formula>(
    a: &Array,
    b: &Array,
    shape: &[Int],
    out: &mut [f64],
) -> KernelResult<()> {
    let dims = shape.len();
    let (a_strides, b_strides) = (a.broadcast_strides(dims), b.broadcast_strides(dims));
    let inner = dims.saturating_sub(1);
    let len = shape.last().map_or(0, int);
    let mut rest = out;
    walk(
        shape,
        [&a_strides, &b_strides],
        #[inline(always)]
        |[at_a, at_b]| {
            let x = a.run(at_a, a_strides[inner], len)?;
            let y = b.run(at_b, b_strides[inner], len)?;
            map2(x, y, next(&mut rest, len)?, F::apply);
            Ok(())
        },
    )
}

fn scalar<F: Formula>(cx: &mut Cx, args: &Args, out: &mut Vector) -> KernelResult<()> {
    map_with(
        cx,
        args,
        [0, 1],
        out,
        #[inline(always)]
        |array, number| F::apply(array, number),
    )
}

fn scalar_first<F: Formula>(cx: &mut Cx, args: &Args, out: &mut Vector) -> KernelResult<()> {
    map_with(
        cx,
        args,
        [1, 0],
        out,
        #[inline(always)]
        |array, number| F::apply(number, array),
    )
}

/// Applies `f` to each element of the array, the first of the arguments
/// `indexes`, and the number of its row, the second.
#[inline(always)]
fn map_with(
    cx: &mut Cx,
    args: &Args,
    [array, number]: [usize; 2],
    out: &mut Vector,
    f: impl Fn(V<f64>, V<f64>) -> V<f64> + Copy,
) -> KernelResult<()> {
    let arrays = Arrays::of(args, array, cx.rows)?;
    let numbers = args.get(number)?.per_row::<f64>(cx.rows)?;
    let limit = Limit::of(cx, -1)?;
    if arrays.is_1d_double() {
        return compute(
            cx,
            is_shared(args)?,
            out,
            #[inline(always)]
            |row, arena| {
                if let Some(entry) = arrays.at_1d(row) {
                    let Some(elems) = entry else {
                        return Ok(View::NULL);
                    };
                    let number = splat(numbers.at(row));
                    limit.check_1d(elems.len(), arena)?;
                    return Ok(write_1d(
                        arena,
                        elems.len(),
                        #[inline(always)]
                        |out| {
                            map1_elems(
                                elems,
                                out,
                                #[inline(always)]
                                |x| f(x, number),
                            );
                            Ok(())
                        },
                    )?);
                }
                let Some(array) = arrays.at(row)? else {
                    return Ok(View::NULL);
                };
                let number = splat(numbers.at(row));
                map(
                    &array,
                    limit,
                    arena,
                    #[inline(always)]
                    |x| f(x, number),
                )
            },
        );
    }
    compute(
        cx,
        is_shared(args)?,
        out,
        #[inline(always)]
        |row, arena| {
            let Some(array) = arrays.at(row)? else {
                return Ok(View::NULL);
            };
            let number = splat(numbers.at(row));
            map(
                &array,
                limit,
                arena,
                #[inline(always)]
                |x| f(x, number),
            )
        },
    )
}

/// An array of the shape of `array`, whose elements are `f` of its own.
#[inline(always)]
pub(super) fn map(
    array: &Array,
    limit: Limit,
    arena: &mut Arena,
    f: impl Fn(V<f64>) -> V<f64> + Copy,
) -> Result<View, Fault> {
    limit.check(array.len(), array.shape(), arena)?;
    Ok(write(
        arena,
        array.ty(),
        array.shape(),
        #[inline(always)]
        |out| {
            let mut rest = out;
            array.for_each_run(
                #[inline(always)]
                |run| {
                    map1(run, next(&mut rest, run.len)?, f);
                    Ok(())
                },
            )
        },
    )?)
}

fn negate(cx: &mut Cx, args: &Args, out: &mut Vector) -> KernelResult<()> {
    let arrays = Arrays::of(args, 0, cx.rows)?;
    let limit = Limit::of(cx, -1)?;
    if arrays.is_1d_double() {
        return compute(
            cx,
            is_shared(args)?,
            out,
            #[inline(always)]
            |row, arena| {
                if let Some(entry) = arrays.at_1d(row) {
                    let Some(elems) = entry else {
                        return Ok(View::NULL);
                    };
                    limit.check_1d(elems.len(), arena)?;
                    return Ok(write_1d(
                        arena,
                        elems.len(),
                        #[inline(always)]
                        |out| {
                            map1_elems(
                                elems,
                                out,
                                #[inline(always)]
                                |x| -x,
                            );
                            Ok(())
                        },
                    )?);
                }
                match arrays.at(row)? {
                    Some(array) => map(
                        &array,
                        limit,
                        arena,
                        #[inline(always)]
                        |x| -x,
                    ),
                    None => Ok(View::NULL),
                }
            },
        );
    }
    compute(
        cx,
        is_shared(args)?,
        out,
        #[inline(always)]
        |row, arena| match arrays.at(row)? {
            Some(array) => map(
                &array,
                limit,
                arena,
                #[inline(always)]
                |x| -x,
            ),
            None => Ok(View::NULL),
        },
    )
}

fn round(
    raw: &RawInstr,
    cx: &Context,
    conversions: &mut AcVec<Option<Conversion>>,
) -> KernelResult<Option<Op>> {
    check_call(raw, 2, 1)?;
    if !array_arg(raw, cx, 0, conversions)? {
        return Ok(None);
    }
    convert_arg(raw, cx, 1, SqlType::INT, Mode::Implicit, conversions)?;
    let run: KernelFn = match cx.constant(raw, 1)? {
        Some(_) => round_to::<true>,
        None => round_to::<false>,
    };
    Ok(Some(Op::Guarded {
        kernel: Kernel::new(run, true),
        first: 0,
        guard: rows::keep_present::<ARRAY>,
    }))
}

/// Rounds half up to a number of places. An element that is not finite rounds
/// to NULL, and so does every one when the number is NULL or out of range.
///
/// Java rounds to 0 places in two ways that differ in the last bits: those it
/// uses for a constant number and for any other.
fn round_to<const IS_CONSTANT: bool>(
    cx: &mut Cx,
    args: &Args,
    out: &mut Vector,
) -> KernelResult<()> {
    const NULL: f64 = f64::from_bits(nulls::DOUBLE_BITS);
    let arrays = Arrays::of(args, 0, cx.rows)?;
    let places = args.get(1)?.per_row::<i32>(cx.rows)?;
    let limit = Limit::of(cx, -1)?;
    if arrays.is_1d_double() {
        return compute(
            cx,
            is_shared(args)?,
            out,
            #[inline(always)]
            |row, arena| {
                if let Some(entry) = arrays.at_1d(row) {
                    let Some(elems) = entry else {
                        return Ok(View::NULL);
                    };
                    let places = places.at(row);
                    let is_fraction = IS_CONSTANT && (0..POW10_MAX - 2).contains(&places);
                    let places_vec = splat(places);
                    limit.check_1d(elems.len(), arena)?;
                    return Ok(write_1d(
                        arena,
                        elems.len(),
                        #[inline(always)]
                        |out| {
                            map1_elems(
                                elems,
                                out,
                                #[inline(always)]
                                |x| {
                                    let rounded = if is_fraction {
                                        half_up_fraction(x, places_vec)
                                    } else {
                                        half_up(x, places_vec)
                                    };
                                    x.is_finite().select(rounded, splat(NULL))
                                },
                            );
                            Ok(())
                        },
                    )?);
                }
                std::hint::cold_path();
                let Some(array) = arrays.at(row)? else {
                    return Ok(View::NULL);
                };
                let places = places.at(row);
                let is_fraction = IS_CONSTANT && (0..POW10_MAX - 2).contains(&places);
                let places_vec = splat(places);
                map(
                    &array,
                    limit,
                    arena,
                    #[inline(always)]
                    |x| {
                        let rounded = if is_fraction {
                            half_up_fraction(x, places_vec)
                        } else {
                            half_up(x, places_vec)
                        };
                        x.is_finite().select(rounded, splat(NULL))
                    },
                )
            },
        );
    }
    compute(
        cx,
        is_shared(args)?,
        out,
        #[inline(always)]
        |row, arena| {
            let Some(array) = arrays.at(row)? else {
                return Ok(View::NULL);
            };
            let places = places.at(row);
            let is_fraction = IS_CONSTANT && (0..POW10_MAX - 2).contains(&places);
            let places = splat(places);
            map(
                &array,
                limit,
                arena,
                #[inline(always)]
                |x| {
                    let rounded = if is_fraction {
                        half_up_fraction(x, places)
                    } else {
                        half_up(x, places)
                    };
                    x.is_finite().select(rounded, splat(NULL))
                },
            )
        },
    )
}
