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

//! ARRAY_CUM_SUM, ARRAY_FLATTEN, ARRAY_MATMUL, ARRAY_REVERSE, ARRAY_SHIFT,
//! ARRAY_SORT and ARRAY_TRANSPOSE.
//!
//! A transposed array, and a flattened one without gaps, are derived arrays.
//! ARRAY_REVERSE, ARRAY_SHIFT and ARRAY_SORT rearrange the elements along the
//! last dimension, each row of an array on its own.

use crate::allocator::AcVec;
use crate::kernel::error::KernelResult;
use crate::kernel::expr::arena::Arena;
use crate::kernel::expr::array::{
    derive, double, to_int, write, write_1d, write_with, Array, Extent, Run,
};
use crate::kernel::expr::errors::{ErrorKind, Fault, RowError};
use crate::kernel::expr::ops::arith::is_finite;
use crate::kernel::expr::ops::array::kernels::{is_shared, keep_rows, next, Arrays, Limit, Shape};
use crate::kernel::expr::ops::array::{array_arg, check_call, extra};
use crate::kernel::expr::ops::text::kernels::compute;
use crate::kernel::expr::ops::{convert_arg, Family};
use crate::kernel::expr::program::{Context, RawInstr};
use crate::kernel::expr::registry::{
    one_by_one, Args, Conversion, Cx, Kernel, KernelFn, Mode, Op, Staging,
};
use crate::kernel::expr::types::{nulls, SqlType};
use crate::kernel::expr::vector::{Sel, Vector};
use crate::kernel::expr::view::View;
use crate::kernel::simd::Tier;
use std::ops::Range;

pub(in crate::kernel::expr::ops) const FAMILY: Family = Family::new(resolve);

const NULL: f64 = f64::from_bits(nulls::DOUBLE_BITS);

fn resolve(
    raw: &RawInstr,
    cx: &Context,
    conversions: &mut AcVec<Option<Conversion>>,
) -> KernelResult<Option<Op>> {
    let one = |run: KernelFn, extra: usize, conversions: &mut AcVec<Option<Conversion>>| {
        check_call(raw, 1, extra)?;
        let kernel = Kernel::new(run, extra > 0);
        Ok(array_arg(raw, cx, 0, conversions)?.then_some(Op::Kernel(kernel)))
    };
    match raw.name {
        "ARRAY_CUM_SUM" => one(cumulate, 1, conversions),
        "ARRAY_FLATTEN" => one(flatten, 0, conversions),
        "ARRAY_REVERSE" => one(reverse, 1, conversions),
        "ARRAY_TRANSPOSE" => one(transpose, 0, conversions),
        "ARRAY_MATMUL" => {
            check_call(raw, 2, 3)?;
            let is_array =
                array_arg(raw, cx, 0, conversions)? && array_arg(raw, cx, 1, conversions)?;
            let kernel = Kernel::new(multiply, true);
            Ok(is_array.then_some(Op::Kernel(kernel)))
        }
        "ARRAY_SHIFT" => {
            let count = raw.args.len().clamp(2, 3);
            check_call(raw, count, 1)?;
            if !array_arg(raw, cx, 0, conversions)? {
                return Ok(None);
            }
            convert_arg(raw, cx, 1, SqlType::INT, Mode::Implicit, conversions)?;
            if count == 3 {
                convert_arg(raw, cx, 2, SqlType::DOUBLE, Mode::Implicit, conversions)?;
            }
            Ok(Some(Op::Staged {
                kernel: Kernel::new(shift, true),
                staging: &Staging { operand: one_by_one, keep: keep_shifted },
            }))
        }
        "ARRAY_SORT" => {
            let count = raw.args.len().clamp(1, 3);
            check_call(raw, count, 1)?;
            if !array_arg(raw, cx, 0, conversions)? {
                return Ok(None);
            }
            for index in 1..count {
                convert_arg(
                    raw,
                    cx,
                    index,
                    SqlType::BOOLEAN,
                    Mode::Implicit,
                    conversions,
                )?;
            }
            Ok(Some(Op::Kernel(Kernel::new(sort, true))))
        }
        _ => Ok(None),
    }
}

/// An array of the shape of `array`, each row of which `f` computes from the
/// row of `array`.
#[inline(always)]
fn map_rows(
    array: &Array,
    limit: Limit,
    arena: &mut Arena,
    mut f: impl FnMut(Run, &mut [f64]),
) -> Result<View, Fault> {
    limit.check(array.len(), array.shape(), arena)?;
    Ok(write(
        arena,
        array.ty(),
        array.shape(),
        #[inline(always)]
        |out| {
            let mut rest = out;
            array.for_each_row(
                #[inline(always)]
                |run| {
                    f(run, next(&mut rest, run.len)?);
                    Ok(())
                },
            )
        },
    )?)
}

/// `DoubleArrayCumSumFunctionFactory.Cumulative`: the sums of the finite
/// elements up to each one, compensated; NULL when there is no such element.
fn cumulate(cx: &mut Cx, args: &Args, out: &mut Vector) -> KernelResult<()> {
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
                    if elems.is_empty() {
                        return Ok(View::NULL);
                    }
                    limit.check_1d(elems.len(), arena)?;
                    let mark = arena.mark();
                    let (mut sum, mut compensation) = (NULL, 0.0);
                    let result = write_1d(
                        arena,
                        elems.len(),
                        #[inline(always)]
                        |out| {
                            for (dst, element) in out.iter_mut().zip(elems) {
                                let value = double(element);
                                if is_finite(value) {
                                    if !is_finite(sum) && compensation == 0.0 {
                                        sum = 0.0;
                                    }
                                    let y = value - compensation;
                                    let t = sum + y;
                                    compensation = t - sum - y;
                                    sum = t;
                                }
                                *dst = sum;
                            }
                            Ok(())
                        },
                    )?;
                    if compensation == 0.0 && !is_finite(sum) {
                        arena.rewind(mark);
                        return Ok(View::NULL);
                    }
                    return Ok(result);
                }
                std::hint::cold_path();
                cumulate_row(&arrays, row, limit, arena)
            },
        );
    }
    compute(
        cx,
        is_shared(args)?,
        out,
        #[inline(always)]
        |row, arena| cumulate_row(&arrays, row, limit, arena),
    )
}

#[inline(always)]
fn cumulate_row(
    arrays: &Arrays,
    row: usize,
    limit: Limit,
    arena: &mut Arena,
) -> Result<View, Fault> {
    let Some(array) = arrays.at(row)? else {
        return Ok(View::NULL);
    };
    let shape = [to_int(array.len())];
    limit.check(array.len(), &shape, arena)?;
    let (mut sum, mut compensation) = (NULL, 0.0);
    let result = write(
        arena,
        array.ty().with_array_dims(1),
        &shape,
        #[inline(always)]
        |out| {
            let mut out = out.iter_mut();
            array.for_each(
                #[inline(always)]
                |value| {
                    if is_finite(value) {
                        if compensation == 0.0 && !is_finite(sum) {
                            sum = 0.0;
                        }
                        let y = value - compensation;
                        let t = sum + y;
                        compensation = t - sum - y;
                        sum = t;
                    }
                    if let Some(out) = out.next() {
                        *out = sum;
                    }
                },
            )
        },
    )?;
    let is_null = compensation == 0.0 && !is_finite(sum);
    Ok(if is_null { View::NULL } else { result })
}

fn flatten(cx: &mut Cx, args: &Args, out: &mut Vector) -> KernelResult<()> {
    let arrays = Arrays::of(args, 0, cx.rows)?;
    compute(
        cx,
        is_shared(args)?,
        out,
        #[inline(always)]
        |row, arena| {
            let Some(array) = arrays.at(row)? else {
                return Ok(View::NULL);
            };
            let ty = array.ty().with_array_dims(1);
            let length = to_int(array.len());
            if let Some(elements) = array.contiguous() {
                return derive(
                    arena,
                    ty,
                    #[inline(always)]
                    |shape, strides| {
                        shape.fill(length);
                        strides.fill(to_int(1));
                        Ok(Some(Extent { elements, is_contiguous: true }))
                    },
                );
            }
            Ok(write(
                arena,
                ty,
                &[length],
                #[inline(always)]
                |out| array.copy_to(out),
            )?)
        },
    )
}

/// `DerivedArrayView.transpose`: the dimensions in reverse order.
fn transpose(cx: &mut Cx, args: &Args, out: &mut Vector) -> KernelResult<()> {
    let arrays = Arrays::of(args, 0, cx.rows)?;
    compute(
        cx,
        is_shared(args)?,
        out,
        #[inline(always)]
        |row, arena| {
            let Some(array) = arrays.at(row)? else {
                return Ok(View::NULL);
            };
            let elements = array.elements_from(0)?;
            derive(
                arena,
                array.ty(),
                #[inline(always)]
                |shape, strides| {
                    for (dim, (length, stride)) in shape.iter_mut().zip(strides).rev().enumerate() {
                        *length = to_int(array.length(dim));
                        *stride = to_int(array.stride(dim));
                    }
                    let is_contiguous = array.contiguous().is_some() && array.dims() == 1;
                    Ok(Some(Extent { elements, is_contiguous }))
                },
            )
        },
    )
}

fn reverse(cx: &mut Cx, args: &Args, out: &mut Vector) -> KernelResult<()> {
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
                            for (dst, element) in out.iter_mut().rev().zip(elems) {
                                *dst = double(element);
                            }
                            Ok(())
                        },
                    )?);
                }
                match arrays.at(row)? {
                    Some(array) => map_rows(
                        &array,
                        limit,
                        arena,
                        #[inline(always)]
                        |run, out| {
                            if run.stride == 1 {
                                for (out, element) in out.iter_mut().rev().zip(run.elements) {
                                    *out = double(element);
                                }
                            } else {
                                run.copy_to(out);
                                out.reverse();
                            }
                        },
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
            Some(array) => map_rows(
                &array,
                limit,
                arena,
                #[inline(always)]
                |run, out| {
                    if run.stride == 1 {
                        for (out, element) in out.iter_mut().rev().zip(run.elements) {
                            *out = double(element);
                        }
                    } else {
                        run.copy_to(out);
                        out.reverse();
                    }
                },
            ),
            None => Ok(View::NULL),
        },
    )
}

/// Java reads the distance only for an array, and the fill only when
/// the array moves.
fn keep_shifted(
    _: Tier,
    args: &Args,
    stages: Range<usize>,
    rows: usize,
    sel: Sel,
    kept: &mut AcVec<u32>,
) -> KernelResult<()> {
    let arrays = Arrays::of(args, 0, rows)?;
    let distances = match stages.end {
        1 => None,
        _ => Some(args.get(1)?.per_row::<i32>(rows)?),
    };
    keep_rows(sel, kept, |row| {
        let moves = distances.is_none_or(|distances| distances.at(row) != 0);
        Ok(!arrays.is_null(row) && moves)
    })
}

/// Moves the elements of each row by a distance, forward when it is positive,
/// and fills the places they leave, with NULL by default. The distance NULL is
/// the most negative one, so it moves every element out.
fn shift(cx: &mut Cx, args: &Args, out: &mut Vector) -> KernelResult<()> {
    let arrays = Arrays::of(args, 0, cx.rows)?;
    let distances = args.get(1)?.per_row::<i32>(cx.rows)?;
    let fills = match args.len() {
        3 => Some(args.get(2)?.per_row::<f64>(cx.rows)?),
        _ => None,
    };
    let limit = Limit::of(cx, -1)?;
    compute(
        cx,
        is_shared(args)?,
        out,
        #[inline(always)]
        |row, arena| {
            let Some(array) = arrays.at(row)? else {
                return Ok(View::NULL);
            };
            let distance = distances.at(row);
            if distance == 0 {
                return Ok(arrays.view(row));
            }
            let fill = fills.map_or(NULL, |fills| fills.at(row));
            let places = distance.unsigned_abs() as usize;
            map_rows(
                &array,
                limit,
                arena,
                #[inline(always)]
                |run, out| {
                    let places = places.min(run.len);
                    let kept = run.len - places;
                    let (moved, left, from) = if distance > 0 {
                        let (left, moved) = out.split_at_mut(places);
                        (moved, left, 0)
                    } else {
                        let (moved, left) = out.split_at_mut(kept);
                        (moved, left, places)
                    };
                    left.fill(fill);
                    if kept > 0 {
                        let elements = run.elements.get(from * run.stride..).unwrap_or_default();
                        Run { elements, stride: run.stride, len: kept }.copy_to(moved);
                    }
                },
            )
        },
    )
}

/// `DoubleArraySortFunctionFactory.Sorter`: orders the elements of each row as
/// `Double.compare` does, or the reverse, with the NaNs, all of them NULL,
/// first or last. They come first in a descending order unless the call says
/// otherwise.
fn sort(cx: &mut Cx, args: &Args, out: &mut Vector) -> KernelResult<()> {
    let arrays = Arrays::of(args, 0, cx.rows)?;
    // Java reads the flags, which must be constants, once
    let flag = |index: usize| match args.len() {
        n if n > index => Ok(Some(args.get(index)?.first::<u8>()? == 1)),
        _ => Ok::<_, crate::kernel::error::KernelError>(None),
    };
    let is_descending = flag(1)?.unwrap_or(false);
    let is_null_first = flag(2)?.unwrap_or(is_descending);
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
                            for (dst, element) in out.iter_mut().zip(elems) {
                                *dst = double(element);
                            }
                            sort_row(out, is_descending, is_null_first);
                            Ok(())
                        },
                    )?);
                }
                match arrays.at(row)? {
                    Some(array) => map_rows(
                        &array,
                        limit,
                        arena,
                        #[inline(always)]
                        |run, out| {
                            run.copy_to(out);
                            sort_row(out, is_descending, is_null_first);
                        },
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
            Some(array) => map_rows(
                &array,
                limit,
                arena,
                #[inline(always)]
                |run, out| {
                    run.copy_to(out);
                    sort_row(out, is_descending, is_null_first);
                },
            ),
            None => Ok(View::NULL),
        },
    )
}

fn sort_row(values: &mut [f64], is_descending: bool, is_null_first: bool) {
    // moves the numbers to the front, in place
    let mut count = 0;
    for at in 0..values.len() {
        let value = values[at];
        values[count] = value;
        count += !value.is_nan() as usize;
    }
    let numbers = &mut values[..count];
    numbers.sort_unstable_by(f64::total_cmp);
    if is_descending {
        numbers.reverse();
    }
    if is_null_first {
        let nulls = values.len() - count;
        values.copy_within(..count, nulls);
        values[..nulls].fill(NULL);
    } else {
        values[count..].fill(NULL);
    }
}

/// `DoubleMatrixMultiplyFunctionFactory.multiply`: a one-dimensional array on
/// the left is a row, on the right a column. Each element adds its products up
/// in the order of the common dimension, from 0, without compensation.
fn multiply(cx: &mut Cx, args: &Args, out: &mut Vector) -> KernelResult<()> {
    let (lefts, rights) = (Arrays::of(args, 0, cx.rows)?, Arrays::of(args, 1, cx.rows)?);
    let (left_at, right_at) = (extra(cx, 2, 0)?, extra(cx, 2, 1)?);
    let limit = Limit::of(cx, left_at)?;
    compute(
        cx,
        is_shared(args)?,
        out,
        #[inline(always)]
        |row, arena| {
            let (Some(a), Some(b)) = (lefts.at(row)?, rights.at(row)?) else {
                return Ok(View::NULL);
            };
            let left = match a.dims() {
                1 => Matrix {
                    rows: 1,
                    cols: a.len(),
                    row_stride: 0,
                    col_stride: a.stride(0),
                },
                2 => Matrix::of(&a),
                _ => return Err(not_matrix(left_at, 0)),
            };
            let right = match b.dims() {
                1 => Matrix {
                    rows: b.len(),
                    cols: 1,
                    row_stride: b.stride(0),
                    col_stride: 0,
                },
                2 => Matrix::of(&b),
                _ => return Err(not_matrix(right_at, 1)),
            };
            if left.cols != right.rows {
                return Err(RowError::new(
                    ErrorKind::ArrayMatrixLengths,
                    [left_at, left.cols as i64, right.rows as i64],
                )
                .into());
            }
            let shape = Shape::of([left.rows, right.cols]);
            let shape = shape.as_slice();
            limit.check(left.rows.saturating_mul(right.cols), shape, arena)?;
            // rows of the right matrix with gaps between their elements are
            // read once for each row of the left one, so they close up first
            let is_packed = right.col_stride == 1 || right.cols <= 1;
            let scratch = if is_packed { 0 } else { b.len() };
            Ok(write_with(
                arena,
                SqlType::double_array(2),
                shape,
                scratch,
                #[inline(always)]
                |out, packed| {
                    if right.cols == 1 {
                        return multiply_column(&a, left, &b, right, out);
                    }
                    if !is_packed {
                        b.copy_to(packed)?;
                    }
                    let mut rows = out.chunks_exact_mut(right.cols.max(1));
                    for i in 0..left.rows {
                        let Some(target) = rows.next() else { break };
                        target.fill(0.0);
                        for k in 0..left.cols {
                            let factor = a.element(i * left.row_stride + k * left.col_stride)?;
                            if is_packed {
                                let run = b.run(k * right.row_stride, 1, right.cols)?;
                                for (out, element) in target.iter_mut().zip(run.elements) {
                                    *out += factor * double(element);
                                }
                            } else {
                                let run = packed.chunks_exact(right.cols).nth(k);
                                for (out, element) in target.iter_mut().zip(run.unwrap_or_default())
                                {
                                    *out += factor * element;
                                }
                            }
                        }
                    }
                    Ok(())
                },
            )?)
        },
    )
}

/// The lengths and the strides of an operand of a matrix product.
#[derive(Copy, Clone)]
struct Matrix {
    rows: usize,
    cols: usize,
    row_stride: usize,
    col_stride: usize,
}

impl Matrix {
    #[inline(always)]
    fn of(array: &Array) -> Self {
        Self {
            rows: array.length(0),
            cols: array.length(1),
            row_stride: array.stride(0),
            col_stride: array.stride(1),
        }
    }
}

/// The product of a matrix and a column, one sum per row.
#[inline(always)]
fn multiply_column(
    a: &Array,
    left: Matrix,
    b: &Array,
    right: Matrix,
    out: &mut [f64],
) -> KernelResult<()> {
    for (i, out) in out.iter_mut().enumerate() {
        let mut sum = 0.0;
        for k in 0..left.cols {
            let x = a.element(i * left.row_stride + k * left.col_stride)?;
            sum += x * b.element(k * right.row_stride)?;
        }
        *out = sum;
    }
    Ok(())
}

#[cold]
fn not_matrix(position: i64, side: i64) -> Fault {
    RowError::new(ErrorKind::ArrayNotMatrix, [position, side]).into()
}
