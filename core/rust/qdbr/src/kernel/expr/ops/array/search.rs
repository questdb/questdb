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

//! ARRAY_DIM_LENGTH, ARRAY_POSITION and ARRAY_INSERTION_POINT: Java's
//! `ArrayDimLengthFunctionFactory`, `DoubleArrayPositionFunctionFactory` and
//! `DoubleArrayInsertionPointFunctionFactory`. INT_ARRAY_DEREFERENCE, which
//! PostgreSQL's catalogue queries apply to a column that is no array here, is
//! always 0.

use std::ops::Range;
use std::simd::cmp::SimdPartialOrd;
use std::simd::num::SimdFloat;

use crate::allocator::AcVec;
use crate::kernel::error::KernelResult;
use crate::kernel::expr::array::{double, Array, Element};
use crate::kernel::expr::errors::{ErrorKind, Fault, RowError};
use crate::kernel::expr::ops::arith::{is_finite, DOUBLE_TOLERANCE};
use crate::kernel::expr::ops::array::kernels::{
    compute_values, is_shared, keep_rows, load, Arrays,
};
use crate::kernel::expr::ops::array::reduce::not_one_dimensional;
use crate::kernel::expr::ops::array::{array_arg, check_call, extra};
use crate::kernel::expr::ops::kernels::{splat, LANES, V};
use crate::kernel::expr::ops::{convert_arg, Family};
use crate::kernel::expr::program::{Context, RawInstr};
use crate::kernel::expr::registry::{Args, Conversion, Cx, Kernel, Mode, Op, Staging};
use crate::kernel::expr::types::{nulls, SqlType};
use crate::kernel::expr::vector::{Sel, Vector, MAX_WIDTH};
use crate::kernel::simd::Tier;

pub(in crate::kernel::expr::ops) const FAMILY: Family = Family::new(resolve);

fn resolve(
    raw: &RawInstr,
    cx: &Context,
    conversions: &mut AcVec<Option<Conversion>>,
) -> KernelResult<Option<Op>> {
    match raw.name {
        "INT_ARRAY_DEREFERENCE" => Ok(Some(Op::Fixed { value: [0; MAX_WIDTH] })),
        "ARRAY_DIM_LENGTH" => {
            check_call(raw, 2, 1)?;
            if !array_arg(raw, cx, 0, conversions)? {
                return Ok(None);
            }
            convert_arg(raw, cx, 1, SqlType::INT, Mode::Implicit, conversions)?;
            Ok(Some(Op::Staged {
                kernel: Kernel::new("ARRAY_DIM_LENGTH", dim_length, true),
                staging: Staging { operand: dimension_first, keep: keep_measured },
            }))
        }
        "ARRAY_POSITION" | "ARRAY_INSERTION_POINT" => {
            let is_insertion = raw.name == "ARRAY_INSERTION_POINT";
            let count = if is_insertion {
                raw.args.len().clamp(2, 3)
            } else {
                2
            };
            check_call(raw, count, 1)?;
            if !array_arg(raw, cx, 0, conversions)? {
                return Ok(None);
            }
            convert_arg(raw, cx, 1, SqlType::DOUBLE, Mode::Implicit, conversions)?;
            if count == 3 {
                convert_arg(raw, cx, 2, SqlType::BOOLEAN, Mode::Implicit, conversions)?;
            }
            let kernel = if is_insertion {
                Kernel::new("ARRAY_INSERTION_POINT", insertion_point, true)
            } else {
                Kernel::new("ARRAY_POSITION", position, true)
            };
            Ok(Some(Op::Staged {
                kernel,
                staging: Staging {
                    operand: if count == 3 {
                        array_flag_value
                    } else {
                        array_value
                    },
                    keep: keep_searched,
                },
            }))
        }
        _ => Ok(None),
    }
}

/// Java reads the dimension first.
fn dimension_first(stage: usize, at: usize) -> Option<usize> {
    [1, 0].get(stage).copied().filter(|_| at == 0)
}

/// The dimensions of the arrays of argument 0, when its type tells.
fn known_dims(args: &Args) -> KernelResult<Option<usize>> {
    let ty = args.ty(0)?;
    Ok((!ty.has_weak_dims()).then(|| ty.array_dims()))
}

/// The rows whose dimension an array of the operand's type may have.
fn keep_measured(
    _: Tier,
    args: &Args,
    _: Range<usize>,
    rows: usize,
    sel: Sel,
    kept: &mut AcVec<u32>,
) -> KernelResult<()> {
    let dims = args.get(1)?.per_row::<i32>(rows)?;
    let known = known_dims(args)?.unwrap_or(usize::MAX);
    keep_rows(sel, kept, |row| {
        let dim = dims.at(row);
        Ok(dim > 0 && dim as usize <= known)
    })
}

/// The length of a dimension, which counts from 1.
fn dim_length(cx: &mut Cx, args: &Args, out: &mut Vector) -> KernelResult<()> {
    let arrays = Arrays::of(args, 0, cx.rows)?;
    let dims = args.get(1)?.per_row::<i32>(cx.rows)?;
    let known = known_dims(args)?;
    let position = extra(cx, 2, 0)?;
    compute_values(
        cx,
        is_shared(args)?,
        out,
        #[inline(always)]
        |row, _| {
            let dim = dims.at(row);
            if dim == nulls::INT {
                return Ok(nulls::INT);
            }
            let is_past = known.is_some_and(|known| dim as i64 > known as i64);
            if dim < 1 && known.is_some() || is_past {
                return Err(no_dimension(position, dim, known));
            }
            match arrays.at(row)? {
                Some(array) if dim < 1 || dim as usize > array.dims() => {
                    Err(no_dimension(position, dim, Some(array.dims())))
                }
                Some(array) => Ok(array.length(dim as usize - 1) as i32),
                None if dim < 1 => Err(no_dimension(position, dim, None)),
                None => Ok(nulls::INT),
            }
        },
    )
}

#[cold]
fn no_dimension(position: i64, dim: i32, dims: Option<usize>) -> Fault {
    let dims = dims.map_or(-1, |dims| dims as i64);
    RowError::new(ErrorKind::ArrayDimension, [position, dim as i64, dims]).into()
}

/// Java reads the value only for a one-dimensional array.
fn array_value(stage: usize, at: usize) -> Option<usize> {
    [0, 1].get(stage).copied().filter(|_| at == 0)
}

/// [`array_value`], with the flag of `insertion_point`, which Java
/// reads before the value.
fn array_flag_value(stage: usize, at: usize) -> Option<usize> {
    match (stage, at) {
        (0, 0) => Some(0),
        (1, 0) => Some(2),
        (1, 1) => Some(1),
        _ => None,
    }
}

fn keep_searched(
    _: Tier,
    args: &Args,
    _: Range<usize>,
    rows: usize,
    sel: Sel,
    kept: &mut AcVec<u32>,
) -> KernelResult<()> {
    let arrays = Arrays::of(args, 0, rows)?;
    keep_rows(sel, kept, |row| {
        Ok(arrays.at(row)?.is_some_and(|array| array.dims() == 1))
    })
}

/// The elements of `array` and the distance between them, or the error at
/// `position` when it has more than one dimension.
#[inline(always)]
fn one_dimension<'a>(array: &Array<'a>, position: i64) -> Result<Line<'a>, Fault> {
    if array.dims() != 1 {
        return Err(not_one_dimensional(position, 0));
    }
    let run = array.run(0, array.stride(0), array.len())?;
    Ok(Line {
        elements: run.elements,
        stride: run.stride,
        len: run.len,
    })
}

/// The elements of a one-dimensional array.
#[derive(Copy, Clone)]
struct Line<'a> {
    elements: &'a [Element],
    stride: usize,
    len: usize,
}

impl Line<'_> {
    #[inline(always)]
    fn at(&self, index: usize) -> f64 {
        let element = self.elements.get(index * self.stride);
        element.map_or(f64::from_bits(nulls::DOUBLE_BITS), double)
    }

    /// The first position from `from` on whose element `test` holds for.
    #[inline(always)]
    fn find(&self, from: usize, test: impl Fn(f64) -> bool) -> Option<usize> {
        (from..self.len).find(|&index| test(self.at(index)))
    }
}

/// The position, from 1, of the first element equal to a value, within the
/// tolerance, or NULL without one. A value that is NULL finds a NULL element.
fn position(cx: &mut Cx, args: &Args, out: &mut Vector) -> KernelResult<()> {
    let arrays = Arrays::of(args, 0, cx.rows)?;
    let values = args.get(1)?.per_row::<f64>(cx.rows)?;
    let array_at = extra(cx, 2, 0)?;
    compute_values(
        cx,
        is_shared(args)?,
        out,
        #[inline(always)]
        |row, _| {
            let Some(array) = arrays.at(row)? else {
                return Ok(nulls::INT);
            };
            let line = one_dimension(&array, array_at)?;
            let value = values.at(row);
            let found = if is_finite(value) {
                let equals = |x: f64| (x - value).abs() <= DOUBLE_TOLERANCE;
                // skips the chunks without the value
                let mut from = 0;
                if line.stride == 1 {
                    from = chunks_before(
                        line.elements,
                        #[inline(always)]
                        |x| {
                            (x - splat(value))
                                .abs()
                                .simd_le(splat(DOUBLE_TOLERANCE))
                                .any()
                        },
                    );
                }
                line.find(from, equals)
            } else {
                let mut from = 0;
                if line.stride == 1 {
                    from = chunks_before(
                        line.elements,
                        #[inline(always)]
                        |x| !x.is_finite().all(),
                    );
                }
                line.find(from, |x| !is_finite(x))
            };
            Ok(found.map_or(nulls::INT, |index| index as i32 + 1))
        },
    )
}

/// How many elements the whole chunks before the first one `test` holds for
/// have.
#[inline(always)]
fn chunks_before(elements: &[Element], test: impl Fn(V<f64>) -> bool) -> usize {
    let chunks = elements.as_chunks::<LANES>().0;
    let found = chunks.iter().position(
        #[inline(always)]
        |chunk| test(load(chunk)),
    );
    found.unwrap_or(chunks.len()) * LANES
}

/// The position, from 1, at which a value goes into a sorted array: before the
/// elements equal to it when the flag is set, else after them.
///
/// Java takes the position in an array without elements for a found one, so
/// the result there is 1, or 2 without the flag.
fn insertion_point(cx: &mut Cx, args: &Args, out: &mut Vector) -> KernelResult<()> {
    let arrays = Arrays::of(args, 0, cx.rows)?;
    let values = args.get(1)?.per_row::<f64>(cx.rows)?;
    let flags = match args.len() {
        3 => Some(args.get(2)?.per_row::<u8>(cx.rows)?),
        _ => None,
    };
    let array_at = extra(cx, args.len(), 0)?;
    compute_values(
        cx,
        is_shared(args)?,
        out,
        #[inline(always)]
        |row, _| {
            let Some(array) = arrays.at(row)? else {
                return Ok(nulls::INT);
            };
            let line = one_dimension(&array, array_at)?;
            let is_before = flags.is_some_and(|flags| flags.at(row) != 0);
            Ok(match search(line, values.at(row), is_before) {
                Ok(found) => found as i32 + if is_before { 1 } else { 2 },
                Err(point) => point as i32 + 1,
            })
        },
    )
}

/// `ArrayView.binarySearchDoubleValue1DArray`: the first element equal to
/// `value`, or the last one, or else the position `value` belongs at.
#[inline(always)]
fn search(line: Line, value: f64, is_first: bool) -> Result<usize, usize> {
    if line.len == 0 {
        return Ok(0);
    }
    let equals = |index: usize| (line.at(index) - value).abs() <= DOUBLE_TOLERANCE;
    let is_ascending = line.at(0) <= line.at(line.len - 1);
    // the positions still open: from `low` to `high`, exclusive
    let (mut low, mut high) = (0, line.len);
    while low < high {
        // the middle of the closed interval, as Java's
        let mid = low + (high - 1 - low) / 2;
        if equals(mid) {
            return Ok(if is_first {
                first_equal(low, mid, equals)
            } else {
                last_equal(mid, high - 1, equals)
            });
        }
        let middle = line.at(mid);
        let is_after = if is_ascending {
            middle < value
        } else {
            middle > value
        };
        if is_after {
            low = mid + 1;
        } else {
            high = mid;
        }
    }
    Err(low)
}

#[inline(always)]
fn first_equal(mut low: usize, mut found: usize, equals: impl Fn(usize) -> bool) -> usize {
    while low < found {
        let mid = low + (found - low) / 2;
        if equals(mid) {
            found = mid;
        } else {
            low = mid + 1;
        }
    }
    low
}

#[inline(always)]
fn last_equal(mut found: usize, mut high: usize, equals: impl Fn(usize) -> bool) -> usize {
    while found < high {
        let mid = found + (high - found).div_ceil(2);
        if equals(mid) {
            found = mid;
        } else {
            high = mid - 1;
        }
    }
    found
}
