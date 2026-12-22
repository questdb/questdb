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

//! ARRAY_LITERAL, ARRAY_STACK and ARRAY_BUILD: Java's
//! `ArrayCreateFunctionFactory` and `BuildArrayFunctionFactory`.
//!
//! - `ARRAY_LITERAL(number, ...)` holds the numbers in row-major order; the
//!   immediates after the declared types are its lengths. Java has this name
//!   for the next one too.
//! - `ARRAY_STACK(limit, array, ...)` puts arrays of one shape side by side
//!   along a new first dimension.
//! - `ARRAY_BUILD(limit, size, filler, ...)` has one row of `size` elements
//!   per filler: the elements of an array, as many as fit, or one number for
//!   all. With one filler, the result is that row.
//!
//! Java compares the number of elements with the limit before it reads the
//! later operands, so the limit of the last two is an operand here: only an
//! operand can decide which rows evaluate the next ones.

use crate::allocator::AcVec;
use crate::kernel::error::{KernelError, KernelResult};
use crate::kernel::expr::arena::Arena;
use crate::kernel::expr::array::{self, to_int, write, write_rows, Array, Int};
use crate::kernel::expr::errors::{ErrorKind, Fault, RowError};
use crate::kernel::expr::ops::array::kernels::{is_shared, keep_rows, next, Arrays, Limit, Shape};
use crate::kernel::expr::ops::array::{array_arg, check_call, extra, is_declared_array};
use crate::kernel::expr::ops::text::kernels::compute;
use crate::kernel::expr::ops::{convert_arg, Family};
use crate::kernel::expr::program::{Context, RawInstr};
use crate::kernel::expr::registry::{Args, Conversion, Cx, Kernel, Mode, Op, Staging};
use crate::kernel::expr::types::{nulls, tag, SqlType};
use crate::kernel::expr::vector::{PerRow, Sel, Vector};
use crate::kernel::expr::view::View;
use crate::kernel::simd::Tier;
use std::ops::Range;

pub(in crate::kernel::expr::ops) const FAMILY: Family = Family::new(resolve);

const NULL: f64 = f64::from_bits(nulls::DOUBLE_BITS);

/// The longest dimension: `ArrayView.DIM_MAX_LEN`.
const MAX_LENGTH: i64 = (1 << 28) - 1;

fn resolve(
    raw: &RawInstr,
    cx: &Context,
    conversions: &mut AcVec<Option<Conversion>>,
) -> KernelResult<Option<Op>> {
    let count = raw.args.len();
    match raw.name {
        "ARRAY_LITERAL" => {
            check_call(raw, count, raw.ty.array_dims())?;
            let lengths = raw.imms.iter().skip(count);
            let elements = lengths.fold(1i64, |elements, &len| elements.saturating_mul(len));
            if elements != count as i64 {
                return Err(KernelError::invalid(format!(
                    "ARRAY_LITERAL of {count} numbers has another shape"
                )));
            }
            for index in 0..count {
                // TRUE is 1
                let target = match cx.arg_type(raw, index)?.tag() {
                    tag::BOOLEAN => SqlType::BOOLEAN,
                    _ => SqlType::DOUBLE,
                };
                convert_arg(raw, cx, index, target, Mode::Implicit, conversions)?;
            }
            Ok(Some(Op::Kernel(Kernel::new(
                "ARRAY_LITERAL",
                literal,
                false,
            ))))
        }
        "ARRAY_STACK" => {
            check_call(raw, count.max(2), count.max(2) - 1)?;
            convert_arg(raw, cx, 0, SqlType::LONG, Mode::Implicit, conversions)?;
            for index in 1..count {
                if !array_arg(raw, cx, index, conversions)? {
                    return Ok(None);
                }
            }
            Ok(Some(Op::Staged {
                kernel: Kernel::new("ARRAY_STACK", stack, true),
                staging: Staging { operand: limit_first, keep: keep_stacked },
            }))
        }
        "ARRAY_BUILD" => {
            check_call(raw, count.max(3), 2)?;
            convert_arg(raw, cx, 0, SqlType::LONG, Mode::Implicit, conversions)?;
            for index in 1..count {
                if is_declared_array(raw, index)? {
                    if !array_arg(raw, cx, index, conversions)? {
                        return Ok(None);
                    }
                } else {
                    let target = if index == 1 {
                        SqlType::LONG
                    } else {
                        SqlType::DOUBLE
                    };
                    convert_arg(raw, cx, index, target, Mode::Implicit, conversions)?;
                }
            }
            Ok(Some(Op::Staged {
                kernel: Kernel::new("ARRAY_BUILD", build, true),
                staging: Staging { operand: limit_first, keep: keep_built },
            }))
        }
        _ => Ok(None),
    }
}

/// The limit and the operand after it, then the others one by one.
fn limit_first(stage: usize, at: usize) -> Option<usize> {
    match (stage, at) {
        (0, 0) => Some(0),
        (0, 1) => Some(1),
        (1.., 0) => Some(stage + 1),
        _ => None,
    }
}

/// The limit in the first operand, for errors at `position`.
fn limit_of(args: &Args, position: i64) -> KernelResult<Limit> {
    let max = args.get(0)?.first::<i64>()?;
    let max = usize::try_from(max)
        .map_err(|_| KernelError::invalid(format!("an array limit of {max} elements")))?;
    Ok(Limit { max, position })
}

/// All rows have one shape, so the elements go into the arena column by
/// column, without a look at the types of the operands for each row.
fn literal(cx: &mut Cx, args: &Args, out: &mut Vector) -> KernelResult<()> {
    let count = args.len();
    let dims = cx.ty.array_dims();
    let mut shape = Shape::new(dims)?;
    let lengths = shape.as_mut_slice();
    for (index, length) in lengths.iter_mut().enumerate() {
        *length = to_int(extra(cx, count, index)? as usize);
    }
    let shape = shape.as_slice();
    let is_shared = is_shared(args)?;
    let rows = if is_shared { 1 } else { cx.rows };
    let sel = if is_shared { Sel::All(1) } else { cx.sel };
    let failures = &*cx.failures;
    let (views, arena) = out.views(rows)?;
    write_rows(
        arena,
        cx.ty,
        shape,
        sel.len(),
        |grid| {
            for index in 0..count {
                let arg = args.get(index)?;
                if args.ty(index)?.tag() == tag::BOOLEAN {
                    let values = arg.per_row::<u8>(rows)?;
                    grid.set(index, |at| values.at(sel.row(at)) as f64);
                } else {
                    let values = arg.per_row::<f64>(rows)?;
                    grid.set(index, |at| values.at(sel.row(at)));
                }
            }
            Ok(())
        },
        |at, view| {
            let row = sel.row(at);
            if let Some(out) = views.get_mut(row) {
                let is_failed = !is_shared && failures.is_failed(row);
                *out = if is_failed { View::NULL } else { view };
            }
        },
    )?;
    if is_shared {
        out.share_first()?;
    }
    Ok(())
}

/// The lengths of `count` arrays like `first`, side by side.
#[inline(always)]
fn stacked_shape(first: &Array, count: usize) -> KernelResult<Shape> {
    let mut shape = Shape::new(first.dims() + 1)?;
    if let [length, inner @ ..] = shape.as_mut_slice() {
        *length = to_int(count);
        inner.copy_from_slice(first.shape());
    }
    Ok(shape)
}

/// Java stops at the first array that is NULL or differs in its shape.
fn keep_stacked(
    _: Tier,
    args: &Args,
    stages: Range<usize>,
    rows: usize,
    sel: Sel,
    kept: &mut AcVec<u32>,
) -> KernelResult<()> {
    let limit = limit_of(args, 0)?;
    let firsts = Arrays::of(args, 1, rows)?;
    keep_rows(sel, kept, |row| {
        let Some(first) = firsts.at(row)? else {
            return Ok(false);
        };
        if first.len().saturating_mul(args.len() - 1) > limit.max {
            return Ok(false);
        }
        // the first stage has the first array, and each after it one more
        for index in stages.start.max(1) + 1..=stages.end {
            match Arrays::of(args, index, rows)?.at(row)? {
                Some(array) if array.shape() == first.shape() => {}
                _ => return Ok(false),
            }
        }
        Ok(true)
    })
}

/// The arrays side by side, NULL when one of them is.
fn stack(cx: &mut Cx, args: &Args, out: &mut Vector) -> KernelResult<()> {
    let rows = cx.rows;
    let count = args.len();
    let firsts = Arrays::of(args, 1, rows)?;
    let limit = limit_of(args, extra(cx, count, 0)?)?;
    let ty = cx.ty;
    let imms = cx.imms;
    compute(
        cx,
        is_shared(args)?,
        out,
        #[inline(always)]
        |row, arena| {
            let Some(first) = firsts.at(row)? else {
                return Ok(View::NULL);
            };
            let shape = stacked_shape(&first, count - 1)?;
            let shape = shape.as_slice();
            limit.check(array::count(shape), shape, arena)?;
            // the first array that is NULL or of another shape decides
            for index in 2..count {
                match Arrays::of(args, index, rows)?.at(row)? {
                    None => return Ok(View::NULL),
                    Some(array) if array.shape() != first.shape() => {
                        let position = imms.get(count + index - 1).copied().unwrap_or(-1);
                        return Err(RowError::new(ErrorKind::ArraySubShape, [position]).into());
                    }
                    Some(_) => {}
                }
            }
            Ok(write(
                arena,
                ty,
                shape,
                #[inline(always)]
                |out| {
                    let mut rest = out;
                    for index in 1..count {
                        if let Some(array) = Arrays::of(args, index, rows)?.at(row)? {
                            array.copy_to(next(&mut rest, first.len())?)?;
                        }
                    }
                    Ok(())
                },
            )?)
        },
    )
}

/// The operand that sets the length of the rows of ARRAY_BUILD.
#[derive(Copy, Clone)]
enum Size<'a> {
    /// A number.
    Number(PerRow<'a, i64>),
    /// An array of as many elements.
    Like(Arrays<'a>),
}

impl<'a> Size<'a> {
    fn of(args: &Args<'a>, rows: usize) -> KernelResult<Self> {
        Ok(match args.ty(1)?.tag() {
            tag::ARRAY => Self::Like(Arrays::of(args, 1, rows)?),
            _ => Self::Number(args.get(1)?.per_row(rows)?),
        })
    }

    /// The length for `row`, or `None` for NULL; the error for one no array
    /// has names `position`.
    #[inline(always)]
    fn at(&self, row: usize, position: i64) -> Result<Option<usize>, Fault> {
        let size = match self {
            Self::Number(sizes) => match sizes.at(row) {
                nulls::LONG => return Ok(None),
                size => size,
            },
            Self::Like(arrays) => match arrays.at(row)? {
                Some(array) => array.len() as i64,
                None => return Ok(None),
            },
        };
        if !(0..=MAX_LENGTH).contains(&size) {
            return Err(RowError::new(ErrorKind::ArrayBuildSize, [position, size]).into());
        }
        Ok(Some(size as usize))
    }
}

/// The rows whose size is one an array may have: no filler drops a row.
fn keep_built(
    _: Tier,
    args: &Args,
    _: Range<usize>,
    rows: usize,
    sel: Sel,
    kept: &mut AcVec<u32>,
) -> KernelResult<()> {
    let limit = limit_of(args, 0)?;
    let sizes = Size::of(args, rows)?;
    let fillers = args.len() - 2;
    keep_rows(sel, kept, |row| match sizes.at(row, 0) {
        Ok(Some(size)) => Ok(size * fillers <= limit.max),
        Ok(None) | Err(Fault::Value(_)) => Ok(false),
        Err(Fault::Kernel(error)) => Err(error),
    })
}

fn build(cx: &mut Cx, args: &Args, out: &mut Vector) -> KernelResult<()> {
    let rows = cx.rows;
    let sizes = Size::of(args, rows)?;
    let size_at = extra(cx, args.len(), 0)?;
    let limit = limit_of(args, extra(cx, args.len(), 1)?)?;
    let ty = cx.ty;
    let fillers = args.len() - 2;
    if ty.array_dims() != 1 + (fillers > 1) as usize {
        return Err(KernelError::invalid(format!(
            "an array of {fillers} rows and the type {}",
            ty.code()
        )));
    }
    compute(
        cx,
        is_shared(args)?,
        out,
        #[inline(always)]
        |row, arena| match sizes.at(row, size_at)? {
            Some(size) => build_row(args, row, rows, ty, size, limit, arena),
            None => Ok(View::NULL),
        },
    )
}

#[inline(always)]
fn build_row(
    args: &Args,
    row: usize,
    rows: usize,
    ty: SqlType,
    size: usize,
    limit: Limit,
    arena: &mut Arena,
) -> Result<View, Fault> {
    let fillers = args.len() - 2;
    let lengths: [Int; 2] = [to_int(fillers), to_int(size)];
    let shape = if fillers == 1 {
        &lengths[1..]
    } else {
        &lengths[..]
    };
    limit.check(array::count(shape), shape, arena)?;
    Ok(write(
        arena,
        ty,
        shape,
        #[inline(always)]
        |out| {
            let mut rest = out;
            for index in 2..args.len() {
                let target = next(&mut rest, size)?;
                if args.ty(index)?.tag() != tag::ARRAY {
                    target.fill(args.get(index)?.per_row::<f64>(rows)?.at(row));
                    continue;
                }
                match Arrays::of(args, index, rows)?.at(row)? {
                    Some(array) => {
                        let len = array.len().min(size);
                        let (elements, rest) = target.split_at_mut(len);
                        array.copy_to(elements)?;
                        rest.fill(NULL);
                    }
                    None => target.fill(NULL),
                }
            }
            Ok(())
        },
    )?)
}
