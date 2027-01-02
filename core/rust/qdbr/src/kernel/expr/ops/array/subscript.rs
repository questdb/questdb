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

//! ARRAY_SUBSCRIPT: Java's `DoubleArrayAccessFunctionFactory`. INT_INTERVAL is the `:` operator
//! between the bounds of a slice, and STRING_ARRAY_SUBSCRIPT picks an item of
//! a constant text array: the arguments after the index are the items.
//!
//! The subscripts follow the array in the call, each a LONG that selects one
//! position along its dimension, or an INTERVAL that keeps those from its
//! lower to its upper bound. They count from 1, or from the end when they are
//! negative. With a LONG for every dimension the result is an element;
//! otherwise it is an array derived from the operand.
//!
//! Java reads a subscript only when no earlier one decides the row, so the
//! operands evaluate in stages.

use crate::allocator::AcVec;
use crate::kernel::error::{KernelError, KernelResult};
use crate::kernel::expr::arena::Arena;
use crate::kernel::expr::array::{count, derive, double, to_int, Array, Element, Extent, MAX_DIMS};
use crate::kernel::expr::errors::{ErrorKind, Fault, RowError};
use crate::kernel::expr::ops::array::kernels::{compute_values, is_shared, keep_rows, Arrays};
use crate::kernel::expr::ops::array::{array_arg, check_call, extra};
use crate::kernel::expr::ops::text::kernels::compute;
use crate::kernel::expr::ops::{convert_arg, Family};
use crate::kernel::expr::program::{Context, RawInstr};
use crate::kernel::expr::registry::{
    one_by_one, Args, Conversion, Cx, Kernel, KernelFn, Mode, Op, Staging,
};
use crate::kernel::expr::types::{null_bytes, nulls, tag, SqlType};
use crate::kernel::expr::vector::{PerRow, Sel, Vector};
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
    if raw.name == "INT_INTERVAL" {
        check_call(raw, raw.args.len().clamp(1, 2), 0)?;
        for index in 0..raw.args.len() {
            convert_arg(raw, cx, index, SqlType::INT, Mode::Implicit, conversions)?;
        }
        return Ok(Some(Op::Kernel(Kernel::new(interval, false))));
    }
    if raw.name == "STRING_ARRAY_SUBSCRIPT" {
        let count = raw.args.len();
        check_call(raw, count.max(2), 1)?;
        convert_arg(raw, cx, 0, SqlType::INT, Mode::Implicit, conversions)?;
        for index in 1..count {
            convert_arg(raw, cx, index, SqlType::STRING, Mode::Implicit, conversions)?;
        }
        let kernel = Kernel::new(item, false);
        return Ok(Some(Op::Kernel(kernel)));
    }
    if raw.name != "ARRAY_SUBSCRIPT" {
        return Ok(None);
    }
    let count = raw.args.len();
    if !(2..=MAX_DIMS + 1).contains(&count) {
        return Err(KernelError::invalid(format!(
            "ARRAY_SUBSCRIPT of {count} arguments"
        )));
    }
    check_call(raw, count, count - 1)?;
    if !array_arg(raw, cx, 0, conversions)? {
        return Ok(None);
    }
    let is_element = raw.ty == SqlType::DOUBLE;
    let ty = cx.arg_type(raw, 0)?;
    let dims = ty.array_dims();
    let has_room = count - 1 == dims || count - 1 < dims && !is_element;
    if ty.tag() == tag::ARRAY && (ty.has_weak_dims() || !has_room) {
        return Err(KernelError::invalid(format!(
            "ARRAY_SUBSCRIPT of {} subscripts of {ty}",
            count - 1
        )));
    }
    let (mut is_constant, mut is_null) = (true, false);
    for index in 1..count {
        let arg = cx.arg(raw, index)?;
        if arg.ty.tag() == tag::INTERVAL {
            if is_element {
                return Ok(None);
            }
            is_constant = false;
            continue;
        }
        is_constant &= cx.constant(raw, index)?.is_some();
        is_null |= is_null_constant(cx, raw, index)?;
        convert_arg(raw, cx, index, SqlType::LONG, Mode::Implicit, conversions)?;
    }
    if is_element && is_constant && is_null {
        // Java does not evaluate the array
        conversions.clear();
        let value = null_bytes(raw.ty).unwrap_or_default();
        return Ok(Some(cx.fixed(value)?));
    }
    let run: KernelFn = match raw.ty.tag() {
        _ if is_element => element,
        tag::ARRAY => slice,
        _ => return Ok(None),
    };
    Ok(Some(Op::Staged {
        kernel: Kernel::new(run, true),
        staging: &Staging { operand: one_by_one, keep },
    }))
}

/// The bounds as LONGs; without an upper one it is the largest LONG.
fn interval(cx: &mut Cx, args: &Args, out: &mut Vector) -> KernelResult<()> {
    let lower = args.get(0)?.per_row::<i32>(cx.rows)?;
    let upper = match args.len() {
        1 => None,
        _ => Some(args.get(1)?.per_row::<i32>(cx.rows)?),
    };
    let bound = |value: i32| match value {
        nulls::INT => nulls::LONG as u64,
        value => value as i64 as u64,
    };
    compute_values(
        cx,
        is_shared(args)?,
        out,
        #[inline(always)]
        |row, _| {
            let upper = upper.map_or(i64::MAX as u64, |upper| bound(upper.at(row)));
            Ok([bound(lower.at(row)), upper])
        },
    )
}

/// The item at an index that counts from 0, or NULL where Java reads
/// outside of its list. The immediate is 1 for an array with its only item at
/// every index.
fn item(cx: &mut Cx, args: &Args, out: &mut Vector) -> KernelResult<()> {
    let indexes = args.get(0)?.per_row::<i32>(cx.rows)?;
    let is_everywhere = extra(cx, args.len(), 0)? != 0;
    let rows = cx.rows;
    compute(
        cx,
        is_shared(args)?,
        out,
        #[inline(always)]
        |row, _| {
            let index = if is_everywhere { 0 } else { indexes.at(row) };
            match usize::try_from(index) {
                Ok(index) if index < args.len() - 1 => {
                    Ok(args.get(index + 1)?.per_row::<View>(rows)?.at(row))
                }
                _ => Ok(View::NULL),
            }
        },
    )
}

/// Whether argument `index` is the constant NULL, of any integer type.
fn is_null_constant(cx: &Context, raw: &RawInstr, index: usize) -> KernelResult<bool> {
    let arg = cx.arg(raw, index)?;
    let Some(value) = cx.constant(raw, index)? else {
        return Ok(false);
    };
    if arg.ty.tag() == tag::NULL {
        return Ok(true);
    }
    let (Some(width), Some(null)) = (arg.ty.fixed_width(), null_bytes(arg.ty)) else {
        return Ok(false);
    };
    let has_null = matches!(arg.ty.tag(), tag::INT | tag::LONG | tag::CHAR);
    Ok(has_null && value.get(..width) == null.get(..width))
}

/// A subscript, for all rows.
#[derive(Copy, Clone)]
enum Subscript<'a> {
    Index(PerRow<'a, i64>),
    Range(PerRow<'a, [u64; 2]>),
}

impl<'a> Subscript<'a> {
    #[inline(always)]
    fn of(args: &Args<'a>, index: usize, rows: usize) -> KernelResult<Self> {
        let arg = args.get(index)?;
        Ok(match args.ty(index)?.tag() {
            tag::INTERVAL => Self::Range(arg.per_row(rows)?),
            _ => Self::Index(arg.per_row(rows)?),
        })
    }
}

/// The position a subscript selects along its dimension.
enum Position {
    At(usize),
    /// None, or NULL.
    None,
}

/// The position the subscript `index` selects among `len`. Subscript `dim`,
/// from 1, is at argument `dim` of the call, and at `position` in the text.
/// The dimension an error for 0 shows is `shown`.
#[inline(always)]
fn position(
    index: i64,
    len: usize,
    dim: usize,
    shown: usize,
    position: i64,
) -> Result<Position, Fault> {
    if index == nulls::LONG {
        return Ok(Position::None);
    }
    if index == 0 {
        return Err(at_zero(shown, position));
    }
    if index as i32 as i64 != index {
        return Err(overflow(index, dim, position));
    }
    let at = if index < 0 {
        index + len as i64
    } else {
        index - 1
    };
    Ok(match usize::try_from(at) {
        Ok(at) if at < len => Position::At(at),
        _ => Position::None,
    })
}

#[cold]
fn at_zero(dim: usize, position: i64) -> Fault {
    RowError::new(ErrorKind::ArrayIndexZero, [position, dim as i64]).into()
}

#[cold]
fn overflow(index: i64, dim: usize, position: i64) -> Fault {
    let args = [position, dim as i64, index];
    RowError::new(ErrorKind::ArrayIndexOverflow, args).into()
}

/// The rows that need the next subscript: those whose array has the positions
/// the subscripts so far ask for. A row that fails here fails in the kernel.
fn keep(
    _: Tier,
    args: &Args,
    stages: Range<usize>,
    rows: usize,
    sel: Sel,
    kept: &mut AcVec<u32>,
) -> KernelResult<()> {
    let arrays = Arrays::of(args, 0, rows)?;
    keep_rows(sel, kept, |row| {
        let Some(array) = arrays.at(row)? else {
            return Ok(false);
        };
        for dim in stages.start.max(1)..stages.end {
            let len = array.length(dim - 1);
            let is_open = match Subscript::of(args, dim, rows)? {
                Subscript::Index(index) => {
                    matches!(
                        position(index.at(row), len, dim, dim, 0),
                        Ok(Position::At(_))
                    )
                }
                Subscript::Range(range) => matches!(bounds(range.at(row), len, 0, 0), Ok(Some(_))),
            };
            if !is_open {
                return Ok(false);
            }
        }
        Ok(true)
    })
}

/// `DoubleArrayAccessFunctionFactory.element`.
fn element(cx: &mut Cx, args: &Args, out: &mut Vector) -> KernelResult<()> {
    let rows = cx.rows;
    let arrays = Arrays::of(args, 0, rows)?;
    let imms = cx.imms;
    let at = |index: usize| imms.get(args.len() + index).copied().unwrap_or_default();
    // one or two subscripts are the common case: no look at the arguments for
    // each row
    match args.len() {
        2 => {
            let (first, at_first) = (args.get(1)?.per_row::<i64>(rows)?, at(0));
            if arrays.is_1d_double() {
                return compute_values(
                    cx,
                    is_shared(args)?,
                    out,
                    #[inline(always)]
                    |row, _| {
                        if let Some(entry) = arrays.at_1d(row) {
                            let Some(elems) = entry else {
                                return Ok(NULL);
                            };
                            return match position(first.at(row), elems.len(), 1, 1, at_first)? {
                                Position::At(at) => Ok(double(&elems[at])),
                                Position::None => Ok(NULL),
                            };
                        }
                        let Some(array) = arrays.at(row)? else {
                            return Ok(NULL);
                        };
                        match position(first.at(row), array.length(0), 1, 1, at_first)? {
                            Position::At(at) => Ok(array.element(at * array.stride(0))?),
                            Position::None => Ok(NULL),
                        }
                    },
                );
            }
            compute_values(
                cx,
                is_shared(args)?,
                out,
                #[inline(always)]
                |row, _| {
                    let Some(array) = arrays.at(row)? else {
                        return Ok(NULL);
                    };
                    match position(first.at(row), array.length(0), 1, 1, at_first)? {
                        Position::At(at) => Ok(array.element(at * array.stride(0))?),
                        Position::None => Ok(NULL),
                    }
                },
            )
        }
        _ => compute_values(
            cx,
            is_shared(args)?,
            out,
            #[inline(always)]
            |row, _| {
                let Some(array) = arrays.at(row)? else {
                    return Ok(NULL);
                };
                let mut index = 0;
                for dim in 1..args.len() {
                    let subscript = args.get(dim)?.per_row::<i64>(rows)?.at(row);
                    let len = array.length(dim - 1);
                    match position(subscript, len, dim, dim, at(dim - 1))? {
                        Position::At(at) => index += at * array.stride(dim - 1),
                        Position::None => return Ok(NULL),
                    }
                }
                Ok(array.element(index)?)
            },
        ),
    }
}

/// The positions a range keeps among `len`: from the first to the second,
/// exclusive. `None` for a bound that is NULL. Java casts a bound to INT, the
/// type of the operands of the `:` operator.
#[inline(always)]
fn bounds(
    interval: [u64; 2],
    len: usize,
    dim: usize,
    position: i64,
) -> Result<Option<(usize, usize)>, Fault> {
    let [lower, upper] = interval.map(|bound| bound as i64);
    if lower == nulls::LONG || upper == nulls::LONG {
        return Ok(None);
    }
    let resolve = |bound: i64, which: i64| match bound {
        // no upper bound
        i64::MAX => Ok(usize::MAX),
        0 => Err(slice_bound(dim, which, position)),
        1.. => Ok(bound as usize - 1),
        _ => Ok((bound + len as i64).max(0) as usize),
    };
    Ok(Some((resolve(lower, 0)?, resolve(upper, 1)?)))
}

#[cold]
fn slice_bound(dim: usize, which: i64, position: i64) -> Fault {
    let args = [position, dim as i64, which];
    RowError::new(ErrorKind::ArraySliceBoundZero, args).into()
}

/// `DoubleArrayAccessFunctionFactory.slice`.
fn slice(cx: &mut Cx, args: &Args, out: &mut Vector) -> KernelResult<()> {
    let rows = cx.rows;
    let arrays = Arrays::of(args, 0, rows)?;
    let imms = cx.imms;
    let at = |index: usize| imms.get(args.len() + index).copied().unwrap_or_default();
    extra(cx, args.len(), args.len().saturating_sub(2))?;
    compute(
        cx,
        is_shared(args)?,
        out,
        #[inline(always)]
        |row, arena| match arrays.at(row)? {
            Some(array) => slice_row(&array, args, row, rows, at, arena),
            None => Ok(View::NULL),
        },
    )
}

#[inline(always)]
fn slice_row(
    array: &Array,
    args: &Args,
    row: usize,
    rows: usize,
    at: impl Fn(usize) -> i64,
    arena: &mut Arena,
) -> Result<View, Fault> {
    let mut slice = Slice::of(array);
    let mut dim = 0;
    for index in 1..args.len() {
        let len = slice.length(dim);
        match Subscript::of(args, index, rows)? {
            Subscript::Range(range) => {
                let Some((lower, upper)) = bounds(range.at(row), len, dim + 1, at(index - 1))?
                else {
                    return Ok(View::NULL);
                };
                slice.keep(dim, lower, upper);
                dim += 1;
            }
            Subscript::Index(subscript) => {
                let subscript = subscript.at(row);
                match position(subscript, len, index, dim + 1, at(index - 1))? {
                    Position::At(at) => {
                        slice.keep(dim, at, at + 1);
                        slice.remove(dim);
                    }
                    Position::None => return Ok(View::NULL),
                }
            }
        }
    }
    slice.store(array, arena)
}

/// The array that remains of another one: Java's `DerivedArrayView`.
struct Slice {
    lengths: [usize; MAX_DIMS],
    strides: [usize; MAX_DIMS],
    dims: usize,
    offset: usize,
    is_contiguous: bool,
}

impl Slice {
    #[inline(always)]
    fn of(array: &Array) -> Self {
        let (mut lengths, mut strides) = ([0; MAX_DIMS], [0; MAX_DIMS]);
        let dims = array.dims();
        for dim in 0..dims {
            lengths[dim % MAX_DIMS] = array.length(dim);
            strides[dim % MAX_DIMS] = array.stride(dim);
        }
        Self {
            lengths,
            strides,
            dims,
            offset: 0,
            is_contiguous: array.contiguous().is_some(),
        }
    }

    #[inline(always)]
    fn length(&self, dim: usize) -> usize {
        self.lengths.get(dim).copied().unwrap_or_default()
    }

    /// Keeps the positions from `lower` to `upper`, exclusive, along
    /// dimension `dim`: `DerivedArrayView.slice`.
    #[inline(always)]
    fn keep(&mut self, dim: usize, lower: usize, upper: usize) {
        let dim = dim % MAX_DIMS;
        let upper = upper.min(self.lengths[dim]);
        if lower == 0 && upper == self.lengths[dim] {
            return;
        }
        if self.lengths[..dim].iter().any(|&length| length > 1) {
            self.is_contiguous = false;
        }
        if lower < upper {
            self.offset += lower * self.strides[dim];
            self.lengths[dim] = upper - lower;
        } else {
            self.lengths[dim] = 0;
            self.is_contiguous = true;
        }
    }

    #[inline(always)]
    fn remove(&mut self, dim: usize) {
        self.lengths.copy_within(dim + 1.., dim);
        self.strides.copy_within(dim + 1.., dim);
        self.dims -= 1;
    }

    /// Writes the header of the array, which reads the elements of `array`.
    #[inline(always)]
    fn store(&self, array: &Array, arena: &mut Arena) -> Result<View, Fault> {
        derive(
            arena,
            array.ty().with_array_dims(self.dims),
            #[inline(always)]
            |shape, strides| {
                for (out, length) in shape.iter_mut().zip(self.lengths) {
                    *out = to_int(length);
                }
                for (out, stride) in strides.iter_mut().zip(self.strides) {
                    *out = to_int(stride);
                }
                let elements: &[Element] = match count(shape) {
                    0 => &[],
                    _ => array.elements_from(self.offset)?,
                };
                Ok(Some(Extent { elements, is_contiguous: self.is_contiguous }))
            },
        )
    }
}
