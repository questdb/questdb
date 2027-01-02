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

//! ARRAY_ELEMENTWISE: `array_elem_sum`, `array_elem_avg`, `array_elem_min` and
//! `array_elem_max`, Java's `AbstractDoubleArrayElemFunction`.
//!
//! The result has, along each dimension, the length of the longest operand,
//! and each of its elements combines the finite elements at its position. A
//! NULL operand counts for nothing, as an operand too short for a position
//! does there.

use std::simd::cmp::{SimdPartialEq, SimdPartialOrd};
use std::simd::num::SimdFloat;
use std::simd::{Mask, Select};

use crate::allocator::AcVec;
use crate::kernel::error::{KernelError, KernelResult};
use crate::kernel::expr::arena::Arena;
use crate::kernel::expr::array::{
    count, int, walk, write_1d_with, write_with, Array, Element, Int, Run, MAX_DIMS,
};
use crate::kernel::expr::errors::{ErrorKind, Fault, RowError};
use crate::kernel::expr::ops::array::kernels::{
    is_shared, load_doubles, store_doubles, Arrays, Lanes, Limit, Shape,
};
use crate::kernel::expr::ops::array::{array_arg, extra};
use crate::kernel::expr::ops::kernels::{splat, LANES, V};
use crate::kernel::expr::ops::text::kernels::compute;
use crate::kernel::expr::ops::Family;
use crate::kernel::expr::program::{Context, RawInstr};
use crate::kernel::expr::registry::{Args, Conversion, Cx, Kernel, KernelFn, Op};
use crate::kernel::expr::types::{nulls, SqlType};
use crate::kernel::expr::vector::Vector;
use crate::kernel::expr::view::View;

pub(in crate::kernel::expr::ops) const FAMILY: Family = Family::new(resolve);

const NULL: f64 = f64::from_bits(nulls::DOUBLE_BITS);

/// What the first immediate of a call names: Java tells the functions apart by
/// the class of the overload, `NativeExpressions.ARRAY_ELEM_*`.
pub(in crate::kernel::expr) mod function {
    pub const SUM: i64 = 0;
    pub const AVG: i64 = 1;
    pub const MIN: i64 = 2;
    pub const MAX: i64 = 3;
}

fn resolve(
    raw: &RawInstr,
    cx: &Context,
    conversions: &mut AcVec<Option<Conversion>>,
) -> KernelResult<Option<Op>> {
    if raw.name != "ARRAY_ELEMENTWISE" {
        return Ok(None);
    }
    let run: KernelFn = match raw.imms.get(raw.args.len()) {
        Some(&function::SUM) => combine::<Sum>,
        Some(&function::AVG) => combine::<Avg>,
        Some(&function::MIN) => combine::<Min>,
        Some(&function::MAX) => combine::<Max>,
        code => {
            return Err(KernelError::invalid(format!(
                "ARRAY_ELEMENTWISE of the function {code:?}"
            )))
        }
    };
    for index in 0..raw.args.len() {
        if !array_arg(raw, cx, index, conversions)? {
            return Ok(None);
        }
    }
    Ok(Some(Op::Kernel(Kernel::new(run, true))))
}

/// The numbers of [`LANES`] elements of the result: the value so far, NaN when
/// there is none, and what the function keeps beside it.
#[derive(Copy, Clone)]
struct Partial {
    value: V<f64>,
    compensation: V<f64>,
    count: V<f64>,
}

/// How the elements at one position combine.
trait Combine: 'static {
    /// How many numbers each element keeps beside its value.
    const KEPT: usize;

    /// Adds the finite lanes of `x`.
    fn add(partial: Partial, x: V<f64>) -> Partial;

    /// The element of the result.
    fn finish(partial: Partial) -> V<f64> {
        partial.value
    }
}

struct Sum;
struct Avg;
struct Min;
struct Max;

impl Combine for Sum {
    const KEPT: usize = 1;

    /// `kahanAccumulate`: a sum that is not finite starts again.
    #[inline(always)]
    fn add(partial: Partial, x: V<f64>) -> Partial {
        let Partial { value, compensation, count } = partial;
        let (takes, adds) = (x.is_finite(), x.is_finite() & value.is_finite());
        let y = x - compensation;
        let t = value + y;
        Partial {
            value: adds.select(t, takes.select(x, value)),
            compensation: adds.select((t - value) - y, compensation),
            count: takes.select(count + splat(1.0), count),
        }
    }
}

impl Combine for Avg {
    const KEPT: usize = 2;

    #[inline(always)]
    fn add(partial: Partial, x: V<f64>) -> Partial {
        Sum::add(partial, x)
    }

    #[inline(always)]
    fn finish(partial: Partial) -> V<f64> {
        let Partial { value, count, .. } = partial;
        count.simd_gt(splat(0.0)).select(value / count, value)
    }
}

/// Takes the finite lanes of `x` that `is_better` than the value, or the first.
#[inline(always)]
fn choose(partial: Partial, x: V<f64>, is_better: Mask<i64, LANES>) -> Partial {
    let takes = x.is_finite() & (is_better | !partial.value.is_finite());
    Partial { value: takes.select(x, partial.value), ..partial }
}

// as `Math.min` and `Math.max`, -0.0 is less than 0.0

impl Combine for Min {
    const KEPT: usize = 0;

    #[inline(always)]
    fn add(partial: Partial, x: V<f64>) -> Partial {
        let value = partial.value;
        let is_better = x.simd_lt(value) | (x.simd_eq(value) & x.is_sign_negative());
        choose(partial, x, is_better)
    }
}

impl Combine for Max {
    const KEPT: usize = 0;

    #[inline(always)]
    fn add(partial: Partial, x: V<f64>) -> Partial {
        let value = partial.value;
        let is_better = x.simd_gt(value) | (x.simd_eq(value) & x.is_sign_positive());
        choose(partial, x, is_better)
    }
}

/// Maximum arity handled by the stack-cached 1D fast path without heap allocation.
const MAX_FAST_1D_ARGS: usize = 8;

fn combine<C: Combine>(cx: &mut Cx, args: &Args, out: &mut Vector) -> KernelResult<()> {
    let n = args.len();
    let rows = cx.rows;
    let position = extra(cx, n, 1)?;
    let limit = Limit::of(cx, -1)?;
    let declared = (!cx.ty.has_weak_dims()).then(|| cx.ty.array_dims());
    if declared == Some(1) && n > 0 && n <= MAX_FAST_1D_ARGS {
        let mut ops = [Arrays::of(args, 0, rows)?; MAX_FAST_1D_ARGS];
        let mut all_1d = ops[0].is_1d_double();
        for (slot, index) in ops.iter_mut().zip(0..n).skip(1) {
            *slot = Arrays::of(args, index, rows)?;
            all_1d &= slot.is_1d_double();
        }
        if all_1d {
            let ops = &ops[..n];
            return compute(
                cx,
                is_shared(args)?,
                out,
                #[inline(always)]
                |row, arena| {
                    let mut elems: [Option<&[Element]>; MAX_FAST_1D_ARGS] =
                        [None; MAX_FAST_1D_ARGS];
                    let mut max_len = 0usize;
                    let mut all_fast = true;
                    for (dst, op) in elems.iter_mut().zip(ops) {
                        match op.at_1d(row) {
                            Some(Some(slice)) => {
                                *dst = Some(slice);
                                max_len = max_len.max(slice.len());
                            }
                            Some(None) => {}
                            None => {
                                all_fast = false;
                                break;
                            }
                        }
                    }
                    if !all_fast {
                        std::hint::cold_path();
                        return combine_row::<C>(args, row, rows, declared, position, limit, arena);
                    }
                    if max_len == 0 {
                        return Ok(View::NULL);
                    }
                    limit.check_1d(max_len, arena)?;
                    Ok(write_1d_with(
                        arena,
                        max_len,
                        max_len.saturating_mul(C::KEPT),
                        #[inline(always)]
                        |values, kept| {
                            values.fill(NULL);
                            kept.fill(0.0);
                            let (compensations, counts) =
                                kept.split_at_mut(kept.len().min(max_len));
                            let mut result = Totals { values, compensations, counts };
                            for slice in elems[..n].iter().flatten() {
                                result.add_lanes::<C>(0, *slice, slice.len());
                            }
                            if C::KEPT > 1 {
                                result.finish::<C>();
                            }
                            Ok(())
                        },
                    )?)
                },
            );
        }
    }
    compute(
        cx,
        is_shared(args)?,
        out,
        #[inline(always)]
        |row, arena| combine_row::<C>(args, row, rows, declared, position, limit, arena),
    )
}

/// The result of one row, whose operands have `declared` dimensions when their
/// types tell.
#[inline(always)]
fn combine_row<C: Combine>(
    args: &Args,
    row: usize,
    rows: usize,
    declared: Option<usize>,
    position: i64,
    limit: Limit,
    arena: &mut Arena,
) -> Result<View, Fault> {
    let mut shape: Option<Shape> = None;
    for index in 0..args.len() {
        let Some(array) = Arrays::of(args, index, rows)?.at(row)? else {
            continue;
        };
        let shape = match &mut shape {
            Some(shape) => shape,
            None => shape.insert(Shape::new(declared.unwrap_or(array.dims()))?),
        };
        let lengths = shape.as_mut_slice();
        if array.dims() != lengths.len() {
            return Err(RowError::new(ErrorKind::ArrayDimensionsDiffer, [position]).into());
        }
        for (longest, length) in lengths.iter_mut().zip(array.shape()) {
            if int(length) > int(longest) {
                *longest = *length;
            }
        }
    }
    let Some(shape) = shape else {
        return Ok(View::NULL);
    };
    let shape = shape.as_slice();
    let len = count(shape);
    if len == 0 {
        return Ok(View::NULL);
    }
    limit.check(len, shape, arena)?;
    let ty = SqlType::double_array(shape.len());
    Ok(write_with(
        arena,
        ty,
        shape,
        len.saturating_mul(C::KEPT),
        #[inline(always)]
        |values, kept| {
            values.fill(NULL);
            kept.fill(0.0);
            let (compensations, counts) = kept.split_at_mut(kept.len().min(len));
            let mut result = Totals { values, compensations, counts };
            for index in 0..args.len() {
                if let Some(array) = Arrays::of(args, index, rows)?.at(row)? {
                    result.add_array::<C>(&array, shape)?;
                }
            }
            if C::KEPT > 1 {
                result.finish::<C>();
            }
            Ok(())
        },
    )?)
}

/// The elements of a result so far, and what the function keeps beside them,
/// none or one of each per element.
struct Totals<'a> {
    values: &'a mut [f64],
    compensations: &'a mut [f64],
    counts: &'a mut [f64],
}

impl Totals<'_> {
    #[inline(always)]
    fn add_array<C: Combine>(&mut self, array: &Array, shape: &[Int]) -> KernelResult<()> {
        // the elements of an array that is shorter along the first dimension
        // alone are the first ones of the result
        if array.shape().get(1..) == shape.get(1..) {
            if let Some(elements) = array.contiguous() {
                let len = elements.len();
                self.add_run::<C>(0, Run { elements, stride: 1, len });
                return Ok(());
            }
        }
        let dims = shape.len();
        let mut strides = [0usize; MAX_DIMS];
        let mut stride = 1;
        for dim in (0..dims).rev() {
            strides[dim % MAX_DIMS] = stride;
            stride *= int(&shape[dim]);
        }
        let own = array.broadcast_strides(dims);
        let inner = dims.saturating_sub(1) % MAX_DIMS;
        let len = array.length(inner);
        walk(
            array.shape(),
            [&own, &strides],
            #[inline(always)]
            |[from, to]| {
                self.add_run::<C>(to, array.run(from, own[inner], len)?);
                Ok(())
            },
        )
    }

    /// Adds the elements of `run` to those of the result from `at` on.
    #[inline(always)]
    fn add_run<C: Combine>(&mut self, at: usize, run: Run) {
        match run.stride {
            1 => self.add_lanes::<C>(at, run.elements, run.len),
            _ => self.add_lanes::<C>(at, run, run.len),
        }
    }

    #[inline(always)]
    fn add_lanes<C: Combine>(&mut self, at: usize, lanes: impl Lanes, len: usize) {
        let mut from = 0;
        while from < len {
            let to = (from + LANES).min(len);
            let x = if to - from == LANES {
                lanes.whole(from)
            } else {
                lanes.tail(from)
            };
            self.update(
                at + from..at + to,
                #[inline(always)]
                |partial| C::add(partial, x),
            );
            from = to;
        }
    }

    #[inline(always)]
    fn update(&mut self, at: std::ops::Range<usize>, f: impl FnOnce(Partial) -> Partial) {
        let (Some(values), compensations, counts) = (
            self.values.get_mut(at.clone()),
            self.compensations.get_mut(at.clone()),
            self.counts.get_mut(at),
        ) else {
            return;
        };
        let zero = splat(0.0);
        let partial = f(Partial {
            value: load_doubles(values),
            compensation: compensations.as_deref().map_or(zero, load_doubles),
            count: counts.as_deref().map_or(zero, load_doubles),
        });
        store_doubles(partial.value, values);
        if let Some(compensations) = compensations {
            store_doubles(partial.compensation, compensations);
        }
        if let Some(counts) = counts {
            store_doubles(partial.count, counts);
        }
    }

    #[inline(always)]
    fn finish<C: Combine>(&mut self) {
        let len = self.values.len();
        for from in (0..len).step_by(LANES) {
            self.update(
                from..(from + LANES).min(len),
                #[inline(always)]
                |partial| Partial { value: C::finish(partial), ..partial },
            );
        }
    }
}
