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

//! The operations that read all elements of an array and return a number:
//! Java's `DoubleArrayReduction`, `DoubleArrayDotProductFunctionFactory`,
//! `DoubleArrayAndScalarDotProductFunctionFactory` and
//! `LevelTwoPriceArrayFunctionFactory`.
//!
//! Elements that are not finite count for nothing. A sum adds the others in
//! the order Java adds them, as another order changes its last bits: from the
//! first to the last, but for ARRAY_SUM and ARRAY_AVG of a contiguous array on
//! x86-64, where Java's native library adds up [`LANES`] columns of elements,
//! see [`by_columns`].

use std::ops::Range;
use std::simd::cmp::SimdPartialOrd;
use std::simd::num::{SimdFloat, SimdInt};
use std::simd::{Mask, Select};

use crate::allocator::AcVec;
use crate::kernel::error::KernelResult;
use crate::kernel::expr::array::{double, walk, Array, Element};
use crate::kernel::expr::errors::{ErrorKind, Fault, RowError};
use crate::kernel::expr::ops::arith::is_finite;
use crate::kernel::expr::ops::array::kernels::{
    compute_values, is_shared, keep_rows, load, shapes_error, Arrays, Lanes,
};
use crate::kernel::expr::ops::array::{array_arg, check_call, extra};
use crate::kernel::expr::ops::kernels::{splat, LANES, V};
use crate::kernel::expr::ops::{convert_arg, Family};
use crate::kernel::expr::program::{Context, RawInstr};
use crate::kernel::expr::registry::{Args, Conversion, Cx, Kernel, KernelFn, Mode, Op, Staging};
use crate::kernel::expr::rows;
use crate::kernel::expr::types::{nulls, tag, SqlType};
use crate::kernel::expr::vector::{Sel, Value, Vector};
use crate::kernel::simd::Tier;

pub(in crate::kernel::expr::ops) const FAMILY: Family = Family::new(resolve);

const NULL: f64 = f64::from_bits(nulls::DOUBLE_BITS);

/// Whether Java's native library sums contiguous elements by columns, as its
/// vector loops for x86-64 do.
const SUMS_BY_COLUMNS: bool = cfg!(target_arch = "x86_64");

fn resolve(
    raw: &RawInstr,
    cx: &Context,
    conversions: &mut AcVec<Option<Conversion>>,
) -> KernelResult<Option<Op>> {
    // a closure, which compiles for the tier, see `ops::kernels`
    macro_rules! reducing {
        ($null:expr, |$elems:ident| $fast:expr, |$array:ident| $value:expr) => {
            |cx, args, out| {
                reduce(
                    cx,
                    args,
                    out,
                    $null,
                    #[inline(always)]
                    |$elems| $fast,
                    #[inline(always)]
                    |$array| $value,
                )
            }
        };
    }
    let run: KernelFn = match raw.name {
        "ARRAY_AVG" => reducing!(NULL, |elems| average_elems(elems), |array| average(array)),
        "ARRAY_COUNT" => reducing!(0, |elems| count_finite_elems(elems) as i32, |array| Ok(
            count_finite(array)? as i32
        )),
        "ARRAY_MAX" => reducing!(
            NULL,
            |elems| extreme_elems::<true>(elems),
            |array| extreme::<true>(array)
        ),
        "ARRAY_MIN" => reducing!(
            NULL,
            |elems| extreme_elems::<false>(elems),
            |array| extreme::<false>(array)
        ),
        "ARRAY_STDDEV_POP" => reducing!(NULL, |elems| deviation_elems::<false>(elems), |array| {
            deviation::<false>(array)
        }),
        "ARRAY_STDDEV_SAMP" => reducing!(NULL, |elems| deviation_elems::<true>(elems), |array| {
            deviation::<true>(array)
        }),
        "ARRAY_SUM" => reducing!(NULL, |elems| sum_elems(elems), |array| sum(array)),
        "ARRAY_DOT_PRODUCT" => {
            check_call(raw, 2, 1)?;
            let is_array =
                array_arg(raw, cx, 0, conversions)? && array_arg(raw, cx, 1, conversions)?;
            let kernel = Kernel::new(dot_product, true);
            return Ok(is_array.then_some(Op::Kernel(kernel)));
        }
        "ARRAY_SCALAR_DOT_PRODUCT" => {
            check_call(raw, 2, 0)?;
            if !array_arg(raw, cx, 0, conversions)? {
                return Ok(None);
            }
            convert_arg(raw, cx, 1, SqlType::DOUBLE, Mode::Implicit, conversions)?;
            return Ok(Some(Op::Guarded {
                kernel: Kernel::new(scalar_dot_product, false),
                first: 0,
                guard: rows::keep_present::<{ tag::ARRAY as i32 }>,
            }));
        }
        "L2PRICE_ARRAY" => {
            check_call(raw, 3, 2)?;
            convert_arg(raw, cx, 0, SqlType::DOUBLE, Mode::Implicit, conversions)?;
            let is_array =
                array_arg(raw, cx, 1, conversions)? && array_arg(raw, cx, 2, conversions)?;
            return Ok(is_array.then_some(Op::Staged {
                kernel: Kernel::new(l2_price, true),
                staging: &Staging { operand: target_prices_sizes, keep: keep_all },
            }));
        }
        _ => return Ok(None),
    };
    check_call(raw, 1, 0)?;
    let kernel = Kernel::new(run, false);
    Ok(array_arg(raw, cx, 0, conversions)?.then_some(Op::Kernel(kernel)))
}

#[inline(always)]
fn reduce_fallback<T: Value>(
    arrays: &Arrays,
    row: usize,
    null: T,
    f: &impl Fn(&Array) -> KernelResult<T>,
) -> KernelResult<T> {
    std::hint::cold_path();
    match arrays.at(row)? {
        Some(array) => f(&array),
        None => Ok(null),
    }
}

/// Applies `f_1d` (when 1D stored entry) or `f` to the array of each row;
/// the result for NULL is `null`.
#[inline(always)]
fn reduce<T: Value>(
    cx: &mut Cx,
    args: &Args,
    out: &mut Vector,
    null: T,
    f_1d: impl Fn(&[Element]) -> T,
    f: impl Fn(&Array) -> KernelResult<T>,
) -> KernelResult<()> {
    let arrays = Arrays::of(args, 0, cx.rows)?;
    if arrays.is_1d_double() {
        return compute_values(
            cx,
            is_shared(args)?,
            out,
            #[inline(always)]
            |row, _| match arrays.at_1d(row) {
                Some(Some(elems)) => Ok(f_1d(elems)),
                Some(None) => Ok(null),
                None => Ok(reduce_fallback(&arrays, row, null, &f)?),
            },
        );
    }
    compute_values(
        cx,
        is_shared(args)?,
        out,
        #[inline(always)]
        |row, _| match arrays.at(row)? {
            Some(array) => Ok(f(&array)?),
            None => Ok(null),
        },
    )
}

/// 1D contiguous finite count, skipping SIMD reduction for short arrays (`len < LANES`).
#[inline(always)]
fn count_finite_elems(elements: &[Element]) -> usize {
    let (chunks, rest) = elements.as_chunks::<LANES>();
    let mut count = 0usize;
    if !chunks.is_empty() {
        let mut counts = splat(0i64);
        for chunk in chunks {
            counts -= load(chunk).is_finite().to_simd();
        }
        count = counts.reduce_sum() as usize;
    }
    for element in rest {
        count += is_finite(double(element)) as usize;
    }
    count
}

/// 1D contiguous compensated sum, preserving exact Java Kahan overflow semantics.
#[inline(always)]
fn sum_elems(elements: &[Element]) -> f64 {
    if SUMS_BY_COLUMNS {
        let sum = by_columns::<true>(elements);
        if is_finite(sum) {
            return sum;
        }
    }
    let mut kahan = Kahan { sum: NULL, compensation: 0.0 };
    for element in elements {
        let value = double(element);
        if is_finite(value) {
            if !is_finite(kahan.sum) && kahan.compensation == 0.0 {
                kahan.sum = 0.0;
            }
            kahan.add(value);
        }
    }
    kahan.sum
}

/// 1D contiguous average, skipping SIMD horizontal reduction on short arrays.
#[inline(always)]
fn average_elems(elements: &[Element]) -> f64 {
    if SUMS_BY_COLUMNS {
        let (sum, count) = by_columns_with_count::<false>(elements);
        if is_finite(sum) {
            return sum / count as f64;
        }
    }
    let (chunks, rest) = elements.as_chunks::<LANES>();
    let mut sum = 0.0;
    let mut count = 0i64;
    if !chunks.is_empty() {
        let mut counts = splat(0i64);
        for chunk in chunks {
            let x = load(chunk);
            let is_counted = x.is_finite();
            counts -= is_counted.to_simd();
            add_in_order(&mut sum, x, is_counted);
        }
        count = counts.reduce_sum();
    }
    for element in rest {
        let x = double(element);
        if is_finite(x) {
            sum += x;
            count += 1;
        }
    }
    if count == 0 {
        NULL
    } else {
        sum / count as f64
    }
}

/// 1D contiguous min or max, preserving exact Java signed-zero tie breaking.
#[inline(always)]
fn extreme_elems<const IS_MAX: bool>(elements: &[Element]) -> f64 {
    let start = if IS_MAX {
        f64::NEG_INFINITY
    } else {
        f64::INFINITY
    };
    let (chunks, rest) = elements.as_chunks::<LANES>();
    let mut result = start;
    if !chunks.is_empty() {
        let mut best = splat(start);
        for chunk in chunks {
            let x = load(chunk);
            let is_better = if IS_MAX {
                x.simd_gt(best)
            } else {
                x.simd_lt(best)
            };
            best = (x.is_finite() & is_better).select(x, best);
        }
        result = if IS_MAX {
            best.reduce_max()
        } else {
            best.reduce_min()
        };
    }
    for element in rest {
        let x = double(element);
        let is_better = if IS_MAX { x > result } else { x < result };
        if is_better && is_finite(x) {
            result = x;
        }
    }
    if result == 0.0 {
        result = elements
            .iter()
            .map(double)
            .find(|&value| value == 0.0)
            .unwrap_or(result);
    }
    if is_finite(result) {
        result
    } else {
        NULL
    }
}

/// 1D contiguous standard deviation via Welford's algorithm.
#[inline(always)]
fn deviation_elems<const IS_SAMPLE: bool>(elements: &[Element]) -> f64 {
    let (mut mean, mut squares, mut count) = (0.0, 0.0, 0i64);
    for element in elements {
        let value = double(element);
        if is_finite(value) {
            let old = mean;
            count += 1;
            mean += (value - mean) / count as f64;
            squares += (value - mean) * (value - old);
        }
    }
    let divisor = count - IS_SAMPLE as i64;
    if divisor <= 0 {
        return NULL;
    }
    let variance: f64 = squares / divisor as f64;
    let variance = if variance < 0.0 { 0.0 } else { variance };
    variance.sqrt()
}

/// Adds the elements to `state` in row-major order: [`LANES`] at a time with
/// `lanes`, and those a run has beyond, too few to be worth a vector, one by
/// one with `one`.
#[inline(always)]
fn fold<S>(
    array: &Array,
    mut state: S,
    lanes: impl Fn(&mut S, V<f64>),
    one: impl Fn(&mut S, f64),
) -> KernelResult<S> {
    array.for_each_run(
        #[inline(always)]
        |run| {
            if run.stride == 1 {
                let (chunks, rest) = run.elements.as_chunks::<LANES>();
                for chunk in chunks {
                    lanes(&mut state, load(chunk));
                }
                for element in rest {
                    one(&mut state, double(element));
                }
                return Ok(());
            }
            let whole = run.len - run.len % LANES;
            for at in (0..whole).step_by(LANES) {
                lanes(&mut state, run.whole(at));
            }
            for at in whole..run.len {
                if let Some(element) = run.elements.get(at * run.stride) {
                    one(&mut state, double(element));
                }
            }
            Ok(())
        },
    )?;
    Ok(state)
}

/// Adds `terms` to `sum` one after the other, but for those that do not count.
#[inline(always)]
fn add_in_order(sum: &mut f64, terms: V<f64>, is_counted: Mask<i64, LANES>) {
    // -0.0 changes no sum
    for term in is_counted.select(terms, splat(-0.0)).to_array() {
        *sum += term;
    }
}

/// The number of elements that are finite.
#[inline(always)]
fn count_finite(array: &Array) -> KernelResult<usize> {
    let (counts, count) = fold(
        array,
        (splat(0i64), 0),
        #[inline(always)]
        |(counts, _), x| *counts -= x.is_finite().to_simd(),
        #[inline(always)]
        |(_, count), x| *count += is_finite(x) as usize,
    )?;
    Ok(counts.reduce_sum() as usize + count)
}

/// The compensated sum of finite numbers, in the order they come.
struct Kahan {
    sum: f64,
    compensation: f64,
}

impl Kahan {
    #[inline(always)]
    fn add(&mut self, value: f64) {
        let y = value - self.compensation;
        let t = self.sum + y;
        self.compensation = (t - self.sum) - y;
        self.sum = t;
    }
}

/// The compensated sum, NULL without a finite element.
#[inline(always)]
fn sum(array: &Array) -> KernelResult<f64> {
    if let Some(elements) = array.contiguous().filter(|_| SUMS_BY_COLUMNS) {
        let sum = by_columns::<true>(elements);
        if is_finite(sum) {
            return Ok(sum);
        }
    }
    sum_in_order(array)
}

/// `FlatArrayView.sumDouble`: a sum that overflowed starts again when its
/// compensation is 0.
#[inline(always)]
fn sum_in_order(array: &Array) -> KernelResult<f64> {
    let mut kahan = Kahan { sum: NULL, compensation: 0.0 };
    array.for_each(
        #[inline(always)]
        |value| {
            if is_finite(value) {
                if kahan.compensation == 0.0 && !is_finite(kahan.sum) {
                    kahan.sum = 0.0;
                }
                kahan.add(value);
            }
        },
    )?;
    Ok(kahan.sum)
}

/// The mean of the finite elements, whose sum has no compensation.
#[inline(always)]
fn average(array: &Array) -> KernelResult<f64> {
    if let Some(elements) = array.contiguous().filter(|_| SUMS_BY_COLUMNS) {
        // an infinite element makes the sum infinite or NaN, as it does Java's
        let (sum, count) = by_columns_with_count::<false>(elements);
        if is_finite(sum) {
            return Ok(sum / count as f64);
        }
    }
    let (sum, counts, count) = fold(
        array,
        (0.0, splat(0i64), 0),
        #[inline(always)]
        |(sum, counts, _), x| {
            let is_counted = x.is_finite();
            *counts -= is_counted.to_simd();
            add_in_order(sum, x, is_counted);
        },
        #[inline(always)]
        |(sum, _, count), x| {
            if is_finite(x) {
                *sum += x;
                *count += 1;
            }
        },
    )?;
    let count = counts.reduce_sum() + count;
    Ok(if count == 0 { NULL } else { sum / count as f64 })
}

/// `sumDouble`, or `sumDoubleKahan` with compensation, of `vec_agg.cpp`: adds
/// up [`LANES`] columns of elements, then the columns, then the elements of
/// the last, incomplete row, returning `(sum, included_count)` (`(NULL, 0)` without
/// any included element). When `!IS_COMPENSATED` and `is_finite(sum)`, every included
/// element was finite, so `included_count` equals the exact finite element count.
#[inline(always)]
fn by_columns_with_count<const IS_COMPENSATED: bool>(elements: &[Element]) -> (f64, usize) {
    let (chunks, tail) = elements.as_chunks::<LANES>();
    let (mut sums, mut compensations) = (splat(0.0), splat(0.0));
    let mut skipped = splat(0i64);
    for chunk in chunks {
        let x = load(chunk);
        let zero = splat(0.0);
        if IS_COMPENSATED {
            let adds = x.is_finite();
            // a skipped element clears the compensation of its column
            let y = adds.select(x - compensations, zero);
            let t = sums + y;
            compensations = (t - sums) - y;
            sums = t;
            skipped -= (!adds).to_simd();
        } else {
            let is_nan = x.is_nan();
            sums += is_nan.select(zero, x);
            skipped -= is_nan.to_simd();
        }
    }
    let mut kahan = Kahan {
        sum: add_columns(sums),
        compensation: add_columns(compensations),
    };
    let mut skipped = skipped.reduce_sum() as usize;
    for element in tail {
        let value = double(element);
        if IS_COMPENSATED && is_finite(value) {
            kahan.add(value);
        } else if !IS_COMPENSATED && !value.is_nan() {
            kahan.sum += value;
        } else {
            skipped += 1;
        }
    }
    let count = elements.len() - skipped;
    if count > 0 {
        (kahan.sum, count)
    } else {
        (NULL, 0)
    }
}

#[inline(always)]
fn by_columns<const IS_COMPENSATED: bool>(elements: &[Element]) -> f64 {
    by_columns_with_count::<IS_COMPENSATED>(elements).0
}

/// The sum of the lanes in the order of `horizontal_add(Vec8d)`: the halves,
/// then the pairs of the half that remains, then the two sums of these.
#[inline(always)]
fn add_columns(columns: V<f64>) -> f64 {
    let [a, b, c, d, e, f, g, h] = columns.to_array();
    ((a + e) + (c + g)) + ((b + f) + (d + h))
}

/// The greatest finite element, or the least one, NULL without any.
#[inline(always)]
fn extreme<const IS_MAX: bool>(array: &Array) -> KernelResult<f64> {
    let start = if IS_MAX {
        f64::NEG_INFINITY
    } else {
        f64::INFINITY
    };
    let (best, mut result) = fold(
        array,
        (splat(start), start),
        #[inline(always)]
        |(best, _), x| {
            let is_better = if IS_MAX {
                x.simd_gt(*best)
            } else {
                x.simd_lt(*best)
            };
            *best = (x.is_finite() & is_better).select(x, *best);
        },
        #[inline(always)]
        |(_, best), x| {
            let is_better = if IS_MAX { x > *best } else { x < *best };
            if is_better && is_finite(x) {
                *best = x;
            }
        },
    )?;
    result = if IS_MAX {
        result.max(best.reduce_max())
    } else {
        result.min(best.reduce_min())
    };
    if result == 0.0 {
        // the first of the zeros, which may differ in their signs
        let mut zero = None;
        array.for_each_run(
            #[inline(always)]
            |run| {
                if zero.is_none() {
                    let mut elements = run.elements.iter().step_by(run.stride.max(1)).map(double);
                    zero = elements.find(|&value| value == 0.0);
                }
                Ok(())
            },
        )?;
        result = zero.unwrap_or(result);
    }
    Ok(if is_finite(result) { result } else { NULL })
}

/// The standard deviation of the finite elements, of a sample or of the whole
/// population, by Welford's method.
#[inline(always)]
fn deviation<const IS_SAMPLE: bool>(array: &Array) -> KernelResult<f64> {
    let (mut mean, mut squares, mut count) = (0.0, 0.0, 0i64);
    array.for_each(
        #[inline(always)]
        |value| {
            if is_finite(value) {
                let old = mean;
                count += 1;
                mean += (value - mean) / count as f64;
                squares += (value - mean) * (value - old);
            }
        },
    )?;
    let divisor = count - IS_SAMPLE as i64;
    if divisor <= 0 {
        return Ok(NULL);
    }
    let variance: f64 = squares / divisor as f64;
    // `Math.max` keeps a NaN, which an overflow leaves
    let variance = if variance < 0.0 { 0.0 } else { variance };
    Ok(variance.sqrt())
}

/// Contiguous dot product of two equal-length element slices.
#[inline(always)]
fn dot_product_elems(xs: &[Element], ys: &[Element]) -> f64 {
    let mut sum = 0.0;
    let (x_chunks, x_rest) = xs.as_chunks::<LANES>();
    let (y_chunks, y_rest) = ys.as_chunks::<LANES>();
    for (x, y) in x_chunks.iter().zip(y_chunks) {
        let (x, y) = (load(x), load(y));
        add_in_order(&mut sum, x * y, x.is_finite() & y.is_finite());
    }
    for (x, y) in x_rest.iter().zip(y_rest) {
        add_product(&mut sum, double(x), double(y));
    }
    sum
}

/// The sum of the products of the elements that are finite in both arrays, 0
/// when one of them is NULL.
fn dot_product(cx: &mut Cx, args: &Args, out: &mut Vector) -> KernelResult<()> {
    let (left, right) = (Arrays::of(args, 0, cx.rows)?, Arrays::of(args, 1, cx.rows)?);
    let position = extra(cx, 2, 0)?;
    if left.is_1d_double() && right.is_1d_double() {
        return compute_values(
            cx,
            is_shared(args)?,
            out,
            #[inline(always)]
            |row, arena| {
                if let (Some(a), Some(b)) = (left.at_1d(row), right.at_1d(row)) {
                    let (Some(xs), Some(ys)) = (a, b) else {
                        return Ok(0.0);
                    };
                    if xs.len() == ys.len() {
                        return Ok(dot_product_elems(xs, ys));
                    }
                }
                std::hint::cold_path();
                dot_product_row(&left, &right, row, position, arena)
            },
        );
    }
    compute_values(
        cx,
        is_shared(args)?,
        out,
        #[inline(always)]
        |row, arena| dot_product_row(&left, &right, row, position, arena),
    )
}

#[inline(always)]
fn dot_product_row(
    left: &Arrays,
    right: &Arrays,
    row: usize,
    position: i64,
    arena: &mut crate::kernel::expr::arena::Arena,
) -> Result<f64, Fault> {
    let (Some(a), Some(b)) = (left.at(row)?, right.at(row)?) else {
        return Ok(0.0);
    };
    if a.shape() != b.shape() {
        let kind = ErrorKind::ArrayShapesDiffer;
        return Err(shapes_error(kind, position, &a, &b, arena));
    }
    if let (Some(xs), Some(ys)) = (a.contiguous(), b.contiguous()) {
        return Ok(dot_product_elems(xs, ys));
    }
    let mut sum = 0.0;
    let dims = a.dims();
    let (a_strides, b_strides) = (a.broadcast_strides(dims), b.broadcast_strides(dims));
    let inner = dims.saturating_sub(1);
    let len = a.length(inner);
    walk(
        a.shape(),
        [&a_strides, &b_strides],
        #[inline(always)]
        |[at_a, at_b]| -> KernelResult<()> {
            let x = a.run(at_a, a_strides[inner], len)?;
            let y = b.run(at_b, b_strides[inner], len)?;
            for at in 0..len {
                let pair = (x.elements.get(at * x.stride), y.elements.get(at * y.stride));
                if let (Some(x), Some(y)) = pair {
                    add_product(&mut sum, double(x), double(y));
                }
            }
            Ok(())
        },
    )?;
    Ok(sum)
}

#[inline(always)]
fn add_product(sum: &mut f64, x: f64, y: f64) {
    if is_finite(x) && is_finite(y) {
        *sum += x * y;
    }
}

fn scalar_dot_product(cx: &mut Cx, args: &Args, out: &mut Vector) -> KernelResult<()> {
    let arrays = Arrays::of(args, 0, cx.rows)?;
    let numbers = args.get(1)?.per_row::<f64>(cx.rows)?;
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
                    let number = numbers.at(row);
                    if !is_finite(number) {
                        return Ok(NULL);
                    }
                    let mut sum = 0.0;
                    let (chunks, rest) = elems.as_chunks::<LANES>();
                    if !chunks.is_empty() {
                        let factor = splat(number);
                        for chunk in chunks {
                            let x = load(chunk);
                            add_in_order(&mut sum, x * factor, x.is_finite());
                        }
                    }
                    for element in rest {
                        add_product(&mut sum, double(element), number);
                    }
                    return Ok(sum);
                }
                let Some(array) = arrays.at(row)? else {
                    return Ok(NULL);
                };
                let number = numbers.at(row);
                if !is_finite(number) {
                    return Ok(NULL);
                }
                Ok(fold(
                    &array,
                    0.0,
                    #[inline(always)]
                    |sum, x| add_in_order(sum, x * splat(number), x.is_finite()),
                    #[inline(always)]
                    |sum, x| add_product(sum, x, number),
                )?)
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
            let number = numbers.at(row);
            if !is_finite(number) {
                return Ok(NULL);
            }
            Ok(fold(
                &array,
                0.0,
                #[inline(always)]
                |sum, x| add_in_order(sum, x * splat(number), x.is_finite()),
                #[inline(always)]
                |sum, x| add_product(sum, x, number),
            )?)
        },
    )
}

/// Java reads the target, the prices, then the sizes, which come
/// before the prices in the call.
fn target_prices_sizes(stage: usize, at: usize) -> Option<usize> {
    [0, 2, 1].get(at).copied().filter(|_| stage == 0)
}

fn keep_all(
    _: Tier,
    _: &Args,
    _: Range<usize>,
    _: usize,
    sel: Sel,
    kept: &mut AcVec<u32>,
) -> KernelResult<()> {
    keep_rows(sel, kept, |_| Ok(true))
}

/// The price of a deal of the size `target`: the levels of an order book, each
/// with a size and a price, fill it from the first one on.
fn l2_price(cx: &mut Cx, args: &Args, out: &mut Vector) -> KernelResult<()> {
    let targets = args.get(0)?.per_row::<f64>(cx.rows)?;
    let (all_sizes, all_prices) = (Arrays::of(args, 1, cx.rows)?, Arrays::of(args, 2, cx.rows)?);
    let (sizes_at, prices_at) = (extra(cx, 3, 0)?, extra(cx, 3, 1)?);
    if all_sizes.is_1d_double() && all_prices.is_1d_double() {
        return compute_values(
            cx,
            is_shared(args)?,
            out,
            #[inline(always)]
            |row, _| {
                if let (Some(sizes_opt), Some(prices_opt)) =
                    (all_sizes.at_1d(row), all_prices.at_1d(row))
                {
                    let (Some(sizes), Some(prices)) = (sizes_opt, prices_opt) else {
                        return Ok(NULL);
                    };
                    if sizes.len() != prices.len() {
                        return Err(RowError::new(ErrorKind::ArrayPriceCount, [sizes_at]).into());
                    }
                    let target = targets.at(row);
                    let (mut total_size, mut total_price, mut remaining) = (0.0, 0.0, target);
                    for (level, (s, p)) in sizes.iter().zip(prices).enumerate() {
                        let (size, price) = (double(s), double(p));
                        total_size += size;
                        if total_size >= target {
                            return Ok(match level {
                                0 => price,
                                _ => (total_price + remaining * price) / target,
                            });
                        }
                        total_price += size * price;
                        remaining -= size;
                    }
                    return Ok(NULL);
                }
                std::hint::cold_path();
                l2_price_row(&targets, &all_sizes, &all_prices, row, sizes_at, prices_at)
            },
        );
    }
    compute_values(
        cx,
        is_shared(args)?,
        out,
        #[inline(always)]
        |row, _| l2_price_row(&targets, &all_sizes, &all_prices, row, sizes_at, prices_at),
    )
}

#[inline(always)]
fn l2_price_row(
    targets: &crate::kernel::expr::vector::PerRow<f64>,
    all_sizes: &Arrays,
    all_prices: &Arrays,
    row: usize,
    sizes_at: i64,
    prices_at: i64,
) -> Result<f64, Fault> {
    let (Some(sizes), Some(prices)) = (all_sizes.at(row)?, all_prices.at(row)?) else {
        return Ok(NULL);
    };
    if sizes.dims() != 1 || prices.dims() != 1 {
        let position = if sizes.dims() != 1 {
            sizes_at
        } else {
            prices_at
        };
        return Err(not_one_dimensional(position, 1));
    }
    let count = prices.length(0);
    if sizes.length(0) != count {
        return Err(RowError::new(ErrorKind::ArrayPriceCount, [sizes_at]).into());
    }
    let (sizes, prices) = (
        sizes.run(0, sizes.stride(0), count)?,
        prices.run(0, prices.stride(0), count)?,
    );
    let target = targets.at(row);
    let (mut total_size, mut total_price, mut remaining) = (0.0, 0.0, target);
    for level in 0..count {
        let (Some(size), Some(price)) = (
            sizes.elements.get(level * sizes.stride).map(double),
            prices.elements.get(level * prices.stride).map(double),
        ) else {
            break;
        };
        total_size += size;
        if total_size >= target {
            return Ok(match level {
                0 => price,
                _ => (total_price + remaining * price) / target,
            });
        }
        total_price += size * price;
        remaining -= size;
    }
    Ok(NULL)
}

/// The error of an operation over one-dimensional arrays; `words` picks its
/// message.
#[cold]
pub(super) fn not_one_dimensional(position: i64, words: i64) -> Fault {
    RowError::new(ErrorKind::ArrayNotOneDimensional, [position, words]).into()
}

#[cfg(test)]
mod average_tests {
    use super::*;

    fn to_elems(values: &[f64]) -> Vec<Element> {
        values.iter().map(|v| v.to_le_bytes()).collect()
    }

    #[test]
    fn average_single_pass_count_handles_finite_nan_inf_and_empty() {
        // Empty and all-NaN -> NaN
        assert!(average_elems(&[]).is_nan());
        assert!(average_elems(&to_elems(&[f64::NAN; 19])).is_nan());

        // Large finite + NaN mix across SIMD lanes and tail
        let mut vals = Vec::new();
        for i in 0..75 {
            if i % 4 == 0 {
                vals.push(f64::NAN);
            } else {
                vals.push((i as f64) * 2.0);
            }
        }
        let elems = to_elems(&vals);
        let (sum, count) = by_columns_with_count::<false>(&elems);
        assert!(is_finite(sum));
        assert_eq!(count, count_finite_elems(&elems));
        let avg = average_elems(&elems);
        let expected_sum: f64 = vals.iter().copied().filter(|v| v.is_finite()).sum();
        let expected_cnt = vals.iter().filter(|v| v.is_finite()).count();
        assert!((avg - expected_sum / expected_cnt as f64).abs() < 1e-12);

        // +/-Inf forces fallback to finite-only sequential average
        let with_inf = to_elems(&[10.0, f64::INFINITY, 20.0, f64::NAN, 30.0, f64::NEG_INFINITY]);
        let (inf_sum, _) = by_columns_with_count::<false>(&with_inf);
        assert!(!is_finite(inf_sum));
        assert_eq!(average_elems(&with_inf), 20.0);

        // All +/-Inf -> NaN
        let only_inf = to_elems(&[f64::INFINITY, f64::NEG_INFINITY, f64::NAN]);
        assert!(average_elems(&only_inf).is_nan());
    }
}
