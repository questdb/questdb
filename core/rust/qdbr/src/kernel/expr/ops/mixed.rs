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

//! Arithmetic of a LONG or a DOUBLE with an operand of a narrower type.
//!
//! The kernels widen that operand in registers. A conversion of its own passes it
//! through a vector of the batch, and that store and load take longer than the
//! arithmetic.

use crate::allocator::AcVec;
use crate::kernel::error::KernelResult;
use crate::kernel::expr::ops::arith::v_finite;
use crate::kernel::expr::ops::cast::{has_long_conversions, long_to_double};
use crate::kernel::expr::ops::division::{div_long, div_power_of_two, Divisor};
use crate::kernel::expr::ops::kernels::{run_map1, run_map2, splat, Lane, LANES, V};
use crate::kernel::expr::program::{Context, RawInstr};
use crate::kernel::expr::registry::{Args, Conversion, Cx, Kernel, KernelFn, Scope};
use crate::kernel::expr::types::{nulls, tag, SqlType};
use crate::kernel::expr::vector::Vector;
use std::simd::cmp::SimdPartialEq;
use std::simd::num::{SimdFloat, SimdInt};
use std::simd::{Mask, Select};

/// A type whose values arithmetic on LONGs reads.
trait AsLong: Lane {
    /// The NULL of the type, widened as any value is.
    const NULL: i64;

    fn as_i64(self) -> i64;

    fn long(v: V<Self>) -> V<i64>;
}

impl AsLong for i32 {
    const NULL: i64 = nulls::INT as i64;

    #[inline(always)]
    fn as_i64(self) -> i64 {
        self as i64
    }

    #[inline(always)]
    fn long(v: V<i32>) -> V<i64> {
        v.cast()
    }
}

impl AsLong for i64 {
    const NULL: i64 = nulls::LONG;

    #[inline(always)]
    fn as_i64(self) -> i64 {
        self
    }

    #[inline(always)]
    fn long(v: V<i64>) -> V<i64> {
        v
    }
}

/// A type whose values arithmetic on DOUBLEs reads, NULL as NaN.
trait AsDouble: Lane {
    /// Whether the conversion depends on the instructions the tier has, see
    /// [`has_long_conversions`].
    const HAS_VARIANTS: bool = false;

    fn double<const IS_NATIVE: bool>(v: V<Self>) -> V<f64>;
}

impl AsDouble for i32 {
    #[inline(always)]
    fn double<const IS_NATIVE: bool>(v: V<i32>) -> V<f64> {
        // the double of an INT is exact, that of NULL too
        let value = v.cast::<f64>();
        let is_null = value.simd_eq(splat(nulls::INT.into()));
        is_null.select(splat(f64::NAN), value)
    }
}

impl AsDouble for i64 {
    const HAS_VARIANTS: bool = true;

    #[inline(always)]
    fn double<const IS_NATIVE: bool>(v: V<i64>) -> V<f64> {
        long_to_double::<IS_NATIVE>(v)
    }
}

impl AsDouble for f32 {
    #[inline(always)]
    fn double<const IS_NATIVE: bool>(v: V<f32>) -> V<f64> {
        v.cast()
    }
}

impl AsDouble for f64 {
    #[inline(always)]
    fn double<const IS_NATIVE: bool>(v: V<f64>) -> V<f64> {
        v
    }
}

/// `f` of two LONGs and of the lanes where one of them is NULL, in which the result is
/// NULL.
#[inline(always)]
fn longs<A: AsLong, B: AsLong, const IS_LIGHT: bool>(
    cx: &Cx,
    args: &Args,
    out: &mut Vector,
    f: impl Fn(V<i64>, V<i64>, Mask<i64, LANES>) -> V<i64> + Copy,
) -> KernelResult<()> {
    run_map2::<A, B, i64, _, _, IS_LIGHT>(
        cx,
        args.get(0)?,
        args.get(1)?,
        out,
        #[inline(always)]
        |a, b| {
            let (a, b) = (A::long(a), B::long(b));
            let is_null = a.simd_eq(splat(A::NULL)) | b.simd_eq(splat(B::NULL));
            is_null.select(splat(nulls::LONG), f(a, b, is_null))
        },
    )
}

/// `f` of a widened `A` dividend when the divisor is shared across all rows.
#[inline(always)]
fn by_shared_long<A: AsLong>(
    cx: &Cx,
    args: &Args,
    out: &mut Vector,
    f: impl Fn(V<i64>) -> V<i64> + Copy,
) -> KernelResult<()> {
    run_map1::<A, i64, _, _, true>(
        cx,
        args.get(0)?,
        out,
        #[inline(always)]
        |a: V<A>| {
            let a = A::long(a);
            a.simd_eq(splat(A::NULL)).select(splat(nulls::LONG), f(a))
        },
    )
}

/// Division of a widened `A` by `B`: uses power-of-two shift or Granlund-Montgomery
/// multiplication when the divisor is shared across all rows, and falls back to `div_long`
/// with `IS_LIGHT = false` otherwise.
fn div_longs<A: AsLong, B: AsLong>(cx: &mut Cx, args: &Args, out: &mut Vector) -> KernelResult<()> {
    let divisor = args.get(1)?;
    if divisor.is_scalar() {
        let value = divisor.first::<B>()?.as_i64();
        if value == 0 || value == B::NULL {
            return out.set_scalar(nulls::LONG);
        }
        if let Some(magnitude) = value.checked_abs().and_then(Divisor::new) {
            let is_negative = value < 0;
            if (magnitude.value as u64).is_power_of_two() {
                let bits = magnitude.value.trailing_zeros();
                return by_shared_long::<A>(
                    cx,
                    args,
                    out,
                    #[inline(always)]
                    move |a| {
                        let quotient = div_power_of_two(a, bits);
                        if is_negative {
                            -quotient
                        } else {
                            quotient
                        }
                    },
                );
            }
            return if is_negative {
                by_shared_long::<A>(
                    cx,
                    args,
                    out,
                    #[inline(always)]
                    move |a| -magnitude.div(a),
                )
            } else {
                by_shared_long::<A>(
                    cx,
                    args,
                    out,
                    #[inline(always)]
                    move |a| magnitude.div(a),
                )
            };
        }
    }
    longs::<A, B, false>(
        cx,
        args,
        out,
        #[inline(always)]
        |a, b, is_null| div_long(a, b, is_null | b.simd_eq(splat(0)), nulls::LONG),
    )
}

/// `f` of two DOUBLEs.
#[inline(always)]
fn doubles<A: AsDouble, B: AsDouble>(
    cx: &Cx,
    args: &Args,
    out: &mut Vector,
    f: impl Fn(V<f64>, V<f64>) -> V<f64> + Copy,
) -> KernelResult<()> {
    let (a, b) = (args.get(0)?, args.get(1)?);
    if (A::HAS_VARIANTS || B::HAS_VARIANTS) && !has_long_conversions(cx.tier) {
        run_map2::<A, B, f64, _, _, true>(
            cx,
            a,
            b,
            out,
            #[inline(always)]
            |a, b| f(A::double::<false>(a), B::double::<false>(b)),
        )
    } else {
        run_map2::<A, B, f64, _, _, true>(
            cx,
            a,
            b,
            out,
            #[inline(always)]
            |a, b| f(A::double::<true>(a), B::double::<true>(b)),
        )
    }
}

/// The kernel function of operands stored as `A` and `B` for the operation `name`.
fn of_longs<A: AsLong, B: AsLong>(name: &str) -> Option<KernelFn> {
    // vector arithmetic on integers wraps, as Java's does
    macro_rules! run {
        ($f:expr) => {
            |cx, args, out| longs::<A, B, true>(cx, args, out, $f)
        };
    }
    Some(match name {
        "ADD_LONG" => run!(
            #[inline(always)]
            |a, b, _| a + b
        ),
        "SUB_LONG" => run!(
            #[inline(always)]
            |a, b, _| a - b
        ),
        "MUL_LONG" => run!(
            #[inline(always)]
            |a, b, _| a * b
        ),
        "DIV_LONG" => div_longs::<A, B>,
        _ => return None,
    })
}

/// As [`of_longs`], for an operation on DOUBLEs.
fn of_doubles<A: AsDouble, B: AsDouble>(name: &str) -> Option<KernelFn> {
    macro_rules! run {
        ($f:expr) => {
            |cx, args, out| doubles::<A, B>(cx, args, out, $f)
        };
    }
    Some(match name {
        "ADD_DOUBLE" => run!(
            #[inline(always)]
            |a, b| a + b
        ),
        "SUB_DOUBLE" => run!(
            #[inline(always)]
            |a, b| a - b
        ),
        "MUL_DOUBLE" => run!(
            #[inline(always)]
            |a, b| a * b
        ),
        "DIV_DOUBLE" => run!(
            #[inline(always)]
            |a, b| v_finite(a / b)
        ),
        _ => return None,
    })
}

/// `general`, the kernel of an operation on two values of the type `ty`. Where each row
/// has its own value of an operand of a narrower type, a kernel that reads that type
/// takes its place, and drops the conversion of the operand from `conversions`.
pub fn with_narrow(
    general: Kernel,
    raw: &RawInstr,
    cx: &Context,
    ty: SqlType,
    conversions: &mut AcVec<Option<Conversion>>,
) -> KernelResult<Kernel> {
    let stored = |index| -> KernelResult<SqlType> {
        let arg = cx.arg(raw, index)?;
        // a value that all rows share takes one conversion a batch
        Ok(if arg.scope == Scope::Row { arg.ty } else { ty })
    };
    let run = match (stored(0)?.tag(), stored(1)?.tag()) {
        (tag::LONG, tag::INT) => of_longs::<i64, i32>(raw.name),
        (tag::INT, tag::LONG) => of_longs::<i32, i64>(raw.name),
        (tag::DOUBLE, tag::INT) => of_doubles::<f64, i32>(raw.name),
        (tag::DOUBLE, tag::LONG) => of_doubles::<f64, i64>(raw.name),
        (tag::DOUBLE, tag::FLOAT) => of_doubles::<f64, f32>(raw.name),
        (tag::INT, tag::DOUBLE) => of_doubles::<i32, f64>(raw.name),
        (tag::LONG, tag::DOUBLE) => of_doubles::<i64, f64>(raw.name),
        (tag::FLOAT, tag::DOUBLE) => of_doubles::<f32, f64>(raw.name),
        _ => None,
    };
    let Some(run) = run else {
        return Ok(general);
    };
    for (index, conversion) in conversions.iter_mut().enumerate() {
        if cx.arg(raw, index)?.scope == Scope::Row {
            *conversion = None;
        }
    }
    Ok(Kernel { run, ..general })
}

#[cfg(test)]
mod tests {
    use crate::allocator::TestAllocatorState;
    use crate::kernel::expr::tests::{fixed, state_on, tiers, values, Writer};
    use crate::kernel::expr::types::{nulls, SqlType};

    #[test]
    fn div_long_shared_and_column_divisors_match_oracle() {
        let tas = TestAllocatorState::new();
        let ints: [i32; 12] = [
            nulls::INT,
            i32::MIN + 1,
            -1000,
            -10,
            -3,
            -1,
            0,
            1,
            3,
            10,
            1000,
            i32::MAX,
        ];
        // 1. Narrow INT dividend / constant LONG divisor (power of 2, general, negative, 0, NULL, extreme)
        for divisor in [
            1i64,
            -1,
            2,
            -2,
            8,
            -8,
            10,
            -10,
            0,
            nulls::LONG,
            i64::MAX,
            i64::MIN + 1,
        ] {
            let mut w = Writer::default();
            let a = w.column(0, SqlType::INT);
            let b = w.long(divisor);
            let q = w.call("DIV_LONG", SqlType::LONG, &[a, b]);
            w.root(q);
            for tier in tiers() {
                let mut st = state_on(&w, tier, &tas);
                st.open().unwrap();
                let desc = [fixed(SqlType::INT, &ints)];
                unsafe { st.evaluate(&desc, ints.len()) }.unwrap();
                let out = values::<i64>(&st.outputs()[0], ints.len());
                for (row, &x) in ints.iter().enumerate() {
                    let expected = if x == nulls::INT || divisor == 0 || divisor == nulls::LONG {
                        nulls::LONG
                    } else {
                        (x as i64) / divisor
                    };
                    assert_eq!(
                        out[row], expected,
                        "int({x}) / const({divisor}) tier={tier:?}"
                    );
                }
            }
        }

        // 2. Narrow INT dividend / per-row LONG column divisor
        let longs: [i64; 12] = [
            2,
            -2,
            10,
            -3,
            0,
            nulls::LONG,
            5,
            -1,
            3,
            -10,
            100,
            i64::MIN + 1,
        ];
        let mut w = Writer::default();
        let a = w.column(0, SqlType::INT);
        let b = w.column(1, SqlType::LONG);
        let q = w.call("DIV_LONG", SqlType::LONG, &[a, b]);
        w.root(q);
        for tier in tiers() {
            let mut st = state_on(&w, tier, &tas);
            st.open().unwrap();
            let desc = [fixed(SqlType::INT, &ints), fixed(SqlType::LONG, &longs)];
            unsafe { st.evaluate(&desc, ints.len()) }.unwrap();
            let out = values::<i64>(&st.outputs()[0], ints.len());
            for (row, (&x, &y)) in ints.iter().zip(&longs).enumerate() {
                let expected = if x == nulls::INT || y == 0 || y == nulls::LONG {
                    nulls::LONG
                } else {
                    (x as i64) / y
                };
                assert_eq!(out[row], expected, "int({x}) / col({y}) tier={tier:?}");
            }
        }
    }
}
