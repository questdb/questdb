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

//! The generated arithmetic, comparison and logic of `BatchArithmetic`,
//! whose formulas `ColumnKernelGenerator` defines for Java's
//! `kernel/ColumnKernels`.
//!
//! An operation reads each operand through the getter of the type its
//! kernel declares, so the resolution converts an operand of another type
//! implicitly. A negated overload selects the complement of its operation:
//! `!=` of `=`, `>=` of `<`.

use crate::allocator::AcVec;
use crate::kernel::error::KernelResult;
use crate::kernel::expr::ops::convert_arg;
use crate::kernel::expr::ops::kernels::{
    boolean, is_true, kernel1, kernel2, per_lane1, per_lane2, splat, LANES, V,
};
use crate::kernel::expr::ops::vmath;
use std::simd::cmp::{SimdPartialEq, SimdPartialOrd};
use std::simd::num::{SimdFloat, SimdInt, SimdUint};
use std::simd::{Mask, Select, StdFloat};

use crate::kernel::expr::program::{Context, RawInstr};
use crate::kernel::expr::registry::{Conversion, Kernel, Mode, Op};
use crate::kernel::expr::rows;
use crate::kernel::expr::types::{nulls, SqlType};
use crate::kernel::expr::vector::{Sel, Vector};
use crate::kernel::simd::Tier;

const INT_NULL: i32 = nulls::INT;
const LONG_NULL: i64 = nulls::LONG;
const IPV4_NULL: i32 = nulls::IPV4;

/// `Numbers.DOUBLE_TOLERANCE`, the distance within which two doubles equal.
pub const DOUBLE_TOLERANCE: f64 = 0.000_000_000_1;

/// `Numbers.isFinite(double)`: neither NaN nor infinite.
#[inline(always)]
pub fn is_finite(value: f64) -> bool {
    value.to_bits() & 0x7FF0_0000_0000_0000 != 0x7FF0_0000_0000_0000
}

// The scalar ports of Java's helpers below specify the vector formulas of
// the kernels, which the tests check against them lane by lane.

/// `Numbers.equals(double, double)`: both are NULL, which is any value that
/// is not finite, or they lie within the tolerance of each other.
#[cfg(test)]
pub fn double_equals(l: f64, r: f64) -> bool {
    (!is_finite(l) && !is_finite(r)) || (l - r).abs() <= DOUBLE_TOLERANCE
}

/// `Numbers.lessThan(long, long, negated)`: `a < b`, or `a >= b` when
/// negated; NULL equals NULL, and is neither less nor greater than a value.
#[cfg(test)]
pub fn less_than_long(a: i64, b: i64, negated: bool) -> bool {
    let eq = a == b;
    (eq || (a != LONG_NULL && b != LONG_NULL)) && if negated { eq || a > b } else { !eq && a < b }
}

/// `Numbers.lessThan(int, int, negated)`.
#[cfg(test)]
pub fn less_than_int(a: i32, b: i32, negated: bool) -> bool {
    let eq = a == b;
    (eq || (a != INT_NULL && b != INT_NULL)) && if negated { eq || a > b } else { !eq && a < b }
}

/// `Numbers.ipv4ToLong`: the address as an unsigned number.
#[cfg(test)]
pub fn ipv4_to_long(value: i32) -> i64 {
    value as u32 as i64
}

/// `Math.round(double)`: the closest long, ties toward positive infinity;
/// NaN is 0 and values beyond the long range saturate.
pub fn java_round(a: f64) -> i64 {
    const SIGNIFICAND_WIDTH: i64 = 53;
    const EXP_BIAS: i64 = 1023;
    const EXP_BIT_MASK: i64 = 0x7FF0_0000_0000_0000;
    const SIGNIF_BIT_MASK: i64 = 0x000F_FFFF_FFFF_FFFF;
    let long_bits = a.to_bits() as i64;
    let biased_exp = (long_bits & EXP_BIT_MASK) >> (SIGNIFICAND_WIDTH - 1);
    let shift = (SIGNIFICAND_WIDTH - 2 + EXP_BIAS) - biased_exp;
    if shift & -64 == 0 {
        let mut r = (long_bits & SIGNIF_BIT_MASK) | (SIGNIF_BIT_MASK + 1);
        if long_bits < 0 {
            r = -r;
        }
        ((r >> shift) + 1) >> 1
    } else {
        a as i64
    }
}

/// `Math.toDegrees`: JDK 9 and later multiply by the constant.
const RADIANS_TO_DEGREES: f64 = 57.295_779_513_082_32;
/// `Math.toRadians`.
const DEGREES_TO_RADIANS: f64 = 0.017_453_292_519_943_295;

/// The lanes where `a` or `b` is the INT NULL.
#[inline(always)]
fn int_nulls(a: V<i32>, b: V<i32>) -> Mask<i32, LANES> {
    a.simd_eq(splat(INT_NULL)) | b.simd_eq(splat(INT_NULL))
}

/// The lanes where `a` or `b` is the LONG NULL.
#[inline(always)]
fn long_nulls(a: V<i64>, b: V<i64>) -> Mask<i64, LANES> {
    a.simd_eq(splat(LONG_NULL)) | b.simd_eq(splat(LONG_NULL))
}

/// [`double_equals`] of each pair of lanes.
#[inline(always)]
pub fn v_double_equals(l: V<f64>, r: V<f64>) -> Mask<i64, LANES> {
    (!l.is_finite() & !r.is_finite()) | (l - r).abs().simd_le(splat(DOUBLE_TOLERANCE))
}

/// [`less_than_long`] of each pair of lanes.
#[inline(always)]
pub fn v_less_than_long(a: V<i64>, b: V<i64>, negated: bool) -> Mask<i64, LANES> {
    let eq = a.simd_eq(b);
    let comparable = eq | !long_nulls(a, b);
    comparable
        & if negated {
            eq | a.simd_gt(b)
        } else {
            !eq & a.simd_lt(b)
        }
}

/// [`less_than_int`] of each pair of lanes.
#[inline(always)]
fn v_less_than_int(a: V<i32>, b: V<i32>, negated: bool) -> Mask<i32, LANES> {
    let eq = a.simd_eq(b);
    let comparable = eq | !int_nulls(a, b);
    comparable
        & if negated {
            eq | a.simd_gt(b)
        } else {
            !eq & a.simd_lt(b)
        }
}

/// The generator's `finite` of each lane: a value that is not finite is
/// NULL.
#[inline(always)]
fn v_finite(value: V<f64>) -> V<f64> {
    value.is_finite().select(value, splat(f64::NAN))
}

/// The generator's `finite` of a float, which Java widens to test.
#[inline(always)]
fn v_finite_float(value: V<f32>) -> V<f32> {
    value.is_finite().select(value, splat(f32::NAN))
}

macro_rules! integral {
    ($add:ident, $sub:ident, $mul:ident, $div:ident, $t:ty, $nulls:ident, $null:expr) => {
        // vector arithmetic on integers wraps, as Java's does
        kernel2!($add: $t, $t => $t, |a, b| $nulls(a, b).select(splat($null), a + b));
        kernel2!($sub: $t, $t => $t, |a, b| $nulls(a, b).select(splat($null), a - b));
        kernel2!($mul: $t, $t => $t, |a, b| $nulls(a, b).select(splat($null), a * b));
        // no instruction set divides integer vectors
        kernel2!($div: $t, $t => $t, |a, b| per_lane2(a, b, |a, b| {
            if a == $null || b == $null || b == 0 {
                $null
            } else {
                a.wrapping_div(b)
            }
        }));
    };
}

integral!(ADD_INT, SUB_INT, MUL_INT, DIV_INT, i32, int_nulls, INT_NULL);
integral!(ADD_LONG, SUB_LONG, MUL_LONG, DIV_LONG, i64, long_nulls, LONG_NULL);

kernel2!(ADD_FLOAT: f32, f32 => f32, |a, b| a + b);
kernel2!(SUB_FLOAT: f32, f32 => f32, |a, b| a - b);
kernel2!(MUL_FLOAT: f32, f32 => f32, |a, b| a * b);
kernel2!(DIV_FLOAT: f32, f32 => f32, |a, b| v_finite_float(a / b));
kernel2!(ADD_DOUBLE: f64, f64 => f64, |a, b| a + b);
kernel2!(SUB_DOUBLE: f64, f64 => f64, |a, b| a - b);
kernel2!(MUL_DOUBLE: f64, f64 => f64, |a, b| a * b);
kernel2!(DIV_DOUBLE: f64, f64 => f64, |a, b| v_finite(a / b));

kernel1!(NEG_BYTE: i8 => i8, |a| splat(0) - a);
kernel1!(NEG_SHORT: i16 => i16, |a| splat(0) - a);
kernel1!(NEG_INT: i32 => i32, |a| splat(0) - a);
kernel1!(NEG_LONG: i64 => i64, |a| splat(0) - a);
kernel1!(NEG_FLOAT: f32 => f32, |a| -a);
kernel1!(NEG_DOUBLE: f64 => f64, |a| -a);

// Math.abs: the smallest value is its own absolute value, so NULL stays NULL
kernel1!(ABS_SHORT: i16 => i16, |a| a.abs());
kernel1!(ABS_INT: i32 => i32, |a| a.abs());
kernel1!(ABS_LONG: i64 => i64, |a| a.abs());
kernel1!(ABS_DOUBLE: f64 => f64, |a| a.abs());

kernel1!(SIGN_BYTE: i8 => i8, |a| a.signum());
kernel1!(SIGN_SHORT: i16 => i16, |a| a.signum());
kernel1!(SIGN_INT: i32 => i32, |a| a.simd_eq(splat(INT_NULL)).select(a, a.signum()));
kernel1!(SIGN_LONG: i64 => i64, |a| a.simd_eq(splat(LONG_NULL)).select(a, a.signum()));
// Math.signum: zero and NaN are their own sign
kernel1!(SIGN_FLOAT: f32 => f32, |a| (a.simd_eq(splat(0.0)) | a.is_nan()).select(a, splat(1.0f32).copysign(a)));
// the generated SIGN_DOUBLE reads a zero as positive zero
kernel1!(SIGN_DOUBLE: f64 => f64, |a| a.simd_eq(splat(0.0)).select(
    splat(0.0),
    a.is_nan().select(a, splat(1.0f64).copysign(a))
));

kernel2!(REM_INT: i32, i32 => i32, |a, b| per_lane2(a, b, |a, b| {
    if a == INT_NULL || b == INT_NULL || b == 0 {
        INT_NULL
    } else {
        a.wrapping_rem(b)
    }
}));
kernel2!(REM_LONG: i64, i64 => i64, |a, b| per_lane2(a, b, |a, b| {
    if a == LONG_NULL || b == LONG_NULL || b == 0 {
        LONG_NULL
    } else {
        a.wrapping_rem(b)
    }
}));
kernel2!(REM_FLOAT: f32, f32 => f32, |a, b| per_lane2(a, b, |a, b| a % b));
kernel2!(REM_DOUBLE: f64, f64 => f64, |a, b| per_lane2(a, b, |a, b| a % b));

kernel1!(BITWISE_NOT_INT: i32 => i32, |a| a.simd_eq(splat(INT_NULL)).select(a, !a));
kernel1!(BITWISE_NOT_LONG: i64 => i64, |a| a.simd_eq(splat(LONG_NULL)).select(a, !a));
kernel2!(BITWISE_AND_INT: i32, i32 => i32, |a, b| int_nulls(a, b).select(splat(INT_NULL), a & b));
kernel2!(BITWISE_OR_INT: i32, i32 => i32, |a, b| int_nulls(a, b).select(splat(INT_NULL), a | b));
kernel2!(BITWISE_XOR_INT: i32, i32 => i32, |a, b| int_nulls(a, b).select(splat(INT_NULL), a ^ b));
kernel2!(BITWISE_AND_LONG: i64, i64 => i64, |a, b| long_nulls(a, b).select(splat(LONG_NULL), a & b));
kernel2!(BITWISE_OR_LONG: i64, i64 => i64, |a, b| long_nulls(a, b).select(splat(LONG_NULL), a | b));
kernel2!(BITWISE_XOR_LONG: i64, i64 => i64, |a, b| long_nulls(a, b).select(splat(LONG_NULL), a ^ b));

kernel1!(CEIL_FLOAT: f32 => f32, |a| a.cast::<f64>().ceil().cast::<f32>());
kernel1!(FLOOR_FLOAT: f32 => f32, |a| a.cast::<f64>().floor().cast::<f32>());
kernel1!(CEIL_DOUBLE: f64 => f64, |a| a.ceil());
kernel1!(FLOOR_DOUBLE: f64 => f64, |a| a.floor());

kernel1!(SQRT: f64 => f64, |a| a.sqrt());
// Java's kernels call StrictMath for these, and Math, which may differ from
// StrictMath by an ulp, for EXP, LN, LOG, COT, ATAN2 and POWER: the engine
// computes all of them as StrictMath does, in vector code
kernel1!(SIN: f64 => f64, |a| vmath::sin(a));
kernel1!(COS: f64 => f64, |a| vmath::cos(a));
kernel1!(TAN: f64 => f64, |a| vmath::tan(a));
kernel1!(ASIN: f64 => f64, |a| vmath::asin(a));
kernel1!(ACOS: f64 => f64, |a| vmath::acos(a));
kernel1!(ATAN: f64 => f64, |a| vmath::atan(a));
kernel1!(COT: f64 => f64, |a| v_finite(splat(1.0) / vmath::tan(a)));
kernel1!(EXP: f64 => f64, |a| vmath::exp(a));
kernel1!(LN: f64 => f64, |a| vmath::log(a));
kernel1!(LOG: f64 => f64, |a| vmath::log10(a));
kernel2!(ATAN2: f64, f64 => f64, |a, b| vmath::atan2(a, b));
kernel2!(POWER: f64, f64 => f64, |a, b| vmath::pow(a, b));
kernel1!(DEGREES: f64 => f64, |a| a * splat(RADIANS_TO_DEGREES));
kernel1!(RADIANS: f64 => f64, |a| a * splat(DEGREES_TO_RADIANS));
kernel1!(ROUND_DOUBLE_ZERO_SCALE: f64 => f64, |a| per_lane1(a, |a| {
    if is_finite(a) {
        java_round(a) as f64
    } else {
        f64::NAN
    }
}));

kernel2!(BITWISE_AND_IPV4: i32, i32 => i32, |a, b| ipv4_nulls(a, b).select(splat(IPV4_NULL), a & b));
kernel2!(BITWISE_OR_IPV4: i32, i32 => i32, |a, b| ipv4_nulls(a, b).select(splat(IPV4_NULL), a | b));
kernel1!(BITWISE_NOT_IPV4: i32 => i32, |a| a.simd_eq(splat(IPV4_NULL)).select(a, !a));
kernel2!(IPV4_MINUS_IPV4: i32, i32 => i64, |a, b| ipv4_nulls(a, b)
    .cast::<i64>()
    .select(splat(LONG_NULL), v_ipv4_to_long(a) - v_ipv4_to_long(b)));
kernel2!(IPV4_MINUS_INT: i32, i32 => i32, |a, b| (b.simd_eq(splat(INT_NULL))
    | a.cast::<u32>().simd_le(b.cast::<u32>()))
.select(splat(IPV4_NULL), a - b));
// the sum leaves the addresses where it is below 0 or above 2^32 - 1
kernel2!(IPV4_PLUS_INT: i32, i32 => i32, |a, b| {
    let sum = v_ipv4_to_long(a) + b.cast::<i64>();
    let outside = (sum.simd_lt(splat(0)) | sum.simd_gt(splat(u32::MAX as i64))).cast::<i32>();
    (a.simd_eq(splat(IPV4_NULL)) | b.simd_eq(splat(INT_NULL)) | outside).select(splat(IPV4_NULL), a + b)
});
kernel2!(INT_PLUS_IPV4: i32, i32 => i32, |a, b| (a.simd_eq(splat(INT_NULL)) | b.simd_eq(splat(IPV4_NULL)))
    .select(splat(IPV4_NULL), a + b));

/// The lanes where `a` or `b` is the IPv4 NULL.
#[inline(always)]
fn ipv4_nulls(a: V<i32>, b: V<i32>) -> Mask<i32, LANES> {
    a.simd_eq(splat(IPV4_NULL)) | b.simd_eq(splat(IPV4_NULL))
}

/// [`ipv4_to_long`] of each lane.
#[inline(always)]
fn v_ipv4_to_long(value: V<i32>) -> V<i64> {
    value.cast::<u32>().cast::<i64>()
}

kernel2!(EQ_INT: i32, i32 => u8, |a, b| boolean(a.simd_eq(b)));
kernel2!(NE_INT: i32, i32 => u8, |a, b| boolean(a.simd_ne(b)));
kernel2!(LT_INT: i32, i32 => u8, |a, b| boolean(v_less_than_int(a, b, false)));
kernel2!(GE_INT: i32, i32 => u8, |a, b| boolean(v_less_than_int(a, b, true)));
kernel2!(EQ_LONG: i64, i64 => u8, |a, b| boolean(a.simd_eq(b)));
kernel2!(NE_LONG: i64, i64 => u8, |a, b| boolean(a.simd_ne(b)));
kernel2!(LT_LONG: i64, i64 => u8, |a, b| boolean(v_less_than_long(a, b, false)));
kernel2!(GE_LONG: i64, i64 => u8, |a, b| boolean(v_less_than_long(a, b, true)));
kernel2!(EQ_DOUBLE: f64, f64 => u8, |a, b| boolean(v_double_equals(a, b)));
kernel2!(NE_DOUBLE: f64, f64 => u8, |a, b| boolean(!v_double_equals(a, b)));
kernel2!(LT_DOUBLE: f64, f64 => u8, |a, b| boolean(!v_double_equals(a, b) & a.simd_lt(b)));
kernel2!(GE_DOUBLE: f64, f64 => u8, |a, b| boolean(v_double_equals(a, b) | a.simd_gt(b)));

kernel1!(NOT: u8 => u8, |a| boolean(!is_true(a)));

/// The kernel of a generated operation of one operand, and the type it reads
/// the operand in.
fn unary(name: &str) -> Option<(Kernel, SqlType)> {
    use SqlType as T;
    Some(match name {
        "NEG_BYTE" => (NEG_BYTE, T::BYTE),
        "NEG_SHORT" => (NEG_SHORT, T::SHORT),
        "NEG_INT" => (NEG_INT, T::INT),
        "NEG_LONG" => (NEG_LONG, T::LONG),
        "NEG_FLOAT" => (NEG_FLOAT, T::FLOAT),
        "NEG_DOUBLE" => (NEG_DOUBLE, T::DOUBLE),
        "ABS_SHORT" => (ABS_SHORT, T::SHORT),
        "ABS_INT" => (ABS_INT, T::INT),
        "ABS_LONG" => (ABS_LONG, T::LONG),
        "ABS_DOUBLE" => (ABS_DOUBLE, T::DOUBLE),
        "SIGN_BYTE" => (SIGN_BYTE, T::BYTE),
        "SIGN_SHORT" => (SIGN_SHORT, T::SHORT),
        "SIGN_INT" => (SIGN_INT, T::INT),
        "SIGN_LONG" => (SIGN_LONG, T::LONG),
        "SIGN_FLOAT" => (SIGN_FLOAT, T::FLOAT),
        "SIGN_DOUBLE" => (SIGN_DOUBLE, T::DOUBLE),
        "BITWISE_NOT_INT" => (BITWISE_NOT_INT, T::INT),
        "BITWISE_NOT_LONG" => (BITWISE_NOT_LONG, T::LONG),
        "BITWISE_NOT_IPV4" => (BITWISE_NOT_IPV4, T::IPV4),
        "CEIL_FLOAT" => (CEIL_FLOAT, T::FLOAT),
        "FLOOR_FLOAT" => (FLOOR_FLOAT, T::FLOAT),
        "CEIL_DOUBLE" => (CEIL_DOUBLE, T::DOUBLE),
        "FLOOR_DOUBLE" => (FLOOR_DOUBLE, T::DOUBLE),
        "SQRT" => (SQRT, T::DOUBLE),
        "SIN" => (SIN, T::DOUBLE),
        "COS" => (COS, T::DOUBLE),
        "TAN" => (TAN, T::DOUBLE),
        "ASIN" => (ASIN, T::DOUBLE),
        "ACOS" => (ACOS, T::DOUBLE),
        "ATAN" => (ATAN, T::DOUBLE),
        "COT" => (COT, T::DOUBLE),
        "EXP" => (EXP, T::DOUBLE),
        "LN" => (LN, T::DOUBLE),
        "LOG" => (LOG, T::DOUBLE),
        "DEGREES" => (DEGREES, T::DOUBLE),
        "RADIANS" => (RADIANS, T::DOUBLE),
        "ROUND_DOUBLE_ZERO_SCALE" => (ROUND_DOUBLE_ZERO_SCALE, T::DOUBLE),
        "NOT" => (NOT, T::BOOLEAN),
        _ => return None,
    })
}

/// The kernel of a generated operation of two operands in its registered
/// negation, and the types it reads the operands in.
fn binary(name: &str, negated: bool) -> Option<(Kernel, SqlType, SqlType)> {
    use SqlType as T;
    let pick = |plain: Kernel, complement: Kernel| if negated { complement } else { plain };
    Some(match name {
        "ADD_INT" => (ADD_INT, T::INT, T::INT),
        "SUB_INT" => (SUB_INT, T::INT, T::INT),
        "MUL_INT" => (MUL_INT, T::INT, T::INT),
        "DIV_INT" => (DIV_INT, T::INT, T::INT),
        "ADD_LONG" => (ADD_LONG, T::LONG, T::LONG),
        "SUB_LONG" => (SUB_LONG, T::LONG, T::LONG),
        "MUL_LONG" => (MUL_LONG, T::LONG, T::LONG),
        "DIV_LONG" => (DIV_LONG, T::LONG, T::LONG),
        "ADD_FLOAT" => (ADD_FLOAT, T::FLOAT, T::FLOAT),
        "SUB_FLOAT" => (SUB_FLOAT, T::FLOAT, T::FLOAT),
        "MUL_FLOAT" => (MUL_FLOAT, T::FLOAT, T::FLOAT),
        "DIV_FLOAT" => (DIV_FLOAT, T::FLOAT, T::FLOAT),
        "ADD_DOUBLE" => (ADD_DOUBLE, T::DOUBLE, T::DOUBLE),
        "SUB_DOUBLE" => (SUB_DOUBLE, T::DOUBLE, T::DOUBLE),
        "MUL_DOUBLE" => (MUL_DOUBLE, T::DOUBLE, T::DOUBLE),
        "DIV_DOUBLE" => (DIV_DOUBLE, T::DOUBLE, T::DOUBLE),
        "ATAN2" => (ATAN2, T::DOUBLE, T::DOUBLE),
        "POWER" => (POWER, T::DOUBLE, T::DOUBLE),
        "REM_FLOAT" => (REM_FLOAT, T::FLOAT, T::FLOAT),
        "REM_DOUBLE" => (REM_DOUBLE, T::DOUBLE, T::DOUBLE),
        "BITWISE_AND_INT" => (BITWISE_AND_INT, T::INT, T::INT),
        "BITWISE_OR_INT" => (BITWISE_OR_INT, T::INT, T::INT),
        "BITWISE_XOR_INT" => (BITWISE_XOR_INT, T::INT, T::INT),
        "BITWISE_AND_LONG" => (BITWISE_AND_LONG, T::LONG, T::LONG),
        "BITWISE_OR_LONG" => (BITWISE_OR_LONG, T::LONG, T::LONG),
        "BITWISE_XOR_LONG" => (BITWISE_XOR_LONG, T::LONG, T::LONG),
        "BITWISE_AND_IPV4" => (BITWISE_AND_IPV4, T::IPV4, T::IPV4),
        "BITWISE_OR_IPV4" => (BITWISE_OR_IPV4, T::IPV4, T::IPV4),
        "IPV4_MINUS_IPV4" => (IPV4_MINUS_IPV4, T::IPV4, T::IPV4),
        "IPV4_MINUS_INT" => (IPV4_MINUS_INT, T::IPV4, T::INT),
        "IPV4_PLUS_INT" => (IPV4_PLUS_INT, T::IPV4, T::INT),
        "INT_PLUS_IPV4" => (INT_PLUS_IPV4, T::INT, T::IPV4),
        "EQ_INT" => (pick(EQ_INT, NE_INT), T::INT, T::INT),
        "LT_INT" => (pick(LT_INT, GE_INT), T::INT, T::INT),
        "EQ_LONG" => (pick(EQ_LONG, NE_LONG), T::LONG, T::LONG),
        "LT_LONG" => (pick(LT_LONG, GE_LONG), T::LONG, T::LONG),
        "EQ_DOUBLE" => (pick(EQ_DOUBLE, NE_DOUBLE), T::DOUBLE, T::DOUBLE),
        "LT_DOUBLE" => (pick(LT_DOUBLE, GE_DOUBLE), T::DOUBLE, T::DOUBLE),
        _ => return None,
    })
}

/// The rows of the selection whose first operand, an INT, is not NULL:
/// `RemInt` reads its divisor only there.
fn int_not_null(
    tier: Tier,
    first: &Vector,
    sel: Sel<'_>,
    rows: &mut AcVec<u32>,
) -> KernelResult<()> {
    rows::split::<i32, _>(
        tier,
        first,
        sel,
        |a: V<i32>| a.simd_ne(splat(INT_NULL)).to_bitmask(),
        rows,
        None,
    )
}

/// The rows of the selection whose divisor, a LONG read first, is neither
/// zero nor NULL: `RemLong` reads its dividend only there.
fn long_divisor(
    tier: Tier,
    first: &Vector,
    sel: Sel<'_>,
    rows: &mut AcVec<u32>,
) -> KernelResult<()> {
    rows::split::<i64, _>(
        tier,
        first,
        sel,
        |b: V<i64>| (b.simd_ne(splat(0)) & b.simd_ne(splat(LONG_NULL))).to_bitmask(),
        rows,
        None,
    )
}

pub fn resolve(
    raw: &RawInstr,
    cx: &Context,
    conversions: &mut AcVec<Option<Conversion>>,
) -> KernelResult<Option<Op>> {
    let negated = raw.flags & crate::kernel::expr::program::flags::NEGATED != 0;
    match raw.name {
        "AND" | "OR" => {
            convert_arg(raw, cx, 0, SqlType::BOOLEAN, Mode::Implicit, conversions)?;
            convert_arg(raw, cx, 1, SqlType::BOOLEAN, Mode::Implicit, conversions)?;
            return Ok(Some(if raw.name == "AND" { Op::And } else { Op::Or }));
        }
        "REM_INT" => {
            convert_arg(raw, cx, 0, SqlType::INT, Mode::Implicit, conversions)?;
            convert_arg(raw, cx, 1, SqlType::INT, Mode::Implicit, conversions)?;
            return Ok(Some(Op::Guarded {
                kernel: REM_INT,
                first: 0,
                guard: int_not_null,
            }));
        }
        "REM_LONG" => {
            convert_arg(raw, cx, 0, SqlType::LONG, Mode::Implicit, conversions)?;
            convert_arg(raw, cx, 1, SqlType::LONG, Mode::Implicit, conversions)?;
            return Ok(Some(Op::Guarded {
                kernel: REM_LONG,
                first: 1,
                guard: long_divisor,
            }));
        }
        _ => {}
    }
    if let Some((kernel, operand)) = unary(raw.name) {
        if raw.args.len() != 1 {
            return Ok(None);
        }
        convert_arg(raw, cx, 0, operand, Mode::Implicit, conversions)?;
        return Ok(Some(Op::Kernel(kernel)));
    }
    if let Some((kernel, left, right)) = binary(raw.name, negated) {
        if raw.args.len() != 2 {
            return Ok(None);
        }
        convert_arg(raw, cx, 0, left, Mode::Implicit, conversions)?;
        convert_arg(raw, cx, 1, right, Mode::Implicit, conversions)?;
        return Ok(Some(Op::Kernel(kernel)));
    }
    Ok(None)
}

#[cfg(test)]
mod tests {
    use super::*;

    const INTS: [i32; 9] = [
        INT_NULL,
        INT_NULL + 1,
        -2,
        -1,
        0,
        1,
        2,
        i32::MAX - 1,
        i32::MAX,
    ];
    const LONGS: [i64; 9] = [
        LONG_NULL,
        LONG_NULL + 1,
        -2,
        -1,
        0,
        1,
        2,
        i64::MAX - 1,
        i64::MAX,
    ];
    const DOUBLES: [f64; 14] = [
        f64::NAN,
        f64::INFINITY,
        f64::NEG_INFINITY,
        -0.0,
        0.0,
        f64::MIN_POSITIVE,
        5e-324,
        1e-11,
        1.0,
        1.0 + 1e-11,
        -1.0,
        f64::MAX,
        f64::MIN,
        123.456,
    ];

    /// Every pair of `values`, as vectors of [`LANES`] lanes each.
    fn pairs<T: Lane>(values: &[T]) -> Vec<(V<T>, V<T>)> {
        let all: Vec<(T, T)> = values
            .iter()
            .flat_map(|&a| values.iter().map(move |&b| (a, b)))
            .collect();
        all.chunks(LANES)
            .map(|chunk| {
                let mut a = [T::default(); LANES];
                let mut b = [T::default(); LANES];
                for (lane, &(x, y)) in chunk.iter().enumerate() {
                    a[lane] = x;
                    b[lane] = y;
                }
                (V::from_array(a), V::from_array(b))
            })
            .collect()
    }

    use crate::kernel::expr::ops::kernels::Lane;

    #[test]
    fn vector_comparisons_match_numbers() {
        for (a, b) in pairs(&INTS) {
            for negated in [false, true] {
                let lanes = v_less_than_int(a, b, negated).to_array();
                for lane in 0..LANES {
                    assert_eq!(
                        lanes[lane],
                        less_than_int(a[lane], b[lane], negated),
                        "{} {}",
                        a[lane],
                        b[lane]
                    );
                }
            }
        }
        for (a, b) in pairs(&LONGS) {
            for negated in [false, true] {
                let lanes = v_less_than_long(a, b, negated).to_array();
                for lane in 0..LANES {
                    assert_eq!(
                        lanes[lane],
                        less_than_long(a[lane], b[lane], negated),
                        "{} {}",
                        a[lane],
                        b[lane]
                    );
                }
            }
        }
        for (a, b) in pairs(&DOUBLES) {
            let lanes = v_double_equals(a, b).to_array();
            for lane in 0..LANES {
                assert_eq!(
                    lanes[lane],
                    double_equals(a[lane], b[lane]),
                    "{} {}",
                    a[lane],
                    b[lane]
                );
            }
        }
    }

    #[test]
    fn vector_addresses_read_unsigned() {
        let (a, _) = pairs(&INTS)[0];
        let lanes = v_ipv4_to_long(a).to_array();
        for lane in 0..LANES {
            assert_eq!(lanes[lane], ipv4_to_long(a[lane]));
        }
    }
}
