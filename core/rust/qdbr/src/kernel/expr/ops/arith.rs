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

//! The arithmetic, the comparisons and the mathematical functions of numbers,
//! each a formula over vectors.
//!
//! An operation reads each operand through the getter of the type its
//! kernel declares, so the resolution converts an operand of another type
//! implicitly. A negated overload selects the complement of its operation:
//! `!=` of `=`, `>=` of `<`.

use crate::allocator::AcVec;
use crate::kernel::error::KernelResult;
use crate::kernel::expr::ops::division::{
    div_int, div_long, div_power_of_two, div_power_of_two_int, rem_double, rem_int, rem_long,
    Divisor, IntDivisor,
};
use crate::kernel::expr::ops::kernels::{
    halves2, kernel1, kernel2, map1, map1_by_width, run_map2, run_map2_simd, splat, BinarySimd,
    LANES, V,
};
use crate::kernel::expr::ops::mixed::with_narrow;
use crate::kernel::expr::ops::ranges::with_shared;
use crate::kernel::expr::ops::vmath;
use crate::kernel::expr::ops::{convert_arg, Family};
use std::simd::cmp::{SimdPartialEq, SimdPartialOrd};
use std::simd::num::{SimdFloat, SimdInt, SimdUint};
use std::simd::{Mask, Select, Simd, StdFloat};

use crate::kernel::expr::program::{Context, RawInstr};
use crate::kernel::expr::registry::{Args, Conversion, Cx, Kernel, Mode, Op, Role};
use crate::kernel::expr::rows;
use crate::kernel::expr::types::{nulls, SqlType};
use crate::kernel::expr::vector::{Sel, Vector};
#[cfg(target_arch = "x86_64")]
use crate::kernel::simd::Isa;
use crate::kernel::simd::{Simd as IsaSimd, Tier};

const INT_NULL: i32 = nulls::INT;
const LONG_NULL: i64 = nulls::LONG;
const IPV4_NULL: i32 = nulls::IPV4;
/// The double past the largest long, which the largest long rounds to.
pub const LONG_END: f64 = (1u64 << 63) as f64;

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

/// `Numbers.lessThan(double, double, negated)`: `a < b` by more than the
/// tolerance, or its complement for values that compare.
#[cfg(test)]
pub fn less_than_double(a: f64, b: f64, negated: bool) -> bool {
    let eq = double_equals(a, b);
    if negated {
        eq || a > b
    } else {
        !eq && a < b
    }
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
#[cfg(test)]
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

/// The double of [`java_round`] of each finite lane.
#[inline(always)]
fn v_java_round(a: V<f64>) -> V<f64> {
    // the difference is exact but for a magnitude below a half, where it
    // stays on its side of the half
    let floor = a.floor();
    let rounded = (a - floor)
        .simd_ge(splat(0.5))
        .select(floor + splat(1.0), floor);
    // a long has no negative zero, and ends at 2^63
    rounded.simd_clamp(splat(-LONG_END), splat(LONG_END)) + splat(0.0)
}

/// `Math.toDegrees`: JDK 9 and later multiply by the constant.
const RADIANS_TO_DEGREES: f64 = 57.295_779_513_082_32;
/// `Math.toRadians`.
pub const DEGREES_TO_RADIANS: f64 = 0.017_453_292_519_943_295;

/// The lanes where `a` or `b` is the INT NULL.
#[inline(always)]
fn int_nulls<const N: usize>(a: Simd<i32, N>, b: Simd<i32, N>) -> Mask<i32, N> {
    a.simd_eq(splat(INT_NULL)) | b.simd_eq(splat(INT_NULL))
}

/// The lanes where `a` or `b` is the LONG NULL.
#[inline(always)]
fn long_nulls(a: V<i64>, b: V<i64>) -> Mask<i64, LANES> {
    a.simd_eq(splat(LONG_NULL)) | b.simd_eq(splat(LONG_NULL))
}

/// Hides a 64-bit `Mask` behind an empty `asm!` barrier on AVX2 so LLVM combines 256-bit
/// `vpcmpeqq`/`vpcmpgtq`/`vcmppd` results with `vpand`/`vpandn`/`vpor` before narrowing the
/// 32-lane mask into bytes. Without this barrier, LLVM hoists narrowing above AND/OR, splitting
/// each 4-lane vector into 128-bit halves and widening again (~2x instructions per row on AVX2).
///
/// # Safety
/// The CPU supports AVX2 (call only when `cx.tier.isa() == Isa::Avx2`).
#[cfg(target_arch = "x86_64")]
#[target_feature(enable = "avx2")]
#[inline]
pub(super) unsafe fn hide_mask64x8(mask: Mask<i64, LANES>) -> V<i64> {
    use std::arch::asm;
    use std::arch::x86_64::__m256i;
    use std::mem::transmute;
    // SAFETY: `V<i64>` has 8 x 64-bit lanes (512 bits), matching `[__m256i; 2]`; the inline
    // assembly is a pure no-op on both `ymm` registers.
    unsafe {
        let [mut lo, mut hi]: [__m256i; 2] = transmute(mask.to_simd());
        asm!("/* {0} */", inout(ymm_reg) lo, options(pure, nomem, nostack, preserves_flags));
        asm!("/* {0} */", inout(ymm_reg) hi, options(pure, nomem, nostack, preserves_flags));
        transmute([lo, hi])
    }
}

/// [`double_equals`] of each pair of lanes, using the tier's FP-domain non-finite test
/// (`vfpclasspd` on AVX-512, `vandpd + vcmpnlt_uqpd` on AVX2, `vcagtq_f64` on NEON).
#[inline(always)]
fn v_double_equals_simd<S: IsaSimd>(simd: S, l: V<f64>, r: V<f64>) -> Mask<i64, LANES> {
    let both_nonfinite = simd.is_nonfinite_f64(l) & simd.is_nonfinite_f64(r);
    both_nonfinite | (l - r).abs().simd_le(splat(DOUBLE_TOLERANCE))
}

/// [`less_than_double`] of each pair of lanes, using the tier's FP-domain non-finite test.
#[inline(always)]
fn v_less_than_double_simd<S: IsaSimd>(
    simd: S,
    a: V<f64>,
    b: V<f64>,
    negated: bool,
) -> Mask<i64, LANES> {
    let both_nonfinite = simd.is_nonfinite_f64(a) & simd.is_nonfinite_f64(b);
    if negated {
        both_nonfinite | (a - b).simd_ge(splat(-DOUBLE_TOLERANCE))
    } else {
        !both_nonfinite & (b - a).simd_gt(splat(DOUBLE_TOLERANCE))
    }
}

/// [`double_equals`] of each pair of lanes.
#[inline(always)]
pub fn v_double_equals<const N: usize>(l: Simd<f64, N>, r: Simd<f64, N>) -> Mask<i64, N> {
    !(l.is_finite() | r.is_finite()) | (l - r).abs().simd_le(Simd::splat(DOUBLE_TOLERANCE))
}

/// [`less_than_double`] of each pair of lanes.
#[cfg(test)]
#[inline(always)]
fn v_less_than_double<const N: usize>(
    a: Simd<f64, N>,
    b: Simd<f64, N>,
    negated: bool,
) -> Mask<i64, N> {
    // the difference tells the order too, unless both are NULL: that of
    // -Infinity and Infinity is infinite
    let has_value = a.is_finite() | b.is_finite();
    if negated {
        !has_value | (a - b).simd_ge(Simd::splat(-DOUBLE_TOLERANCE))
    } else {
        has_value & (b - a).simd_gt(Simd::splat(DOUBLE_TOLERANCE))
    }
}

/// [`less_than_long`] of each pair of lanes.
#[inline(always)]
pub fn v_less_than_long<const N: usize>(
    a: Simd<i64, N>,
    b: Simd<i64, N>,
    negated: bool,
) -> Mask<i64, N> {
    // NULL is the smallest value, which none is less than
    if negated {
        a.simd_eq(b) | (b.simd_ne(Simd::splat(LONG_NULL)) & a.simd_gt(b))
    } else {
        a.simd_ne(Simd::splat(LONG_NULL)) & a.simd_lt(b)
    }
}

/// [`less_than_long`] on AVX2, keeping bitwise mask combinations in 256-bit registers before
/// narrowing to bytes via [`hide_mask64x8`].
///
/// # Safety
/// The CPU supports AVX2.
#[cfg(target_arch = "x86_64")]
#[inline(always)]
unsafe fn v_less_than_long_avx2(a: V<i64>, b: V<i64>, is_negated: bool) -> Mask<i64, LANES> {
    // SAFETY: caller guarantees AVX2 support; every lane of `hide_mask64x8` is all-0 or all-1,
    // so bitwise `!`, `&`, `|` produce a valid mask.
    unsafe {
        let res = if is_negated {
            hide_mask64x8(a.simd_eq(b))
                | (!hide_mask64x8(b.simd_eq(splat(LONG_NULL))) & hide_mask64x8(a.simd_gt(b)))
        } else {
            !hide_mask64x8(a.simd_eq(splat(LONG_NULL))) & hide_mask64x8(a.simd_lt(b))
        };
        Mask::from_simd_unchecked(res)
    }
}

/// [`less_than_int`] of each pair of lanes.
#[inline(always)]
fn v_less_than_int<const N: usize>(
    a: Simd<i32, N>,
    b: Simd<i32, N>,
    negated: bool,
) -> Mask<i32, N> {
    // as in `v_less_than_long`
    if negated {
        a.simd_eq(b) | (b.simd_ne(splat(INT_NULL)) & a.simd_gt(b))
    } else {
        a.simd_ne(splat(INT_NULL)) & a.simd_lt(b)
    }
}

/// The generator's `finite` of each lane: a value that is not finite is
/// NULL.
#[inline(always)]
pub fn v_finite(value: V<f64>) -> V<f64> {
    value.is_finite().select(value, splat(f64::NAN))
}

/// The generator's `finite` of a float, which Java widens to test.
#[inline(always)]
fn v_finite_float<const N: usize>(value: Simd<f32, N>) -> Simd<f32, N> {
    value.is_finite().select(value, splat(f32::NAN))
}

macro_rules! integral {
    (
        $add:ident, $sub:ident, $mul:ident, $div:ident, $rem:ident, $t:ty,
        $nulls:ident, $null:expr, $quotient:ident, $remainder:ident $(, $narrow:ident)?
    ) => {
        // vector arithmetic on integers wraps, as Java's does
        kernel2!($($narrow)? $add: $t, $t => $t, |a, b| $nulls(a, b).select(splat($null), a + b));
        kernel2!($($narrow)? $sub: $t, $t => $t, |a, b| $nulls(a, b).select(splat($null), a - b));
        kernel2!($($narrow)? $mul: $t, $t => $t, |a, b| $nulls(a, b).select(splat($null), a * b));
        kernel2!($div: $t, $t => $t, |a, b| {
            $quotient(a, b, $nulls(a, b) | b.simd_eq(splat(0)), $null)
        });
        kernel2!($rem: $t, $t => $t, |a, b| {
            $remainder(a, b, $nulls(a, b) | b.simd_eq(splat(0)), $null)
        });
    };
}

integral!(
    ADD_INT,
    SUB_INT,
    MUL_INT,
    DIV_INT_EACH,
    REM_INT_EACH,
    i32,
    int_nulls,
    INT_NULL,
    div_int,
    rem_int,
    narrow
);
integral!(
    ADD_LONG,
    SUB_LONG,
    MUL_LONG,
    DIV_LONG_EACH,
    REM_LONG_EACH,
    i64,
    long_nulls,
    LONG_NULL,
    div_long,
    rem_long
);

/// `body` of the first operand, an INT, or NULL where that is, widened to 16 lanes on AVX-512.
macro_rules! by_shared_int {
    ($cx:expr, $args:expr, $out:expr, |$a:ident| $body:expr) => {
        map1_by_width!(i32 => i32, $cx, $args.get(0)?, $out, |$a| {
            $a.simd_eq(splat(INT_NULL)).select(splat(INT_NULL), $body)
        })
    };
}

const DIV_INT: Kernel = Kernel {
    run: |cx, args, out| match shared_int_divisor(args)? {
        SharedIntDivisor::ZeroOrNull => out.set_scalar(INT_NULL),
        // `INT_NULL / 1 == INT_NULL`, and two's-complement `0 - INT_NULL == INT_NULL`
        SharedIntDivisor::Valid(divisor, false) if divisor.value() == 1 => {
            map1_by_width!(i32 => i32, cx, args.get(0)?, out, |a| a)
        }
        SharedIntDivisor::Valid(divisor, true) if divisor.value() == 1 => {
            map1_by_width!(i32 => i32, cx, args.get(0)?, out, |a| splat(0) - a)
        }
        SharedIntDivisor::Valid(divisor, false) if divisor.value().is_power_of_two() => {
            let bits = divisor.value().trailing_zeros();
            by_shared_int!(cx, args, out, |a| div_power_of_two_int(a, bits))
        }
        SharedIntDivisor::Valid(divisor, true) if divisor.value().is_power_of_two() => {
            let bits = divisor.value().trailing_zeros();
            by_shared_int!(cx, args, out, |a| splat(0) - div_power_of_two_int(a, bits))
        }
        SharedIntDivisor::Valid(divisor, false) => {
            by_shared_int!(cx, args, out, |a| divisor.div(a))
        }
        SharedIntDivisor::Valid(divisor, true) => {
            by_shared_int!(cx, args, out, |a| divisor.div_neg(a))
        }
        SharedIntDivisor::PerRow => (DIV_INT_EACH.run)(cx, args, out),
    },
    ..DIV_INT_EACH
};

const REM_INT: Kernel = Kernel {
    run: |cx, args, out| match shared_int_divisor(args)? {
        SharedIntDivisor::ZeroOrNull => out.set_scalar(INT_NULL),
        SharedIntDivisor::Valid(divisor, _) if divisor.value() == 1 => {
            by_shared_int!(cx, args, out, |_a| splat(0))
        }
        SharedIntDivisor::Valid(divisor, _) if divisor.value().is_power_of_two() => {
            let bits = divisor.value().trailing_zeros();
            by_shared_int!(cx, args, out, |a| {
                a - (div_power_of_two_int(a, bits) << splat(bits as i32))
            })
        }
        SharedIntDivisor::Valid(divisor, _) => {
            by_shared_int!(cx, args, out, |a| divisor.rem(a))
        }
        SharedIntDivisor::PerRow => (REM_INT_EACH.run)(cx, args, out),
    },
    ..REM_INT_EACH
};

/// Classification of the second operand of `DIV_INT` / `REM_INT`.
enum SharedIntDivisor {
    /// Non-scalar divisor: evaluate lane by lane.
    PerRow,
    /// Scalar `0` or `INT_NULL`: every row produces `INT_NULL`.
    ZeroOrNull,
    /// Scalar non-zero, non-NULL divisor: its magnitude and whether it is negative.
    Valid(IntDivisor, bool),
}

fn shared_int_divisor(args: &Args) -> KernelResult<SharedIntDivisor> {
    let divisor = args.get(1)?;
    if !divisor.is_scalar() {
        return Ok(SharedIntDivisor::PerRow);
    }
    let divisor = divisor.first::<i32>()?;
    // the magnitude of NULL (`i32::MIN`) is no INT
    let Some(magnitude) = divisor
        .checked_abs()
        .and_then(|value| IntDivisor::new(value as u32))
    else {
        return Ok(SharedIntDivisor::ZeroOrNull);
    };
    Ok(SharedIntDivisor::Valid(magnitude, divisor < 0))
}

/// Classification of the second operand of `DIV_LONG` / `REM_LONG`.
enum SharedLongDivisor {
    /// Non-scalar divisor: evaluate lane by lane.
    PerRow,
    /// Scalar `0` or `LONG_NULL`: every row produces `LONG_NULL`.
    ZeroOrNull,
    /// Scalar non-zero, non-NULL divisor: its magnitude and whether it is negative.
    Valid(Divisor, bool),
}

const DIV_LONG: Kernel = Kernel {
    run: |cx, args, out| match shared_divisor(args)? {
        SharedLongDivisor::ZeroOrNull => out.set_scalar(LONG_NULL),
        // a quotient by a negative divisor is minus that by its magnitude
        SharedLongDivisor::Valid(divisor, is_negative)
            if (divisor.value as u64).is_power_of_two() =>
        {
            let bits = divisor.value.trailing_zeros();
            by_shared(
                cx,
                args,
                out,
                #[inline(always)]
                |a| {
                    let quotient = div_power_of_two(a, bits);
                    if is_negative {
                        -quotient
                    } else {
                        quotient
                    }
                },
            )
        }
        SharedLongDivisor::Valid(divisor, true) => by_shared(
            cx,
            args,
            out,
            #[inline(always)]
            |a| -divisor.div(a),
        ),
        SharedLongDivisor::Valid(divisor, false) => by_shared(
            cx,
            args,
            out,
            #[inline(always)]
            |a| divisor.div(a),
        ),
        SharedLongDivisor::PerRow => (DIV_LONG_EACH.run)(cx, args, out),
    },
    ..DIV_LONG_EACH
};

const REM_LONG: Kernel = Kernel {
    run: |cx, args, out| match shared_divisor(args)? {
        SharedLongDivisor::ZeroOrNull => out.set_scalar(LONG_NULL),
        SharedLongDivisor::Valid(divisor, _) => by_shared(
            cx,
            args,
            out,
            #[inline(always)]
            |a| divisor.rem(a),
        ),
        SharedLongDivisor::PerRow => (REM_LONG_EACH.run)(cx, args, out),
    },
    ..REM_LONG_EACH
};

/// The magnitude of the second operand, a LONG, and whether it is negative, when
/// all rows share it and it divides: it is neither 0 nor NULL.
fn shared_divisor(args: &Args) -> KernelResult<SharedLongDivisor> {
    let divisor = args.get(1)?;
    if !divisor.is_scalar() {
        return Ok(SharedLongDivisor::PerRow);
    }
    let divisor = divisor.first::<i64>()?;
    // the magnitude of NULL is no LONG
    let Some(magnitude) = divisor.checked_abs().and_then(Divisor::new) else {
        return Ok(SharedLongDivisor::ZeroOrNull);
    };
    Ok(SharedLongDivisor::Valid(magnitude, divisor < 0))
}

/// `f` of the first operand, a LONG, or NULL where that is.
fn by_shared(
    cx: &mut Cx,
    args: &Args,
    out: &mut Vector,
    f: impl Fn(V<i64>) -> V<i64> + Copy,
) -> KernelResult<()> {
    map1(
        cx,
        args.get(0)?,
        out,
        #[inline(always)]
        |a: V<i64>| a.simd_eq(splat(LONG_NULL)).select(splat(LONG_NULL), f(a)),
    )
}

kernel2!(narrow ADD_FLOAT: f32, f32 => f32, |a, b| a + b);
kernel2!(narrow SUB_FLOAT: f32, f32 => f32, |a, b| a - b);
kernel2!(narrow MUL_FLOAT: f32, f32 => f32, |a, b| a * b);
kernel2!(narrow DIV_FLOAT: f32, f32 => f32, |a, b| v_finite_float(a / b));
kernel2!(ADD_DOUBLE: f64, f64 => f64, |a, b| a + b);
kernel2!(SUB_DOUBLE: f64, f64 => f64, |a, b| a - b);
kernel2!(MUL_DOUBLE: f64, f64 => f64, |a, b| a * b);
kernel2!(DIV_DOUBLE: f64, f64 => f64, |a, b| v_finite(a / b));

kernel1!(byte NEG_BYTE: i8 => i8, |a| splat(0) - a);
kernel1!(short NEG_SHORT: i16 => i16, |a| splat(0) - a);
kernel1!(narrow NEG_INT: i32 => i32, |a| splat(0) - a);
kernel1!(NEG_LONG: i64 => i64, |a| splat(0) - a);
kernel1!(narrow NEG_FLOAT: f32 => f32, |a| -a);
kernel1!(NEG_DOUBLE: f64 => f64, |a| -a);

// Math.abs: the smallest value is its own absolute value, so NULL stays NULL
kernel1!(short ABS_SHORT: i16 => i16, |a| a.abs());
kernel1!(narrow ABS_INT: i32 => i32, |a| a.abs());
kernel1!(ABS_LONG: i64 => i64, |a| a.abs());
kernel1!(ABS_DOUBLE: f64 => f64, |a| a.abs());

kernel1!(byte SIGN_BYTE: i8 => i8, |a| a.signum());
kernel1!(short SIGN_SHORT: i16 => i16, |a| a.signum());
kernel1!(narrow SIGN_INT: i32 => i32, |a| a.simd_eq(splat(INT_NULL)).select(a, a.signum()));
kernel1!(SIGN_LONG: i64 => i64, |a| a.simd_eq(splat(LONG_NULL)).select(a, a.signum()));
// Math.signum: zero and NaN are their own sign
kernel1!(narrow SIGN_FLOAT: f32 => f32, |a| (a.simd_eq(splat(0.0)) | a.is_nan()).select(a, splat(1.0f32).copysign(a)));
// the generated SIGN_DOUBLE reads a zero as positive zero
kernel1!(SIGN_DOUBLE: f64 => f64, |a| a.simd_eq(splat(0.0)).select(
    splat(0.0),
    a.is_nan().select(a, splat(1.0f64).copysign(a))
));

// a float holds the exact remainder of floats
kernel2!(REM_FLOAT: f32, f32 => f32, |a, b| rem_double(a.cast(), b.cast()).cast());
kernel2!(REM_DOUBLE: f64, f64 => f64, |a, b| rem_double(a, b));

kernel1!(narrow BITWISE_NOT_INT: i32 => i32, |a| a.simd_eq(splat(INT_NULL)).select(a, !a));
kernel1!(BITWISE_NOT_LONG: i64 => i64, |a| a.simd_eq(splat(LONG_NULL)).select(a, !a));
kernel2!(narrow BITWISE_AND_INT: i32, i32 => i32, |a, b| int_nulls(a, b).select(splat(INT_NULL), a & b));
kernel2!(narrow BITWISE_OR_INT: i32, i32 => i32, |a, b| int_nulls(a, b).select(splat(INT_NULL), a | b));
kernel2!(narrow BITWISE_XOR_INT: i32, i32 => i32, |a, b| int_nulls(a, b).select(splat(INT_NULL), a ^ b));
kernel2!(BITWISE_AND_LONG: i64, i64 => i64, |a, b| long_nulls(a, b).select(splat(LONG_NULL), a & b));
kernel2!(BITWISE_OR_LONG: i64, i64 => i64, |a, b| long_nulls(a, b).select(splat(LONG_NULL), a | b));
kernel2!(BITWISE_XOR_LONG: i64, i64 => i64, |a, b| long_nulls(a, b).select(splat(LONG_NULL), a ^ b));

kernel1!(narrow CEIL_FLOAT: f32 => f32, |a| a.ceil());
kernel1!(narrow FLOOR_FLOAT: f32 => f32, |a| a.floor());
kernel1!(CEIL_DOUBLE: f64 => f64, |a| a.ceil());
kernel1!(FLOOR_DOUBLE: f64 => f64, |a| a.floor());

kernel1!(SQRT: f64 => f64, |a| a.sqrt());
// Java's functions call StrictMath for these, and Math, which may differ from
// StrictMath by an ulp, for EXP, LN, LOG, COT, ATAN2 and POWER: the engine
// computes all of them as StrictMath does, in vector code
kernel1!(slow SIN: f64 => f64, |a| vmath::sin(a));
kernel1!(slow COS: f64 => f64, |a| vmath::cos(a));
kernel1!(slow TAN: f64 => f64, |a| vmath::tan(a));
kernel1!(slow ASIN: f64 => f64, |a| vmath::asin(a));
kernel1!(slow ACOS: f64 => f64, |a| vmath::acos(a));
kernel1!(slow ATAN: f64 => f64, |a| vmath::atan(a));
kernel1!(slow COT: f64 => f64, |a| v_finite(splat(1.0) / vmath::tan(a)));
kernel1!(slow EXP: f64 => f64, |a| vmath::exp(a));
kernel1!(slow LN: f64 => f64, |a| vmath::log(a));
kernel1!(slow LOG: f64 => f64, |a| vmath::log10(a));
kernel2!(slow ATAN2: f64, f64 => f64, |a, b| vmath::atan2(a, b));
kernel2!(slow POWER: f64, f64 => f64, |a, b| vmath::pow(a, b));
kernel1!(DEGREES: f64 => f64, |a| a * splat(RADIANS_TO_DEGREES));
kernel1!(RADIANS: f64 => f64, |a| a * splat(DEGREES_TO_RADIANS));
kernel1!(ROUND_DOUBLE_ZERO_SCALE: f64 => f64, |a| a.is_finite()
    .select(v_java_round(a), splat(f64::NAN)));

kernel2!(narrow BITWISE_AND_IPV4: i32, i32 => i32, |a, b| ipv4_nulls(a, b).select(splat(IPV4_NULL), a & b));
kernel2!(narrow BITWISE_OR_IPV4: i32, i32 => i32, |a, b| ipv4_nulls(a, b).select(splat(IPV4_NULL), a | b));
kernel1!(narrow BITWISE_NOT_IPV4: i32 => i32, |a| a.simd_eq(splat(IPV4_NULL)).select(a, !a));
kernel2!(IPV4_MINUS_IPV4: i32, i32 => i64, |a, b| ipv4_nulls(a, b)
    .cast::<i64>()
    .select(splat(LONG_NULL), v_ipv4_to_long(a) - v_ipv4_to_long(b)));
kernel2!(narrow IPV4_MINUS_INT: i32, i32 => i32, |a, b| (b.simd_eq(splat(INT_NULL))
    | a.cast::<u32>().simd_le(b.cast::<u32>()))
.select(splat(IPV4_NULL), a - b));
// the sum leaves the addresses where it is below 0 or above 2^32 - 1
kernel2!(narrow IPV4_PLUS_INT: i32, i32 => i32, |a, b| {
    // it wraps then, and a wrapped sum is on the other side of the address
    let is_below = (a + b).cast::<u32>().simd_lt(a.cast::<u32>());
    let outside = is_below ^ b.simd_lt(splat(0));
    (a.simd_eq(splat(IPV4_NULL)) | b.simd_eq(splat(INT_NULL)) | outside).select(splat(IPV4_NULL), a + b)
});
kernel2!(narrow INT_PLUS_IPV4: i32, i32 => i32, |a, b| (a.simd_eq(splat(INT_NULL)) | b.simd_eq(splat(IPV4_NULL)))
    .select(splat(IPV4_NULL), a + b));

/// The lanes where `a` or `b` is the IPv4 NULL.
#[inline(always)]
fn ipv4_nulls<const N: usize>(a: Simd<i32, N>, b: Simd<i32, N>) -> Mask<i32, N> {
    a.simd_eq(splat(IPV4_NULL)) | b.simd_eq(splat(IPV4_NULL))
}

/// [`ipv4_to_long`] of each lane.
#[inline(always)]
fn v_ipv4_to_long(value: V<i32>) -> V<i64> {
    value.cast::<u32>().cast::<i64>()
}

kernel2!(narrow EQ_INT: i32, i32 => u8, |a, b| a.simd_eq(b));
kernel2!(narrow NE_INT: i32, i32 => u8, |a, b| a.simd_ne(b));
kernel2!(narrow LT_INT: i32, i32 => u8, |a, b| v_less_than_int(a, b, false));
kernel2!(narrow GE_INT: i32, i32 => u8, |a, b| v_less_than_int(a, b, true));
kernel2!(EQ_LONG: i64, i64 => u8, |a, b| a.simd_eq(b));
kernel2!(NE_LONG: i64, i64 => u8, |a, b| a.simd_ne(b));
pub const LT_LONG: Kernel = Kernel {
    can_fail: false,
    work: 1,
    role: Role::Any,
    takes_compact: false,
    run: |cx, args, out| run_lt_long::<false>(cx, args, out),
};
pub const GE_LONG: Kernel = Kernel {
    run: |cx, args, out| run_lt_long::<true>(cx, args, out),
    ..LT_LONG
};

fn run_lt_long<const NEGATED: bool>(cx: &Cx, args: &Args, out: &mut Vector) -> KernelResult<()> {
    #[cfg(target_arch = "x86_64")]
    match cx.tier.isa() {
        Isa::Avx2 => {
            return run_map2::<i64, i64, u8, _, _, true>(
                cx,
                args.get(0)?,
                args.get(1)?,
                out,
                #[inline(always)]
                |a, b| {
                    // SAFETY: `cx.tier.isa() == Isa::Avx2` proves AVX2 support.
                    unsafe { v_less_than_long_avx2(a, b, NEGATED) }
                },
            );
        }
        Isa::Avx512 => {
            return run_map2::<i64, i64, u8, _, _, true>(
                cx,
                args.get(0)?,
                args.get(1)?,
                out,
                #[inline(always)]
                |a, b| v_less_than_long(a, b, NEGATED),
            );
        }
        Isa::Sse2 => {}
        #[cfg(test)]
        Isa::Scalar => {}
    }
    run_map2::<i64, i64, u8, _, _, true>(
        cx,
        args.get(0)?,
        args.get(1)?,
        out,
        #[inline(always)]
        |a, b| {
            halves2(
                a,
                b,
                #[inline(always)]
                |a, b| v_less_than_long(a, b, NEGATED),
            )
        },
    )
}

#[derive(Copy, Clone)]
struct DoubleEq<const NEGATED: bool>;

impl<const NEGATED: bool> BinarySimd<f64, f64> for DoubleEq<NEGATED> {
    type Output = Mask<i64, LANES>;

    #[inline(always)]
    fn apply<S: IsaSimd>(self, simd: S, a: V<f64>, b: V<f64>) -> Mask<i64, LANES> {
        let eq = v_double_equals_simd(simd, a, b);
        if NEGATED {
            !eq
        } else {
            eq
        }
    }
}

#[cfg(target_arch = "x86_64")]
#[derive(Copy, Clone)]
struct DoubleEqAvx2<const NEGATED: bool>;

#[cfg(target_arch = "x86_64")]
impl<const NEGATED: bool> BinarySimd<f64, f64> for DoubleEqAvx2<NEGATED> {
    type Output = Mask<i64, LANES>;

    #[inline(always)]
    fn apply<S: IsaSimd>(self, simd: S, a: V<f64>, b: V<f64>) -> Mask<i64, LANES> {
        // SAFETY: `run_double_eq` invokes this only when `cx.tier.isa() == Isa::Avx2`; every lane
        // of `hide_mask64x8` is all-0 or all-1 so bitwise `&`, `|`, `!` produce a valid mask.
        unsafe {
            let both_nonfinite =
                hide_mask64x8(simd.is_nonfinite_f64(a)) & hide_mask64x8(simd.is_nonfinite_f64(b));
            let eq = both_nonfinite | hide_mask64x8((a - b).abs().simd_le(splat(DOUBLE_TOLERANCE)));
            Mask::from_simd_unchecked(if NEGATED { !eq } else { eq })
        }
    }
}

#[derive(Copy, Clone)]
struct DoubleLt<const NEGATED: bool>;

impl<const NEGATED: bool> BinarySimd<f64, f64> for DoubleLt<NEGATED> {
    type Output = Mask<i64, LANES>;

    #[inline(always)]
    fn apply<S: IsaSimd>(self, simd: S, a: V<f64>, b: V<f64>) -> Mask<i64, LANES> {
        v_less_than_double_simd(simd, a, b, NEGATED)
    }
}

#[cfg(target_arch = "x86_64")]
#[derive(Copy, Clone)]
struct DoubleLtAvx2<const NEGATED: bool>;

#[cfg(target_arch = "x86_64")]
impl<const NEGATED: bool> BinarySimd<f64, f64> for DoubleLtAvx2<NEGATED> {
    type Output = Mask<i64, LANES>;

    #[inline(always)]
    fn apply<S: IsaSimd>(self, simd: S, a: V<f64>, b: V<f64>) -> Mask<i64, LANES> {
        // SAFETY: `run_double_lt` invokes this only when `cx.tier.isa() == Isa::Avx2`; every lane
        // of `hide_mask64x8` is all-0 or all-1 so bitwise `!`, `&`, `|` produce a valid mask.
        unsafe {
            let both_nonfinite =
                hide_mask64x8(simd.is_nonfinite_f64(a)) & hide_mask64x8(simd.is_nonfinite_f64(b));
            let res = if NEGATED {
                both_nonfinite | hide_mask64x8((a - b).simd_ge(splat(-DOUBLE_TOLERANCE)))
            } else {
                !both_nonfinite & hide_mask64x8((b - a).simd_gt(splat(DOUBLE_TOLERANCE)))
            };
            Mask::from_simd_unchecked(res)
        }
    }
}

fn run_double_eq<const NEGATED: bool>(cx: &Cx, args: &Args, out: &mut Vector) -> KernelResult<()> {
    #[cfg(target_arch = "x86_64")]
    if cx.tier.isa() == Isa::Avx2 {
        return run_map2_simd::<f64, f64, _, true>(
            cx,
            args.get(0)?,
            args.get(1)?,
            out,
            DoubleEqAvx2::<NEGATED>,
        );
    }
    run_map2_simd::<f64, f64, _, true>(cx, args.get(0)?, args.get(1)?, out, DoubleEq::<NEGATED>)
}

fn run_double_lt<const NEGATED: bool>(cx: &Cx, args: &Args, out: &mut Vector) -> KernelResult<()> {
    #[cfg(target_arch = "x86_64")]
    if cx.tier.isa() == Isa::Avx2 {
        return run_map2_simd::<f64, f64, _, true>(
            cx,
            args.get(0)?,
            args.get(1)?,
            out,
            DoubleLtAvx2::<NEGATED>,
        );
    }
    run_map2_simd::<f64, f64, _, true>(cx, args.get(0)?, args.get(1)?, out, DoubleLt::<NEGATED>)
}

const EQ_DOUBLE: Kernel = Kernel {
    can_fail: false,
    work: 1,
    role: Role::Any,
    takes_compact: false,
    run: |cx, args, out| run_double_eq::<false>(cx, args, out),
};
const NE_DOUBLE: Kernel = Kernel {
    run: |cx, args, out| run_double_eq::<true>(cx, args, out),
    ..EQ_DOUBLE
};
const LT_DOUBLE: Kernel = Kernel {
    run: |cx, args, out| run_double_lt::<false>(cx, args, out),
    ..EQ_DOUBLE
};
const GE_DOUBLE: Kernel = Kernel {
    run: |cx, args, out| run_double_lt::<true>(cx, args, out),
    ..EQ_DOUBLE
};

kernel1!(bytes NOT: |a| (a != 1) as u8);

/// Whether `op` is the NOT of a BOOLEAN.
pub fn negates(op: &Op) -> bool {
    matches!(op, Op::Kernel(kernel) if kernel.role == Role::Negation)
}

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
        "NOT" => (NOT.of_role(Role::Negation), T::BOOLEAN),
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
        "EQ_INT" => (
            pick(EQ_INT, NE_INT).of_role(Role::DirectEq { width: 4, is_negated: negated }),
            T::INT,
            T::INT,
        ),
        "LT_INT" => (pick(LT_INT, GE_INT), T::INT, T::INT),
        "EQ_LONG" => (
            pick(EQ_LONG, NE_LONG).of_role(Role::DirectEq { width: 8, is_negated: negated }),
            T::LONG,
            T::LONG,
        ),
        "LT_LONG" => (pick(LT_LONG, GE_LONG), T::LONG, T::LONG),
        "EQ_DOUBLE" => (pick(EQ_DOUBLE, NE_DOUBLE), T::DOUBLE, T::DOUBLE),
        "LT_DOUBLE" => (pick(LT_DOUBLE, GE_DOUBLE), T::DOUBLE, T::DOUBLE),
        _ => return None,
    })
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
        rows::by_lanes(|b: V<i64>| {
            (b.simd_ne(splat(0)) & b.simd_ne(splat(LONG_NULL))).to_bitmask()
        }),
        rows,
        None,
    )
}

pub(super) const FAMILY: Family = Family::new(resolve);

fn resolve(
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
                // `RemInt` reads its divisor only there
                guard: rows::keep_present::<{ SqlType::INT.code() }>,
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
    if let Some((mut kernel, left, right)) = binary(raw.name, negated) {
        if raw.args.len() != 2 {
            return Ok(None);
        }
        convert_arg(raw, cx, 0, left, Mode::Implicit, conversions)?;
        convert_arg(raw, cx, 1, right, Mode::Implicit, conversions)?;
        if let "EQ_INT" | "EQ_LONG" | "EQ_DOUBLE" | "LT_INT" | "LT_LONG" | "LT_DOUBLE" = raw.name {
            let is_less = raw.name.starts_with("LT");
            kernel = with_shared(kernel, raw, cx, left, is_less, conversions)?;
        } else {
            kernel = with_narrow(kernel, raw, cx, left, conversions)?;
        }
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
    const DOUBLES: [f64; 20] = [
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
        DOUBLE_TOLERANCE,
        -DOUBLE_TOLERANCE,
        DOUBLE_TOLERANCE.next_up(),
        DOUBLE_TOLERANCE.next_down(),
        1.0 + DOUBLE_TOLERANCE,
        1.0 + 2.0 * DOUBLE_TOLERANCE,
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
            for negated in [false, true] {
                let lanes = v_less_than_double(a, b, negated).to_array();
                for lane in 0..LANES {
                    assert_eq!(
                        lanes[lane],
                        less_than_double(a[lane], b[lane], negated),
                        "{} {}",
                        a[lane],
                        b[lane]
                    );
                }
            }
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
    fn vector_rounding_matches_java() {
        let mut values = DOUBLES.to_vec();
        for value in [0.5, 1.5, 2.5, 4_503_599_627_370_495.5, 9.2e18, 1e19] {
            for bits in f64::to_bits(value) - 1..=f64::to_bits(value) + 1 {
                values.extend([f64::from_bits(bits), -f64::from_bits(bits)]);
            }
        }
        values.retain(|value| value.is_finite());
        for (a, _) in pairs(&values) {
            let lanes = v_java_round(a).to_array();
            for lane in 0..LANES {
                let expected = java_round(a[lane]) as f64;
                assert_eq!(lanes[lane].to_bits(), expected.to_bits(), "{:e}", a[lane]);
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

    #[test]
    fn double_comparisons_and_not_match_scalar_across_tiers() {
        use crate::allocator::TestAllocatorState;
        use crate::kernel::expr::errors::Failures;
        use crate::kernel::expr::program::Program;
        use crate::kernel::expr::services::Services;
        use crate::kernel::expr::tests::Writer;
        use crate::kernel::expr::vector::OwnedVector;
        use crate::kernel::simd::Isa;

        assert!(negates(&Op::Kernel(NOT.of_role(Role::Negation))));
        assert!(!negates(&Op::Kernel(NOT)));
        let (not_kernel, not_ty) = unary("NOT").unwrap();
        assert_eq!(not_ty, SqlType::BOOLEAN);
        assert!(negates(&Op::Kernel(not_kernel)));

        let tas = TestAllocatorState::new();
        let mut w = Writer::default();
        let col_idx = w.column(0, SqlType::BOOLEAN);
        let not_idx = w.call("NOT", SqlType::BOOLEAN, &[col_idx]);
        w.root(not_idx);
        let not_program = Program::parse(&w.bytes(), tas.allocator()).unwrap();
        let not_arg_instr = not_program.instr(0).unwrap();

        let all_pairs: Vec<(f64, f64)> = DOUBLES
            .iter()
            .flat_map(|&a| DOUBLES.iter().map(move |&b| (a, b)))
            .collect();
        let rows = all_pairs.len();
        let mut a_vec = OwnedVector::new(8, tas.allocator());
        let mut b_vec = OwnedVector::new(8, tas.allocator());
        for (i, &(x, y)) in all_pairs.iter().enumerate() {
            a_vec.dense::<f64>(rows).unwrap()[i] = x;
            b_vec.dense::<f64>(rows).unwrap()[i] = y;
        }
        let sparse: Vec<u32> = (0..rows as u32).filter(|r| r % 5 != 2).collect();

        for tier in Isa::ALL.iter().filter_map(|&isa| Tier::new(isa).ok()) {
            for sel in [Sel::All(rows), Sel::Rows(&sparse)] {
                let mut failures = Failures::new(tas.allocator());
                let cx = Cx {
                    tier,
                    rows,
                    sel,
                    failures: &mut failures,
                    ty: SqlType::BOOLEAN,
                    imms: &[],
                    services: Services::NONE,
                    texts: None,
                };
                let mut out = OwnedVector::new(1, tas.allocator());
                run_map2_simd::<f64, f64, _, true>(
                    &cx,
                    &a_vec,
                    &b_vec,
                    out.with_room(rows.max(1)).unwrap(),
                    DoubleEq::<false>,
                )
                .unwrap();
                let res = out.values::<u8>().unwrap();
                for idx in 0..sel.len() {
                    let r = sel.row(idx);
                    assert_eq!(
                        res[r],
                        double_equals(all_pairs[r].0, all_pairs[r].1) as u8,
                        "{}: eq r={r}",
                        tier.isa().name()
                    );
                }
                run_map2_simd::<f64, f64, _, true>(
                    &cx,
                    &a_vec,
                    &b_vec,
                    out.with_room(rows.max(1)).unwrap(),
                    DoubleEq::<true>,
                )
                .unwrap();
                let res = out.values::<u8>().unwrap();
                for idx in 0..sel.len() {
                    let r = sel.row(idx);
                    assert_eq!(
                        res[r],
                        !double_equals(all_pairs[r].0, all_pairs[r].1) as u8,
                        "{}: ne r={r}",
                        tier.isa().name()
                    );
                }
                run_map2_simd::<f64, f64, _, true>(
                    &cx,
                    &a_vec,
                    &b_vec,
                    out.with_room(rows.max(1)).unwrap(),
                    DoubleLt::<false>,
                )
                .unwrap();
                let res = out.values::<u8>().unwrap();
                for idx in 0..sel.len() {
                    let r = sel.row(idx);
                    assert_eq!(
                        res[r],
                        less_than_double(all_pairs[r].0, all_pairs[r].1, false) as u8,
                        "{}: lt r={r}",
                        tier.isa().name()
                    );
                }
                run_map2_simd::<f64, f64, _, true>(
                    &cx,
                    &a_vec,
                    &b_vec,
                    out.with_room(rows.max(1)).unwrap(),
                    DoubleLt::<true>,
                )
                .unwrap();
                let res = out.values::<u8>().unwrap();
                for idx in 0..sel.len() {
                    let r = sel.row(idx);
                    assert_eq!(
                        res[r],
                        less_than_double(all_pairs[r].0, all_pairs[r].1, true) as u8,
                        "{}: ge r={r}",
                        tier.isa().name()
                    );
                }
            }

            // Scalar-left, scalar-right, and scalar-scalar cases for DoubleEq and DoubleLt
            let scalar_pool = [
                f64::NAN,
                f64::INFINITY,
                f64::NEG_INFINITY,
                -0.0,
                0.0,
                1.0,
                1.0 + DOUBLE_TOLERANCE,
            ];
            let dense_len = DOUBLES.len();
            let mut dense_vec = OwnedVector::new(8, tas.allocator());
            dense_vec
                .dense::<f64>(dense_len)
                .unwrap()
                .copy_from_slice(&DOUBLES);
            for &sv in &scalar_pool {
                let mut s_vec = OwnedVector::new(8, tas.allocator());
                s_vec.set_scalar(sv).unwrap();
                let mut failures = Failures::new(tas.allocator());
                let cx = Cx {
                    tier,
                    rows: dense_len,
                    sel: Sel::All(dense_len),
                    failures: &mut failures,
                    ty: SqlType::BOOLEAN,
                    imms: &[],
                    services: Services::NONE,
                    texts: None,
                };
                let mut out = OwnedVector::new(1, tas.allocator());
                // Scalar-left, dense-right
                run_map2_simd::<f64, f64, _, true>(
                    &cx,
                    &s_vec,
                    &dense_vec,
                    out.with_room(dense_len).unwrap(),
                    DoubleEq::<false>,
                )
                .unwrap();
                for (i, &dv) in DOUBLES.iter().enumerate() {
                    assert_eq!(out.values::<u8>().unwrap()[i], double_equals(sv, dv) as u8);
                }
                run_map2_simd::<f64, f64, _, true>(
                    &cx,
                    &s_vec,
                    &dense_vec,
                    out.with_room(dense_len).unwrap(),
                    DoubleLt::<false>,
                )
                .unwrap();
                for (i, &dv) in DOUBLES.iter().enumerate() {
                    assert_eq!(
                        out.values::<u8>().unwrap()[i],
                        less_than_double(sv, dv, false) as u8
                    );
                }
                // Dense-left, scalar-right
                run_map2_simd::<f64, f64, _, true>(
                    &cx,
                    &dense_vec,
                    &s_vec,
                    out.with_room(dense_len).unwrap(),
                    DoubleEq::<true>,
                )
                .unwrap();
                for (i, &dv) in DOUBLES.iter().enumerate() {
                    assert_eq!(out.values::<u8>().unwrap()[i], !double_equals(dv, sv) as u8);
                }
                run_map2_simd::<f64, f64, _, true>(
                    &cx,
                    &dense_vec,
                    &s_vec,
                    out.with_room(dense_len).unwrap(),
                    DoubleLt::<true>,
                )
                .unwrap();
                for (i, &dv) in DOUBLES.iter().enumerate() {
                    assert_eq!(
                        out.values::<u8>().unwrap()[i],
                        less_than_double(dv, sv, true) as u8
                    );
                }
                // Scalar-scalar
                for &sv2 in &scalar_pool {
                    let mut s2_vec = OwnedVector::new(8, tas.allocator());
                    s2_vec.set_scalar(sv2).unwrap();
                    run_map2_simd::<f64, f64, _, true>(
                        &cx,
                        &s_vec,
                        &s2_vec,
                        out.with_room(dense_len).unwrap(),
                        DoubleEq::<false>,
                    )
                    .unwrap();
                    assert!(out.is_scalar());
                    assert_eq!(out.first::<u8>().unwrap(), double_equals(sv, sv2) as u8);
                    run_map2_simd::<f64, f64, _, true>(
                        &cx,
                        &s_vec,
                        &s2_vec,
                        out.with_room(dense_len).unwrap(),
                        DoubleLt::<false>,
                    )
                    .unwrap();
                    assert!(out.is_scalar());
                    assert_eq!(
                        out.first::<u8>().unwrap(),
                        less_than_double(sv, sv2, false) as u8
                    );
                }
            }

            // Actual `NOT` Kernel across sizes 0..=131 and scalar inputs
            let pat = [0u8, 1, 2, 127, 128, 255];
            for len in [0, 1, 7, 8, 15, 16, 31, 32, 33, 63, 64, 65, 127, 128, 131] {
                let mut src = OwnedVector::new(1, tas.allocator());
                for (i, slot) in src.dense::<u8>(len).unwrap().iter_mut().enumerate() {
                    *slot = pat[i % pat.len()];
                }
                let mut failures = Failures::new(tas.allocator());
                let mut cx = Cx {
                    tier,
                    rows: len,
                    sel: Sel::All(len),
                    failures: &mut failures,
                    ty: SqlType::BOOLEAN,
                    imms: &[],
                    services: Services::NONE,
                    texts: None,
                };
                let mut out = OwnedVector::new(1, tas.allocator());
                let args = Args::one(&src, not_arg_instr);
                (not_kernel.run)(&mut cx, &args, out.with_room(len.max(1)).unwrap()).unwrap();
                let res = out.values::<u8>().unwrap();
                assert_eq!(res.len(), len);
                for (i, &v) in res.iter().enumerate() {
                    assert_eq!(
                        v,
                        (pat[i % pat.len()] != 1) as u8,
                        "{}: NOT len={len} i={i}",
                        tier.isa().name()
                    );
                }
            }
            for &val in &pat {
                let mut src = OwnedVector::new(1, tas.allocator());
                src.set_scalar(val).unwrap();
                let mut failures = Failures::new(tas.allocator());
                let mut cx = Cx {
                    tier,
                    rows: 73,
                    sel: Sel::All(73),
                    failures: &mut failures,
                    ty: SqlType::BOOLEAN,
                    imms: &[],
                    services: Services::NONE,
                    texts: None,
                };
                let mut out = OwnedVector::new(1, tas.allocator());
                let args = Args::one(&src, not_arg_instr);
                (not_kernel.run)(&mut cx, &args, out.with_room(73).unwrap()).unwrap();
                assert!(out.is_scalar());
                assert_eq!(out.first::<u8>().unwrap(), (val != 1) as u8);
            }
        }
    }

    #[test]
    fn wave4a_narrow_unary_kernels_all_tiers() {
        use crate::allocator::TestAllocatorState;
        use crate::kernel::expr::output::Values;
        use crate::kernel::expr::state::Options;
        use crate::kernel::expr::tests::{fixed, state_on, tiers, values, Writer};

        let tas = TestAllocatorState::new();
        let byte_pool: [i8; 8] = [i8::MIN, i8::MIN + 1, -42, -1, 0, 1, 42, i8::MAX];
        let short_pool: [i16; 8] = [i16::MIN, i16::MIN + 1, -1234, -1, 0, 1, 1234, i16::MAX];

        for tier in tiers() {
            let name = tier.isa().name();
            for &len in &[0usize, 1, 7, 15, 16, 31, 32, 33, 63, 64, 65, 131] {
                let bytes: Vec<i8> = (0..len).map(|i| byte_pool[i % byte_pool.len()]).collect();
                let shorts: Vec<i16> = (0..len).map(|i| short_pool[i % short_pool.len()]).collect();

                for (op, expected_fn) in [
                    ("NEG_BYTE", (|v: i8| v.wrapping_neg()) as fn(i8) -> i8),
                    ("SIGN_BYTE", |v: i8| (v > 0) as i8 - (v < 0) as i8),
                ] {
                    let mut w = Writer::default();
                    let c0 = w.column(0, SqlType::BYTE);
                    let r = w.call(op, SqlType::BYTE, &[c0]);
                    w.root(r);
                    let mut st = state_on(&w, tier, &tas);
                    st.open().unwrap();
                    let cols = [fixed(SqlType::BYTE, &bytes)];
                    let mut out = Values::new(&tas.allocator());
                    // SAFETY: `cols` points into `bytes`.
                    let done =
                        unsafe { st.evaluate_into(&mut out, &cols, len, Options::default()) }
                            .unwrap();
                    assert_eq!(done, len);
                    let got = values::<i8>(&out.outputs()[0], len);
                    let exp: Vec<i8> = bytes.iter().copied().map(expected_fn).collect();
                    assert_eq!(got, exp, "{name} {op} len={len}");
                }

                for (op, expected_fn) in [
                    ("NEG_SHORT", (|v: i16| v.wrapping_neg()) as fn(i16) -> i16),
                    ("ABS_SHORT", |v: i16| v.wrapping_abs()),
                    ("SIGN_SHORT", |v: i16| (v > 0) as i16 - (v < 0) as i16),
                ] {
                    let mut w = Writer::default();
                    let c0 = w.column(0, SqlType::SHORT);
                    let r = w.call(op, SqlType::SHORT, &[c0]);
                    w.root(r);
                    let mut st = state_on(&w, tier, &tas);
                    st.open().unwrap();
                    let cols = [fixed(SqlType::SHORT, &shorts)];
                    let mut out = Values::new(&tas.allocator());
                    // SAFETY: `cols` points into `shorts`.
                    let done =
                        unsafe { st.evaluate_into(&mut out, &cols, len, Options::default()) }
                            .unwrap();
                    assert_eq!(done, len);
                    let got = values::<i16>(&out.outputs()[0], len);
                    let exp: Vec<i16> = shorts.iter().copied().map(expected_fn).collect();
                    assert_eq!(got, exp, "{name} {op} len={len}");
                }
            }
        }
        assert_eq!(tas.rss_mem_used(), 0);
    }

    #[test]
    fn div_and_rem_long_scalar_zero_or_null_fast_paths_to_scalar_null() {
        use crate::allocator::TestAllocatorState;
        use crate::kernel::expr::output::Values;
        use crate::kernel::expr::state::Options;
        use crate::kernel::expr::tests::{fixed, state_on, tiers, values, Writer};

        let tas = TestAllocatorState::new();
        let data: Vec<i64> = vec![LONG_NULL, -100, -1, 0, 1, 100, i64::MAX];
        for tier in tiers() {
            let name = tier.isa().name();
            for op in ["DIV_LONG", "REM_LONG"] {
                for divisor in [0i64, LONG_NULL] {
                    let mut w = Writer::default();
                    let c0 = w.column(0, SqlType::LONG);
                    let d = w.constant(SqlType::LONG, &divisor.to_le_bytes());
                    let r = w.call(op, SqlType::LONG, &[c0, d]);
                    w.root(r);
                    let mut st = state_on(&w, tier, &tas);
                    st.open().unwrap();
                    let cols = [fixed(SqlType::LONG, &data)];
                    let mut out = Values::new(&tas.allocator());
                    // SAFETY: `cols` points into `data`.
                    let done = unsafe {
                        st.evaluate_into(&mut out, &cols, data.len(), Options::default())
                    }
                    .unwrap();
                    assert_eq!(done, data.len());
                    let out_vec = &out.outputs()[0];
                    assert_eq!(out_vec.rows, 1, "{name} {op} divisor={divisor}");
                    assert_eq!(
                        values::<i64>(out_vec, data.len()),
                        vec![LONG_NULL; data.len()],
                        "{name} {op} divisor={divisor}"
                    );
                }
            }
        }
        assert_eq!(tas.rss_mem_used(), 0);
    }
}
