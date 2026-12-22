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

//! ROUND, ROUND_DOWN, ROUND_HALF_EVEN and ROUND_UP of a DOUBLE to a number
//! of decimal places: ports of the `Numbers` rounding of the generated
//! `ColumnKernels`, bit for bit.
//!
//! A value that is not finite rounds to itself; a scale outside the range
//! of the rounding rounds every value to NULL. A constant scale binds as
//! `BatchArithmetic.rounding` binds it: a NULL scale, or one outside the
//! range, makes the call the constant NULL, and ROUND to a constant 0 places
//! rounds as `Math.round`.

use crate::allocator::AcVec;
use crate::kernel::error::KernelResult;
use crate::kernel::expr::ops::arith::{is_finite, ROUND_DOUBLE_ZERO_SCALE};
use crate::kernel::expr::ops::convert_arg;
use crate::kernel::expr::ops::kernels::{kernel2, per_lane2, V};
use crate::kernel::expr::program::{Context, RawInstr};
use crate::kernel::expr::registry::{Conversion, Kernel, Mode, Op};
use crate::kernel::expr::rows;
use crate::kernel::expr::types::{nulls, tag, SqlType};
use crate::kernel::expr::vector::{Sel, Vector};
use crate::kernel::simd::Tier;
use std::simd::num::SimdFloat;

/// `Numbers.pow10max`.
const POW10_MAX: i32 = 18;
/// `Numbers.TOLERANCE`.
const TOLERANCE: f64 = 1e-15;
const SIGN_BIT: u64 = 1 << 63;
/// `Numbers.pow10`, as far as a scale reaches.
const POW10: [i64; 19] = {
    let mut table = [1i64; 19];
    let mut i = 1;
    while i < 19 {
        table[i] = table[i - 1] * 10;
        i += 1;
    }
    table
};
/// `Numbers.pow10dNeg`, as far as a scale reaches: the literals, whose
/// doubles are the closest to the powers.
const POW10_NEG: [f64; 18] = [
    1.0, 1e-1, 1e-2, 1e-3, 1e-4, 1e-5, 1e-6, 1e-7, 1e-8, 1e-9, 1e-10, 1e-11, 1e-12, 1e-13, 1e-14,
    1e-15, 1e-16, 1e-17,
];

#[inline(always)]
fn pow10(scale: i32) -> f64 {
    POW10[scale as usize] as f64
}

#[inline(always)]
fn pow10_neg(scale: i32) -> f64 {
    POW10_NEG[scale as usize]
}

/// Applies `f` to the magnitude of `value` and gives the result the sign
/// of `value`.
#[inline(always)]
fn signed(value: f64, f: impl Fn(f64) -> f64) -> f64 {
    let bits = value.to_bits();
    let sign = bits & SIGN_BIT;
    f64::from_bits(f(f64::from_bits(bits & !SIGN_BIT)).to_bits() | sign)
}

#[inline(always)]
fn round_down00_neg(value: f64, scale: i32) -> f64 {
    (((value + TOLERANCE) * pow10_neg(scale)) as i64 as f64) * pow10(scale)
}

#[inline(always)]
fn round_down00_pos(value: f64, scale: i32) -> f64 {
    (((value + TOLERANCE) * pow10(scale)) as i64 as f64) * pow10_neg(scale)
}

#[inline(always)]
fn round_up00_neg(value: f64, scale: i32) -> f64 {
    ((value * pow10_neg(scale) + 1.0 - TOLERANCE) as i64 as f64) * pow10(scale)
}

#[inline(always)]
fn round_up00_pos(value: f64, scale: i32) -> f64 {
    ((value * pow10(scale) + 1.0 - TOLERANCE) as i64 as f64) * pow10_neg(scale)
}

fn round_half_up0_neg(value: f64, scale: i32) -> f64 {
    let val = (value * pow10_neg(scale) * pow10(2) + TOLERANCE) as i64;
    if val % 100 < 50 {
        signed(value, |a| round_down00_neg(a, scale))
    } else {
        signed(value, |a| round_up00_neg(a, scale))
    }
}

fn round_half_up0_pos(value: f64, scale: i32) -> f64 {
    let val = ((value + TOLERANCE) * pow10(scale + 2)) as i64;
    if val % 100 < 50 {
        round_down00_pos(value, scale)
    } else {
        round_up00_pos(value, scale)
    }
}

fn round_half_even0_neg(value: f64, scale: i32) -> f64 {
    let val = (value * pow10_neg(scale) * pow10(2) + TOLERANCE) as i64;
    let remainder = val % 100;
    if remainder < 50 || remainder == 50 && ((value * pow10_neg(scale)) as i64) & 1 == 0 {
        round_down00_neg(value, scale)
    } else {
        round_up00_neg(value, scale)
    }
}

fn round_half_even0_pos(value: f64, scale: i32) -> f64 {
    let val = (value * pow10(scale) * pow10(2) + TOLERANCE) as i64;
    let remainder = val % 100;
    if remainder < 50 || remainder == 50 && ((value * pow10(scale)) as i64) & 1 == 0 {
        round_down00_pos(value, scale)
    } else {
        round_up00_pos(value, scale)
    }
}

/// `RoundDouble`: half up, for a scale in (-18, 16).
fn round_half_up(a: f64, b: i32) -> f64 {
    if !is_finite(a) {
        a
    } else if b <= -POW10_MAX || b >= POW10_MAX - 2 {
        f64::NAN
    } else if b > 0 {
        signed(a, |x| round_half_up0_pos(x, b))
    } else {
        signed(a, |x| round_half_up0_neg(x, -b))
    }
}

/// `RoundHalfEvenDouble`: half to even, for a scale in (-18, 16).
fn round_half_even(a: f64, b: i32) -> f64 {
    if !is_finite(a) {
        a
    } else if b <= -POW10_MAX || b >= POW10_MAX - 2 {
        f64::NAN
    } else if b > 0 {
        if a > 0.0 {
            round_half_even0_pos(a, b)
        } else {
            -round_half_even0_pos(-a, b)
        }
    } else if a > 0.0 {
        round_half_even0_neg(a, -b)
    } else {
        -round_half_even0_neg(-a, -b)
    }
}

/// `RoundDownDouble`: toward zero, for a scale in (-18, 18).
fn round_down(a: f64, b: i32) -> f64 {
    if !is_finite(a) {
        a
    } else if b <= -POW10_MAX || b >= POW10_MAX {
        f64::NAN
    } else if b >= 0 {
        signed(a, |x| round_down00_pos(x, b))
    } else {
        signed(a, |x| round_down00_neg(x, -b))
    }
}

/// `RoundUpDouble`: away from zero, for a scale in (-18, 18).
fn round_up(a: f64, b: i32) -> f64 {
    if !is_finite(a) {
        a
    } else if b <= -POW10_MAX || b >= POW10_MAX {
        f64::NAN
    } else if b >= 0 {
        signed(a, |x| round_up00_pos(x, b))
    } else {
        signed(a, |x| round_up00_neg(x, -b))
    }
}

// the roundings branch on the scale and convert to and from LONG, lane by lane
kernel2!(ROUND_DOUBLE: f64, i32 => f64, |a, b| per_lane2(a, b, round_half_up));
kernel2!(ROUND_HALF_EVEN_DOUBLE: f64, i32 => f64, |a, b| per_lane2(a, b, round_half_even));
kernel2!(ROUND_DOWN_DOUBLE: f64, i32 => f64, |a, b| per_lane2(a, b, round_down));
kernel2!(ROUND_UP_DOUBLE: f64, i32 => f64, |a, b| per_lane2(a, b, round_up));

/// The rows of the selection whose value, a DOUBLE, is finite: the
/// roundings read their scale only there.
fn finite_value(
    tier: Tier,
    first: &Vector,
    sel: Sel<'_>,
    rows: &mut AcVec<u32>,
) -> KernelResult<()> {
    rows::split::<f64, _>(
        tier,
        first,
        sel,
        |a: V<f64>| a.is_finite().to_bitmask(),
        rows,
        None,
    )
}

/// The value Java's `ConstantExpression.getLongValue` holds for a constant
/// of a fixed-width integral type, or None for another argument.
fn constant_long(cx: &Context, raw: &RawInstr, index: usize) -> KernelResult<Option<i64>> {
    let arg = cx.arg(raw, index)?;
    let Op::Constant { offset } = arg.op else {
        return Ok(None);
    };
    let at = offset as usize;
    let read = |width: usize| cx.pool.get(at..at + width);
    Ok(match arg.ty.tag() {
        tag::BYTE => read(1).map(|b| b[0] as i8 as i64),
        tag::SHORT => read(2).map(|b| i16::from_le_bytes([b[0], b[1]]) as i64),
        tag::CHAR => read(2).map(|b| u16::from_le_bytes([b[0], b[1]]) as i64),
        tag::INT => read(4).map(|b| i32::from_le_bytes([b[0], b[1], b[2], b[3]]) as i64),
        tag::LONG => read(8).map(|b| {
            let mut bytes = [0u8; 8];
            bytes.copy_from_slice(b);
            i64::from_le_bytes(bytes)
        }),
        _ => None,
    })
}

pub fn resolve(
    raw: &RawInstr,
    cx: &Context,
    conversions: &mut AcVec<Option<Conversion>>,
) -> KernelResult<Option<Op>> {
    let (kernel, max_scale_exclusive): (Kernel, i64) = match raw.name {
        "ROUND_DOUBLE" => (ROUND_DOUBLE, (POW10_MAX - 2) as i64),
        "ROUND_HALF_EVEN_DOUBLE" => (ROUND_HALF_EVEN_DOUBLE, (POW10_MAX - 2) as i64),
        "ROUND_DOWN_DOUBLE" => (ROUND_DOWN_DOUBLE, POW10_MAX as i64),
        "ROUND_UP_DOUBLE" => (ROUND_UP_DOUBLE, POW10_MAX as i64),
        _ => return Ok(None),
    };
    if raw.args.len() != 2 {
        return Ok(None);
    }
    let mut null = [0u8; 32];
    null[..8].copy_from_slice(&nulls::DOUBLE_BITS.to_le_bytes());
    if cx.arg_type(raw, 1)?.tag() == tag::NULL && matches!(cx.arg(raw, 1)?.op, Op::Constant { .. })
    {
        return Ok(Some(Op::Fixed { value: null }));
    }
    let mut is_zero_scale = false;
    if let Some(places) = constant_long(cx, raw, 1)? {
        if places <= -(POW10_MAX as i64) || places >= max_scale_exclusive {
            return Ok(Some(Op::Fixed { value: null }));
        }
        is_zero_scale = raw.name == "ROUND_DOUBLE" && places == 0;
    }
    convert_arg(raw, cx, 0, SqlType::DOUBLE, Mode::Implicit, conversions)?;
    convert_arg(raw, cx, 1, SqlType::INT, Mode::Implicit, conversions)?;
    Ok(Some(if is_zero_scale {
        Op::Kernel(ROUND_DOUBLE_ZERO_SCALE)
    } else {
        // as Java's kernel, read the scale only where the value is finite
        Op::Guarded { kernel, first: 0, guard: finite_value }
    }))
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn rounds_as_numbers_does() {
        // the values jshell prints for the `Numbers` methods the kernels port
        assert_eq!(round_half_up(1.25, 1), 1.3);
        assert_eq!(round_half_up(-1.25, 1), -1.3);
        assert_eq!(round_half_up(1250.0, -2), 1300.0);
        assert_eq!(round_half_even(1.25, 1), 1.2000000000000002);
        assert_eq!(round_half_even(1.35, 1), 1.4000000000000001);
        assert_eq!(round_half_even(1250.0, -2), 1200.0);
        assert_eq!(round_down(1.29, 1), 1.2000000000000002);
        assert_eq!(round_down(-1.29, 1), -1.2000000000000002);
        assert_eq!(round_up(1.21, 1), 1.3);
        assert_eq!(round_up(-1.21, 1), -1.3);
        assert_eq!(round_up(1.0, 17), 1.0);
        assert_eq!(round_half_even(0.0, 1).to_bits(), (-0.0f64).to_bits());
        // the ranges of the kernels
        assert!(round_half_up(1.0, 16).is_nan());
        assert!(round_up(1.0, 18).is_nan());
        assert_eq!(round_half_up(f64::INFINITY, 1), f64::INFINITY);
    }
}
