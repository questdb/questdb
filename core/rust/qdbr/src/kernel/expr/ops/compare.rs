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

//! The comparisons of fixed-width values.
//!
//! Each operand converts to the type of the comparison as a comparison
//! reads it ([`Mode::Compare`]), and a negated overload
//! selects the complement of its comparison. Comparisons of text with a
//! timestamp, and of the floors and ceilings of temporal text, belong to the
//! text families.

use crate::allocator::AcVec;
use crate::kernel::error::KernelResult;
use crate::kernel::expr::ops::arith::{EQ_LONG, GE_LONG, LT_LONG, NE_LONG};
use crate::kernel::expr::ops::kernels::{boolean, is_true, kernel2, splat, LANES, V};
use crate::kernel::expr::ops::ranges::with_shared;
use crate::kernel::expr::ops::time::intervals::equality_side;
use crate::kernel::expr::ops::{convert_arg, Family};
use crate::kernel::expr::program::{flags, Context, RawInstr};
use crate::kernel::expr::registry::{Conversion, Kernel, Mode, Op, Role};
use crate::kernel::expr::types::{nulls, tag, SqlType};
use std::simd::cmp::{SimdOrd, SimdPartialEq, SimdPartialOrd};
use std::simd::num::{SimdFloat, SimdInt, SimdUint};
use std::simd::{Mask, Select, Simd};

const LONG_NULL: i64 = nulls::LONG;
const IPV4_NULL: i32 = nulls::IPV4;
/// `RecordSinkFactory.MAX_MICRO_FOR_NANO` and `MIN_MICRO_FOR_NANO`.
const MAX_MICRO_FOR_NANO: i64 = i64::MAX / 1000;
const MIN_MICRO_FOR_NANO: i64 = i64::MIN / 1000;

/// `Numbers.lessThanIPv4(int, int, negated)`: compares addresses unsigned;
/// NULL equals NULL and is neither less nor greater than an address.
#[cfg(test)]
pub fn less_than_ipv4(a: i32, b: i32, negated: bool) -> bool {
    let a1 = a as u32;
    let b1 = b as u32;
    let eq = a1 == b1;
    (eq || (a != IPV4_NULL && b != IPV4_NULL))
        && if negated {
            eq || a1 > b1
        } else {
            !eq && a1 < b1
        }
}

/// `RecordSinkFactory.microsEqualsNanos`.
#[cfg(test)]
fn micros_equals_nanos(micros: i64, nanos: i64) -> bool {
    if micros == LONG_NULL {
        return nanos == LONG_NULL;
    }
    if !(MIN_MICRO_FOR_NANO..=MAX_MICRO_FOR_NANO).contains(&micros) {
        return false;
    }
    micros.wrapping_mul(1000) == nanos
}

/// The digit a CHAR compares as with a LONG, clamped to 0..9.
#[cfg(test)]
fn clamped_digit(c: u16) -> i64 {
    (c as i64 - b'0' as i64).clamp(0, 9)
}

/// [`less_than_ipv4`] of each pair of lanes.
#[inline(always)]
fn v_less_than_ipv4<const N: usize>(
    a: Simd<i32, N>,
    b: Simd<i32, N>,
    negated: bool,
) -> Mask<i32, N> {
    let (a1, b1) = (a.cast::<u32>(), b.cast::<u32>());
    // NULL is the smallest value, which none is less than
    if negated {
        a.simd_eq(b) | (b.simd_ne(splat(IPV4_NULL)) & a1.simd_gt(b1))
    } else {
        a.simd_ne(splat(IPV4_NULL)) & a1.simd_lt(b1)
    }
}

/// [`micros_equals_nanos`] of each pair of lanes.
#[inline(always)]
fn v_micros_equals_nanos(micros: V<i64>, nanos: V<i64>) -> Mask<i64, LANES> {
    let is_null = micros.simd_eq(splat(LONG_NULL));
    let fits =
        micros.simd_ge(splat(MIN_MICRO_FOR_NANO)) & micros.simd_le(splat(MAX_MICRO_FOR_NANO));
    // vector multiplication wraps
    let equal = (micros * splat(1000)).simd_eq(nanos);
    is_null.select(nanos.simd_eq(splat(LONG_NULL)), fits & equal)
}

/// [`clamped_digit`] of each lane.
#[inline(always)]
fn v_clamped_digit(c: V<u16>) -> V<i64> {
    c.cast::<i64>()
        .saturating_sub(splat(b'0' as i64))
        .simd_clamp(splat(0), splat(9))
}

/// The lanes of a CHAR that read as the BOOLEAN true.
#[inline(always)]
fn is_true_char(c: V<u16>) -> Mask<i16, LANES> {
    (c | splat(32)).simd_eq(splat(b't' as u16))
}

// Java reads a BOOLEAN as `byte == 1`
kernel2!(bytes EQ_BOOL: |a, b| ((a == 1) == (b == 1)) as u8);
kernel2!(bytes NE_BOOL: |a, b| ((a == 1) != (b == 1)) as u8);
kernel2!(bytes EQ_BYTE: |a, b| (a == b) as u8);
kernel2!(bytes NE_BYTE: |a, b| (a != b) as u8);
kernel2!(EQ_SHORT: i16, i16 => u8, |a, b| a.simd_eq(b));
kernel2!(NE_SHORT: i16, i16 => u8, |a, b| a.simd_ne(b));
kernel2!(EQ_CHAR: u16, u16 => u8, |a, b| a.simd_eq(b));
kernel2!(NE_CHAR: u16, u16 => u8, |a, b| a.simd_ne(b));
kernel2!(LT_CHAR: u16, u16 => u8, |a, b| boolean(
    // NULL, 0, is less than any other CHAR
    a.simd_ne(splat(0)) & a.simd_lt(b)
));
kernel2!(GE_CHAR: u16, u16 => u8, |a, b| boolean(
    b.simd_ne(splat(0)) & a.simd_ge(b)
));
kernel2!(narrow EQ_IPV4: i32, i32 => u8, |a, b| a.simd_eq(b));
kernel2!(narrow NE_IPV4: i32, i32 => u8, |a, b| a.simd_ne(b));
kernel2!(narrow LT_IPV4: i32, i32 => u8, |a, b| v_less_than_ipv4(a, b, false));
kernel2!(narrow GE_IPV4: i32, i32 => u8, |a, b| v_less_than_ipv4(a, b, true));
kernel2!(EQ_LONG_CHAR: i64, u16 => u8, |a, c| a.simd_eq(v_clamped_digit(c)));
kernel2!(NE_LONG_CHAR: i64, u16 => u8, |a, c| a.simd_ne(v_clamped_digit(c)));
kernel2!(EQ_BOOLEAN_CHAR: u8, u16 => u8, |a, c| boolean(
    is_true(a).cast::<i16>().simd_eq(is_true_char(c))
));
kernel2!(NE_BOOLEAN_CHAR: u8, u16 => u8, |a, c| boolean(
    is_true(a).cast::<i16>().simd_ne(is_true_char(c))
));
// a DOUBLE key compares by bits: NaN equals NaN of its bits, -0.0 differs from 0.0
kernel2!(narrow EQ_FLOAT_BITS: u32, u32 => u8, |a, b| a.simd_eq(b));
kernel2!(narrow NE_FLOAT_BITS: u32, u32 => u8, |a, b| a.simd_ne(b));
kernel2!(EQ_DOUBLE_BITS: u64, u64 => u8, |a, b| a.simd_eq(b));
kernel2!(NE_DOUBLE_BITS: u64, u64 => u8, |a, b| a.simd_ne(b));
// canonical float/double key equality (matching KeyReader): -0.0 equals +0.0, all NaNs equal,
// and distinct non-zero finite values compare without epsilon tolerance
kernel2!(narrow EQ_FLOAT_CANONICAL: f32, f32 => u8, |a, b| a.simd_eq(b) | (a.is_nan() & b.is_nan()));
kernel2!(narrow NE_FLOAT_CANONICAL: f32, f32 => u8, |a, b| !(a.simd_eq(b) | (a.is_nan() & b.is_nan())));
kernel2!(EQ_DOUBLE_CANONICAL: f64, f64 => u8, |a, b| a.simd_eq(b) | (a.is_nan() & b.is_nan()));
kernel2!(NE_DOUBLE_CANONICAL: f64, f64 => u8, |a, b| !(a.simd_eq(b) | (a.is_nan() & b.is_nan())));
kernel2!(EQ_MICROS_NANOS: i64, i64 => u8, |a, b| boolean(v_micros_equals_nanos(a, b)));
kernel2!(NE_MICROS_NANOS: i64, i64 => u8, |a, b| boolean(!v_micros_equals_nanos(a, b)));
kernel2!(EQ_NANOS_MICROS: i64, i64 => u8, |a, b| boolean(v_micros_equals_nanos(b, a)));
kernel2!(NE_NANOS_MICROS: i64, i64 => u8, |a, b| boolean(!v_micros_equals_nanos(b, a)));

/// The bytes of the BOOLEAN `value`.
fn fixed_boolean(value: bool) -> [u8; 32] {
    let mut bytes = [0u8; 32];
    bytes[0] = value as u8;
    bytes
}

pub(super) const FAMILY: Family = Family::new(resolve);

fn resolve(
    raw: &RawInstr,
    cx: &Context,
    conversions: &mut AcVec<Option<Conversion>>,
) -> KernelResult<Option<Op>> {
    if raw.args.len() != 2 || raw.ty != SqlType::BOOLEAN {
        return Ok(None);
    }
    let negated = raw.flags & flags::NEGATED != 0;
    let pick = |plain: Kernel, complement: Kernel| if negated { complement } else { plain };
    let left = cx.arg_type(raw, 0)?;
    let right = cx.arg_type(raw, 1)?;
    let mut both = |ty: SqlType, mode: Mode| -> KernelResult<()> {
        convert_arg(raw, cx, 0, ty, mode, conversions)?;
        convert_arg(raw, cx, 1, ty, mode, conversions)
    };
    let kernel = match raw.name {
        "EQ_BOOLEAN" | "EQ_BYTE" | "EQ_SHORT" => {
            // a comparison with NULL is false, and its complement true
            if left.tag() == tag::NULL || right.tag() == tag::NULL {
                return Ok(Some(cx.fixed(fixed_boolean(negated))?));
            }
            let (ty, kernel) = match raw.name {
                "EQ_BOOLEAN" => (SqlType::BOOLEAN, pick(EQ_BOOL, NE_BOOL)),
                "EQ_SHORT" => (
                    SqlType::SHORT,
                    pick(EQ_SHORT, NE_SHORT)
                        .of_role(Role::DirectEq { width: 2, is_negated: negated }),
                ),
                _ => (
                    SqlType::BYTE,
                    pick(EQ_BYTE, NE_BYTE)
                        .of_role(Role::DirectEq { width: 1, is_negated: negated }),
                ),
            };
            both(ty, Mode::Compare)?;
            kernel
        }
        "EQ_CHAR" => {
            both(SqlType::CHAR, Mode::Compare)?;
            pick(EQ_CHAR, NE_CHAR).of_role(Role::DirectEq { width: 2, is_negated: negated })
        }
        "LT_CHAR" => {
            both(SqlType::CHAR, Mode::Compare)?;
            pick(LT_CHAR, GE_CHAR)
        }
        "EQ_IPV4" | "LT_IPV4" => {
            both(SqlType::IPV4, Mode::Compare)?;
            if raw.name == "EQ_IPV4" {
                pick(EQ_IPV4, NE_IPV4).of_role(Role::DirectEq { width: 4, is_negated: negated })
            } else {
                let kernel = pick(LT_IPV4, GE_IPV4);
                with_shared(kernel, raw, cx, SqlType::IPV4, true, conversions)?
            }
        }
        "EQ_DATE" | "LT_DATE" => {
            both(SqlType::DATE, Mode::Compare)?;
            if raw.name == "EQ_DATE" {
                pick(EQ_LONG, NE_LONG).of_role(Role::DirectEq { width: 8, is_negated: negated })
            } else {
                let kernel = pick(LT_LONG, GE_LONG);
                with_shared(kernel, raw, cx, SqlType::LONG, true, conversions)?
            }
        }
        "EQ_LONG_CHAR" => {
            convert_arg(raw, cx, 0, SqlType::LONG, Mode::Compare, conversions)?;
            convert_arg(raw, cx, 1, SqlType::CHAR, Mode::Compare, conversions)?;
            pick(EQ_LONG_CHAR, NE_LONG_CHAR)
        }
        "EQ_BOOLEAN_CHAR" => {
            convert_arg(raw, cx, 0, SqlType::BOOLEAN, Mode::Compare, conversions)?;
            convert_arg(raw, cx, 1, SqlType::CHAR, Mode::Compare, conversions)?;
            pick(EQ_BOOLEAN_CHAR, NE_BOOLEAN_CHAR)
        }
        "EQ_DOUBLE_KEY" => {
            if left.tag() == tag::FLOAT && right.tag() == tag::FLOAT {
                pick(EQ_FLOAT_BITS, NE_FLOAT_BITS)
            } else {
                both(SqlType::DOUBLE, Mode::Implicit)?;
                pick(EQ_DOUBLE_BITS, NE_DOUBLE_BITS)
            }
        }
        "EQ_CANONICAL_DOUBLE_KEY" => {
            if left.tag() == tag::FLOAT && right.tag() == tag::FLOAT {
                pick(EQ_FLOAT_CANONICAL, NE_FLOAT_CANONICAL)
            } else {
                both(SqlType::DOUBLE, Mode::Implicit)?;
                pick(EQ_DOUBLE_CANONICAL, NE_DOUBLE_CANONICAL)
            }
        }
        "EQ_TIMESTAMP_KEY" => {
            // each operand in its implicit timestamp type
            let implicit = |ty: SqlType| {
                ty.timestamp_type()
                    .higher_precision(SqlType::TIMESTAMP_MICRO)
            };
            convert_arg(raw, cx, 0, implicit(left), Mode::Implicit, conversions)?;
            convert_arg(raw, cx, 1, implicit(right), Mode::Implicit, conversions)?;
            let (lt, rt) = (left.timestamp_type(), right.timestamp_type());
            if lt.is_timestamp_micro() && rt.is_timestamp_nano() {
                pick(EQ_MICROS_NANOS, NE_MICROS_NANOS)
            } else if lt.is_timestamp_nano() && rt.is_timestamp_micro() {
                pick(EQ_NANOS_MICROS, NE_NANOS_MICROS)
            } else {
                pick(EQ_LONG, NE_LONG).of_role(Role::DirectEq { width: 8, is_negated: negated })
            }
        }
        "EQ_TIMESTAMP" | "LT_TIMESTAMP" => {
            let is_equal = raw.name == "EQ_TIMESTAMP";
            let (lt, rt) = (left.timestamp_type(), right.timestamp_type());
            let target = lt.higher_precision(rt);
            if !is_equal {
                both(target, Mode::Compare)?;
                let kernel = pick(LT_LONG, GE_LONG);
                let kernel = with_shared(kernel, raw, cx, SqlType::LONG, true, conversions)?;
                return Ok(Some(Op::Kernel(kernel)));
            }
            equality_side(raw, cx, 0, target, conversions)?;
            equality_side(raw, cx, 1, target, conversions)?;
            let kernel =
                pick(EQ_LONG, NE_LONG).of_role(Role::DirectEq { width: 8, is_negated: negated });
            // Java reads the converted right operand first
            return Ok(Some(
                if lt == target && rt != target && right.tag() != tag::DATE {
                    Op::Reversed(kernel)
                } else {
                    Op::Kernel(kernel)
                },
            ));
        }
        _ => return Ok(None),
    };
    Ok(Some(Op::Kernel(kernel)))
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn micros_equal_nanos_within_range() {
        assert!(micros_equals_nanos(LONG_NULL, LONG_NULL));
        assert!(!micros_equals_nanos(LONG_NULL, 0));
        assert!(micros_equals_nanos(1, 1000));
        assert!(!micros_equals_nanos(1, 1001));
        assert!(!micros_equals_nanos(
            MAX_MICRO_FOR_NANO + 1,
            (MAX_MICRO_FOR_NANO + 1).wrapping_mul(1000)
        ));
        assert!(micros_equals_nanos(
            MIN_MICRO_FOR_NANO,
            MIN_MICRO_FOR_NANO * 1000
        ));
    }

    #[test]
    fn vector_comparisons_match_their_scalar_ports() {
        let longs = [
            LONG_NULL,
            MIN_MICRO_FOR_NANO - 1,
            MIN_MICRO_FOR_NANO,
            -1_000,
            -1,
            0,
            1,
            1_000,
            MAX_MICRO_FOR_NANO,
            MAX_MICRO_FOR_NANO + 1,
            i64::MAX,
        ];
        let ints = [IPV4_NULL, 1, -1, 2, i32::MIN, i32::MAX];
        let chars = [
            0u16,
            b'/' as u16,
            b'0' as u16,
            b'5' as u16,
            b'9' as u16,
            b':' as u16,
            b'T' as u16,
            b't' as u16,
            b'f' as u16,
            0xffff,
        ];
        for &a in &longs {
            for &b in &longs {
                let nanos = [b, b.wrapping_mul(1000), a.wrapping_mul(1000)];
                for &n in &nanos {
                    let lanes = v_micros_equals_nanos(splat(a), splat(n)).to_array();
                    assert_eq!(lanes[0], micros_equals_nanos(a, n), "{a} {n}");
                }
            }
        }
        for &a in &ints {
            for &b in &ints {
                for negated in [false, true] {
                    let lanes: [bool; LANES] =
                        v_less_than_ipv4(splat(a), splat(b), negated).to_array();
                    assert_eq!(lanes[0], less_than_ipv4(a, b, negated), "{a} {b}");
                }
            }
        }
        for &c in &chars {
            assert_eq!(
                v_clamped_digit(splat(c)).to_array()[0],
                clamped_digit(c),
                "{c}"
            );
        }
    }

    #[test]
    fn ipv4_compares_unsigned() {
        assert!(less_than_ipv4(1, -1, false));
        assert!(!less_than_ipv4(IPV4_NULL, 1, false));
        assert!(!less_than_ipv4(IPV4_NULL, 1, true));
        assert!(less_than_ipv4(IPV4_NULL, IPV4_NULL, true));
    }

    #[test]
    fn canonical_float_and_double_key_equality() {
        let f64s = [
            f64::NAN,
            f64::from_bits(0x7ff8_0000_0000_0001),
            f64::from_bits(0x7ff0_0000_0000_0001),
            f64::from_bits(0xfff8_0000_0000_0000),
            0.0,
            -0.0,
            f64::INFINITY,
            f64::NEG_INFINITY,
            f64::MAX,
            f64::MIN_POSITIVE,
            f64::from_bits(1),
            1.0,
            1.0 + 1e-12,
        ];
        for &a in &f64s {
            for &b in &f64s {
                let va = Simd::<f64, LANES>::splat(a);
                let vb = Simd::<f64, LANES>::splat(b);
                let expected = a == b || (a.is_nan() && b.is_nan());
                let eq = (va.simd_eq(vb) | (va.is_nan() & vb.is_nan())).to_array();
                let ne = (!(va.simd_eq(vb) | (va.is_nan() & vb.is_nan()))).to_array();
                assert_eq!(
                    eq[0],
                    expected,
                    "f64 eq: {:016x} vs {:016x}",
                    a.to_bits(),
                    b.to_bits()
                );
                assert_eq!(
                    ne[0],
                    !expected,
                    "f64 ne: {:016x} vs {:016x}",
                    a.to_bits(),
                    b.to_bits()
                );
            }
        }
        let f32s = [
            f32::NAN,
            f32::from_bits(0x7fc0_0001),
            f32::from_bits(0x7f80_0001),
            f32::from_bits(0xffc0_0000),
            0.0f32,
            -0.0f32,
            f32::INFINITY,
            f32::NEG_INFINITY,
            f32::MAX,
            f32::MIN_POSITIVE,
            f32::from_bits(1),
            1.0f32,
            f32::from_bits(1.0f32.to_bits() + 1),
        ];
        for &a in &f32s {
            for &b in &f32s {
                let va = Simd::<f32, LANES>::splat(a);
                let vb = Simd::<f32, LANES>::splat(b);
                let expected = a == b || (a.is_nan() && b.is_nan());
                let eq = (va.simd_eq(vb) | (va.is_nan() & vb.is_nan())).to_array();
                let ne = (!(va.simd_eq(vb) | (va.is_nan() & vb.is_nan()))).to_array();
                assert_eq!(
                    eq[0],
                    expected,
                    "f32 eq: {:08x} vs {:08x}",
                    a.to_bits(),
                    b.to_bits()
                );
                assert_eq!(
                    ne[0],
                    !expected,
                    "f32 ne: {:08x} vs {:08x}",
                    a.to_bits(),
                    b.to_bits()
                );
            }
        }
    }
}
