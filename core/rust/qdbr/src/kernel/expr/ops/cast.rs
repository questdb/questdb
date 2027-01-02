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

//! The conversions between fixed-width primitives.
//!
//! CAST is the cast the query wrote. READ is no operation of the query: it is
//! the value of an expression as a reader of another type reads it, such as an
//! aggregate that sums an INT as LONG, or a table writer that wants the text of
//! a cast to SYMBOL.
//!
//! A conversion instruction carries the type it converts from and its
//! [`Mode`] as its immediates. One kernel serves every pair of types; it
//! picks the loop of its pair once per batch.

use crate::allocator::AcVec;
use crate::kernel::error::{KernelError, KernelResult};
use crate::kernel::expr::errors::{ErrorKind, RowError};
use crate::kernel::expr::ops::division::{is_small, to_double, to_long, Divisor};
use crate::kernel::expr::ops::kernels::{
    boolean, is_true, map1, map1_by_width, map1_byte, map1_short, splat, try_map1, Lane, V,
};
use crate::kernel::expr::ops::{self, convert_arg, Family};
use crate::kernel::expr::program::{Context, RawInstr};
use crate::kernel::expr::registry::{Args, Conversion, Cx, Kernel, Mode, Op};
use crate::kernel::expr::types::{null_of, nulls, tag, SqlType};
use crate::kernel::expr::vector::Vector;
use crate::kernel::simd::Tier;
use std::simd::cmp::{SimdOrd, SimdPartialEq, SimdPartialOrd};
use std::simd::num::{SimdFloat, SimdInt, SimdUint};
use std::simd::{Select, Simd, StdFloat};

const INT_NULL: i32 = nulls::INT;
const LONG_NULL: i64 = nulls::LONG;
const IPV4_NULL: i32 = nulls::IPV4;
const MILLI_MICROS: i64 = 1_000;
const MICRO_NANOS: i64 = 1_000;
const MILLI_NANOS: i64 = 1_000_000;
/// `NanosTimestampDriver.MAX_NANOS_DATE`: the largest DATE a nanosecond
/// timestamp holds.
const MAX_NANOS_DATE: i64 = i64::MAX / MILLI_NANOS;

/// [`map1`] of a formula that the loop inlines whatever its size, see
/// [`crate::kernel::expr::ops::kernels`].
macro_rules! lanes {
    ($cx:expr, $a:expr, $out:expr, |$v:ident $(: $t:ty)?| $body:expr) => {
        map1(
            $cx,
            $a,
            $out,
            #[inline(always)]
            move |$v $(: $t)?| $body,
        )
    };
}

/// A conversion whose rows cannot fail.
const CONVERT: Kernel = Kernel::new(convert, false).light();

/// A conversion whose rows can fail: a CHAR that is no digit, a DATE or a
/// timestamp beyond the range of nanoseconds.
const CONVERT_FALLIBLE: Kernel = Kernel::new(convert, true).light();

/// The value NULL of the instruction's type, whatever its operand.
const NULL_OF: Kernel = Kernel::new(as_null, false).light();

pub(super) const FAMILY: Family = Family::new(resolve).with_conversions(conversion);

fn resolve(
    raw: &RawInstr,
    cx: &Context,
    conversions: &mut AcVec<Option<Conversion>>,
) -> KernelResult<Option<Op>> {
    let mode = match raw.name {
        "CAST" => Mode::Cast,
        "READ" => Mode::Implicit,
        _ => return Ok(None),
    };
    if raw.args.len() != 1 {
        return Ok(None);
    }
    let source = cx.arg_type(raw, 0)?;
    // the conversions of every family, not of this one alone
    if source != raw.ty && ops::conversion(source, Conversion { target: raw.ty, mode }).is_none() {
        return Ok(None);
    }
    convert_arg(raw, cx, 0, raw.ty, mode, conversions)?;
    Ok(Some(Op::Forward))
}

/// The operation that converts a value of `source` as `conversion` asks, or
/// `None` when this family has no such conversion.
fn conversion(source: SqlType, conversion: Conversion) -> Option<Op> {
    if source.tag() == tag::NULL {
        return Some(Op::Kernel(NULL_OF));
    }
    let can_fail = plan(source, conversion.target, conversion.mode)?;
    Some(Op::Kernel(if can_fail {
        CONVERT_FALLIBLE
    } else {
        CONVERT
    }))
}

/// Whether a conversion exists, and whether its rows can fail, as
/// [`convert`] runs it.
fn plan(source: SqlType, target: SqlType, mode: Mode) -> Option<bool> {
    let (from, to) = (source.tag(), target.tag());
    if !source.is_primitive() && from != tag::IPV4 {
        return None;
    }
    match mode {
        Mode::Cast => {
            if to == tag::IPV4 {
                return (from == tag::INT).then_some(false);
            }
            if from == tag::IPV4 {
                return (to == tag::INT).then_some(false);
            }
            if !target.is_primitive() {
                return None;
            }
            Some(primitive_can_fail(source, target))
        }
        Mode::Implicit | Mode::Compare => match to {
            tag::INT | tag::LONG if from == tag::IPV4 => Some(false),
            _ if from == tag::IPV4 => None,
            tag::DATE if source.is_timestamp() => Some(primitive_can_fail(source, target)),
            tag::DATE => number_can_fail(source),
            tag::TIMESTAMP if from == tag::DATE => Some(primitive_can_fail(
                source,
                if mode == Mode::Compare {
                    target
                } else {
                    SqlType::TIMESTAMP_MICRO
                },
            )),
            tag::TIMESTAMP if source.is_timestamp() => {
                Some(mode == Mode::Compare && primitive_can_fail(source, target))
            }
            tag::TIMESTAMP => number_can_fail(source),
            _ if is_widening(from, to) => Some(primitive_can_fail(source, target)),
            _ => None,
        },
        // only decimals are candidates, see `ops/decimal`, and only instants
        // convert once, see `ops/time/intervals`
        Mode::Candidate | Mode::CompareOnce | Mode::Encoded => None,
    }
}

/// Whether reading a number as the LONG it holds can fail, or `None` when
/// the number does not read as a LONG.
fn number_can_fail(source: SqlType) -> Option<bool> {
    if source.tag() == tag::LONG {
        Some(false)
    } else if is_widening(source.tag(), tag::LONG) {
        Some(primitive_can_fail(source, SqlType::LONG))
    } else {
        None
    }
}

/// Whether the getter of `to` reads a
/// value of `from`.
fn is_widening(from: u8, to: u8) -> bool {
    use tag::*;
    match to {
        BYTE => from == CHAR,
        SHORT => from == BYTE || from == CHAR,
        CHAR => from == SHORT,
        INT => matches!(from, BYTE | SHORT | CHAR),
        LONG => matches!(from, BYTE | SHORT | CHAR | INT | DATE | TIMESTAMP),
        FLOAT => matches!(from, BYTE | SHORT | CHAR | INT | LONG | DATE | TIMESTAMP),
        DOUBLE => matches!(
            from,
            BYTE | SHORT | CHAR | INT | LONG | DATE | TIMESTAMP | FLOAT
        ),
        _ => false,
    }
}

/// Whether an integer type holds every value of another.
fn is_integral_widening(from: u8, to: u8) -> bool {
    use tag::*;
    match to {
        SHORT => from == BYTE,
        INT => matches!(from, BYTE | SHORT),
        LONG => matches!(from, BYTE | SHORT | DATE | TIMESTAMP),
        _ => false,
    }
}

/// Whether a row of [`primitive`] from `source` to `target` can fail.
fn primitive_can_fail(source: SqlType, target: SqlType) -> bool {
    let (from, to) = (source.tag(), target.tag());
    match (from, to) {
        (tag::TIMESTAMP, tag::TIMESTAMP) => {
            target.is_timestamp_nano() && source.is_timestamp_micro()
        }
        (tag::DATE, tag::TIMESTAMP) => target.is_timestamp_nano(),
        (tag::TIMESTAMP, tag::DATE) => false,
        // a CHAR reads as a digit, or as a BOOLEAN letter, which it may not be
        (tag::CHAR, _) => source != target && !is_direct(from, to),
        _ => false,
    }
}

/// Whether a conversion takes one instruction, which [`primitive`] tries before
/// its other conversions.
fn is_direct(from: u8, to: u8) -> bool {
    use tag::*;
    matches!(
        (from, to),
        (SHORT, CHAR)
            | (INT, LONG)
            | (BYTE | SHORT | INT | LONG | DATE | TIMESTAMP, FLOAT | DOUBLE)
            | (FLOAT, DOUBLE)
    )
}

fn as_null(cx: &mut Cx, _args: &Args, out: &mut Vector) -> KernelResult<()> {
    let width = out.width();
    out.set_scalar_bytes(&null_of(cx.ty)?[..width])
}

fn convert(cx: &mut Cx, args: &Args, out: &mut Vector) -> KernelResult<()> {
    let source = cx.source_type()?;
    let mode = cx
        .imms
        .get(1)
        .and_then(|&code| Mode::of(code))
        .ok_or_else(|| KernelError::invalid("a conversion without its mode"))?;
    let target = cx.ty;
    let a = args.get(0)?;
    let (from, to) = (source.tag(), target.tag());
    match mode {
        Mode::Cast => {
            if to == tag::IPV4 {
                return map1_by_width!(i32 => i32, cx, a, out, |v| {
                    v.simd_eq(splat(INT_NULL)).select(splat(IPV4_NULL), v)
                });
            }
            if from == tag::IPV4 && to == tag::INT {
                return map1_by_width!(i32 => i32, cx, a, out, |v| {
                    v.simd_eq(splat(IPV4_NULL)).select(splat(INT_NULL), v)
                });
            }
            primitive(cx, a, out, source, target)
        }
        Mode::Implicit | Mode::Compare => match to {
            tag::INT if from == tag::IPV4 => map1_by_width!(i32 => i32, cx, a, out, |v| v),
            tag::LONG if from == tag::IPV4 => lanes!(cx, a, out, |v: V<i32>| v.cast::<i64>()),
            tag::DATE if source.is_timestamp() => primitive(cx, a, out, source, target),
            tag::DATE => number(cx, a, out, source),
            tag::TIMESTAMP if from == tag::DATE => primitive(
                cx,
                a,
                out,
                source,
                if mode == Mode::Compare {
                    target
                } else {
                    SqlType::TIMESTAMP_MICRO
                },
            ),
            tag::TIMESTAMP if source.is_timestamp() => {
                if mode == Mode::Compare {
                    primitive(cx, a, out, source, target)
                } else {
                    same::<i64>(cx, a, out)
                }
            }
            tag::TIMESTAMP => number(cx, a, out, source),
            _ if is_widening(from, to) => primitive(cx, a, out, source, target),
            _ => Err(unconverted(source, target, mode)),
        },
        Mode::Candidate | Mode::CompareOnce | Mode::Encoded => {
            Err(unconverted(source, target, mode))
        }
    }
}

/// The values of `a`, unchanged.
fn same<T: Lane>(cx: &mut Cx, a: &Vector, out: &mut Vector) -> KernelResult<()> {
    lanes!(cx, a, out, |v: V<T>| v)
}

/// A number read as the LONG it holds.
fn number(cx: &mut Cx, a: &Vector, out: &mut Vector, source: SqlType) -> KernelResult<()> {
    if source.tag() == tag::LONG {
        same::<i64>(cx, a, out)
    } else {
        primitive(cx, a, out, source, SqlType::LONG)
    }
}

fn unconverted(source: SqlType, target: SqlType, mode: Mode) -> KernelError {
    KernelError::invalid(format!("no {mode:?} conversion of {source} to {target}"))
}

#[cold]
pub(super) fn inconvertible_char(c: u16, target: SqlType) -> RowError {
    RowError::new(
        ErrorKind::InconvertibleChar,
        [c as i64, SqlType::CHAR.code() as i64, target.code() as i64],
    )
}

#[cold]
fn inconvertible_long(value: i64, source: SqlType, target: SqlType) -> RowError {
    RowError::new(
        ErrorKind::InconvertibleLong,
        [value, source.code() as i64, target.code() as i64],
    )
}

/// `Numbers.intToLong` of each lane.
#[inline(always)]
pub(super) fn int_to_long(v: V<i32>) -> V<i64> {
    v.simd_eq(splat(INT_NULL))
        .cast::<i64>()
        .select(splat(LONG_NULL), v.cast::<i64>())
}

/// `Numbers.intToFloat` of each lane at full register width.
#[inline(always)]
fn int_to_float<const N: usize>(v: Simd<i32, N>) -> Simd<f32, N> {
    v.simd_eq(splat(INT_NULL))
        .select(splat(f32::NAN), v.cast::<f32>())
}

/// Java's `(int) float` saturating conversion at full register width (`expr.md` sec. 5).
#[inline(always)]
fn f2i<const N: usize>(value: Simd<f32, N>) -> Simd<i32, N> {
    if cfg!(target_arch = "aarch64") {
        value.cast::<i32>()
    } else {
        const END: f32 = i32::MAX as f32; // 2^31 = 2147483648.0
        let is_ge_max = value.simd_ge(splat(END));
        let is_in = value.simd_ge(splat(i32::MIN as f32)) & value.simd_lt(splat(END));
        let safe = is_in.select(value, splat(0.0));
        // SAFETY: every lane of `safe` lies strictly in [-2^31, 2^31).
        let converted = unsafe { safe.to_int_unchecked::<i32>() };
        let is_le_min = value.simd_lt(splat(i32::MIN as f32));
        let res = is_le_min.select(splat(i32::MIN), converted);
        is_ge_max.select(splat(i32::MAX), res)
    }
}

/// `Numbers.floatToInt` at full register width: `2^31` maps to `i32::MAX`, NaN and values outside
/// `[-2^31, 2^31]` map to `INT_NULL` (`expr.md` sec. 5).
#[inline(always)]
fn float_to_int<const N: usize>(value: Simd<f32, N>) -> Simd<i32, N> {
    const END: f32 = i32::MAX as f32; // 2^31 = 2147483648.0
    let in_lo = value.simd_ge(splat(i32::MIN as f32)) & value.simd_lt(splat(END));
    let is_end = value.simd_eq(splat(END));
    let safe = in_lo.select(value, splat(0.0));
    // SAFETY: every lane of `safe` lies strictly in [-2^31, 2^31).
    let converted = unsafe { safe.to_int_unchecked::<i32>() };
    is_end.select(splat(i32::MAX), in_lo.select(converted, splat(INT_NULL)))
}

/// Converts `f32` lanes in `[min, max]` to `i32` (with exact `f32` bounds like `i8`/`i16`),
/// writing `0` for NaN and out-of-range lanes.
#[inline(always)]
fn f2i_small<const N: usize>(value: Simd<f32, N>, min: f32, max: f32) -> Simd<i32, N> {
    let ok = value.simd_ge(splat(min)) & value.simd_le(splat(max));
    let safe = ok.select(value, splat(0.0));
    // SAFETY: every lane of `safe` lies in `[min, max]` within exact `i32` range.
    unsafe { safe.to_int_unchecked::<i32>() }
}

/// `Numbers.intToDouble` of each lane.
#[inline(always)]
fn int_to_double(v: V<i32>) -> V<f64> {
    v.simd_eq(splat(INT_NULL))
        .cast::<i64>()
        .select(splat(f64::NAN), v.cast::<f64>())
}

/// The BOOLEAN of each lane of a LONG: false for 0 and NULL.
#[inline(always)]
pub(super) fn long_to_boolean(v: V<i64>) -> V<u8> {
    boolean(v.simd_ne(splat(LONG_NULL)) & v.simd_ne(splat(0)))
}

/// `Numbers.longToInt` of each lane, which keeps the low bits.
#[inline(always)]
pub(super) fn long_to_int(v: V<i64>) -> V<i32> {
    v.simd_eq(splat(LONG_NULL))
        .cast::<i32>()
        .select(splat(INT_NULL), v.cast::<i32>())
}

/// Whether one instruction converts a vector of longs to doubles or back,
/// which x86-64 has since AVX-512 only.
#[inline(always)]
pub(super) fn has_long_conversions(tier: Tier) -> bool {
    #[cfg(target_arch = "x86_64")]
    {
        use crate::kernel::simd::Isa;
        matches!(tier.isa(), Isa::Avx512)
    }
    #[cfg(not(target_arch = "x86_64"))]
    {
        let _ = tier;
        true
    }
}

/// Java's `(double) long` of each lane.
#[inline(always)]
pub(in crate::kernel) fn l2d(value: V<i64>) -> V<f64> {
    if cfg!(target_arch = "aarch64") {
        return value.cast();
    }
    // Each half of a long is the low half of the bits of a double, 2^52 plus
    // the low half and 2^84 + 2^63 plus the high one times 2^32. Only the sum
    // of the two rounds.
    const LOW: f64 = (1u64 << 52) as f64;
    const HIGH: f64 = ((1u128 << 84) + (1 << 63)) as f64;
    let bits = value.cast::<u64>();
    let low = V::<f64>::from_bits(bits & splat(0xFFFF_FFFF) | splat(LOW.to_bits()));
    let high = V::<f64>::from_bits(bits >> splat(32) ^ splat(HIGH.to_bits()));
    (high - splat(HIGH + LOW)) + low
}

/// Java's `(long) double` of each lane of a magnitude below 2^63. That of 2^63
/// wraps to the smallest long, and the others hold garbage.
#[inline(always)]
pub(in crate::kernel) fn d2l(value: V<f64>) -> V<i64> {
    if cfg!(target_arch = "aarch64") {
        let converted = value.cast::<i64>();
        // On AArch64, `fcvtzs` saturates +2^63 to `i64::MAX`; wrap it to `i64::MIN`
        // to match x86-64 and the documented contract.
        return value
            .simd_eq(splat(i64::MAX as f64))
            .select(splat(i64::MIN), converted);
    }
    // The unit of a double of this magnitude is 2^32: the low bits of the sum
    // count the units nearest to the value, whose rest has at most 32 bits.
    const HIGH: f64 = 1.5 * (1u128 << 84) as f64;
    let whole = value.trunc();
    let high = whole + splat(HIGH);
    let rest = whole - (high - splat(HIGH));
    (high.to_bits().cast::<i64>() << splat(32)) + to_long(rest)
}

/// Java's `(long) double` of each lane of a magnitude of at most 2^51 or a
/// NaN; the others hold garbage.
#[inline(always)]
pub(super) fn small_d2l(value: V<f64>) -> V<i64> {
    if cfg!(target_arch = "aarch64") {
        value.cast()
    } else {
        value.is_nan().select(splat(0), to_long(value.trunc()))
    }
}

/// `Numbers.longToFloat` of each lane.
#[inline(always)]
fn long_to_float<const IS_NATIVE: bool>(v: V<i64>) -> V<f32> {
    let is_null = v.simd_eq(splat(LONG_NULL));
    let value = if !IS_NATIVE && (is_small(v) | is_null).all() {
        // the double is exact, so only its conversion rounds
        to_double(v).cast::<f32>()
    } else {
        v.cast::<f32>()
    };
    is_null.cast::<i32>().select(splat(f32::NAN), value)
}

/// `Numbers.longToDouble` of each lane.
#[inline(always)]
pub(super) fn long_to_double<const IS_NATIVE: bool>(v: V<i64>) -> V<f64> {
    let value = if IS_NATIVE { v.cast() } else { l2d(v) };
    v.simd_eq(splat(LONG_NULL)).select(splat(f64::NAN), value)
}

/// `Numbers.doubleToLong` of each lane: NULL for a NaN and past the range of a
/// LONG, whose end 2^63 reads as the largest.
#[inline(always)]
fn double_to_long<const IS_NATIVE: bool>(value: V<f64>) -> V<i64> {
    let end = splat(i64::MAX as f64);
    if cfg!(target_arch = "aarch64") {
        // the cast saturates
        return in_range(value, i64::MIN as f64, i64::MAX as f64, LONG_NULL as f64).cast();
    }
    // 2^63 wraps to the smallest long, one past the largest
    let is_end = value.simd_eq(end).to_simd();
    if IS_NATIVE {
        // the smallest long is NULL
        let value = value.abs().simd_lt(end).select(value, -end);
        // SAFETY: every lane is in [-2^63, 2^63).
        return unsafe { value.to_int_unchecked::<i64>() } + is_end;
    }
    let is_long = value.abs().simd_le(end);
    is_long.select(d2l(value) + is_end, splat(LONG_NULL))
}

/// Each lane of `value` in `[min, max]`, and `otherwise` in the others.
#[inline(always)]
fn in_range(value: V<f64>, min: f64, max: f64, otherwise: f64) -> V<f64> {
    (value.simd_ge(splat(min)) & value.simd_le(splat(max))).select(value, splat(otherwise))
}

/// Java's `(int) double` of each lane, which the saturating cast matches,
/// NaN to 0.
#[inline(always)]
pub(in crate::kernel) fn d2i(value: V<f64>) -> V<i32> {
    if cfg!(target_arch = "aarch64") {
        // NEON converts vectors of doubles to longs only
        let (min, max) = (splat(i32::MIN as i64), splat(i32::MAX as i64));
        value.cast::<i64>().simd_clamp(min, max).cast::<i32>()
    } else {
        // x86-64 saturates lane by lane
        let (min, max) = (splat(i32::MIN as f64), splat(i32::MAX as f64));
        let value = value.is_nan().select(splat(0.0), value);
        // SAFETY: every lane is in the range of an INT.
        unsafe { value.simd_clamp(min, max).to_int_unchecked::<i32>() }
    }
}

/// Java's `(int) double` of the lanes in `[min, max]`, and `otherwise` in the
/// others.
#[inline(always)]
fn d2i_in(value: V<f64>, min: i32, max: i32, otherwise: i32) -> V<i32> {
    let value = in_range(value, min as f64, max as f64, otherwise as f64);
    if cfg!(target_arch = "aarch64") {
        value.cast::<i64>().cast::<i32>()
    } else {
        // SAFETY: every lane is in the range of an INT.
        unsafe { value.to_int_unchecked::<i32>() }
    }
}

/// Each lane of a LONG divided by `unit`, NULL staying NULL.
#[inline(always)]
fn long_div(v: V<i64>, unit: Divisor) -> V<i64> {
    v.simd_eq(splat(LONG_NULL))
        .select(splat(LONG_NULL), unit.div(v))
}

/// Converts a primitive `source` to a
/// primitive `target`.
fn primitive(
    cx: &mut Cx,
    a: &Vector,
    out: &mut Vector,
    source: SqlType,
    target: SqlType,
) -> KernelResult<()> {
    use tag::*;
    let (from, to) = (source.tag(), target.tag());
    if from == TIMESTAMP {
        if to == DATE {
            let unit = Divisor::of(if source.is_timestamp_nano() {
                MILLI_NANOS
            } else {
                MILLI_MICROS
            });
            return lanes!(cx, a, out, |v: V<i64>| long_div(v, unit));
        }
        if to == TIMESTAMP {
            if target.is_timestamp_nano() && source.is_timestamp_micro() {
                // CommonUtils.microsToNanos: NULL stays NULL, and a value
                // whose nanoseconds overflow a LONG fails
                return try_map1(
                    cx,
                    a,
                    out,
                    #[inline(always)]
                    |v: V<i64>| {
                        let is_null = v.simd_eq(splat(LONG_NULL));
                        let fits = v.simd_ge(splat(i64::MIN / MICRO_NANOS))
                            & v.simd_le(splat(i64::MAX / MICRO_NANOS));
                        let value = is_null.select(v, v * splat(MICRO_NANOS));
                        (value, (is_null | fits).to_bitmask())
                    },
                    |v| inconvertible_long(v, SqlType::TIMESTAMP_MICRO, SqlType::TIMESTAMP_NANO),
                );
            }
            if target.is_timestamp_micro() && source.is_timestamp_nano() {
                // CommonUtils.nanosToMicros
                return lanes!(cx, a, out, |v: V<i64>| long_div(
                    v,
                    const { Divisor::of(MICRO_NANOS) }
                ));
            }
            return same::<i64>(cx, a, out);
        }
    } else if from == DATE && to == TIMESTAMP {
        if target.is_timestamp_nano() {
            // NanosTimestampDriver.fromDate
            return try_map1(
                cx,
                a,
                out,
                #[inline(always)]
                |v: V<i64>| {
                    let is_null = v.simd_eq(splat(LONG_NULL));
                    let fits = v.simd_ge(splat(-MAX_NANOS_DATE)) & v.simd_le(splat(MAX_NANOS_DATE));
                    let value = is_null.select(v, v * splat(MILLI_NANOS));
                    (value, (is_null | fits).to_bitmask())
                },
                |v| inconvertible_long(v, SqlType::DATE, SqlType::TIMESTAMP_NANO),
            );
        }
        // MicrosTimestampDriver.fromDate; vector multiplication wraps
        return lanes!(cx, a, out, |v: V<i64>| {
            v.simd_eq(splat(LONG_NULL))
                .select(v, v * splat(MILLI_MICROS))
        });
    }
    if source == target || is_integral_widening(from, to) {
        return match (from, to) {
            (BYTE, BYTE) | (BOOLEAN, BOOLEAN) => map1_byte!(u8 => u8, cx, a, out, |v| v),
            (SHORT, SHORT) | (CHAR, CHAR) => map1_short!(u16 => u16, cx, a, out, |v| v),
            (INT, INT) | (FLOAT, FLOAT) => map1_by_width!(u32 => u32, cx, a, out, |v| v),
            (BYTE, SHORT) => map1_short!(i8 => i16, cx, a, out, |v| v.cast::<i16>()),
            (BYTE, INT) => map1_by_width!(i8 => i32, cx, a, out, |v| v.cast::<i32>()),
            (SHORT, INT) => map1_by_width!(i16 => i32, cx, a, out, |v| v.cast::<i32>()),
            (BYTE, LONG) => lanes!(cx, a, out, |v: V<i8>| v.cast::<i64>()),
            (SHORT, LONG) => lanes!(cx, a, out, |v: V<i16>| v.cast::<i64>()),
            _ => same::<i64>(cx, a, out),
        };
    }
    // the conversions of `is_direct`; a BYTE or a SHORT is never the INT
    // NULL
    match (from, to) {
        (SHORT, CHAR) => return map1_short!(i16 => u16, cx, a, out, |v| v.cast::<u16>()),
        (INT, LONG) => return lanes!(cx, a, out, |v| int_to_long(v)),
        (BYTE, FLOAT) => return map1_by_width!(i8 => f32, cx, a, out, |v| v.cast::<f32>()),
        (SHORT, FLOAT) => return map1_by_width!(i16 => f32, cx, a, out, |v| v.cast::<f32>()),
        (INT, FLOAT) => return map1_by_width!(i32 => f32, cx, a, out, |v| int_to_float(v)),
        (LONG | DATE | TIMESTAMP, FLOAT) => {
            return if has_long_conversions(cx.tier) {
                lanes!(cx, a, out, |v| long_to_float::<true>(v))
            } else {
                lanes!(cx, a, out, |v| long_to_float::<false>(v))
            }
        }
        (BYTE, DOUBLE) => return lanes!(cx, a, out, |v: V<i8>| v.cast::<f64>()),
        (SHORT, DOUBLE) => return lanes!(cx, a, out, |v: V<i16>| v.cast::<f64>()),
        (INT, DOUBLE) => return lanes!(cx, a, out, |v| int_to_double(v)),
        (LONG | DATE | TIMESTAMP, DOUBLE) => {
            return if has_long_conversions(cx.tier) {
                lanes!(cx, a, out, |v| long_to_double::<true>(v))
            } else {
                lanes!(cx, a, out, |v| long_to_double::<false>(v))
            }
        }
        (FLOAT, DOUBLE) => return lanes!(cx, a, out, |v: V<f32>| v.cast::<f64>()),
        _ => {}
    }
    if from == FLOAT {
        return match to {
            BOOLEAN => map1_by_width!(f32 => u8, cx, a, out, |v| {
                v.is_finite() & v.simd_ne(splat(0.0f32))
            }),
            BYTE => map1_by_width!(f32 => i8, cx, a, out, |v| {
                f2i_small(v, i8::MIN as f32, i8::MAX as f32).cast::<i8>()
            }),
            SHORT => map1_by_width!(f32 => i16, cx, a, out, |v| {
                f2i_small(v, i16::MIN as f32, i16::MAX as f32).cast::<i16>()
            }),
            CHAR => map1_by_width!(f32 => u16, cx, a, out, |v| f2i(v).cast::<u16>()),
            INT => map1_by_width!(f32 => i32, cx, a, out, |v| float_to_int(v)),
            _ => from_floating(cx, a, out, true, to, |v: V<f32>| v.cast::<f64>()),
        };
    }
    if from == DOUBLE {
        return from_floating(cx, a, out, false, to, |v: V<f64>| v);
    }
    if from == BOOLEAN {
        return match to {
            BYTE => map1_byte!(u8 => i8, cx, a, out, |v| {
                is_true(v).select(splat(1i8), splat(0i8))
            }),
            SHORT => map1_short!(u8 => i16, cx, a, out, |v| {
                is_true(v).cast::<i16>().select(splat(1i16), splat(0i16))
            }),
            CHAR => map1_short!(u8 => u16, cx, a, out, |v| {
                is_true(v)
                    .cast::<i16>()
                    .select(splat(b'T' as u16), splat(b'F' as u16))
            }),
            INT => map1_by_width!(u8 => i32, cx, a, out, |v| {
                is_true(v).cast::<i32>().select(splat(1i32), splat(0i32))
            }),
            LONG | DATE | TIMESTAMP => from_boolean::<i64>(cx, a, out, 1, 0),
            FLOAT => map1_by_width!(u8 => f32, cx, a, out, |v| {
                is_true(v).cast::<i32>().select(splat(1.0f32), splat(0.0f32))
            }),
            DOUBLE => from_boolean::<f64>(cx, a, out, 1.0, 0.0),
            _ => Err(unconverted(source, target, Mode::Cast)),
        };
    }
    if from == CHAR {
        if to == BOOLEAN {
            return try_map1(
                cx,
                a,
                out,
                #[inline(always)]
                |c: V<u16>| {
                    let lower = c | splat(0x20);
                    // '1', 'T' and 't' are true, '0', 'F' and 'f' false
                    let is_true = c.simd_eq(splat(b'1' as u16)) | lower.simd_eq(splat(b't' as u16));
                    let is_false =
                        c.simd_eq(splat(b'0' as u16)) | lower.simd_eq(splat(b'f' as u16));
                    (boolean(is_true), (is_true | is_false).to_bitmask())
                },
                |c| inconvertible_char(c, SqlType::BOOLEAN),
            );
        }
        return match to {
            BYTE => from_char::<i8>(cx, a, out, target),
            SHORT => from_char::<i16>(cx, a, out, target),
            INT => from_char::<i32>(cx, a, out, target),
            LONG | DATE | TIMESTAMP => from_char::<i64>(cx, a, out, target),
            FLOAT => from_char::<f32>(cx, a, out, target),
            DOUBLE => from_char::<f64>(cx, a, out, target),
            _ => Err(unconverted(SqlType::CHAR, target, Mode::Cast)),
        };
    }
    // Narrow/convert 1/2/4-byte integers directly at full register width without widening to i64.
    match (from, to) {
        (BYTE, BOOLEAN) => map1_byte!(i8 => u8, cx, a, out, |v| v.simd_ne(splat(0i8))),
        (BYTE, CHAR) => map1_short!(i8 => u16, cx, a, out, |v| v.cast::<i16>().cast::<u16>()),
        (SHORT, BOOLEAN) => map1_short!(i16 => u8, cx, a, out, |v| v.simd_ne(splat(0i16))),
        (SHORT, BYTE) => map1_short!(i16 => i8, cx, a, out, |v| v.cast::<i8>()),
        (INT, BOOLEAN) => map1_by_width!(i32 => u8, cx, a, out, |v| {
            v.simd_ne(splat(INT_NULL)) & v.simd_ne(splat(0i32))
        }),
        (INT, BYTE) => map1_by_width!(i32 => i8, cx, a, out, |v| v.cast::<i8>()),
        (INT, SHORT) => map1_by_width!(i32 => i16, cx, a, out, |v| v.cast::<i16>()),
        (INT, CHAR) => map1_by_width!(i32 => u16, cx, a, out, |v| v.cast::<u16>()),
        (BYTE, _) => narrow(cx, a, out, to, |v: V<i8>| v.cast::<i64>()),
        (SHORT, _) => narrow(cx, a, out, to, |v: V<i16>| v.cast::<i64>()),
        (INT, _) => narrow(cx, a, out, to, int_to_long),
        (LONG | DATE | TIMESTAMP, _) => narrow(cx, a, out, to, |v: V<i64>| v),
        _ => Err(unconverted(source, target, Mode::Cast)),
    }
}

/// `yes` at the rows where a BOOLEAN holds, else `no`.
fn from_boolean<R: Lane>(
    cx: &mut Cx,
    a: &Vector,
    out: &mut Vector,
    yes: R,
    no: R,
) -> KernelResult<()> {
    lanes!(cx, a, out, |v: V<u8>| is_true(v)
        .cast::<R::Mask>()
        .select(splat(yes), splat(no)))
}

/// A value read as the LONG it holds by `read`, then narrowed to `to`.
fn narrow<T: Lane>(
    cx: &mut Cx,
    a: &Vector,
    out: &mut Vector,
    to: u8,
    read: impl Fn(V<T>) -> V<i64> + Copy,
) -> KernelResult<()> {
    use tag::*;
    match to {
        BOOLEAN => lanes!(cx, a, out, |v: V<T>| long_to_boolean(read(v))),
        BYTE => lanes!(cx, a, out, |v: V<T>| read(v).cast::<i8>()),
        SHORT => lanes!(cx, a, out, |v: V<T>| read(v).cast::<i16>()),
        CHAR => lanes!(cx, a, out, |v: V<T>| read(v).cast::<u16>()),
        INT => lanes!(cx, a, out, |v: V<T>| long_to_int(read(v))),
        LONG | DATE | TIMESTAMP => map1(cx, a, out, read),
        _ => Err(KernelError::invalid(format!(
            "no conversion of a number to tag {to}"
        ))),
    }
}

/// A CHAR read as the digit it holds, then converted to `R`, the type of
/// `target`; a CHAR that is no digit fails.
fn from_char<R: Lane>(
    cx: &mut Cx,
    a: &Vector,
    out: &mut Vector,
    target: SqlType,
) -> KernelResult<()> {
    try_map1(
        cx,
        a,
        out,
        #[inline(always)]
        |c: V<u16>| {
            // a CHAR below '0' wraps above 9
            let digit = c - splat(b'0' as u16);
            (digit.cast::<R>(), digit.simd_le(splat(9)).to_bitmask())
        },
        move |c| inconvertible_char(c, target),
    )
}

/// A FLOAT or a DOUBLE, which `read`
/// widens to a DOUBLE, narrowed to `to`.
fn from_floating<T: Lane>(
    cx: &mut Cx,
    a: &Vector,
    out: &mut Vector,
    is_float: bool,
    to: u8,
    read: impl Fn(V<T>) -> V<f64> + Copy,
) -> KernelResult<()> {
    use tag::*;
    match to {
        BOOLEAN => lanes!(cx, a, out, |v: V<T>| {
            let d = read(v);
            boolean(d.is_finite() & d.simd_ne(splat(0.0)))
        }),
        BYTE => lanes!(cx, a, out, |v: V<T>| d2i_in(
            read(v),
            i8::MIN as i32,
            i8::MAX as i32,
            0
        )
        .cast::<i8>()),
        SHORT => lanes!(cx, a, out, |v: V<T>| d2i_in(
            read(v),
            i16::MIN as i32,
            i16::MAX as i32,
            0
        )
        .cast::<i16>()),
        CHAR => lanes!(cx, a, out, |v: V<T>| d2i(read(v)).cast::<u16>()),
        // the end of the range of a FLOAT is 2^31, which reads as the largest
        // INT
        INT if is_float => lanes!(cx, a, out, |v: V<T>| {
            let end = i32::MAX as f32 as f64;
            d2i(in_range(read(v), i32::MIN as f64, end, INT_NULL as f64))
        }),
        INT => lanes!(cx, a, out, |v: V<T>| d2i_in(
            read(v),
            i32::MIN,
            i32::MAX,
            INT_NULL
        )),
        FLOAT => lanes!(cx, a, out, |v: V<T>| {
            in_range(read(v), -(f32::MAX as f64), f32::MAX as f64, f64::NAN).cast::<f32>()
        }),
        DOUBLE => map1(cx, a, out, read),
        LONG | DATE | TIMESTAMP if has_long_conversions(cx.tier) => {
            lanes!(cx, a, out, |v: V<T>| double_to_long::<true>(read(v)))
        }
        LONG | DATE | TIMESTAMP => lanes!(cx, a, out, |v: V<T>| double_to_long::<false>(read(v))),
        _ => Err(KernelError::invalid(format!(
            "no conversion of a floating value to tag {to}"
        ))),
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::kernel::expr::ops::kernels::LANES;
    use rand::rngs::StdRng;
    use rand::{Rng, RngExt, SeedableRng};

    const ROUNDS: usize = 20_000;
    const SMALL: i64 = 1 << 51;

    /// Longs of every magnitude, among them the ends of every range and the
    /// values halfway between two doubles.
    fn longs() -> Vec<i64> {
        let mut rng = StdRng::seed_from_u64(crate::kernel::test_seed());
        let mut values = vec![0, i64::MIN, i64::MAX];
        for bits in 0..63 {
            let power = 1i64 << bits;
            let half = power >> 53;
            values.extend([-1, 0, 1, half, half - 1, half + 1].map(|near| power + near));
            values.extend([-power, -power - 1, 1 - power, 3 * half - power]);
        }
        values.extend((0..ROUNDS).map(|_| rng.next_u64() as i64 >> rng.random_range(0..64)));
        values
    }

    /// Doubles with and without a fraction, of every sign and magnitude.
    fn doubles() -> Vec<f64> {
        let mut rng = StdRng::seed_from_u64(crate::kernel::test_seed());
        let mut values = vec![f64::NAN, f64::from_bits(0xFFF8_0000_0000_0F0F)];
        for long in longs() {
            let value = long as f64;
            values.extend([value, value.next_up(), value.next_down(), value + 0.5]);
            values.push(value * rng.random::<f64>());
        }
        for value in [
            f64::INFINITY,
            f64::MAX,
            f64::MIN_POSITIVE,
            5e-324,
            0.0,
            1e300,
        ] {
            values.extend([value, -value]);
        }
        values
    }

    /// Calls `check` with each vector of `values`.
    fn for_vectors<T: Lane>(mut values: Vec<T>, check: impl Fn([T; LANES])) {
        values.resize(values.len().next_multiple_of(LANES), T::default());
        values.as_chunks::<LANES>().0.iter().for_each(|x| check(*x));
    }

    #[test]
    fn doubles_convert_to_ints_as_scalars() {
        for_vectors(doubles(), |x| {
            assert_eq!(
                d2i(V::from_array(x)).to_array(),
                x.map(|x| x as i32),
                "{x:?}"
            );
            for (min, max) in [(-128, 127), (-32_768, 32_767), (i32::MIN, i32::MAX)] {
                let expected = x.map(|x| {
                    let is_in = x >= min as f64 && x <= max as f64;
                    if is_in {
                        x as i32
                    } else {
                        77
                    }
                });
                let ints = d2i_in(V::from_array(x), min, max, 77);
                assert_eq!(ints.to_array(), expected, "{x:?}");
            }
        });
    }

    #[test]
    fn doubles_convert_to_longs_as_scalars() {
        for_vectors(doubles(), |x| {
            let vector = V::from_array(x);
            let expected = x.map(|x| {
                if x.abs() <= i64::MAX as f64 {
                    x as i64
                } else {
                    LONG_NULL
                }
            });
            assert_eq!(
                double_to_long::<false>(vector).to_array(),
                expected,
                "{x:?}"
            );
            assert_eq!(double_to_long::<true>(vector).to_array(), expected, "{x:?}");
            let (longs, small) = (d2l(vector), small_d2l(vector));
            for (lane, x) in x.into_iter().enumerate() {
                if x.abs() < i64::MAX as f64 {
                    assert_eq!(longs[lane], x as i64, "{x}");
                }
                if x == i64::MAX as f64 {
                    assert_eq!(longs[lane], i64::MIN, "{x}");
                }
                if x.abs() <= SMALL as f64 || x.is_nan() {
                    assert_eq!(small[lane], x as i64, "{x}");
                }
            }
        });
    }

    #[test]
    fn longs_convert_to_floating_as_scalars() {
        for_vectors(longs(), |x| {
            let vector = V::from_array(x);
            let doubles = x.map(|x| (x as f64).to_bits());
            assert_eq!(l2d(vector).to_bits().to_array(), doubles, "{x:?}");
            let small = to_double(vector).to_bits();
            for (lane, x) in x.into_iter().enumerate() {
                if x.unsigned_abs() <= SMALL as u64 {
                    assert_eq!(small[lane], doubles[lane], "{x}");
                }
            }
            for converted in [
                long_to_double::<false>(vector),
                long_to_double::<true>(vector),
            ] {
                for (lane, x) in x.into_iter().enumerate() {
                    assert_eq!(converted[lane].is_nan(), x == LONG_NULL, "{x}");
                    assert!(x == LONG_NULL || converted[lane] == x as f64, "{x}");
                }
            }
        });
        // vectors of small values alone take a path of their own
        let small = longs()
            .into_iter()
            .filter(|x| x.unsigned_abs() <= SMALL as u64);
        for_vectors(longs().into_iter().chain(small).collect(), |x| {
            for converted in [
                long_to_float::<false>(V::from_array(x)),
                long_to_float::<true>(V::from_array(x)),
            ] {
                for (lane, x) in x.into_iter().enumerate() {
                    assert_eq!(converted[lane].is_nan(), x == LONG_NULL, "{x}");
                    assert!(x == LONG_NULL || converted[lane] == x as f32, "{x}");
                }
            }
        });
    }

    #[test]
    fn wave4a_direct_f32_conversions_match_f64_reference_bit_for_bit() {
        let mut rng = StdRng::seed_from_u64(crate::kernel::test_seed());
        let mut floats: Vec<f32> = vec![
            f32::NAN,
            f32::from_bits(0xFFC0_0001),
            f32::INFINITY,
            f32::NEG_INFINITY,
            0.0,
            -0.0,
            f32::MIN_POSITIVE,
            -f32::MIN_POSITIVE,
            0.5,
            -0.5,
            1.9,
            -1.9,
            i8::MIN as f32,
            (i8::MIN as f32).next_down(),
            i8::MAX as f32,
            (i8::MAX as f32).next_up(),
            i16::MIN as f32,
            (i16::MIN as f32).next_down(),
            i16::MAX as f32,
            (i16::MAX as f32).next_up(),
            i32::MIN as f32,
            (i32::MIN as f32).next_down(),
            (i32::MIN as f32).next_up(),
            (i32::MAX as f32).next_down(), // 2^31 - 128 = 2147483520.0
            i32::MAX as f32,               // 2^31 = 2147483648.0
            (i32::MAX as f32).next_up(),   // 2^31 + 256
            f32::MAX,
            f32::MIN,
        ];
        floats.extend((0..4_000).map(|_| f32::from_bits(rng.next_u32())));
        floats.resize(floats.len().next_multiple_of(16), 0.0);

        for chunk in floats.chunks(16) {
            let v16 = Simd::<f32, 16>::from_slice(chunk);
            let f2i_out = f2i(v16).to_array();
            let f_to_i_out = float_to_int(v16).to_array();
            let f_to_b_out = f2i_small(v16, i8::MIN as f32, i8::MAX as f32)
                .cast::<i8>()
                .to_array();
            let f_to_s_out = f2i_small(v16, i16::MIN as f32, i16::MAX as f32)
                .cast::<i16>()
                .to_array();

            for half in 0..2 {
                let d8 = V::<f32>::from_slice(&chunk[half * 8..(half + 1) * 8]).cast::<f64>();
                let ref_f2i = d2i(d8).to_array();
                let end = i32::MAX as f32 as f64;
                let ref_f_to_i =
                    d2i(in_range(d8, i32::MIN as f64, end, INT_NULL as f64)).to_array();
                let ref_b = d2i_in(d8, i8::MIN as i32, i8::MAX as i32, 0)
                    .cast::<i8>()
                    .to_array();
                let ref_s = d2i_in(d8, i16::MIN as i32, i16::MAX as i32, 0)
                    .cast::<i16>()
                    .to_array();
                assert_eq!(&f2i_out[half * 8..(half + 1) * 8], &ref_f2i);
                assert_eq!(&f_to_i_out[half * 8..(half + 1) * 8], &ref_f_to_i);
                assert_eq!(&f_to_b_out[half * 8..(half + 1) * 8], &ref_b);
                assert_eq!(&f_to_s_out[half * 8..(half + 1) * 8], &ref_s);
            }
        }
    }

    #[test]
    fn wave4a_narrow_and_wide_casts_all_tiers() {
        use crate::allocator::TestAllocatorState;
        use crate::kernel::expr::output::Values;
        use crate::kernel::expr::state::Options;
        use crate::kernel::expr::tests::{fixed, state_on, tiers, values, Writer};

        fn eval_cast<A: Copy, R: Copy>(
            from_ty: SqlType,
            to_ty: SqlType,
            input: &[A],
            tier: Tier,
            tas: &TestAllocatorState,
        ) -> Vec<R> {
            let mut w = Writer::default();
            let c0 = w.column(0, from_ty);
            let cast = w.call("CAST", to_ty, &[c0]);
            w.root(cast);
            let mut st = state_on(&w, tier, tas);
            st.open().unwrap();
            let cols = [fixed(from_ty, input)];
            let mut out = Values::new(&tas.allocator());
            // SAFETY: `cols` points into `input`.
            let done =
                unsafe { st.evaluate_into(&mut out, &cols, input.len(), Options::default()) }
                    .unwrap();
            assert_eq!(done, input.len());
            values::<R>(&out.outputs()[0], input.len())
        }

        let tas = TestAllocatorState::new();
        let int_pool: [i32; 16] = [
            INT_NULL,
            i32::MIN + 1,
            -65_536,
            -32_769,
            -32_768,
            -129,
            -128,
            -1,
            0,
            1,
            127,
            128,
            32_767,
            32_768,
            65_535,
            i32::MAX,
        ];
        let bool_pool: [u8; 4] = [0, 1, 0, 1];
        let float_pool: [f32; 20] = [
            f32::NAN,
            -f32::NAN,
            f32::INFINITY,
            f32::NEG_INFINITY,
            -0.0,
            0.0,
            0.5,
            -0.5,
            1.9,
            -1.9,
            i8::MIN as f32,
            (i8::MIN as f32) - 1.0,
            i8::MAX as f32,
            (i8::MAX as f32) + 1.0,
            i16::MIN as f32,
            i16::MAX as f32,
            i32::MIN as f32,
            (i32::MAX as f32).next_down(),
            i32::MAX as f32,
            f32::MAX,
        ];

        for tier in tiers() {
            let name = tier.isa().name();
            for &len in &[1usize, 15, 33, 65, 131] {
                let ints: Vec<i32> = (0..len).map(|i| int_pool[i % int_pool.len()]).collect();
                let bools: Vec<u8> = (0..len).map(|i| bool_pool[i % bool_pool.len()]).collect();
                let floats: Vec<f32> = (0..len).map(|i| float_pool[i % float_pool.len()]).collect();

                // INT -> BOOLEAN / BYTE / SHORT / CHAR
                assert_eq!(
                    eval_cast::<i32, u8>(SqlType::INT, SqlType::BOOLEAN, &ints, tier, &tas),
                    ints.iter()
                        .map(|&v| (v != INT_NULL && v != 0) as u8)
                        .collect::<Vec<_>>(),
                    "{name} INT->BOOLEAN len={len}"
                );
                assert_eq!(
                    eval_cast::<i32, i8>(SqlType::INT, SqlType::BYTE, &ints, tier, &tas),
                    ints.iter().map(|&v| v as i8).collect::<Vec<_>>(),
                    "{name} INT->BYTE len={len}"
                );
                assert_eq!(
                    eval_cast::<i32, i16>(SqlType::INT, SqlType::SHORT, &ints, tier, &tas),
                    ints.iter().map(|&v| v as i16).collect::<Vec<_>>(),
                    "{name} INT->SHORT len={len}"
                );
                assert_eq!(
                    eval_cast::<i32, u16>(SqlType::INT, SqlType::CHAR, &ints, tier, &tas),
                    ints.iter().map(|&v| v as u16).collect::<Vec<_>>(),
                    "{name} INT->CHAR len={len}"
                );

                // BOOLEAN -> BYTE / SHORT / CHAR / INT / FLOAT
                assert_eq!(
                    eval_cast::<u8, i8>(SqlType::BOOLEAN, SqlType::BYTE, &bools, tier, &tas),
                    bools.iter().map(|&b| (b != 0) as i8).collect::<Vec<_>>(),
                    "{name} BOOL->BYTE len={len}"
                );
                assert_eq!(
                    eval_cast::<u8, i16>(SqlType::BOOLEAN, SqlType::SHORT, &bools, tier, &tas),
                    bools.iter().map(|&b| (b != 0) as i16).collect::<Vec<_>>(),
                    "{name} BOOL->SHORT len={len}"
                );
                assert_eq!(
                    eval_cast::<u8, u16>(SqlType::BOOLEAN, SqlType::CHAR, &bools, tier, &tas),
                    bools
                        .iter()
                        .map(|&b| if b != 0 { b'T' as u16 } else { b'F' as u16 })
                        .collect::<Vec<_>>(),
                    "{name} BOOL->CHAR len={len}"
                );
                assert_eq!(
                    eval_cast::<u8, i32>(SqlType::BOOLEAN, SqlType::INT, &bools, tier, &tas),
                    bools.iter().map(|&b| (b != 0) as i32).collect::<Vec<_>>(),
                    "{name} BOOL->INT len={len}"
                );
                assert_eq!(
                    eval_cast::<u8, f32>(SqlType::BOOLEAN, SqlType::FLOAT, &bools, tier, &tas)
                        .into_iter()
                        .map(f32::to_bits)
                        .collect::<Vec<_>>(),
                    bools
                        .iter()
                        .map(|&b| (if b != 0 { 1.0f32 } else { 0.0f32 }).to_bits())
                        .collect::<Vec<_>>(),
                    "{name} BOOL->FLOAT len={len}"
                );

                // FLOAT -> BOOLEAN / BYTE / SHORT / CHAR / INT
                assert_eq!(
                    eval_cast::<f32, u8>(SqlType::FLOAT, SqlType::BOOLEAN, &floats, tier, &tas),
                    floats
                        .iter()
                        .map(|&f| (f.is_finite() && f != 0.0) as u8)
                        .collect::<Vec<_>>(),
                    "{name} FLOAT->BOOLEAN len={len}"
                );
                assert_eq!(
                    eval_cast::<f32, i8>(SqlType::FLOAT, SqlType::BYTE, &floats, tier, &tas),
                    floats
                        .iter()
                        .map(|&f| {
                            if f >= i8::MIN as f32 && f <= i8::MAX as f32 {
                                f as i8
                            } else {
                                0
                            }
                        })
                        .collect::<Vec<_>>(),
                    "{name} FLOAT->BYTE len={len}"
                );
                assert_eq!(
                    eval_cast::<f32, i16>(SqlType::FLOAT, SqlType::SHORT, &floats, tier, &tas),
                    floats
                        .iter()
                        .map(|&f| {
                            if f >= i16::MIN as f32 && f <= i16::MAX as f32 {
                                f as i16
                            } else {
                                0
                            }
                        })
                        .collect::<Vec<_>>(),
                    "{name} FLOAT->SHORT len={len}"
                );
                assert_eq!(
                    eval_cast::<f32, u16>(SqlType::FLOAT, SqlType::CHAR, &floats, tier, &tas),
                    floats
                        .iter()
                        .map(|&f| (f as i32) as u16)
                        .collect::<Vec<_>>(),
                    "{name} FLOAT->CHAR len={len}"
                );
                assert_eq!(
                    eval_cast::<f32, i32>(SqlType::FLOAT, SqlType::INT, &floats, tier, &tas),
                    floats
                        .iter()
                        .map(|&f| {
                            if f >= i32::MIN as f32 && f <= i32::MAX as f32 {
                                f as i32
                            } else {
                                INT_NULL
                            }
                        })
                        .collect::<Vec<_>>(),
                    "{name} FLOAT->INT len={len}"
                );
            }
        }
        assert_eq!(tas.rss_mem_used(), 0);
    }
}
