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

//! The conversions between fixed-width primitives: Java's
//! `BatchConversions` for a fixed-width source, and `BatchPrimitiveCast`.
//!
//! A conversion instruction carries the type it converts from and its
//! [`Mode`] as its immediates. One kernel serves every pair of types; it
//! picks the loop of its pair once per batch.

use crate::allocator::AcVec;
use crate::kernel::error::{KernelError, KernelResult};
use crate::kernel::expr::errors::ErrorKind;
use crate::kernel::expr::ops::convert_arg;
use crate::kernel::expr::ops::kernels::{
    boolean, is_true, map1, per_lane1, splat, try_map1, Lane, RowError, V,
};
use crate::kernel::expr::program::{Context, RawInstr};
use crate::kernel::expr::registry::{Args, Conversion, Cx, Kernel, Mode, Op};
use crate::kernel::expr::types::{null_bytes, nulls, tag, SqlType};
use crate::kernel::expr::vector::Vector;
use std::simd::cmp::{SimdPartialEq, SimdPartialOrd};
use std::simd::num::{SimdFloat, SimdInt, SimdUint};
use std::simd::Select;

const INT_NULL: i32 = nulls::INT;
const LONG_NULL: i64 = nulls::LONG;
const IPV4_NULL: i32 = nulls::IPV4;
const MILLI_MICROS: i64 = 1_000;
const MICRO_NANOS: i64 = 1_000;
const MILLI_NANOS: i64 = 1_000_000;
/// `NanosTimestampDriver.MAX_NANOS_DATE`: the largest DATE a nanosecond
/// timestamp holds.
const MAX_NANOS_DATE: i64 = i64::MAX / MILLI_NANOS;

/// A conversion whose rows cannot fail.
const CONVERT: Kernel = Kernel { name: "CONVERT", run: convert, can_fail: false };

/// A conversion whose rows can fail: a CHAR that is no digit, a DATE or a
/// timestamp beyond the range of nanoseconds.
const CONVERT_FALLIBLE: Kernel = Kernel { name: "CONVERT", run: convert, can_fail: true };

/// The value NULL of the instruction's type, whatever its operand.
const NULL_OF: Kernel = Kernel { name: "NULL_OF", run: null_of, can_fail: false };

pub fn resolve(
    raw: &RawInstr,
    cx: &Context,
    conversions: &mut AcVec<Option<Conversion>>,
) -> KernelResult<Option<Op>> {
    if raw.name != "CAST" || raw.args.len() != 1 {
        return Ok(None);
    }
    let source = cx.arg_type(raw, 0)?;
    if source != raw.ty
        && conversion(source, Conversion { target: raw.ty, mode: Mode::Cast }).is_none()
    {
        return Ok(None);
    }
    convert_arg(raw, cx, 0, raw.ty, Mode::Cast, conversions)?;
    Ok(Some(Op::Forward))
}

/// The operation that converts a value of `source` as `conversion` asks, or
/// `None` when this family has no such conversion.
pub fn conversion(source: SqlType, conversion: Conversion) -> Option<Op> {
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
                return plan(source, SqlType::INT, Mode::Implicit)
                    .or((from == tag::INT).then_some(false));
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

/// `BatchPrimitiveCast.isWidening`: whether the getter of `to` reads a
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

/// `BatchPrimitiveCast.isIntegralWidening`.
fn is_integral_widening(from: u8, to: u8) -> bool {
    use tag::*;
    match to {
        SHORT => from == BYTE,
        INT => matches!(from, BYTE | SHORT),
        LONG => matches!(from, BYTE | SHORT | DATE | TIMESTAMP),
        _ => false,
    }
}

/// Whether a row of [`primitive`] from `source` to `target` can fail, as
/// `BatchPrimitiveCast.compile` wraps its kernel in `owner.fallible`.
fn primitive_can_fail(source: SqlType, target: SqlType) -> bool {
    let (from, to) = (source.tag(), target.tag());
    match (from, to) {
        (tag::TIMESTAMP, tag::TIMESTAMP) => {
            target.is_timestamp_nano() && source.is_timestamp_micro()
        }
        (tag::DATE, tag::TIMESTAMP) => target.is_timestamp_nano(),
        (tag::TIMESTAMP, tag::DATE) => false,
        // a CHAR reads as a digit, or as a BOOLEAN letter, which it may not be
        (tag::CHAR, _) => source != target && !is_generated(from, to),
        _ => false,
    }
}

/// Whether `ColumnKernels.conversion(from, to)` has a generated kernel,
/// which [`primitive`] runs before its other conversions.
fn is_generated(from: u8, to: u8) -> bool {
    use tag::*;
    matches!(
        (from, to),
        (SHORT, CHAR)
            | (INT, LONG)
            | (BYTE | SHORT | INT | LONG | DATE | TIMESTAMP, FLOAT | DOUBLE)
            | (FLOAT, DOUBLE)
    )
}

fn null_of(cx: &mut Cx, _args: &Args, out: &mut Vector) -> KernelResult<()> {
    let width = out.width();
    let null = null_bytes(cx.ty)
        .ok_or_else(|| KernelError::invalid(format!("{} has no NULL value", cx.ty)))?;
    out.set_scalar_bytes(&null[..width])
}

fn convert(cx: &mut Cx, args: &Args, out: &mut Vector) -> KernelResult<()> {
    let source = cx
        .imms
        .first()
        .map(|&code| SqlType::of(code as i32))
        .ok_or_else(|| KernelError::invalid("a conversion without its source type"))?;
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
                if from == tag::INT {
                    return map1(cx, a, out, |v: V<i32>| {
                        v.simd_eq(splat(INT_NULL)).select(splat(IPV4_NULL), v)
                    });
                }
                // read as INT first, then map NULL; only a BYTE or a SHORT
                // reads as an INT without failing or changing its bits
                return match from {
                    tag::BYTE => map1(cx, a, out, |v: V<i8>| v.cast::<i32>()),
                    tag::SHORT => map1(cx, a, out, |v: V<i16>| v.cast::<i32>()),
                    tag::CHAR => from_char::<i32>(cx, a, out, SqlType::INT),
                    _ => Err(unconverted(source, target, mode)),
                };
            }
            if from == tag::IPV4 && to == tag::INT {
                return map1(cx, a, out, |v: V<i32>| {
                    v.simd_eq(splat(IPV4_NULL)).select(splat(INT_NULL), v)
                });
            }
            primitive(cx, a, out, source, target)
        }
        Mode::Implicit | Mode::Compare => match to {
            tag::INT if from == tag::IPV4 => same::<i32>(cx, a, out),
            tag::LONG if from == tag::IPV4 => map1(cx, a, out, |v: V<i32>| v.cast::<i64>()),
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
    }
}

/// The values of `a`, unchanged.
fn same<T: Lane>(cx: &mut Cx, a: &Vector, out: &mut Vector) -> KernelResult<()> {
    map1(cx, a, out, |v: V<T>| v)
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
fn inconvertible_char(c: u16, target: SqlType) -> RowError {
    RowError {
        kind: ErrorKind::InconvertibleChar,
        a: c as i64,
        b: SqlType::CHAR.code() as i64,
        c: target.code() as i64,
    }
}

#[cold]
fn inconvertible_long(value: i64, source: SqlType, target: SqlType) -> RowError {
    RowError {
        kind: ErrorKind::InconvertibleLong,
        a: value,
        b: source.code() as i64,
        c: target.code() as i64,
    }
}

/// `Numbers.intToLong` of each lane.
#[inline(always)]
fn int_to_long(v: V<i32>) -> V<i64> {
    v.simd_eq(splat(INT_NULL))
        .cast::<i64>()
        .select(splat(LONG_NULL), v.cast::<i64>())
}

/// `Numbers.intToFloat` of each lane.
#[inline(always)]
fn int_to_float(v: V<i32>) -> V<f32> {
    v.simd_eq(splat(INT_NULL))
        .select(splat(f32::NAN), v.cast::<f32>())
}

/// `Numbers.intToDouble` of each lane.
#[inline(always)]
fn int_to_double(v: V<i32>) -> V<f64> {
    v.simd_eq(splat(INT_NULL))
        .cast::<i64>()
        .select(splat(f64::NAN), v.cast::<f64>())
}

/// `Numbers.longToFloat` of each lane.
#[inline(always)]
fn long_to_float(v: V<i64>) -> V<f32> {
    v.simd_eq(splat(LONG_NULL))
        .cast::<i32>()
        .select(splat(f32::NAN), v.cast::<f32>())
}

/// `Numbers.longToDouble` of each lane.
#[inline(always)]
fn long_to_double(v: V<i64>) -> V<f64> {
    v.simd_eq(splat(LONG_NULL))
        .select(splat(f64::NAN), v.cast::<f64>())
}

/// Each lane of `value` in `[min, max]`, and `otherwise` in the others.
#[inline(always)]
fn in_range(value: V<f64>, min: f64, max: f64, otherwise: f64) -> V<f64> {
    (value.simd_ge(splat(min)) & value.simd_le(splat(max))).select(value, splat(otherwise))
}

/// Java's `(int) double` of each lane, which the saturating cast matches,
/// NaN to 0.
#[inline(always)]
fn d2i(value: V<f64>) -> V<i32> {
    value.cast::<i32>()
}

/// Each lane of a LONG divided by `unit`, NULL staying NULL: no instruction
/// set divides vectors of LONG.
#[inline(always)]
fn long_div(v: V<i64>, unit: i64) -> V<i64> {
    per_lane1(v, |v| if v == LONG_NULL { LONG_NULL } else { v / unit })
}

/// `BatchPrimitiveCast.compile`: converts a primitive `source` to a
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
            let unit = if source.is_timestamp_nano() {
                MILLI_NANOS
            } else {
                MILLI_MICROS
            };
            return map1(cx, a, out, move |v: V<i64>| long_div(v, unit));
        }
        if to == TIMESTAMP {
            if target.is_timestamp_nano() && source.is_timestamp_micro() {
                // CommonUtils.microsToNanos: NULL stays NULL, and a value
                // whose nanoseconds overflow a LONG fails
                return try_map1(
                    cx,
                    a,
                    out,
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
                return map1(cx, a, out, |v: V<i64>| long_div(v, MICRO_NANOS));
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
        return map1(cx, a, out, |v: V<i64>| {
            v.simd_eq(splat(LONG_NULL))
                .select(v, v * splat(MILLI_MICROS))
        });
    }
    if source == target || is_integral_widening(from, to) {
        return match (from, to) {
            (BYTE, BYTE) | (BOOLEAN, BOOLEAN) => same::<u8>(cx, a, out),
            (SHORT, SHORT) | (CHAR, CHAR) => same::<u16>(cx, a, out),
            (INT, INT) | (FLOAT, FLOAT) => same::<u32>(cx, a, out),
            (BYTE, SHORT) => map1(cx, a, out, |v: V<i8>| v.cast::<i16>()),
            (BYTE, INT) => map1(cx, a, out, |v: V<i8>| v.cast::<i32>()),
            (SHORT, INT) => map1(cx, a, out, |v: V<i16>| v.cast::<i32>()),
            (BYTE, LONG) => map1(cx, a, out, |v: V<i8>| v.cast::<i64>()),
            (SHORT, LONG) => map1(cx, a, out, |v: V<i16>| v.cast::<i64>()),
            _ => same::<i64>(cx, a, out),
        };
    }
    // the generated conversions of ColumnKernels; a BYTE or a SHORT is
    // never the INT NULL
    match (from, to) {
        (SHORT, CHAR) => return map1(cx, a, out, |v: V<i16>| v.cast::<u16>()),
        (INT, LONG) => return map1(cx, a, out, int_to_long),
        (BYTE, FLOAT) => return map1(cx, a, out, |v: V<i8>| v.cast::<f32>()),
        (SHORT, FLOAT) => return map1(cx, a, out, |v: V<i16>| v.cast::<f32>()),
        (INT, FLOAT) => return map1(cx, a, out, int_to_float),
        (LONG | DATE | TIMESTAMP, FLOAT) => return map1(cx, a, out, long_to_float),
        (BYTE, DOUBLE) => return map1(cx, a, out, |v: V<i8>| v.cast::<f64>()),
        (SHORT, DOUBLE) => return map1(cx, a, out, |v: V<i16>| v.cast::<f64>()),
        (INT, DOUBLE) => return map1(cx, a, out, int_to_double),
        (LONG | DATE | TIMESTAMP, DOUBLE) => return map1(cx, a, out, long_to_double),
        (FLOAT, DOUBLE) => return map1(cx, a, out, |v: V<f32>| v.cast::<f64>()),
        _ => {}
    }
    if from == FLOAT {
        return from_floating(cx, a, out, true, to, |v: V<f32>| v.cast::<f64>());
    }
    if from == DOUBLE {
        return from_floating(cx, a, out, false, to, |v: V<f64>| v);
    }
    if from == BOOLEAN && to == CHAR {
        return map1(cx, a, out, |v: V<u8>| {
            is_true(v)
                .cast::<i16>()
                .select(splat(b'T' as u16), splat(b'F' as u16))
        });
    }
    if from == CHAR {
        if to == BOOLEAN {
            return try_map1(
                cx,
                a,
                out,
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
    // the value as the long it holds, then narrowed to the target
    match from {
        // the getter of a BOOLEAN reads only the byte 1 as true
        BOOLEAN => narrow(cx, a, out, to, |v: V<u8>| boolean(is_true(v)).cast::<i64>()),
        BYTE => narrow(cx, a, out, to, |v: V<i8>| v.cast::<i64>()),
        SHORT => narrow(cx, a, out, to, |v: V<i16>| v.cast::<i64>()),
        INT => narrow(cx, a, out, to, int_to_long),
        LONG | DATE | TIMESTAMP => narrow(cx, a, out, to, |v: V<i64>| v),
        _ => Err(unconverted(source, target, Mode::Cast)),
    }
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
        BOOLEAN => map1(cx, a, out, move |v: V<T>| {
            let x = read(v);
            boolean(x.simd_ne(splat(LONG_NULL)) & x.simd_ne(splat(0)))
        }),
        BYTE => map1(cx, a, out, move |v: V<T>| read(v).cast::<i8>()),
        SHORT => map1(cx, a, out, move |v: V<T>| read(v).cast::<i16>()),
        CHAR => map1(cx, a, out, move |v: V<T>| read(v).cast::<u16>()),
        INT => map1(cx, a, out, move |v: V<T>| {
            let x = read(v);
            x.simd_eq(splat(LONG_NULL))
                .cast::<i32>()
                .select(splat(INT_NULL), x.cast::<i32>())
        }),
        FLOAT => map1(cx, a, out, move |v: V<T>| long_to_float(read(v))),
        DOUBLE => map1(cx, a, out, move |v: V<T>| long_to_double(read(v))),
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
        |c: V<u16>| {
            // a CHAR below '0' wraps above 9
            let digit = c - splat(b'0' as u16);
            (digit.cast::<R>(), digit.simd_le(splat(9)).to_bitmask())
        },
        move |c| inconvertible_char(c, target),
    )
}

/// `BatchPrimitiveCast.fromFloating`: a FLOAT or a DOUBLE, which `read`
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
        BOOLEAN => map1(cx, a, out, move |v: V<T>| {
            let d = read(v);
            boolean(d.is_finite() & d.simd_ne(splat(0.0)))
        }),
        BYTE => map1(cx, a, out, move |v: V<T>| {
            d2i(in_range(read(v), i8::MIN as f64, i8::MAX as f64, 0.0)).cast::<i8>()
        }),
        SHORT => map1(cx, a, out, move |v: V<T>| {
            d2i(in_range(read(v), i16::MIN as f64, i16::MAX as f64, 0.0)).cast::<i16>()
        }),
        CHAR => map1(cx, a, out, move |v: V<T>| d2i(read(v)).cast::<u16>()),
        INT => {
            let max = if is_float {
                i32::MAX as f32 as f64
            } else {
                i32::MAX as f64
            };
            map1(cx, a, out, move |v: V<T>| {
                d2i(in_range(read(v), i32::MIN as f64, max, INT_NULL as f64))
            })
        }
        FLOAT => map1(cx, a, out, move |v: V<T>| {
            in_range(read(v), -(f32::MAX as f64), f32::MAX as f64, f64::NAN).cast::<f32>()
        }),
        DOUBLE => map1(cx, a, out, read),
        LONG | DATE | TIMESTAMP => map1(cx, a, out, move |v: V<T>| {
            in_range(read(v), i64::MIN as f64, i64::MAX as f64, LONG_NULL as f64).cast::<i64>()
        }),
        _ => Err(KernelError::invalid(format!(
            "no conversion of a floating value to tag {to}"
        ))),
    }
}
