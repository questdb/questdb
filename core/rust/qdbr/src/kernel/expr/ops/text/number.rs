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

//! Between text and the numbers, BOOLEAN and CHAR.
//!
//! A number becomes text by a cast alone. Text becomes a
//! number in one of three ways, which read the same numbers for the most part
//! and differ in what a text that is none becomes:
//! - a cast gives NULL, or 0 for a type without
//!   NULL. It reads a BYTE and a SHORT as the low bits of an INT, and a CHAR as
//!   the first character;
//! - an operand of another type fails the row,
//!   but for a SYMBOL that a CHAR reads: it gives its first character, as in a
//!   cast;
//! - `PolicyTextFunctionFactory` reads as an operand does and gives NULL as a
//!   cast does.

use crate::allocator::{AcVec, QdbAllocator};
use crate::kernel::error::{KernelError, KernelResult};
use crate::kernel::expr::errors::{ErrorKind, Fault, RowError};
use crate::kernel::expr::ops::digits::Float;
use crate::kernel::expr::ops::kernels::{boolean, map1, rows, splat, V};
use crate::kernel::expr::ops::text::format::{float, integer, Number};
use crate::kernel::expr::ops::text::kernels::compute;
use crate::kernel::expr::ops::text::parse;
use crate::kernel::expr::ops::text::units::{Ascii, Units};
use crate::kernel::expr::ops::text::{is_constant, reads_as_text, text_arg};
use crate::kernel::expr::ops::{convert_arg, Family};
use crate::kernel::expr::prepared::{Prepared, PreparedKernel, Preparer, SetupArgs};
use crate::kernel::expr::program::{flags, Context, RawInstr};
use crate::kernel::expr::registry::{Args, Conversion, Cx, Kernel, KernelFn, Mode, Op};
use crate::kernel::expr::types::{nulls, tag, SqlType};
use crate::kernel::expr::vector::{Value, Vector};
use crate::kernel::expr::view::{Utf16, Utf8, View};
use std::simd::cmp::SimdPartialEq;

/// `PGOids.PG_CLASS_OID` and `PGOids.PG_NAMESPACE_OID`.
const PG_CLASS_OID: i32 = 1_259;
const PG_NAMESPACE_OID: i32 = 2_615;

pub(in crate::kernel::expr::ops) const FAMILY: Family =
    Family::new(resolve).with_conversions(conversion);

fn resolve(
    raw: &RawInstr,
    cx: &Context,
    conversions: &mut AcVec<Option<Conversion>>,
) -> KernelResult<Option<Op>> {
    match (raw.name, raw.args.len()) {
        ("EQ_INT_STR", 2) if raw.ty.tag() == tag::BOOLEAN => equal_int_text(raw, cx, conversions),
        ("CAST_REGCLASS", 1) if raw.ty.tag() == tag::INT => {
            Ok(text_arg(raw, cx, 0, SqlType::STRING, conversions)?
                .then_some(Op::Kernel(Kernel::new("CAST_REGCLASS", class_oid, false))))
        }
        ("POLICY_TEXT", 1) if is_number(raw.ty) => {
            // a CHAR reads as the STRING of it
            let source = cx.arg_type(raw, 0)?;
            let encoding = if source == SqlType::VARCHAR {
                source
            } else {
                SqlType::STRING
            };
            if !text_arg(raw, cx, 0, encoding, conversions)? {
                return Ok(None);
            }
            let run: KernelFn = if encoding == SqlType::VARCHAR {
                parse_leniently::<Utf8>
            } else {
                parse_leniently::<Utf16>
            };
            Ok(Some(Op::Kernel(Kernel::new("POLICY_TEXT", run, false))))
        }
        _ => Ok(None),
    }
}

/// Whether a text reads as a value of type `ty` in every [`Mode`].
fn is_number(ty: SqlType) -> bool {
    use tag::*;
    matches!(ty.tag(), BYTE | SHORT | CHAR | INT | LONG | FLOAT | DOUBLE)
}

fn conversion(source: SqlType, conversion: Conversion) -> Option<Op> {
    let Conversion { target, mode } = conversion;
    if matches!(target.tag(), tag::STRING | tag::VARCHAR) && mode == Mode::Cast {
        let run = if target.tag() == tag::STRING {
            number_to_text::<Utf16>(source)
        } else {
            number_to_text::<Utf8>(source)
        }?;
        return Some(Op::Kernel(Kernel::new("NUMBER_TO_TEXT", run, false)));
    }
    let is_utf8 = match source.tag() {
        tag::VARCHAR => true,
        tag::STRING => false,
        _ => return None,
    };
    let (run, can_fail): (KernelFn, _) = match (mode, is_utf8) {
        (Mode::Cast, _) if !is_number(target) && target.tag() != tag::BOOLEAN => return None,
        (Mode::Cast, true) => (cast::<Utf8>, false),
        (Mode::Cast, false) => (cast::<Utf16>, false),
        (Mode::Implicit | Mode::Compare, _) if !is_number(target) => return None,
        (Mode::Implicit | Mode::Compare, true) => (parse_strictly::<Utf8>, true),
        (Mode::Implicit | Mode::Compare, false) => (parse_strictly::<Utf16>, true),
        (Mode::Candidate | Mode::CompareOnce, _) => return None,
    };
    Some(Op::Kernel(Kernel::new("TEXT_TO_NUMBER", run, can_fail)))
}

/// An encoding a text converts to a number from.
trait Source: Units {
    /// `SqlUtil.parseStrAsChar` and `SqlUtil.parseVarcharAsChar`: the only
    /// character, or 0 for the empty text.
    fn single_char(text: &[Self::Unit]) -> Option<u16>;

    /// The first unit of the text in UTF-16, or 0 for a text that has none or
    /// starts with no character. What follows it does not matter.
    fn first_char(text: &[Self::Unit]) -> u16;
}

impl Source for Utf16 {
    #[inline(always)]
    fn single_char(text: &[[u8; 2]]) -> Option<u16> {
        match text {
            [] => Some(0),
            [unit] => Some(u16::from_le_bytes(*unit)),
            _ => None,
        }
    }

    #[inline(always)]
    fn first_char(text: &[[u8; 2]]) -> u16 {
        text.first().map_or(0, |&unit| u16::from_le_bytes(unit))
    }
}

impl Source for Utf8 {
    #[inline(always)]
    fn single_char(text: &[u8]) -> Option<u16> {
        match text {
            [] => Some(0),
            [byte] if byte.is_ascii() => Some(*byte as u16),
            // a pair of units is no character
            _ => {
                let mut chars = std::str::from_utf8(text).ok()?.chars();
                let first = u16::try_from(chars.next()? as u32).ok()?;
                chars.next().is_none().then_some(first)
            }
        }
    }

    #[inline(always)]
    fn first_char(text: &[u8]) -> u16 {
        // no character is longer
        let head = text.get(..4).unwrap_or(text);
        head.utf8_chunks()
            .next()
            .and_then(|chunk| chunk.valid().encode_utf16().next())
            .unwrap_or(0)
    }
}

/// Computes a value from the text of each selected row, `null` for a NULL.
#[inline(always)]
fn read<E: Units, T: Value>(
    cx: &mut Cx,
    args: &Args,
    out: &mut Vector,
    null: T,
    f: impl Fn(&[E::Unit], View) -> Result<T, RowError>,
) -> KernelResult<()> {
    let a = args.get(0)?;
    let texts = a.per_row::<View>(cx.rows)?;
    rows(
        cx,
        out,
        a.is_scalar(),
        #[inline(always)]
        |row| {
            let text = texts.at(row);
            if text.is_null() {
                return Ok(null);
            }
            // SAFETY: `rows` asks for selected rows, and the operand holds
            // texts of the encoding.
            f(unsafe { text.units::<E>() }, text)
        },
    )
}

/// Reads a text as a value, whose type the parse `f` tells, or as `null`.
#[inline(always)]
fn read_or<E: Units, T: Value>(
    cx: &mut Cx,
    args: &Args,
    out: &mut Vector,
    null: T,
    f: impl Fn(&[E::Unit]) -> Option<T>,
) -> KernelResult<()> {
    read::<E, T>(
        cx,
        args,
        out,
        null,
        #[inline(always)]
        |text, _| Ok(f(text).unwrap_or(null)),
    )
}

/// Reads a text as a value, or fails the row.
#[inline(always)]
fn read_or_fail<E: Units, T: Value>(
    cx: &mut Cx,
    args: &Args,
    out: &mut Vector,
    null: T,
    f: impl Fn(&[E::Unit]) -> Option<T>,
) -> KernelResult<()> {
    let target = cx.ty;
    read::<E, T>(
        cx,
        args,
        out,
        null,
        #[inline(always)]
        |text, view| f(text).ok_or_else(|| inconvertible_text(view, E::TYPE, E::TYPE, target, 0)),
    )
}

/// The failure of a text in the encoding of the type `encoding`, which a value
/// of type `source` reads as, to convert to `target`; `position` is that of the
/// text in the query, or 0 where Java tells none.
#[cold]
pub fn inconvertible_text(
    text: View,
    encoding: SqlType,
    source: SqlType,
    target: SqlType,
    position: i64,
) -> RowError {
    let types = source.code() as u32 as i64 | (target.code() as i64) << 32;
    // SAFETY: a row's view points at its text for as long as the evaluation.
    let text = unsafe { text.bytes(encoding) };
    RowError::of_text(
        ErrorKind::InconvertibleText,
        text,
        encoding,
        types,
        position,
    )
}

/// A cast.
fn cast<E: Source>(cx: &mut Cx, args: &Args, out: &mut Vector) -> KernelResult<()> {
    match cx.ty.tag() {
        tag::BOOLEAN => read_or::<E, u8>(cx, args, out, 0, |text| {
            Some(parse::is_true::<E>(text) as u8)
        }),
        // the low bits of an INT, whose NULL has none
        tag::BYTE => read_or::<E, i8>(cx, args, out, 0, |text| {
            parse::int::<E>(text).map(|value| value as i8)
        }),
        tag::SHORT => read_or::<E, i16>(cx, args, out, 0, |text| {
            parse::int::<E>(text).map(|value| value as i16)
        }),
        tag::CHAR => read_or::<E, u16>(cx, args, out, 0, |text| Some(E::first_char(text))),
        _ => parse_leniently::<E>(cx, args, out),
    }
}

/// The text of an expiry policy, `PolicyTextFunctionFactory`.
fn parse_leniently<E: Source>(cx: &mut Cx, args: &Args, out: &mut Vector) -> KernelResult<()> {
    match cx.ty.tag() {
        tag::BYTE => read_or::<E, i8>(cx, args, out, 0, byte::<E>),
        tag::SHORT => read_or::<E, i16>(cx, args, out, 0, parse::short::<E>),
        tag::CHAR => read_or::<E, u16>(cx, args, out, 0, E::single_char),
        tag::INT => read_or::<E, i32>(cx, args, out, nulls::INT, parse::int::<E>),
        tag::LONG => read_or::<E, i64>(cx, args, out, nulls::LONG, parse::long::<E>),
        tag::FLOAT => read_or::<E, f32>(cx, args, out, f32::NAN, parse::float::<E, f32>),
        tag::DOUBLE => read_or::<E, f64>(cx, args, out, f64::NAN, parse::float::<E, f64>),
        _ => Err(no_number(cx.ty)),
    }
}

/// An operand of another type.
fn parse_strictly<E: Source>(cx: &mut Cx, args: &Args, out: &mut Vector) -> KernelResult<()> {
    match cx.ty.tag() {
        tag::BYTE => read_or_fail::<E, i8>(cx, args, out, 0, byte::<E>),
        tag::SHORT => read_or_fail::<E, i16>(cx, args, out, 0, parse::short::<E>),
        // `SqlUtil.implicitCastSymbolAsChar`
        tag::CHAR if cx.source_type()? == SqlType::SYMBOL => {
            read_or::<E, u16>(cx, args, out, 0, |text| Some(E::first_char(text)))
        }
        tag::CHAR => read_or_fail::<E, u16>(cx, args, out, 0, E::single_char),
        tag::INT => read_or_fail::<E, i32>(cx, args, out, nulls::INT, parse::int::<E>),
        tag::LONG => read_or_fail::<E, i64>(cx, args, out, nulls::LONG, parse::long::<E>),
        tag::FLOAT => read_or_fail::<E, f32>(cx, args, out, f32::NAN, parse::float::<E, f32>),
        tag::DOUBLE => read_or_fail::<E, f64>(cx, args, out, f64::NAN, parse::float::<E, f64>),
        _ => Err(no_number(cx.ty)),
    }
}

fn no_number(ty: SqlType) -> KernelError {
    KernelError::invalid(format!("no text reads as a {ty}"))
}

/// `SqlUtil.parseStrAsByte`.
#[inline(always)]
fn byte<E: Units>(text: &[E::Unit]) -> Option<i8> {
    parse::int::<E>(text).and_then(|value| i8::try_from(value).ok())
}

/// The kernel that prints a value of type `source`, or `None` when it is no
/// number.
fn number_to_text<E: Units>(source: SqlType) -> Option<KernelFn> {
    Some(match source.tag() {
        tag::BOOLEAN => {
            |cx, args, out| print::<E, u8, 8>(cx, args, out, |value| Some(boolean_text(value != 0)))
        }
        tag::BYTE => {
            |cx, args, out| print::<E, i8, _>(cx, args, out, |value| Some(integer(value as i64)))
        }
        tag::SHORT => {
            |cx, args, out| print::<E, i16, _>(cx, args, out, |value| Some(integer(value as i64)))
        }
        tag::INT => |cx, args, out| {
            print::<E, i32, _>(cx, args, out, |value| {
                (value != nulls::INT).then(|| integer(value as i64))
            })
        },
        tag::LONG => |cx, args, out| {
            print::<E, i64, _>(cx, args, out, |value| {
                (value != nulls::LONG).then(|| integer(value))
            })
        },
        tag::FLOAT => |cx, args, out| {
            print::<E, f32, _>(cx, args, out, |value| {
                finite_text(value, value.is_sign_negative())
            })
        },
        tag::DOUBLE => |cx, args, out| {
            print::<E, f64, _>(cx, args, out, |value| {
                finite_text(value, value.is_sign_negative())
            })
        },
        _ => return None,
    })
}

/// The text of a FLOAT or a DOUBLE; neither an infinity nor NaN has one.
#[inline(always)]
fn finite_text<F: Float>(value: F, is_negative: bool) -> Option<Number> {
    let infinity = (F::INFINITY as u64) << F::FRACTION_BITS;
    (value.magnitude_bits() < infinity).then(|| float(value, is_negative))
}

pub fn boolean_text(value: bool) -> Ascii<8> {
    if value {
        Ascii { bytes: *b"true\0\0\0\0", len: 4 }
    } else {
        Ascii { bytes: *b"false\0\0\0", len: 5 }
    }
}

/// Prints the value of each selected row, NULL where it has no text.
#[inline(always)]
fn print<E: Units, T: Value, const N: usize>(
    cx: &mut Cx,
    args: &Args,
    out: &mut Vector,
    f: impl Fn(T) -> Option<Ascii<N>>,
) -> KernelResult<()> {
    let a = args.get(0)?;
    let values = a.per_row::<T>(cx.rows)?;
    compute(
        cx,
        a.is_scalar(),
        out,
        #[inline(always)]
        |row, arena| {
            Ok(match f(values.at(row)) {
                Some(text) => text.store::<E>(arena)?,
                None => View::NULL,
            })
        },
    )
}

/// `CastStrToRegClassFunctionFactory.classOid`: the object of each catalogue
/// table a client asks for by name.
fn class_oid(cx: &mut Cx, args: &Args, out: &mut Vector) -> KernelResult<()> {
    read_or::<Utf16, i32>(cx, args, out, nulls::INT, |text| {
        let is_name = |name: &[u8]| {
            text.len() == name.len()
                && text
                    .iter()
                    .zip(name)
                    .all(|(&unit, &byte)| unit == [byte, 0])
        };
        if is_name(b"pg_namespace") {
            Some(PG_NAMESPACE_OID)
        } else if is_name(b"pg_class") {
            Some(PG_CLASS_OID)
        } else {
            None
        }
    })
}

/// An INT compares with the number a constant text spells. When the text spells
/// none, no INT equals it, and nothing reads the INT.
fn equal_int_text(
    raw: &RawInstr,
    cx: &Context,
    conversions: &mut AcVec<Option<Conversion>>,
) -> KernelResult<Option<Op>> {
    if !is_constant(raw, cx, 1)? || !reads_as_text(cx.arg_type(raw, 1)?) {
        return Ok(None);
    }
    let text = cx.arg(raw, 1)?;
    let is_number = match text.op {
        // a CHAR, whose 0 is NULL, or the bare NULL
        Op::Constant { offset } => {
            let at = offset as usize;
            text.ty.tag() == tag::NULL
                || matches!(cx.pool().get(at..at + 2), Some(&[b'0'..=b'9' | 0, 0]))
        }
        Op::Fixed { value } => int_of(View::of_value_bytes(&value), text.ty).is_some(),
        _ => return Ok(None),
    };
    if !is_number {
        let mut value = [0; 32];
        value[0] = (raw.flags & flags::NEGATED != 0) as u8;
        return Ok(Some(Op::Fixed { value }));
    }
    convert_arg(raw, cx, 0, SqlType::INT, Mode::Compare, conversions)?;
    text_arg(raw, cx, 1, SqlType::STRING, conversions)?;
    Ok(Some(Op::Prepared(Preparer {
        name: "EQ_INT_STR",
        prepare: |cx, args| {
            let text = args.get(1)?.first::<View>()?;
            // the resolution read it
            let value = int_of(text, SqlType::STRING)
                .ok_or_else(|| Fault::Kernel(KernelError::invalid("a text that spells no INT")))?;
            let is_negated = cx.flags & flags::NEGATED != 0;
            Ok(Prepared::new(EqualInt { value, is_negated }, cx.allocator)?)
        },
        setup: SetupArgs::at(1),
        can_fail: false,
    })))
}

/// The INT a constant text spells; NULL spells NULL.
fn int_of(text: View, ty: SqlType) -> Option<i32> {
    if text.is_null() {
        return Some(nulls::INT);
    }
    // SAFETY: the text of a constant lies in the pool of the program, or in a
    // vector of the preparation, which the caller reads it for.
    unsafe {
        if ty.tag() == tag::VARCHAR {
            parse::int::<Utf8>(text.units::<Utf8>())
        } else {
            parse::int::<Utf16>(text.units::<Utf16>())
        }
    }
}

struct EqualInt {
    value: i32,
    is_negated: bool,
}

impl PreparedKernel for EqualInt {
    type Scratch = ();

    fn scratch(&self, _: &QdbAllocator) -> KernelResult<()> {
        Ok(())
    }

    fn run(&self, cx: &mut Cx, args: &Args, (): &mut (), out: &mut Vector) -> KernelResult<()> {
        let (value, a) = (self.value, args.get(0)?);
        if self.is_negated {
            map1(cx, a, out, |v: V<i32>| boolean(v.simd_ne(splat(value))))
        } else {
            map1(cx, a, out, |v: V<i32>| boolean(v.simd_eq(splat(value))))
        }
    }
}
