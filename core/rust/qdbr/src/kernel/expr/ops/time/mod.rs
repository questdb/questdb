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

//! The operations over time: TIMESTAMP in microseconds, TIMESTAMP_NS in
//! nanoseconds, DATE in milliseconds and the intervals of either timestamp.
//!
//! An operation reads a timestamp through the getter of its own precision
//! ([`timestamp_arg`]), as Java's functions do:
//! text as nanoseconds, a DATE or a number as microseconds. Its kernels are
//! generic over that precision ([`calendar::Unit`]).
//!
//! Every submodule but [`calendar`] is a family of its own.

pub(super) mod arith;
pub(super) mod formats;
pub(super) mod intervals;
pub(super) mod parts;
pub(super) mod texts;
pub(super) mod ticks;
pub(super) mod truncate;
pub(super) mod zones;

pub(super) mod calendar;
pub(super) mod literal;
pub(in crate::kernel::expr) mod locale;
mod number;
mod parse;
mod pattern;
mod print;
mod rows;
pub(super) mod scalar;
mod zone;

use crate::allocator::AcVec;
use crate::kernel::error::{KernelError, KernelResult};
use crate::kernel::expr::ops::convert_arg;
use crate::kernel::expr::ops::kernels::splat;
use crate::kernel::expr::ops::time::pattern::Precision;
use crate::kernel::expr::program::{Context, RawInstr};
use crate::kernel::expr::registry::{Args, Conversion, Mode, Op};
use crate::kernel::expr::types::{tag, SqlType};
use crate::kernel::expr::view::{Utf16, Utf8, View};

/// `ColumnType.getImplicitTimestampType`: the timestamp type an operation
/// reads a value of `ty` as.
fn implicit_timestamp_type(ty: SqlType) -> SqlType {
    ty.timestamp_type()
        .higher_precision(SqlType::TIMESTAMP_MICRO)
}

/// Reads argument `index` as a timestamp, and returns the type it has then.
fn timestamp_arg(
    raw: &RawInstr,
    cx: &Context,
    index: usize,
    conversions: &mut AcVec<Option<Conversion>>,
) -> KernelResult<SqlType> {
    let ty = implicit_timestamp_type(cx.arg_type(raw, index)?);
    convert_arg(raw, cx, index, ty, Mode::Implicit, conversions)?;
    Ok(ty)
}

/// The precision of the values of a DATE or a timestamp.
fn precision_of(ty: SqlType) -> Precision {
    if ty.tag() == tag::DATE {
        Precision::Millis
    } else if ty.is_timestamp_nano() {
        Precision::Nanos
    } else {
        Precision::Micros
    }
}

/// The type of the bounds of an interval; `None` for an interval of numbers,
/// `INTERVAL_RAW`.
fn bound_type(ty: SqlType) -> Option<SqlType> {
    match ty.code() >> 8 {
        INTERVAL_MICRO => Some(SqlType::TIMESTAMP_MICRO),
        INTERVAL_NANO => Some(SqlType::TIMESTAMP_NANO),
        _ => None,
    }
}

/// What `ColumnType.INTERVAL_TIMESTAMP_MICRO` and `INTERVAL_TIMESTAMP_NANO`
/// hold above the tag.
const INTERVAL_MICRO: i32 = 1 << 9;
const INTERVAL_NANO: i32 = 1 << 10;

/// Whether argument `index` is a constant of the program.
fn is_constant(raw: &RawInstr, cx: &Context, index: usize) -> KernelResult<bool> {
    let arg = cx.arg(raw, index)?;
    Ok(arg.is_leaf() && matches!(arg.op, Op::Constant { .. } | Op::Fixed { .. }))
}

/// Immediate `index` of an instruction, which holds the types its overload
/// declares for its arguments first.
fn imm(imms: &[i64], index: usize) -> KernelResult<i64> {
    imms.get(index)
        .copied()
        .ok_or_else(|| KernelError::invalid(format!("no immediate {index}")))
}

/// The text of argument `index`, when it is a constant of the program that is
/// not NULL. A CHAR is the text of its character.
fn constant_text(raw: &RawInstr, cx: &Context, index: usize) -> KernelResult<Option<String>> {
    let arg = cx.arg(raw, index)?;
    Ok(match arg.op {
        Op::Fixed { value } if arg.is_leaf() && arg.ty.is_text() => {
            let word = |at: usize| u64::from_le_bytes(value.as_chunks().0[at]);
            let [view, ..] = View::of_words(splat(word(0)), splat(word(1)));
            // SAFETY: a constant points into the pool of the program, which
            // outlives the resolution.
            unsafe { text_of(view, arg.ty) }
        }
        Op::Constant { offset } if arg.ty == SqlType::CHAR => {
            let unit = cx
                .pool()
                .get(offset as usize..)
                .and_then(|at| at.first_chunk());
            unit.and_then(|&unit| char_text(u16::from_le_bytes(unit)))
        }
        _ => None,
    })
}

/// The text of argument `index` of a setup, unless it is NULL.
fn setup_text(args: &Args, index: usize) -> KernelResult<Option<String>> {
    let (arg, ty) = (args.get(index)?, args.ty(index)?);
    Ok(match ty.tag() {
        // SAFETY: the preparation evaluated the argument, whose type is `ty`.
        tag::STRING | tag::VARCHAR => unsafe { text_of(arg.first::<View>()?, ty) },
        tag::CHAR => char_text(arg.first::<u16>()?),
        tag::NULL => None,
        _ => return Err(KernelError::invalid(format!("no text [type={ty}]"))),
    })
}

fn char_text(unit: u16) -> Option<String> {
    (unit != 0).then(|| String::from_utf16_lossy(&[unit]))
}

/// The text of `view`, unless it is NULL.
///
/// # Safety
/// As for [`View::units`], for a text of the type `ty`.
unsafe fn text_of(view: View, ty: SqlType) -> Option<String> {
    if view.is_null() {
        None
    } else if ty.tag() == tag::VARCHAR {
        // SAFETY: forwarded to the caller.
        let units = unsafe { view.units::<Utf8>() };
        Some(String::from_utf8_lossy(units).into_owned())
    } else {
        // SAFETY: forwarded to the caller.
        let units = unsafe { view.units::<Utf16>() };
        let units = units.iter().map(|unit| u16::from_le_bytes(*unit));
        let chars = char::decode_utf16(units);
        Some(
            chars
                .map(|c| c.unwrap_or(char::REPLACEMENT_CHARACTER))
                .collect(),
        )
    }
}
