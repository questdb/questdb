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

//! LEFT, RIGHT and SUBSTRING. A slice is a view into the
//! text it is taken from, so no kernel copies a character.

use crate::allocator::AcVec;
use crate::kernel::error::KernelResult;
use crate::kernel::expr::errors::{ErrorKind, Fault, RowError};
use crate::kernel::expr::ops::text::kernels::compute;
use crate::kernel::expr::ops::text::utf::{char_offset, count_chars, is_utf8};
use crate::kernel::expr::ops::text::{is_constant, text_arg};
use crate::kernel::expr::ops::{convert_arg, Family};
use crate::kernel::expr::program::{Context, RawInstr};
use crate::kernel::expr::registry::{Args, Conversion, Cx, Kernel, Mode, Op};
use crate::kernel::expr::rows::keep_present;
use crate::kernel::expr::types::{nulls, tag, SqlType};
use crate::kernel::expr::vector::Vector;
use crate::kernel::expr::view::{Utf16, Utf8, View};

const INT_NULL: i32 = nulls::INT;

pub(in crate::kernel::expr::ops) const FAMILY: Family = Family::new(resolve);

fn resolve(
    raw: &RawInstr,
    cx: &Context,
    conversions: &mut AcVec<Option<Conversion>>,
) -> KernelResult<Option<Op>> {
    let op = match (raw.name, raw.ty.tag(), raw.args.len()) {
        ("LEFT", tag::STRING, 2) => Op::Kernel(Kernel::new("LEFT_STR", end_utf16::<true>, false)),
        ("RIGHT", tag::STRING, 2) => {
            Op::Kernel(Kernel::new("RIGHT_STR", end_utf16::<false>, false))
        }
        ("LEFT", tag::VARCHAR, 2) => {
            Op::Kernel(Kernel::new("LEFT_VARCHAR", end_utf8::<true>, false))
        }
        ("RIGHT", tag::VARCHAR, 2) => {
            Op::Kernel(Kernel::new("RIGHT_VARCHAR", end_utf8::<false>, false))
        }
        ("SUBSTRING", tag::STRING, 2) => {
            Op::Kernel(Kernel::new("SUBSTRING_FROM", substring_from, false))
        }
        ("SUBSTRING", tag::STRING, 3) => {
            let is_constant = is_constant(raw, cx, 1)? && is_constant(raw, cx, 2)?;
            Op::Guarded {
                kernel: if is_constant {
                    Kernel::new("SUBSTRING", substring::<true>, true)
                } else {
                    Kernel::new("SUBSTRING", substring::<false>, true)
                },
                // Java reads the start and the length of a text that is not
                // NULL
                first: 0,
                // every text type has one NULL
                guard: keep_present::<{ SqlType::STRING.code() }>,
            }
        }
        _ => return Ok(None),
    };
    if !text_arg(raw, cx, 0, raw.ty, conversions)? {
        return Ok(None);
    }
    for index in 1..raw.args.len() {
        convert_arg(raw, cx, index, SqlType::INT, Mode::Implicit, conversions)?;
    }
    Ok(Some(op))
}

/// `Chars.sliceLength`: the characters LEFT and RIGHT take of `length`, all
/// but the last, or first, `-count` when the count is negative.
#[inline(always)]
fn slice_length(length: usize, count: i32) -> usize {
    if count >= 0 {
        length.min(count as usize)
    } else {
        length.saturating_sub(count.unsigned_abs() as usize)
    }
}

/// LEFT, or RIGHT, of a STRING.
fn end_utf16<const LEFT: bool>(cx: &mut Cx, args: &Args, out: &mut Vector) -> KernelResult<()> {
    let (a, b) = (args.get(0)?, args.get(1)?);
    let (texts, counts) = (a.per_row::<View>(cx.rows)?, b.per_row::<i32>(cx.rows)?);
    compute(
        cx,
        a.is_scalar() && b.is_scalar(),
        out,
        #[inline(always)]
        |row, _| {
            let (text, count) = (texts.at(row), counts.at(row));
            if text.is_null() || count == INT_NULL {
                return Ok(View::NULL);
            }
            let taken = slice_length(text.len(), count);
            if LEFT {
                return Ok(text.first::<Utf16>(taken));
            }
            // SAFETY: `compute` asks for selected rows, and the program converted
            // the operand to STRING.
            let units = unsafe { text.units::<Utf16>() };
            Ok(View::text::<Utf16>(
                &units[units.len() - taken..],
                text.is_ascii(),
            )?)
        },
    )
}

/// LEFT, or RIGHT, of a VARCHAR, by characters: NULL when the text is no
/// UTF-8.
fn end_utf8<const LEFT: bool>(cx: &mut Cx, args: &Args, out: &mut Vector) -> KernelResult<()> {
    let (a, b) = (args.get(0)?, args.get(1)?);
    let (texts, counts) = (a.per_row::<View>(cx.rows)?, b.per_row::<i32>(cx.rows)?);
    compute(
        cx,
        a.is_scalar() && b.is_scalar(),
        out,
        #[inline(always)]
        |row, _| {
            let (text, count) = (texts.at(row), counts.at(row));
            if text.is_null() || count == INT_NULL {
                return Ok(View::NULL);
            }
            // SAFETY: as in `end_utf16`, for VARCHAR.
            let bytes = unsafe { text.units::<Utf8>() };
            let cut = if text.is_ascii() || bytes.is_ascii() {
                let taken = slice_length(bytes.len(), count);
                if LEFT {
                    taken
                } else {
                    bytes.len() - taken
                }
            } else {
                if !is_utf8(bytes) {
                    return Ok(View::NULL);
                }
                cut_chars(bytes, count, LEFT)
            };
            if LEFT {
                return Ok(text.first::<Utf8>(cut));
            }
            Ok(View::text::<Utf8>(&bytes[cut..], text.is_ascii())?)
        },
    )
}

/// The offset where LEFT ends, or RIGHT starts, in `text`, valid UTF-8.
#[inline(always)]
fn cut_chars(text: &[u8], count: i32, is_left: bool) -> usize {
    let counted = count.unsigned_abs() as usize;
    char_offset(
        text,
        if (count >= 0) == is_left {
            // a number of characters from the start
            counted
        } else {
            // all but a number of characters from the end
            count_chars(text).saturating_sub(counted)
        },
    )
}

/// `SubStringFromFunctionFactory.slice`: the characters from `start` on, which
/// counts from 1.
fn substring_from(cx: &mut Cx, args: &Args, out: &mut Vector) -> KernelResult<()> {
    let (a, b) = (args.get(0)?, args.get(1)?);
    let (texts, starts) = (a.per_row::<View>(cx.rows)?, b.per_row::<i32>(cx.rows)?);
    compute(
        cx,
        a.is_scalar() && b.is_scalar(),
        out,
        #[inline(always)]
        |row, _| {
            let (text, start) = (texts.at(row), starts.at(row));
            if text.is_null() || start == INT_NULL {
                return Ok(View::NULL);
            }
            between(text, start, i32::MAX)
        },
    )
}

/// `SubStringFunctionFactory.slice`. With `CONSTANT`, the start and the length
/// are constants, and a slice that ends before the text starts is NULL rather
/// than empty.
fn substring<const CONSTANT: bool>(cx: &mut Cx, args: &Args, out: &mut Vector) -> KernelResult<()> {
    let (a, b, c) = (args.get(0)?, args.get(1)?, args.get(2)?);
    let texts = a.per_row::<View>(cx.rows)?;
    let is_shared = a.is_scalar() && b.is_scalar() && c.is_scalar();
    let (starts, lengths) = (b.per_row::<i32>(cx.rows)?, c.per_row::<i32>(cx.rows)?);
    compute(
        cx,
        is_shared,
        out,
        #[inline(always)]
        |row, _| {
            let text = texts.at(row);
            if text.is_null() {
                return Ok(View::NULL);
            }
            let (start, length) = (starts.at(row), lengths.at(row));
            if CONSTANT && start.wrapping_add(length) < 1 || start == INT_NULL || length == INT_NULL
            {
                return Ok(View::NULL);
            }
            if length < 0 {
                return Err(RowError::new(ErrorKind::NegativeSubstringLength, []).into());
            }
            let end = start.wrapping_add(length).wrapping_sub(1);
            between(text, start, if length > 0 { end } else { 0 })
        },
    )
}

/// The characters of `text` from `start`, which counts from 1, up to `end`.
#[inline(always)]
fn between(text: View, start: i32, end: i32) -> Result<View, Fault> {
    // SAFETY: as in `end_utf16`; the callers pass the text of the row.
    let units = unsafe { text.units::<Utf16>() };
    let start = start.wrapping_sub(1).max(0) as usize;
    let end = units.len().min(end.max(0) as usize);
    // an empty slice needs no address
    let units = units.get(start..end).unwrap_or_default();
    Ok(View::text::<Utf16>(units, text.is_ascii())?)
}
