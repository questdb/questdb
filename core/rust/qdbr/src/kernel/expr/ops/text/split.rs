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

//! SPLIT_PART, one of the fields a delimiter separates in a
//! text, a slice of it. Field 1 is the first, and field -1 the last.
//!
//! The field is the same for every row but where the delimiter is a constant
//! CHAR, the only case Java reads it from a row in. A field that is the same
//! for all prepares the kernel, which also tells a field 0 before a row runs.

use crate::allocator::{AcVec, QdbAllocator};
use crate::kernel::error::KernelResult;
use crate::kernel::expr::errors::{ErrorKind, Fault, RowError};
use crate::kernel::expr::ops::text::find::{rfind, Places};
use crate::kernel::expr::ops::text::kernels::compute;
use crate::kernel::expr::ops::text::units::Units;
use crate::kernel::expr::ops::text::{is_null_constant, text_arg};
use crate::kernel::expr::ops::{convert_arg, Family};
use crate::kernel::expr::prepared::{Prepared, PreparedKernel, Preparer, SetupArgs, SetupCx};
use crate::kernel::expr::program::{Context, RawInstr};
use crate::kernel::expr::registry::{declared_type, Args, Conversion, Cx, Mode, Op, Scope};
use crate::kernel::expr::types::{nulls, tag, SqlType};
use crate::kernel::expr::vector::Vector;
use crate::kernel::expr::view::{Utf16, Utf8, View};
use std::ops::Range;

const INT_NULL: i32 = nulls::INT;

pub(in crate::kernel::expr::ops) const FAMILY: Family = Family::new(resolve);

fn resolve(
    raw: &RawInstr,
    cx: &Context,
    conversions: &mut AcVec<Option<Conversion>>,
) -> KernelResult<Option<Op>> {
    if raw.name != "SPLIT_PART" || raw.args.len() != 3 {
        return Ok(None);
    }
    // the binder takes no field that differs by row
    if !matches!(raw.ty.tag(), tag::STRING | tag::VARCHAR) || cx.arg(raw, 2)?.scope == Scope::Row {
        return Ok(None);
    }
    // Java returns NULL without a look at the other operands
    let is_null_char = declared_type(raw, 1)?.tag() == tag::CHAR && is_null_constant(raw, cx, 1)?;
    if is_null_char || is_null_constant(raw, cx, 2)? {
        return Ok(Some(Op::Fixed { value: View::NULL.to_value_bytes() }));
    }
    // a CHAR delimiter reads as the text of it, and 0 as NULL
    if !text_arg(raw, cx, 0, raw.ty, conversions)? || !text_arg(raw, cx, 1, raw.ty, conversions)? {
        return Ok(None);
    }
    convert_arg(raw, cx, 2, SqlType::INT, Mode::Implicit, conversions)?;
    Ok(Some(Op::Prepared(Preparer {
        name: "SPLIT_PART",
        prepare,
        setup: SetupArgs::at(2),
        can_fail: false,
    })))
}

/// The position of the field in the query is the first immediate after the
/// declared types.
fn prepare(cx: &SetupCx, args: &Args) -> Result<Prepared, Fault> {
    let index = args.get(2)?.first::<i32>()?;
    if index == 0 {
        let position = cx.imms.get(args.len()).copied().unwrap_or(0);
        return Err(RowError::new(ErrorKind::ZeroField, [position]).into());
    }
    let run: SplitFn = if cx.ty.tag() == tag::VARCHAR {
        split::<Utf8>
    } else {
        split::<Utf16>
    };
    Ok(Prepared::new(SplitPart { index, run }, cx.allocator)?)
}

type SplitFn = fn(&mut Cx, &Args, i32, &mut Vector) -> KernelResult<()>;

/// SPLIT_PART of one field for all rows.
struct SplitPart {
    index: i32,
    run: SplitFn,
}

impl PreparedKernel for SplitPart {
    type Scratch = ();

    fn scratch(&self, _: &QdbAllocator) -> KernelResult<()> {
        Ok(())
    }

    fn run(&self, cx: &mut Cx, args: &Args, (): &mut (), out: &mut Vector) -> KernelResult<()> {
        (self.run)(cx, args, self.index, out)
    }
}

fn split<E: Split>(cx: &mut Cx, args: &Args, index: i32, out: &mut Vector) -> KernelResult<()> {
    let (a, b) = (args.get(0)?, args.get(1)?);
    let (texts, delimiters) = (a.per_row::<View>(cx.rows)?, b.per_row::<View>(cx.rows)?);
    let is_shared = a.is_scalar() && b.is_scalar();
    compute(
        cx,
        is_shared,
        out,
        #[inline(always)]
        |row, _| {
            let (text, delimiter) = (texts.at(row), delimiters.at(row));
            if text.is_null() || delimiter.is_null() || index == INT_NULL {
                return Ok(View::NULL);
            }
            // SAFETY: `compute` asks for selected rows, whose operands the
            // program converted to the encoding.
            let (units, delimiter) = unsafe { (text.units::<E>(), delimiter.units::<E>()) };
            let field = field::<E>(units, delimiter, index).unwrap_or_default();
            if field.start == 0 {
                return Ok(text.first::<E>(field.end));
            }
            Ok(View::text::<E>(&units[field], text.is_ascii())?)
        },
    )
}

/// An encoding whose texts a delimiter splits.
trait Split: Units {
    /// Whether two of the delimiters that precede, or follow, a field may
    /// share units, as `Utf8s.indexOf` counts them and `Chars.indexOf` does
    /// not. It makes a difference for a delimiter such as `aa`.
    const OVERLAPS: bool;
}

impl Split for Utf16 {
    const OVERLAPS: bool = false;
}

impl Split for Utf8 {
    const OVERLAPS: bool = true;
}

/// The field `index` of `text`, or `None` when it has no such field.
#[inline(always)]
fn field<E: Split>(text: &[E::Unit], delimiter: &[E::Unit], index: i32) -> Option<Range<usize>> {
    let size = delimiter.len();
    if size == 0 {
        // Java finds an empty delimiter at the start, wherever it looks
        return (index == -1).then_some(0..text.len());
    }
    let shared = if E::OVERLAPS { size - 1 } else { 0 };
    let others = index.unsigned_abs().checked_sub(1)?;
    if index > 0 {
        // the field starts after the delimiters of the fields before it
        let mut places = Places::<E>::new(text, delimiter);
        let (mut from, mut start) = (0, 0);
        for _ in 0..others {
            start = places.next(from)? + size;
            from = start - shared;
        }
        let end = places.next(start).unwrap_or(text.len());
        return Some(start..end);
    }
    let (mut to, mut end) = (text.len(), text.len());
    for _ in 0..others {
        end = rfind::<E>(&text[..to], delimiter)?;
        to = end + shared;
    }
    let start = rfind::<E>(&text[..end], delimiter).map_or(0, |at| at + size);
    Some(start..end)
}

#[cfg(test)]
mod tests {
    use super::*;

    fn check(text: &str, delimiter: &str, index: i32, expected: [Option<&str>; 2]) {
        let units =
            |text: &str| -> Vec<[u8; 2]> { text.encode_utf16().map(u16::to_le_bytes).collect() };
        let (utf16, utf16_delimiter) = (units(text), units(delimiter));
        let field =
            [super::field::<Utf16>(&utf16, &utf16_delimiter, index).map(|field| &utf16[field])];
        let case = format!("{text:?} {delimiter:?} {index}");
        assert_eq!(field[0], expected[0].map(units).as_deref(), "{case}");
        let field = super::field::<Utf8>(text.as_bytes(), delimiter.as_bytes(), index)
            .map(|field| &text[field]);
        assert_eq!(field, expected[1], "{case}");
    }

    #[test]
    fn fields_count_from_either_end() {
        for text in [
            "",
            "a",
            "a,b",
            ",",
            ",a,",
            "\u{e9},,\u{20ac},b",
            "a,b,c,d,e,f",
        ] {
            for delimiter in [",", "\u{e9}", "a,", "none"] {
                let fields: Vec<&str> = text.split(delimiter).collect();
                for index in 1..=8 {
                    let first = fields.get(index - 1).copied();
                    check(text, delimiter, index as i32, [first; 2]);
                    let last = fields.iter().rev().nth(index - 1).copied();
                    check(text, delimiter, -(index as i32), [last; 2]);
                }
                check(text, delimiter, i32::MAX, [None; 2]);
                check(text, delimiter, i32::MIN + 1, [None; 2]);
            }
        }
    }

    #[test]
    fn an_empty_delimiter_ends_at_the_start() {
        for text in ["", "abc"] {
            check(text, "", -1, [Some(text); 2]);
            for index in [1, 2, -2] {
                check(text, "", index, [None; 2]);
            }
        }
    }

    #[test]
    fn delimiters_overlap_in_utf8_alone() {
        for (index, expected) in [
            (1, ["", ""]),
            (2, ["", ""]),
            (3, ["", "a"]),
            (-1, ["", ""]),
            (-2, ["", ""]),
            (-3, ["", "a"]),
        ] {
            check("aaaa", "aa", index, expected.map(Some));
        }
    }
}
