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

//! REPLACE, every place of a term in a text by another
//! text. A text without the term is the result itself.

use crate::allocator::AcVec;
use crate::kernel::error::KernelResult;
use crate::kernel::expr::arena::Arena;
use crate::kernel::expr::errors::Fault;
use crate::kernel::expr::ops::text::find::{find, Places};
use crate::kernel::expr::ops::text::kernels::compute;
use crate::kernel::expr::ops::text::units::{copy_units, store, Units};
use crate::kernel::expr::ops::text::{
    constant_length, is_null_constant, limit_of, text_arg, LimitedFunction,
};
use crate::kernel::expr::ops::Family;
use crate::kernel::expr::program::{Context, RawInstr};
use crate::kernel::expr::registry::{Args, Conversion, Cx, Kernel, KernelFn, Op};
use crate::kernel::expr::rows::keep_present;
use crate::kernel::expr::types::{tag, SqlType};
use crate::kernel::expr::vector::Vector;
use crate::kernel::expr::view::{map_units, Utf16, Utf8, View};

pub(in crate::kernel::expr::ops) const FAMILY: Family = Family::new(resolve);

fn resolve(
    raw: &RawInstr,
    cx: &Context,
    conversions: &mut AcVec<Option<Conversion>>,
) -> KernelResult<Option<Op>> {
    if raw.name != "REPLACE" || raw.args.len() != 3 {
        return Ok(None);
    }
    let run: KernelFn = match raw.ty.tag() {
        tag::STRING => replace::<Utf16>,
        tag::VARCHAR => replace::<Utf8>,
        _ => return Ok(None),
    };
    if is_null_constant(raw, cx, 1)? || is_null_constant(raw, cx, 2)? {
        return Ok(Some(cx.fixed(View::NULL.to_value_bytes())?));
    }
    if !text_arg(raw, cx, 0, raw.ty, conversions)? {
        return Ok(None);
    }
    if constant_length(raw, cx, 1)? == Some(0) || is_null_constant(raw, cx, 0)? {
        return Ok(Some(Op::Forward));
    }
    if !text_arg(raw, cx, 1, raw.ty, conversions)? || !text_arg(raw, cx, 2, raw.ty, conversions)? {
        return Ok(None);
    }
    limit_of(raw.name, raw.imms, raw.args.len())?;
    Ok(Some(Op::Guarded {
        kernel: Kernel::new(run, true),
        // Java reads the term and its replacement for a text that is not NULL
        first: 0,
        guard: keep_present::<{ SqlType::STRING.code() }>,
    }))
}

/// An encoding whose texts REPLACE changes.
trait Replaced: Units {
    const FUNCTION: LimitedFunction;

    /// How Java counts the units of a result that comes close to `limit`: the
    /// count that passes it, or `None`. It adds the units one by one, a
    /// replacement at once, and the rest of the text as one.
    fn count_past(
        text: &[Self::Unit],
        term: &[Self::Unit],
        with: usize,
        limit: usize,
    ) -> Option<usize>;
}

impl Replaced for Utf16 {
    const FUNCTION: LimitedFunction = LimitedFunction::Replace;

    /// `ReplaceStrFunctionFactory.replace`: the rest starts where the first
    /// unit of the term leaves the text no room for the others.
    #[cold]
    fn count_past(text: &[[u8; 2]], term: &[[u8; 2]], with: usize, limit: usize) -> Option<usize> {
        let mut count = 0;
        let mut rest = text;
        while !rest.is_empty() {
            if rest.starts_with(term) {
                count += with;
                rest = &rest[term.len()..];
            } else {
                count += 1;
                rest = if rest.len() < term.len() && rest.first() == term.first() {
                    &[]
                } else {
                    &rest[1..]
                };
            }
            if count > limit {
                return Some(count);
            }
        }
        None
    }
}

impl Replaced for Utf8 {
    const FUNCTION: LimitedFunction = LimitedFunction::ReplaceVarchar;

    /// `ReplaceVarcharFunctionFactory.replace`: the rest starts where the term
    /// has no room, and counts even when it is empty.
    #[cold]
    fn count_past(text: &[u8], term: &[u8], with: usize, limit: usize) -> Option<usize> {
        let mut count = 0;
        let mut rest = text;
        while rest.len() >= term.len() {
            if rest.starts_with(term) {
                count += with;
                rest = &rest[term.len()..];
            } else {
                count += 1;
                rest = &rest[1..];
            }
            if count > limit {
                return Some(count);
            }
        }
        count += 1;
        (count > limit).then_some(count)
    }
}

fn replace<E: Replaced>(cx: &mut Cx, args: &Args, out: &mut Vector) -> KernelResult<()> {
    let (a, b, c) = (args.get(0)?, args.get(1)?, args.get(2)?);
    let is_shared = a.is_scalar() && b.is_scalar() && c.is_scalar();
    let texts = a.per_row::<View>(cx.rows)?;
    let (terms, withs) = (b.per_row::<View>(cx.rows)?, c.per_row::<View>(cx.rows)?);
    let limit = limit_of("REPLACE", cx.imms, args.len())?;
    compute(
        cx,
        is_shared,
        out,
        #[inline(always)]
        |row, arena| {
            let text = texts.at(row);
            if text.is_empty() {
                // the guard drops a NULL: its term and replacement are unread
                return Ok(text);
            }
            let (term, with) = (terms.at(row), withs.at(row));
            if term.is_null() || with.is_null() {
                return Ok(View::NULL);
            }
            replace_text::<E>(text, term, with, limit, arena)
        },
    )
}

/// The units a replacement copies at once.
const CHUNK: usize = 16;

/// `text`, which has units, with `with` in place of every `term`.
#[inline(always)]
fn replace_text<E: Replaced>(
    text: View,
    term: View,
    with: View,
    limit: i32,
    arena: &mut Arena,
) -> Result<View, Fault> {
    let max = limit.max(0) as usize;
    if text.len() > max {
        return Err(E::FUNCTION.breach(limit, text.len() as i32));
    }
    // SAFETY: the kernel asks for selected rows that are present, whose
    // operands the program converted to the encoding.
    let (units, term, with_units) =
        unsafe { (text.units::<E>(), term.units::<E>(), with.units::<E>()) };
    let first = if term.is_empty() {
        None
    } else {
        find::<E>(units, term)
    };
    let len = match first {
        None => units.len(),
        // the text is as long at most
        Some(_) if with_units.len() <= term.len() => units.len(),
        Some(first) => {
            let mut places = Places::<E>::new(units, term);
            let (mut count, mut last) = (1, first);
            while let Some(place) = places.next(last + term.len()) {
                (count, last) = (count + 1, place);
            }
            units.len() + count * (with_units.len() - term.len())
        }
    };
    if len >= max && !term.is_empty() {
        // a text of exactly the limit may pass Java's count
        if let Some(count) = E::count_past(units, term, with_units.len(), max) {
            return Err(E::FUNCTION.breach(limit, count.min(i32::MAX as usize) as i32));
        }
    }
    let Some(first) = first else {
        return Ok(text);
    };
    let is_ascii = text.is_ascii() && with.is_ascii();
    if let (&[from], &[to]) = (term, with_units) {
        return Ok(store::<E>(
            arena,
            len,
            #[inline(always)]
            |out| {
                map_units(
                    units,
                    out,
                    #[inline(always)]
                    |unit| if unit == from { to } else { unit },
                );
                (len, is_ascii)
            },
        )?);
    }
    let mut with_chunk = [E::of_ascii(0); CHUNK];
    for (to, &unit) in with_chunk.iter_mut().zip(with_units) {
        *to = unit;
    }
    Ok(store::<E>(
        arena,
        len,
        #[inline(always)]
        |to| {
            let mut done = 0;
            let mut append = #[inline(always)]
            |units: &[E::Unit], chunk: Option<&[E::Unit; CHUNK]>| {
                let to = to.get_mut(done..).unwrap_or_default();
                match (chunk, to.first_chunk_mut()) {
                    // what the chunk holds past the units is written again
                    (Some(chunk), Some(to)) if units.len() <= CHUNK => *to = *chunk,
                    // the count above made room for all of them
                    _ => copy_units::<E>(units, to.get_mut(..units.len()).unwrap_or_default()),
                }
                done += units.len();
            };
            let mut places = Places::<E>::new(units, term);
            let (mut from, mut next) = (0, Some(first));
            while let Some(place) = next {
                append(&units[from..place], units[from..].first_chunk());
                append(with_units, Some(&with_chunk));
                from = place + term.len();
                next = places.next(from);
            }
            append(&units[from..], None);
            (done, is_ascii)
        },
    )?)
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn a_result_close_to_the_limit_counts_as_java_counts() {
        let units =
            |text: &str| -> Vec<[u8; 2]> { text.encode_utf16().map(u16::to_le_bytes).collect() };
        for (text, term, with, limit, utf16, utf8) in [
            // each unit, or replacement, counts until one passes the limit
            ("abc", "x", 1, 2, Some(3), Some(3)),
            ("aXbXc", "X", 4, 5, Some(6), Some(6)),
            ("XX", "X", 4, 7, Some(8), Some(8)),
            // the rest counts as one unit, though it is empty in UTF-8
            ("abc", "x", 1, 3, None, Some(4)),
            ("abcd", "xyz", 1, 3, Some(4), None),
            ("aXY", "XYZ", 1, 2, None, None),
        ] {
            assert_eq!(
                Utf16::count_past(&units(text), &units(term), with, limit),
                utf16,
                "{text} {term}"
            );
            assert_eq!(
                Utf8::count_past(text.as_bytes(), term.as_bytes(), with, limit),
                utf8,
                "{text} {term}"
            );
        }
    }
}
