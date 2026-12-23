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

//! The searches in a text: STARTS_WITH, POSITION and STRPOS.
//!
//! A position counts characters from 1, UTF-16 units in a STRING, and is 0
//! where the text does not hold the other.
//!
//! Java reads a VARCHAR as a STRING to search it for a STRING, as in
//! `strpos(v, 'a')`. For a constant, these kernels search the VARCHAR itself.

use crate::allocator::AcVec;
use crate::kernel::error::KernelResult;
use crate::kernel::expr::ops::kernels::{boolean, rows, splat, LANES};
use crate::kernel::expr::ops::text::find::find;
use crate::kernel::expr::ops::text::kernels::{
    heads, is_null, lengths, longer_than, map2, settle, Views,
};
use crate::kernel::expr::ops::text::units::Units;
use crate::kernel::expr::ops::text::utf::{count_chars, equal_bytes, is_utf8, utf16_len};
use crate::kernel::expr::ops::text::{is_constant, is_null_constant, text_arg};
use crate::kernel::expr::ops::Family;
use crate::kernel::expr::program::{Context, RawInstr};
use crate::kernel::expr::registry::{declared_type, Args, Conversion, Cx, Kernel, KernelFn, Op};
use crate::kernel::expr::rows::keep_present;
use crate::kernel::expr::types::{nulls, tag, SqlType};
use crate::kernel::expr::vector::Vector;
use crate::kernel::expr::view::{Utf16, Utf8, View};
use std::mem::size_of;
use std::simd::cmp::{SimdOrd, SimdPartialEq, SimdPartialOrd};
use std::simd::Mask;

pub(in crate::kernel::expr::ops) const FAMILY: Family = Family::new(resolve);

fn resolve(
    raw: &RawInstr,
    cx: &Context,
    conversions: &mut AcVec<Option<Conversion>>,
) -> KernelResult<Option<Op>> {
    let is_prefix = match raw.name {
        "STARTS_WITH" if raw.ty.tag() == tag::BOOLEAN => true,
        "POSITION" | "STRPOS" if raw.ty.tag() == tag::INT => false,
        _ => return Ok(None),
    };
    if raw.args.len() != 2 {
        return Ok(None);
    }
    let is_varchar = declared_type(raw, 0)?.tag() == tag::VARCHAR;
    if is_null_constant(raw, cx, 1)? && (is_varchar || !is_prefix) {
        let mut value = [0; 32];
        if !is_prefix {
            value[..4].copy_from_slice(&nulls::INT.to_le_bytes());
        }
        return Ok(Some(Op::Fixed { value }));
    }
    let is_as_string =
        !is_varchar && cx.arg_type(raw, 0)? == SqlType::VARCHAR && is_utf8_constant(raw, cx, 1)?;
    let encoding = if is_varchar || is_as_string {
        SqlType::VARCHAR
    } else {
        SqlType::STRING
    };
    // a CHAR reads as the text of it, and 0 as NULL, as Java searches for one
    if !text_arg(raw, cx, 0, encoding, conversions)?
        || !text_arg(raw, cx, 1, encoding, conversions)?
    {
        return Ok(None);
    }
    Ok(Some(if is_prefix {
        let run: KernelFn = match (is_varchar, is_as_string) {
            (true, _) => starts_with::<Utf8, false>,
            (_, true) => starts_with::<Utf8, true>,
            _ => starts_with::<Utf16, false>,
        };
        Op::Kernel(Kernel::new("STARTS_WITH", run, false))
    } else {
        let run: KernelFn = match (is_varchar, is_as_string) {
            (true, _) => position::<Utf8, false>,
            (_, true) => position::<Utf8, true>,
            _ => position::<Utf16, false>,
        };
        Op::Guarded {
            kernel: Kernel::new("POSITION", run, false),
            // Java searches a text that is not NULL for the other
            first: 0,
            guard: keep_present::<{ SqlType::STRING.code() }>,
        }
    }))
}

/// Whether argument `index` is a constant text, not NULL, that is the same in
/// UTF-8: one without half of a surrogate pair.
fn is_utf8_constant(raw: &RawInstr, cx: &Context, index: usize) -> KernelResult<bool> {
    if !is_constant(raw, cx, index)? || is_null_constant(raw, cx, index)? {
        return Ok(false);
    }
    let arg = cx.arg(raw, index)?;
    let is_text = |bytes: &[u8]| {
        let units = bytes.as_chunks().0.iter();
        char::decode_utf16(units.map(|&unit| u16::from_le_bytes(unit))).all(|c| c.is_ok())
    };
    Ok(match (arg.op, arg.ty.tag()) {
        // SAFETY: the constant points into the pool of the program that
        // resolves the call.
        (Op::Fixed { value }, tag::STRING) => {
            is_text(unsafe { View::of_value_bytes(&value).bytes(arg.ty) })
        }
        (Op::Constant { offset }, tag::CHAR) => {
            let at = offset as usize;
            cx.pool().get(at..at + 2).is_some_and(is_text)
        }
        _ => false,
    })
}

/// Whether `text` is one to Java, which reads a VARCHAR that is no UTF-8 as a
/// NULL STRING.
///
/// # Safety
/// `text` is a VARCHAR that is not NULL, of a selected row.
#[inline(always)]
unsafe fn is_string(text: View) -> bool {
    // SAFETY: forwarded to the caller.
    text.is_ascii() || is_utf8(unsafe { text.units::<Utf8>() })
}

/// `Chars.startsWith` and `Utf8s.startsWith`; NULL starts with nothing, and
/// nothing with NULL. With `AS_STRING`, reads a VARCHAR as a STRING.
fn starts_with<E: Units, const AS_STRING: bool>(
    cx: &mut Cx,
    args: &Args,
    out: &mut Vector,
) -> KernelResult<()> {
    map2(
        cx,
        args.get(0)?,
        args.get(1)?,
        out,
        #[inline(always)]
        |a, b| {
            let mut lanes = starting_lanes::<E>(a, b);
            if AS_STRING {
                lanes = settle(
                    lanes,
                    lanes,
                    #[inline(always)]
                    // SAFETY: the texts of these lanes are not NULL, and the
                    // loop hands over the views of selected rows.
                    |lane| unsafe { is_string(a[lane]) },
                );
            }
            boolean(Mask::<i8, LANES>::from_bitmask(lanes))
        },
    )
}

/// The lanes whose text in `a` starts with that in `b`.
#[inline(always)]
fn starting_lanes<E: Units>(a: &Views, b: &Views) -> u64 {
    let (x, y) = (heads(a), heads(b));
    let is_present = !(is_null(x) | is_null(y));
    // the bits of the prefix that the text in b has
    let prefix_bits =
        lengths(y).simd_min(splat(E::PREFIX_UNITS as u64)) * splat(8 * size_of::<E::Unit>() as u64);
    let mask = splat(u64::MAX >> 1) >> (splat(63) - prefix_bits) & splat(u32::MAX as u64);
    let is_same = ((x ^ y) >> splat(32) & mask).simd_eq(splat(0));
    let starts = is_present & is_same & lengths(x).simd_ge(lengths(y));
    let open = starts & longer_than(y, E::PREFIX_UNITS);
    settle(
        starts.to_bitmask(),
        open.to_bitmask(),
        #[inline(always)]
        |lane| {
            // SAFETY: the loop hands over the views of selected rows, in the
            // encoding the program converted the operands to.
            let (text, start) = unsafe { (a[lane].units::<E>(), b[lane].units::<E>()) };
            text.get(..start.len())
                .is_some_and(|text| equal_bytes(E::bytes(text), E::bytes(start)))
        },
    )
}

/// An encoding whose texts tell the position of a character.
trait Counted: Units {
    /// The position of the unit at `at`, from 1: with `AS_STRING`, in the units
    /// of the text as a STRING.
    fn position<const AS_STRING: bool>(text: &[Self::Unit], at: usize) -> usize;
}

impl Counted for Utf16 {
    #[inline(always)]
    fn position<const AS_STRING: bool>(_: &[[u8; 2]], at: usize) -> usize {
        at + 1
    }
}

impl Counted for Utf8 {
    /// `Utf8s.strpos`: the bytes up to this one that continue no character.
    #[inline(always)]
    fn position<const AS_STRING: bool>(text: &[u8], at: usize) -> usize {
        if AS_STRING {
            return utf16_len(text.get(..at).unwrap_or(text)) + 1;
        }
        count_chars(text.get(..=at).unwrap_or(text))
    }
}

/// `Chars.indexOf` and `Utf8s.strpos`: the position of the second text in the
/// first; that of an empty one is 1. With `AS_STRING`, reads a VARCHAR as a
/// STRING.
fn position<E: Counted, const AS_STRING: bool>(
    cx: &mut Cx,
    args: &Args,
    out: &mut Vector,
) -> KernelResult<()> {
    let (a, b) = (args.get(0)?, args.get(1)?);
    let (texts, needles) = (a.per_row::<View>(cx.rows)?, b.per_row::<View>(cx.rows)?);
    rows::<i32>(
        cx,
        out,
        a.is_scalar() && b.is_scalar(),
        #[inline(always)]
        |row| {
            let text = texts.at(row);
            if text.is_null() {
                // its other operand is unread
                return Ok(nulls::INT);
            }
            let needle = needles.at(row);
            // SAFETY: `rows` asks for selected rows, whose text is a VARCHAR here.
            if needle.is_null() || AS_STRING && !unsafe { is_string(text) } {
                return Ok(nulls::INT);
            }
            if needle.is_empty() {
                return Ok(1);
            }
            // SAFETY: `rows` asks for selected rows, whose operands the program
            // converted to the encoding.
            let (text, needle) = unsafe { (text.units::<E>(), needle.units::<E>()) };
            Ok(find::<E>(text, needle).map_or(0, |at| E::position::<AS_STRING>(text, at) as i32))
        },
    )
}
