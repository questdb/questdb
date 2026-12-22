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

use crate::allocator::AcVec;
use crate::kernel::error::KernelResult;
use crate::kernel::expr::ops::kernels::{boolean, rows, splat, LANES};
use crate::kernel::expr::ops::text::find::find;
use crate::kernel::expr::ops::text::kernels::{
    heads, is_null, lengths, longer_than, map2, settle, Views,
};
use crate::kernel::expr::ops::text::units::Units;
use crate::kernel::expr::ops::text::utf::{count_chars, equal_bytes};
use crate::kernel::expr::ops::text::{is_null_constant, text_arg};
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
    let encoding = if declared_type(raw, 0)?.tag() == tag::VARCHAR {
        SqlType::VARCHAR
    } else {
        SqlType::STRING
    };
    let is_utf8 = encoding == SqlType::VARCHAR;
    if is_null_constant(raw, cx, 1)? && (is_utf8 || !is_prefix) {
        let mut value = [0; 32];
        if !is_prefix {
            value[..4].copy_from_slice(&nulls::INT.to_le_bytes());
        }
        return Ok(Some(Op::Fixed { value }));
    }
    // a CHAR reads as the text of it, and 0 as NULL, as Java searches for one
    if !text_arg(raw, cx, 0, encoding, conversions)?
        || !text_arg(raw, cx, 1, encoding, conversions)?
    {
        return Ok(None);
    }
    Ok(Some(if is_prefix {
        let run: KernelFn = if is_utf8 {
            starts_with::<Utf8>
        } else {
            starts_with::<Utf16>
        };
        Op::Kernel(Kernel::new("STARTS_WITH", run, false))
    } else {
        let run: KernelFn = if is_utf8 {
            position::<Utf8>
        } else {
            position::<Utf16>
        };
        Op::Guarded {
            kernel: Kernel::new("POSITION", run, false),
            // Java searches a text that is not NULL for the other
            first: 0,
            guard: keep_present::<{ SqlType::STRING.code() }>,
        }
    }))
}

/// `Chars.startsWith` and `Utf8s.startsWith`; NULL starts with nothing, and
/// nothing with NULL.
fn starts_with<E: Units>(cx: &mut Cx, args: &Args, out: &mut Vector) -> KernelResult<()> {
    map2(
        cx,
        args.get(0)?,
        args.get(1)?,
        out,
        #[inline(always)]
        |a, b| boolean(Mask::<i8, LANES>::from_bitmask(starting_lanes::<E>(a, b))),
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
    /// The position of the unit at `at`, from 1.
    fn position(text: &[Self::Unit], at: usize) -> usize;
}

impl Counted for Utf16 {
    #[inline(always)]
    fn position(_: &[[u8; 2]], at: usize) -> usize {
        at + 1
    }
}

impl Counted for Utf8 {
    /// `Utf8s.strpos`: the bytes up to this one that continue no character.
    #[inline(always)]
    fn position(text: &[u8], at: usize) -> usize {
        count_chars(text.get(..=at).unwrap_or(text))
    }
}

/// `Chars.indexOf` and `Utf8s.strpos`: the position of the second text in the
/// first; that of an empty one is 1.
fn position<E: Counted>(cx: &mut Cx, args: &Args, out: &mut Vector) -> KernelResult<()> {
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
            if needle.is_null() {
                return Ok(nulls::INT);
            }
            if needle.is_empty() {
                return Ok(1);
            }
            // SAFETY: `rows` asks for selected rows, whose operands the program
            // converted to the encoding.
            let (text, needle) = unsafe { (text.units::<E>(), needle.units::<E>()) };
            Ok(find::<E>(text, needle).map_or(0, |at| E::position(text, at) as i32))
        },
    )
}
