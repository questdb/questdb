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

//! The conditional values, over fixed-width values and over texts: CASE,
//! COALESCE and NULLIF.
//!
//! A CASE or a COALESCE reads each value in the type of the call: through
//! the cast that the legacy's `CaseCommon` registers for the pair of types,
//! else, for a timestamp, at the precision of the call, else through the
//! getter of the call's type. A NULLIF reads its values through the getter.

use crate::allocator::AcVec;
use crate::kernel::error::{KernelError, KernelResult};
use crate::kernel::expr::ops::arith::v_double_equals;
use crate::kernel::expr::ops::blocks::{equal, map};
use crate::kernel::expr::ops::kernels::{kernel2, splat};
use crate::kernel::expr::ops::text::kernels::compute;
use crate::kernel::expr::ops::text::text_arg;
use crate::kernel::expr::ops::text::utf::equal_bytes;
use crate::kernel::expr::ops::{convert_arg, Family};
use crate::kernel::expr::program::{Context, RawInstr};
use crate::kernel::expr::registry::{Args, Conversion, Cx, Kernel, KernelFn, Mode, Op};
use crate::kernel::expr::rows::keep_present;
use crate::kernel::expr::types::{null_bytes, nulls, tag, SqlType};
use crate::kernel::expr::vector::Vector;
use crate::kernel::expr::view::{Encoding, Utf16, Utf8, View, KEY_MASK};
use std::simd::cmp::SimdPartialEq;
use std::simd::Select;

// NULLIF: NULL where the values are equal, else the first
kernel2!(NULLIF_CHAR: u16, u16 => u16, |a, b| a.simd_eq(b).select(splat(0), a));
kernel2!(NULLIF_INT: i32, i32 => i32, |a, b| a.simd_eq(b).select(splat(nulls::INT), a));
kernel2!(NULLIF_IPV4: i32, i32 => i32, |a, b| a.simd_eq(b).select(splat(nulls::IPV4), a));
kernel2!(NULLIF_LONG: i64, i64 => i64, |a, b| a.simd_eq(b).select(splat(nulls::LONG), a));
kernel2!(NULLIF_DOUBLE: f64, f64 => f64, |a, b| v_double_equals(a, b)
    .select(splat(f64::from_bits(nulls::DOUBLE_BITS)), a));

const NULLIF_LONG256: Kernel = Kernel::new("NULLIF_LONG256", nullif_long256, false);

fn nullif_long256(cx: &mut Cx, args: &Args, out: &mut Vector) -> KernelResult<()> {
    map::<[u64; 4], [u64; 4], 2>(
        cx,
        [args.get(0)?, args.get(1)?],
        out,
        #[inline(always)]
        |[a, b]| {
            let is_equal = equal(a, b);
            a.map(
                #[inline(always)]
                |word| is_equal.select(splat(nulls::LONG as u64), word),
            )
        },
    )
}

pub(super) const FAMILY: Family = Family::new(resolve);

fn resolve(
    raw: &RawInstr,
    cx: &Context,
    conversions: &mut AcVec<Option<Conversion>>,
) -> KernelResult<Option<Op>> {
    match raw.name {
        "CASE" => case(raw, cx, conversions),
        "COALESCE" => coalesce(raw, cx, conversions),
        "NULLIF" => nullif(raw, cx, conversions),
        _ => Ok(None),
    }
}

fn case(
    raw: &RawInstr,
    cx: &Context,
    conversions: &mut AcVec<Option<Conversion>>,
) -> KernelResult<Option<Op>> {
    let n = raw.args.len();
    if n < 2 {
        return Err(KernelError::invalid(format!("CASE of {n} arguments")));
    }
    let Some(null) = null_bytes(raw.ty) else {
        return Ok(None);
    };
    for k in 0..n / 2 {
        convert_arg(
            raw,
            cx,
            2 * k,
            SqlType::BOOLEAN,
            Mode::Implicit,
            conversions,
        )?;
        convert_arg(
            raw,
            cx,
            2 * k + 1,
            raw.ty,
            chosen_mode(cx.arg_type(raw, 2 * k + 1)?, raw.ty),
            conversions,
        )?;
    }
    let has_else = !n.is_multiple_of(2);
    if has_else {
        convert_arg(
            raw,
            cx,
            n - 1,
            raw.ty,
            chosen_mode(cx.arg_type(raw, n - 1)?, raw.ty),
            conversions,
        )?;
    }
    Ok(Some(Op::Case { has_else, null }))
}

fn coalesce(
    raw: &RawInstr,
    cx: &Context,
    conversions: &mut AcVec<Option<Conversion>>,
) -> KernelResult<Option<Op>> {
    let Some(null) = null_bytes(raw.ty) else {
        return Ok(None);
    };
    let n = raw.args.len();
    if n < 2 {
        return Err(KernelError::invalid(format!("COALESCE of {n} arguments")));
    }
    let to = raw.ty;
    // these types have no NULL: Java reads only the first value
    let is_first_only = matches!(to.tag(), tag::BOOLEAN | tag::BYTE | tag::SHORT | tag::CHAR);
    for i in 0..if is_first_only { 1 } else { n } {
        let from = cx.arg_type(raw, i)?;
        convert_arg(raw, cx, i, to, chosen_mode(from, to), conversions)?;
    }
    Ok(Some(if is_first_only {
        Op::Forward
    } else {
        Op::Coalesce { null }
    }))
}

fn nullif(
    raw: &RawInstr,
    cx: &Context,
    conversions: &mut AcVec<Option<Conversion>>,
) -> KernelResult<Option<Op>> {
    if raw.args.len() != 2 {
        return Ok(None);
    }
    let kernel = match raw.ty.tag() {
        tag::CHAR => NULLIF_CHAR,
        tag::INT => NULLIF_INT,
        tag::IPV4 => NULLIF_IPV4,
        tag::LONG => NULLIF_LONG,
        tag::LONG256 => NULLIF_LONG256,
        tag::DOUBLE => NULLIF_DOUBLE,
        tag::STRING | tag::VARCHAR => {
            if !text_arg(raw, cx, 0, raw.ty, conversions)?
                || !text_arg(raw, cx, 1, raw.ty, conversions)?
            {
                return Ok(None);
            }
            let run: KernelFn = if raw.ty.tag() == tag::VARCHAR {
                nullif_text::<Utf8>
            } else {
                nullif_text::<Utf16>
            };
            return Ok(Some(Op::Guarded {
                kernel: Kernel::new("NULLIF_TEXT", run, false),
                // Java reads the second text where the first is not NULL
                first: 0,
                guard: keep_present::<{ SqlType::STRING.code() }>,
            }));
        }
        _ => return Ok(None),
    };
    convert_arg(raw, cx, 0, raw.ty, Mode::Implicit, conversions)?;
    convert_arg(raw, cx, 1, raw.ty, Mode::Implicit, conversions)?;
    Ok(Some(Op::Kernel(kernel)))
}

/// NULLIF of two texts of one encoding.
fn nullif_text<E: Encoding>(cx: &mut Cx, args: &Args, out: &mut Vector) -> KernelResult<()> {
    let (a, b) = (args.get(0)?, args.get(1)?);
    let (texts, others) = (a.per_row::<View>(cx.rows)?, b.per_row::<View>(cx.rows)?);
    compute(
        cx,
        a.is_scalar() && b.is_scalar(),
        out,
        #[inline(always)]
        |row, _| {
            let text = texts.at(row);
            if text.is_null() {
                // the other is unread
                return Ok(View::NULL);
            }
            let other = others.at(row);
            if (text.head() ^ other.head()) & KEY_MASK != 0 {
                return Ok(text);
            }
            // SAFETY: `compute` asks for selected rows, whose operands the
            // program converted to the encoding.
            let (units, others) = unsafe { (text.units::<E>(), other.units::<E>()) };
            let is_equal =
                units.len() <= E::PREFIX_UNITS || equal_bytes(E::bytes(units), E::bytes(others));
            Ok(if is_equal { View::NULL } else { text })
        },
    )
}

/// How a CASE, a SWITCH or a
/// COALESCE reads a value of type `from` in the call's type `to`. A decimal
/// takes any value it has a cast from.
pub fn chosen_mode(from: SqlType, to: SqlType) -> Mode {
    if to.is_decimal() || has_case_cast(from, to) {
        Mode::Cast
    } else if to.is_timestamp() {
        Mode::Compare
    } else {
        Mode::Implicit
    }
}

/// `CaseCommon.hasCastFactory`: whether the legacy's CASE registers a cast
/// from `from` to `to`. The legacy keys the table by the whole type codes.
pub fn has_case_cast(from: SqlType, to: SqlType) -> bool {
    use tag::*;
    const MICRO: i32 = SqlType::TIMESTAMP_MICRO.code();
    const NANO: i32 = SqlType::TIMESTAMP_NANO.code();
    let (f, t) = (from.code(), to.code());
    // every pair below names plain tags, whose codes are the tags
    let plain = |codes: &[u8]| codes.iter().any(|&code| code as i32 == t);
    let timestamp = t == MICRO || t == NANO;
    match f {
        _ if f == BOOLEAN as i32 => plain(&[BOOLEAN, LONG256]),
        _ if f == BYTE as i32 => {
            timestamp
                || plain(&[
                    BYTE, CHAR, DATE, DOUBLE, FLOAT, INT, LONG, LONG256, SHORT, STRING, SYMBOL,
                    VARCHAR,
                ])
        }
        _ if f == SHORT as i32 => {
            timestamp
                || plain(&[
                    BYTE, DATE, DOUBLE, FLOAT, INT, LONG, LONG256, SHORT, STRING, SYMBOL, VARCHAR,
                ])
        }
        _ if f == CHAR as i32 => {
            timestamp || plain(&[CHAR, DATE, LONG256, STRING, SYMBOL, VARCHAR])
        }
        _ if f == INT as i32 && t == IPV4 as i32 => true,
        _ if f == INT as i32 || f == LONG as i32 || f == DOUBLE as i32 => plain(&[
            BYTE, DOUBLE, FLOAT, INT, LONG, LONG256, SHORT, STRING, SYMBOL, VARCHAR,
        ]),
        _ if f == FLOAT as i32 => plain(&[
            BYTE, DATE, DOUBLE, FLOAT, INT, LONG, LONG256, SHORT, STRING, SYMBOL, VARCHAR,
        ]),
        _ if f == DATE as i32 => plain(&[DATE, LONG256, STRING, SYMBOL, VARCHAR]),
        MICRO => timestamp || plain(&[LONG256, STRING, SYMBOL, VARCHAR]),
        NANO => timestamp,
        _ if f == LONG256 as i32 => plain(&[LONG256, STRING, SYMBOL, VARCHAR]),
        _ if f == STRING as i32 || f == VARCHAR as i32 => {
            plain(&[CHAR, IPV4, STRING, SYMBOL, UUID, VARCHAR])
        }
        _ if f == SYMBOL as i32 => plain(&[CHAR, STRING, SYMBOL, VARCHAR]),
        _ if f == UUID as i32 => plain(&[STRING, UUID, VARCHAR]),
        _ if f == IPV4 as i32 => plain(&[INT, STRING, VARCHAR]),
        _ if f == BINARY as i32 => plain(&[BINARY]),
        _ if f == LONG128 as i32 => plain(&[LONG128]),
        _ => false,
    }
}
