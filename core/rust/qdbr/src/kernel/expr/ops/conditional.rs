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
use crate::kernel::expr::ops::kernels::{kernel2, splat, ALL_LANES, LANES};
use crate::kernel::expr::ops::text::kernels::{
    addresses, heads, is_null, keys, lengths, map_views2,
};
use crate::kernel::expr::ops::text::text_arg;
use crate::kernel::expr::ops::text::utf::equal_bytes;
use crate::kernel::expr::ops::{convert_arg, Family};
use crate::kernel::expr::program::{Context, RawInstr};
use crate::kernel::expr::registry::{Args, Conversion, Cx, Kernel, KernelFn, Mode, Op};
use crate::kernel::expr::rows::keep_present;
use crate::kernel::expr::types::{null_bytes, nulls, tag, SqlType};
use crate::kernel::expr::vector::Vector;
use crate::kernel::expr::view::{Encoding, Utf16, Utf8, View, NULL_HEAD};
use std::simd::cmp::{SimdPartialEq, SimdPartialOrd};
use std::simd::{Mask, Select};

// NULLIF: NULL where the values are equal, else the first
kernel2!(NULLIF_CHAR: u16, u16 => u16, |a, b| a.simd_eq(b).select(splat(0), a));
kernel2!(narrow NULLIF_INT: i32, i32 => i32, |a, b| a.simd_eq(b).select(splat(nulls::INT), a));
kernel2!(narrow NULLIF_IPV4: i32, i32 => i32, |a, b| a.simd_eq(b).select(splat(nulls::IPV4), a));
kernel2!(NULLIF_LONG: i64, i64 => i64, |a, b| a.simd_eq(b).select(splat(nulls::LONG), a));
kernel2!(NULLIF_DOUBLE: f64, f64 => f64, |a, b| v_double_equals(a, b)
    .select(splat(f64::from_bits(nulls::DOUBLE_BITS)), a));

const NULLIF_LONG256: Kernel = Kernel::new(nullif_long256, false);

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
    if null_bytes(raw.ty).is_none() {
        return Ok(None);
    }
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
    Ok(Some(Op::Case { has_else }))
}

fn coalesce(
    raw: &RawInstr,
    cx: &Context,
    conversions: &mut AcVec<Option<Conversion>>,
) -> KernelResult<Option<Op>> {
    if null_bytes(raw.ty).is_none() {
        return Ok(None);
    }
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
        Op::Coalesce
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
                kernel: Kernel::new(run, false),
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

/// NULLIF of two texts of one encoding, 8 views at a time.
fn nullif_text<E: Encoding>(cx: &mut Cx, args: &Args, out: &mut Vector) -> KernelResult<()> {
    let (a, b) = (args.get(0)?, args.get(1)?);
    map_views2(
        cx,
        a,
        b,
        out,
        #[inline(always)]
        |va, vb| {
            let ha = heads(va);
            let hb = heads(vb);
            let a_null = is_null(ha);
            let same_key = !a_null & keys(ha).simd_eq(keys(hb));
            let short = lengths(ha).simd_le(splat(E::PREFIX_UNITS as u64));
            let mut nullify = (same_key & short).to_bitmask() & ALL_LANES;
            let mut open = (same_key & !short).to_bitmask() & ALL_LANES;
            while open != 0 {
                let lane = open.trailing_zeros() as usize % LANES;
                open &= open - 1;
                // SAFETY: `map_views2` visits selected rows; `!a_null` guarantees
                // `Op::Guarded` evaluated `vb[lane]`, and `same_key` guarantees
                // matching non-zero length and non-null `vb[lane]`.
                let (ua, ub) = unsafe { (va[lane].units::<E>(), vb[lane].units::<E>()) };
                if equal_bytes(E::bytes(ua), E::bytes(ub)) {
                    nullify |= 1 << lane;
                }
            }
            if nullify == 0 {
                return *va;
            }
            let mask = Mask::<i64, LANES>::from_bitmask(nullify);
            let new_heads = mask.select(splat(NULL_HEAD), ha);
            let new_addrs = mask.select(splat(0), addresses(va));
            View::of_words(new_heads, new_addrs)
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
