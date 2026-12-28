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

//! The equality and the order of two texts, and the
//! NULL test of a column.
//!
//! The heads of two views decide most rows, see
//! [`crate::kernel::expr::view`]: texts whose heads differ outside the ASCII
//! flag differ, and texts whose prefixes differ order as their prefixes do.
//! The kernels compare the heads of a vector of rows at once and read the
//! texts only of the lanes that stay open.

use crate::allocator::AcVec;
use crate::kernel::error::KernelResult;
use crate::kernel::expr::ops::kernels::{boolean, splat, LANES, V};
use crate::kernel::expr::ops::membership::{
    constant_varchar_equality, spelling_equality, text_equality,
};
use crate::kernel::expr::ops::text::kernels::{
    binary_lengths, heads, is_ascii, is_null, keys, lengths, longer_than, map1, map2, settle, Views,
};
use crate::kernel::expr::ops::text::utf::{
    compare_utf16, equal_ascii, equal_bytes, equal_encodings,
};
use crate::kernel::expr::ops::text::{
    constant_length, is_constant, is_null_constant, reads_as_text, text_arg,
};
use crate::kernel::expr::ops::{convert_arg, set_conversion, Family};
use crate::kernel::expr::program::{flags, Context, RawInstr};
use crate::kernel::expr::registry::{Args, Conversion, Cx, Kernel, KernelFn, Mode, Op, Scope};
use crate::kernel::expr::types::{tag, SqlType};
use crate::kernel::expr::vector::{Vector, MAX_WIDTH};
use crate::kernel::expr::view::{Encoding, Utf16, Utf8, View};
use std::cmp::Ordering;
use std::simd::cmp::{SimdPartialEq, SimdPartialOrd};
use std::simd::num::SimdUint;
use std::simd::Mask;

pub(in crate::kernel::expr::ops) const FAMILY: Family = Family::new(resolve);

fn resolve(
    raw: &RawInstr,
    cx: &Context,
    conversions: &mut AcVec<Option<Conversion>>,
) -> KernelResult<Option<Op>> {
    let is_equality = matches!(
        raw.name,
        "EQ_BINARY" | "EQ_STR" | "EQ_STR_CHAR" | "EQ_VARCHAR" | "EQ_VARCHAR_STR"
    );
    let is_order = matches!(
        raw.name,
        "LT_STR" | "LT_STR_VARCHAR" | "LT_VARCHAR" | "LT_VARCHAR_STR"
    );
    if !(is_equality || is_order) || raw.args.len() != 2 || raw.ty.tag() != tag::BOOLEAN {
        return Ok(None);
    }
    let is_negated = raw.flags & flags::NEGATED != 0;
    let kernel = |[run, negated]: [KernelFn; 2]| {
        let run = if is_negated { negated } else { run };
        Op::Kernel(Kernel::new(run, false))
    };
    if is_equality && raw.name != "EQ_BINARY" {
        for key in 0..2 {
            if let Some(op) = equal_to_shared(raw, cx, key, conversions)? {
                return Ok(Some(op));
            }
        }
    }
    if raw.name == "EQ_STR_CHAR" {
        if !text_arg(raw, cx, 0, SqlType::STRING, conversions)? {
            return Ok(None);
        }
        if constant_length(raw, cx, 0)?.is_some_and(|len| len != 1) {
            // no character equals the text: Java does not read it
            let mut value = [0; MAX_WIDTH];
            value[0] = is_negated as u8;
            return Ok(Some(cx.fixed(value)?));
        }
        convert_arg(raw, cx, 1, SqlType::CHAR, Mode::Implicit, conversions)?;
        return Ok(Some(kernel([equal_char::<false>, equal_char::<true>])));
    }
    if raw.name == "EQ_BINARY" {
        for (null, column) in [(0, 1), (1, 0)] {
            if cx.arg_type(raw, null)?.tag() == tag::NULL
                && matches!(cx.arg(raw, column)?.op, Op::Column { .. })
                && cx.arg_type(raw, column)? == SqlType::BINARY
            {
                return Ok(Some(kernel(if column == 0 {
                    [is_null_at::<0, false>, is_null_at::<0, true>]
                } else {
                    [is_null_at::<1, false>, is_null_at::<1, true>]
                })));
            }
        }
        for index in 0..2 {
            match cx.arg_type(raw, index)?.tag() {
                tag::BINARY => {}
                tag::NULL => {
                    convert_arg(raw, cx, index, SqlType::BINARY, Mode::Implicit, conversions)?
                }
                _ => return Ok(None),
            }
        }
        return Ok(Some(kernel([equal_binary::<false>, equal_binary::<true>])));
    }
    if raw.name == "EQ_VARCHAR_STR" {
        return Ok((text_arg(raw, cx, 0, SqlType::VARCHAR, conversions)?
            && text_arg(raw, cx, 1, SqlType::STRING, conversions)?)
        .then(|| kernel([equal_mixed::<false>, equal_mixed::<true>])));
    }
    let encoding = if is_equality {
        if raw.name == "EQ_VARCHAR" {
            SqlType::VARCHAR
        } else {
            SqlType::STRING
        }
    } else {
        order_encoding(raw, cx)?
    };
    if !text_arg(raw, cx, 0, encoding, conversions)?
        || !text_arg(raw, cx, 1, encoding, conversions)?
    {
        return Ok(None);
    }
    Ok(Some(match (is_equality, encoding) {
        (true, SqlType::VARCHAR) => kernel([equal::<Utf8, false>, equal::<Utf8, true>]),
        (true, _) => kernel([equal::<Utf16, false>, equal::<Utf16, true>]),
        (false, SqlType::VARCHAR) => kernel([less::<Utf8, false>, less::<Utf8, true>]),
        (false, _) => kernel([less::<Utf16, false>, less::<Utf16, true>]),
    }))
}

/// The equality of argument `key` with the other one, if that is a text that no row changes.
/// The key reads in its own encoding where that decides the same.
fn equal_to_shared(
    raw: &RawInstr,
    cx: &Context,
    key: usize,
    conversions: &mut AcVec<Option<Conversion>>,
) -> KernelResult<Option<Op>> {
    let at = 1 - key;
    let (text, shared) = (cx.arg(raw, key)?, cx.arg(raw, at)?);
    let (ty, shared_ty) = (cx.arg_type(raw, key)?, cx.arg_type(raw, at)?);
    if text.scope < Scope::Row
        || shared.scope == Scope::Row
        || shared.can_fail
        || !reads_as_text(ty)
        || !reads_as_text(shared_ty)
    {
        return Ok(None);
    }
    let is_null = is_null_constant(raw, cx, at)?;
    let has_text = is_constant(raw, cx, at)? && !is_null;
    if raw.name == "EQ_STR_CHAR" && !(key == 0 && has_text) {
        // NULL equals the CHAR 0, as does its text
        return Ok(None);
    }
    let is_varchar = match raw.name {
        "EQ_VARCHAR" => true,
        "EQ_VARCHAR_STR" => key == 0,
        _ => false,
    };
    // A VARCHAR that is no UTF-8 is NULL as a STRING, and equals no constant in either encoding.
    // Beside a NULL a column reads no text, so it is not NULL.
    let is_column = matches!(text.op, Op::Column { .. });
    let is_encoded = !is_varchar && has_text && cx.is_decoded(raw, key);
    let is_varchar =
        is_varchar || is_encoded || ty == SqlType::VARCHAR && (has_text || is_null && is_column);
    let encoding = if is_varchar {
        SqlType::VARCHAR
    } else {
        SqlType::STRING
    };
    if is_encoded {
        let conversion = Conversion { target: encoding, mode: Mode::Encoded };
        set_conversion(key, Some(conversion), conversions)?;
    } else {
        text_arg(raw, cx, key, encoding, conversions)?;
    }
    // the setup spells the other one in that encoding, or drops it, where a conversion
    // would replace what the encoding does not have
    let own = if shared_ty == SqlType::VARCHAR {
        SqlType::VARCHAR
    } else {
        SqlType::STRING
    };
    text_arg(raw, cx, at, own, conversions)?;
    // Java re-encodes a constant, and reads the characters of any other text
    let is_read = raw.name == "EQ_VARCHAR_STR" && shared.scope == Scope::Execution;
    Ok(Some(if is_read && own != encoding {
        spelling_equality(encoding, key)
    } else if raw.name == "EQ_VARCHAR_STR"
        && shared.scope == Scope::Program
        && encoding == SqlType::VARCHAR
        && own == SqlType::STRING
    {
        constant_varchar_equality(key)
    } else {
        text_equality(encoding, key)
    }))
}

/// The encoding Java reads both operands of an order in.
fn order_encoding(raw: &RawInstr, cx: &Context) -> KernelResult<SqlType> {
    let is_constant = [is_constant(raw, cx, 0)?, is_constant(raw, cx, 1)?];
    let is_utf8 = match raw.name {
        "LT_VARCHAR" => true,
        // a constant STRING takes the encoding of the VARCHAR
        "LT_STR_VARCHAR" => is_constant == [true, false],
        "LT_VARCHAR_STR" => is_constant == [false, true],
        _ => false,
    };
    Ok(if is_utf8 {
        SqlType::VARCHAR
    } else {
        SqlType::STRING
    })
}

/// An encoding whose texts have an order.
trait Ordered: Encoding {
    /// The first units of the texts as numbers that order as the texts do,
    /// where they differ, and the lanes where they do not tell.
    fn prefixes(heads: V<u64>) -> (V<u32>, Mask<i64, LANES>);

    fn compare(a: &[Self::Unit], b: &[Self::Unit]) -> Ordering;
}

impl Ordered for Utf8 {
    #[inline(always)]
    fn prefixes(heads: V<u64>) -> (V<u32>, Mask<i64, LANES>) {
        // the first byte becomes the most significant
        (
            (heads >> splat(32)).cast::<u32>().swap_bytes(),
            Mask::splat(false),
        )
    }

    #[inline(always)]
    fn compare(a: &[u8], b: &[u8]) -> Ordering {
        a.cmp(b)
    }
}

impl Ordered for Utf16 {
    #[inline(always)]
    fn prefixes(heads: V<u64>) -> (V<u32>, Mask<i64, LANES>) {
        // the first unit becomes the most significant; a surrogate orders by
        // the pair it belongs to
        let units = (heads >> splat(32)).cast::<u32>();
        let prefix = units << splat(16) | units >> splat(16);
        let is_surrogate = |unit: V<u32>| (unit & splat(0xF800)).simd_eq(splat(0xD800));
        let open = is_surrogate(prefix >> splat(16)) | is_surrogate(prefix & splat(0xFFFF));
        (prefix, open.cast::<i64>())
    }

    #[inline(always)]
    fn compare(a: &[[u8; 2]], b: &[[u8; 2]]) -> Ordering {
        compare_utf16(a, b)
    }
}

/// `Utf8s.equals` and `Chars.equalsNullable`: NULL equals NULL.
fn equal<E: Encoding, const NEGATED: bool>(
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
        |a, b| negated::<NEGATED>(equal_lanes::<E>(a, b)),
    )
}

/// `Utf8s.equalsUtf16Nc` of a VARCHAR and a STRING, which reads the VARCHAR as
/// it is, malformed or not: NULL equals NULL.
fn equal_mixed<const NEGATED: bool>(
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
        |a, b| negated::<NEGATED>(equal_mixed_lanes(a, b)),
    )
}

/// `BinarySequence.contentEquals`: NULL equals NULL.
fn equal_binary<const NEGATED: bool>(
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
            let (x, y) = (heads(a), heads(b));
            // the heads are the lengths, or NULL
            let equal = x.simd_eq(y);
            let open = equal & binary_lengths(x).simd_ne(splat(0));
            negated::<NEGATED>(settle(
                equal.to_bitmask(),
                open.to_bitmask(),
                #[inline(always)]
                |lane| {
                    // SAFETY: as for `units`.
                    let (a, b) = unsafe {
                        (
                            a[lane].bytes(SqlType::BINARY),
                            b[lane].bytes(SqlType::BINARY),
                        )
                    };
                    a.as_ptr() == b.as_ptr() || equal_bytes(a, b)
                },
            ))
        },
    )
}

/// `Chars.equalsNc` of a STRING and a CHAR: NULL equals the CHAR 0, as does
/// the text of that character.
fn equal_char<const NEGATED: bool>(cx: &mut Cx, args: &Args, out: &mut Vector) -> KernelResult<()> {
    map2(
        cx,
        args.get(0)?,
        args.get(1)?,
        out,
        #[inline(always)]
        |texts, chars: &[u16; LANES]| {
            let texts = heads(texts);
            let chars = V::from_array(*chars).cast::<u64>();
            // the head of a text of the one character
            let equal = keys(texts).simd_eq(chars << splat(32) | splat(1));
            let nulls = is_null(texts) & chars.simd_eq(splat(0));
            negated::<NEGATED>((equal | nulls).to_bitmask())
        },
    )
}

/// `Utf8s.lessThan` and `Chars.lessThan`: neither a comparison with NULL nor
/// its negation holds, except that NULL is not less than NULL.
fn less<E: Ordered, const NEGATED: bool>(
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
            let nulls = is_null(heads(a)).to_bitmask() | is_null(heads(b)).to_bitmask();
            let less = less_lanes::<E>(a, b);
            if NEGATED {
                // two NULLs are not less, and one is only when the other is
                let both = is_null(heads(a)).to_bitmask() & is_null(heads(b)).to_bitmask();
                negated::<false>(!less & !nulls | both)
            } else {
                negated::<false>(less & !nulls)
            }
        },
    )
}

/// Whether the BINARY value of argument `AT` is NULL.
fn is_null_at<const AT: usize, const NEGATED: bool>(
    cx: &mut Cx,
    args: &Args,
    out: &mut Vector,
) -> KernelResult<()> {
    map1(
        cx,
        args.get(AT)?,
        out,
        #[inline(always)]
        |a| negated::<NEGATED>(is_null(heads(a)).to_bitmask()),
    )
}

/// The BOOLEANs of `bits`, or of their negation.
#[inline(always)]
fn negated<const NEGATED: bool>(bits: u64) -> V<u8> {
    boolean(Mask::<i8, LANES>::from_bitmask(if NEGATED {
        !bits
    } else {
        bits
    }))
}

/// The lanes whose texts are equal.
#[inline(always)]
fn equal_lanes<E: Encoding>(a: &Views, b: &Views) -> u64 {
    let (x, y) = (heads(a), heads(b));
    let equal = keys(x).simd_eq(keys(y));
    // the prefixes of longer texts are equal, the rest may differ
    let open = equal & longer_than(x, E::PREFIX_UNITS);
    settle(
        equal.to_bitmask(),
        open.to_bitmask(),
        #[inline(always)]
        |lane| {
            a[lane].address() == b[lane].address()
                || equal_bytes(units::<E>(&a[lane]), units::<E>(&b[lane]))
        },
    )
}

/// The lanes whose UTF-8 text in `a` is the UTF-16 text in `b`.
#[inline(always)]
fn equal_mixed_lanes(a: &Views, b: &Views) -> u64 {
    let (x, y) = (heads(a), heads(b));
    let (nulls, others) = (is_null(x), is_null(y));
    // an ASCII text has a byte per unit, any other up to three
    let (bytes, units) = (lengths(x), lengths(y));
    let is_ascii = is_ascii(x);
    // the first two bytes, as the units they are in ASCII
    let start = x >> splat(32) & splat(0xFF) | x >> splat(24) & splat(0xFF_0000);
    let same_start = start.simd_eq(y >> splat(32));
    let is_open = is_ascii & bytes.simd_eq(units) & same_start
        | !is_ascii & bytes.simd_ge(units) & bytes.simd_le(units * splat(3));
    let open = (is_open & !nulls & !others).to_bitmask();
    let equal = open | (nulls & others).to_bitmask();
    settle(
        equal,
        open,
        #[inline(always)]
        |lane| {
            // SAFETY: as for `units`.
            let (text, bytes) = unsafe { (b[lane].units::<Utf16>(), a[lane].units::<Utf8>()) };
            if a[lane].is_ascii() {
                equal_ascii(text, bytes)
            } else {
                equal_encodings(text, bytes)
            }
        },
    )
}

/// The lanes whose text in `a` is less than that in `b`, anything where one is
/// NULL.
#[inline(always)]
fn less_lanes<E: Ordered>(a: &Views, b: &Views) -> u64 {
    let (x, y) = (heads(a), heads(b));
    let ((p, p_open), (q, q_open)) = (E::prefixes(x), E::prefixes(y));
    let same = p.simd_eq(q).cast::<i64>();
    // a text that ends within the prefix they share is a prefix of the other
    let shorter = lengths(x).simd_lt(lengths(y));
    let both_longer = longer_than(x, E::PREFIX_UNITS) & longer_than(y, E::PREFIX_UNITS);
    let less = p.simd_lt(q).cast::<i64>() | same & shorter;
    let open = (p_open | q_open | same & both_longer).to_bitmask();
    settle(
        less.to_bitmask() | open,
        open,
        #[inline(always)]
        |lane| {
            // SAFETY: as for `units`.
            let (a, b) = unsafe { (a[lane].units::<E>(), b[lane].units::<E>()) };
            E::compare(a, b) == Ordering::Less
        },
    )
}

/// The bytes of the text of a view a [`map2`] formula received, whose row is
/// selected.
#[inline(always)]
fn units<E: Encoding>(view: &View) -> &[u8] {
    // SAFETY: the loops hand a formula the views of selected rows alone, which
    // an instruction of this evaluation wrote, in the encoding the program
    // converted the operand to.
    E::bytes(unsafe { view.units::<E>() })
}
