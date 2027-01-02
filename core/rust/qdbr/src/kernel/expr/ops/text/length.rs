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

//! The lengths: of a text in characters, and of a text or
//! a BINARY in bytes. The length of NULL is -1.
//!
//! Java computes the length of what SUBSTRING, LPAD, RPAD and TO_CHAR of a
//! BINARY return from the lengths of their operands, without the text and
//! without its errors: `length(substring(s, 1, -1))` is 0, where the text
//! fails. The lowering writes such a length as an operation of its own:
//! `SUBSTRING_LENGTH(LENGTH_STR(s), start, length)`,
//! `PAD_LENGTH(LENGTH_STR(s), length, LENGTH_STR(fill))` and
//! `TO_CHAR_BINARY_LENGTH(LENGTH_BINARY(b))`.

use crate::allocator::{AcVec, QdbAllocator};
use crate::kernel::error::KernelResult;
use crate::kernel::expr::errors::Fault;
use crate::kernel::expr::input::{load_lengths_cached, ColumnDesc, DictLengthCache};
use crate::kernel::expr::ops::blocks;
use crate::kernel::expr::ops::kernels::{splat, LANES, V};
use crate::kernel::expr::ops::text::kernels::{
    binary_lengths, heads, is_ascii, is_null, lengths, map1, Views,
};
use crate::kernel::expr::ops::text::text_arg;
use crate::kernel::expr::ops::text::utf::count_chars;
use crate::kernel::expr::ops::{convert_arg, Family};
use crate::kernel::expr::prepared::{
    PrepareFn, Prepared, PreparedKernel, Preparer, SetupArgs, SetupCx,
};
use crate::kernel::expr::program::{Context, RawInstr};
use crate::kernel::expr::registry::{Args, Conversion, Cx, Kernel, Mode, Op};
use crate::kernel::expr::types::{nulls, tag, SqlType};
use crate::kernel::expr::vector::Vector;
use crate::kernel::expr::view::Utf8;
use std::simd::cmp::{SimdOrd, SimdPartialEq, SimdPartialOrd};
use std::simd::num::{SimdInt, SimdUint};
use std::simd::{Mask, Select};

const INT_NULL: i32 = nulls::INT;
/// `TableUtils.NULL_LEN`.
const NULL_LEN: i64 = -1;

const KIND_STR: u8 = 0;
const KIND_VARCHAR: u8 = 1;
const KIND_BYTES: u8 = 2;
const KIND_BINARY: u8 = 3;

const PAD_LENGTH: Kernel = Kernel::new(pad_length, false);
const SUBSTRING_LENGTH: Kernel = Kernel::new(substring_length, false);
const TO_CHAR_BINARY_LENGTH: Kernel = Kernel::new(to_char_binary_length, false);

pub(in crate::kernel::expr::ops) const FAMILY: Family = Family::new(resolve);

fn resolve(
    raw: &RawInstr,
    cx: &Context,
    conversions: &mut AcVec<Option<Conversion>>,
) -> KernelResult<Option<Op>> {
    if let Some((kernel, count)) = match raw.name {
        "SUBSTRING_LENGTH" => Some((SUBSTRING_LENGTH, 3)),
        "PAD_LENGTH" => Some((PAD_LENGTH, raw.args.len().clamp(2, 3))),
        "TO_CHAR_BINARY_LENGTH" => Some((TO_CHAR_BINARY_LENGTH, 1)),
        _ => None,
    } {
        if raw.args.len() != count || raw.ty != SqlType::INT {
            return Ok(None);
        }
        for index in 0..count {
            convert_arg(raw, cx, index, raw.ty, Mode::Implicit, conversions)?;
        }
        return Ok(Some(Op::Kernel(kernel)));
    }
    let (kernel, prepare, encoding): (Kernel, PrepareFn, _) = match raw.name {
        "LENGTH_STR" => (
            Kernel::new(length_units, false),
            prepare_length::<KIND_STR>,
            SqlType::STRING,
        ),
        "LENGTH_VARCHAR" => (
            Kernel::new(length_varchar, false),
            prepare_length::<KIND_VARCHAR>,
            SqlType::VARCHAR,
        ),
        "LENGTH_BYTES" => (
            Kernel::new(length_units, false),
            prepare_length::<KIND_BYTES>,
            SqlType::VARCHAR,
        ),
        "LENGTH_BINARY" => (
            Kernel::new(length_binary, false),
            prepare_length::<KIND_BINARY>,
            SqlType::BINARY,
        ),
        _ => return Ok(None),
    };
    if raw.args.len() != 1 || !matches!(raw.ty.tag(), tag::INT | tag::LONG) {
        return Ok(None);
    }
    let is_direct_column =
        matches!(cx.arg(raw, 0)?.op, Op::Column { .. }) && cx.arg_type(raw, 0)? == encoding;
    if encoding == SqlType::BINARY {
        if cx.arg_type(raw, 0)? != encoding {
            return Ok(None);
        }
    } else if !text_arg(raw, cx, 0, encoding, conversions)? {
        return Ok(None);
    }
    if is_direct_column {
        Ok(Some(Op::Prepared(
            Preparer::new(prepare, SetupArgs::NONE).on_column(0),
        )))
    } else {
        Ok(Some(Op::Kernel(kernel)))
    }
}

struct LengthKernel<const KIND: u8>;

fn prepare_length<const KIND: u8>(cx: &SetupCx, _args: &Args) -> Result<Prepared, Fault> {
    Ok(Prepared::new(LengthKernel::<KIND>, cx.allocator)?)
}

impl<const KIND: u8> PreparedKernel for LengthKernel<KIND> {
    type Scratch = DictLengthCache;

    fn scratch(&self, allocator: &QdbAllocator) -> KernelResult<DictLengthCache> {
        Ok(DictLengthCache::new(allocator.clone()))
    }

    fn open(
        &self,
        scratch: &mut DictLengthCache,
        _services: &crate::kernel::expr::services::Services,
    ) -> KernelResult<()> {
        scratch.clear();
        Ok(())
    }

    fn renew(
        &self,
        scratch: &mut DictLengthCache,
        excess: &mut crate::kernel::lists::Excess,
    ) -> bool {
        scratch.renew(excess)
    }

    fn run(
        &self,
        cx: &mut Cx,
        args: &Args,
        _: &mut DictLengthCache,
        out: &mut Vector,
    ) -> KernelResult<()> {
        match KIND {
            KIND_STR | KIND_BYTES => length_units(cx, args, out),
            KIND_VARCHAR => length_varchar(cx, args, out),
            _ => length_binary(cx, args, out),
        }
    }

    unsafe fn run_on(
        &self,
        desc: &ColumnDesc,
        column: u32,
        cx: &mut Cx,
        cache: &mut DictLengthCache,
        out: &mut Vector,
    ) -> KernelResult<()> {
        let (expected, is_chars) = match KIND {
            KIND_STR => (SqlType::STRING, false),
            KIND_VARCHAR => (SqlType::VARCHAR, true),
            KIND_BYTES => (SqlType::VARCHAR, false),
            _ => (SqlType::BINARY, false),
        };
        // SAFETY: forwarded to the caller.
        unsafe { load_lengths_cached(desc, column, expected, is_chars, cx, Some(cache), out) }
    }
}

fn length_units(cx: &mut Cx, args: &Args, out: &mut Vector) -> KernelResult<()> {
    write(
        cx,
        args,
        out,
        #[inline(always)]
        |views| {
            let heads = heads(views);
            is_null(heads).select(splat(NULL_LEN), lengths(heads).cast::<i64>())
        },
    )
}

fn length_varchar(cx: &mut Cx, args: &Args, out: &mut Vector) -> KernelResult<()> {
    write(
        cx,
        args,
        out,
        #[inline(always)]
        |views| {
            let heads = heads(views);
            let sizes = lengths(heads).cast::<i64>();
            // NULL, empty, flagged ASCII, and <= 4-byte views whose inline prefix is ASCII need no scan.
            let is_short_ascii = sizes.simd_le(splat(4))
                & (heads & splat(0x8080_8080_0000_0000u64)).simd_eq(splat(0));
            let is_known =
                is_null(heads) | sizes.simd_eq(splat(0)) | is_ascii(heads) | is_short_ascii;
            if is_known.all() {
                return is_null(heads).select(splat(NULL_LEN), sizes);
            }
            let mut out = [NULL_LEN; LANES];
            for (out, view) in out.iter_mut().zip(views) {
                if view.is_ascii() {
                    *out = view.len() as i64;
                } else if !view.is_null() {
                    // SAFETY: the loop hands over the views of selected rows, in
                    // the encoding the program converted the operand to.
                    *out = count_chars(unsafe { view.units::<Utf8>() }) as i64;
                }
            }
            V::from_array(out)
        },
    )
}

fn length_binary(cx: &mut Cx, args: &Args, out: &mut Vector) -> KernelResult<()> {
    write(
        cx,
        args,
        out,
        #[inline(always)]
        |views| {
            let heads = heads(views);
            is_null(heads).select(splat(NULL_LEN), binary_lengths(heads).cast::<i64>())
        },
    )
}

/// `SubStringFunctionFactory.sliceLength`.
fn substring_length(cx: &mut Cx, args: &Args, out: &mut Vector) -> KernelResult<()> {
    let null: V<i32> = splat(NULL_LEN as i32);
    blocks::map::<i32, i32, 3>(
        cx,
        [args.get(0)?, args.get(1)?, args.get(2)?],
        out,
        #[inline(always)]
        |[chars, start, length]| {
            let is_null = chars.simd_eq(null)
                | start.simd_eq(splat(INT_NULL))
                | length.simd_eq(splat(INT_NULL));
            let from = (start - splat(1)).simd_max(splat(0));
            // Java's sum wraps, as this one does
            let end = start + length;
            let is_empty = length.simd_eq(splat(0)) | from.simd_gt(chars) | end.simd_lt(splat(1));
            let kept = (chars.simd_min(end - splat(1)) - from).simd_max(splat(0));
            is_null.select(null, is_empty.select(splat(0), kept))
        },
    )
}

/// `getStrLen` of `LPadStrFunctionFactory`, and of `LPadFunctionFactory`
/// without the characters of a fill.
fn pad_length(cx: &mut Cx, args: &Args, out: &mut Vector) -> KernelResult<()> {
    let fill = if args.len() == 3 {
        args.get(2)?
    } else {
        args.get(0)?
    };
    let has_fill = args.len() == 3;
    blocks::map::<i32, i32, 3>(
        cx,
        [args.get(0)?, args.get(1)?, fill],
        out,
        #[inline(always)]
        move |[chars, length, fill]| {
            let is_filled = fill.simd_gt(splat(0)) | Mask::splat(!has_fill);
            let is_padded = chars.simd_ge(splat(0)) & length.simd_ge(splat(0)) & is_filled;
            is_padded.select(length, splat(NULL_LEN as i32))
        },
    )
}

/// `ToCharBinFunctionFactory.lengthOf`: a line shows 16 bytes in 57 characters
/// with its end, which the last line does not have.
fn to_char_binary_length(cx: &mut Cx, args: &Args, out: &mut Vector) -> KernelResult<()> {
    blocks::map::<i32, i32, 1>(
        cx,
        [args.get(0)?],
        out,
        #[inline(always)]
        |[bytes]| {
            // the bytes of a value are at least 0, and those of NULL -1
            let last = bytes & splat(15);
            let lines = (bytes >> splat(4)) * splat(57);
            let whole = lines - splat(1);
            let partial = lines + last * splat(3) + splat(8);
            let length = last.simd_eq(splat(0)).select(whole, partial);
            bytes
                .simd_lt(splat(0))
                .select(splat(NULL_LEN as i32), length)
        },
    )
}

/// Writes the lengths `f` computes in the type of the instruction.
#[inline(always)]
fn write(
    cx: &mut Cx,
    args: &Args,
    out: &mut Vector,
    f: impl Fn(&Views) -> V<i64> + Copy,
) -> KernelResult<()> {
    let a = args.get(0)?;
    if cx.ty.tag() == tag::LONG {
        map1(cx, a, out, f)
    } else {
        map1(
            cx,
            a,
            out,
            #[inline(always)]
            |views| f(views).cast::<i32>(),
        )
    }
}
