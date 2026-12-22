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

//! BASE64 and FROM_BASE64: base64 with the alphabet of RFC 4648 that has `+` and
//! `/`.
//!
//! Both convert 32 characters, 24 bytes, at a time. A vector has no table of
//! 64 entries on every tier, so each character maps through the range it lies
//! in: a range adds the same number to all its characters.

use crate::allocator::{AcVec, QdbAllocator};
use crate::kernel::error::KernelResult;
use crate::kernel::expr::arena::Arena;
use crate::kernel::expr::errors::{ErrorKind, Fault, RowError};
use crate::kernel::expr::ops::text::kernels::compute;
use crate::kernel::expr::ops::text::text_arg;
use crate::kernel::expr::ops::text::utf::{decode as decode_utf8, widen};
use crate::kernel::expr::ops::{convert_arg, Family};
use crate::kernel::expr::prepared::{Prepared, PreparedKernel, Preparer, SetupArgs, SetupCx};
use crate::kernel::expr::program::{Context, RawInstr};
use crate::kernel::expr::registry::{Args, Conversion, Cx, Kernel, Mode, Op, Scope};
use crate::kernel::expr::types::{tag, SqlType};
use crate::kernel::expr::vector::Vector;
use crate::kernel::expr::view::{Encoding, Utf16, Utf8, View};
use std::simd::cmp::{SimdOrd, SimdPartialOrd};
use std::simd::num::SimdUint;
use std::simd::{simd_swizzle, Mask, Select, Simd, ToBytes};

type Unit16 = <Utf16 as Encoding>::Unit;

/// The characters a vector holds, and the bytes they encode.
const CHARS: usize = 32;
const BYTES: usize = CHARS / 4 * 3;

type Block = Simd<u8, CHARS>;

const ALPHABET: &[u8; 64] = b"ABCDEFGHIJKLMNOPQRSTUVWXYZabcdefghijklmnopqrstuvwxyz0123456789+/";

pub(in crate::kernel::expr::ops) const FAMILY: Family = Family::new(resolve);

fn resolve(
    raw: &RawInstr,
    cx: &Context,
    conversions: &mut AcVec<Option<Conversion>>,
) -> KernelResult<Option<Op>> {
    match (raw.name, raw.ty.tag(), raw.args.len()) {
        ("BASE64", tag::STRING, 2) => {
            if cx.arg(raw, 1)?.scope == Scope::Row {
                return Ok(None);
            }
            convert_arg(raw, cx, 0, SqlType::BINARY, Mode::Implicit, conversions)?;
            convert_arg(raw, cx, 1, SqlType::INT, Mode::Implicit, conversions)?;
            Ok(Some(Op::Prepared(Preparer {
                name: "BASE64",
                prepare: prepare_encoder,
                setup: SetupArgs::at(1),
                can_fail: false,
            })))
        }
        ("FROM_BASE64", tag::BINARY, 1) => {
            // the alphabet is ASCII, so a VARCHAR needs no conversion
            if cx.arg_type(raw, 0)?.tag() == tag::VARCHAR {
                let kernel = Kernel::new("FROM_BASE64_VARCHAR", decode_texts::<Utf8>, true);
                return Ok(Some(Op::Kernel(kernel)));
            }
            Ok(
                text_arg(raw, cx, 0, SqlType::STRING, conversions)?.then_some(Op::Kernel(
                    Kernel::new("FROM_BASE64", decode_texts::<Utf16>, true),
                )),
            )
        }
        _ => Ok(None),
    }
}

/// The immediates of a BASE64 after the types of its arguments: the most
/// bytes the server encodes, and the position of the limit in the query.
const SERVER_LIMIT: usize = 2;
const LIMIT_POSITION: usize = 3;

fn prepare_encoder(cx: &SetupCx, args: &Args) -> Result<Prepared, Fault> {
    let limit = args.get(1)?.first::<i32>()? as i64;
    if limit < 1 {
        let position = cx.imm(LIMIT_POSITION)?;
        return Err(RowError::new(ErrorKind::Base64Limit, [position]).into());
    }
    let limit = limit.min(cx.imm(SERVER_LIMIT)?).max(0) as usize;
    Ok(Prepared::new(Encoder { limit }, cx.allocator)?)
}

/// BASE64 of the first bytes of a value.
struct Encoder {
    limit: usize,
}

impl PreparedKernel for Encoder {
    type Scratch = ();

    fn scratch(&self, _allocator: &QdbAllocator) -> KernelResult<()> {
        Ok(())
    }

    fn run(&self, cx: &mut Cx, args: &Args, _: &mut (), out: &mut Vector) -> KernelResult<()> {
        let limit = self.limit;
        let values = args.get(0)?;
        let views = values.per_row::<View>(cx.rows)?;
        compute(
            cx,
            values.is_scalar(),
            out,
            #[inline(always)]
            |row, arena| {
                let view = views.at(row);
                if view.is_null() {
                    return Ok(View::NULL);
                }
                // SAFETY: `compute` asks for selected rows, and the operand is
                // BINARY.
                let bytes = unsafe { view.bytes(SqlType::BINARY) };
                let bytes = bytes.get(..limit).unwrap_or(bytes);
                let size = bytes.len().div_ceil(3) * 4 * size_of::<Unit16>();
                let (units, _) = arena.reserve(size, 1)?.as_chunks_mut::<2>();
                encode(bytes, units);
                let (units, _) = arena.commit(size)?.as_chunks::<2>();
                Ok(View::text::<Utf16>(units, true)?)
            },
        )
    }
}

/// Writes `bytes` as base64 into `out`, which is as long as that is.
#[inline(always)]
fn encode(bytes: &[u8], out: &mut [Unit16]) {
    let (chunks, rest) = bytes.as_chunks::<BYTES>();
    let (outs, out_rest) = out.split_at_mut(chunks.len() * CHARS);
    for (chunk, out) in chunks.iter().zip(outs.as_chunks_mut::<CHARS>().0) {
        widen(&encode_block(chunk).to_array(), out);
    }
    let mut chunk = [0; BYTES];
    chunk[..rest.len()].copy_from_slice(rest);
    let mut chars = encode_block(&chunk).to_array();
    // a byte that is not there leaves a character without bits
    chars[(rest.len() * 4).div_ceil(3)..].fill(b'=');
    if let Some(chars) = chars.get(..out_rest.len()) {
        widen(chars, out_rest);
    }
}

/// The 32 characters of 24 bytes.
#[inline(always)]
fn encode_block(bytes: &[u8; BYTES]) -> Block {
    let bytes = Simd::<u8, BYTES>::from_array(*bytes);
    // each lane has the 3 bytes of 4 characters, the first highest
    #[rustfmt::skip]
    let groups: Block = simd_swizzle!(bytes, [
        2, 1, 0, 0, 5, 4, 3, 3, 8, 7, 6, 6, 11, 10, 9, 9,
        14, 13, 12, 12, 17, 16, 15, 15, 20, 19, 18, 18, 23, 22, 21, 21,
    ]);
    let groups = Simd::<u32, 8>::from_le_bytes(groups);
    let digit = |shift: u32, at: u32| {
        (groups >> Simd::splat(shift) & Simd::splat(0x3F)) << Simd::splat(8 * at)
    };
    let digits = (digit(18, 0) | digit(12, 1) | digit(6, 2) | digit(0, 3)).to_le_bytes();
    let from = |first: u8, above: u8, chars: Block| {
        digits
            .simd_ge(Simd::splat(first))
            .select(digits + Simd::splat(above.wrapping_sub(first)), chars)
    };
    let chars = digits + Simd::splat(b'A');
    let chars = from(26, b'a', chars);
    let chars = from(52, b'0', chars);
    let chars = from(62, b'+', chars);
    from(63, b'/', chars)
}

/// A text of base64, in either encoding.
trait Encoded: Encoding {
    /// `units` as bytes, where one that is not ASCII is no character of the
    /// alphabet.
    fn load(units: &[Self::Unit; CHARS]) -> Block;

    /// `unit` as a byte, likewise.
    fn byte(unit: Self::Unit) -> u8;

    /// The UTF-16 of `text`, written into `arena` unless it is, or `None` when
    /// it has none.
    fn units<'a>(
        text: &'a [Self::Unit],
        arena: &'a mut Arena,
    ) -> KernelResult<Option<&'a [Unit16]>>;
}

impl Encoded for Utf8 {
    #[inline(always)]
    fn load(units: &[u8; CHARS]) -> Block {
        Simd::from_array(*units)
    }

    #[inline(always)]
    fn byte(unit: u8) -> u8 {
        unit
    }

    fn units<'a>(text: &'a [u8], arena: &'a mut Arena) -> KernelResult<Option<&'a [Unit16]>> {
        let (units, _) = arena.reserve(text.len() * 2, 1)?.as_chunks_mut::<2>();
        let Some(len) = decode_utf8(text, units) else {
            return Ok(None);
        };
        Ok(Some(arena.commit(len * 2)?.as_chunks::<2>().0))
    }
}

impl Encoded for Utf16 {
    #[inline(always)]
    fn load(units: &[Unit16; CHARS]) -> Block {
        let units: [u16; CHARS] = units.map(u16::from_le_bytes);
        Simd::from_array(units)
            .simd_min(Simd::splat(u8::MAX as u16))
            .cast()
    }

    #[inline(always)]
    fn byte([low, high]: Unit16) -> u8 {
        if high == 0 {
            low
        } else {
            u8::MAX
        }
    }

    fn units<'a>(text: &'a [Unit16], _arena: &'a mut Arena) -> KernelResult<Option<&'a [Unit16]>> {
        Ok(Some(text))
    }
}

fn decode_texts<E: Encoded>(cx: &mut Cx, args: &Args, out: &mut Vector) -> KernelResult<()> {
    let values = args.get(0)?;
    let views = values.per_row::<View>(cx.rows)?;
    compute(
        cx,
        values.is_scalar(),
        out,
        #[inline(always)]
        |row, arena| {
            let view = views.at(row);
            if view.is_null() {
                return Ok(View::NULL);
            }
            // SAFETY: `compute` asks for selected rows, and the operand is a
            // text in this encoding.
            let text = unsafe { view.units::<E>() };
            // the padding means nothing
            let padding = text.iter().rev().take_while(|&&unit| E::byte(unit) == b'=');
            let digits = &text[..text.len() - padding.count()];
            let size = digits.len() * 3 / 4;
            // a digit without another one encodes no byte
            let is_whole = digits.len() % 4 != 1;
            if is_whole && decode::<E>(digits, arena.reserve(size + CHARS, 1)?) {
                return Ok(View::binary(arena.commit(size)?));
            }
            fail::<E>(text, digits.len(), arena)
        },
    )
}

/// Decodes `digits` into `out`, which has [`CHARS`] bytes more than that
/// takes, and returns whether every one is in the alphabet.
#[inline(always)]
fn decode<E: Encoded>(digits: &[E::Unit], out: &mut [u8]) -> bool {
    let (chunks, rest) = digits.as_chunks::<CHARS>();
    let mut at = 0;
    let mut is_valid = true;
    let mut put = |chars: Block| {
        let (block, valid) = decode_block(chars);
        is_valid &= valid;
        // what follows the block overwrites what it has too much
        if let Some(out) = out.get_mut(at..).and_then(|out| out.first_chunk_mut()) {
            *out = block.to_array();
        }
        at += BYTES;
    };
    for chunk in chunks {
        put(E::load(chunk));
    }
    if !rest.is_empty() {
        let mut chars = [b'A'; CHARS];
        for (char, &unit) in chars.iter_mut().zip(rest) {
            *char = E::byte(unit);
        }
        put(Simd::from_array(chars));
    }
    is_valid
}

/// The 24 bytes, and 8 more, of 32 characters, and whether each is in the
/// alphabet.
#[inline(always)]
fn decode_block(chars: Block) -> (Block, bool) {
    let none = Block::splat(0);
    let mut digits = none;
    let mut found = Mask::splat(false);
    for (first, count, digit) in [
        (b'A', 26, 0u8),
        (b'a', 26, 26),
        (b'0', 10, 52),
        (b'+', 1, 62),
        (b'/', 1, 63),
    ] {
        let at = chars - Simd::splat(first);
        let is_in = at.simd_lt(Simd::splat(count));
        digits |= is_in.select(at + Simd::splat(digit), none);
        found |= is_in;
    }
    // 4 digits of 6 bits, the first lowest, to 3 bytes, the first highest
    let groups = Simd::<u32, 8>::from_le_bytes(digits);
    let bits = |at: u32, shift: u32| {
        (groups >> Simd::splat(8 * at) & Simd::splat(0x3F)) << Simd::splat(shift)
    };
    let bytes = (bits(0, 18) | bits(1, 12) | bits(2, 6) | bits(3, 0)).to_le_bytes();
    #[rustfmt::skip]
    let bytes = simd_swizzle!(bytes, [
        2, 1, 0, 6, 5, 4, 10, 9, 8, 14, 13, 12, 18, 17, 16, 22,
        21, 20, 26, 25, 24, 30, 29, 28, 3, 3, 3, 3, 3, 3, 3, 3,
    ]);
    (bytes, found.all())
}

/// Why `text`, whose digits are its first `digits` units, does not decode.
#[cold]
#[inline(never)]
fn fail<E: Encoded>(text: &[E::Unit], digits: usize, arena: &mut Arena) -> Result<View, Fault> {
    let Some(units) = E::units(text, arena)? else {
        // Java reads a VARCHAR that is no UTF-8 as NULL
        return Ok(View::NULL);
    };
    // the units of the text that follow the digits are as many in UTF-16
    let digits = units.len() - (text.len() - digits);
    // Java looks at a digit without another one last, and not at what it is
    let read = digits - (digits % 4 == 1) as usize;
    let is_digit = |unit: &Unit16| ALPHABET.contains(&Utf16::byte(*unit));
    Err(match units[..read].iter().find(|unit| !is_digit(unit)) {
        Some(&unit) => {
            let unit = u16::from_le_bytes(unit) as i64;
            RowError::new(ErrorKind::Base64Character, [unit])
        }
        None => RowError::new(
            ErrorKind::Base64Length,
            [units.as_ptr() as i64, units.len() as i64],
        ),
    }
    .into())
}

#[cfg(test)]
mod tests {
    use super::*;

    /// The definition: 6 bits at a time.
    fn model(bytes: &[u8]) -> String {
        let mut out = String::new();
        for chunk in bytes.chunks(3) {
            let mut group = [0; 3];
            group[..chunk.len()].copy_from_slice(chunk);
            let bits = (group[0] as u32) << 16 | (group[1] as u32) << 8 | group[2] as u32;
            for at in 0..4 {
                out.push(if at > chunk.len() {
                    '='
                } else {
                    ALPHABET[(bits >> (18 - 6 * at) & 63) as usize] as char
                });
            }
        }
        out
    }

    #[test]
    fn encodes_and_decodes_every_length() {
        assert_eq!(
            model(b"Many hands make light work."),
            "TWFueSBoYW5kcyBtYWtlIGxpZ2h0IHdvcmsu"
        );
        assert_eq!(model(b"Ma"), "TWE=");
        for len in 0..200usize {
            let bytes: Vec<u8> = (0..len).map(|at| (at * 151 + len * 7) as u8).collect();
            let expected = model(&bytes);
            let mut units = vec![[0; 2]; expected.len()];
            encode(&bytes, &mut units);
            let text: Vec<u8> = units.iter().map(|unit| unit[0]).collect();
            assert_eq!(text, expected.as_bytes(), "{len}");
            let digits = expected.trim_end_matches('=');
            let mut out = vec![0; len + CHARS];
            assert!(decode::<Utf8>(digits.as_bytes(), &mut out));
            assert_eq!(out[..len], bytes);
            assert!(decode::<Utf16>(&units[..digits.len()], &mut out));
            assert_eq!(out[..len], bytes);
        }
    }

    #[test]
    fn rejects_every_byte_outside_the_alphabet() {
        for byte in 0..=u8::MAX {
            for at in [0, 31, 32, 33] {
                let mut digits = [b'x'; 34];
                digits[at] = byte;
                let mut out = [0; 64];
                let is_valid = ALPHABET.contains(&byte);
                assert_eq!(decode::<Utf8>(&digits, &mut out), is_valid, "{byte} {at}");
                let wide = digits.map(|byte| [byte, 0]);
                assert_eq!(decode::<Utf16>(&wide, &mut out), is_valid, "{byte} {at}");
                // the unit whose low byte is a digit
                let wide = digits.map(|byte| [byte, (byte == digits[at]) as u8]);
                assert!(!decode::<Utf16>(&wide, &mut out), "{byte} {at}");
            }
        }
    }
}
