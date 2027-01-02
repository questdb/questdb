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

//! The conversions between encodings: how a text reads in the encoding of an
//! operation, and a CHAR as a text.
//!
//! They are the same in every [`Mode`](crate::kernel::expr::registry::Mode)
//! and in a CAST: Java's text kernels have one `varchar` and one `string`.

use crate::kernel::error::KernelResult;
use crate::kernel::expr::arena::Arena;
use crate::kernel::expr::errors::Fault;
use crate::kernel::expr::ops::text::kernels::{compute, compute_on, RowView};
use crate::kernel::expr::ops::text::units::Short;
use crate::kernel::expr::ops::text::utf::{
    decode, decode_on, decode_spelled, encode, encode_spelled, narrow, widen, DECODE_SPARE,
    UTF8_BYTES_PER_UNIT,
};
use crate::kernel::expr::ops::Family;
use crate::kernel::expr::registry::{Args, Conversion, Cx, Kernel, KernelFn, Op, Role};
use crate::kernel::expr::types::{tag, SqlType};
use crate::kernel::expr::vector::{PerRow, Vector};
use crate::kernel::expr::view::{Encoding, Utf16, Utf8, View};
use crate::kernel::simd::Simd as Isa;

pub(in crate::kernel::expr::ops) const FAMILY: Family = Family::of_conversions(conversion);

fn conversion(source: SqlType, conversion: Conversion) -> Option<Op> {
    let run: KernelFn = match (source.tag(), conversion.target.tag()) {
        (tag::VARCHAR, tag::STRING) => {
            let kernel = Kernel::new(varchar_to_string, false);
            return Some(Op::Kernel(kernel.of_role(Role::Decoding)));
        }
        (tag::STRING, tag::VARCHAR) => string_to_varchar,
        (tag::CHAR, tag::STRING) => char_to_text::<Utf16>,
        (tag::CHAR, tag::VARCHAR) => char_to_text::<Utf8>,
        _ => return None,
    };
    Some(Op::Kernel(Kernel::new(run, false)))
}

struct VarcharToString<'a> {
    texts: PerRow<'a, View>,
}

impl RowView for VarcharToString<'_> {
    #[inline(always)]
    fn view<S: Isa>(&mut self, simd: S, row: usize, arena: &mut Arena) -> Result<View, Fault> {
        let text = self.texts.at(row);
        if text.is_empty() {
            return Ok(text);
        }
        // SAFETY: `compute_on` asks for selected rows, and the operand is a
        // VARCHAR.
        let bytes = unsafe { text.units::<Utf8>() };
        if let Some(short) = Short::of::<Utf8>(bytes, text.is_ascii()) {
            return Ok(short.store::<Utf16>(arena)?);
        }
        let is_ascii = text.is_ascii() || bytes.is_ascii();
        Ok(to_utf16_on(simd, bytes, is_ascii, arena)?.unwrap_or(View::NULL))
    }
}

/// A VARCHAR as a STRING: NULL when it is no UTF-8.
fn varchar_to_string(cx: &mut Cx, args: &Args, out: &mut Vector) -> KernelResult<()> {
    let a = args.get(0)?;
    let texts = a.per_row::<View>(cx.rows)?;
    compute_on(cx, a.is_scalar(), out, VarcharToString { texts })
}

/// `bytes` as a STRING using an already-dispatched SIMD tier token `simd`,
/// or `None` when they are no UTF-8.
#[inline(always)]
fn to_utf16_on<S: Isa>(
    simd: S,
    bytes: &[u8],
    is_ascii: bool,
    arena: &mut Arena,
) -> KernelResult<Option<View>> {
    let size = (bytes.len() + DECODE_SPARE) * 2;
    let target = arena.reserve(size, 1)?.as_chunks_mut::<2>().0;
    let len = if is_ascii {
        widen(bytes, &mut target[..bytes.len()]);
        bytes.len()
    } else {
        match decode_on(simd, bytes, target) {
            Some(len) => len,
            None => return Ok(None),
        }
    };
    let units = arena.commit(len * 2)?.as_chunks::<2>().0;
    View::text::<Utf16>(units, is_ascii).map(Some)
}

/// `bytes` as a STRING, or `None` when they are no UTF-8.
#[inline(always)]
pub(in crate::kernel) fn to_utf16(
    bytes: &[u8],
    is_ascii: bool,
    arena: &mut Arena,
) -> KernelResult<Option<View>> {
    let size = (bytes.len() + DECODE_SPARE) * 2;
    let target = arena.reserve(size, 1)?.as_chunks_mut::<2>().0;
    let len = if is_ascii {
        widen(bytes, &mut target[..bytes.len()]);
        bytes.len()
    } else {
        match decode(bytes, target) {
            Some(len) => len,
            None => return Ok(None),
        }
    };
    let units = arena.commit(len * 2)?.as_chunks::<2>().0;
    View::text::<Utf16>(units, is_ascii).map(Some)
}

/// A STRING as a VARCHAR.
fn string_to_varchar(cx: &mut Cx, args: &Args, out: &mut Vector) -> KernelResult<()> {
    let a = args.get(0)?;
    let texts = a.per_row::<View>(cx.rows)?;
    compute(
        cx,
        a.is_scalar(),
        out,
        #[inline(always)]
        |row, arena| {
            let text = texts.at(row);
            if text.is_empty() {
                return Ok(text);
            }
            // SAFETY: as in `varchar_to_string`, for a STRING.
            let units = unsafe { text.units::<Utf16>() };
            if let Some(short) = Short::of::<Utf16>(units, text.is_ascii()) {
                return Ok(short.store::<Utf8>(arena)?);
            }
            Ok(to_utf8(
                units,
                text.is_ascii() || Utf16::is_ascii(units),
                arena,
            )?)
        },
    )
}

#[inline(always)]
pub(in crate::kernel::expr::ops) fn to_utf8(
    units: &[[u8; 2]],
    is_ascii: bool,
    arena: &mut Arena,
) -> KernelResult<View> {
    let size = if is_ascii {
        narrow(units, arena.reserve(units.len(), 1)?);
        units.len()
    } else {
        encode(units, arena.reserve(units.len() * UTF8_BYTES_PER_UNIT, 1)?)
    };
    View::text::<Utf8>(arena.commit(size)?, is_ascii)
}

/// Encodes UTF-16 `view` to UTF-8 as Java's `String.getBytes(StandardCharsets.UTF_8)` does,
/// replacing each unpaired surrogate with `?`.
///
/// # Safety
/// As for [`View::units`].
pub(in crate::kernel::expr::ops) unsafe fn to_utf8_replacing(
    view: View,
    arena: &mut Arena,
) -> KernelResult<View> {
    if view.is_empty() {
        return Ok(view);
    }
    // SAFETY: forwarded to the caller.
    let units = unsafe { view.units::<Utf16>() };
    let is_ascii = view.is_ascii() || Utf16::is_ascii(units);
    if is_ascii {
        return to_utf8(units, true, arena);
    }
    let out = arena.reserve(units.len() * UTF8_BYTES_PER_UNIT, 1)?;
    let mut len = 0;
    for decoded in char::decode_utf16(units.iter().map(|&unit| u16::from_le_bytes(unit))) {
        let ch = decoded.unwrap_or('?');
        len += ch.encode_utf8(&mut out[len..]).len();
    }
    let is_out_ascii = out[..len].is_ascii();
    View::text::<Utf8>(arena.commit(len)?, is_out_ascii)
}

/// The text of `view`, which has the other encoding, in the encoding `E`, or `None` for one
/// that `E` does not spell: a VARCHAR that is no UTF-8, or a STRING that has a surrogate
/// without its other half.
///
/// # Safety
/// As for [`View::units`].
pub(in crate::kernel::expr::ops) unsafe fn respelled<E: Encoding>(
    view: View,
    arena: &mut Arena,
) -> KernelResult<Option<View>> {
    if view.is_empty() {
        return Ok(Some(view));
    }
    if E::TYPE == SqlType::VARCHAR {
        // SAFETY: forwarded to the caller.
        let units = unsafe { view.units::<Utf16>() };
        let mut chars = char::decode_utf16(units.iter().map(|&unit| u16::from_le_bytes(unit)));
        if chars.any(|char| char.is_err()) {
            return Ok(None);
        }
        return to_utf8(units, Utf16::is_ascii(units), arena).map(Some);
    }
    // SAFETY: forwarded to the caller.
    let bytes = unsafe { view.units::<Utf8>() };
    to_utf16(bytes, bytes.is_ascii(), arena)
}

/// The text of `view`, which has the other encoding and is no NULL, in the encoding `E`, as
/// `Utf8s.equalsUtf16` reads the VARCHAR of the two, malformed or not: the only STRING that
/// equals a VARCHAR, or `None` where there is none, and one of the VARCHARs that equal a STRING.
///
/// # Safety
/// As for [`View::units`].
pub(in crate::kernel::expr::ops) unsafe fn spelled<E: Encoding>(
    view: View,
    arena: &mut Arena,
) -> KernelResult<Option<View>> {
    if view.is_empty() {
        return Ok(Some(view));
    }
    if E::TYPE == SqlType::VARCHAR {
        // SAFETY: forwarded to the caller.
        let units = unsafe { view.units::<Utf16>() };
        let size = encode_spelled(units, arena.reserve(units.len() * UTF8_BYTES_PER_UNIT, 1)?);
        return View::text::<Utf8>(arena.commit(size)?, Utf16::is_ascii(units)).map(Some);
    }
    // SAFETY: forwarded to the caller.
    let bytes = unsafe { view.units::<Utf8>() };
    let target = arena.reserve(bytes.len() * 2, 1)?.as_chunks_mut::<2>().0;
    let Some(len) = decode_spelled(bytes, target) else {
        return Ok(None);
    };
    let units = arena.commit(len * 2)?.as_chunks::<2>().0;
    View::text::<Utf16>(units, bytes.is_ascii()).map(Some)
}

/// The text of a CHAR: the CHAR 0 is NULL.
fn char_to_text<E: FromChar>(cx: &mut Cx, args: &Args, out: &mut Vector) -> KernelResult<()> {
    let a = args.get(0)?;
    let chars = a.per_row::<u16>(cx.rows)?;
    compute(
        cx,
        a.is_scalar(),
        out,
        #[inline(always)]
        |row, arena| match chars.at(row) {
            0 => Ok(View::NULL),
            c => Ok(E::from_char(c, arena)?),
        },
    )
}

trait FromChar: Encoding {
    fn from_char(c: u16, arena: &mut Arena) -> KernelResult<View>;
}

impl FromChar for Utf16 {
    fn from_char(c: u16, arena: &mut Arena) -> KernelResult<View> {
        let text = arena.store(&c.to_le_bytes(), 1)?;
        View::text::<Utf16>(text.as_chunks::<2>().0, c < 0x80)
    }
}

impl FromChar for Utf8 {
    fn from_char(c: u16, arena: &mut Arena) -> KernelResult<View> {
        to_utf8(&[c.to_le_bytes()], c < 0x80, arena)
    }
}
