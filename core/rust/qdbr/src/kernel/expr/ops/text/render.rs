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

//! SIZE_PRETTY, BAR and TO_CHAR of a BINARY, texts that
//! show a value.

use crate::allocator::AcVec;
use crate::kernel::error::KernelResult;
use crate::kernel::expr::errors::{ErrorKind, RowError};
use crate::kernel::expr::ops::kernels::V;
use crate::kernel::expr::ops::text::format::{short_digits, signed};
use crate::kernel::expr::ops::text::kernels::compute;
use crate::kernel::expr::ops::text::limit_of;
use crate::kernel::expr::ops::text::units::{store, Ascii, Units};
use crate::kernel::expr::ops::{convert_arg, Family};
use crate::kernel::expr::program::{Context, RawInstr};
use crate::kernel::expr::registry::{Args, Conversion, Cx, Kernel, Mode, Op};
use crate::kernel::expr::rows::{by_lanes, split};
use crate::kernel::expr::types::{nulls, tag, SqlType};
use crate::kernel::expr::vector::Vector;
use crate::kernel::expr::view::{Utf16, Utf8, View};
use std::simd::cmp::SimdPartialEq;

pub(in crate::kernel::expr::ops) const FAMILY: Family = Family::new(resolve);

fn resolve(
    raw: &RawInstr,
    cx: &Context,
    conversions: &mut AcVec<Option<Conversion>>,
) -> KernelResult<Option<Op>> {
    match (raw.name, raw.ty.tag(), raw.args.len()) {
        ("SIZE_PRETTY", tag::STRING, 1) => {
            convert_arg(raw, cx, 0, SqlType::LONG, Mode::Implicit, conversions)?;
            Ok(Some(Op::Kernel(Kernel::new(size_pretty, false))))
        }
        ("BAR", tag::VARCHAR, 4) => {
            for index in 0..3 {
                convert_arg(raw, cx, index, SqlType::DOUBLE, Mode::Implicit, conversions)?;
            }
            convert_arg(raw, cx, 3, SqlType::INT, Mode::Implicit, conversions)?;
            limit_of(raw.name, raw.imms, raw.args.len())?;
            Ok(Some(Op::Guarded {
                kernel: Kernel::new(bar, true),
                // Java reads the range and the width where the value is a
                // number, infinities included
                first: 0,
                guard: |tier, value, sel, kept| {
                    let is_number = by_lanes(|v: V<f64>| v.simd_eq(v).to_bitmask());
                    split::<f64, _>(tier, value, sel, is_number, kept, None)
                },
            }))
        }
        ("TO_CHAR_BINARY", tag::STRING, 1) => {
            let source = cx.arg_type(raw, 0)?.tag();
            if source == tag::NULL {
                convert_arg(raw, cx, 0, SqlType::BINARY, Mode::Implicit, conversions)?;
            } else if source != tag::BINARY {
                return Ok(None);
            }
            Ok(Some(Op::Kernel(Kernel::new(hex_dump, false))))
        }
        _ => Ok(None),
    }
}

/// `SizePrettyFunctionFactory.toSizePretty`: a number of bytes in the largest
/// unit it has one or more of.
fn size_pretty(cx: &mut Cx, args: &Args, out: &mut Vector) -> KernelResult<()> {
    let a = args.get(0)?;
    let sizes = a.per_row::<i64>(cx.rows)?;
    compute(
        cx,
        a.is_scalar(),
        out,
        #[inline(always)]
        |row, arena| {
            Ok(match sizes.at(row) {
                nulls::LONG => View::NULL,
                size => size_text(size).store::<Utf16>(arena)?,
            })
        },
    )
}

/// `SizePrettyFunctionFactory.toSizePretty`: the size in the largest unit it has
/// one of, with a digit after the point.
#[inline(always)]
fn size_text(size: i64) -> Ascii<16> {
    // a negative number has the largest unit
    let unit = (size as u64).checked_ilog2().unwrap_or(0) as usize / 10;
    let value = size as f32 / (1u64 << (10 * unit)) as f32;
    // `Numbers.append` with one digit after the point
    let tenths = ((value.abs() * 10.0) as f64 + 0.5) as u32;
    // four digits at most
    let (digits, count) = short_digits(tenths as u64 / 10);
    let tenth = b'0' + (tenths % 10) as u8;
    let end = [b'.', tenth, b' ', b"BKMGTPE"[unit], b'i', b'B', 0, 0];
    let text = digits as u128 | (u64::from_le_bytes(end) as u128) << (8 * count);
    let len = count + if unit > 0 { 6 } else { 4 };
    let (text, len) = signed(text, len, value < 0.0);
    Ascii { bytes: text.to_le_bytes(), len }
}

/// The bytes of a block character.
const BLOCK: usize = 3;

/// `BarFunctionFactory.render`: a bar of blocks as long as the value is large
/// in its range, to an eighth of a block.
fn bar(cx: &mut Cx, args: &Args, out: &mut Vector) -> KernelResult<()> {
    let (a, b, c, d) = (args.get(0)?, args.get(1)?, args.get(2)?, args.get(3)?);
    let is_shared = [a, b, c, d].iter().all(|operand| operand.is_scalar());
    let values = a.per_row::<f64>(cx.rows)?;
    let (mins, maxs) = (b.per_row::<f64>(cx.rows)?, c.per_row::<f64>(cx.rows)?);
    let widths = d.per_row::<i32>(cx.rows)?;
    let limit = limit_of("BAR", cx.imms, args.len())?;
    let position = cx.imms.get(args.len() + 1).copied().unwrap_or(0);
    compute(
        cx,
        is_shared,
        out,
        #[inline(always)]
        |row, arena| {
            let value = values.at(row);
            if value.is_nan() {
                // its other operands are unread
                return Ok(View::NULL);
            }
            let (min, max, width) = (mins.at(row), maxs.at(row), widths.at(row));
            if width <= 0 || min.is_nan() || max.is_nan() || min >= max {
                return Ok(View::NULL);
            }
            if width > limit {
                return Err(RowError::new(
                    ErrorKind::BarLimit,
                    [position, limit as i64, width as i64],
                )
                .into());
            }
            let share = (value.min(max).max(min) - min) / (max - min);
            let filled = share * width as f64;
            // an infinite range has no share, and no block
            let whole = filled as i32;
            let eighths = if whole < width {
                ((filled - whole as f64) * 8.0) as i32
            } else {
                0
            };
            let blocks = whole as usize + (eighths > 0) as usize;
            Ok(store::<Utf8>(
                arena,
                blocks * BLOCK,
                #[inline(always)]
                |to| {
                    for (index, to) in to.as_chunks_mut::<BLOCK>().0.iter_mut().enumerate() {
                        // from U+2588, a full block, down to U+258F, an eighth
                        *to = [0xE2, 0x96, 0x88];
                        if index == whole as usize {
                            to[2] += 8 - eighths as u8;
                        }
                    }
                    (blocks * BLOCK, blocks == 0)
                },
            )?)
        },
    )
}

/// The bytes a line of [`hex_dump`] shows, and its units: the offset of the
/// first in eight digits, a space and two digits for each, and an end of line.
const LINE_BYTES: usize = 16;
const LINE_UNITS: usize = 8 + 3 * LINE_BYTES + 1;

/// `Chars.toSink(BinarySequence, CharSink)`: the bytes in hexadecimal digits.
fn hex_dump(cx: &mut Cx, args: &Args, out: &mut Vector) -> KernelResult<()> {
    let a = args.get(0)?;
    let values = a.per_row::<View>(cx.rows)?;
    compute(
        cx,
        a.is_scalar(),
        out,
        #[inline(always)]
        |row, arena| {
            let value = values.at(row);
            if value.is_null() {
                return Ok(View::NULL);
            }
            // SAFETY: `compute` asks for selected rows of a BINARY operand.
            let bytes = unsafe { value.bytes(SqlType::BINARY) };
            let lines = bytes.len().div_ceil(LINE_BYTES);
            // the last line has no end
            let len = (lines * 9 + bytes.len() * 3).saturating_sub(1);
            Ok(store::<Utf16>(
                arena,
                len,
                #[inline(always)]
                |to| {
                    let lines = bytes.chunks(LINE_BYTES).zip(to.chunks_mut(LINE_UNITS));
                    for (index, (bytes, to)) in lines.enumerate() {
                        let offset = ((index * LINE_BYTES) as u32).to_be_bytes();
                        let (start, digits) = to.split_at_mut(8);
                        for (to, byte) in start.as_chunks_mut::<2>().0.iter_mut().zip(offset) {
                            *to = hex_units(byte);
                        }
                        let shown = digits.as_chunks_mut::<3>().0;
                        for (to, &byte) in shown.iter_mut().zip(bytes) {
                            let [high, low] = hex_units(byte);
                            *to = [Utf16::of_ascii(b' '), high, low];
                        }
                        if let Some(end) = digits.get_mut(3 * LINE_BYTES) {
                            *end = Utf16::of_ascii(b'\n');
                        }
                    }
                    (len, true)
                },
            )?)
        },
    )
}

/// The two digits of `byte`.
#[inline(always)]
fn hex_units(byte: u8) -> [[u8; 2]; 2] {
    [byte >> 4, byte & 15]
        .map(|digit| Utf16::of_ascii(digit + if digit < 10 { b'0' } else { b'a' - 10 }))
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn sizes_take_the_largest_unit() {
        for (size, expected) in [
            (0, "0.0 B"),
            (1, "1.0 B"),
            (1_023, "1023.0 B"),
            (1_024, "1.0 KiB"),
            (1_536, "1.5 KiB"),
            (1_048_575, "1024.0 KiB"),
            (1 << 20, "1.0 MiB"),
            (5 << 30, "5.0 GiB"),
            (7 << 40, "7.0 TiB"),
            (3 << 50, "3.0 PiB"),
            (i64::MAX, "8.0 EiB"),
            (-1, "-0.0 EiB"),
            (i64::MIN + 1, "-8.0 EiB"),
        ] {
            assert_eq!(size_text(size).as_bytes(), expected.as_bytes(), "{size}");
        }
    }
}
