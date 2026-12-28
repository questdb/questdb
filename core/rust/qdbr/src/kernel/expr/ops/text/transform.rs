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

//! The transforms of text to text: LOWER and UPPER, TRIM, LTRIM and
//! RTRIM, and QUOTE_IDENT.
//!
//! LOWER and UPPER give a STRING whatever they read, unit by unit as
//! `Character` maps a `char`. A trimmed text, and an identifier that needs no
//! quotes, is the text itself or a slice of it.

use crate::allocator::AcVec;
use crate::kernel::error::KernelResult;
use crate::kernel::expr::arena::Arena;
use crate::kernel::expr::ops::kernels::{splat, ALL_LANES, LANES};
use crate::kernel::expr::ops::text::kernels::{compute, heads, lengths, map_views1};
use crate::kernel::expr::ops::text::text_arg;
use crate::kernel::expr::ops::text::unicode::{is_letter_or_digit, CaseMap, TO_LOWER, TO_UPPER};
use crate::kernel::expr::ops::text::units::{copy_units, store, Short, Units};
use crate::kernel::expr::ops::text::utf::{decode, DECODE_SPARE};
use crate::kernel::expr::ops::Family;
use crate::kernel::expr::program::{Context, RawInstr};
use crate::kernel::expr::registry::{Args, Conversion, Cx, Kernel, KernelFn, Op};
use crate::kernel::expr::types::{tag, SqlType};
use crate::kernel::expr::vector::Vector;
use crate::kernel::expr::view::{map_units, Encoding, Utf16, Utf8, View};
use std::simd::cmp::{SimdPartialEq, SimdPartialOrd};
use std::simd::{Select, Simd};

pub(in crate::kernel::expr::ops) const FAMILY: Family = Family::new(resolve);

fn resolve(
    raw: &RawInstr,
    cx: &Context,
    conversions: &mut AcVec<Option<Conversion>>,
) -> KernelResult<Option<Op>> {
    if raw.args.len() != 1 || !matches!(raw.ty.tag(), tag::STRING | tag::VARCHAR) {
        return Ok(None);
    }
    let is_utf8 = raw.ty.tag() == tag::VARCHAR;
    // a VARCHAR changes its case on the way to a STRING
    let reads_utf8 = is_utf8 || cx.arg_type(raw, 0)?.tag() == tag::VARCHAR;
    let run: KernelFn = match (raw.name, is_utf8) {
        ("LOWER", false) if reads_utf8 => change_utf8::<false>,
        ("UPPER", false) if reads_utf8 => change_utf8::<true>,
        ("LOWER", false) => change_utf16::<false>,
        ("UPPER", false) => change_utf16::<true>,
        ("TRIM", false) => trim::<Utf16, true, true>,
        ("LTRIM", false) => trim::<Utf16, true, false>,
        ("RTRIM", false) => trim::<Utf16, false, true>,
        ("TRIM", true) => trim::<Utf8, true, true>,
        ("LTRIM", true) => trim::<Utf8, true, false>,
        ("RTRIM", true) => trim::<Utf8, false, true>,
        ("QUOTE_IDENT", false) => quote::<Utf16>,
        ("QUOTE_IDENT", true) => quote::<Utf8>,
        _ => return Ok(None),
    };
    let encoding = if reads_utf8 && matches!(raw.name, "LOWER" | "UPPER") {
        SqlType::VARCHAR
    } else {
        raw.ty
    };
    Ok(text_arg(raw, cx, 0, encoding, conversions)?.then_some(Op::Kernel(Kernel::new(run, false))))
}

/// The other case of a character of ASCII.
#[inline(always)]
fn change_ascii<const UPPER: bool>(byte: u8) -> u8 {
    let first = if UPPER { b'a' } else { b'A' };
    byte ^ (((byte.wrapping_sub(first) < 26) as u8) << 5)
}

/// [`change_ascii`] of each character of a text.
#[inline(always)]
fn change_short<const UPPER: bool>(short: Short) -> Short {
    short.map(
        #[inline(always)]
        |text| {
            let first = if UPPER { b'a' } else { b'A' };
            let is_changed = (text - Simd::splat(first)).simd_lt(Simd::splat(26));
            is_changed.select(text ^ Simd::splat(0x20), text)
        },
    )
}

const fn case_map<const UPPER: bool>() -> &'static CaseMap {
    if UPPER {
        &TO_UPPER
    } else {
        &TO_LOWER
    }
}

/// The units [`change_units`] changes at once.
const UNITS: usize = 8;

/// Changes the case of the first `len` units of `units`, and of those up to the
/// end of their chunk of [`UNITS`]: of a chunk at once where the only letters
/// with another case are those of ASCII.
#[inline(never)]
fn change_units<const UPPER: bool>(units: &mut [[u8; 2]], len: usize) {
    debug_assert!(units.len() >= len.next_multiple_of(UNITS));
    let map = case_map::<UPPER>();
    let change = |unit: [u8; 2]| map.map(u16::from_le_bytes(unit)).to_le_bytes();
    let (chunks, _) = units.as_chunks_mut::<UNITS>();
    for chunk in chunks.iter_mut().take(len.div_ceil(UNITS)) {
        let units = Simd::from_array(chunk.map(u16::from_le_bytes));
        let is_within =
            |from: u16, to: u16| (units - Simd::splat(from)).simd_lt(Simd::splat(to - from));
        // ASCII, the scripts from CJK to Yi, Hangul and the halves of pairs
        if (is_within(0, 0x80) | is_within(0x2E80, 0xA4D0) | is_within(0xAC00, 0xFF00)).all() {
            let first = if UPPER { b'a' } else { b'A' } as u16;
            let is_changed = is_within(first, first + 26);
            let changed = is_changed.select(units ^ Simd::splat(0x20), units);
            *chunk = changed.to_array().map(u16::to_le_bytes);
        } else {
            *chunk = chunk.map(change);
        }
    }
}

/// `Chars.toLowerCase`, or `Chars.toUpperCase`.
fn change_utf16<const UPPER: bool>(cx: &mut Cx, args: &Args, out: &mut Vector) -> KernelResult<()> {
    transform::<Utf16>(
        cx,
        args,
        out,
        #[inline(always)]
        |text, units, arena| {
            if let Some(short) = Short::of::<Utf16>(units, text.is_ascii()) {
                return change_short::<UPPER>(short).store::<Utf16>(arena);
            }
            store::<Utf16>(
                arena,
                units.len() + UNITS,
                #[inline(always)]
                |room| {
                    let to = &mut room[..units.len()];
                    let is_ascii = text.is_ascii() || <Utf16 as Encoding>::is_ascii(units);
                    if is_ascii {
                        map_units(
                            units,
                            to,
                            #[inline(always)]
                            |[byte, _]| [change_ascii::<UPPER>(byte), 0],
                        );
                    } else {
                        copy_units::<Utf16>(units, to);
                        change_units::<UPPER>(room, units.len());
                    }
                    (units.len(), is_ascii)
                },
            )
        },
    )
}

/// [`change_utf16`] of a VARCHAR: NULL when it is no UTF-8.
fn change_utf8<const UPPER: bool>(cx: &mut Cx, args: &Args, out: &mut Vector) -> KernelResult<()> {
    transform::<Utf8>(
        cx,
        args,
        out,
        #[inline(always)]
        |text, bytes, arena| {
            if let Some(short) = Short::of::<Utf8>(bytes, text.is_ascii()) {
                return change_short::<UPPER>(short).store::<Utf16>(arena);
            }
            let mut is_malformed = false;
            let view = store::<Utf16>(
                arena,
                bytes.len() + DECODE_SPARE,
                #[inline(always)]
                |to| {
                    if text.is_ascii() || bytes.is_ascii() {
                        map_units(
                            bytes,
                            &mut to[..bytes.len()],
                            #[inline(always)]
                            |byte| [change_ascii::<UPPER>(byte), 0],
                        );
                        return (bytes.len(), true);
                    }
                    let Some(len) = decode(bytes, to) else {
                        is_malformed = true;
                        return (0, false);
                    };
                    change_units::<UPPER>(to, len);
                    (len, false)
                },
            )?;
            Ok(if is_malformed { View::NULL } else { view })
        },
    )
}

/// Computes a text from the text of each selected row that has units; NULL and
/// the empty text stay.
#[inline(always)]
fn transform<E: Units>(
    cx: &mut Cx,
    args: &Args,
    out: &mut Vector,
    f: impl Fn(View, &[E::Unit], &mut Arena) -> KernelResult<View>,
) -> KernelResult<()> {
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
            // SAFETY: `compute` asks for selected rows, and the program
            // converted the operand to the encoding.
            Ok(f(text, unsafe { text.units::<E>() }, arena)?)
        },
    )
}

/// Trims leading and/or trailing U+0020 spaces from one non-empty view that is
/// already known to start or end with a space.
#[inline]
fn trim_one<E: Units, const START: bool, const END: bool>(text: View) -> View {
    // SAFETY: called only on selected non-empty views of encoding `E`.
    let units = unsafe { text.units::<E>() };
    let space = E::of_ascii(b' ');
    let mut end = units.len();
    if END {
        while end > 0 && units[end - 1] == space {
            end -= 1;
        }
    }
    let mut start = 0usize;
    if START {
        while start < end && units[start] == space {
            start += 1;
        }
    }
    if start == 0 {
        return text.first::<E>(end);
    }
    let trimmed = &units[start..end];
    let bytes = E::bytes(trimmed);
    let prefix = crate::kernel::expr::view::prefix_of(bytes);
    View::from_parts(
        trimmed.len(),
        text.is_ascii(),
        prefix,
        if trimmed.is_empty() {
            0
        } else {
            bytes.as_ptr() as u64
        },
    )
}

/// `Chars.trim` and `Utf8s.trim`: the text without the spaces at its start,
/// its end, or both. Of all white space Java trims U+0020 alone.
fn trim<E: Units, const START: bool, const END: bool>(
    cx: &mut Cx,
    args: &Args,
    out: &mut Vector,
) -> KernelResult<()> {
    let a = args.get(0)?;
    let unit_mask = if size_of::<E::Unit>() == 1 {
        0xFFu64 << 32
    } else {
        0xFFFFu64 << 32
    };
    let space_first = (b' ' as u64) << 32;
    let space_unit = E::of_ascii(b' ');
    map_views1(
        cx,
        a,
        out,
        #[inline(always)]
        move |views| {
            let mut result = *views;
            let h = heads(views);
            let non_empty = lengths(h).simd_gt(splat(0));
            let mut todo = if START {
                let lead_space = (h & splat(unit_mask)).simd_eq(splat(space_first));
                (non_empty & lead_space).to_bitmask() & ALL_LANES
            } else {
                0
            };
            if END {
                let mut check_end = (non_empty.to_bitmask() & ALL_LANES) & !todo;
                while check_end != 0 {
                    let lane = check_end.trailing_zeros() as usize % LANES;
                    check_end &= check_end - 1;
                    // SAFETY: selected non-empty view of encoding `E`.
                    let units = unsafe { views[lane].units::<E>() };
                    if units[units.len() - 1] == space_unit {
                        todo |= 1 << lane;
                    }
                }
            }
            while todo != 0 {
                let lane = todo.trailing_zeros() as usize % LANES;
                todo &= todo - 1;
                result[lane] = trim_one::<E, START, END>(views[lane]);
            }
            result
        },
    )
}

/// An encoding whose texts tell whether they are identifiers.
trait Identifier: Units {
    /// Whether `text` is an identifier that needs no quotes: letters, digits,
    /// `_` and `$` alone.
    fn is_plain(text: &[Self::Unit]) -> bool;
}

/// Whether a character of ASCII needs no quotes.
#[inline(always)]
fn is_plain_ascii(byte: u8) -> bool {
    ((byte | 0x20).wrapping_sub(b'a') < 26)
        | (byte.wrapping_sub(b'0') < 10)
        | (byte == b'_')
        | (byte == b'$')
}

impl Identifier for Utf16 {
    /// `QuoteIdentFunctionFactory`
    #[inline]
    fn is_plain(text: &[[u8; 2]]) -> bool {
        text.iter().all(|&unit| {
            let unit = u16::from_le_bytes(unit);
            if unit < 0x80 {
                is_plain_ascii(unit as u8)
            } else {
                is_letter_or_digit(unit)
            }
        })
    }
}

impl Identifier for Utf8 {
    /// `QuoteIdentVarcharFunctionFactory`, to which a character of four bytes
    /// is no letter, nor is a malformed one.
    #[inline]
    fn is_plain(mut text: &[u8]) -> bool {
        let next = |byte: u8| (byte & 0xC0 == 0x80).then_some((byte & 0x3F) as u16);
        while let Some((&first, rest)) = text.split_first() {
            let (is_plain, after) = match (first, rest) {
                (..0x80, _) => (is_plain_ascii(first), rest),
                (0xC2..=0xDF, &[second, ref after @ ..]) => {
                    let unit = next(second).map(|low| (first as u16 & 0x1F) << 6 | low);
                    (unit.is_some_and(is_letter_or_digit), after)
                }
                (0xE0..=0xEF, &[second, third, ref after @ ..]) => {
                    let unit = next(second)
                        .zip(next(third))
                        .map(|(middle, low)| (first as u16) << 12 | middle << 6 | low)
                        // a shorter character in three bytes is malformed
                        .filter(|&unit| unit >= 0x800);
                    (unit.is_some_and(is_letter_or_digit), after)
                }
                _ => return false,
            };
            if !is_plain {
                return false;
            }
            text = after;
        }
        true
    }
}

/// `QuoteIdentFunctionFactory.quote`: an identifier in quotes, with the quotes
/// in it doubled, unless it needs none.
fn quote<E: Identifier>(cx: &mut Cx, args: &Args, out: &mut Vector) -> KernelResult<()> {
    transform::<E>(
        cx,
        args,
        out,
        #[inline(always)]
        |text, units, arena| {
            if E::is_plain(units) {
                return Ok(text);
            }
            let quote = E::of_ascii(b'"');
            let quotes = units.iter().filter(|&&unit| unit == quote).count();
            let len = units.len() + quotes + 2;
            store::<E>(
                arena,
                len,
                #[inline(always)]
                |to| {
                    let (first, last) = (0, to.len() - 1);
                    to[first] = quote;
                    to[last] = quote;
                    let to = &mut to[1..last];
                    if quotes == 0 {
                        copy_units::<E>(units, to);
                    } else {
                        let mut to = to.iter_mut();
                        for &unit in units {
                            // the iterator has a slot for each unit written
                            for _ in 0..1 + (unit == quote) as usize {
                                if let Some(to) = to.next() {
                                    *to = unit;
                                }
                            }
                        }
                    }
                    (len, text.is_ascii())
                },
            )
        },
    )
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn plain_utf8_is_letters_and_digits_of_one_unit() {
        // every text of up to three bytes, and every character
        let is_plain = |text: &[u8]| {
            std::str::from_utf8(text).is_ok_and(|text| {
                text.chars().all(|c| match c {
                    '_' | '$' => true,
                    _ => u16::try_from(c as u32).is_ok_and(is_letter_or_digit),
                })
            })
        };
        for bytes in 0..1u32 << 24 {
            let text = &bytes.to_le_bytes()[..3];
            assert_eq!(Utf8::is_plain(text), is_plain(text), "{text:x?}");
        }
        for c in '\0'..=char::MAX {
            let text = format!("a{c}9");
            let text = text.as_bytes();
            assert_eq!(Utf8::is_plain(text), is_plain(text), "{text:x?}");
            let cut = &text[..text.len() - 2];
            assert_eq!(Utf8::is_plain(cut), is_plain(cut), "{cut:x?}");
        }
    }

    #[test]
    fn a_chunk_changes_as_its_units_do() {
        fn check<const UPPER: bool>() {
            let change = |unit: u16| case_map::<UPPER>().map(unit);
            let units: Vec<u16> = (0..=u16::MAX).collect();
            // units next to each other, and each beside ASCII and CJK
            let mixed = units.iter().flat_map(|&unit| {
                [
                    unit,
                    b'a' as u16,
                    b'Z' as u16,
                    0x4E2D,
                    b'@' as u16,
                    b'[' as u16,
                ]
            });
            let mixed: Vec<u16> = mixed.collect();
            for units in [units, mixed] {
                let mut changed: Vec<[u8; 2]> = units.iter().map(|x| x.to_le_bytes()).collect();
                let len = changed.len();
                change_units::<UPPER>(&mut changed, len);
                for (unit, changed) in units.into_iter().zip(changed) {
                    assert_eq!(u16::from_le_bytes(changed), change(unit), "{unit:#x}");
                }
            }
        }
        check::<true>();
        check::<false>();
        // the table against the standard library
        for (map, change) in [
            (&TO_UPPER, char::to_ascii_uppercase as fn(&char) -> char),
            (&TO_LOWER, char::to_ascii_lowercase),
        ] {
            for c in '\0'..='\x7f' {
                assert_eq!(map.map(c as u16), change(&c) as u16);
            }
        }
    }
}
