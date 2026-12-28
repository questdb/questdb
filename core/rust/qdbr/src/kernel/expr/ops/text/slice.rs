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

//! LEFT, RIGHT and SUBSTRING. A slice is a view into the
//! text it is taken from, so no kernel copies a character.

use std::simd::cmp::{SimdOrd, SimdPartialEq, SimdPartialOrd};
use std::simd::Select;

use crate::allocator::AcVec;
use crate::kernel::error::KernelResult;
use crate::kernel::expr::errors::{ErrorKind, Fault, RowError};
use crate::kernel::expr::ops::kernels::{splat, ALL_LANES, LANES, V};
use crate::kernel::expr::ops::text::kernels::{
    addresses, compute, heads, is_ascii, is_null, lengths, map_views1,
};
use crate::kernel::expr::ops::text::utf::{char_offset, count_chars, is_utf8};
use crate::kernel::expr::ops::text::{is_constant, text_arg};
use crate::kernel::expr::ops::{convert_arg, Family};
use crate::kernel::expr::program::{Context, RawInstr};
use crate::kernel::expr::registry::{Args, Conversion, Cx, Kernel, Mode, Op};
use crate::kernel::expr::rows::keep_present;
use crate::kernel::expr::types::{nulls, tag, SqlType};
use crate::kernel::expr::vector::Vector;
use crate::kernel::expr::view::{Encoding, Utf16, Utf8, View, ASCII_FLAG, NULL_HEAD};

const INT_NULL: i32 = nulls::INT;

pub(in crate::kernel::expr::ops) const FAMILY: Family = Family::new(resolve);

fn resolve(
    raw: &RawInstr,
    cx: &Context,
    conversions: &mut AcVec<Option<Conversion>>,
) -> KernelResult<Option<Op>> {
    let op = match (raw.name, raw.ty.tag(), raw.args.len()) {
        ("LEFT", tag::STRING, 2) => Op::Kernel(Kernel::new(end_utf16::<true>, false)),
        ("RIGHT", tag::STRING, 2) => Op::Kernel(Kernel::new(end_utf16::<false>, false)),
        ("LEFT", tag::VARCHAR, 2) => Op::Kernel(Kernel::new(end_utf8::<true>, false)),
        ("RIGHT", tag::VARCHAR, 2) => Op::Kernel(Kernel::new(end_utf8::<false>, false)),
        ("SUBSTRING", tag::STRING, 2) => Op::Kernel(Kernel::new(substring_from, false)),
        ("SUBSTRING", tag::STRING, 3) => {
            let is_constant = is_constant(raw, cx, 1)? && is_constant(raw, cx, 2)?;
            Op::Guarded {
                kernel: if is_constant {
                    Kernel::new(substring::<true>, true)
                } else {
                    Kernel::new(substring::<false>, true)
                },
                // Java reads the start and the length of a text that is not
                // NULL
                first: 0,
                // every text type has one NULL
                guard: keep_present::<{ SqlType::STRING.code() }>,
            }
        }
        _ => return Ok(None),
    };
    if !text_arg(raw, cx, 0, raw.ty, conversions)? {
        return Ok(None);
    }
    for index in 1..raw.args.len() {
        convert_arg(raw, cx, index, SqlType::INT, Mode::Implicit, conversions)?;
    }
    Ok(Some(op))
}

/// `Chars.sliceLength`: the characters LEFT and RIGHT take of `length`, all
/// but the last, or first, `-count` when the count is negative.
#[inline(always)]
fn slice_length(length: usize, count: i32) -> usize {
    if count >= 0 {
        length.min(count as usize)
    } else {
        length.saturating_sub(count.unsigned_abs() as usize)
    }
}

/// Vector [`slice_length`] for a scalar `count`: `is_neg = count < 0`, `mag = count.unsigned_abs()`.
#[inline(always)]
fn slice_length_vec(len: V<u64>, is_neg: bool, mag: u64) -> V<u64> {
    let mag = splat(mag);
    if is_neg {
        len.simd_gt(mag).select(len - mag, splat(0))
    } else {
        len.simd_min(mag)
    }
}

/// Mask in bits `32..64` keeping the first `min(taken * unit_bytes, 4)` bytes of
/// an existing view's prefix.
#[inline(always)]
fn prefix_keep_mask<E: Encoding>(taken: V<u64>) -> V<u64> {
    let bytes = taken.simd_min(splat(E::PREFIX_UNITS as u64)) * splat(size_of::<E::Unit>() as u64);
    let drop_bits = splat(32u64) - (bytes << splat(3));
    (splat(u32::MAX as u64) >> drop_bits) << splat(32)
}

/// Reads the 4-byte zero-padded prefix at `addr` for a slice of `byte_len` bytes.
///
/// # Safety
/// When `byte_len > 0`, `addr` must point to at least `byte_len` readable bytes.
#[inline(always)]
unsafe fn prefix_at(addr: u64, byte_len: usize) -> u32 {
    if byte_len >= 4 {
        // SAFETY: `byte_len >= 4`, unaligned read of 4 readable bytes.
        unsafe { (addr as *const u32).read_unaligned().to_le() }
    } else if byte_len == 0 {
        0
    } else {
        let ptr = addr as *const u8;
        // SAFETY: `1 <= byte_len <= 3`, so offsets `0`, `byte_len / 2`, `byte_len - 1` are in bounds.
        let b0 = unsafe { *ptr } as u32;
        let bm = unsafe { *ptr.add(byte_len / 2) } as u32;
        let bl = unsafe { *ptr.add(byte_len - 1) } as u32;
        b0 | (bm << (8 * (byte_len / 2))) | (bl << (8 * (byte_len - 1)))
    }
}

/// Scalar UTF-8 `LEFT`/`RIGHT` for a lane without `ASCII_FLAG`.
#[cold]
#[inline(never)]
fn slice_utf8_slow<const LEFT: bool>(text: View, count: i32) -> View {
    // SAFETY: called only on selected non-null VARCHAR views.
    let bytes = unsafe { text.units::<Utf8>() };
    let cut = if bytes.is_ascii() {
        let taken = slice_length(bytes.len(), count);
        if LEFT {
            taken
        } else {
            bytes.len() - taken
        }
    } else {
        if !is_utf8(bytes) {
            return View::NULL;
        }
        cut_chars(bytes, count, LEFT)
    };
    if LEFT {
        return text.first::<Utf8>(cut);
    }
    let slice = &bytes[cut..];
    // SAFETY: `slice` points into `bytes` of `slice.len()` readable bytes.
    let prefix = unsafe { prefix_at(slice.as_ptr() as u64, slice.len()) };
    View::from_parts(slice.len(), text.is_ascii(), prefix, slice.as_ptr() as u64)
}

/// Builds 8 views for a `RIGHT` slice where `taken` and `cut = len - taken` are
/// already computed in SIMD; every lane in `out` is assumed to hold valid UTF-16
/// or ASCII UTF-8 (non-ASCII UTF-8 lanes are fixed by the caller).
#[inline(always)]
fn build_right_views<E: Encoding>(
    h: V<u64>,
    addr: V<u64>,
    taken: V<u64>,
    cut: V<u64>,
    null: std::simd::Mask<i64, LANES>,
    skip_lanes: u64,
) -> [View; LANES] {
    let unit_shift = size_of::<E::Unit>().trailing_zeros() as u64;
    let is_empty = taken.simd_eq(splat(0));
    let new_addr = (null | is_empty).select(splat(0), addr + (cut << splat(unit_shift)));
    let keep_prefix = cut.simd_eq(splat(0)) & !is_empty;
    let base_head = null.select(
        splat(NULL_HEAD),
        (h & splat(ASCII_FLAG)) | taken | keep_prefix.select(h & splat(!0u64 << 32), splat(0)),
    );
    let mut need_load = (!null & !is_empty & !keep_prefix).to_bitmask() & ALL_LANES & !skip_lanes;
    if need_load == 0 {
        return View::of_words(base_head, new_addr);
    }
    let mut head_arr = base_head.to_array();
    let addr_arr = new_addr.to_array();
    let taken_arr = taken.to_array();
    while need_load != 0 {
        let lane = need_load.trailing_zeros() as usize % LANES;
        need_load &= need_load - 1;
        let byte_len = (taken_arr[lane] as usize) << unit_shift;
        // SAFETY: `addr_arr[lane]` points to `byte_len` readable bytes of a selected view.
        let prefix = unsafe { prefix_at(addr_arr[lane], byte_len) };
        head_arr[lane] |= (prefix as u64) << 32;
    }
    View::of_words(V::from_array(head_arr), new_addr)
}

/// LEFT, or RIGHT, of a STRING.
fn end_utf16<const LEFT: bool>(cx: &mut Cx, args: &Args, out: &mut Vector) -> KernelResult<()> {
    let (a, b) = (args.get(0)?, args.get(1)?);
    if b.is_scalar() {
        let count = b.first::<i32>()?;
        if count == INT_NULL {
            return out.set_scalar(View::NULL);
        }
        let is_neg = count < 0;
        let mag = count.unsigned_abs() as u64;
        return map_views1(
            cx,
            a,
            out,
            #[inline(always)]
            move |views| {
                let h = heads(views);
                let addr = addresses(views);
                let null = is_null(h);
                let len = lengths(h);
                let taken = slice_length_vec(len, is_neg, mag);
                if LEFT {
                    let mask = splat(ASCII_FLAG) | prefix_keep_mask::<Utf16>(taken);
                    let new_head = null.select(splat(NULL_HEAD), (h & mask) | taken);
                    View::of_words(new_head, addr)
                } else {
                    let cut = len - taken;
                    build_right_views::<Utf16>(h, addr, taken, cut, null, 0)
                }
            },
        );
    }
    let (texts, counts) = (a.per_row::<View>(cx.rows)?, b.per_row::<i32>(cx.rows)?);
    compute(
        cx,
        a.is_scalar() && b.is_scalar(),
        out,
        #[inline(always)]
        |row, _| {
            let (text, count) = (texts.at(row), counts.at(row));
            if text.is_null() || count == INT_NULL {
                return Ok(View::NULL);
            }
            let taken = slice_length(text.len(), count);
            if LEFT {
                return Ok(text.first::<Utf16>(taken));
            }
            // SAFETY: `compute` asks for selected rows, and the program converted
            // the operand to STRING.
            let units = unsafe { text.units::<Utf16>() };
            Ok(View::text::<Utf16>(
                &units[units.len() - taken..],
                text.is_ascii(),
            )?)
        },
    )
}

/// LEFT, or RIGHT, of a VARCHAR, by characters: NULL when the text is no
/// UTF-8.
fn end_utf8<const LEFT: bool>(cx: &mut Cx, args: &Args, out: &mut Vector) -> KernelResult<()> {
    let (a, b) = (args.get(0)?, args.get(1)?);
    if b.is_scalar() {
        let count = b.first::<i32>()?;
        if count == INT_NULL {
            return out.set_scalar(View::NULL);
        }
        let is_neg = count < 0;
        let mag = count.unsigned_abs() as u64;
        return map_views1(
            cx,
            a,
            out,
            #[inline(always)]
            move |views| {
                let h = heads(views);
                let addr = addresses(views);
                let null = is_null(h);
                let len = lengths(h);
                let fast = null | is_ascii(h) | len.simd_eq(splat(0));
                let mut slow = (!fast).to_bitmask() & ALL_LANES;
                let taken = slice_length_vec(len, is_neg, mag);
                let mut result = if LEFT {
                    let mask = splat(ASCII_FLAG) | prefix_keep_mask::<Utf8>(taken);
                    let new_head = null.select(splat(NULL_HEAD), (h & mask) | taken);
                    View::of_words(new_head, addr)
                } else {
                    let cut = len - taken;
                    build_right_views::<Utf8>(h, addr, taken, cut, null, slow)
                };
                while slow != 0 {
                    let lane = slow.trailing_zeros() as usize % LANES;
                    slow &= slow - 1;
                    result[lane] = slice_utf8_slow::<LEFT>(views[lane], count);
                }
                result
            },
        );
    }
    let (texts, counts) = (a.per_row::<View>(cx.rows)?, b.per_row::<i32>(cx.rows)?);
    compute(
        cx,
        a.is_scalar() && b.is_scalar(),
        out,
        #[inline(always)]
        |row, _| {
            let (text, count) = (texts.at(row), counts.at(row));
            if text.is_null() || count == INT_NULL {
                return Ok(View::NULL);
            }
            // SAFETY: as in `end_utf16`, for VARCHAR.
            let bytes = unsafe { text.units::<Utf8>() };
            let cut = if text.is_ascii() || bytes.is_ascii() {
                let taken = slice_length(bytes.len(), count);
                if LEFT {
                    taken
                } else {
                    bytes.len() - taken
                }
            } else {
                if !is_utf8(bytes) {
                    return Ok(View::NULL);
                }
                cut_chars(bytes, count, LEFT)
            };
            if LEFT {
                return Ok(text.first::<Utf8>(cut));
            }
            Ok(View::text::<Utf8>(&bytes[cut..], text.is_ascii())?)
        },
    )
}

/// The offset where LEFT ends, or RIGHT starts, in `text`, valid UTF-8.
#[inline(always)]
fn cut_chars(text: &[u8], count: i32, is_left: bool) -> usize {
    let counted = count.unsigned_abs() as usize;
    char_offset(
        text,
        if (count >= 0) == is_left {
            // a number of characters from the start
            counted
        } else {
            // all but a number of characters from the end
            count_chars(text).saturating_sub(counted)
        },
    )
}

/// 8-lane SIMD `SUBSTRING(text, start_idx..end_raw)` over UTF-16 views for scalar
/// bounds (`start_idx` 0-based, `end_raw` exclusive cap in `0..=i32::MAX`).
#[inline(always)]
fn substring_scalar_bounds(
    cx: &Cx,
    a: &Vector,
    start_idx: u64,
    end_raw: u64,
    out: &mut Vector,
) -> KernelResult<()> {
    if end_raw <= start_idx {
        return map_views1(
            cx,
            a,
            out,
            #[inline(always)]
            |views| {
                let h = heads(views);
                let new_head = is_null(h).select(splat(NULL_HEAD), h & splat(ASCII_FLAG));
                View::of_words(new_head, splat(0))
            },
        );
    }
    if start_idx == 0 {
        return map_views1(
            cx,
            a,
            out,
            #[inline(always)]
            move |views| {
                let h = heads(views);
                let addr = addresses(views);
                let null = is_null(h);
                let taken = lengths(h).simd_min(splat(end_raw));
                let mask = splat(ASCII_FLAG) | prefix_keep_mask::<Utf16>(taken);
                let new_head = null.select(splat(NULL_HEAD), (h & mask) | taken);
                View::of_words(new_head, addr)
            },
        );
    }
    let byte_offset = start_idx * 2;
    map_views1(
        cx,
        a,
        out,
        #[inline(always)]
        move |views| {
            let h = heads(views);
            let addr = addresses(views);
            let null = is_null(h);
            let end_clamped = lengths(h).simd_min(splat(end_raw));
            let has_chars = end_clamped.simd_gt(splat(start_idx));
            let new_len = has_chars.select(end_clamped - splat(start_idx), splat(0));
            let new_addr = (null | !has_chars).select(splat(0), addr + splat(byte_offset));
            let base_head = null.select(splat(NULL_HEAD), (h & splat(ASCII_FLAG)) | new_len);
            let mut need_load = (!null & has_chars).to_bitmask() & ALL_LANES;
            if need_load == 0 {
                return View::of_words(base_head, new_addr);
            }
            let mut head_arr = base_head.to_array();
            let addr_arr = new_addr.to_array();
            let len_arr = new_len.to_array();
            while need_load != 0 {
                let lane = need_load.trailing_zeros() as usize % LANES;
                need_load &= need_load - 1;
                // SAFETY: `addr_arr[lane]` points to `len_arr[lane] * 2` readable bytes.
                let prefix = unsafe { prefix_at(addr_arr[lane], (len_arr[lane] as usize) * 2) };
                head_arr[lane] |= (prefix as u64) << 32;
            }
            View::of_words(V::from_array(head_arr), new_addr)
        },
    )
}

/// `SubStringFromFunctionFactory.slice`: the characters from `start` on, which
/// counts from 1.
fn substring_from(cx: &mut Cx, args: &Args, out: &mut Vector) -> KernelResult<()> {
    let (a, b) = (args.get(0)?, args.get(1)?);
    if b.is_scalar() {
        let start = b.first::<i32>()?;
        if start == INT_NULL {
            return out.set_scalar(View::NULL);
        }
        let start_idx = start.wrapping_sub(1).max(0) as u64;
        return substring_scalar_bounds(cx, a, start_idx, i32::MAX as u64, out);
    }
    let (texts, starts) = (a.per_row::<View>(cx.rows)?, b.per_row::<i32>(cx.rows)?);
    compute(
        cx,
        a.is_scalar() && b.is_scalar(),
        out,
        #[inline(always)]
        |row, _| {
            let (text, start) = (texts.at(row), starts.at(row));
            if text.is_null() || start == INT_NULL {
                return Ok(View::NULL);
            }
            between(text, start, i32::MAX)
        },
    )
}

/// `SubStringFunctionFactory.slice`. With `CONSTANT`, the start and the length
/// are constants, and a slice that ends before the text starts is NULL rather
/// than empty.
fn substring<const CONSTANT: bool>(cx: &mut Cx, args: &Args, out: &mut Vector) -> KernelResult<()> {
    let (a, b, c) = (args.get(0)?, args.get(1)?, args.get(2)?);
    if b.is_scalar() && c.is_scalar() {
        let (start, length) = (b.first::<i32>()?, c.first::<i32>()?);
        if CONSTANT && start.wrapping_add(length) < 1 || start == INT_NULL || length == INT_NULL {
            return out.set_scalar(View::NULL);
        }
        if length >= 0 {
            let start_idx = start.wrapping_sub(1).max(0) as u64;
            let end_raw = if length > 0 {
                start.wrapping_add(length).wrapping_sub(1).max(0) as u64
            } else {
                0
            };
            return substring_scalar_bounds(cx, a, start_idx, end_raw, out);
        }
    }
    let texts = a.per_row::<View>(cx.rows)?;
    let is_shared = a.is_scalar() && b.is_scalar() && c.is_scalar();
    let (starts, lengths) = (b.per_row::<i32>(cx.rows)?, c.per_row::<i32>(cx.rows)?);
    compute(
        cx,
        is_shared,
        out,
        #[inline(always)]
        |row, _| {
            let text = texts.at(row);
            if text.is_null() {
                return Ok(View::NULL);
            }
            let (start, length) = (starts.at(row), lengths.at(row));
            if CONSTANT && start.wrapping_add(length) < 1 || start == INT_NULL || length == INT_NULL
            {
                return Ok(View::NULL);
            }
            if length < 0 {
                return Err(RowError::new(ErrorKind::NegativeSubstringLength, []).into());
            }
            let end = start.wrapping_add(length).wrapping_sub(1);
            between(text, start, if length > 0 { end } else { 0 })
        },
    )
}

/// The characters of `text` from `start`, which counts from 1, up to `end`.
#[inline(always)]
fn between(text: View, start: i32, end: i32) -> Result<View, Fault> {
    // SAFETY: as in `end_utf16`; the callers pass the text of the row.
    let units = unsafe { text.units::<Utf16>() };
    let start = start.wrapping_sub(1).max(0) as usize;
    let end = units.len().min(end.max(0) as usize);
    // an empty slice needs no address
    let units = units.get(start..end).unwrap_or_default();
    Ok(View::text::<Utf16>(units, text.is_ascii())?)
}
