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
use std::simd::num::SimdUint;
use std::simd::{Select, Simd};

use crate::allocator::AcVec;
use crate::kernel::error::KernelResult;
use crate::kernel::expr::arena::Arena;
use crate::kernel::expr::errors::{ErrorKind, Fault, RowError};
use crate::kernel::expr::ops::kernels::{splat, ALL_LANES, LANES, V};
use crate::kernel::expr::ops::text::kernels::{
    addresses, compute, compute_on, heads, is_ascii, is_null, lengths, map_views1, map_views1_simd,
    RowView, Views, ViewsMap1,
};
use crate::kernel::expr::ops::text::utf::{
    char_offset, count_chars, decode_with, is_utf8_on, is_utf8_with, DECODE_SPARE,
};
use crate::kernel::expr::ops::text::{is_constant, text_arg};
use crate::kernel::expr::ops::{convert_arg, set_conversion, Family};
use crate::kernel::expr::program::{Context, RawInstr};
use crate::kernel::expr::registry::{text_arena, Args, Conversion, Cx, Kernel, Mode, Op};
use crate::kernel::expr::rows::keep_present;
use crate::kernel::expr::types::{nulls, tag, SqlType};
use crate::kernel::expr::vector::{PerRow, Sel, Vector};
use crate::kernel::expr::view::{Encoding, Utf16, Utf8, View, ASCII_FLAG, NULL_HEAD};
use crate::kernel::simd::{dispatch, Simd as Isa, SimdTask, Tier};

const INT_NULL: i32 = nulls::INT;

pub(in crate::kernel::expr::ops) const FAMILY: Family = Family::new(resolve);

fn resolve(
    raw: &RawInstr,
    cx: &Context,
    conversions: &mut AcVec<Option<Conversion>>,
) -> KernelResult<Option<Op>> {
    // Slice UTF-8 VARCHAR inputs directly without decoding the whole text to UTF-16 first.
    if raw.name == "SUBSTRING" && raw.ty.tag() == tag::STRING && matches!(raw.args.len(), 2 | 3) {
        let arg0_ty = cx.arg_type(raw, 0)?;
        let is_decoded = arg0_ty.tag() == tag::STRING && cx.is_decoded(raw, 0);
        if arg0_ty.tag() == tag::VARCHAR || is_decoded {
            if is_decoded {
                let conversion = Conversion { target: SqlType::VARCHAR, mode: Mode::Encoded };
                set_conversion(0, Some(conversion), conversions)?;
            }
            for index in 1..raw.args.len() {
                convert_arg(raw, cx, index, SqlType::INT, Mode::Implicit, conversions)?;
            }
            let op = if raw.args.len() == 2 {
                Op::Kernel(Kernel::new(substring_from_utf8, false))
            } else {
                let is_constant = is_constant(raw, cx, 1)? && is_constant(raw, cx, 2)?;
                Op::Guarded {
                    kernel: if is_constant {
                        Kernel::new(substring_utf8::<true>, true)
                    } else {
                        Kernel::new(substring_utf8::<false>, true)
                    },
                    // Java converts VARCHAR to STRING before reading start/len, so NULL and
                    // invalid UTF-8 rows suppress fallible start/len evaluation (including
                    // fallible implicit conversions of constant bounds). When post-conversion
                    // start/len are infallible, `eval.rs` skips `guard` and stays on `Sel::All`.
                    first: 0,
                    guard: keep_valid_utf8,
                }
            };
            return Ok(Some(op));
        }
    }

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

/// UTF-8 `LEFT`/`RIGHT` for a lane without `ASCII_FLAG`, kept inlined into the caller's SIMD tier
/// with a cold hint so UTF-8 validation and char counting execute with AVX2/AVX-512.
#[inline(always)]
fn slice_utf8_slow<const LEFT: bool, S: Isa>(simd: S, text: View, count: i32) -> View {
    std::hint::cold_path();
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
        if !is_utf8_on(simd, bytes) {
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

#[derive(Copy, Clone)]
struct EndUtf8Scalar<const LEFT: bool> {
    count: i32,
    is_neg: bool,
    mag: u64,
}

impl<const LEFT: bool> ViewsMap1 for EndUtf8Scalar<LEFT> {
    #[inline(always)]
    fn apply<S: Isa>(self, simd: S, views: &Views) -> Views {
        let h = heads(views);
        let addr = addresses(views);
        let null = is_null(h);
        let len = lengths(h);
        let fast = null | is_ascii(h) | len.simd_eq(splat(0));
        let mut slow = (!fast).to_bitmask() & ALL_LANES;
        let taken = slice_length_vec(len, self.is_neg, self.mag);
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
            result[lane] = slice_utf8_slow::<LEFT, _>(simd, views[lane], self.count);
        }
        result
    }
}

struct EndUtf8Rows<'a, const LEFT: bool> {
    texts: PerRow<'a, View>,
    counts: PerRow<'a, i32>,
}

impl<const LEFT: bool> RowView for EndUtf8Rows<'_, LEFT> {
    #[inline(always)]
    fn view<S: Isa>(&mut self, simd: S, row: usize, _: &mut Arena) -> Result<View, Fault> {
        let (text, count) = (self.texts.at(row), self.counts.at(row));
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
            if !is_utf8_on(simd, bytes) {
                return Ok(View::NULL);
            }
            cut_chars(bytes, count, LEFT)
        };
        if LEFT {
            return Ok(text.first::<Utf8>(cut));
        }
        Ok(View::text::<Utf8>(&bytes[cut..], text.is_ascii())?)
    }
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
        return map_views1_simd(cx, a, out, EndUtf8Scalar::<LEFT> { count, is_neg, mag });
    }
    let (texts, counts) = (a.per_row::<View>(cx.rows)?, b.per_row::<i32>(cx.rows)?);
    compute_on(
        cx,
        a.is_scalar() && b.is_scalar(),
        out,
        EndUtf8Rows::<LEFT> { texts, counts },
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

/// Guard for 3-arg `SUBSTRING(varchar, start, len)`: keeps rows whose UTF-8 input is non-NULL
/// and valid UTF-8, matching Java's `VarcharFunction.getStrA` before evaluating `start`/`len`.
fn keep_valid_utf8(
    tier: Tier,
    value: &Vector,
    sel: Sel,
    kept: &mut AcVec<u32>,
) -> KernelResult<()> {
    if value.is_scalar() {
        let text = value.first::<View>()?;
        if text.is_null() {
            return Ok(());
        }
        // SAFETY: scalar `VARCHAR` view is valid for every selected row.
        let is_valid = text.is_ascii() || {
            let bytes = unsafe { text.units::<Utf8>() };
            crate::parquet_read::decoders::ascii::is_ascii_bytes_with_tier(bytes, tier)
                || is_utf8_with(tier, bytes)
        };
        if is_valid {
            kept.reserve(sel.len())?;
            match sel {
                Sel::All(rows) => {
                    for row in 0..rows {
                        kept.push(row as u32)?;
                    }
                }
                Sel::Rows(rows) => kept.extend_from_slice(rows)?,
            }
        }
        return Ok(());
    }
    let views = value.values::<View>()?;
    kept.reserve(sel.len())?;
    dispatch(tier, KeepValidUtf8 { views, sel, kept })
}

struct KeepValidUtf8<'a> {
    views: &'a [View],
    sel: Sel<'a>,
    kept: &'a mut AcVec<u32>,
}

impl SimdTask for KeepValidUtf8<'_> {
    type Output = KernelResult<()>;

    #[inline(always)]
    fn run<S: Isa>(self, simd: S) -> KernelResult<()> {
        let Self { views, sel, kept } = self;
        #[inline(always)]
        fn keep_chunk<S: Isa>(simd: S, chunk: &Views) -> u64 {
            let h = heads(chunk);
            let present = !is_null(h);
            let mut bits = present.to_bitmask() & ALL_LANES;
            let known_valid = is_ascii(h) | lengths(h).simd_eq(splat(0));
            let mut open = (present & !known_valid).to_bitmask() & ALL_LANES;
            while open != 0 {
                let lane = open.trailing_zeros() as usize % LANES;
                open &= open - 1;
                // SAFETY: lane is present and selected.
                let bytes = unsafe { chunk[lane].units::<Utf8>() };
                if !crate::parquet_read::decoders::ascii::is_ascii_bytes_inline(bytes)
                    && !is_utf8_on(simd, bytes)
                {
                    bits &= !(1u64 << lane);
                }
            }
            bits
        }
        match sel {
            Sel::All(rows) => {
                let slice = &views[..rows.min(views.len())];
                let (chunks, tail) = slice.as_chunks::<LANES>();
                for (i, chunk) in chunks.iter().enumerate() {
                    let mut bits = keep_chunk(simd, chunk);
                    let base = (i * LANES) as u32;
                    while bits != 0 {
                        let lane = bits.trailing_zeros();
                        bits &= bits - 1;
                        kept.push(base + lane)?;
                    }
                }
                let base = chunks.len() * LANES;
                for (i, &text) in tail.iter().enumerate() {
                    if !text.is_null()
                        && (text.is_ascii() || {
                            // SAFETY: row is selected.
                            let bytes = unsafe { text.units::<Utf8>() };
                            crate::parquet_read::decoders::ascii::is_ascii_bytes_inline(bytes)
                                || is_utf8_on(simd, bytes)
                        })
                    {
                        kept.push((base + i) as u32)?;
                    }
                }
            }
            Sel::Rows(selected) => {
                for &row in selected {
                    let Some(&text) = views.get(row as usize) else {
                        continue;
                    };
                    if !text.is_null()
                        && (text.is_ascii() || {
                            // SAFETY: row is selected.
                            let bytes = unsafe { text.units::<Utf8>() };
                            crate::parquet_read::decoders::ascii::is_ascii_bytes_inline(bytes)
                                || is_utf8_on(simd, bytes)
                        })
                    {
                        kept.push(row)?;
                    }
                }
            }
        }
        Ok(())
    }
}

/// Full-width SIMD ASCII-to-UTF-16 widening directly from raw pointers with zero bounds checks.
/// Uses overlapping SIMD loads/stores (32B ZMM / 16B YMM / 8B / 4B) and never reads past `src + n`.
///
/// # Safety
/// `src` must be valid for reads of `n` bytes and `dst` must be valid for writes of `n` `u16`s.
#[inline(always)]
unsafe fn widen_ascii_ptr(src: *const u8, dst: *mut u16, n: usize) {
    // SAFETY: caller guarantees `src` holds `n` readable bytes and `dst` holds `n` writable `u16`s.
    unsafe {
        if n >= 32 {
            let mut i = 0usize;
            while i + 32 <= n {
                let chunk = src.add(i).cast::<[u8; 32]>().read_unaligned();
                let wide = Simd::<u8, 32>::from_array(chunk).cast::<u16>();
                dst.add(i)
                    .cast::<[u16; 32]>()
                    .write_unaligned(wide.to_array());
                i += 32;
            }
            if i < n {
                let off = n - 32;
                let chunk = src.add(off).cast::<[u8; 32]>().read_unaligned();
                let wide = Simd::<u8, 32>::from_array(chunk).cast::<u16>();
                dst.add(off)
                    .cast::<[u16; 32]>()
                    .write_unaligned(wide.to_array());
            }
        } else if n >= 16 {
            let v0 =
                Simd::<u8, 16>::from_array(src.cast::<[u8; 16]>().read_unaligned()).cast::<u16>();
            let v1 =
                Simd::<u8, 16>::from_array(src.add(n - 16).cast::<[u8; 16]>().read_unaligned())
                    .cast::<u16>();
            dst.cast::<[u16; 16]>().write_unaligned(v0.to_array());
            dst.add(n - 16)
                .cast::<[u16; 16]>()
                .write_unaligned(v1.to_array());
        } else if n >= 8 {
            let v0 =
                Simd::<u8, 8>::from_array(src.cast::<[u8; 8]>().read_unaligned()).cast::<u16>();
            let v1 = Simd::<u8, 8>::from_array(src.add(n - 8).cast::<[u8; 8]>().read_unaligned())
                .cast::<u16>();
            dst.cast::<[u16; 8]>().write_unaligned(v0.to_array());
            dst.add(n - 8)
                .cast::<[u16; 8]>()
                .write_unaligned(v1.to_array());
        } else if n >= 4 {
            let v0 =
                Simd::<u8, 4>::from_array(src.cast::<[u8; 4]>().read_unaligned()).cast::<u16>();
            let v1 = Simd::<u8, 4>::from_array(src.add(n - 4).cast::<[u8; 4]>().read_unaligned())
                .cast::<u16>();
            dst.cast::<[u16; 4]>().write_unaligned(v0.to_array());
            dst.add(n - 4)
                .cast::<[u16; 4]>()
                .write_unaligned(v1.to_array());
        } else {
            for i in 0..n {
                dst.add(i).write_unaligned(*src.add(i) as u16);
            }
        }
    }
}

/// Full-width SIMD ASCII-to-UTF-16 widening over slices.
#[inline(always)]
fn widen_ascii_simd(src: &[u8], dst: &mut [[u8; 2]]) {
    debug_assert_eq!(src.len(), dst.len());
    // SAFETY: `dst` has `src.len()` 2-byte units.
    unsafe { widen_ascii_ptr(src.as_ptr(), dst.as_mut_ptr().cast::<u16>(), src.len()) };
}

/// Advances `(byte_pos, utf16_units)` across valid UTF-8 `bytes` in `N`-byte SIMD chunks while
/// staying strictly below `target_units`. Counts lead bytes `(b & 0xC0) != 0x80` (+1 UTF-16 unit)
/// and 4-byte supplementary starters `b >= 0xF0` (+1 extra UTF-16 unit for surrogate pairs), with
/// a 1-instruction fast skip for all-ASCII chunks. Returns `(byte_pos, utf16_units)` snapped to
/// a UTF-8 character boundary.
#[inline(always)]
fn skip_utf16_units_chunked<const N: usize>(
    bytes: &[u8],
    mut i: usize,
    mut u: usize,
    target_units: usize,
) -> (usize, usize) {
    while i + N <= bytes.len() && u < target_units {
        // SAFETY: `i + N <= bytes.len()`.
        let chunk = unsafe { bytes.as_ptr().add(i).cast::<[u8; N]>().read_unaligned() };
        let v = Simd::<u8, N>::from_array(chunk);
        let units = if !v.cast::<i8>().simd_lt(Simd::splat(0)).any() {
            N
        } else {
            let leads = v
                .cast::<i8>()
                .simd_ge(Simd::splat(-64))
                .to_bitmask()
                .count_ones();
            let four_byte = v.simd_ge(Simd::splat(0xF0)).to_bitmask().count_ones();
            (leads + four_byte) as usize
        };
        if u + units < target_units {
            i += N;
            u += units;
        } else {
            break;
        }
    }
    // Snap past continuation bytes of any multi-byte character whose lead byte was already counted.
    while i < bytes.len() && (bytes[i] & 0xC0) == 0x80 {
        i += 1;
    }
    (i, u)
}

/// `SimdTask` wrapper so non-ASCII UTF-8 -> UTF-16 offset scanning compiles with AVX-512 (64B),
/// AVX2 (32B), or NEON (16B) target features instead of SSE2.
struct SkipUtf16Units<'a> {
    bytes: &'a [u8],
    start_byte: usize,
    start_units: usize,
    target_units: usize,
}

impl SimdTask for SkipUtf16Units<'_> {
    type Output = (usize, usize);

    #[inline(always)]
    fn run<S: Isa>(self, _: S) -> (usize, usize) {
        const AVX512_REG_BYTES: usize = 32 * 64;
        const AVX2_REG_BYTES: usize = 16 * 32;
        let Self { bytes, start_byte, start_units, target_units } = self;
        let (i, u) = if S::REGISTER_BYTES >= AVX512_REG_BYTES {
            skip_utf16_units_chunked::<64>(bytes, start_byte, start_units, target_units)
        } else if cfg!(target_arch = "x86_64") && S::REGISTER_BYTES >= AVX2_REG_BYTES {
            skip_utf16_units_chunked::<32>(bytes, start_byte, start_units, target_units)
        } else {
            (start_byte, start_units)
        };
        skip_utf16_units_chunked::<16>(bytes, i, u, target_units)
    }
}

/// Decodes a 4-byte valid UTF-8 sequence into its UTF-16 surrogate pair `[high, low]`.
#[inline(always)]
fn utf8_4byte_surrogates(b: &[u8]) -> [u16; 2] {
    debug_assert!(b.len() >= 4 && b[0] >= 0xF0);
    let cp = (((b[0] & 0x07) as u32) << 18)
        | (((b[1] & 0x3F) as u32) << 12)
        | (((b[2] & 0x3F) as u32) << 6)
        | ((b[3] & 0x3F) as u32);
    let adj = cp - 0x1_0000;
    [
        (0xD800 + (adj >> 10)) as u16,
        (0xDC00 + (adj & 0x3FF)) as u16,
    ]
}

/// Slices a single UTF-8 `VARCHAR` view by 0-based UTF-16 code-unit bounds `[start_idx, end_raw)`,
/// returning a UTF-16 `STRING` view. Validates the entire UTF-8 string before slicing when
/// `!text.is_ascii()`, matching Java's `VarcharFunction.getStrA` semantics bit-for-bit.
#[inline(always)]
fn between_utf8(
    tier: Tier,
    text: View,
    start_idx: usize,
    end_raw: usize,
    arena: &mut Arena,
) -> KernelResult<View> {
    if text.is_null() {
        return Ok(View::NULL);
    }
    // SAFETY: caller passes a selected VARCHAR view.
    let bytes = unsafe { text.units::<Utf8>() };
    let is_ascii = text.is_ascii()
        || crate::parquet_read::decoders::ascii::is_ascii_bytes_with_tier(bytes, tier);
    if is_ascii {
        let end = bytes.len().min(end_raw);
        if end <= start_idx {
            return Ok(View::from_parts(0, true, 0, 0));
        }
        let slice = &bytes[start_idx..end];
        let target = arena.reserve(slice.len() * 2, 2)?.as_chunks_mut::<2>().0;
        widen_ascii_simd(slice, &mut target[..slice.len()]);
        let units = arena.commit(slice.len() * 2)?.as_chunks::<2>().0;
        return View::text::<Utf16>(units, true);
    }
    between_utf8_non_ascii(tier, bytes, start_idx, end_raw, arena)
}

/// Cold path for slicing a non-ASCII UTF-8 byte sequence by UTF-16 code-unit bounds
/// `[start_idx, end_raw)`. Handles invalid UTF-8 anywhere in `bytes` (returns `View::NULL`),
/// 2/3-byte BMP characters (1 UTF-16 unit), and 4-byte supplementary characters (2 UTF-16 units,
/// including split-surrogate slice boundaries).
#[cold]
#[inline(never)]
fn between_utf8_non_ascii(
    tier: Tier,
    bytes: &[u8],
    start_idx: usize,
    end_raw: usize,
    arena: &mut Arena,
) -> KernelResult<View> {
    if !is_utf8_with(tier, bytes) {
        return Ok(View::NULL);
    }
    if end_raw <= start_idx {
        return Ok(View::from_parts(0, true, 0, 0));
    }

    let (mut i, mut u) = if start_idx >= 16 && bytes.len() >= 16 {
        dispatch(
            tier,
            SkipUtf16Units {
                bytes,
                start_byte: 0,
                start_units: 0,
                target_units: start_idx,
            },
        )
    } else {
        (0usize, 0usize)
    };
    let mut leading: Option<u16> = None;

    // Advance to `start_idx` in UTF-16 code units.
    while i < bytes.len() {
        let b = bytes[i];
        let (blen, ulen) = if b < 0x80 {
            (1, 1)
        } else if b < 0xE0 {
            (2, 1)
        } else if b < 0xF0 {
            (3, 1)
        } else {
            (4, 2)
        };
        if u + ulen <= start_idx {
            i += blen;
            u += ulen;
            continue;
        }
        if u < start_idx {
            // `start_idx` lands on the low surrogate of a 4-byte UTF-8 character.
            let [_, low] = utf8_4byte_surrogates(&bytes[i..i + 4]);
            leading = Some(low);
            i += 4;
            u += 2;
        }
        break;
    }

    if i >= bytes.len() && leading.is_none() {
        return Ok(View::from_parts(0, true, 0, 0));
    }

    let byte_start = i;
    if end_raw > u && bytes.len() - i >= 16 {
        (i, u) = dispatch(
            tier,
            SkipUtf16Units {
                bytes,
                start_byte: i,
                start_units: u,
                target_units: end_raw,
            },
        );
    }
    let mut byte_end = i;
    let mut trailing: Option<u16> = None;

    while i < bytes.len() && u < end_raw {
        let b = bytes[i];
        let (blen, ulen) = if b < 0x80 {
            (1, 1)
        } else if b < 0xE0 {
            (2, 1)
        } else if b < 0xF0 {
            (3, 1)
        } else {
            (4, 2)
        };
        if u + ulen <= end_raw {
            i += blen;
            u += ulen;
            byte_end = i;
        } else {
            // `end_raw` cuts between the high and low surrogates of a 4-byte character.
            let [high, _] = utf8_4byte_surrogates(&bytes[i..i + 4]);
            trailing = Some(high);
            break;
        }
    }

    let mid = &bytes[byte_start..byte_end];
    let cap_units =
        usize::from(leading.is_some()) + mid.len() + DECODE_SPARE + usize::from(trailing.is_some());
    let target = arena.reserve(cap_units * 2, 2)?.as_chunks_mut::<2>().0;
    let mut pos = 0usize;
    if let Some(low) = leading {
        target[pos] = low.to_le_bytes();
        pos += 1;
    }
    let is_mid_ascii = crate::parquet_read::decoders::ascii::is_ascii_bytes_with_tier(mid, tier);
    if !mid.is_empty() {
        if is_mid_ascii {
            widen_ascii_simd(mid, &mut target[pos..pos + mid.len()]);
            pos += mid.len();
        } else {
            // `bytes` was validated as UTF-8 above and `byte_start`/`byte_end` are char boundaries.
            let Some(decoded) = decode_with(tier, mid, &mut target[pos..]) else {
                return Ok(View::NULL);
            };
            pos += decoded;
        }
    }
    if let Some(high) = trailing {
        target[pos] = high.to_le_bytes();
        pos += 1;
    }
    let units = arena.commit(pos * 2)?.as_chunks::<2>().0;
    let is_slice_ascii = leading.is_none() && trailing.is_none() && is_mid_ascii;
    View::text::<Utf16>(units, is_slice_ascii)
}

/// Inline variant of [`between_utf8`] for callers already inside a `SimdTask`: checks ASCII via
/// `is_ascii_bytes_inline` to avoid nested tier dispatch.
#[inline(always)]
fn between_utf8_inline(
    tier: Tier,
    text: View,
    start_idx: usize,
    end_raw: usize,
    arena: &mut Arena,
) -> KernelResult<View> {
    if text.is_null() {
        return Ok(View::NULL);
    }
    // SAFETY: caller passes a selected VARCHAR view.
    let bytes = unsafe { text.units::<Utf8>() };
    let is_ascii =
        text.is_ascii() || crate::parquet_read::decoders::ascii::is_ascii_bytes_inline(bytes);
    if is_ascii {
        let end = bytes.len().min(end_raw);
        if end <= start_idx {
            return Ok(View::from_parts(0, true, 0, 0));
        }
        let slice = &bytes[start_idx..end];
        let target = arena.reserve(slice.len() * 2, 2)?.as_chunks_mut::<2>().0;
        widen_ascii_simd(slice, &mut target[..slice.len()]);
        let units = arena.commit(slice.len() * 2)?.as_chunks::<2>().0;
        return View::text::<Utf16>(units, true);
    }
    between_utf8_non_ascii(tier, bytes, start_idx, end_raw, arena)
}

/// Cold handler for a non-null VARCHAR view lacking `ASCII_FLAG`: checks whether the bytes are
/// actually ASCII (using SIMD scan) before falling back to full UTF-8 validation and UTF-16 slice.
#[cold]
#[inline(never)]
fn between_utf8_unflagged(
    tier: Tier,
    text: View,
    start_idx: usize,
    end_raw: usize,
    arena: &mut Arena,
) -> KernelResult<View> {
    // SAFETY: caller passes a selected non-null VARCHAR view.
    let bytes = unsafe { text.units::<Utf8>() };
    if crate::parquet_read::decoders::ascii::is_ascii_bytes_with_tier(bytes, tier) {
        let end = bytes.len().min(end_raw);
        if end <= start_idx {
            return Ok(View::from_parts(0, true, 0, 0));
        }
        let slice = &bytes[start_idx..end];
        let target = arena.reserve(slice.len() * 2, 2)?.as_chunks_mut::<2>().0;
        widen_ascii_simd(slice, &mut target[..slice.len()]);
        let units = arena.commit(slice.len() * 2)?.as_chunks::<2>().0;
        return View::text::<Utf16>(units, true);
    }
    between_utf8_non_ascii(tier, bytes, start_idx, end_raw, arena)
}

/// 8-lane SIMD `SUBSTRING(varchar, start_idx..end_raw)` returning UTF-16 `STRING` views for
/// scalar bounds (`start_idx` 0-based, `end_raw` exclusive cap in `0..=i32::MAX`).
fn substring_utf8_scalar_bounds(
    cx: &mut Cx,
    a: &Vector,
    start_idx: u64,
    end_raw: u64,
    out: &mut Vector,
) -> KernelResult<()> {
    if a.is_scalar() {
        let tier = cx.tier;
        let arena = text_arena(&mut cx.texts)?;
        let view = between_utf8(
            tier,
            a.first::<View>()?,
            start_idx as usize,
            end_raw as usize,
            arena,
        )?;
        return out.set_scalar(view);
    }

    // Empty slice: no UTF-16 bytes written; only validate non-ASCII rows for invalid UTF-8.
    if end_raw <= start_idx {
        #[derive(Copy, Clone)]
        struct EmptySliceUtf8;

        impl ViewsMap1 for EmptySliceUtf8 {
            #[inline(always)]
            fn apply<S: Isa>(self, simd: S, views: &Views) -> Views {
                let h = heads(views);
                let null = is_null(h);
                let fast = null | is_ascii(h) | lengths(h).simd_eq(splat(0));
                let mut slow = (!fast).to_bitmask() & ALL_LANES;
                let new_head = null.select(splat(NULL_HEAD), splat(ASCII_FLAG));
                let mut res = View::of_words(new_head, splat(0));
                while slow != 0 {
                    let lane = slow.trailing_zeros() as usize % LANES;
                    slow &= slow - 1;
                    // SAFETY: lane is a selected non-null VARCHAR view.
                    let bytes = unsafe { views[lane].units::<Utf8>() };
                    res[lane] =
                        if crate::parquet_read::decoders::ascii::is_ascii_bytes_inline(bytes)
                            || is_utf8_on(simd, bytes)
                        {
                            View::from_parts(0, true, 0, 0)
                        } else {
                            View::NULL
                        };
                }
                res
            }
        }

        return map_views1_simd(cx, a, out, EmptySliceUtf8);
    }

    let input = match a.per_row::<View>(cx.rows)? {
        PerRow::Each(input) => input,
        PerRow::Shared(view) => {
            let tier = cx.tier;
            let arena = text_arena(&mut cx.texts)?;
            let res = between_utf8(tier, view, start_idx as usize, end_raw as usize, arena)?;
            return out.set_scalar(res);
        }
    };
    let ys = out.dense::<View>(cx.rows)?;
    let arena = text_arena(&mut cx.texts)?;

    // Ultra-fast prefix-in-register path when `start_idx == 0 && end_raw <= 2` (e.g. TPC-H Q22
    // `substring(c_phone, 1, 2)`): for ASCII views the first 1..=2 bytes live directly in
    // `View::head` bits 32..48, so 8 rows widen and store in a single 32-byte SIMD write with
    // zero input payload dereferences.
    if start_idx == 0 && end_raw <= 2 {
        return dispatch(
            cx.tier,
            SubstringUtf8Prefix2 {
                tier: cx.tier,
                input,
                sel: cx.sel,
                end_raw,
                ys,
                arena,
            },
        );
    }

    if start_idx == 0 {
        return dispatch(
            cx.tier,
            SubstringUtf8Scalar::<true> {
                tier: cx.tier,
                input,
                sel: cx.sel,
                start_idx,
                end_raw,
                ys,
                arena,
            },
        );
    }

    dispatch(
        cx.tier,
        SubstringUtf8Scalar::<false> {
            tier: cx.tier,
            input,
            sel: cx.sel,
            start_idx,
            end_raw,
            ys,
            arena,
        },
    )
}

/// SIMD task for `SUBSTRING(varchar, 1, 1|2)` widening directly from `View` head prefix bytes.
struct SubstringUtf8Prefix2<'a> {
    tier: Tier,
    input: &'a [View],
    sel: Sel<'a>,
    end_raw: u64,
    ys: &'a mut [View],
    arena: &'a mut Arena,
}

impl SimdTask for SubstringUtf8Prefix2<'_> {
    type Output = KernelResult<()>;

    #[inline(always)]
    fn run<S: Isa>(self, _: S) -> KernelResult<()> {
        let Self { tier, input, sel, end_raw, ys, arena } = self;
        const OFFSETS: [u64; LANES] = [0, 4, 8, 12, 16, 20, 24, 28];

        #[inline(always)]
        fn process_chunk(
            tier: Tier,
            chunk: &Views,
            end_raw: u64,
            arena: &mut Arena,
        ) -> KernelResult<Views> {
            let h = heads(chunk);
            let null = is_null(h);
            let len = lengths(h);
            let fast = null | is_ascii(h) | len.simd_eq(splat(0));
            let mut slow = (!fast).to_bitmask() & ALL_LANES;
            let taken = len.simd_min(splat(end_raw));
            let is_empty = taken.simd_eq(splat(0));

            let b0 = (h >> splat(32)) & splat(0xFF);
            let prefix = if end_raw == 1 {
                b0
            } else {
                let b1 = (h >> splat(40)) & splat(0xFF);
                b0 | (b1 << splat(16))
            };
            let prefix_u32: Simd<u32, LANES> = prefix.cast::<u32>();

            let has_store = (!null & !is_empty & fast).any();
            let base = if has_store {
                let room = arena.reserve(LANES * 4, 4)?;
                // SAFETY: `room` has at least `LANES * 4` bytes aligned to 4.
                unsafe {
                    room.as_mut_ptr()
                        .cast::<[u32; LANES]>()
                        .write(prefix_u32.to_array());
                }
                arena.commit(LANES * 4)?.as_ptr() as u64
            } else {
                0
            };

            let new_addr = (null | is_empty).select(splat(0), splat(base) + V::from_array(OFFSETS));
            let new_head = null.select(
                splat(NULL_HEAD),
                (prefix << splat(32)) | splat(ASCII_FLAG) | taken,
            );
            let mut res = View::of_words(new_head, new_addr);

            while slow != 0 {
                let lane = slow.trailing_zeros() as usize % LANES;
                slow &= slow - 1;
                res[lane] = between_utf8_inline(tier, chunk[lane], 0, end_raw as usize, arena)?;
            }
            Ok(res)
        }

        match sel {
            Sel::All(rows) => {
                let (in_chunks, in_tail) = input[..rows].as_chunks::<LANES>();
                let (out_chunks, out_tail) = ys[..rows].as_chunks_mut::<LANES>();
                for (src, dst) in in_chunks.iter().zip(out_chunks.iter_mut()) {
                    *dst = process_chunk(tier, src, end_raw, arena)?;
                }
                for (&src, dst) in in_tail.iter().zip(out_tail.iter_mut()) {
                    *dst = between_utf8_inline(tier, src, 0, end_raw as usize, arena)?;
                }
            }
            Sel::Rows(selected) => {
                for chunk in selected.chunks(LANES) {
                    if chunk.len() == LANES {
                        let mut picked = [View::default(); LANES];
                        for (slot, &row) in picked.iter_mut().zip(chunk) {
                            *slot = input.get(row as usize).copied().unwrap_or(View::NULL);
                        }
                        let res = process_chunk(tier, &picked, end_raw, arena)?;
                        for (&row, v) in chunk.iter().zip(res) {
                            if let Some(slot) = ys.get_mut(row as usize) {
                                *slot = v;
                            }
                        }
                    } else {
                        for &row in chunk {
                            let src = input.get(row as usize).copied().unwrap_or(View::NULL);
                            let val = between_utf8_inline(tier, src, 0, end_raw as usize, arena)?;
                            if let Some(slot) = ys.get_mut(row as usize) {
                                *slot = val;
                            }
                        }
                    }
                }
            }
        }
        Ok(())
    }
}

/// General 8-lane SIMD task for `SUBSTRING(varchar, start, len)` with scalar bounds: batches
/// arena reservation once per 8 rows and widens only `[start_idx..end]` for ASCII rows.
/// When `FROM_START` is true (`start_idx == 0` and `end_raw >= 2`), all 8 output `View::head`
/// prefixes are computed directly in SIMD from input `View::head` bytes 0..2.
struct SubstringUtf8Scalar<'a, const FROM_START: bool> {
    tier: Tier,
    input: &'a [View],
    sel: Sel<'a>,
    start_idx: u64,
    end_raw: u64,
    ys: &'a mut [View],
    arena: &'a mut Arena,
}

impl<const FROM_START: bool> SimdTask for SubstringUtf8Scalar<'_, FROM_START> {
    type Output = KernelResult<()>;

    #[inline(always)]
    fn run<S: Isa>(self, _: S) -> KernelResult<()> {
        let Self { tier, input, sel, start_idx, end_raw, ys, arena } = self;
        let start_usize = start_idx as usize;
        let end_usize = end_raw as usize;

        #[inline(always)]
        fn process_chunk<const FROM_START: bool>(
            tier: Tier,
            chunk: &Views,
            start_idx: u64,
            end_raw: u64,
            arena: &mut Arena,
        ) -> KernelResult<Views> {
            let h = heads(chunk);
            let addr = addresses(chunk);
            let null = is_null(h);
            let len = lengths(h);
            let fast = null | is_ascii(h) | len.simd_eq(splat(0));
            let mut slow = (!fast).to_bitmask() & ALL_LANES;

            let end_clamped = len.simd_min(splat(end_raw));
            let has_chars = if FROM_START {
                !null & fast & end_clamped.simd_gt(splat(0))
            } else {
                !null & fast & end_clamped.simd_gt(splat(start_idx))
            };
            let taken = if FROM_START {
                has_chars.select(end_clamped, splat(0))
            } else {
                has_chars.select(end_clamped - splat(start_idx), splat(0))
            };

            let base_head = if FROM_START {
                // `SubstringUtf8Prefix2` handles `end_raw <= 2`, so here `end_raw >= 2`:
                // `h` bits 32..48 already hold zero-padded `(b0, b1)` for `taken` 0, 1, or >=2.
                let b0 = (h >> splat(32)) & splat(0xFF);
                let b1 = (h >> splat(40)) & splat(0xFF);
                let pfx = (b0 | (b1 << splat(16))) << splat(32);
                null.select(splat(NULL_HEAD), pfx | splat(ASCII_FLAG) | taken)
            } else {
                null.select(splat(NULL_HEAD), splat(ASCII_FLAG) | taken)
            };
            let mut head_arr = base_head.to_array();
            let mut addr_arr = [0u64; LANES];
            let taken_arr = taken.to_array();
            let src_arr = addr.to_array();

            let total_units = taken.reduce_sum() as usize;
            if total_units > 0 {
                let total_bytes = total_units * 2;
                let dst_ptr = arena.reserve(total_bytes, 2)?.as_mut_ptr().cast::<u16>();
                let base_addr = dst_ptr as u64;
                let mut offset_units = 0usize;
                let mut active = has_chars.to_bitmask() & ALL_LANES;
                while active != 0 {
                    let lane = active.trailing_zeros() as usize % LANES;
                    active &= active - 1;
                    let n = taken_arr[lane] as usize;
                    let src_ptr = if FROM_START {
                        src_arr[lane] as *const u8
                    } else {
                        (src_arr[lane] + start_idx) as *const u8
                    };
                    // SAFETY: lane is a selected non-null ASCII VARCHAR with `len >= start_idx + n`,
                    // and `dst_ptr` has `total_units >= offset_units + n` writable `u16` slots.
                    unsafe {
                        widen_ascii_ptr(src_ptr, dst_ptr.add(offset_units), n);
                        if !FROM_START {
                            let b0 = *src_ptr as u64;
                            let b1 = if n >= 2 { *src_ptr.add(1) as u64 } else { 0 };
                            head_arr[lane] |= (b0 | (b1 << 16)) << 32;
                        }
                    }
                    addr_arr[lane] = base_addr + (offset_units as u64) * 2;
                    offset_units += n;
                }
                let _ = arena.commit(total_bytes)?;
            }

            let mut res = View::of_words(
                if FROM_START {
                    base_head
                } else {
                    V::from_array(head_arr)
                },
                V::from_array(addr_arr),
            );
            while slow != 0 {
                let lane = slow.trailing_zeros() as usize % LANES;
                slow &= slow - 1;
                res[lane] = between_utf8_unflagged(
                    tier,
                    chunk[lane],
                    start_idx as usize,
                    end_raw as usize,
                    arena,
                )?;
            }
            Ok(res)
        }

        match sel {
            Sel::All(rows) => {
                let (in_chunks, in_tail) = input[..rows].as_chunks::<LANES>();
                let (out_chunks, out_tail) = ys[..rows].as_chunks_mut::<LANES>();
                for (src, dst) in in_chunks.iter().zip(out_chunks.iter_mut()) {
                    *dst = process_chunk::<FROM_START>(tier, src, start_idx, end_raw, arena)?;
                }
                for (&src, dst) in in_tail.iter().zip(out_tail.iter_mut()) {
                    *dst = between_utf8(tier, src, start_usize, end_usize, arena)?;
                }
            }
            Sel::Rows(selected) => {
                for &row in selected {
                    let src = input.get(row as usize).copied().unwrap_or(View::NULL);
                    let val = between_utf8(tier, src, start_usize, end_usize, arena)?;
                    if let Some(slot) = ys.get_mut(row as usize) {
                        *slot = val;
                    }
                }
            }
        }
        Ok(())
    }
}

/// 2-arg `SUBSTRING(varchar, start)` returning `STRING` without full UTF-16 decode.
fn substring_from_utf8(cx: &mut Cx, args: &Args, out: &mut Vector) -> KernelResult<()> {
    let (a, b) = (args.get(0)?, args.get(1)?);
    if b.is_scalar() {
        let start = b.first::<i32>()?;
        if start == INT_NULL {
            return out.set_scalar(View::NULL);
        }
        let start_idx = start.wrapping_sub(1).max(0) as u64;
        return substring_utf8_scalar_bounds(cx, a, start_idx, i32::MAX as u64, out);
    }
    let tier = cx.tier;
    let (texts, starts) = (a.per_row::<View>(cx.rows)?, b.per_row::<i32>(cx.rows)?);
    compute(
        cx,
        a.is_scalar() && b.is_scalar(),
        out,
        #[inline(always)]
        |row, arena| {
            let (text, start) = (texts.at(row), starts.at(row));
            if text.is_null() || start == INT_NULL {
                return Ok(View::NULL);
            }
            let start_idx = start.wrapping_sub(1).max(0) as usize;
            Ok(between_utf8(
                tier,
                text,
                start_idx,
                i32::MAX as usize,
                arena,
            )?)
        },
    )
}

/// 3-arg `SUBSTRING(varchar, start, length)` returning `STRING` without full UTF-16 decode.
fn substring_utf8<const CONSTANT: bool>(
    cx: &mut Cx,
    args: &Args,
    out: &mut Vector,
) -> KernelResult<()> {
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
            return substring_utf8_scalar_bounds(cx, a, start_idx, end_raw, out);
        }
    }
    let tier = cx.tier;
    let texts = a.per_row::<View>(cx.rows)?;
    let is_shared = a.is_scalar() && b.is_scalar() && c.is_scalar();
    let (starts, lengths) = (b.per_row::<i32>(cx.rows)?, c.per_row::<i32>(cx.rows)?);
    struct SubstringUtf8Rows<'a, const CONSTANT: bool> {
        tier: Tier,
        texts: PerRow<'a, View>,
        starts: PerRow<'a, i32>,
        lengths: PerRow<'a, i32>,
    }

    impl<const CONSTANT: bool> RowView for SubstringUtf8Rows<'_, CONSTANT> {
        #[inline(always)]
        fn view<S: Isa>(&mut self, simd: S, row: usize, arena: &mut Arena) -> Result<View, Fault> {
            let text = self.texts.at(row);
            if text.is_null() {
                return Ok(View::NULL);
            }
            // Validate UTF-8 before raising NegativeSubstringLength, matching Java's
            // VarcharFunction.getStrA evaluation order.
            if !text.is_ascii() {
                // SAFETY: `compute_on` asks for selected non-null VARCHAR rows.
                let bytes = unsafe { text.units::<Utf8>() };
                if !bytes.is_ascii() && !is_utf8_on(simd, bytes) {
                    return Ok(View::NULL);
                }
            }
            let (start, length) = (self.starts.at(row), self.lengths.at(row));
            if CONSTANT && start.wrapping_add(length) < 1 || start == INT_NULL || length == INT_NULL
            {
                return Ok(View::NULL);
            }
            if length < 0 {
                return Err(RowError::new(ErrorKind::NegativeSubstringLength, []).into());
            }
            let start_idx = start.wrapping_sub(1).max(0) as usize;
            let end_raw = if length > 0 {
                start.wrapping_add(length).wrapping_sub(1).max(0) as usize
            } else {
                0
            };
            Ok(between_utf8(self.tier, text, start_idx, end_raw, arena)?)
        }
    }

    compute_on(
        cx,
        is_shared,
        out,
        SubstringUtf8Rows::<CONSTANT> { tier, texts, starts, lengths },
    )
}

#[cfg(test)]
mod negative_length_tests {
    use super::*;
    use crate::allocator::TestAllocatorState;
    use crate::kernel::expr::tests::layouts::{utf16, Column};
    use crate::kernel::expr::tests::{fixed, state_on, Writer};

    #[test]
    fn negative_length_raises_error_for_column_and_nonsimplifiable_constant() {
        let tas = TestAllocatorState::new();
        for ty in [SqlType::STRING, SqlType::VARCHAR] {
            let input = if ty == SqlType::STRING {
                Column::strings(&[Some(utf16("abc")), None])
            } else {
                Column::varchar(&[Some(b"abc".to_vec()), None])
            };

            // Dynamic (column) negative length with small start raises NegativeSubstringLength.
            let mut w_dyn = Writer::default();
            let col = w_dyn.column(0, ty);
            let start = w_dyn.constant(SqlType::INT, &1i32.to_le_bytes());
            let len_col = w_dyn.column(1, SqlType::INT);
            let sub = w_dyn.call("SUBSTRING", SqlType::STRING, &[col, start, len_col]);
            w_dyn.root(sub);
            let mut s_dyn = state_on(&w_dyn, Tier::detect(), &tas);
            s_dyn.open().unwrap();
            let lens = [-5i32, -5];
            // SAFETY: `input` and `lens` outlive `evaluate`.
            unsafe { s_dyn.evaluate(&[input.desc(), fixed(SqlType::INT, &lens)], 2) }.unwrap();
            assert_eq!(s_dyn.errors().len(), 1, "ty={ty}");
            assert_eq!(s_dyn.errors()[0].row, 0, "ty={ty}");
            assert_eq!(
                s_dyn.errors()[0].kind,
                ErrorKind::NegativeSubstringLength as u16,
                "ty={ty}"
            );

            // Constant negative length where `start + length >= 1` also raises NegativeSubstringLength.
            let mut w = Writer::default();
            let col = w.column(0, ty);
            let start = w.constant(SqlType::INT, &10i32.to_le_bytes());
            let len = w.constant(SqlType::INT, &(-5i32).to_le_bytes());
            let sub = w.call("SUBSTRING", SqlType::STRING, &[col, start, len]);
            w.root(sub);
            let mut s = state_on(&w, Tier::detect(), &tas);
            s.open().unwrap();
            // SAFETY: `input` outlives `evaluate`.
            unsafe { s.evaluate(&[input.desc()], 2) }.unwrap();
            assert_eq!(s.errors().len(), 1, "ty={ty}");
            assert_eq!(s.errors()[0].row, 0, "ty={ty}");
            assert_eq!(
                s.errors()[0].kind,
                ErrorKind::NegativeSubstringLength as u16,
                "ty={ty}"
            );

            // INT_NULL length must still return NULL without raising NegativeSubstringLength.
            let mut w_null = Writer::default();
            let col = w_null.column(0, ty);
            let start = w_null.constant(SqlType::INT, &1i32.to_le_bytes());
            let len = w_null.constant(SqlType::INT, &INT_NULL.to_le_bytes());
            let sub = w_null.call("SUBSTRING", SqlType::STRING, &[col, start, len]);
            w_null.root(sub);
            let mut s_null = state_on(&w_null, Tier::detect(), &tas);
            s_null.open().unwrap();
            // SAFETY: `input` outlives `evaluate`.
            unsafe { s_null.evaluate(&[input.desc()], 2) }.unwrap();
            assert!(s_null.errors().is_empty(), "ty={ty}");
        }
    }
}
