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

//! What the text kernels compute on the text of a row, over slices of units:
//! bytes for UTF-8, pairs of bytes for UTF-16.
//!
//! Text reaches the engine unvalidated: a VARCHAR may hold bytes that are no
//! UTF-8, and a STRING surrogates without their other half. Every function
//! takes any units and does with the malformed ones what its Java counterpart
//! does.

use crate::kernel::expr::view::{copy_bytes, map_units};
use std::cmp::Ordering;
use std::simd::cmp::{SimdPartialEq, SimdPartialOrd};
use std::simd::num::SimdUint;
use std::simd::{simd_swizzle, Select, Simd};

type Unit16 = [u8; 2];

/// Whether `a` and `b`, of the same length, are equal: most texts are short,
/// so words that overlap in the middle compare a text of up to 32 bytes
/// without a loop or a call.
#[inline(always)]
pub fn equal_bytes(a: &[u8], b: &[u8]) -> bool {
    /// Whether the first and the last `N` bytes, which cover `a` and `b`, are
    /// equal.
    #[inline(always)]
    fn ends<const N: usize>(a: &[u8], b: &[u8]) -> Option<bool> {
        let (a0, a1) = (a.first_chunk::<N>()?, a.last_chunk::<N>()?);
        let (b0, b1) = (b.first_chunk::<N>()?, b.last_chunk::<N>()?);
        Some(a0 == b0 && a1 == b1)
    }
    match a.len() {
        0..4 => a == b,
        4..=8 => ends::<4>(a, b).unwrap_or(false),
        9..=16 => ends::<8>(a, b).unwrap_or(false),
        17..=32 => ends::<16>(a, b).unwrap_or(false),
        _ => a == b,
    }
}

/// Whether `text` holds the characters of `bytes`, which are ASCII.
#[inline(always)]
fn is_widened<const N: usize>(text: &[Unit16; N], bytes: &[u8; N]) -> bool {
    Simd::from_array(text.map(u16::from_le_bytes)) == Simd::from_array(*bytes).cast::<u16>()
}

/// Whether `text` holds the characters of `bytes`, which is ASCII and as long.
#[inline(always)]
pub fn equal_ascii(text: &[Unit16], bytes: &[u8]) -> bool {
    /// The answer for a text of `N` units or more: the last chunk overlaps the
    /// one before.
    #[inline(always)]
    fn chunks<const N: usize>(text: &[Unit16], bytes: &[u8]) -> Option<bool> {
        let is_last_equal = is_widened::<N>(text.last_chunk()?, bytes.last_chunk()?);
        let mut whole = text.as_chunks().0.iter().zip(bytes.as_chunks().0);
        Some(is_last_equal && whole.all(|(text, bytes)| is_widened::<N>(text, bytes)))
    }
    chunks::<16>(text, bytes)
        .or_else(|| chunks::<4>(text, bytes))
        .unwrap_or_else(|| {
            text.iter()
                .zip(bytes)
                .all(|(unit, &byte)| *unit == [byte, 0])
        })
}

/// `Utf8s.equalsUtf16`: whether `bytes` encodes `text`. A byte sequence that is
/// no UTF-8 equals the unit its bits spell, as it does in Java, which checks
/// the bytes that continue a sequence of four alone.
pub fn equal_encodings(text: &[Unit16], bytes: &[u8]) -> bool {
    const BYTES: usize = 16;
    let (mut text, mut bytes) = (text, bytes);
    loop {
        // the text up to the first character that is not ASCII
        while let (Some((units, more_units)), Some((chunk, more_bytes))) = (
            text.split_first_chunk::<BYTES>(),
            bytes.split_first_chunk::<BYTES>(),
        ) {
            if !chunk.is_ascii() {
                break;
            }
            if !is_widened(units, chunk) {
                return false;
            }
            (text, bytes) = (more_units, more_bytes);
        }
        let (Some((&unit, more_units)), Some((&byte, _))) =
            (text.split_first(), bytes.split_first())
        else {
            return text.is_empty() && bytes.is_empty();
        };
        let unit = u16::from_le_bytes(unit);
        // Java computes with the bytes as signed ints
        let int = |byte: u8| byte as i8 as i32;
        let (is_equal, len) = match (byte, bytes) {
            (0..0x80, _) => (unit == byte as u16, 1),
            (0xC0..0xE0, &[a, b, ..]) => (unit == (int(a) << 6 ^ int(b) ^ 0xF80) as u16, 2),
            (0xE0..0xF0, &[a, b, c, ..]) => {
                let code = int(a) << 12
                    ^ int(b) << 6
                    ^ int(c)
                    ^ (int(0xE0) << 12 ^ int(0x80) << 6 ^ int(0x80));
                (unit == code as u16, 3)
            }
            (_, &[a, b, c, d, ..]) if byte >= 0x80 => {
                let code = int(a) << 18 ^ int(b) << 12 ^ int(c) << 6 ^ int(d) ^ 0x38_1F80;
                let is_well_formed = [b, c, d].iter().all(|&byte| byte & 0xC0 == 0x80);
                let code = u32::try_from(code).ok().and_then(char::from_u32);
                let mut pair = [0; 2];
                match (code, more_units.first()) {
                    (Some(code), Some(&low)) if is_well_formed && code.len_utf16() == 2 => {
                        code.encode_utf16(&mut pair);
                        (pair == [unit, u16::from_le_bytes(low)], 4)
                    }
                    _ => return false,
                }
            }
            _ => return false,
        };
        if !is_equal {
            return false;
        }
        text = if len == 4 {
            &more_units[1..]
        } else {
            more_units
        };
        bytes = &bytes[len..];
    }
}

/// `Chars.lessThan` of two texts that differ or not: their order by code
/// point, where a surrogate without its other half counts as its own value.
///
/// UTF-16 units order as code points do, except that a pair, which starts
/// with a unit below 0xE000, follows every other code point.
pub fn compare_utf16(a: &[Unit16], b: &[Unit16]) -> Ordering {
    let shared = a.len().min(b.len());
    let at = common_units(&a[..shared], &b[..shared]);
    if at == shared {
        // a surrogate at the end of the shorter text is less than its pair
        return a.len().cmp(&b.len());
    }
    // the units differ inside a pair when the one before them starts it
    let start = match at.checked_sub(1).and_then(|before| a.get(before)) {
        Some(&unit) if is_high_surrogate(unit) => at - 1,
        _ => at,
    };
    code_point(a, start)
        .cmp(&code_point(b, start))
        .then_with(|| code_point(a, at).cmp(&code_point(b, at)))
}

/// The units before the first that differs between `a` and `b`, of the same
/// length.
#[inline(always)]
fn common_units(a: &[Unit16], b: &[Unit16]) -> usize {
    const UNITS: usize = 4;
    const CHUNK: usize = 16;
    let chunks = a.as_chunks::<CHUNK>().0.iter().zip(b.as_chunks().0);
    let done = CHUNK * chunks.take_while(|(a, b)| a == b).count();
    let (a, b) = (&a[done..], &b[done..]);
    let (a_words, a_rest) = a.as_chunks::<UNITS>();
    let (b_words, b_rest) = b.as_chunks::<UNITS>();
    let word = |units: &[Unit16; UNITS]| {
        let &[[a, b], [c, d], [e, f], [g, h]] = units;
        u64::from_le_bytes([a, b, c, d, e, f, g, h])
    };
    for (index, (x, y)) in a_words.iter().zip(b_words).enumerate() {
        let differs = word(x) ^ word(y);
        if differs != 0 {
            return done + index * UNITS + differs.trailing_zeros() as usize / 16;
        }
    }
    let rest = a_rest
        .iter()
        .zip(b_rest)
        .take_while(|(x, y)| x == y)
        .count();
    done + a_words.len() * UNITS + rest
}

/// `Character.codePointAt`.
#[inline(always)]
fn code_point(units: &[Unit16], at: usize) -> u32 {
    match (units.get(at), units.get(at + 1)) {
        (Some(&high), Some(&low)) if is_high_surrogate(high) && is_low_surrogate(low) => {
            pair(high, low)
        }
        (Some(&unit), _) => u16::from_le_bytes(unit) as u32,
        (None, _) => 0,
    }
}

/// `Character.toCodePoint`.
#[inline(always)]
fn pair(high: Unit16, low: Unit16) -> u32 {
    let (high, low) = (
        u16::from_le_bytes(high) as u32,
        u16::from_le_bytes(low) as u32,
    );
    0x1_0000 + ((high & 0x3FF) << 10) + (low & 0x3FF)
}

#[inline(always)]
fn is_high_surrogate(unit: Unit16) -> bool {
    u16::from_le_bytes(unit) & 0xFC00 == 0xD800
}

#[inline(always)]
fn is_low_surrogate(unit: Unit16) -> bool {
    u16::from_le_bytes(unit) & 0xFC00 == 0xDC00
}

/// The bytes of `block` that start a character, a bit for each.
#[inline(always)]
fn start_bits<const BYTES: usize>(block: &[u8; BYTES]) -> u64 {
    let bytes = Simd::from_array(*block).cast::<i8>();
    bytes.simd_ge(Simd::splat(-0x40)).to_bitmask()
}

/// The characters of `text`, as `Utf8s.length` counts them: the bytes that
/// continue no character, valid or not.
#[inline(always)]
pub fn count_chars(text: &[u8]) -> usize {
    const BYTES: usize = 32;
    let (chunks, rest) = text.as_chunks::<BYTES>();
    let whole: usize = chunks
        .iter()
        .map(|chunk| start_bits(chunk).count_ones() as usize)
        .sum();
    whole + rest.iter().filter(|&&byte| byte as i8 >= -0x40).count()
}

/// The offset in `text`, valid UTF-8, of its character `index`, or the length
/// of the text when it has no more characters.
pub fn char_offset(text: &[u8], index: usize) -> usize {
    const BYTES: usize = 16;
    let mut left = index;
    for at in (0..text.len()).step_by(BYTES) {
        let rest = &text[at..];
        // no character starts after the text
        let mut last = [0x80; BYTES];
        let block = rest.first_chunk().unwrap_or_else(|| {
            copy_bytes(rest, &mut last[..rest.len()]);
            &last
        });
        let mut starts = start_bits(block);
        let count = starts.count_ones() as usize;
        if left < count {
            for _ in 0..left {
                starts &= starts - 1;
            }
            return at + starts.trailing_zeros() as usize;
        }
        left -= count;
    }
    text.len()
}

/// Writes `text`, which is ASCII, as UTF-16 into `out`, which is as long.
#[inline(always)]
pub fn widen(text: &[u8], out: &mut [Unit16]) {
    map_units(
        text,
        out,
        #[inline(always)]
        |byte| [byte, 0],
    );
}

/// Writes `text`, which is ASCII, as UTF-8 into `out`, which is as long.
#[inline(always)]
pub fn narrow(text: &[Unit16], out: &mut [u8]) {
    map_units(
        text,
        out,
        #[inline(always)]
        |unit| unit[0],
    );
}

/// The bytes [`decode`] reads at a time.
const BLOCK: usize = 16;
/// The bytes of a character past its first.
const MORE: usize = 3;

/// The bytes of `text` from [`MORE`] before `at`, which lies in it, to
/// [`MORE`] after the block that starts there, zeros for those outside of the
/// text.
#[inline(always)]
fn window<'a>(
    text: &'a [u8],
    at: usize,
    padded: &'a mut [u8; BLOCK + 2 * MORE],
) -> &'a [u8; BLOCK + 2 * MORE] {
    let inside = at.checked_sub(MORE).and_then(|from| text.get(from..));
    if let Some(window) = inside.and_then(|bytes| bytes.first_chunk()) {
        return window;
    }
    *padded = [0; BLOCK + 2 * MORE];
    let from = at.saturating_sub(MORE);
    let to = &mut padded[MORE - (at - from)..];
    let len = to.len().min(text.len() - from);
    copy_bytes(&text[from..from + len], &mut to[..len]);
    padded
}

/// The units of the characters `bytes` holds, when they are four of three
/// bytes, as most of CJK are, and well formed.
#[inline(always)]
fn four_threes(bytes: &[u8; 12]) -> Option<[Unit16; 4]> {
    let bytes = Simd::from_array(*bytes);
    let of_each = |[a, b, c]: [u8; 3]| Simd::from_array([a, b, c, a, b, c, a, b, c, a, b, c]);
    let high_bits = of_each([0xF0, 0xC0, 0xC0]);
    if bytes & high_bits != of_each([0xE0, 0x80, 0x80]) {
        return None;
    }
    let bits = (bytes & !high_bits).cast::<u16>();
    let units = simd_swizzle!(bits, [0, 3, 6, 9]) << Simd::splat(12)
        | simd_swizzle!(bits, [1, 4, 7, 10]) << Simd::splat(6)
        | simd_swizzle!(bits, [2, 5, 8, 11]);
    let is_half = (units & Simd::splat(0xF800)).simd_eq(Simd::splat(0xD800));
    let is_wrong = is_half | units.simd_lt(Simd::splat(0x800));
    (!is_wrong.any()).then(|| units.to_array().map(u16::to_le_bytes))
}

/// Whether the character before `at` in `text` lacks a byte there.
#[inline(always)]
fn is_cut(text: &[u8], at: usize) -> bool {
    let is_first = |back: usize, least: u8| {
        let byte = at.checked_sub(back).and_then(|at| text.get(at));
        byte.is_some_and(|&byte| byte >= least)
    };
    is_first(1, 0xC0) | is_first(2, 0xE0) | is_first(3, 0xF0)
}

/// Reads the characters of `text` a block at a time, without a branch on what
/// they are, and returns their units in UTF-16, or `None` when the text is no
/// UTF-8. With `WRITE`, writes them to `out`, which holds a unit per byte.
///
/// Each byte that starts a character computes its unit from the bytes after
/// it, and so does the byte after the first of four, for the second unit.
#[inline(always)]
fn scan<const WRITE: bool>(text: &[u8], out: &mut [Unit16]) -> Option<usize> {
    type Units = Simd<u16, BLOCK>;
    let (mut at, mut len, mut is_valid) = (0, 0, true);
    while at < text.len() {
        if text[at] >= 0xE0 && !is_cut(text, at) {
            if let Some(units) = text[at..].first_chunk().and_then(four_threes) {
                if WRITE {
                    *out.get_mut(len..)?.first_chunk_mut()? = units;
                }
                (at, len) = (at + 12, len + 4);
                continue;
            }
        }
        let mut padded = [0; BLOCK + 2 * MORE];
        let window = window(text, at, &mut padded);
        let count = (text.len() - at).min(BLOCK);
        let from = at;
        at += count;
        let bytes = |skipped: usize| Simd::<u8, BLOCK>::from_slice(&window[skipped..]);
        let byte = bytes(MORE);
        if ((byte | bytes(0)) & Simd::splat(0x80)) == Simd::splat(0) {
            // no character before the block continues in it
            if WRITE {
                widen(&text[from..at], out.get_mut(len..len + count)?);
            }
            len += count;
            continue;
        }
        // the bytes one to three before
        let before = [bytes(2), bytes(1), bytes(0)];
        let splat = Simd::<u8, BLOCK>::splat;
        let continues = before[0].simd_ge(splat(0xC0))
            | before[1].simd_ge(splat(0xE0))
            | before[2].simd_ge(splat(0xF0));
        let is_marked = byte.cast::<i8>().simd_lt(Simd::splat(-0x40));
        is_valid &= continues == is_marked;

        let bits = |skipped: usize, bits: u8| (bytes(MORE + skipped) & splat(bits)).cast::<u16>();
        let shifted = |units: Units, by: u16| units << Units::splat(by);
        let (second, third) = (bits(1, 0x3F), bits(2, 0x3F));
        let of_two = shifted(bits(0, 0x1F), 6) | second;
        let of_three = shifted(bits(0, 0x0F), 12) | shifted(second, 6) | third;
        let first = Units::splat(0xD7C0)
            + (shifted(bits(0, 0x07), 8) | shifted(second, 2) | third >> Units::splat(4));
        let last = Units::splat(0xDC00) | shifted(bits(1, 0x0F), 6) | third;
        let is_last = before[0].simd_ge(splat(0xF0));
        let (twos, threes, fours) = (
            byte.simd_ge(splat(0xC0)),
            byte.simd_ge(splat(0xE0)),
            byte.simd_ge(splat(0xF0)),
        );
        // an overlong form, a half of a pair, a character past the last one
        let is_half = (of_three & Units::splat(0xF800)).simd_eq(Units::splat(0xD800));
        let is_wrong = twos & !threes & byte.simd_lt(splat(0xC2))
            | threes & !fours & (is_half | of_three.simd_lt(Units::splat(0x800))).cast::<i8>()
            | fours
                & (first & Units::splat(0xFC00))
                    .simd_ne(Units::splat(0xD800))
                    .cast::<i8>()
            | byte.simd_ge(splat(0xF8));
        is_valid &= !is_wrong.any();

        let is_kept = !is_marked | is_last;
        if !WRITE {
            len += (is_kept.to_bitmask() & (u64::MAX >> (64 - count))).count_ones() as usize;
            continue;
        }
        let units = byte.cast::<u16>();
        let units = twos.cast::<i16>().select(of_two, units);
        let units = threes.cast::<i16>().select(of_three, units);
        let units = fours.cast::<i16>().select(first, units);
        let units = is_last.cast::<i16>().select(last, units).to_array();
        let is_kept = is_kept.to_simd().to_array();
        let mut to = 0;
        let out = &mut out[len..];
        if let Some(out) = out.first_chunk_mut::<BLOCK>() {
            for (index, unit) in units.iter().enumerate() {
                out[to % BLOCK] = unit.to_le_bytes();
                to += (is_kept[index] & (index < count) as i8) as usize & 1;
            }
        } else {
            for (unit, is_kept) in units.iter().zip(is_kept).take(count) {
                *out.get_mut(to)? = unit.to_le_bytes();
                to += is_kept as usize & 1;
            }
        }
        len += to;
    }
    (is_valid && !is_cut(text, text.len())).then_some(len)
}

/// Writes `text` as UTF-16 into `out`, which holds a unit per byte of it, and
/// returns the units, or `None` when the text is no UTF-8, as
/// `Utf8s.utf8ToUtf16` reads it.
pub fn decode(text: &[u8], out: &mut [Unit16]) -> Option<usize> {
    scan::<true>(text, out)
}

/// Whether `text` is UTF-8, as [`decode`] reads it.
pub fn is_utf8(text: &[u8]) -> bool {
    scan::<false>(text, &mut []).is_some()
}

/// The units of `text`, valid UTF-8, in UTF-16: a character takes one, and
/// another when it takes four bytes.
pub fn utf16_len(text: &[u8]) -> usize {
    count_chars(text) + text.iter().filter(|&&byte| byte >= 0xF0).count()
}

/// The bytes that hold the UTF-8 of one unit of UTF-16: three, as a pair of
/// units takes four.
pub const UTF8_BYTES_PER_UNIT: usize = 3;

/// Writes `text` as UTF-8 into `out`, which holds [`UTF8_BYTES_PER_UNIT`] per
/// unit, and returns the bytes, as `Utf8Sink.put(CharSequence)` does: `?`
/// stands for a surrogate without its other half, and for the unit after it
/// when it is the first half.
pub fn encode(text: &[Unit16], out: &mut [u8]) -> usize {
    const UNITS: usize = 8;
    // the last of the units writes four bytes
    const ROOM: usize = UNITS * UTF8_BYTES_PER_UNIT + 1;
    let (mut at, mut len) = (0, 0);
    loop {
        let rest = text.get(at..).unwrap_or_default();
        let Some(block) = rest.first_chunk::<UNITS>() else {
            break;
        };
        let units = Simd::from_array(block.map(u16::from_le_bytes));
        let to = out
            .get_mut(len..)
            .and_then(|out| out.first_chunk_mut::<ROOM>());
        let is_half = (units & Simd::splat(0xF800)).simd_eq(Simd::splat(0xD800));
        let Some(to) = to.filter(|_| !is_half.any()) else {
            let (units, bytes) = encode_char(rest, &mut out[len..]);
            (at, len) = (at + units, len + bytes);
            continue;
        };
        at += UNITS;
        let units = units.cast::<u32>();
        let splat = Simd::<u32, UNITS>::splat;
        let last = splat(0x80) | units & splat(0x3F);
        let middle = splat(0x80) | units >> splat(6) & splat(0x3F);
        let of_two = splat(0xC0) | units >> splat(6) | last << splat(8);
        let of_three = splat(0xE0) | units >> splat(12) | middle << splat(8) | last << splat(16);
        let (is_two, is_three) = (units.simd_ge(splat(0x80)), units.simd_ge(splat(0x800)));
        let bytes = is_three.select(of_three, is_two.select(of_two, units));
        let sizes =
            splat(1) + is_two.select(splat(1), splat(0)) + is_three.select(splat(1), splat(0));
        let mut to_at = 0;
        for (bytes, size) in bytes.to_array().iter().zip(sizes.to_array()) {
            if let Some(to) = to.get_mut(to_at..to_at + 4) {
                to.copy_from_slice(&bytes.to_le_bytes());
            }
            to_at += size as usize;
        }
        len += to_at;
    }
    while at < text.len() {
        let (units, bytes) = encode_char(&text[at..], &mut out[len..]);
        (at, len) = (at + units, len + bytes);
    }
    len
}

/// Writes the character that `text`, which is not empty, starts with to `out`,
/// and returns its units and its bytes.
#[inline(always)]
fn encode_char(text: &[Unit16], out: &mut [u8]) -> (usize, usize) {
    let unit = text[0];
    let (code, units) = if is_high_surrogate(unit) {
        let low = text.get(1).filter(|&&low| is_low_surrogate(low));
        (low.map(|&low| pair(unit, low)), 2)
    } else {
        (Some(u16::from_le_bytes(unit) as u32), 1)
    };
    let c = code.and_then(char::from_u32).unwrap_or('?');
    match out.get_mut(..c.len_utf8()) {
        Some(out) => (units, c.encode_utf8(out).len()),
        None => (units, 0),
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    fn utf16(units: &[u16]) -> Vec<Unit16> {
        units.iter().map(|unit| unit.to_le_bytes()).collect()
    }

    /// Every text of up to `max` units of `alphabet`.
    fn texts<T: Copy>(alphabet: &[T], max: usize) -> Vec<Vec<T>> {
        let mut out: Vec<Vec<T>> = vec![vec![]];
        let mut from = 0;
        for _ in 0..max {
            let to = out.len();
            for index in from..to {
                for &unit in alphabet {
                    let mut text = out[index].clone();
                    text.push(unit);
                    out.push(text);
                }
            }
            from = to;
        }
        out
    }

    #[test]
    fn equal_bytes_finds_a_difference_at_every_place() {
        for len in 0..80 {
            let a: Vec<u8> = (0..len as u8).collect();
            assert!(equal_bytes(&a, &a.clone()));
            for at in 0..len {
                let mut b = a.clone();
                b[at] ^= 0x80;
                assert!(!equal_bytes(&a, &b), "length {len}, at {at}");
            }
        }
    }

    #[test]
    fn equal_ascii_finds_a_difference_at_every_place() {
        for len in 0..50 {
            let bytes: Vec<u8> = (0..len as u8).collect();
            let units: Vec<Unit16> = bytes.iter().map(|&byte| [byte, 0]).collect();
            assert!(equal_ascii(&units, &bytes));
            for at in 0..len {
                for other in [[at as u8, 1], [at as u8 ^ 0x40, 0]] {
                    let mut units = units.clone();
                    units[at] = other;
                    assert!(!equal_ascii(&units, &bytes), "length {len}, at {at}");
                }
            }
        }
    }

    #[test]
    fn ascii_changes_its_width_at_every_length() {
        for len in 0..80 {
            let text: Vec<u8> = (0..len as u8).collect();
            let units: Vec<Unit16> = text.iter().map(|&byte| [byte, 0]).collect();
            let mut wide = vec![[0xFF; 2]; len];
            widen(&text, &mut wide);
            assert_eq!(wide, units);
            let mut bytes = vec![0xFF; len];
            narrow(&units, &mut bytes);
            assert_eq!(bytes, text);
        }
    }

    #[test]
    fn equal_encodings_reads_every_form() {
        let alphabet = [
            "a",
            "\0",
            "\u{7f}",
            "\u{80}",
            "\u{7ff}",
            "\u{800}",
            "\u{ffff}",
            "\u{10000}",
            "\u{10ffff}",
        ];
        let all: Vec<String> = texts(&alphabet, 3)
            .iter()
            .map(|parts| parts.concat())
            .collect();
        // an ASCII start moves the characters across the chunks
        for start in ["", "0123456789abcde", "0123456789abcdef0123456789abcdef"] {
            for a in &all {
                for b in &all {
                    let (a, b) = (format!("{start}{a}"), format!("{start}{b}"));
                    let units: Vec<u16> = a.encode_utf16().collect();
                    assert_eq!(
                        equal_encodings(&utf16(&units), b.as_bytes()),
                        a == b,
                        "{a:?} {b:?}"
                    );
                }
            }
        }
        // a difference at every place of an ASCII text
        let text = [b'x'; 40];
        for at in 0..text.len() {
            for unit in [0x79, 0x178] {
                let mut units = [0x78; 40];
                units[at] = unit;
                assert!(!equal_encodings(&utf16(&units), &text), "{at}");
            }
        }
        // malformed bytes spell what their bits do: an overlong form, a
        // surrogate, a character without its continuation
        assert!(equal_encodings(&utf16(&[0]), &[0xC0, 0x80]));
        assert!(equal_encodings(&utf16(&[0x41]), &[0xE0, 0x81, 0x81]));
        assert!(equal_encodings(&utf16(&[0xD800]), &[0xED, 0xA0, 0x80]));
        // but not in a sequence of four, nor one that is cut
        assert!(!equal_encodings(&utf16(&[0x41]), &[0x80]));
        assert!(!equal_encodings(&utf16(&[0x41]), &[0xE0, 0x81]));
        assert!(!equal_encodings(&utf16(&[0x41]), &[0xF0, 0x80, 0x81, 0x81]));
        assert!(!equal_encodings(&utf16(&[0xD83D]), "\u{1f600}".as_bytes()));
        assert!(!equal_encodings(
            &utf16(&[0xD83D, 0xDE00]),
            &[0xF0, 0x9F, 0x98, 0x40]
        ));
        assert!(!equal_encodings(
            &utf16(&[0xD83D, 0xDE00]),
            &[0x9F, 0x9F, 0x98, 0x80]
        ));
    }

    #[test]
    fn utf16_orders_by_code_point() {
        // the code points as Java walks them: a pair, or a unit on its own
        fn code_points(units: &[Unit16]) -> Vec<u32> {
            let mut out = Vec::new();
            let mut at = 0;
            while at < units.len() {
                let code = code_point(units, at);
                out.push(code);
                at += if code >= 0x1_0000 { 2 } else { 1 };
            }
            out
        }
        assert_eq!(
            code_points(&utf16(&[0xD83D, 0xDE00, 0xD83D, 0x41])),
            [0x1_F600, 0xD83D, 0x41]
        );
        let all: Vec<_> = texts(&[0x41, 0xD800, 0xDBFF, 0xDC00, 0xDFFF, 0xFFFD], 3)
            .iter()
            .map(|units| utf16(units))
            .collect();
        // a common prefix moves the difference across the words compared
        for prefix in [0, 1, 2, 3, 4, 15, 16, 17, 33] {
            let long = |units: &Vec<Unit16>| {
                let mut out = utf16(&vec![0x61; prefix]);
                out.extend(units);
                out
            };
            for a in &all {
                for b in &all {
                    let (a, b) = (long(a), long(b));
                    assert_eq!(
                        compare_utf16(&a, &b),
                        code_points(&a).cmp(&code_points(&b)),
                        "{a:x?} {b:x?}"
                    );
                }
            }
        }
    }

    #[test]
    fn count_chars_counts_what_continues_nothing() {
        assert_eq!(count_chars(&[]), 0);
        // every byte value, at every length around the chunks
        for len in 0..100 {
            for byte in 0..=u8::MAX {
                let text = vec![byte; len];
                let expected = if (0x80..0xC0).contains(&byte) { 0 } else { len };
                assert_eq!(count_chars(&text), expected, "{byte:#x} x {len}");
            }
        }
        let text = "a\u{e9}\u{20ac}\u{1f600}".repeat(20);
        assert_eq!(count_chars(text.as_bytes()), 80);
    }

    #[test]
    fn char_offsets_run_to_the_end() {
        let text = "a\u{e9}\u{20ac}\u{1f600}b";
        assert_eq!(
            [0, 1, 3, 6, 10, 11, 11],
            [0, 1, 2, 3, 4, 5, 9].map(|index| char_offset(text.as_bytes(), index))
        );
        // across the blocks
        let text = "a\u{e9}\u{20ac}bc\u{1f600}".repeat(9);
        for skipped in 0..4 {
            let text = &text[text.char_indices().nth(skipped).unwrap().0..];
            let mut offsets: Vec<usize> = text.char_indices().map(|(at, _)| at).collect();
            offsets.extend([text.len(); 3]);
            for (index, &offset) in offsets.iter().enumerate() {
                assert_eq!(char_offset(text.as_bytes(), index), offset, "{index}");
            }
        }
    }

    #[test]
    fn decode_takes_exactly_utf8() {
        let mut out = vec![[0; 2]; 16];
        for text in texts(
            &[0x41u8, 0x80, 0xBF, 0xC1, 0xC3, 0xE0, 0xED, 0xF0, 0xF4, 0xFF],
            4,
        ) {
            let expected = std::str::from_utf8(&text)
                .ok()
                .map(|text| text.encode_utf16().collect::<Vec<_>>());
            assert_eq!(is_utf8(&text), expected.is_some(), "{text:x?}");
            let len = decode(&text, &mut out);
            assert_eq!(
                len.map(|len| out[..len].to_vec()),
                expected.map(|units| utf16(&units)),
                "{text:x?}"
            );
        }
        // every first byte, and a run of ASCII before and after
        for lead in 0..=0xFFu8 {
            for next in [
                [0x80, 0x80, 0x80],
                [0xBF, 0xBF, 0xBF],
                [0x8F, 0xBF, 0x41],
                [0x90, 0x80, 0x80],
            ] {
                let mut text = b"0123456789abcdef".to_vec();
                text.push(lead);
                text.extend_from_slice(&next);
                text.extend_from_slice(b"0123456789abcdefg");
                let mut out = vec![[0; 2]; text.len()];
                let expected = std::str::from_utf8(&text)
                    .ok()
                    .map(|text| utf16(&text.encode_utf16().collect::<Vec<_>>()));
                let len = decode(&text, &mut out);
                assert_eq!(is_utf8(&text), expected.is_some(), "{text:x?}");
                if let Some(units) = &expected {
                    assert_eq!(utf16_len(&text), units.len(), "{text:x?}");
                }
                assert_eq!(len.map(|len| out[..len].to_vec()), expected, "{text:x?}");
            }
        }
        let text = "\u{1f600}x";
        assert_eq!(decode(text.as_bytes(), &mut out), Some(3));
        assert_eq!(out[..3], utf16(&[0xD83D, 0xDE00, 0x78]));
    }

    /// [`decode`] and [`is_utf8`] of `text` against the standard library.
    fn check_decode(text: &[u8]) {
        let expected = std::str::from_utf8(text)
            .ok()
            .map(|text| utf16(&text.encode_utf16().collect::<Vec<_>>()));
        assert_eq!(is_utf8(text), expected.is_some(), "{text:x?}");
        let mut out = vec![[0; 2]; text.len()];
        let len = decode(text, &mut out);
        assert_eq!(len.map(|len| out[..len].to_vec()), expected, "{text:x?}");
    }

    #[test]
    fn decode_reads_characters_across_its_blocks() {
        let runs = [
            "abcdefghijklmnopqrstuvwxyz0123456789",
            "\u{4e2d}\u{6587}\u{5b57}\u{4e2d}\u{6587}\u{5b57}\u{4e2d}\u{6587}\u{5b57}\u{4e2d}",
            "a\u{e9}b\u{20ac}\u{1f600}\u{e9}\u{1f600}\u{1f601}x\u{4e2d}yz",
        ];
        let characters = ["\u{e9}", "\u{800}", "\u{ffff}", "\u{10000}", "\u{10ffff}"];
        for run in runs {
            for (at, _) in run.char_indices() {
                for character in characters {
                    let mut text = run.to_string();
                    text.insert_str(at, character);
                    check_decode(text.as_bytes());
                    // each byte of the character, replaced by a wrong one, and
                    // the text cut after it
                    for index in at..at + character.len() {
                        check_decode(&text.as_bytes()[..index]);
                        for byte in [
                            0x41, 0x7F, 0x80, 0x8F, 0x90, 0x9F, 0xA0, 0xBF, 0xC1, 0xC2, 0xDF, 0xE0,
                            0xED, 0xEF, 0xF0, 0xF4, 0xF5, 0xF8, 0xFF,
                        ] {
                            let mut text = text.clone().into_bytes();
                            text[index] = byte;
                            check_decode(&text);
                        }
                    }
                }
            }
        }
    }

    #[test]
    fn encode_agrees_with_the_standard_library_across_its_blocks() {
        let mut out = [0; 40 * UTF8_BYTES_PER_UNIT];
        for unit in [
            0x41, 0x7F, 0x80, 0xE9, 0x7FF, 0x800, 0x20AC, 0xD7FF, 0xE000, 0xFFFF,
        ] {
            for other in [0x61, 0xE9, 0x4E2D, 0xD83D, 0xDE00] {
                for len in 0..20 {
                    for at in 0..=len {
                        let mut units = vec![unit; len];
                        units.insert(at, other);
                        // a pair where there is room for its second half
                        if other == 0xD83D && at < len {
                            units[at + 1] = 0xDE00;
                        }
                        let expected: String = char::decode_utf16(units.iter().copied())
                            .map(|c| c.unwrap_or('?'))
                            .collect();
                        let size = units.len() * UTF8_BYTES_PER_UNIT;
                        let written = encode(&utf16(&units), &mut out[..size]);
                        assert_eq!(&out[..written], expected.as_bytes(), "{units:x?}");
                    }
                }
            }
        }
    }

    #[test]
    fn encode_replaces_half_pairs_as_java_does() {
        let encoded = |units: &[u16]| {
            let mut out = vec![0; units.len() * UTF8_BYTES_PER_UNIT];
            let len = encode(&utf16(units), &mut out);
            out.truncate(len);
            out
        };
        assert_eq!(encoded(&[]), b"");
        assert_eq!(
            encoded(&[0x41, 0xE9, 0x20AC, 0xFFFF, 0xD83D, 0xDE00]),
            "A\u{e9}\u{20ac}\u{ffff}\u{1f600}".as_bytes()
        );
        // a first half swallows the unit after it, whatever that is
        assert_eq!(encoded(&[0xD83D, 0x41, 0x42]), b"?B");
        assert_eq!(encoded(&[0xD83D, 0xD83D, 0xDE00]), b"??");
        assert_eq!(encoded(&[0x41, 0xD83D]), b"A?");
        // a second half stands alone
        assert_eq!(encoded(&[0xDE00, 0x41]), b"?A");
    }
}
