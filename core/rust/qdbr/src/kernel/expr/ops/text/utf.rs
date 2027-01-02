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

use crate::kernel::expr::ops::text::units::first_sixteen;
use crate::kernel::expr::view::{copy_bytes, covering, map_units, Utf8};
use crate::kernel::simd::{dispatch, Simd as Isa, SimdTask, Tier};
use std::cmp::Ordering;
use std::simd::cmp::{SimdPartialEq, SimdPartialOrd};
use std::simd::num::SimdUint;
use std::simd::{simd_swizzle, u64x2, Mask, Select, Simd, ToBytes};

type Unit16 = [u8; 2];

/// Whether `a` and `b`, of the same length, are equal. Words that overlap in the middle compare a
/// text of up to 64 bytes without a loop, and steps of 64 bytes one of up to 256, for which a call
/// costs more.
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
    /// The same in vectors, with one test for both.
    #[inline(always)]
    fn wide_ends<const N: usize>(a: &[u8], b: &[u8]) -> Option<bool> {
        let of = |bytes: &[u8; N]| Simd::from_array(*bytes);
        let first = of(a.first_chunk()?) ^ of(b.first_chunk()?);
        let last = of(a.last_chunk()?) ^ of(b.last_chunk()?);
        Some(first | last == Simd::splat(0))
    }
    /// Whether whole steps and the last 64 bytes are equal.
    #[inline(always)]
    fn steps(a: &[u8], b: &[u8]) -> Option<bool> {
        let of = |bytes: &[u8; 64]| Simd::from_array(*bytes);
        // the last 64 bytes are no step
        let (a0, b0) = (a.split_last()?.1, b.split_last()?.1);
        let mut pairs = a0.as_chunks().0.iter().zip(b0.as_chunks().0);
        let is_same = pairs.all(|(a, b)| of(a) == of(b));
        Some(is_same && of(a.last_chunk()?) == of(b.last_chunk()?))
    }
    let len = a.len();
    let is_equal = if len > 256 {
        Some(a == b)
    } else if len > 64 {
        steps(a, b)
    } else if len > 32 {
        wide_ends::<32>(a, b)
    } else if len > 16 {
        wide_ends::<16>(a, b)
    } else if len > 8 {
        ends::<8>(a, b)
    } else if len >= 4 {
        ends::<4>(a, b)
    } else if len > 0 {
        // the first, the middle and the last byte: `==` calls `memcmp`
        let places = [0, len / 2, len - 1];
        Some(places.iter().all(|&at| a.get(at) == b.get(at)))
    } else {
        Some(true)
    };
    is_equal.unwrap_or(false)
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

/// The units that the first character of `bytes` spells for `Utf8s.equalsUtf16`, how many they
/// are, and how many bytes it takes, or `None` where it spells none. A byte sequence that is no
/// UTF-8 spells the unit of its bits, as Java checks the bytes that continue a sequence of four
/// alone.
#[inline(always)]
fn spelled_units(bytes: &[u8]) -> Option<([Unit16; 2], usize, usize)> {
    // Java computes with the bytes as signed ints
    let int = |byte: u8| byte as i8 as i32;
    let one = |code: i32| [(code as u16).to_le_bytes(), [0; 2]];
    Some(match *bytes {
        [a @ 0..0x80, ..] => (one(a as i32), 1, 1),
        [a @ 0xC0..0xE0, b, ..] => (one(int(a) << 6 ^ int(b) ^ 0xF80), 1, 2),
        [a @ 0xE0..0xF0, b, c, ..] => {
            let bits = int(0xE0) << 12 ^ int(0x80) << 6 ^ int(0x80);
            (one(int(a) << 12 ^ int(b) << 6 ^ int(c) ^ bits), 1, 3)
        }
        [0xC0..0xF0, ..] => return None,
        [a, b, c, d, ..] => {
            let code = int(a) << 18 ^ int(b) << 12 ^ int(c) << 6 ^ int(d) ^ 0x38_1F80;
            let is_well_formed = [b, c, d].iter().all(|&byte| byte & 0xC0 == 0x80);
            let code = u32::try_from(code).ok().and_then(char::from_u32);
            let code = code.filter(|code| is_well_formed && code.len_utf16() == 2)?;
            let mut pair = [0; 2];
            code.encode_utf16(&mut pair);
            (pair.map(u16::to_le_bytes), 2, 4)
        }
        _ => return None,
    })
}

/// Writes the only text for which [`equal_encodings`] holds with `bytes` into `out`, which holds
/// a unit for each byte, and returns its units, or `None` when it holds for no text.
pub fn decode_spelled(bytes: &[u8], out: &mut [Unit16]) -> Option<usize> {
    let (mut at, mut len) = (0, 0);
    while at < bytes.len() {
        let (units, count, size) = spelled_units(&bytes[at..])?;
        out.get_mut(len..len + count)?
            .copy_from_slice(&units[..count]);
        (at, len) = (at + size, len + count);
    }
    Some(len)
}

/// Writes bytes for which [`equal_encodings`] holds with `text` into `out`, which holds
/// [`UTF8_BYTES_PER_UNIT`] per unit, and returns how many: UTF-8, but for a surrogate without its
/// other half, which takes the three bytes of its bits.
pub fn encode_spelled(text: &[Unit16], out: &mut [u8]) -> usize {
    let mut len = 0;
    for char in char::decode_utf16(text.iter().map(|&unit| u16::from_le_bytes(unit))) {
        let out = &mut out[len..];
        len += match char {
            Ok(char) => char.encode_utf8(out).len(),
            Err(half) => {
                let unit = half.unpaired_surrogate();
                let [low, middle] = [unit, unit >> 6].map(|bits| 0x80 | (bits & 0x3F) as u8);
                out[..3].copy_from_slice(&[0xE0 | (unit >> 12) as u8, middle, low]);
                3
            }
        };
    }
    len
}

/// `Utf8s.equalsUtf16`: whether `bytes` spells `text`, see [`spelled_units`].
#[inline(always)]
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
        let Some(first) = text.first().filter(|_| !bytes.is_empty()) else {
            return text.is_empty() && bytes.is_empty();
        };
        let Some((units, count, len)) = spelled_units(bytes) else {
            return false;
        };
        if *first != units[0] || count == 2 && text.get(1) != Some(&units[1]) {
            return false;
        }
        (text, bytes) = (&text[count..], &bytes[len..]);
    }
}

/// `Chars.lessThan` of two texts that differ or not: their order by code
/// point, where a surrogate without its other half counts as its own value.
///
/// UTF-16 units order as code points do, except that a pair, which starts
/// with a unit below 0xE000, follows every other code point.
#[inline(always)]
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
    /// The starts in a text of `N` to `2 * N` bytes: the last bytes of it are
    /// also some of the first.
    #[inline(always)]
    fn of_ends<const N: usize>(text: &[u8]) -> u32 {
        let (Some(first), Some(last)) = (text.first_chunk::<N>(), text.last_chunk::<N>()) else {
            return 0;
        };
        let twice = 2 * N - text.len();
        start_bits(first).count_ones() + (start_bits(last) >> twice).count_ones()
    }
    const BLOCK: usize = 64;
    let (mut rest, mut whole) = (text, 0);
    while rest.len() > BLOCK {
        let Some((block, after)) = rest.split_first_chunk::<BLOCK>() else {
            break;
        };
        whole += start_bits(block).count_ones() as usize;
        rest = after;
    }
    let last = match rest.len() {
        0..4 => rest.iter().map(|&byte| (byte as i8 >= -0x40) as u32).sum(),
        4..8 => of_ends::<4>(rest),
        8..=16 => of_ends::<8>(rest),
        len => {
            let mut starts = 0;
            for at in covering::<16>(len) {
                let block = rest.get(at..).and_then(|rest| rest.first_chunk::<16>());
                starts |= block.map_or(0, |block| start_bits(block) << at);
            }
            starts.count_ones()
        }
    };
    whole + last as usize
}

/// The offset in `text`, valid UTF-8, of its character `index`, or the length
/// of the text when it has no more characters.
#[inline(always)]
pub fn char_offset(text: &[u8], index: usize) -> usize {
    let mut left = index;
    for at in (0..text.len()).step_by(BLOCK) {
        let rest = &text[at..];
        // no character starts after the text
        let is_text = !u64::MAX.unbounded_shl(rest.len() as u32);
        let mut starts = start_bits(load(rest).as_array()) & is_text;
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

/// The bytes a [`Reader`] reads at a time.
const BLOCK: usize = 16;

type Block = Simd<u8, BLOCK>;

#[inline(always)]
fn splat(byte: u8) -> Block {
    Block::splat(byte)
}

/// The first [`BLOCK`] bytes of `text`, and zeros after its end.
#[inline(always)]
fn load(text: &[u8]) -> Block {
    match text.first_chunk() {
        Some(block) => Block::from_array(*block),
        None => u64x2::from_array(first_sixteen::<Utf8>(text)).to_le_bytes(),
    }
}

/// What is wrong with two bytes that follow each other, a bit for each mistake:
/// a pair makes the mistakes that all three tables hold, for the high and the
/// low half of its first byte and for the high half of its second. This is the
/// lookup of Keiser and Lemire, "Validating UTF-8 In Less Than One Instruction
/// Per Byte".
mod mistakes {
    use super::Block;

    /// A first byte without one that continues it.
    const TOO_SHORT: u8 = 1;
    /// A byte that continues after ASCII.
    const TOO_LONG: u8 = 1 << 1;
    /// Three bytes for a character that takes fewer.
    const OVERLONG_3: u8 = 1 << 2;
    /// A character past the last one, from 0x11_0000 on.
    const TOO_LARGE: u8 = 1 << 3;
    /// Half of a pair.
    const SURROGATE: u8 = 1 << 4;
    /// Two bytes for a character that takes one.
    const OVERLONG_2: u8 = 1 << 5;
    /// A character past the last one, from 0x14_0000 on, or four bytes for one
    /// that takes fewer: the low half of the first byte tells them apart.
    const TOO_LARGE_OR_OVERLONG_4: u8 = 1 << 6;
    /// Two bytes that continue, right for the third and the fourth of a
    /// character only.
    pub const BOTH_CONTINUE: u8 = 1 << 7;

    /// The mistakes that the low half of the first byte does not tell.
    const ANY_LOW: u8 = TOO_SHORT | TOO_LONG | BOTH_CONTINUE;
    const PAST_4: u8 = ANY_LOW | TOO_LARGE | TOO_LARGE_OR_OVERLONG_4;
    /// The mistakes of any second byte that continues.
    const CONTINUES: u8 = TOO_LONG | OVERLONG_2 | BOTH_CONTINUE;

    pub const FIRST_HIGH: Block = Block::from_array([
        TOO_LONG,
        TOO_LONG,
        TOO_LONG,
        TOO_LONG,
        TOO_LONG,
        TOO_LONG,
        TOO_LONG,
        TOO_LONG,
        BOTH_CONTINUE,
        BOTH_CONTINUE,
        BOTH_CONTINUE,
        BOTH_CONTINUE,
        TOO_SHORT | OVERLONG_2,
        TOO_SHORT,
        TOO_SHORT | OVERLONG_3 | SURROGATE,
        TOO_SHORT | TOO_LARGE | TOO_LARGE_OR_OVERLONG_4,
    ]);
    pub const FIRST_LOW: Block = Block::from_array([
        ANY_LOW | OVERLONG_2 | OVERLONG_3 | TOO_LARGE_OR_OVERLONG_4,
        ANY_LOW | OVERLONG_2,
        ANY_LOW,
        ANY_LOW,
        ANY_LOW | TOO_LARGE,
        PAST_4,
        PAST_4,
        PAST_4,
        PAST_4,
        PAST_4,
        PAST_4,
        PAST_4,
        PAST_4,
        PAST_4 | SURROGATE,
        PAST_4,
        PAST_4,
    ]);
    pub const SECOND_HIGH: Block = Block::from_array([
        TOO_SHORT,
        TOO_SHORT,
        TOO_SHORT,
        TOO_SHORT,
        TOO_SHORT,
        TOO_SHORT,
        TOO_SHORT,
        TOO_SHORT,
        CONTINUES | OVERLONG_3 | TOO_LARGE_OR_OVERLONG_4,
        CONTINUES | OVERLONG_3 | TOO_LARGE,
        CONTINUES | SURROGATE | TOO_LARGE,
        CONTINUES | SURROGATE | TOO_LARGE,
        TOO_SHORT,
        TOO_SHORT,
        TOO_SHORT,
        TOO_SHORT,
    ]);
}

/// Reads a text block by block and tells whether it is UTF-8.
#[derive(Default)]
struct Reader {
    /// The block before.
    last: Block,
    /// Whether a character of the block before continues in the next.
    is_open: bool,
    /// Not zero once a block was wrong.
    mistakes: Block,
}

impl Reader {
    /// Reads the next bytes of the text, [`BLOCK`] or the last ones, or returns
    /// `None` when they are ASCII and end no character.
    #[inline(always)]
    fn read<S: Isa>(&mut self, simd: S, text: &[u8]) -> Option<Characters> {
        /// The last bytes of a block that start a character which ends in it are
        /// at most these.
        const CLOSED: Block = {
            let mut most = [0xFF; BLOCK];
            most[BLOCK - 3] = 0xEF;
            most[BLOCK - 2] = 0xDF;
            most[BLOCK - 1] = 0xBF;
            Block::from_array(most)
        };
        let (byte, last) = (load(text), self.last);
        self.last = byte;
        if !self.is_open && byte & splat(0x80) == splat(0) {
            return None;
        }
        let before = [
            simd_swizzle!(
                last,
                byte,
                [15, 16, 17, 18, 19, 20, 21, 22, 23, 24, 25, 26, 27, 28, 29, 30]
            ),
            simd_swizzle!(
                last,
                byte,
                [14, 15, 16, 17, 18, 19, 20, 21, 22, 23, 24, 25, 26, 27, 28, 29]
            ),
            simd_swizzle!(
                last,
                byte,
                [13, 14, 15, 16, 17, 18, 19, 20, 21, 22, 23, 24, 25, 26, 27, 28]
            ),
        ];
        let of_pairs = simd.shuffle(mistakes::FIRST_HIGH, before[0] >> splat(4))
            & simd.shuffle(mistakes::FIRST_LOW, before[0] & splat(0x0F))
            & simd.shuffle(mistakes::SECOND_HIGH, byte >> splat(4));
        // both bits of `BOTH_CONTINUE` are set, or none is, where a character has
        // its third or fourth byte
        let is_more = before[1].saturating_sub(splat(0xE0 - mistakes::BOTH_CONTINUE))
            | before[2].saturating_sub(splat(0xF0 - mistakes::BOTH_CONTINUE));
        self.mistakes |= is_more & splat(mistakes::BOTH_CONTINUE) ^ of_pairs;
        self.is_open = byte.simd_gt(CLOSED).any();
        Some(Characters { byte, before })
    }

    /// Whether the bytes were UTF-8, after the last of them.
    #[inline(always)]
    fn is_utf8(&self) -> bool {
        !self.is_open && self.mistakes == splat(0)
    }
}

/// The bytes of a block, and those one, two and three before each.
struct Characters {
    byte: Block,
    before: [Block; 3],
}

impl Characters {
    /// The low and the high bytes of the units of the characters in UTF-16, and
    /// where they stand: a unit at the last byte of its character, and the first
    /// of two at the byte before.
    #[inline(always)]
    fn units(&self) -> (Block, Block, Mask<i8, BLOCK>) {
        let Self { byte, before: [first, second, third] } = *self;
        let is_ascii = byte.simd_lt(splat(0x80));
        let ends_two = first.simd_ge(splat(0xC0)) & first.simd_lt(splat(0xE0));
        let ends_three = second.simd_ge(splat(0xE0));
        let low = byte & splat(0x3F) | first << splat(6);
        let high = first >> splat(2) & splat(0x0F);
        let high = ends_two.select(high & splat(0x07), high);
        let high = high | ends_three.select(second << splat(4), splat(0));
        let (low, high) = (is_ascii.select(byte, low), is_ascii.select(splat(0), high));
        let is_unit = is_ascii | ends_two | ends_three;
        // the third and the fourth byte of four
        let (is_first, is_second) = (second.simd_ge(splat(0xF0)), third.simd_ge(splat(0xF0)));
        if !(is_first | is_second).any() {
            return (low, high, is_unit);
        }
        // the bits of the character from 16 on, less the 0x1_0000 of a pair
        let plane =
            ((second & splat(0x07)) << splat(2) | first >> splat(4) & splat(0x03)) - splat(1);
        let pair_low =
            plane << splat(6) | (first & splat(0x0F)) << splat(2) | byte >> splat(4) & splat(0x03);
        let pair_high = splat(0xD8) | plane >> splat(2) & splat(0x03);
        let last_high = splat(0xDC) | (first & splat(0x0F)) >> splat(2);
        (
            is_first.select(pair_low, low),
            is_first.select(pair_high, is_second.select(last_high, high)),
            is_unit | is_second,
        )
    }

    /// Writes the units of the characters that end in the first `count` bytes to
    /// `out`, and returns their number.
    #[inline(always)]
    fn write<S: Isa>(&self, simd: S, count: usize, out: &mut [Unit16]) -> Option<usize> {
        let (low, high, is_unit) = self.units();
        let is_unit = is_unit.to_bitmask() as u16 & u16::MAX >> (BLOCK - count);
        let [front, back] = is_unit.to_le_bytes().map(|half| &KEPT[half as usize]);
        let (first, second) = low.interleave(high);
        let first = simd.shuffle(first, Block::from_array(*front));
        let second = simd.shuffle(second, Block::from_array(*back));
        let middle = 2 * (is_unit as u8).count_ones() as usize;
        let write = #[inline(always)]
        |to: &mut [Unit16; BLOCK]| {
            let to = to.as_flattened_mut();
            to[..BLOCK].copy_from_slice(first.as_array());
            to[middle..middle + BLOCK].copy_from_slice(second.as_array());
        };
        let len = is_unit.count_ones() as usize;
        if let Some(to) = out.first_chunk_mut() {
            write(to);
        } else {
            let mut units = [[0; 2]; BLOCK];
            write(&mut units);
            copy_bytes(
                units[..len].as_flattened(),
                out.get_mut(..len)?.as_flattened_mut(),
            );
        }
        Some(len)
    }
}

/// The bytes of the units of a half block that each mask of units keeps.
static KEPT: [[u8; BLOCK]; 256] = {
    let mut table = [[0; BLOCK]; 256];
    let mut mask = 0;
    while mask < table.len() {
        let (mut unit, mut to) = (0, 0);
        while unit < 8 {
            if mask >> unit & 1 != 0 {
                table[mask][to] = 2 * unit;
                table[mask][to + 1] = 2 * unit + 1;
                to += 2;
            }
            unit += 1;
        }
        mask += 1;
    }
    table
};

/// The units past those of a text that [`decode`] may write.
pub const DECODE_SPARE: usize = BLOCK;

struct Decode<'a> {
    text: &'a [u8],
    out: &'a mut [Unit16],
}

/// Decodes UTF-8 `text` into UTF-16 `out` using an already-dispatched SIMD tier token `simd`,
/// avoiding per-row `Tier::detect()` and `dispatch()` inside hot `SimdTask` loops.
#[inline(always)]
pub fn decode_on<S: Isa>(simd: S, text: &[u8], out: &mut [Unit16]) -> Option<usize> {
    let (mut reader, mut pos, mut len) = (Reader::default(), 0usize, 0usize);
    while pos < text.len() {
        if !reader.is_open {
            if S::REGISTER_BYTES >= 1024 && pos + 64 <= text.len() {
                let v = Simd::<u8, 64>::from_slice(&text[pos..pos + 64]);
                if (v & Simd::splat(0x80)) == Simd::splat(0) {
                    widen(&text[pos..pos + 64], out.get_mut(len..len + 64)?);
                    reader.last = splat(0);
                    pos += 64;
                    len += 64;
                    continue;
                }
            } else if S::REGISTER_BYTES >= 512 && pos + 32 <= text.len() {
                let v = Simd::<u8, 32>::from_slice(&text[pos..pos + 32]);
                if (v & Simd::splat(0x80)) == Simd::splat(0) {
                    widen(&text[pos..pos + 32], out.get_mut(len..len + 32)?);
                    reader.last = splat(0);
                    pos += 32;
                    len += 32;
                    continue;
                }
            }
        }
        let end = (pos + BLOCK).min(text.len());
        let block = &text[pos..end];
        let dst = out.get_mut(len..)?;
        len += match reader.read(simd, block) {
            Some(characters) => characters.write(simd, block.len(), dst)?,
            None => {
                widen(block, dst.get_mut(..block.len())?);
                block.len()
            }
        };
        pos = end;
    }
    reader.is_utf8().then_some(len)
}

/// Validates UTF-8 `text` using an already-dispatched SIMD tier token `simd`,
/// avoiding per-row `Tier::detect()` and `dispatch()` inside hot `SimdTask` loops.
#[inline(always)]
pub fn is_utf8_on<S: Isa>(simd: S, text: &[u8]) -> bool {
    let (mut reader, mut pos) = (Reader::default(), 0usize);
    while pos < text.len() {
        if !reader.is_open {
            if S::REGISTER_BYTES >= 1024 && pos + 64 <= text.len() {
                let v = Simd::<u8, 64>::from_slice(&text[pos..pos + 64]);
                if (v & Simd::splat(0x80)) == Simd::splat(0) {
                    reader.last = splat(0);
                    pos += 64;
                    continue;
                }
            } else if S::REGISTER_BYTES >= 512 && pos + 32 <= text.len() {
                let v = Simd::<u8, 32>::from_slice(&text[pos..pos + 32]);
                if (v & Simd::splat(0x80)) == Simd::splat(0) {
                    reader.last = splat(0);
                    pos += 32;
                    continue;
                }
            }
        }
        let end = (pos + BLOCK).min(text.len());
        reader.read(simd, &text[pos..end]);
        pos = end;
    }
    reader.is_utf8()
}

impl SimdTask for Decode<'_> {
    type Output = Option<usize>;

    #[inline(always)]
    fn run<S: Isa>(self, simd: S) -> Option<usize> {
        decode_on(simd, self.text, self.out)
    }
}

struct IsUtf8<'a>(&'a [u8]);

impl SimdTask for IsUtf8<'_> {
    type Output = bool;

    #[inline(always)]
    fn run<S: Isa>(self, simd: S) -> bool {
        is_utf8_on(simd, self.0)
    }
}

/// Writes `text` as UTF-16 into `out`, dispatching on `tier` without `Tier::detect()`.
#[inline]
pub fn decode_with(tier: Tier, text: &[u8], out: &mut [Unit16]) -> Option<usize> {
    dispatch(tier, Decode { text, out })
}

/// Whether `text` is UTF-8, dispatching on `tier` without `Tier::detect()`.
#[inline]
pub fn is_utf8_with(tier: Tier, text: &[u8]) -> bool {
    dispatch(tier, IsUtf8(text))
}

/// Writes `text` as UTF-16 into `out`, which holds a unit per byte of it, and
/// returns the units, or `None` when the text is no UTF-8, as
/// `Utf8s.utf8ToUtf16` reads it. It writes faster into [`DECODE_SPARE`] units
/// more, which then hold anything.
pub fn decode(text: &[u8], out: &mut [Unit16]) -> Option<usize> {
    decode_with(Tier::detect(), text, out)
}

/// Whether `text` is UTF-8, as [`decode`] reads it.
pub fn is_utf8(text: &[u8]) -> bool {
    is_utf8_with(Tier::detect(), text)
}

/// The units of `text`, valid UTF-8, in UTF-16: a character takes one, and
/// another when it takes four bytes.
#[inline(always)]
pub fn utf16_len(text: &[u8]) -> usize {
    const BLOCK: usize = 64;
    let (chunks, tail) = text.as_chunks::<BLOCK>();
    let mut total = 0usize;
    let cont = Simd::<i8, BLOCK>::splat(-0x40);
    let four = Simd::<u8, BLOCK>::splat(0xF0);
    for block in chunks {
        let bytes = Simd::<u8, BLOCK>::from_array(*block);
        let starts = bytes.cast::<i8>().simd_ge(cont).to_bitmask().count_ones() as usize;
        let extra = bytes.simd_ge(four).to_bitmask().count_ones() as usize;
        total += starts + extra;
    }
    let (chunks16, tail16) = tail.as_chunks::<16>();
    let cont16 = Simd::<i8, 16>::splat(-0x40);
    let four16 = Simd::<u8, 16>::splat(0xF0);
    for block in chunks16 {
        let bytes = Simd::<u8, 16>::from_array(*block);
        let starts = bytes.cast::<i8>().simd_ge(cont16).to_bitmask().count_ones() as usize;
        let extra = bytes.simd_ge(four16).to_bitmask().count_ones() as usize;
        total += starts + extra;
    }
    for &byte in tail16 {
        total += (byte as i8 >= -0x40) as usize + (byte >= 0xF0) as usize;
    }
    total
}

/// The bytes that hold the UTF-8 of one unit of UTF-16: three, as a pair of
/// units takes four.
pub const UTF8_BYTES_PER_UNIT: usize = 3;

/// Writes `text` as UTF-8 into `out`, which holds [`UTF8_BYTES_PER_UNIT`] per
/// unit, and returns the bytes, as `Utf8Sink.put(CharSequence)` does: `?`
/// stands for a surrogate without its other half, and for the unit after it
/// when it is the first half.
#[inline(always)]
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
        for len in (0..200).chain(250..260) {
            let a: Vec<u8> = (0..len).map(|at| at as u8).collect();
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
        // each byte counts once, wherever it is
        for len in 1..150 {
            for at in 0..len {
                let mut text = vec![0x80; len];
                text[at] = b'a';
                assert_eq!(count_chars(&text), 1, "{at} of {len}");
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

    #[test]
    fn utf16_len_matches_encode_utf16_across_tiers() {
        use crate::kernel::simd::Isa as SimdIsa;

        struct Utf16LenTask<'a>(&'a [u8]);
        impl SimdTask for Utf16LenTask<'_> {
            type Output = usize;
            #[inline(always)]
            fn run<S: Isa>(self, _: S) -> usize {
                utf16_len(self.0)
            }
        }

        let pieces = ["a", "\u{00e9}", "\u{20ac}", "\u{4e2d}", "\u{1f600}"];
        let mut s = String::new();
        for i in 0..80 {
            s.push_str(pieces[i % pieces.len()]);
        }
        let boundaries: Vec<usize> = s.char_indices().map(|(i, _)| i).chain([s.len()]).collect();
        for &isa in SimdIsa::ALL {
            let Ok(tier) = Tier::new(isa) else { continue };
            for &end in &boundaries {
                let sub = &s[..end];
                let expected = sub.encode_utf16().count();
                let got = dispatch(tier, Utf16LenTask(sub.as_bytes()));
                assert_eq!(got, expected, "isa={} end={end}", isa.name());
            }
        }
    }

    #[test]
    fn decode_on_and_is_utf8_on_match_std_across_tiers_and_wide_boundaries() {
        use crate::kernel::simd::Isa as SimdIsa;

        struct CheckUtf<'a> {
            bytes: &'a [u8],
            out: &'a mut [Unit16],
        }

        impl SimdTask for CheckUtf<'_> {
            type Output = (bool, Option<usize>);

            #[inline(always)]
            fn run<S: Isa>(self, simd: S) -> (bool, Option<usize>) {
                (
                    is_utf8_on(simd, self.bytes),
                    decode_on(simd, self.bytes, self.out),
                )
            }
        }

        let samples: Vec<Vec<u8>> = vec![
            // Pure ASCII across 16/32/64/128-byte fast-path boundaries
            b"a".repeat(15),
            b"b".repeat(16),
            b"c".repeat(31),
            b"d".repeat(32),
            b"e".repeat(63),
            b"f".repeat(64),
            b"g".repeat(65),
            b"h".repeat(128),
            b"i".repeat(140),
            // ASCII prefix > 64 bytes followed by 2/3/4-byte UTF-8 and ASCII suffix > 64 bytes
            format!(
                "{}\u{00e9}\u{20ac}\u{1f600}{}",
                "A".repeat(64),
                "Z".repeat(65)
            )
            .into_bytes(),
            format!("{}\u{00e9}{}", "x".repeat(31), "y".repeat(33)).into_bytes(),
            format!("{}\u{1f600}{}", "0".repeat(63), "9".repeat(64)).into_bytes(),
            // Invalid UTF-8 right after 32/64-byte ASCII prefix
            [b"a".repeat(32), vec![0xFF], b"b".repeat(32)].concat(),
            [b"a".repeat(64), vec![0xC2], b"b".repeat(64)].concat(),
            [b"a".repeat(63), vec![0xE0, 0x80, 0x80], b"b".repeat(10)].concat(),
            [b"a".repeat(128), vec![0xF4, 0x90, 0x80, 0x80]].concat(),
        ];

        let mut out = vec![[0u8; 2]; 256 + DECODE_SPARE];
        for &isa in SimdIsa::ALL {
            let Ok(tier) = Tier::new(isa) else { continue };
            for sample in &samples {
                let expected = std::str::from_utf8(sample)
                    .ok()
                    .map(|s| s.encode_utf16().map(u16::to_le_bytes).collect::<Vec<_>>());
                let (valid, decoded_len) =
                    dispatch(tier, CheckUtf { bytes: sample, out: &mut out });
                assert_eq!(
                    valid,
                    expected.is_some(),
                    "isa={} len={}",
                    isa.name(),
                    sample.len()
                );
                match (&expected, decoded_len) {
                    (Some(exp), Some(len)) => {
                        assert_eq!(
                            &out[..len],
                            exp.as_slice(),
                            "isa={} len={}",
                            isa.name(),
                            sample.len()
                        );
                    }
                    (None, None) => {}
                    _ => panic!(
                        "decode_on mismatch for isa={} len={}: expected {:?}, got {:?}",
                        isa.name(),
                        sample.len(),
                        expected.as_ref().map(Vec::len),
                        decoded_len
                    ),
                }
            }
        }
    }
}
