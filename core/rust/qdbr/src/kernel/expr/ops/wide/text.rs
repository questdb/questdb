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

//! How the wide types read from text and are written as text.
//!
//! Java reads a VARCHAR here through `Utf8Sequence.asAsciiCharSequence`, a
//! character per byte, and a STRING character by character. Every syntax is
//! ASCII, so a kernel reads both as bytes: a character past ASCII becomes a
//! byte past ASCII, which no syntax accepts.

use crate::kernel::error::KernelResult;
use crate::kernel::expr::arena::Arena;
use crate::kernel::expr::errors::{ErrorKind, RowError};
use crate::kernel::expr::ops::kernels::rows;
use crate::kernel::expr::ops::text::utf::widen;
use crate::kernel::expr::registry::{Args, Cx};
use crate::kernel::expr::vector::{Value, Vector};
use crate::kernel::expr::view::{Encoding, Utf16, Utf8, View};
use crate::kernel::simd::{dispatch, Simd as Isa, SimdTask};
use std::simd::cmp::{SimdPartialEq, SimdPartialOrd};
use std::simd::{simd_swizzle, Select, Simd};

/// An encoding whose units read as bytes, and that ASCII bytes write.
pub trait Ascii: Encoding {
    /// The byte of an ASCII unit, and for any other unit a byte past ASCII.
    fn byte(unit: Self::Unit) -> u8;

    /// The view of a copy in `arena` of `bytes`, which are ASCII.
    fn store(bytes: &[u8], arena: &mut Arena) -> KernelResult<View>;
}

impl Ascii for Utf8 {
    #[inline(always)]
    fn byte(unit: u8) -> u8 {
        unit
    }

    #[inline(always)]
    fn store(bytes: &[u8], arena: &mut Arena) -> KernelResult<View> {
        View::text::<Self>(arena.store(bytes, 1)?, true)
    }
}

impl Ascii for Utf16 {
    #[inline(always)]
    fn byte(unit: [u8; 2]) -> u8 {
        u16::from_le_bytes(unit).min(0xFF) as u8
    }

    #[inline(always)]
    fn store(bytes: &[u8], arena: &mut Arena) -> KernelResult<View> {
        let size = 2 * bytes.len();
        widen(bytes, arena.reserve(size, 1)?.as_chunks_mut().0);
        View::text::<Self>(arena.commit(size)?.as_chunks().0, true)
    }
}

/// The units of a text, or `None` for NULL.
///
/// # Safety
/// As for [`View::units`].
#[inline(always)]
pub unsafe fn units<'a, E: Encoding>(text: View) -> Option<&'a [E::Unit]> {
    // SAFETY: forwarded to the caller.
    (!text.is_null()).then(|| unsafe { text.units::<E>() })
}

/// Reads the text of argument `index` of each selected row, `None` for NULL,
/// with `read`, which returns the row's value or why it has none.
#[inline(always)]
pub fn read<E: Encoding, S: Value>(
    cx: &mut Cx,
    args: &Args,
    index: usize,
    out: &mut Vector,
    read: impl Fn(usize, Option<&[E::Unit]>) -> Result<S, RowError>,
) -> KernelResult<()> {
    let texts = args.get(index)?;
    let is_scalar = (0..args.len()).try_fold(true, |is_scalar, index| {
        KernelResult::Ok(is_scalar && args.get(index)?.is_scalar())
    })?;
    let views = texts.per_row::<View>(cx.rows)?;
    read_rows(
        cx,
        out,
        is_scalar,
        #[inline(always)]
        |row| {
            // SAFETY: `rows` asks for the selected rows alone, or for the value
            // all of them share, and the operand holds texts of the encoding.
            read(row, unsafe { units::<E>(views.at(row)) })
        },
    )
}

/// [`rows`] in the tier of the state.
#[inline(always)]
fn read_rows<S: Value>(
    cx: &mut Cx,
    out: &mut Vector,
    is_scalar: bool,
    row: impl Fn(usize) -> Result<S, RowError>,
) -> KernelResult<()> {
    let tier = cx.tier;
    dispatch(tier, Read { cx, out, is_scalar, row })
}

struct Read<'a, 'c, F> {
    cx: &'a mut Cx<'c>,
    out: &'a mut Vector,
    is_scalar: bool,
    row: F,
}

impl<S: Value, F: Fn(usize) -> Result<S, RowError>> SimdTask for Read<'_, '_, F> {
    type Output = KernelResult<()>;

    #[inline(always)]
    fn run<I: Isa>(self, _: I) -> KernelResult<()> {
        rows(self.cx, self.out, self.is_scalar, self.row)
    }
}

/// The error of `kind` over the text of `units`: its address, its length and
/// its type, and the argument `d` of the kind. The text lasts as long as its
/// view, so Java reads it before the state evaluates again.
#[cold]
pub fn text_error<E: Encoding>(kind: ErrorKind, units: &[E::Unit], d: i64) -> RowError {
    RowError::new(
        kind,
        [
            units.as_ptr() as i64,
            units.len() as i64,
            E::TYPE.code() as i64,
            d,
        ],
    )
}

/// The first `N` units as bytes, which are 0 past the end of the text.
#[inline(always)]
pub fn bytes<E: Ascii, const N: usize>(units: &[E::Unit]) -> [u8; N] {
    let mut out = [0; N];
    if let Some(units) = units.first_chunk::<N>() {
        // as many as an array holds: this loop is vector code
        for (out, unit) in out.iter_mut().zip(units) {
            *out = E::byte(*unit);
        }
    } else {
        for (out, unit) in out.iter_mut().zip(units) {
            *out = E::byte(*unit);
        }
    }
    out
}

/// The 16 bytes that 32 hexadecimal digits spell, in the order of the digits,
/// and the bit of each character that is no digit.
#[inline(always)]
fn hex(chars: &[u8; 32]) -> ([u8; 16], u32) {
    let chars = Simd::from_array(*chars);
    let digits = chars - Simd::splat(b'0');
    let letters = (chars | Simd::splat(0x20)) - Simd::splat(b'a');
    let is_digit = digits.simd_le(Simd::splat(9));
    let is_letter = letters.simd_le(Simd::splat(5));
    let nibbles = is_digit.select(digits, letters + Simd::splat(10));
    let high: Simd<u8, 16> = simd_swizzle!(
        nibbles,
        [0, 2, 4, 6, 8, 10, 12, 14, 16, 18, 20, 22, 24, 26, 28, 30]
    );
    let low: Simd<u8, 16> = simd_swizzle!(
        nibbles,
        [1, 3, 5, 7, 9, 11, 13, 15, 17, 19, 21, 23, 25, 27, 29, 31]
    );
    let invalid = !(is_digit | is_letter).to_bitmask() as u32;
    ((high << Simd::splat(4) | low).to_array(), invalid)
}

/// The two words that 32 hexadecimal digits spell, the high one first, and the
/// bit of each character that is no digit.
#[inline(always)]
fn hex_words(chars: &[u8; 32]) -> ([u64; 2], u32) {
    let (bytes, invalid) = hex(chars);
    let value = u128::from_be_bytes(bytes);
    ([(value >> 64) as u64, value as u64], invalid)
}

/// The hexadecimal digit of each of `nibbles`, in lower case.
#[inline(always)]
fn digits_of(nibbles: Simd<u8, 16>) -> Simd<u8, 16> {
    let letters = nibbles + Simd::splat(b'a' - 10);
    nibbles
        .simd_gt(Simd::splat(9))
        .select(letters, nibbles + Simd::splat(b'0'))
}

/// The hexadecimal digits of `words`, the high one first, in lower case.
#[inline(always)]
fn hex_digits(high: u64, low: u64) -> [u8; 32] {
    let bytes = Simd::from_array(((high as u128) << 64 | low as u128).to_be_bytes());
    let first = digits_of(bytes >> Simd::splat(4));
    let second = digits_of(bytes & Simd::splat(15));
    simd_swizzle!(
        first,
        second,
        [
            0, 16, 1, 17, 2, 18, 3, 19, 4, 20, 5, 21, 6, 22, 7, 23, 8, 24, 9, 25, 10, 26, 11, 27,
            12, 28, 13, 29, 14, 30, 15, 31
        ]
    )
    .to_array()
}

/// The units of the text of a UUID.
const UUID_LEN: usize = 36;
/// Where a UUID has its dashes.
const DASHES: [usize; 4] = [8, 13, 18, 23];

/// The words of the UUID that `text` spells, the low one first, each `None`
/// where a character of its own digits is no digit; both are `None` when the
/// text has another length or no dash where one belongs.
#[inline(always)]
pub fn uuid_words<E: Ascii>(text: &[E::Unit]) -> [Option<u64>; 2] {
    let Ok(text) = <&[E::Unit; UUID_LEN]>::try_from(text) else {
        return [None; 2];
    };
    let chars = bytes::<E, UUID_LEN>(text);
    let dashes = Simd::from_array(DASHES.map(
        #[inline(always)]
        |at| chars[at],
    ));
    if dashes.simd_ne(Simd::splat(b'-')).any() {
        return [None; 2];
    }
    // the digits without the dashes: each group moves left by the dashes
    // before it, and what a copy leaves behind the next one overwrites
    let mut digits = [0; 32];
    digits[..8].copy_from_slice(&chars[..8]);
    digits[8..12].copy_from_slice(&chars[9..13]);
    digits[12..16].copy_from_slice(&chars[14..18]);
    digits[16..20].copy_from_slice(&chars[19..23]);
    digits[20..].copy_from_slice(&chars[24..]);
    let ([high, low], invalid) = hex_words(&digits);
    [
        (invalid >> 16 == 0).then_some(low),
        (invalid as u16 == 0).then_some(high),
    ]
}

/// The canonical text of a UUID of the words `low` and `high`.
#[inline(always)]
pub fn uuid_text(low: u64, high: u64) -> [u8; UUID_LEN] {
    let digits = hex_digits(high, low);
    let mut out = [b'-'; UUID_LEN];
    out[..8].copy_from_slice(&digits[..8]);
    out[9..13].copy_from_slice(&digits[8..12]);
    out[14..18].copy_from_slice(&digits[12..16]);
    out[19..23].copy_from_slice(&digits[16..20]);
    out[24..].copy_from_slice(&digits[20..]);
    out
}

/// The most hexadecimal digits of a LONG256.
pub const LONG256_DIGITS: usize = 64;

/// The words of the number that `digits` spells in hexadecimal, the lowest
/// first; `None` when a character is no digit or there are more than
/// [`LONG256_DIGITS`]. No digits spell 0.
#[inline(always)]
pub fn long256_words<E: Ascii>(digits: &[E::Unit]) -> Option<[u64; 4]> {
    let from = LONG256_DIGITS.checked_sub(digits.len())?;
    let mut chars = [b'0'; LONG256_DIGITS];
    for (slot, unit) in chars.get_mut(from..)?.iter_mut().zip(digits) {
        *slot = E::byte(*unit);
    }
    let (halves, _) = chars.as_chunks::<32>();
    let ([w3, w2], front) = hex_words(&halves[0]);
    let ([w1, w0], back) = hex_words(&halves[1]);
    (front | back == 0).then_some([w0, w1, w2, w3])
}

/// The text of a LONG256: `0x`, then its digits by whole bytes, without the
/// leading ones that are 0; `len` bytes of the result hold it.
#[inline(always)]
pub fn long256_text(words: [u64; 4]) -> ([u8; LONG256_DIGITS + 2], usize) {
    let [w0, w1, w2, w3] = words;
    let mut digits = [0; LONG256_DIGITS];
    digits[..32].copy_from_slice(&hex_digits(w3, w2));
    digits[32..].copy_from_slice(&hex_digits(w1, w0));
    let bits = match words.iter().rposition(|&word| word != 0) {
        Some(at) => 64 * at + 64 - words[at].leading_zeros() as usize,
        None => 0,
    };
    let len = 2 * bits.div_ceil(8).max(1);
    let mut out = [0; LONG256_DIGITS + 2];
    out[..2].copy_from_slice(b"0x");
    out[2..2 + len].copy_from_slice(&digits[LONG256_DIGITS - len..]);
    (out, len + 2)
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::kernel::expr::tests::layouts::utf16;

    /// `uuid_words` of `text` in both encodings, which agree.
    fn uuid(text: &str) -> [Option<u64>; 2] {
        let wide = utf16(text);
        let words = uuid_words::<Utf8>(text.as_bytes());
        assert_eq!(uuid_words::<Utf16>(wide.as_chunks().0), words, "{text}");
        words
    }

    fn long256(digits: &str) -> Option<[u64; 4]> {
        let wide = utf16(digits);
        let words = long256_words::<Utf8>(digits.as_bytes());
        assert_eq!(
            long256_words::<Utf16>(wide.as_chunks().0),
            words,
            "{digits}"
        );
        words
    }

    #[test]
    fn a_uuid_reads_each_half_on_its_own() {
        const TEXT: &str = "a0eebc99-9C0B-4ef8-bb6d-6BB9bd380a11";
        const HIGH: u64 = 0xa0ee_bc99_9c0b_4ef8;
        const LOW: u64 = 0xbb6d_6bb9_bd38_0a11;
        assert_eq!(uuid(TEXT), [Some(LOW), Some(HIGH)]);
        for (at, c) in TEXT.char_indices() {
            // what surrounds the digits and the letters in ASCII, and beyond
            for bad in ['/', ':', '@', 'G', '`', 'g', ' ', '\0', '_'] {
                let mut text = TEXT.to_string();
                text.replace_range(at..=at, &bad.to_string());
                let expected = match at {
                    _ if c == '-' => [None, None],
                    0..18 => [Some(LOW), None],
                    _ => [None, Some(HIGH)],
                };
                assert_eq!(uuid(&text), expected, "{text}");
            }
        }
        for text in [
            "",
            "a",
            &TEXT[1..],
            &format!("{TEXT}0"),
            &TEXT.replace('-', ""),
        ] {
            assert_eq!(uuid(text), [None, None], "{text}");
        }
        // a unit past ASCII is no digit, also when its low byte is one
        let mut wide = utf16(TEXT);
        wide[1] = 1;
        assert_eq!(uuid_words::<Utf16>(wide.as_chunks().0), [Some(LOW), None]);
    }

    #[test]
    fn a_long256_reads_its_digits_from_the_right() {
        assert_eq!(long256(""), Some([0; 4]));
        assert_eq!(long256("f"), Some([15, 0, 0, 0]));
        assert_eq!(long256("10000000000000000"), Some([0, 1, 0, 0]));
        let digits = "0123456789abcdefFEDCBA98765432100f1e2d3c4b5a69788796a5b4c3d2e1f0";
        assert_eq!(
            long256(digits),
            Some([
                0x8796_a5b4_c3d2_e1f0,
                0x0f1e_2d3c_4b5a_6978,
                0xfedc_ba98_7654_3210,
                0x0123_4567_89ab_cdef,
            ])
        );
        assert_eq!(long256(&format!("{digits}0")), None);
        for at in [0, 31, 32, 63] {
            let mut bad = digits.to_string();
            bad.replace_range(at..=at, "x");
            assert_eq!(long256(&bad), None, "{at}");
        }
    }

    #[test]
    fn texts_show_the_words() {
        assert_eq!(
            uuid_text(0xbb6d_6bb9_bd38_0a11, 0x00ee_bc99_9c0b_4ef8).as_slice(),
            b"00eebc99-9c0b-4ef8-bb6d-6bb9bd380a11"
        );
        for (words, expected) in [
            ([0; 4], "0x00".to_string()),
            ([0xf, 0, 0, 0], "0x0f".to_string()),
            ([0x100, 0, 0, 0], "0x0100".to_string()),
            ([0xa, 1, 0, 0], format!("0x01{:016x}", 0xa)),
            ([0, 0, 0x1234, 0], format!("0x1234{:032x}", 0)),
            (
                [1, 2, 3, u64::MAX],
                format!("0x{:016x}{:016x}{:016x}{:016x}", u64::MAX, 3, 2, 1),
            ),
        ] {
            let (text, len) = long256_text(words);
            assert_eq!(std::str::from_utf8(&text[..len]).unwrap(), expected);
        }
    }
}
