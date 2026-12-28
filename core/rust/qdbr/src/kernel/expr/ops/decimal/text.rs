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

//! The casts between decimals and text.
//!
//! A decimal prints every digit of its scale. A text reads as a decimal when
//! the type holds the number it spells exactly; unlike the other casts of a
//! text, this one fails a row whose text it cannot read.

use crate::kernel::error::{KernelError, KernelResult};
use crate::kernel::expr::errors::RowError;
use crate::kernel::expr::ops::kernels::rows;
use crate::kernel::expr::ops::text::format::{digits_of, ReadTexts, NUMBER_ROOM};
use crate::kernel::expr::ops::text::kernels::compute;
use crate::kernel::expr::ops::text::number::inconvertible_text;
use crate::kernel::expr::ops::text::parse;
use crate::kernel::expr::ops::text::units::{Ascii, Units, NOT_ASCII};
use crate::kernel::expr::ops::Family;
use crate::kernel::expr::registry::{Args, Conversion, Cx, Kernel, KernelFn, Mode, Op};
use crate::kernel::expr::types::{tag, SqlType};
use crate::kernel::expr::vector::Vector;
use crate::kernel::expr::view::{Utf16, Utf8, View};
use std::marker::PhantomData;
use std::mem::size_of;
use std::slice;

use super::operand::{storing, Cells, Class, Operand, Stored};
use super::wide::{pow10, I256, U256};

pub(in crate::kernel::expr::ops) const FAMILY: Family = Family::of_conversions(conversion);

fn conversion(source: SqlType, conversion: Conversion) -> Option<Op> {
    let Conversion { target, mode } = conversion;
    if mode != Mode::Cast {
        return None;
    }
    if source.is_decimal() {
        let run: KernelFn = match target.tag() {
            tag::STRING => print::<Utf16>,
            tag::VARCHAR => print::<Utf8>,
            _ => return None,
        };
        return Some(Op::Kernel(Kernel::new(run, false)));
    }
    if !target.is_decimal() {
        return None;
    }
    let run: KernelFn = match source.tag() {
        tag::STRING => read::<Utf16, false>,
        tag::VARCHAR => read::<Utf8, false>,
        tag::CHAR => read_char,
        _ => return None,
    };
    Some(Op::Kernel(Kernel::new(run, true)))
}

/// The cast of a text of type `encoding` that an expiry policy states: a text that spells no
/// decimal is NULL.
pub(in crate::kernel::expr::ops) fn policy_kernel(encoding: SqlType) -> Kernel {
    let run: KernelFn = if encoding == SqlType::VARCHAR {
        read::<Utf8, true>
    } else {
        read::<Utf16, true>
    };
    Kernel::new(run, false)
}

/// The room for the text of a decimal of any width: a sign, a point and the
/// digits of 256 bits.
pub const WIDE_ROOM: usize = 80;

/// The digits of a group, which 64 bits hold.
const GROUP: usize = 19;
/// The groups of the digits of 256 bits.
const GROUPS: usize = 5;

/// The digits of `value` at the end of a buffer, and where they start.
#[inline(always)]
fn wide_digits_of(value: U256) -> ([u8; GROUP * GROUPS], usize) {
    let mut out = [b'0'; GROUP * GROUPS];
    let mut from = out.len();
    let mut left = value;
    for to in out.as_chunks_mut::<GROUP>().0.iter_mut().rev() {
        let quotient = left.div_pow10(GROUP as u32);
        let group = left.wrapping_sub(quotient.wrapping_mul(pow10(GROUP as u32)));
        let (digits, first) = digits_of(group.lo as u64);
        if let Some(digits) = digits.last_chunk() {
            *to = *digits;
        }
        from -= GROUP;
        left = quotient;
        if left.is_zero() {
            // a group of zero prints one digit
            from += first.saturating_sub(digits.len() - GROUP);
            break;
        }
    }
    (out, from)
}

/// `Decimal256.toSink`: `digits`, the last `scale` of them after a point.
#[inline(always)]
fn text_of<const N: usize>(digits: &[u8], scale: usize, is_negative: bool) -> Ascii<N> {
    #[inline(always)]
    fn copy(digits: &[u8], to: &mut [u8]) {
        for (to, &digit) in to.iter_mut().zip(digits) {
            *to = digit;
        }
    }
    // the buffer holds zeros
    let mut out = Ascii::EMPTY;
    let at = is_negative as usize;
    if is_negative {
        out.bytes[0] = b'-';
    }
    let to = &mut out.bytes[at..];
    let len = if digits.len() > scale {
        let whole = digits.len() - scale;
        copy(&digits[..whole], to);
        if scale == 0 {
            whole
        } else {
            to[whole] = b'.';
            copy(&digits[whole..], &mut to[whole + 1..]);
            digits.len() + 1
        }
    } else {
        to[1] = b'.';
        copy(digits, &mut to[2 + scale - digits.len()..]);
        2 + scale
    };
    out.len = at + len;
    out
}

/// The texts of an operand of decimals.
pub struct DecimalTexts<'a> {
    operand: Operand<'a>,
    width: usize,
}

impl<'a> DecimalTexts<'a> {
    /// The texts of argument `index`.
    pub fn of(cx: &Cx, args: &Args<'a>, index: usize) -> KernelResult<Self> {
        Ok(Self {
            operand: Operand::of(cx, args, index)?,
            width: args.get(index)?.width(),
        })
    }

    pub fn is_scalar(&self) -> bool {
        self.operand.is_scalar()
    }

    /// Hands `reader` the text of each row, or `None` for NULL.
    pub fn read<R: ReadTexts>(self, reader: R) -> KernelResult<()> {
        let Self { operand, width } = self;
        let scale = operand.scale as usize;
        /// The value of `row`; a row outside the operand is NULL.
        #[inline(always)]
        fn at<S: Stored, T: Class>(values: &[S], row: usize) -> T {
            values.get(row).map_or(T::NULL, |value| value.to())
        }
        if width <= 8 {
            let text = {
                #[inline(always)]
                |value: i64| {
                    (!value.is_null()).then(|| {
                        let (digits, from) = digits_of(value.unsigned_abs());
                        text_of::<NUMBER_ROOM>(&digits[from..], scale, value < 0)
                    })
                }
            };
            // a loop of its own for each of the common storages
            return match operand.cells {
                Cells::W32(values) => reader.read(
                    #[inline(always)]
                    |row| text(at(values, row)),
                ),
                Cells::W64(values) => reader.read(
                    #[inline(always)]
                    |row| text(at(values, row)),
                ),
                cells => reader.read(
                    #[inline(always)]
                    |row| text(cells.at(row)),
                ),
            };
        }
        let text = {
            #[inline(always)]
            |value: I256| {
                (!value.is_null()).then(|| {
                    let (digits, from) = wide_digits_of(value.magnitude());
                    text_of::<WIDE_ROOM>(&digits[from..], scale, value.is_negative())
                })
            }
        };
        match operand.cells {
            Cells::W128(values) => reader.read(
                #[inline(always)]
                |row| text(at(values, row)),
            ),
            cells => reader.read(
                #[inline(always)]
                |row| text(cells.at(row)),
            ),
        }
    }
}

/// The cast of a decimal to a text.
fn print<E: Units>(cx: &mut Cx, args: &Args, out: &mut Vector) -> KernelResult<()> {
    struct Print<'a, 'c, E> {
        cx: &'a mut Cx<'c>,
        is_shared: bool,
        out: &'a mut Vector,
        encoding: PhantomData<E>,
    }

    impl<E: Units> ReadTexts for Print<'_, '_, E> {
        #[inline(always)]
        fn read<const N: usize>(
            self,
            text: impl Fn(usize) -> Option<Ascii<N>> + Copy,
        ) -> KernelResult<()> {
            compute(
                self.cx,
                self.is_shared,
                self.out,
                #[inline(always)]
                |row, arena| {
                    Ok(match text(row) {
                        Some(text) => text.store::<E>(arena)?,
                        None => View::NULL,
                    })
                },
            )
        }
    }

    let texts = DecimalTexts::of(cx, args, 0)?;
    let is_shared = texts.is_scalar();
    texts.read(Print::<E> { cx, is_shared, out, encoding: PhantomData })
}

/// The cast of a text. With `IS_LENIENT` one that spells no decimal is NULL and does not fail
/// its row.
fn read<E: Units, const IS_LENIENT: bool>(
    cx: &mut Cx,
    args: &Args,
    out: &mut Vector,
) -> KernelResult<()> {
    let a = args.get(0)?;
    let texts = a.per_row::<View>(cx.rows)?;
    let (source, target) = (cx.source_type()?, cx.ty);
    read_rows::<E>(
        cx,
        a.is_scalar(),
        out,
        #[inline(always)]
        |row| {
            let text = texts.at(row);
            // SAFETY: `rows` asks for selected rows, and the operand holds
            // texts of the encoding.
            (!text.is_null()).then(|| unsafe { text.units::<E>() })
        },
        #[inline(always)]
        |row| (!IS_LENIENT).then(|| inconvertible_text(texts.at(row), E::TYPE, source, target, 0)),
    )
}

/// [`read`] of a CHAR, which is the text of one character, or NULL when 0.
fn read_char(cx: &mut Cx, args: &Args, out: &mut Vector) -> KernelResult<()> {
    let a = args.get(0)?;
    // the text a failure shows lies in the operand
    let chars = a.values::<u16>()?;
    let is_scalar = a.is_scalar();
    if !is_scalar && chars.len() != cx.rows {
        return Err(KernelError::invalid(format!(
            "an operand of {} rows in a batch of {}",
            chars.len(),
            cx.rows
        )));
    }
    let target = cx.ty;
    let text = |row: usize| -> &[[u8; 2]] {
        let char = chars.get(if is_scalar { 0 } else { row });
        // SAFETY: a unit is the two bytes of a character
        char.map_or(&[], |char| unsafe {
            slice::from_raw_parts((char as *const u16).cast(), 1)
        })
    };
    read_rows::<Utf16>(
        cx,
        is_scalar,
        out,
        #[inline(always)]
        |row| Some(text(row)).filter(|&text| text != [[0, 0]]),
        |row| {
            let text = View::text::<Utf16>(text(row), false).unwrap_or(View::NULL);
            Some(inconvertible_text(
                text,
                SqlType::STRING,
                SqlType::CHAR,
                target,
                0,
            ))
        },
    )
}

/// Reads the text of each selected row, `None` for NULL, as a decimal of the
/// type of the result. A row whose text spells none fails with `error`, or is NULL without
/// one.
#[inline(always)]
fn read_rows<'a, E: Units>(
    cx: &mut Cx,
    is_scalar: bool,
    out: &mut Vector,
    text: impl Fn(usize) -> Option<&'a [E::Unit]> + Copy,
    error: impl Fn(usize) -> Option<RowError> + Copy,
) -> KernelResult<()> {
    #[inline(always)]
    fn run<'a, E: Units, T: Class, S: Stored>(
        cx: &mut Cx,
        is_scalar: bool,
        out: &mut Vector,
        text: impl Fn(usize) -> Option<&'a [E::Unit]>,
        error: impl Fn(usize) -> Option<RowError>,
    ) -> KernelResult<()> {
        let (precision, scale) = (cx.ty.decimal_precision(), cx.ty.decimal_scale());
        rows::<S>(
            cx,
            out,
            is_scalar,
            #[inline(always)]
            |row| {
                let Some(text) = text(row) else {
                    return Ok(S::of(T::NULL));
                };
                match parse_decimal::<E, T>(text, precision, scale) {
                    Some(value) => Ok(S::of(value)),
                    None => error(row).map_or(Ok(S::of(T::NULL)), Err),
                }
            },
        )
    }

    storing!(out.width(), S => match size_of::<S>() {
        ..=8 => run::<E, i64, S>(cx, is_scalar, out, text, error),
        16 => run::<E, i128, S>(cx, is_scalar, out, text, error),
        _ => run::<E, I256, S>(cx, is_scalar, out, text, error),
    })
}

/// The digits a group of 64 bits holds with a sign.
const DIGITS_64: u32 = 18;

/// `DecimalParser.parse` with a precision and a scale, neither strict nor
/// lossy: the number at `scale`, or `None` when the text spells none, one of
/// more digits than `precision`, or one with a digit past the scale.
#[inline(always)]
fn parse_decimal<E: Units, T: Class>(text: &[E::Unit], precision: u32, scale: u32) -> Option<T> {
    let mut rest = text;
    let last = |text: &[E::Unit]| text.last().map_or(NOT_ASCII, |&unit| E::ascii(unit) | 0x20);
    // the suffix of a decimal keeps the zeros at the end significant
    let is_strict = last(rest) == b'm';
    if is_strict {
        rest = &rest[..rest.len() - 1];
    }
    if matches!(last(rest), b'f' | b'd') {
        rest = &rest[..rest.len() - 1];
    }
    let start = rest.iter().position(|&unit| E::ascii(unit) != b' ')?;
    rest = &rest[start..];
    let sign = rest.first().map_or(NOT_ASCII, |&unit| E::ascii(unit));
    if matches!(sign, b'-' | b'+') {
        rest = &rest[1..];
    }
    let first = E::ascii(*rest.first()?);
    if first >= b'I' && (starts_with::<E>(rest, b"NaN") || starts_with::<E>(rest, b"Infinity")) {
        return Some(T::NULL);
    }

    let count = |text: &[E::Unit], is_counted: fn(u8) -> bool| {
        let end = text.iter().position(|&unit| !is_counted(E::ascii(unit)));
        end.unwrap_or(text.len())
    };
    let is_digit = |byte: u8| byte.is_ascii_digit();
    let (mut whole, mut rest) = rest.split_at(count(rest, is_digit));
    let mut fraction: &[E::Unit] = &[];
    if rest.first().is_some_and(|&unit| E::ascii(unit) == b'.') {
        (fraction, rest) = rest[1..].split_at(count(&rest[1..], is_digit));
    }
    if whole.is_empty() && fraction.is_empty() {
        return None;
    }
    whole = &whole[count(whole, |byte| byte == b'0')..];
    if !is_strict {
        let zero = E::of_ascii(b'0');
        let end = fraction.iter().rposition(|&unit| unit != zero);
        fraction = &fraction[..end.map_or(0, |last| last + 1)];
    }
    let exponent = match rest.split_first() {
        None => 0,
        Some((&letter, digits)) if E::ascii(letter) | 0x20 == b'e' => {
            parse::int::<E>(digits)? as i64
        }
        Some(_) => return None,
    };
    // the digits after the point once the exponent moved it
    let digits_after = fraction.len() as i64 - exponent;
    if digits_after > scale as i64 {
        return None;
    }
    if whole.is_empty() {
        fraction = &fraction[count(fraction, |byte| byte == b'0')..];
    }
    let digits = whole.len() + fraction.len();
    if digits == 0 {
        // the type has a digit for each of its scale
        return Some(T::of_i64(0));
    }
    let zeros = scale as i64 - digits_after;
    if digits as i64 + zeros > precision as i64 {
        return None;
    }

    let mut value = T::of_i64(0);
    let (mut group, mut group_digits) = (0i64, 0);
    for &unit in whole.iter().chain(fraction) {
        if group_digits == DIGITS_64 {
            value = value.times_pow10(T::pow10(DIGITS_64)).add(T::of_i64(group));
            (group, group_digits) = (0, 0);
        }
        group = group * 10 + E::ascii(unit).wrapping_sub(b'0') as i64;
        group_digits += 1;
    }
    value = value
        .times_pow10(T::pow10(group_digits))
        .add(T::of_i64(group))
        .times_pow10(T::pow10(zeros as u32));
    Some(if sign == b'-' {
        T::of_i64(0).sub(value)
    } else {
        value
    })
}

#[inline(always)]
fn starts_with<E: Units>(text: &[E::Unit], word: &[u8]) -> bool {
    text.len() >= word.len()
        && text
            .iter()
            .zip(word)
            .all(|(&unit, &letter)| E::ascii(unit) == letter)
}

#[cfg(test)]
mod tests {
    use super::*;

    /// The value of `text` in every class that holds `precision` digits, which
    /// agree.
    fn parse_all(text: &str, precision: u32, scale: u32) -> Option<I256> {
        let utf16: Vec<[u8; 2]> = text.encode_utf16().map(u16::to_le_bytes).collect();
        let wide = parse_decimal::<Utf16, I256>(&utf16, precision, scale);
        assert_eq!(
            parse_decimal::<Utf8, I256>(text.as_bytes(), precision, scale),
            wide,
            "{text}"
        );
        if precision <= 38 {
            let value = parse_decimal::<Utf8, i128>(text.as_bytes(), precision, scale);
            assert_eq!(value.map(Class::i256), wide, "{text}");
        }
        if precision <= 18 {
            let value = parse_decimal::<Utf8, i64>(text.as_bytes(), precision, scale);
            assert_eq!(value.map(Class::i256), wide, "{text}");
        }
        wide
    }

    #[test]
    fn a_text_reads_as_the_number_it_spells() {
        for (text, precision, scale, expected) in [
            ("0", 1, 0, 0),
            ("1.5", 3, 2, 150),
            ("-1.5", 3, 2, -150),
            ("+1.5", 3, 2, 150),
            ("  1.5", 3, 2, 150),
            (".5", 2, 1, 5),
            ("5.", 2, 1, 50),
            ("0.", 2, 1, 0),
            ("-0", 2, 1, 0),
            ("000123", 3, 0, 123),
            ("1.500", 2, 1, 15),
            ("0.000", 1, 0, 0),
            ("1.5m", 2, 1, 15),
            ("1.5M", 2, 1, 15),
            ("1.5d", 2, 1, 15),
            ("1.5F", 2, 1, 15),
            ("1.5fm", 2, 1, 15),
            ("12e3", 5, 0, 12_000),
            ("12E-1", 3, 2, 120),
            ("1.23e1", 3, 1, 123),
            ("0.00012e4", 2, 1, 12),
            ("0e2147483647", 1, 0, 0),
            ("999999999999999999", 18, 0, 999_999_999_999_999_999),
            ("-0.999999999999999999", 18, 18, -999_999_999_999_999_999),
            ("0.000000000000000000001e21", 3, 2, 100),
        ] {
            assert_eq!(
                parse_all(text, precision, scale),
                Some(I256::of(expected)),
                "{text}"
            );
        }
        let largest = "9".repeat(76);
        let expected = pow10(76).wrapping_sub(U256::ONE).signed(false);
        assert_eq!(parse_all(&largest, 76, 0), Some(expected));
        let least = format!("-0.{largest}");
        assert_eq!(
            parse_all(&least, 76, 76),
            Some(pow10(76).wrapping_sub(U256::ONE).signed(true))
        );
    }

    #[test]
    fn the_words_for_no_number_are_null() {
        for text in [
            "NaN",
            "-NaN",
            "Infinity",
            "+Infinity",
            "-Infinity",
            "NaNs",
            "Infinity!",
        ] {
            assert_eq!(parse_all(text, 10, 2), Some(I256::NULL), "{text}");
        }
    }

    #[test]
    fn a_text_that_spells_no_decimal_of_the_type_does_not_parse() {
        for (text, precision, scale) in [
            ("", 3, 1),
            (" ", 3, 1),
            ("m", 3, 1),
            ("-", 3, 1),
            (".", 3, 1),
            ("e1", 3, 1),
            ("1 ", 3, 1),
            ("\t1", 3, 1),
            ("- 1", 3, 1),
            ("--1", 3, 1),
            ("1.2.3", 3, 1),
            ("1_0", 3, 1),
            ("1e", 3, 1),
            ("1e1.5", 3, 1),
            ("1x", 3, 1),
            ("1mm", 3, 1),
            ("1mf", 3, 1),
            ("nan", 3, 1),
            ("Inf", 3, 1),
            ("\u{661}", 3, 1),
            // more digits than the type has
            ("1000", 3, 0),
            ("100", 3, 1),
            ("1e3", 3, 0),
            ("1e2147483647", 3, 0),
            // and more digits after the point
            ("0.01", 3, 1),
            ("1.50m", 3, 1),
            ("0.000m", 3, 1),
            ("1e-2", 3, 1),
            ("0e-2", 3, 1),
        ] {
            assert_eq!(parse_all(text, precision, scale), None, "{text}");
        }
    }

    #[test]
    fn a_decimal_prints_every_digit_of_its_scale() {
        for (value, scale, expected) in [
            (0i128, 0, "0"),
            (0, 2, "0.00"),
            (5, 2, "0.05"),
            (-5, 2, "-0.05"),
            (150, 2, "1.50"),
            (-150, 0, "-150"),
            (100, 3, "0.100"),
            (i64::MAX as i128, 18, "9.223372036854775807"),
            (10i128.pow(19), 19, "1.0000000000000000000"),
            (10i128.pow(19), 0, "10000000000000000000"),
            (i128::MAX, 38, "1.70141183460469231731687303715884105727"),
        ] {
            let (digits, from) = wide_digits_of(U256::of(value.unsigned_abs()));
            let text = text_of::<WIDE_ROOM>(&digits[from..], scale, value < 0);
            assert_eq!(text.as_bytes(), expected.as_bytes());
            if let Ok(value) = i64::try_from(value) {
                let (digits, from) = digits_of(value.unsigned_abs());
                let text = text_of::<NUMBER_ROOM>(&digits[from..], scale, value < 0);
                assert_eq!(text.as_bytes(), expected.as_bytes());
            }
        }
        // the largest magnitude 256 bits hold has 77 digits
        let largest = U256 { hi: u128::MAX >> 1, lo: u128::MAX };
        let (digits, from) = wide_digits_of(largest);
        let expected =
            "57896044618658097711785492504343953926634992332820282019728792003956564819967";
        for scale in [0, 76] {
            let text = text_of::<WIDE_ROOM>(&digits[from..], scale, true);
            let mut expected = format!("-{expected}");
            if scale > 0 {
                expected.insert(2, '.');
            }
            assert_eq!(text.as_bytes(), expected.as_bytes());
        }
        let nines = wide_digits_of(pow10(76).wrapping_sub(U256::ONE));
        let text = text_of::<WIDE_ROOM>(&nines.0[nines.1..], 76, true);
        assert_eq!(text.as_bytes(), format!("-0.{}", "9".repeat(76)).as_bytes());
    }
}
