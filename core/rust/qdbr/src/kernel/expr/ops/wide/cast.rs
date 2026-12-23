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

//! The casts between UUID or LONG256
//! and numbers or text.
//!
//! A LONG256 holds a number as the LONG it reads as, in its lowest word, with
//! zeros above it, also when that LONG is negative. The number of a LONG256
//! is that word again, except for a FLOAT and a DOUBLE, which round all 256
//! bits.

use crate::kernel::error::KernelResult;
use crate::kernel::expr::ops::blocks::{is_null, map, try_map, Lanes64, Words};
use crate::kernel::expr::ops::cast::{
    inconvertible_char, int_to_long, long_to_boolean, long_to_int,
};
use crate::kernel::expr::ops::kernels::{splat, Lane, LANES, V};
use crate::kernel::expr::ops::text::kernels::compute;
use crate::kernel::expr::ops::text::units::{store_ascii, Units};
use crate::kernel::expr::ops::wide::text::{
    long256_text, long256_words, read, uuid_text, uuid_words,
};
use crate::kernel::expr::ops::Family;
use crate::kernel::expr::registry::{Args, Conversion, Cx, Kernel, KernelFn, Mode, Op};
use crate::kernel::expr::types::{nulls, tag, SqlType};
use crate::kernel::expr::vector::Vector;
use crate::kernel::expr::view::{Utf16, Utf8, View};
use std::simd::cmp::{SimdPartialEq, SimdPartialOrd};
use std::simd::num::{SimdFloat, SimdInt, SimdUint};
use std::simd::Select;

pub(in crate::kernel::expr::ops) const FAMILY: Family = Family::of_conversions(conversion);

const NULL: u64 = nulls::LONG as u64;

fn conversion(source: SqlType, conversion: Conversion) -> Option<Op> {
    if conversion.mode != Mode::Cast {
        return None;
    }
    let (from, to) = (source.tag(), conversion.target.tag());
    let run: KernelFn = match to {
        tag::LONG256 => match from {
            tag::BOOLEAN => from_number::<u8>,
            tag::BYTE => from_number::<i8>,
            tag::SHORT => from_number::<i16>,
            tag::INT => from_number::<i32>,
            tag::LONG | tag::DATE | tag::TIMESTAMP => from_number::<i64>,
            tag::FLOAT => from_number::<f32>,
            tag::DOUBLE => from_number::<f64>,
            tag::CHAR => {
                return Some(Op::Kernel(Kernel::new("CHAR_TO_LONG256", from_char, true)));
            }
            tag::STRING => text_to_long256::<Utf16>,
            tag::VARCHAR => text_to_long256::<Utf8>,
            _ => return None,
        },
        tag::UUID => match from {
            // the text of one character, which is no UUID
            tag::CHAR => {
                return Some(Op::Through(Conversion {
                    target: SqlType::STRING,
                    mode: Mode::Implicit,
                }));
            }
            tag::STRING => text_to_uuid::<Utf16>,
            tag::VARCHAR => text_to_uuid::<Utf8>,
            _ => return None,
        },
        _ if from == tag::LONG256 => match to {
            tag::BOOLEAN => |cx, args, out| from_low(cx, args, out, long_to_boolean),
            tag::BYTE => |cx, args, out| from_low(cx, args, out, |v| v.cast::<i8>()),
            tag::SHORT => |cx, args, out| from_low(cx, args, out, |v| v.cast::<i16>()),
            tag::CHAR => |cx, args, out| from_low(cx, args, out, |v| v.cast::<u16>()),
            tag::INT => |cx, args, out| from_low(cx, args, out, long_to_int),
            tag::LONG | tag::DATE | tag::TIMESTAMP => |cx, args, out| {
                from_low(
                    cx,
                    args,
                    out,
                    #[inline(always)]
                    |v| v,
                )
            },
            tag::FLOAT => |cx, args, out| rounded(cx, args, out, f32::NAN, to_float),
            tag::DOUBLE => |cx, args, out| rounded(cx, args, out, f64::NAN, to_double),
            tag::STRING => long256_to_text::<Utf16>,
            tag::VARCHAR => long256_to_text::<Utf8>,
            _ => return None,
        },
        tag::STRING if from == tag::UUID => uuid_to_text::<Utf16>,
        tag::VARCHAR if from == tag::UUID => uuid_to_text::<Utf8>,
        _ => return None,
    };
    Some(Op::Kernel(Kernel::new("WIDE_CAST", run, false)))
}

/// A number that casts to a LONG256.
trait Number: Lane {
    /// The LONG each lane reads as, and the lanes that hold a number.
    fn to_long(value: V<Self>) -> (V<i64>, Lanes64);
}

macro_rules! integer {
    ($($ty:ty),*) => {$(
        impl Number for $ty {
            #[inline(always)]
            fn to_long(value: V<Self>) -> (V<i64>, Lanes64) {
                (value.cast(), Lanes64::splat(true))
            }
        }
    )*};
}
integer!(u8, i8, i16);

impl Number for i32 {
    #[inline(always)]
    fn to_long(value: V<i32>) -> (V<i64>, Lanes64) {
        i64::to_long(int_to_long(value))
    }
}

impl Number for i64 {
    #[inline(always)]
    fn to_long(value: V<i64>) -> (V<i64>, Lanes64) {
        (value, value.simd_ne(splat(nulls::LONG)))
    }
}

impl Number for f32 {
    #[inline(always)]
    fn to_long(value: V<f32>) -> (V<i64>, Lanes64) {
        // a DOUBLE holds every FLOAT, so the cast truncates the same value
        f64::to_long(value.cast())
    }
}

impl Number for f64 {
    #[inline(always)]
    fn to_long(value: V<f64>) -> (V<i64>, Lanes64) {
        (value.cast(), value.is_finite())
    }
}

/// The LONG256 of each lane's LONG.
#[inline(always)]
fn widened(value: V<i64>, is_number: Lanes64) -> Words<4> {
    let above = is_number.select(splat(0), splat(NULL));
    let low = is_number.select(value.cast::<u64>(), splat(NULL));
    [low, above, above, above]
}

fn from_number<T: Number>(cx: &mut Cx, args: &Args, out: &mut Vector) -> KernelResult<()> {
    map::<T, [u64; 4], 1>(
        cx,
        [args.get(0)?],
        out,
        #[inline(always)]
        |[value]| {
            let (value, is_number) = T::to_long(value);
            widened(value, is_number)
        },
    )
}

/// The digit that a CHAR spells; any other CHAR fails.
fn from_char(cx: &mut Cx, args: &Args, out: &mut Vector) -> KernelResult<()> {
    try_map::<u16, [u64; 4], 1>(
        cx,
        [args.get(0)?],
        out,
        #[inline(always)]
        |[c]| {
            // a CHAR below '0' wraps above 9
            let digit = c - splat(b'0' as u16);
            (
                widened(digit.cast(), Lanes64::splat(true)),
                digit.simd_le(splat(9)).to_bitmask(),
            )
        },
        |[c]| inconvertible_char(c, SqlType::LONG),
    )
}

/// The lowest word of a LONG256 as a LONG, converted by `f`.
#[inline(always)]
fn from_low<R: Lane>(
    cx: &mut Cx,
    args: &Args,
    out: &mut Vector,
    f: impl Fn(V<i64>) -> V<R> + Copy,
) -> KernelResult<()> {
    map::<[u64; 4], R, 1>(
        cx,
        [args.get(0)?],
        out,
        #[inline(always)]
        |[[low, ..]]| f(low.cast()),
    )
}

/// The floating value `f` rounds a LONG256 to, `null` for NULL.
#[inline(always)]
fn rounded<R: Lane>(
    cx: &mut Cx,
    args: &Args,
    out: &mut Vector,
    null: R,
    f: impl Fn([u64; 4]) -> R + Copy,
) -> KernelResult<()> {
    map::<[u64; 4], R, 1>(
        cx,
        [args.get(0)?],
        out,
        #[inline(always)]
        |[words]| {
            let is_null = is_null(words).to_array();
            let words = words.map(
                #[inline(always)]
                |word| word.to_array(),
            );
            let mut values = [null; LANES];
            for (lane, value) in values.iter_mut().enumerate() {
                if !is_null[lane] {
                    *value = f([
                        words[0][lane],
                        words[1][lane],
                        words[2][lane],
                        words[3][lane],
                    ]);
                }
            }
            V::from_array(values)
        },
    )
}

/// The highest 64 bits of the number of `words` from its first bit that is
/// set, the last of them also set when a bit below them is, so that a
/// conversion rounds them as it would round the whole number; and the power of
/// two that scales them.
#[inline(always)]
fn leading(words: [u64; 4]) -> (u64, i32) {
    let at = words.iter().rposition(|&word| word != 0).unwrap_or(0);
    let shift = words[at].leading_zeros() % 64;
    let mut top = words[at] << shift;
    let mut rest = 0;
    if at > 0 {
        // the bits of the word below that move up, and those that do not
        let below = (words[at - 1] as u128) << shift;
        top |= (below >> 64) as u64;
        rest = below as u64;
    }
    for word in words.iter().take(at.saturating_sub(1)) {
        rest |= word;
    }
    (top | (rest != 0) as u64, 64 * at as i32 - shift as i32)
}

/// The power of two `exponent`, which is within the range of a DOUBLE.
#[inline(always)]
fn power_of_two(exponent: i32) -> f64 {
    f64::from_bits(((exponent + 1023) as u64) << 52)
}

/// `Long256Util.toDouble`: the DOUBLE nearest to an unsigned number of 256
/// bits.
#[inline(always)]
fn to_double(words: [u64; 4]) -> f64 {
    let (top, exponent) = leading(words);
    top as f64 * power_of_two(exponent)
}

/// `Long256Util.toFloat`: the FLOAT nearest to an unsigned number of 256 bits,
/// or infinity.
#[inline(always)]
fn to_float(words: [u64; 4]) -> f32 {
    let (top, exponent) = leading(words);
    // the FLOAT is exact as a DOUBLE, whose range holds its product
    (top as f32 as f64 * power_of_two(exponent)) as f32
}

/// A UUID from text, each half on its own: NULL where the text spells none.
fn text_to_uuid<E: Units>(cx: &mut Cx, args: &Args, out: &mut Vector) -> KernelResult<()> {
    read::<E, [u64; 2]>(
        cx,
        args,
        0,
        out,
        #[inline(always)]
        |_, text| {
            let [low, high] = match text {
                Some(text) => uuid_words::<E>(text),
                None => [None; 2],
            };
            Ok([low.unwrap_or(NULL), high.unwrap_or(NULL)])
        },
    )
}

/// `Numbers.extractLong256`: `0x` and an even number of hexadecimal digits, at
/// most 64; any other text is NULL.
fn text_to_long256<E: Units>(cx: &mut Cx, args: &Args, out: &mut Vector) -> KernelResult<()> {
    read::<E, [u64; 4]>(
        cx,
        args,
        0,
        out,
        #[inline(always)]
        |_, text| {
            let words = match text {
                Some([zero, x, digits @ ..])
                    if E::ascii(*zero) == b'0'
                        && E::ascii(*x) == b'x'
                        && !digits.is_empty()
                        && digits.len().is_multiple_of(2) =>
                {
                    long256_words::<E>(digits)
                }
                _ => None,
            };
            Ok(words.unwrap_or([NULL; 4]))
        },
    )
}

fn uuid_to_text<E: Units>(cx: &mut Cx, args: &Args, out: &mut Vector) -> KernelResult<()> {
    let a = args.get(0)?;
    let ids = a.per_row::<[u64; 2]>(cx.rows)?;
    compute(
        cx,
        a.is_scalar(),
        out,
        #[inline(always)]
        |row, arena| {
            Ok(match ids.at(row) {
                [NULL, NULL] => View::NULL,
                [low, high] => store_ascii::<E>(&uuid_text(low, high), arena)?,
            })
        },
    )
}

fn long256_to_text<E: Units>(cx: &mut Cx, args: &Args, out: &mut Vector) -> KernelResult<()> {
    let a = args.get(0)?;
    let numbers = a.per_row::<[u64; 4]>(cx.rows)?;
    compute(
        cx,
        a.is_scalar(),
        out,
        #[inline(always)]
        |row, arena| {
            Ok(match numbers.at(row) {
                [NULL, NULL, NULL, NULL] => View::NULL,
                words => {
                    let (text, len) = long256_text(words);
                    store_ascii::<E>(&text[..len], arena)?
                }
            })
        },
    )
}

#[cfg(test)]
mod tests {
    use super::*;

    /// `words`, whose value is below 2^128, as a number.
    fn number(words: [u64; 4]) -> u128 {
        assert_eq!(words[2..], [0, 0]);
        (words[1] as u128) << 64 | words[0] as u128
    }

    #[test]
    fn a_number_rounds_to_the_nearest_and_ties_to_even() {
        // around the last bit of the significand, for a DOUBLE and a FLOAT, and
        // with a bit far below that breaks a tie
        for bits in [0, 1, 23, 24, 25, 52, 53, 54, 63, 64, 65, 100, 127] {
            for low in [0, 1, 2, 3] {
                for below in [24, 25, 53, 54] {
                    let value = (1u128 << bits)
                        | (low << (bits.max(below) - below))
                        | (low & 1) << (bits.max(60) - 60);
                    let words = [value as u64, (value >> 64) as u64, 0, 0];
                    assert_eq!(number(words), value);
                    // Rust rounds a u128 as IEEE 754 asks
                    assert_eq!(to_double(words), value as f64, "{value:#x}");
                    assert_eq!(to_float(words), value as f32, "{value:#x}");
                }
            }
        }
        assert_eq!(to_double([0; 4]).to_bits(), 0);
        assert_eq!(to_float([0; 4]).to_bits(), 0);
    }

    #[test]
    fn a_number_past_a_float_is_infinite() {
        assert_eq!(to_double([0, 0, 0, 1 << 63]), 2f64.powi(255));
        assert_eq!(to_double([u64::MAX; 4]), 2f64.powi(256));
        assert_eq!(to_double([1, 0, 0, 1]), 2f64.powi(192));
        // a tie in the highest word, which the lowest bit of the number breaks
        let tie = 1 << 63 | 1 << 10;
        assert_eq!(to_double([0, 0, 0, tie]), 2f64.powi(255));
        assert_eq!(to_double([1, 0, 0, tie]), 2f64.powi(255) + 2f64.powi(203));
        assert_eq!(to_float([u64::MAX; 4]), f32::INFINITY);
        assert_eq!(to_float([0, u64::MAX, 0, 0]), f32::INFINITY);
        assert_eq!(to_float([0, u64::MAX << 40, 0, 0]), f32::MAX);
    }
}
