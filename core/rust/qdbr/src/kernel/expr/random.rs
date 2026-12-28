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

//! `io.questdb.std.Rnd`, the generator that every random function of an
//! execution draws from: xorshift128+, and the draws the functions make of
//! it, bit for bit.

use crate::kernel::expr::ops::kernels::splat;
use crate::kernel::expr::ops::vmath;

/// 2^-53, the distance of the values of [`Rnd::next_double`].
const DOUBLE_UNIT: f64 = 1.0 / (1u64 << 53) as f64;
/// 2^-24, the distance of the values of [`Rnd::next_float`].
const FLOAT_UNIT: f32 = 1.0 / (1u32 << 24) as f32;

/// The state of the generator, which Java holds between evaluations.
#[repr(C)]
#[derive(Copy, Clone, Debug, PartialEq, Eq)]
pub struct Rnd {
    s0: i64,
    s1: i64,
}

impl Default for Rnd {
    /// The seeds of `new Rnd()`, ints that Java sign-extends.
    fn default() -> Self {
        Self::new(0xDEAD_BEEF_u32 as i32 as i64, 0xDEE4_C0ED_u32 as i32 as i64)
    }
}

impl Rnd {
    pub fn new(s0: i64, s1: i64) -> Self {
        Self { s0, s1 }
    }

    /// The seeds that continue the sequence from here.
    pub fn seeds(self) -> [i64; 2] {
        [self.s0, self.s1]
    }
}

impl Sequence for Rnd {
    #[inline(always)]
    fn next_long(&mut self) -> i64 {
        let mut l1 = self.s0;
        let l0 = self.s1;
        self.s0 = l0;
        l1 ^= l1 << 23;
        self.s1 = l1 ^ l0 ^ (l1 >> 17) ^ (l0 >> 26);
        self.s1.wrapping_add(l0)
    }
}

/// The numbers of a generator that [`Rnd::next_long`] has made before.
pub struct Made<'a> {
    /// Each number is the sum of a word and the one after it, see [`Rnd`].
    words: &'a [i64],
}

impl<'a> Made<'a> {
    /// The numbers that follow the state in the first two of `words`: the words of the
    /// states after it stand behind them.
    #[inline(always)]
    pub fn new(words: &'a [i64]) -> Self {
        Self { words: words.get(1..).unwrap_or_default() }
    }
}

impl Sequence for Made<'_> {
    #[inline(always)]
    fn next_long(&mut self) -> i64 {
        match *self.words {
            [first, second, ..] => {
                self.words = &self.words[1..];
                first.wrapping_add(second)
            }
            _ => 0,
        }
    }
}

/// Random numbers, and the draws that the functions make of them.
pub trait Sequence {
    fn next_long(&mut self) -> i64;

    #[inline(always)]
    fn next_int(&mut self) -> i32 {
        self.next_long() as i32
    }

    #[inline(always)]
    fn next_short(&mut self) -> i16 {
        self.next_long() as i16
    }

    #[inline(always)]
    fn next_byte(&mut self) -> i8 {
        self.next_long() as i8
    }

    #[inline(always)]
    fn next_boolean(&mut self) -> bool {
        self.next_long() < 0
    }

    #[inline(always)]
    fn next_positive_int(&mut self) -> i32 {
        self.next_int().checked_abs().unwrap_or(i32::MAX)
    }

    #[inline(always)]
    fn next_positive_long(&mut self) -> i64 {
        self.next_long().checked_abs().unwrap_or(i64::MAX)
    }

    /// A letter between B and Z.
    #[inline(always)]
    fn next_char(&mut self) -> u16 {
        (self.next_positive_int() % 25) as u16 + b'B' as u16
    }

    #[inline(always)]
    fn next_double(&mut self) -> f64 {
        let high = (self.next_bits(26) as i64) << 27;
        (high + self.next_bits(27) as i64) as f64 * DOUBLE_UNIT
    }

    #[inline(always)]
    fn next_float(&mut self) -> f32 {
        self.next_bits(24) as f32 * FLOAT_UNIT
    }

    /// `Rnd.nextIntForDouble`.
    #[inline(always)]
    fn next_bits(&mut self, bits: u32) -> i32 {
        ((self.next_long() as u64 & ((1 << 48) - 1)) >> (48 - bits)) as i32
    }

    /// `Rnd.nextIntExp`: from 1 to below `bound`, the smaller the likelier. The
    /// functions are those of `StrictMath`, where Java's `Math` may compile to
    /// others a last place away.
    fn next_exponential(&mut self, bound: i32) -> i32 {
        let log = vmath::log(splat(bound as f64));
        vmath::exp(splat(self.next_double()) * log).as_array()[0] as i32
    }

    /// `Rnd.nextGeoHash`: the `bits` leading bits of a random place.
    fn next_geohash(&mut self, bits: u32) -> i64 {
        /// Spreads the low 32 bits of `value` over the even bits.
        fn spread(value: i64) -> u64 {
            let mut x = value as u64 & 0xFFFF_FFFF;
            x = (x | x << 16) & 0x0000_FFFF_0000_FFFF;
            x = (x | x << 8) & 0x00FF_00FF_00FF_00FF;
            x = (x | x << 4) & 0x0F0F_0F0F_0F0F_0F0F;
            x = (x | x << 2) & 0x3333_3333_3333_3333;
            (x | x << 1) & 0x5555_5555_5555_5555
        }
        const SCALE: f64 = (1u64 << 32) as f64;
        let latitude = self.next_double() * 180.0 - 90.0;
        let longitude = self.next_double() * 360.0 - 180.0;
        let y = ((latitude + 90.0) / 180.0 * SCALE) as i64;
        let x = ((longitude + 180.0) / 360.0 * SCALE) as i64;
        ((spread(y) | spread(x) << 1) >> (64 - bits)) as i64
    }

    /// `Rnd.nextUtf8AsciiStr` of one character: any that prints.
    #[inline(always)]
    fn next_printable(&mut self) -> u8 {
        b' ' + (self.next_positive_int() % 95) as u8
    }

    /// One character of `Rnd.nextUtf8Str` into `out`, and its length.
    fn next_utf8(&mut self, out: &mut [u8; 4]) -> usize {
        let len = (self.next_positive_int() % 5).max(1) as usize;
        if len == 1 {
            out[0] = self.next_printable();
            return 1;
        }
        // the bits a leading byte clears, and those it sets
        let (wipe, set) = match len {
            2 => (0xE0, 0xC0),
            3 => (0xF0, 0xE0),
            _ => (0xF8, 0xF0),
        };
        loop {
            out[0] = self.next_utf8_byte(wipe, set);
            for byte in &mut out[1..len] {
                *byte = self.next_utf8_byte(0xC0, 0x80);
            }
            let is_valid = match len {
                // an overlong form of an ASCII character
                2 => out[0] & 30 != 0,
                // a surrogate, which a leading 0xED and a second byte from
                // 0xA0 on spell
                3 => !(out[0] == 0xED && out[1] >= 0xA0),
                _ => {
                    let bits = |byte: u8, mask: u8| (byte & mask) as u32;
                    let code = bits(out[0], 7) << 18
                        | bits(out[1], 63) << 12
                        | bits(out[2], 63) << 6
                        | bits(out[3], 63);
                    (0x1_0000..0x11_0000).contains(&code)
                }
            };
            if is_valid {
                return len;
            }
        }
    }

    #[inline(always)]
    fn next_utf8_byte(&mut self, wipe: u8, set: u8) -> u8 {
        loop {
            let byte = self.next_int() as u8 & !wipe;
            if byte != 0 {
                return byte | set;
            }
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use std::array::from_fn;

    /// Draws of `new Rnd(42, -7)` in Java.
    #[test]
    fn draws_match_java() {
        fn draws<T, const N: usize>(draw: impl Fn(&mut Rnd) -> T) -> [T; N] {
            let mut rnd = Rnd::new(42, -7);
            from_fn(|_| draw(&mut rnd))
        }
        assert_eq!(
            draws(Rnd::next_int),
            [
                352324261,
                729808795,
                738022581,
                -10683495,
                -361079644,
                -1453928450
            ]
        );
        assert_eq!(
            draws(Rnd::next_short),
            [2725, -101, 21685, -1127, 23716, -12290]
        );
        assert_eq!(draws(Rnd::next_byte), [-91, -101, -75, -103, -92, -2]);
        assert_eq!(
            draws(Rnd::next_boolean).map(|value| value as u8),
            [0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 1]
        );
        assert_eq!(
            draws(Rnd::next_positive_int),
            [352324261, 729808795, 738022581, 10683495, 361079644, 1453928450]
        );
        assert_eq!(
            draws(Rnd::next_positive_long),
            [
                352324261,
                729808795,
                2955487993484469,
                3448068454022041,
                916236422241444,
                3571113528840190
            ]
        );
        let text: String = draws::<_, 12>(Rnd::next_char)
            .iter()
            .map(|&unit| unit as u8 as char)
            .collect();
        assert_eq!(text, "MVHVUBQTJJEM");
        assert_eq!(
            draws(Rnd::next_double).map(f64::to_bits),
            [
                0x3eb500000ad80000,
                0x3fe0000579fffffa,
                0x3fd053fa9afe8a94,
                0x3fd95033496b583c
            ]
        );
        assert_eq!(
            draws(Rnd::next_float).map(f32::to_bits),
            [0x35a80000, 0x362c0000, 0x3f00002b, 0x3e7ffffc]
        );
        assert_eq!(
            draws(|rnd| rnd.next_geohash(17)),
            [65536, 28742, 124073, 70240, 114597, 78798]
        );
        assert_eq!(&draws::<_, 12>(Rnd::next_printable), b"IpgpB C_}d#S");
        assert_eq!(
            Rnd::default().next_long(),
            4689592037643856,
            "the seeds of new Rnd()"
        );
    }

    #[test]
    fn characters_match_java() {
        let mut rnd = Rnd::new(42, -7);
        let mut text = vec![];
        for _ in 0..12 {
            let mut character = [0; 4];
            let len = rnd.next_utf8(&mut character);
            text.extend_from_slice(&character[..len]);
        }
        let expected = [
            0x70, 0x70, 0xf1, 0xb7, 0x83, 0x81, 0xe4, 0x99, 0xb2, 0xf3, 0xb3, 0xb3, 0x98, 0x38,
            0xc2, 0xaa, 0xf1, 0x8d, 0x83, 0xa0, 0xca, 0xa4, 0xf3, 0x89, 0xad, 0x97, 0xf3, 0x8e,
            0x9d, 0x9a, 0xe3, 0xac, 0x8b,
        ];
        assert_eq!(text, expected);
        assert_eq!(rnd.next_long(), 8742156639314581405);
    }
}
