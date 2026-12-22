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

//! The texts a pattern matches, as Java's matcher sees them: sequences of
//! UTF-16 units.

use std::simd::prelude::*;

/// The units that [`Text::block`] reads.
pub const BLOCK: usize = 8;

/// A text.
pub trait Text: Copy {
    /// The number of its units.
    fn len(&self) -> usize;

    /// The unit `at`, which the text has.
    fn unit(&self, at: usize) -> u32;

    /// `Character.codePointAt`: the character that starts at `at`, which the
    /// text has, and its number of units.
    fn code_at(&self, at: usize) -> (u32, usize);

    /// `Character.codePointBefore`: the character that ends at `at`, which is
    /// not 0, and its number of units.
    fn code_before(&self, at: usize) -> (u32, usize);

    /// The units from `at` on, or `None` when the text has fewer.
    fn block(&self, at: usize) -> Option<Simd<u16, BLOCK>>;
}

/// A STRING.
#[derive(Copy, Clone)]
pub struct Units<'a>(pub &'a [[u8; 2]]);

#[inline(always)]
fn is_high(unit: u32) -> bool {
    unit & 0xFC00 == 0xD800
}

#[inline(always)]
fn is_low(unit: u32) -> bool {
    unit & 0xFC00 == 0xDC00
}

#[inline(always)]
fn pair(high: u32, low: u32) -> u32 {
    0x1_0000 + ((high & 0x3FF) << 10) + (low & 0x3FF)
}

impl Text for Units<'_> {
    #[inline(always)]
    fn len(&self) -> usize {
        self.0.len()
    }

    #[inline(always)]
    fn unit(&self, at: usize) -> u32 {
        u16::from_le_bytes(self.0[at]) as u32
    }

    #[inline(always)]
    fn code_at(&self, at: usize) -> (u32, usize) {
        let unit = self.unit(at);
        if is_high(unit) && at + 1 < self.len() {
            let low = self.unit(at + 1);
            if is_low(low) {
                return (pair(unit, low), 2);
            }
        }
        (unit, 1)
    }

    #[inline(always)]
    fn code_before(&self, at: usize) -> (u32, usize) {
        let unit = self.unit(at - 1);
        if is_low(unit) && at > 1 {
            let high = self.unit(at - 2);
            if is_high(high) {
                return (pair(high, unit), 2);
            }
        }
        (unit, 1)
    }

    #[inline(always)]
    fn block(&self, at: usize) -> Option<Simd<u16, BLOCK>> {
        let units = self.0.get(at..at + BLOCK)?.as_flattened();
        Some(Simd::<u16, BLOCK>::from_le_bytes(Simd::from_slice(units)))
    }
}

/// An ASCII text, or a VARCHAR whose bytes Java reads as units:
/// `AsciiCharSequence`, which extends the sign of a byte.
#[derive(Copy, Clone)]
pub struct Bytes<'a>(pub &'a [u8]);

/// The unit as which [`Bytes`] reads `byte`.
#[inline(always)]
pub fn unit_of(byte: u8) -> u32 {
    byte as i8 as u16 as u32
}

impl Text for Bytes<'_> {
    #[inline(always)]
    fn len(&self) -> usize {
        self.0.len()
    }

    #[inline(always)]
    fn unit(&self, at: usize) -> u32 {
        unit_of(self.0[at])
    }

    #[inline(always)]
    fn code_at(&self, at: usize) -> (u32, usize) {
        (self.unit(at), 1)
    }

    #[inline(always)]
    fn code_before(&self, at: usize) -> (u32, usize) {
        (self.unit(at - 1), 1)
    }

    #[inline(always)]
    fn block(&self, at: usize) -> Option<Simd<u16, BLOCK>> {
        let bytes = self.0.get(at..at + BLOCK)?;
        Some(Simd::<i8, BLOCK>::from_ne_bytes(Simd::from_slice(bytes)).cast())
    }
}
