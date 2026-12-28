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

use crate::kernel::expr::view::prefix_of;
use crate::kernel::simd::Simd as Isa;
use std::simd::prelude::*;

/// A text.
///
/// Vectors read its units as bytes: a unit from 0x80 on as any byte from 0x80 on, and the
/// ASCII characters as they are.
pub trait Text: Copy {
    /// Whether each unit is a byte.
    const IS_BYTES: bool;

    /// The number of its units.
    fn len(&self) -> usize;

    /// The first `len` units, or all when there are fewer.
    fn first(self, len: usize) -> Self;

    /// The unit `at`, which the text has.
    fn unit(&self, at: usize) -> u32;

    /// `Character.codePointAt`: the character that starts at `at`, which the
    /// text has, and its number of units.
    fn code_at(&self, at: usize) -> (u32, usize);

    /// `Character.codePointBefore`: the character that ends at `at`, which is
    /// not 0, and its number of units.
    fn code_before(&self, at: usize) -> (u32, usize);

    /// The `N` units from `at` on.
    ///
    /// # Safety
    /// The text has as many.
    unsafe fn block<const N: usize>(&self, at: usize) -> Simd<u8, N>;

    /// The 16 units from `at` on, with zeros for those that the text lacks.
    fn padded(&self, at: usize) -> u8x16;

    /// The 64 units from `at` on, with zeros for those that the text lacks, where the tier
    /// loads them in one instruction.
    fn wide<S: Isa>(&self, simd: S, at: usize) -> Option<u8x64>;
}

/// The 16 bytes of `text` from `at` on, with zeros for those that it lacks.
#[inline(always)]
fn padded(text: &[u8], at: usize) -> u128 {
    let bytes = text.get(at..).and_then(|rest| rest.first_chunk());
    bytes.map_or_else(|| last_bytes(text, at), |bytes| u128::from_le_bytes(*bytes))
}

/// [`padded`] for the last bytes of `text`, fewer than 16. The searches call it, as they
/// need the registers that its cases take.
#[inline(never)]
fn last_bytes(text: &[u8], at: usize) -> u128 {
    let rest = text.get(at..).unwrap_or_default();
    let len = rest.len();
    if let Some(bytes) = text.last_chunk() {
        // the bytes before `at` leave in two steps, as all 16 may
        let half = 4 * (16 - len);
        return u128::from_le_bytes(*bytes) >> half >> half;
    }
    // the last bytes overlap the first, and are the same there
    if let (Some(low), Some(high)) = (rest.first_chunk(), rest.last_chunk()) {
        let (low, high) = (u64::from_le_bytes(*low), u64::from_le_bytes(*high));
        return low as u128 | (high as u128) << (8 * (len - 8));
    }
    if let (Some(low), Some(high)) = (rest.first_chunk(), rest.last_chunk()) {
        let (low, high) = (u32::from_le_bytes(*low), u32::from_le_bytes(*high));
        return (low as u64 | (high as u64) << (8 * (len - 4))) as u128;
    }
    prefix_of(rest) as u128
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

/// A byte for each unit, see [`Text`].
#[inline(always)]
fn narrow<const N: usize>(units: Simd<u16, N>) -> Simd<u8, N> {
    units.simd_min(Simd::splat(0xFF)).cast()
}

impl Text for Units<'_> {
    const IS_BYTES: bool = false;

    #[inline(always)]
    fn len(&self) -> usize {
        self.0.len()
    }

    #[inline(always)]
    fn first(self, len: usize) -> Self {
        Self(self.0.get(..len).unwrap_or(self.0))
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
    unsafe fn block<const N: usize>(&self, at: usize) -> Simd<u8, N> {
        debug_assert!(at + N <= self.len());
        // SAFETY: the caller vouches for the units, which are in little-endian order, as the
        // kernels support no other.
        let units = unsafe { self.0.as_ptr().add(at).cast::<[u16; N]>().read_unaligned() };
        narrow(Simd::from_array(units))
    }

    #[inline(always)]
    fn padded(&self, at: usize) -> u8x16 {
        let bytes = self.0.as_flattened();
        let half = |at: usize| {
            narrow(u16x8::from_ne_bytes(
                padded(bytes, at * 2).to_le_bytes().into(),
            ))
        };
        let halves = [half(at), half(at + 8)].map(|half| u64::from_le_bytes(half.to_array()));
        u8x16::from_ne_bytes(u64x2::from_array(halves).to_ne_bytes())
    }

    #[inline(always)]
    fn wide<S: Isa>(&self, _: S, _: usize) -> Option<u8x64> {
        None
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
    const IS_BYTES: bool = true;

    #[inline(always)]
    fn len(&self) -> usize {
        self.0.len()
    }

    #[inline(always)]
    fn first(self, len: usize) -> Self {
        Self(self.0.get(..len).unwrap_or(self.0))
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
    unsafe fn block<const N: usize>(&self, at: usize) -> Simd<u8, N> {
        debug_assert!(at + N <= self.len());
        // SAFETY: the caller vouches for the bytes.
        Simd::from_array(unsafe { *self.0.as_ptr().add(at).cast::<[u8; N]>() })
    }

    #[inline(always)]
    fn padded(&self, at: usize) -> u8x16 {
        padded(self.0, at).to_le_bytes().into()
    }

    #[inline(always)]
    fn wide<S: Isa>(&self, simd: S, at: usize) -> Option<u8x64> {
        if !S::HAS_WIDE_BYTES {
            return None;
        }
        let rest = self.0.get(at..)?;
        // SAFETY: the bytes are those of the text.
        Some(unsafe { simd.first_bytes(rest.as_ptr(), rest.len().min(64)) })
    }
}
