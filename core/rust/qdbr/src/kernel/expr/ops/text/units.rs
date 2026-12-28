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

//! The units of the two encodings, for kernels that write a text or read one
//! character by character: a character of ASCII is one unit of either.

use crate::kernel::error::KernelResult;
use crate::kernel::expr::arena::Arena;
use crate::kernel::expr::view::{copy_bytes, map_units, Encoding, Utf16, Utf8, View};
use std::mem::size_of;
use std::simd::cmp::{SimdOrd, SimdPartialEq};
use std::simd::num::SimdUint;
use std::simd::{Simd, ToBytes};

/// What [`Units::ascii`] reads a unit outside of ASCII as.
pub const NOT_ASCII: u8 = 0xFF;

/// An encoding whose texts a kernel writes.
pub trait Units: Encoding {
    /// The unit of a character of ASCII.
    fn of_ascii(byte: u8) -> Self::Unit;

    /// The units of eight characters of ASCII, as a vector: the compiler makes
    /// none of a loop over [`Self::of_ascii`].
    fn of_ascii_8(bytes: [u8; 8]) -> [Self::Unit; 8];

    /// The character of ASCII a unit is, or a byte above 0x7F.
    fn ascii(unit: Self::Unit) -> u8;

    /// [`Self::ascii`] of each unit, as a vector.
    fn ascii_each<const N: usize>(units: &[Self::Unit; N]) -> [u8; N];

    /// The units `bytes`, a whole number of them, holds.
    fn of_bytes(bytes: &[u8]) -> &[Self::Unit];

    fn of_bytes_mut(bytes: &mut [u8]) -> &mut [Self::Unit];

    /// The bytes of `units`, to write them.
    fn bytes_mut(units: &mut [Self::Unit]) -> &mut [u8];

    /// The units that equal `unit`, a bit for each.
    fn equal_bits<const N: usize>(units: &[Self::Unit; N], unit: Self::Unit) -> u64;
}

impl Units for Utf8 {
    #[inline(always)]
    fn of_ascii(byte: u8) -> u8 {
        byte
    }

    #[inline(always)]
    fn of_ascii_8(bytes: [u8; 8]) -> [u8; 8] {
        bytes
    }

    #[inline(always)]
    fn ascii(unit: u8) -> u8 {
        unit
    }

    #[inline(always)]
    fn ascii_each<const N: usize>(units: &[u8; N]) -> [u8; N] {
        *units
    }

    #[inline(always)]
    fn of_bytes(bytes: &[u8]) -> &[u8] {
        bytes
    }

    #[inline(always)]
    fn of_bytes_mut(bytes: &mut [u8]) -> &mut [u8] {
        bytes
    }

    #[inline(always)]
    fn bytes_mut(units: &mut [u8]) -> &mut [u8] {
        units
    }

    #[inline(always)]
    fn equal_bits<const N: usize>(units: &[u8; N], unit: u8) -> u64 {
        Simd::from_array(*units)
            .simd_eq(Simd::splat(unit))
            .to_bitmask()
    }
}

impl Units for Utf16 {
    #[inline(always)]
    fn of_ascii(byte: u8) -> [u8; 2] {
        [byte, 0]
    }

    #[inline(always)]
    fn of_ascii_8(bytes: [u8; 8]) -> [[u8; 2]; 8] {
        let units: Simd<u16, 8> = Simd::from_array(bytes).cast();
        units.to_array().map(u16::to_le_bytes)
    }

    #[inline(always)]
    fn ascii(unit: [u8; 2]) -> u8 {
        if unit[1] == 0 {
            unit[0]
        } else {
            NOT_ASCII
        }
    }

    #[inline(always)]
    fn ascii_each<const N: usize>(units: &[[u8; 2]; N]) -> [u8; N] {
        Simd::from_array(units.map(u16::from_le_bytes))
            .simd_min(Simd::splat(NOT_ASCII as u16))
            .cast()
            .to_array()
    }

    #[inline(always)]
    fn of_bytes(bytes: &[u8]) -> &[[u8; 2]] {
        bytes.as_chunks().0
    }

    #[inline(always)]
    fn of_bytes_mut(bytes: &mut [u8]) -> &mut [[u8; 2]] {
        bytes.as_chunks_mut().0
    }

    #[inline(always)]
    fn bytes_mut(units: &mut [[u8; 2]]) -> &mut [u8] {
        units.as_flattened_mut()
    }

    #[inline(always)]
    fn equal_bits<const N: usize>(units: &[[u8; 2]; N], unit: [u8; 2]) -> u64 {
        Simd::from_array(units.map(u16::from_le_bytes))
            .simd_eq(Simd::splat(u16::from_le_bytes(unit)))
            .to_bitmask()
    }
}

/// [`Units::ascii`] of the first eight units, the first in the lowest byte, and
/// 0 past the end of the text.
#[inline(always)]
pub fn first_eight<E: Units>(units: &[E::Unit]) -> u64 {
    let len = units.len();
    if let Some(units) = units.first_chunk::<8>() {
        return u64::from_le_bytes(E::ascii_each(units));
    }
    if let (Some(first), Some(last)) = (units.first_chunk::<4>(), units.last_chunk::<4>()) {
        // they overlap where they hold the same units
        let [first, last] = [first, last].map(|units| u32::from_le_bytes(E::ascii_each(units)));
        return first as u64 | (last as u64) << (8 * (len - 4));
    }
    let &[first, .., last] = units else {
        return units.first().map_or(0, |&unit| E::ascii(unit) as u64);
    };
    let unit = |unit: E::Unit, at: usize| (E::ascii(unit) as u64) << (8 * at);
    unit(first, 0) | unit(units[len / 2], len / 2) | unit(last, len - 1)
}

/// [`first_eight`] of the first sixteen units, in two words.
#[inline(always)]
pub fn first_sixteen<E: Units>(units: &[E::Unit]) -> [u64; 2] {
    let word = |units| u64::from_le_bytes(E::ascii_each(units));
    let units = units.get(..16).unwrap_or(units);
    match (units.first_chunk::<8>(), units.last_chunk::<8>()) {
        // they overlap where they hold the same units
        (Some(first), Some(last)) => {
            let twice = 8 * (16 - units.len()) as u32;
            [word(first), word(last).unbounded_shr(twice)]
        }
        _ => [first_eight::<E>(units), 0],
    }
}

/// Writes [`Units::ascii`] of each unit of `from` into `to`, which is as long.
#[inline(always)]
pub fn copy_ascii<E: Units>(from: &[E::Unit], to: &mut [u8]) {
    if size_of::<E::Unit>() == 1 {
        // a loop would compile to a call of `memcpy`
        copy_bytes(E::bytes(from), to);
    } else {
        map_units(from, to, E::ascii);
    }
}

/// The units of the longest text that a [`Short`] holds.
pub const SHORT: usize = 16;

/// The characters of a text of up to 16 of them, all of ASCII, and zeros after its
/// end. Most texts are that short, and one vector then changes and stores them
/// without a loop over their length.
#[derive(Copy, Clone)]
pub struct Short {
    text: Simd<u8, SHORT>,
    len: usize,
}

impl Short {
    /// The text `units`, which is ASCII when `is_ascii` and may be otherwise.
    #[inline(always)]
    pub fn of<E: Units>(units: &[E::Unit], is_ascii: bool) -> Option<Self> {
        if units.len() > SHORT {
            return None;
        }
        let words = first_sixteen::<E>(units);
        const HIGH_BITS: u64 = u64::from_ne_bytes([0x80; 8]);
        if !is_ascii && (words[0] | words[1]) & HIGH_BITS != 0 {
            return None;
        }
        let text = Simd::<u64, 2>::from_array(words).to_le_bytes();
        Some(Self { text, len: units.len() })
    }

    /// The text of what `f` makes of its characters: a zero of a zero.
    #[inline(always)]
    pub fn map(self, f: impl Fn(Simd<u8, SHORT>) -> Simd<u8, SHORT>) -> Self {
        Self { text: f(self.text), ..self }
    }

    /// Writes the text to the start of `to`, and zeros after it, up to [`SHORT`]
    /// units.
    #[inline(always)]
    pub fn write<E: Units>(self, to: &mut [E::Unit]) {
        let halves = to.as_chunks_mut::<8>().0;
        for (half, text) in halves.iter_mut().zip(self.text.as_array().as_chunks().0) {
            *half = E::of_ascii_8(*text);
        }
    }

    /// Stores the text. The bytes after it, zeros, are room for the next value.
    #[inline(always)]
    pub fn store<E: Units>(self, arena: &mut Arena) -> KernelResult<View> {
        let size = size_of::<E::Unit>();
        let room = arena.reserve(SHORT * size, 1)?;
        self.write::<E>(E::of_bytes_mut(room));
        let prefix = room
            .first_chunk()
            .map_or(0, |bytes| u32::from_le_bytes(*bytes));
        let address = arena.commit(self.len * size)?.as_ptr() as u64;
        Ok(View::from_parts(self.len, true, prefix, address))
    }
}

/// Stores the characters of `text`, which are ASCII.
#[inline(always)]
pub fn store_ascii<E: Units>(text: &[u8], arena: &mut Arena) -> KernelResult<View> {
    store::<E>(
        arena,
        text.len(),
        #[inline(always)]
        |to| {
            if size_of::<E::Unit>() == 1 {
                copy_bytes(text, E::bytes_mut(to));
            } else {
                map_units(text, to, E::of_ascii);
            }
            (text.len(), true)
        },
    )
}

/// Stores the text `write` writes into room for `room` units. `write` returns
/// the units it wrote and whether they are ASCII for certain.
#[inline(always)]
pub fn store<E: Units>(
    arena: &mut Arena,
    room: usize,
    mut write: impl FnMut(&mut [E::Unit]) -> (usize, bool),
) -> KernelResult<View> {
    let size = size_of::<E::Unit>();
    let (len, is_ascii) = write(E::of_bytes_mut(arena.reserve(room * size, 1)?));
    View::text::<E>(E::of_bytes(arena.commit(len * size)?), is_ascii)
}

/// Copies `from` into `to`, which is as long.
#[inline(always)]
pub fn copy_units<E: Units>(from: &[E::Unit], to: &mut [E::Unit]) {
    copy_bytes(E::bytes(from), E::bytes_mut(to));
}

/// A text of ASCII of up to `N` characters on the stack: a number.
#[derive(Copy, Clone)]
pub struct Ascii<const N: usize> {
    pub bytes: [u8; N],
    pub len: usize,
}

impl<const N: usize> Ascii<N> {
    pub const EMPTY: Self = Self { bytes: [b'0'; N], len: 0 };

    /// The first `N` characters of `text`.
    #[inline(always)]
    pub fn of(text: &[u8]) -> Self {
        let mut out = Self::EMPTY;
        for (to, &byte) in out.bytes.iter_mut().zip(text) {
            *to = byte;
        }
        out.len = text.len().min(N);
        out
    }

    #[inline(always)]
    pub fn as_bytes(&self) -> &[u8] {
        self.bytes.get(..self.len).unwrap_or(&self.bytes)
    }

    /// Writes the text to the start of `to`, which may hold anything in the
    /// `N` units from there on, when it has as many.
    #[inline(always)]
    pub fn write<E: Units>(&self, to: &mut [E::Unit]) -> usize {
        if let Some(to) = to.first_chunk_mut::<N>() {
            // a copy of a constant length takes no loop and no call
            const { assert!(N.is_multiple_of(8)) };
            let (from, to) = (self.bytes.as_chunks().0, to.as_chunks_mut().0);
            for (to, &from) in to.iter_mut().zip(from) {
                *to = E::of_ascii_8(from);
            }
            return self.len;
        }
        let bytes = self.as_bytes();
        if let Some(to) = to.get_mut(..bytes.len()) {
            map_units(bytes, to, E::of_ascii);
        }
        bytes.len()
    }

    #[inline(always)]
    pub fn store<E: Units>(&self, arena: &mut Arena) -> KernelResult<View> {
        store::<E>(
            arena,
            N,
            #[inline(always)]
            |to| (self.write::<E>(to), true),
        )
    }
}
