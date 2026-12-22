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
use std::simd::cmp::SimdPartialEq;
use std::simd::Simd;

/// What [`Units::ascii`] reads a unit outside of ASCII as.
pub const NOT_ASCII: u8 = 0xFF;

/// An encoding whose texts a kernel writes.
pub trait Units: Encoding {
    /// The unit of a character of ASCII.
    fn of_ascii(byte: u8) -> Self::Unit;

    /// The character of ASCII a unit is, or a byte above 0x7F.
    fn ascii(unit: Self::Unit) -> u8;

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
    fn ascii(unit: u8) -> u8 {
        unit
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
    fn ascii(unit: [u8; 2]) -> u8 {
        if unit[1] == 0 {
            unit[0]
        } else {
            NOT_ASCII
        }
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

/// Stores the text `write` writes into room for `room` units. `write` returns
/// the units it wrote and whether they are ASCII for certain.
#[inline(always)]
pub fn store<E: Units>(
    arena: &mut Arena,
    room: usize,
    write: impl FnOnce(&mut [E::Unit]) -> (usize, bool),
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
            for (to, &byte) in to.iter_mut().zip(&self.bytes) {
                *to = E::of_ascii(byte);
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
        store::<E>(arena, N, |to| (self.write::<E>(to), true))
    }
}
