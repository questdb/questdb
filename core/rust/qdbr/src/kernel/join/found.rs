/*+*****************************************************************************
 *     ___                  _   ____  ____
 *    / _ \ _   _  ___  ___| |_|  _ \| __ )
 *   | | | | | | |/ _ \/ __| __| | | |  _ \
 *   | |_| | |_| |  __/\__ \ |_| |_| | |_) |
 *    \__\_\__,_|\___||___/\__|____/|____/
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

//! What a search does with what it finds.
//!
//! A search tells its [`Found`] the result for each row, in their order. It takes the type of
//! the target as a parameter, so what a join needs of a row is written once, in the loop that
//! found it, and nothing else is. It takes the target itself and returns it, so that the loop
//! keeps its addresses and its length in registers.

use crate::kernel::simd::{first_rows, Simd};
use std::hint::select_unpredictable;

/// The target of a search, which has room for a number of rows.
pub trait Found {
    /// Whether [`Ordered`](super::places::Ordered) searches may pack exact per-key row counts
    /// (`1..=65_535`) into the upper 16 bits of returned build head addresses.
    const PACKS_COUNT: bool = false;

    fn room(&self) -> usize;

    /// Takes the result for the row `at`: the first row of its key when `is_found`, else an
    /// address that means nothing.
    ///
    /// # Safety
    /// `at` is below the room, and there is no other call for it.
    unsafe fn put(&mut self, at: u32, row: u64, is_found: bool);

    /// Takes a bitmask of hits for `len` (`<= 64`) consecutive rows starting at `first` against a
    /// [`KeySet`](super::places::KeySet), where every matching row has placeholder address `1`.
    ///
    /// # Safety
    /// `first as usize + len` does not exceed the available room, and `mask` has no bits set at
    /// or above `len`.
    #[inline(always)]
    unsafe fn put_set_mask<S: Simd>(&mut self, _simd: S, first: u32, len: usize, mask: u64) {
        for i in 0..len {
            // SAFETY: forwarded to the caller.
            unsafe { self.put(first + i as u32, 1, (mask >> i) & 1 != 0) };
        }
    }

    /// The number of rows it took so far, when it takes those with a key alone: a search then
    /// leaves the others out.
    #[inline(always)]
    fn taken(&self) -> Option<usize> {
        None
    }
}

/// The first row of each key, or 0 without one.
pub struct Firsts<'a>(pub &'a mut [u64]);

impl Found for Firsts<'_> {
    fn room(&self) -> usize {
        self.0.len()
    }

    #[inline(always)]
    unsafe fn put(&mut self, at: u32, row: u64, is_found: bool) {
        // SAFETY: forwarded to the caller.
        let first = unsafe { self.0.get_unchecked_mut(at as usize) };
        *first = select_unpredictable(is_found, row, 0);
    }
}

/// The rows with a key, each with the first row of it. One that `KEEPS` the others has them
/// too, with the row `other`. With `PACKS_COUNT` enabled, [`Ordered`](super::places::Ordered)
/// indices pack exact per-key row counts into the upper 16 bits of build head addresses.
pub struct Matches<'a, const KEEPS: bool, const PACKS_COUNT: bool = false> {
    pub probe: &'a mut [u32],
    pub build: &'a mut [u64],
    pub len: usize,
    pub other: u64,
}

impl<const KEEPS: bool, const PACKS_COUNT: bool> Found for Matches<'_, KEEPS, PACKS_COUNT> {
    const PACKS_COUNT: bool = PACKS_COUNT;

    fn room(&self) -> usize {
        self.probe.len().min(self.build.len()) - self.len
    }

    #[inline(always)]
    unsafe fn put(&mut self, at: u32, row: u64, is_found: bool) {
        // SAFETY: no row takes more than one place (caller).
        unsafe {
            *self.probe.get_unchecked_mut(self.len) = at;
            let build = self.build.get_unchecked_mut(self.len);
            *build = if KEEPS {
                select_unpredictable(is_found, row, self.other)
            } else {
                row
            };
        }
        self.len += (KEEPS | is_found) as usize;
    }

    #[inline(always)]
    fn taken(&self) -> Option<usize> {
        (!KEEPS).then_some(self.len)
    }
}

/// The rows of which `HAS_KEY` tells whether the table has their key.
pub struct Kept<'a, const HAS_KEY: bool> {
    pub rows: &'a mut [u32],
    pub len: usize,
}

impl<const HAS_KEY: bool> Found for Kept<'_, HAS_KEY> {
    fn room(&self) -> usize {
        self.rows.len() - self.len
    }

    #[inline(always)]
    unsafe fn put(&mut self, at: u32, _row: u64, is_found: bool) {
        // SAFETY: no row takes more than one place (caller).
        unsafe { *self.rows.get_unchecked_mut(self.len) = at };
        self.len += (is_found == HAS_KEY) as usize;
    }

    #[inline(always)]
    unsafe fn put_set_mask<S: Simd>(&mut self, simd: S, first: u32, len: usize, mask: u64) {
        let bits = if HAS_KEY {
            mask
        } else {
            !mask & first_rows(len)
        };
        if self.rows.len() - self.len >= 64 {
            // SAFETY: `self.rows` has at least 64 writable slots from `self.len` on.
            self.len +=
                unsafe { simd.write_rows(bits, first, self.rows.as_mut_ptr().add(self.len)) };
        } else {
            let mut rem = bits;
            while rem != 0 {
                let bit = rem.trailing_zeros();
                rem &= rem - 1;
                // SAFETY: `bits` has at most `len` set bits and `self.len` stays within `self.rows`.
                unsafe { *self.rows.get_unchecked_mut(self.len) = first + bit };
                self.len += 1;
            }
        }
    }

    #[inline(always)]
    fn taken(&self) -> Option<usize> {
        HAS_KEY.then_some(self.len)
    }
}

/// How many rows have a key.
#[derive(Default)]
pub struct Count(pub usize);

impl Found for Count {
    fn room(&self) -> usize {
        usize::MAX
    }

    #[inline(always)]
    unsafe fn put(&mut self, _at: u32, _row: u64, is_found: bool) {
        self.0 += is_found as usize;
    }

    #[inline(always)]
    unsafe fn put_set_mask<S: Simd>(&mut self, _simd: S, _first: u32, _len: usize, mask: u64) {
        self.0 += mask.count_ones() as usize;
    }

    #[inline(always)]
    fn taken(&self) -> Option<usize> {
        Some(self.0)
    }
}
