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

//! The lists of rows that vector stages write.
//!
//! A stage tests [`WORD`] rows at once, whose bits a word holds: a filter costs a bit
//! operation per row, and a word without a row costs one test. [`RowList`] turns the words
//! into the numbers of the rows. Every list of the kernels comes from it.

use super::Simd;
use crate::allocator::AcVec;
use crate::kernel::error::KernelResult;
use std::marker::PhantomData;

/// The rows whose bits a word holds.
pub const WORD: usize = u64::BITS as usize;

/// One row in so many makes a list dense. From there on a word without rows is rare
/// enough to write it as any other: the processor guesses wrong which of them have rows,
/// and that takes longer.
const DENSE: usize = 128;

/// A list of rows in the memory of another.
pub struct RowList<'a> {
    /// The place of the next row.
    next: *mut u32,
    /// The rows that fit behind `next`.
    room: usize,
    count: usize,
    /// The number of the row 0 of [`RowList::put`].
    base: u32,
    memory: PhantomData<&'a mut [u32]>,
}

impl<'a> RowList<'a> {
    /// A list that overwrites `rows`, from the first one on.
    pub fn new(rows: &'a mut [u32]) -> Self {
        Self::from_row(0, rows)
    }

    /// As [`RowList::new`], for a [`RowList::put`] whose rows count from the number `base`.
    pub fn from_row(base: u32, rows: &'a mut [u32]) -> Self {
        Self {
            next: rows.as_mut_ptr(),
            room: rows.len(),
            count: 0,
            base,
            memory: PhantomData,
        }
    }

    /// A list behind the rows of `rows`, with room for `most` of them, which
    /// [`RowList::count`] counts and `rows` does not.
    pub fn behind(rows: &'a mut AcVec<u32>, most: usize) -> KernelResult<Self> {
        // the last rows take the way of the others
        rows.reserve(most + WORD)?;
        let len = rows.len();
        Ok(Self {
            // SAFETY: the rows end within the capacity.
            next: unsafe { rows.as_mut_ptr().add(len) },
            room: rows.capacity() - len,
            count: 0,
            base: 0,
            memory: PhantomData,
        })
    }

    /// The number of rows in the list.
    pub fn count(&self) -> usize {
        self.count
    }

    /// Appends the rows from `first` on whose bits are set in `rows`, as far as the list has
    /// room.
    #[inline(always)]
    pub fn put<S: Simd>(&mut self, simd: S, rows: u64, first: usize) {
        if (rows == 0) & (self.count * DENSE <= first) {
            return;
        }
        let first = self.base.wrapping_add(first as u32);
        // `Simd::REGISTER_BYTES` is the total vector register file size: Scalar/SSE2 = 256,
        // NEON/AVX2 = 512, AVX-512 = 32 * 64 = 2048. Non-AVX-512 tiers lack native `vpcompressd`,
        // so a very sparse word (<= 4 bits) is faster with `tzcnt`/`blsr` than 8x table lookup + shuffle.
        const AVX512_REGISTER_BYTES: usize = 32 * 64;
        if S::REGISTER_BYTES < AVX512_REGISTER_BYTES && rows.count_ones() <= 4 {
            let mut bits = rows;
            let mut written = 0usize;
            let limit = self.room;
            while bits != 0 && written < limit {
                let bit = bits.trailing_zeros();
                // SAFETY: `written < limit == self.room`.
                unsafe { *self.next.add(written) = first.wrapping_add(bit) };
                written += 1;
                bits &= bits - 1;
            }
            self.advance(written);
            return;
        }
        if self.room >= WORD {
            // SAFETY: the list has room for a whole word.
            let count = unsafe { simd.write_rows(rows, first, self.next) };
            self.advance(count);
        } else {
            let mut buffer = [0; WORD];
            // SAFETY: as above.
            let count = unsafe { simd.write_rows(rows, first, buffer.as_mut_ptr()) };
            self.put_last(&buffer, count);
        }
    }

    /// Appends those of `rows`, no more than [`WORD`], whose bits are set in `kept`, as far as
    /// the list has room.
    #[inline(always)]
    pub fn put_kept<S: Simd>(&mut self, simd: S, kept: u64, rows: &[u32]) {
        let rows = rows.get(..WORD).unwrap_or(rows);
        let kept = kept & first_rows(rows.len());
        if kept == 0 {
            return;
        }
        const AVX512_REGISTER_BYTES: usize = 32 * 64;
        if S::REGISTER_BYTES < AVX512_REGISTER_BYTES && kept.count_ones() <= 4 {
            let mut bits = kept;
            let mut written = 0usize;
            let limit = self.room;
            while bits != 0 && written < limit {
                let bit = bits.trailing_zeros() as usize;
                // SAFETY: `kept` is masked to `rows.len()`, so `bit < rows.len()`, and
                // `written < limit == self.room`.
                unsafe { *self.next.add(written) = *rows.get_unchecked(bit) };
                written += 1;
                bits &= bits - 1;
            }
            self.advance(written);
            return;
        }
        if self.room >= WORD {
            // SAFETY: `self.next` has room for a whole word.
            let count = unsafe { write_kept_blocks(simd, kept, rows, self.next) };
            self.advance(count);
        } else {
            let mut buffer = [0; WORD];
            // SAFETY: `buffer` has room for a whole word.
            let count = unsafe { write_kept_blocks(simd, kept, rows, buffer.as_mut_ptr()) };
            self.put_last(&buffer, count);
        }
    }

    #[inline(always)]
    fn advance(&mut self, count: usize) {
        // SAFETY: the list has room for the rows, which the caller wrote.
        self.next = unsafe { self.next.add(count) };
        self.room -= count;
        self.count += count;
    }

    /// Appends the first `count` rows of `buffer` where less than a word fits.
    #[inline(always)]
    fn put_last(&mut self, buffer: &[u32; WORD], count: usize) {
        let count = count.min(self.room);
        // SAFETY: the list has room for the rows, no more than the buffer holds.
        unsafe { self.next.copy_from_nonoverlapping(buffer.as_ptr(), count) };
        self.advance(count);
    }
}

/// Writes the elements of `rows` whose bits are set in `kept` into `to` in 8-element SIMD blocks.
///
/// # Safety
/// `to` must have room for at least [`WORD`] `u32` elements.
#[inline(always)]
unsafe fn write_kept_blocks<S: Simd>(simd: S, kept: u64, rows: &[u32], to: *mut u32) -> usize {
    let mut count = 0;
    let (blocks, last) = rows.as_chunks::<8>();
    for (at, block) in blocks.iter().enumerate() {
        // SAFETY: `to` has room for a whole word, of which each block takes 8 at most.
        count += unsafe { simd.write_kept(block, (kept >> (8 * at)) as u8, to.add(count)) };
    }
    if !last.is_empty() {
        let mut block = [0; 8];
        block[..last.len()].copy_from_slice(last);
        let kept = (kept >> (8 * blocks.len())) as u8;
        // SAFETY: as above.
        count += unsafe { simd.write_kept(&block, kept, to.add(count)) };
    }
    count
}

/// The bits of the first `count` rows of a word.
#[inline(always)]
pub fn first_rows(count: usize) -> u64 {
    if count < WORD {
        (1 << count) - 1
    } else {
        u64::MAX
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::kernel::simd::{dispatch, Isa, SimdTask, Tier};

    #[test]
    fn row_list_sparse_and_zero_kept_match_oracle() {
        let masks: [u64; 10] = [
            0,
            1,
            1 << 63,
            (1 << 2) | (1 << 17),
            (1 << 0) | (1 << 19) | (1 << 41),
            (1 << 5) | (1 << 13) | (1 << 37) | (1 << 62),
            (1 << 1) | (1 << 2) | (1 << 3) | (1 << 4) | (1 << 5),
            0x0F0F_0F0F_0F0F_0F0F,
            0xAAAA_AAAA_AAAA_AAAA,
            u64::MAX,
        ];
        struct Run<'a> {
            mask: u64,
            base: usize,
            rows: &'a [u32],
            out_put: &'a mut [u32],
            out_kept: &'a mut [u32],
        }
        impl SimdTask for Run<'_> {
            type Output = (usize, usize);
            fn run<S: Simd>(self, simd: S) -> (usize, usize) {
                let mut l1 = RowList::new(self.out_put);
                l1.put(simd, self.mask, self.base);
                let mut l2 = RowList::new(self.out_kept);
                l2.put_kept(simd, self.mask, self.rows);
                (l1.count(), l2.count())
            }
        }
        let rows: Vec<u32> = (0..64).map(|i| 1000 + i * 3).collect();
        for tier in Isa::ALL.iter().filter_map(|&isa| Tier::new(isa).ok()) {
            for &mask in &masks {
                for room in [0usize, 1, 2, 4, 7, 63, 64, 80] {
                    let mut out_put = vec![u32::MAX; room];
                    let mut out_kept = vec![u32::MAX; room];
                    let (n1, n2) = dispatch(
                        tier,
                        Run {
                            mask,
                            base: 128,
                            rows: &rows,
                            out_put: &mut out_put,
                            out_kept: &mut out_kept,
                        },
                    );
                    let expected_put: Vec<u32> = (0..64)
                        .filter(|&b| (mask >> b) & 1 != 0)
                        .map(|b| 128 + b as u32)
                        .take(room)
                        .collect();
                    let expected_kept: Vec<u32> = (0..64)
                        .filter(|&b| (mask >> b) & 1 != 0)
                        .map(|b| rows[b])
                        .take(room)
                        .collect();
                    assert_eq!(
                        &out_put[..n1],
                        expected_put.as_slice(),
                        "put mask={mask:#x} room={room}"
                    );
                    assert_eq!(
                        &out_kept[..n2],
                        expected_kept.as_slice(),
                        "kept mask={mask:#x} room={room}"
                    );
                }
            }
        }
    }
}
