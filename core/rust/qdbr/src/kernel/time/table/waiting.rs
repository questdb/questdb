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

//! The left rows of a batch that wait for the last right row of their key, by key.

use crate::allocator::{AcVec, QdbAllocator};
use crate::kernel::error::KernelResult;
use crate::kernel::lists::{renew_all, Excess, Renew};
use crate::kernel::time::at_places;
use std::mem;
use std::simd::cmp::SimdPartialEq;
use std::simd::{u32x8, Simd};

/// The key of no waiting row, and the end of the rows of a key.
const NONE: u32 = u32::MAX;
/// A key whose rows are about to wait.
const ANNOUNCED: u32 = u32::MAX - 1;

pub struct Waiting {
    /// The row of each key that came last, or [`ANNOUNCED`], or [`NONE`].
    heads: AcVec<u32>,
    /// The row of the same key that came before each row.
    before: AcVec<u32>,
    /// The keys that have a head, so many of the list, which has room for one more than the
    /// batch has rows.
    keys: AcVec<u32>,
    key_count: usize,
}

impl Renew for Waiting {
    fn renew(&mut self, excess: &mut Excess) {
        let Self { heads, before, keys, key_count } = self;
        *key_count = 0;
        renew_all(&mut [heads, before, keys], excess);
    }
}

impl Waiting {
    pub fn new(allocator: &QdbAllocator) -> Self {
        Self {
            heads: AcVec::new_in(allocator.clone()),
            before: AcVec::new_in(allocator.clone()),
            keys: AcVec::new_in(allocator.clone()),
            key_count: 0,
        }
    }

    /// Prepares for `rows` rows of a batch, with the numbers from 0 on. No row waits.
    pub fn begin(&mut self, rows: usize) -> KernelResult<()> {
        for &key in &self.keys[..self.key_count] {
            self.heads[key as usize] = NONE;
        }
        self.key_count = 0;
        self.keys.resize(rows + 1, 0)?;
        Ok(self.before.resize(rows, NONE)?)
    }

    /// Makes room for `keys` keys.
    pub fn grow(&mut self, keys: usize) -> KernelResult<()> {
        if self.heads.len() < keys {
            self.heads.resize(keys, NONE)?;
        }
        Ok(())
    }

    /// The keys of which a row waits, or is about to, a bit for each. Also takes the number of
    /// no key.
    #[inline(always)]
    pub fn have(&self, keys: u32x8) -> u64 {
        let (heads, is_key) = at_places(&self.heads, keys);
        (heads.simd_ne(Simd::splat(NONE)) & is_key).to_bitmask()
    }

    /// Tells that a row of the key is about to wait. It is the key of a row of the batch.
    #[inline(always)]
    pub fn announce(&mut self, key: u32) {
        let head = &mut self.heads[key as usize];
        self.keys[self.key_count] = key;
        self.key_count += (*head == NONE) as usize;
        *head = (*head).min(ANNOUNCED);
    }

    /// Lets rows wait, the last one first, given their keys and the number of the first one. Their
    /// times are not after those of the rows that wait.
    #[inline(always)]
    pub fn push(&mut self, keys: &[u32], first: usize) {
        let Self { heads, before, keys: listed, key_count } = self;
        let before = &mut before[first..first + keys.len()];
        for (at, (&key, before)) in keys.iter().zip(before).enumerate().rev() {
            let head = &mut heads[key as usize];
            listed[*key_count] = key;
            *key_count += (*head == NONE) as usize;
            *before = mem::replace(head, (first + at) as u32);
        }
    }

    /// Ends the wait of the rows of a key, and returns the one that came last.
    #[inline(always)]
    pub fn take(&mut self, key: u32) -> Option<u32> {
        let head = self
            .heads
            .get_mut(key as usize)
            .filter(|head| **head < ANNOUNCED)?;
        // the key keeps its place in `keys` until `settle`
        Some(mem::replace(head, ANNOUNCED))
    }

    /// The row of the same key that came before `row`.
    #[inline(always)]
    pub fn before(&self, row: u32) -> Option<u32> {
        Some(self.before[row as usize]).filter(|&row| row < ANNOUNCED)
    }

    /// Ends the wait of each key for which `is_done` holds, which gets the key and its row
    /// that came last. No row is about to wait any more. Returns the lowest row that waits, or
    /// `None` when none does.
    #[inline(always)]
    pub fn settle(&mut self, mut is_done: impl FnMut(&Self, u32, u32) -> bool) -> Option<u32> {
        let (mut left, mut lowest) = (0, NONE);
        for at in 0..self.key_count {
            let key = self.keys[at];
            let head = self.heads[key as usize];
            if head == ANNOUNCED || is_done(self, key, head) {
                self.heads[key as usize] = NONE;
            } else {
                self.keys[left] = key;
                left += 1;
                lowest = lowest.min(head);
            }
        }
        self.key_count = left;
        (left > 0).then_some(lowest)
    }
}
