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

//! The bitmap index of a partition, which lists the rows of each symbol.
//!
//! A list is a chain of blocks of rows, from the oldest row on. The files are mapped, and a
//! writer may add rows to them at any time: an [`Entry`] tells whether it is half written, and
//! the blocks of a newer version may lie behind what is mapped here.

use crate::kernel::error::{KernelError, KernelResult};
use crate::kernel::prefetch::prefetch_read;
use std::slice;
use std::sync::atomic::{fence, AtomicU64, Ordering};

/// The files of an index, as Java maps them.
#[derive(Copy, Clone, Debug, Default, PartialEq, Eq)]
#[repr(C)]
pub struct BitmapIndex {
    /// The address of the [`Entry`] of each key: NULL, and behind it the symbols.
    pub entries: u64,
    pub key_count: u64,
    /// The address of the blocks: rows, and the places of the blocks before and behind.
    pub blocks: u64,
    pub blocks_size: u64,
    /// The rows of a block, a power of two, less one.
    pub block_mask: u64,
    /// The first rows of the partition, which are NULL and which the index does not have.
    pub column_top: u64,
}

/// Where the rows of a key are. A writer changes the count first and `count_check` last.
#[repr(C)]
struct Entry {
    count: AtomicU64,
    first_block: AtomicU64,
    last_block: AtomicU64,
    count_check: AtomicU64,
}

/// The way a read goes through the rows of a list.
#[derive(Copy, Clone, Debug, PartialEq, Eq)]
pub enum Direction {
    OldestFirst,
    NewestFirst,
}

/// The rows of a key that a read has not come to: the number of those in the block at the
/// place `block` and in all behind it, in the direction of the read.
#[derive(Copy, Clone, Debug, Default, PartialEq, Eq)]
pub struct List {
    pub count: u64,
    pub block: u64,
}

impl BitmapIndex {
    /// Validates descriptor alignment, nullability, size bounds, and block mask before unsafe dereference.
    pub fn validate(&self) -> KernelResult<()> {
        if self.key_count > 0 && self.entries == 0 {
            return Err(KernelError::invalid("a symbol map without index entries"));
        }
        if self.entries != 0 && !(self.entries as usize).is_multiple_of(align_of::<Entry>()) {
            return Err(KernelError::invalid("unaligned bitmap index entries"));
        }
        if self
            .key_count
            .checked_mul(size_of::<Entry>() as u64)
            .is_none_or(|bytes| bytes > isize::MAX as u64)
        {
            return Err(KernelError::invalid("bitmap index key count overflows"));
        }
        if self.blocks_size > 0 && self.blocks == 0 {
            return Err(KernelError::invalid("a symbol map without index blocks"));
        }
        if self.blocks != 0 && !(self.blocks as usize).is_multiple_of(align_of::<AtomicU64>()) {
            return Err(KernelError::invalid("unaligned bitmap index blocks"));
        }
        if self.blocks_size > isize::MAX as u64 {
            return Err(KernelError::invalid("bitmap index blocks size overflows"));
        }
        let block_words = self
            .block_mask
            .checked_add(3)
            .and_then(|w| w.checked_mul(size_of::<u64>() as u64));
        if self.block_mask > u32::MAX as u64
            || block_words.is_none()
            || !(self.block_mask + 1).is_power_of_two()
        {
            return Err(KernelError::invalid(
                "a symbol map with an invalid block mask",
            ));
        }
        Ok(())
    }

    /// The rows of a key, or `None` while a writer changes them.
    ///
    /// # Safety
    /// The index describes mapped files: `key_count` entries, and `blocks_size` bytes of
    /// blocks, whose rows a writer only adds to.
    #[inline(always)]
    pub unsafe fn list(&self, key: i32, direction: Direction) -> Option<List> {
        if key as u64 >= self.key_count {
            return Some(List::default());
        }
        // SAFETY: the entries are mapped, and are read in no other way.
        let entry = unsafe { &*(self.entries as *const Entry).add(key as usize) };
        let count = entry.count.load(Ordering::Acquire);
        if entry.count_check.load(Ordering::Acquire) != count {
            return None;
        }
        let first = entry.first_block.load(Ordering::Relaxed);
        let last = entry.last_block.load(Ordering::Relaxed);
        fence(Ordering::Acquire);
        if entry.count.load(Ordering::Relaxed) != count {
            return None;
        }
        Some(match direction {
            Direction::OldestFirst => List { count, block: first },
            Direction::NewestFirst if count == 0 || self.is_mapped(last) => {
                List { count, block: last }
            }
            // SAFETY: forwarded to the caller.
            Direction::NewestFirst => unsafe { self.mapped_list(count, first) },
        })
    }

    /// The rows of a key from the oldest on, for a read that needs none but those from before Java
    /// mapped the files. A writer changes neither these nor the start of a list that has some, so
    /// the read waits for no writer; behind them it may meet any row.
    ///
    /// # Safety
    /// As for [`Self::list`].
    #[inline(always)]
    pub unsafe fn oldest(&self, key: i32) -> List {
        if key as u64 >= self.key_count {
            return List::default();
        }
        // SAFETY: as in `list`.
        let entry = unsafe { &*(self.entries as *const Entry).add(key as usize) };
        // `count_check` is written last after `first_block` and its rows; acquire synchronizes
        // with the writer's release store so `first_block` is initialized whenever `count > 0`.
        let count = entry.count_check.load(Ordering::Acquire);
        let block = if count > 0 {
            entry.first_block.load(Ordering::Relaxed)
        } else {
            0
        };
        List { count, block }
    }

    /// Loads `oldest` lists for a batch of keys using relaxed `count_check` loads followed by a
    /// single acquire fence before reading `first_block`, avoiding one serializing load-acquire
    /// barrier per key when probing many keys in parallel.
    ///
    /// # Safety
    /// As for [`Self::list`], and `out.len() == keys.len()`.
    #[inline(always)]
    pub unsafe fn oldest_batch(&self, keys: &[i32], out: &mut [List]) {
        debug_assert_eq!(keys.len(), out.len());
        let entries = self.entries as *const Entry;
        let key_count = self.key_count;
        for (&key, dst) in keys.iter().zip(out.iter_mut()) {
            let count = if (key as u64) < key_count {
                // SAFETY: `key < key_count` and entries are mapped.
                unsafe {
                    (*entries.add(key as usize))
                        .count_check
                        .load(Ordering::Relaxed)
                }
            } else {
                0
            };
            dst.count = count;
        }
        // Synchronizes with the writer's release store to `entry.count_check` (written last after
        // `first_block` and its rows), ensuring both `first_block` and the rows in that block are
        // visible after this fence.
        fence(Ordering::Acquire);
        for (&key, dst) in keys.iter().zip(out.iter_mut()) {
            dst.block = if dst.count > 0 {
                // SAFETY: `dst.count > 0` implies `key < key_count`.
                unsafe {
                    (*entries.add(key as usize))
                        .first_block
                        .load(Ordering::Relaxed)
                }
            } else {
                0
            };
        }
    }

    /// The part of a list that is mapped, whose first block is at `block`.
    #[cold]
    unsafe fn mapped_list(&self, count: u64, mut block: u64) -> List {
        let mut mapped = List::default();
        while mapped.count < count && self.is_mapped(block) {
            let rows = (count - mapped.count).min(self.block_mask + 1);
            mapped = List { count: mapped.count + rows, block };
            // SAFETY: the block is mapped, and the place of the one behind is its last word.
            block = unsafe { self.word(block, self.block_mask + 2) };
        }
        mapped
    }

    /// The rows that a list has in its block, from the oldest on, or `None` at its end.
    ///
    /// Returns `&[AtomicU64]` so reads from concurrently-appended mmap blocks never form a plain
    /// `&[u64]` slice over memory a writer may touch.
    ///
    /// # Safety
    /// As for [`Self::list`], which gave the list for this direction.
    #[inline(always)]
    pub unsafe fn rows<'a>(&self, list: &List, direction: Direction) -> Option<&'a [AtomicU64]> {
        if list.count == 0 || !self.is_mapped(list.block) {
            return None;
        }
        // SAFETY: the block is mapped, 8-byte aligned, and read via relaxed atomic loads.
        Some(unsafe {
            slice::from_raw_parts(
                self.address(list.block, 0) as *const AtomicU64,
                self.count_of(list, direction),
            )
        })
    }

    /// Moves a list to its next block.
    ///
    /// # Safety
    /// As for [`Self::rows`], which has rows.
    #[inline(always)]
    pub unsafe fn advance(&self, list: &mut List, direction: Direction) {
        list.count -= self.count_of(list, direction) as u64;
        if list.count > 0 {
            let link = match direction {
                Direction::OldestFirst => self.block_mask + 2,
                Direction::NewestFirst => self.block_mask + 1,
            };
            // SAFETY: the places of its neighbours lie behind the rows of a block.
            list.block = unsafe { self.word(list.block, link) };
        }
    }

    #[inline(always)]
    fn count_of(&self, list: &List, direction: Direction) -> usize {
        match direction {
            Direction::OldestFirst => list.count.min(self.block_mask + 1) as usize,
            // only the newest block may have room left
            Direction::NewestFirst => (list.count.wrapping_sub(1) & self.block_mask) as usize + 1,
        }
    }

    #[inline(always)]
    fn is_mapped(&self, block: u64) -> bool {
        let Some(size) = self
            .block_mask
            .checked_add(3)
            .and_then(|words| words.checked_mul(size_of::<u64>() as u64))
        else {
            return false;
        };
        block.is_multiple_of(align_of::<AtomicU64>() as u64)
            && self.blocks_size >= size
            && block <= self.blocks_size - size
    }

    /// Has the caches get what tells where the rows of `key` are.
    #[inline(always)]
    pub fn prefetch_entry(&self, key: i32) {
        prefetch_read((self.entries as *const Entry).wrapping_add(key as usize));
    }

    /// Has the caches get the first rows that a read of a list looks at.
    #[inline(always)]
    pub fn prefetch(&self, list: &List, direction: Direction) {
        let first = match direction {
            Direction::OldestFirst => 0,
            Direction::NewestFirst => list.count.wrapping_sub(1) & self.block_mask,
        };
        prefetch_read(self.address(list.block, first));
    }

    /// The address of a word of a block.
    #[inline(always)]
    fn address(&self, block: u64, word: u64) -> *const u64 {
        self.blocks.wrapping_add(block).wrapping_add(8 * word) as *const u64
    }

    /// # Safety
    /// The block is mapped and has the word.
    #[inline(always)]
    unsafe fn word(&self, block: u64, word: u64) -> u64 {
        // SAFETY: forwarded to the caller; atomic relaxed load avoids data-race UB on mmap links.
        unsafe { (*(self.address(block, word) as *const AtomicU64)).load(Ordering::Relaxed) }
    }
}

#[cfg(test)]
pub mod files {
    use super::BitmapIndex;
    use rand::rngs::StdRng;
    use rand::seq::SliceRandom;

    /// The files of a bitmap index with blocks of `block` rows.
    pub struct Files {
        pub entries: Vec<[u64; 4]>,
        pub blocks: Vec<u64>,
        block: usize,
    }

    impl Files {
        /// `lists` has the rows of each key.
        pub fn new(lists: &[Vec<u64>], block: usize, rng: &mut StdRng) -> Self {
            let mut files = Self {
                entries: vec![[0; 4]; lists.len()],
                blocks: vec![],
                block,
            };
            // the blocks of a key lie between those of others
            let mut pieces: Vec<(usize, &[u64])> = (0..)
                .zip(lists)
                .flat_map(|(key, rows)| rows.chunks(block).map(move |rows| (key, rows)))
                .collect();
            let mut order: Vec<_> = pieces.iter().map(|&(key, _)| key).collect();
            order.shuffle(rng);
            for key in order {
                let at = pieces.iter().position(|piece| piece.0 == key).unwrap();
                let (_, rows) = pieces.remove(at);
                let place = 8 * files.blocks.len() as u64;
                files.blocks.extend(rows);
                files.blocks.extend(vec![u64::MAX; block - rows.len()]);
                let [count, first, last, check] = &mut files.entries[key];
                files.blocks.extend([*last, 0]);
                if *count == 0 {
                    *first = place;
                } else {
                    files.blocks[*last as usize / 8 + block + 1] = place;
                }
                *count += rows.len() as u64;
                (*last, *check) = (place, *count);
            }
            files
        }

        pub fn index(&self, column_top: u64) -> BitmapIndex {
            BitmapIndex {
                entries: self.entries.as_ptr() as u64,
                key_count: self.entries.len() as u64,
                blocks: self.blocks.as_ptr() as u64,
                blocks_size: 8 * self.blocks.len() as u64,
                block_mask: self.block as u64 - 1,
                column_top,
            }
        }
    }
}

#[cfg(test)]
mod tests {
    use super::files::Files;
    use super::*;
    use rand::rngs::StdRng;
    use rand::SeedableRng;

    /// A half-initialized entry (`count = 1`, `first_block = 0`, `count_check = 0`) written while
    /// a concurrent writer has not yet published `first_block` and `count_check` must be treated
    /// as empty by both `oldest` and `oldest_batch`.
    #[test]
    fn oldest_and_oldest_batch_ignore_half_initialized_entry() {
        let mut rng = StdRng::seed_from_u64(1);
        let mut files = Files::new(&[vec![100, 200], vec![]], 4, &mut rng);
        // Simulate concurrent writer that incremented `count` first before `first_block` & `count_check`.
        files.entries[1] = [1, 0, 0, 0];
        let index = files.index(0);
        // SAFETY: `files` stays alive through the test.
        unsafe {
            let key0 = index.oldest(0);
            assert_eq!(key0.count, 2);
            let key1 = index.oldest(1);
            assert_eq!(key1, List { count: 0, block: 0 });
            let mut batch = [List { count: 99, block: 99 }; 3];
            index.oldest_batch(&[0, 1, 99], &mut batch);
            assert_eq!(batch[0], key0);
            assert_eq!(batch[1], List { count: 0, block: 0 });
            assert_eq!(batch[2], List { count: 0, block: 0 });
        }
        // Once the writer publishes `first_block` and `count_check` last, both readers observe it.
        let valid_block = files.entries[0][1];
        files.entries[1] = [1, valid_block, valid_block, 1];
        let index = files.index(0);
        // SAFETY: `files` stays alive through the test.
        unsafe {
            assert_eq!(index.oldest(1), List { count: 1, block: valid_block });
            let mut batch = [List::default(); 2];
            index.oldest_batch(&[0, 1], &mut batch);
            assert_eq!(batch[1], List { count: 1, block: valid_block });
        }
    }

    /// `is_mapped` must not overflow when `block_mask` is near `u64::MAX`.
    #[test]
    fn is_mapped_handles_extreme_block_mask_without_overflow() {
        for mask in [u64::MAX, u64::MAX - 1, u64::MAX - 2, u64::MAX / 8] {
            let index = BitmapIndex {
                entries: 0,
                key_count: 0,
                blocks: 0,
                blocks_size: u64::MAX,
                block_mask: mask,
                column_top: 0,
            };
            assert!(!index.is_mapped(0), "mask={mask:#x}");
        }
    }

    /// `is_mapped` and `rows` must reject any block offset not aligned to `align_of::<AtomicU64>()`.
    #[test]
    fn is_mapped_and_rows_reject_unaligned_block_offset() {
        let mut rng = StdRng::seed_from_u64(7);
        let files = Files::new(&[vec![10, 20, 30], vec![40, 50]], 4, &mut rng);
        let index = files.index(0);
        assert!(index.is_mapped(0));
        // SAFETY: `files` stays alive through the test.
        unsafe {
            assert!(index
                .rows(&List { count: 3, block: 0 }, Direction::OldestFirst)
                .is_some());
            for unaligned in [1u64, 2, 3, 4, 5, 6, 7, 12] {
                assert!(!index.is_mapped(unaligned), "offset={unaligned}");
                assert!(
                    index
                        .rows(&List { count: 1, block: unaligned }, Direction::OldestFirst)
                        .is_none(),
                    "offset={unaligned}"
                );
            }
        }
    }
}
