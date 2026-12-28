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

//! The newest rows of symbols in some rows of a partition, by its bitmap index.

use crate::kernel::bitmap_index::{BitmapIndex, Direction, List};
use crate::kernel::error::{KernelError, KernelResult};
use std::ops::Range;
use std::sync::atomic::{AtomicU32, Ordering};

/// The keys that go through the loops together, so that the caches get the rows of all of
/// them at once.
const BLOCK: usize = 64;
/// What stands for a key without a row in [`IndexRead::found`].
pub(super) const NOT_FOUND: u32 = i32::MAX as u32;

/// A read of the newest rows of some keys.
pub struct IndexRead<'a> {
    pub index: BitmapIndex,
    /// The keys of the index, 0 for NULL.
    pub keys: &'a [i32],
    /// By key the number of the newest frame that has a row of it. Drivers share it.
    pub found: &'a [AtomicU32],
    /// The number of the frame, which older frames have greater ones than.
    pub frame: u32,
    /// The rows of the frame, as rows of the partition.
    pub rows: Range<u64>,
}

/// What a read did.
#[derive(Copy, Clone, Debug, Default, PartialEq, Eq)]
pub struct IndexRows {
    /// The keys that it read. It ends early where a writer is about to change a key: the
    /// caller waits, and goes on there.
    pub keys: usize,
    /// The rows that it found.
    pub rows: usize,
    /// The keys among them that no frame had a row of.
    pub new_keys: usize,
}

/// The newest row of a list among `rows`.
///
/// # Safety
/// As for [`IndexRead::run`].
#[inline(always)]
unsafe fn newest(index: &BitmapIndex, mut list: List, rows: &Range<u64>) -> Option<u64> {
    // SAFETY: forwarded to the caller, in the whole function.
    while let Some(block) = unsafe { index.rows(&list, Direction::NewestFirst) } {
        if block
            .last()
            .is_some_and(|row| row.load(Ordering::Relaxed) < rows.end)
        {
            return block
                .last()
                .map(|row| row.load(Ordering::Relaxed))
                .filter(|&row| row >= rows.start);
        }
        if block
            .first()
            .is_some_and(|row| row.load(Ordering::Relaxed) < rows.end)
        {
            let own = block.partition_point(|row| row.load(Ordering::Relaxed) < rows.end);
            let newest = block
                .get(..own)
                .and_then(|block| block.last())
                .map(|row| row.load(Ordering::Relaxed));
            return newest.filter(|&row| row >= rows.start);
        }
        unsafe { index.advance(&mut list, Direction::NewestFirst) };
    }
    None
}

/// The newest row of NULL among those of `rows` that the index does not have.
fn newest_null(index: &BitmapIndex, rows: &Range<u64>) -> Option<u64> {
    let end = rows.end.min(index.column_top);
    (end > rows.start).then(|| end - 1)
}

impl IndexRead<'_> {
    /// Writes the newest row of each key that no newer frame has a row of to `rows`, which has
    /// room for one of each key: as rows of the frame, in the order of the keys.
    ///
    /// # Safety
    /// The index describes mapped files: `key_count` entries, and `blocks_size` bytes of
    /// blocks, whose rows a writer only adds to.
    pub unsafe fn run(&self, rows: &mut [i32]) -> KernelResult<IndexRows> {
        if rows.len() < self.keys.len() {
            return Err(KernelError::invalid(format!(
                "row output shorter than keys [rows={}, keys={}]",
                rows.len(),
                self.keys.len()
            )));
        }
        if self.found.len() < self.keys.len() {
            return Err(KernelError::invalid(format!(
                "found array shorter than keys [found={}, keys={}]",
                self.found.len(),
                self.keys.len()
            )));
        }
        let mut read = IndexRows::default();
        for (keys, found) in self.keys.chunks(BLOCK).zip(self.found.chunks(BLOCK)) {
            let mut lists = [None; BLOCK];
            for ((list, &key), found) in lists.iter_mut().zip(keys).zip(found) {
                if found.load(Ordering::Relaxed) < self.frame {
                    continue;
                }
                // SAFETY: forwarded to the caller, in the whole function.
                let Some(own) = (unsafe { self.index.list(key, Direction::NewestFirst) }) else {
                    return Ok(read);
                };
                self.index.prefetch(&own, Direction::NewestFirst);
                *list = Some(own);
            }
            for ((list, &key), found) in lists.into_iter().zip(keys).zip(found) {
                let Some(list) = list else { continue };
                let mut newest = unsafe { newest(&self.index, list, &self.rows) };
                if key == 0 {
                    newest = newest.or_else(|| newest_null(&self.index, &self.rows));
                }
                if let (Some(newest), Some(row)) = (newest, rows.get_mut(read.rows)) {
                    *row = (newest - self.rows.start) as i32;
                    read.rows += 1;
                    let before = found.fetch_min(self.frame, Ordering::Relaxed);
                    read.new_keys += (before == NOT_FOUND) as usize;
                }
            }
            read.keys += keys.len();
        }
        Ok(read)
    }
}
