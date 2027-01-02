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

//! The memory of the states that grow with their groups: the sets, lists and
//! texts of one aggregate in one driver.
//!
//! Small blocks come from chunks and last until the heap clears, which keeps the chunks for the
//! next states, so a join that clears it for each batch soon takes no more memory. A large block is
//! an allocation of its own, which returns to the query as soon as it is freed: the
//! block that a growing set of one group leaves behind is as large as all before it
//! together.
//!
//! A merge moves a state into another driver's group, which then points into the
//! heap of the driver it came from. That heap keeps the block until it clears, and
//! no other heap frees it: a large block names its owner in front of its bytes.

use crate::allocator::{AcVec, QdbAllocator};
use crate::kernel::agg::union::Waiting;
use crate::kernel::error::{KernelError, KernelResult};
use crate::kernel::expr::symbols::Symbols;
use crate::kernel::expr::view::View;
use crate::kernel::lists::{Excess, Renew};
use std::mem::MaybeUninit;
use std::sync::atomic::{AtomicU64, Ordering};

/// The size of the least chunk, of which all are a multiple, and of the largest. Between them
/// a chunk is a quarter of what the heap has, so no more than a fifth of a heap is spare.
const MIN_CHUNK: usize = 1 << 12;
const MAX_CHUNK: usize = 1 << 18;
/// The size from which on a block is an allocation of its own.
const LARGE: usize = 1 << 15;
/// The bytes in front of a large block: the owner and its place among the large ones.
const HEADER: usize = 16;
/// The alignment of every block.
pub const ALIGNMENT: usize = 8;

/// The largest block, which a list or set of one group may take.
pub const MAX_BLOCK: usize = 1 << 40;

static NEXT_OWNER: AtomicU64 = AtomicU64::new(1);

pub struct Heap {
    owner: u64,
    /// Hash seed for open-addressed aggregate sets allocated in this heap.
    hash_seed: u64,
    /// Monotonically incremented by [`Heap::clear`] so caches pointing into this heap detect clears.
    generation: u64,
    chunks: AcVec<AcVec<u64>>,
    /// How many chunks have blocks, the first ones. The others have none yet.
    used: u32,
    /// The next free bytes of the last chunk in use, and its end.
    from: *mut u8,
    end: *mut u8,
    large: AcVec<AcVec<MaybeUninit<u64>>>,
    /// The bytes of the large blocks and of the chunks in use.
    allocated: usize,
    /// The bytes that the texts of a `string_agg` take in all groups of the heap.
    pub text_bytes: i64,
    /// Whether `Aggregate::merge` must copy any retained data from the source state into this
    /// heap so the caller can drop the source state's heap immediately after the merge.
    pub reown_on_merge: bool,
    /// Whether the groups leave the heap one after another, so that who puts them out adds up
    /// their texts, see [`TextLimit`](crate::kernel::window::stream::limit::TextLimit): only the
    /// texts of a single group then pass a limit for those of all groups. Otherwise nobody reads
    /// a group before all are there, and those of the heap pass it together.
    pub limits_groups: bool,
    /// The heap's copies of the texts of SYMBOL values, by their keys in the dictionary.
    pub texts: AcVec<View>,
    pub dictionary: Option<Symbols>,
    /// The merges that wait for tasks. None where every merge is to do all by itself.
    pub waiting: Option<AcVec<Waiting>>,
}

// SAFETY: the pointers are to the heap's own chunks.
unsafe impl Send for Heap {}

impl Renew for Heap {
    fn renew(&mut self, excess: &mut Excess) {
        let is_freed = excess.takes(self.held());
        self.clear(!is_freed);
    }
}

impl Heap {
    pub fn new(allocator: QdbAllocator) -> Self {
        Self::with_seed(allocator, crate::kernel::hash::process_seed())
    }

    /// Creates a heap bound to an explicit per-execution hash seed so all workers and merge
    /// stages in one execution share the same open-addressed set hash function.
    pub fn with_seed(allocator: QdbAllocator, hash_seed: u64) -> Self {
        Self {
            owner: NEXT_OWNER.fetch_add(1, Ordering::Relaxed),
            hash_seed,
            generation: 0,
            chunks: AcVec::new_in(allocator.clone()),
            used: 0,
            from: std::ptr::null_mut(),
            end: std::ptr::null_mut(),
            large: AcVec::new_in(allocator.clone()),
            allocated: 0,
            text_bytes: 0,
            reown_on_merge: false,
            limits_groups: false,
            texts: AcVec::new_in(allocator),
            dictionary: None,
            waiting: None,
        }
    }

    /// Hash seed used by open-addressed aggregate sets allocated in this heap.
    #[inline(always)]
    pub fn hash_seed(&self) -> u64 {
        self.hash_seed
    }

    /// Updates the hash seed of an empty/renewed heap before starting a new execution.
    #[inline(always)]
    pub fn set_hash_seed(&mut self, seed: u64) {
        self.hash_seed = seed;
    }

    /// Lets merges that are too large for one thread wait. The caller runs the tasks of all of
    /// them before it reads a state.
    pub fn defer_large_merges(&mut self) {
        if self.waiting.is_none() {
            self.waiting = Some(AcVec::new_in(self.allocator().clone()));
        }
    }

    pub fn allocator(&self) -> &QdbAllocator {
        self.chunks.allocator()
    }

    /// Unique identifier of this heap instance.
    #[inline(always)]
    pub fn owner(&self) -> u64 {
        self.owner
    }

    /// Generation incremented on every [`Heap::clear`].
    #[inline(always)]
    pub fn generation(&self) -> u64 {
        self.generation
    }

    /// The bytes that the states since the last [`Heap::clear`] took: those of the large blocks
    /// and of the chunks with small ones.
    #[inline(always)]
    pub fn allocated(&self) -> usize {
        self.allocated
    }

    /// The bytes that the heap holds, those of the chunks that wait for blocks included.
    pub(crate) fn held(&self) -> usize {
        let spare = self.chunks.iter().skip(self.used as usize);
        self.allocated + spare.map(|chunk| chunk.capacity() * 8).sum::<usize>()
    }

    /// A block of `size` bytes, which hold anything, at a multiple of 8.
    #[inline]
    pub fn allocate(&mut self, size: usize) -> KernelResult<*mut u8> {
        if size >= LARGE {
            return self.allocate_large(size);
        }
        let size = size.next_multiple_of(ALIGNMENT);
        if (self.end as usize) - (self.from as usize) < size {
            self.add_chunk(size)?;
        }
        let block = self.from;
        self.from = self.from.wrapping_add(size);
        Ok(block)
    }

    /// Goes on with a chunk that has room for `size` bytes.
    #[cold]
    fn add_chunk(&mut self, size: usize) -> KernelResult<()> {
        let used = self.used as usize;
        let mut spare = self.chunks.iter().skip(used);
        let next = match spare.position(|chunk| chunk.capacity() * 8 >= size) {
            Some(place) => used + place,
            None => {
                let bytes = (self.allocated / 4)
                    .next_multiple_of(MIN_CHUNK)
                    .clamp(MIN_CHUNK, MAX_CHUNK)
                    .max(size);
                let chunk: AcVec<u64> =
                    AcVec::with_capacity_in(bytes / 8, self.allocator().clone())?;
                self.chunks.push(chunk)?;
                self.chunks.len() - 1
            }
        };
        // smaller ones wait for smaller blocks
        self.chunks.swap(used, next);
        let chunk = &mut self.chunks[used];
        let bytes = chunk.capacity() * 8;
        self.from = chunk.as_mut_ptr() as *mut u8;
        self.end = self.from.wrapping_add(bytes);
        self.used = self
            .used
            .checked_add(1)
            .ok_or_else(|| KernelError::invalid("heap chunk count overflow"))?;
        self.allocated += bytes;
        Ok(())
    }

    #[cold]
    fn allocate_large(&mut self, size: usize) -> KernelResult<*mut u8> {
        self.large.push(AcVec::new_in(self.allocator().clone()))?;
        let index = self.large.len() - 1;
        let block = self.grow_large(index, size);
        if block.is_err() {
            self.large.truncate(index);
        }
        block
    }

    /// Makes the large block at `index` one of `size` bytes, with the bytes it has. The
    /// allocator may move its pages instead of copying them.
    fn grow_large(&mut self, index: usize, size: usize) -> KernelResult<*mut u8> {
        if size > MAX_BLOCK {
            return Err(KernelError::invalid(format!(
                "too large allocation requested: {size}"
            )));
        }
        let block = &mut self.large[index];
        let old = block.len();
        block.reserve((HEADER + size).div_ceil(8).saturating_sub(old))?;
        // SAFETY: the words may hold anything.
        unsafe { block.set_len(block.capacity()) };
        self.allocated += (block.len() - old) * 8;
        if let [owner, place, ..] = &mut block[..] {
            owner.write(self.owner);
            place.write(index as u64);
        }
        Ok((block.as_mut_ptr() as *mut u8).wrapping_add(HEADER))
    }

    /// Returns a block that nothing points at any more.
    ///
    /// # Safety
    /// The block is of `size` bytes and came from this heap or from another one that has
    /// not cleared since.
    #[inline]
    pub unsafe fn free(&mut self, block: *mut u8, size: usize) {
        // SAFETY: forwarded to the caller.
        let Some(index) = (unsafe { self.large_of(block, size) }) else {
            return;
        };
        let last = self.large.len() - 1;
        self.large.swap(index, last);
        self.allocated -= self.large[last].len() * 8;
        self.large.truncate(last);
        if let Some([_, place, ..]) = self.large.get_mut(index).map(|moved| &mut moved[..]) {
            place.write(index as u64);
        }
    }

    /// A block of `new_size` bytes that begins with the `size` bytes of `block`, which are
    /// fewer. It takes the place of `block`, which goes back.
    ///
    /// # Safety
    /// As for [`Heap::free`].
    pub unsafe fn grow(
        &mut self,
        block: *mut u8,
        size: usize,
        new_size: usize,
    ) -> KernelResult<*mut u8> {
        debug_assert!(size <= new_size);
        // SAFETY: forwarded to the caller.
        if let Some(index) = unsafe { self.large_of(block, size) } {
            return self.grow_large(index, new_size);
        }
        let new = self.allocate(new_size)?;
        // SAFETY: both blocks have `size` bytes, and they do not overlap. The old one is
        // small, or the block of another heap, neither of which goes back.
        unsafe { std::ptr::copy_nonoverlapping(block, new, size) };
        Ok(new)
    }

    /// The place of `block` among the large ones of this heap, if it is one.
    ///
    /// # Safety
    /// As for [`Heap::free`].
    #[inline]
    unsafe fn large_of(&self, block: *mut u8, size: usize) -> Option<usize> {
        if size < LARGE {
            return None;
        }
        // SAFETY: a large block has a header, aligned to 8.
        let (owner, index) = unsafe {
            let header = block.sub(HEADER) as *const u64;
            (header.read(), header.add(1).read() as usize)
        };
        (owner == self.owner && index < self.large.len()).then_some(index)
    }

    /// Transfers ownership of all large blocks from `other` into `self` without copying their
    /// payloads, updating each block's header so subsequent `grow` and `free` calls on `self`
    /// reclaim them immediately.
    pub fn adopt_large(&mut self, other: &mut Heap) -> KernelResult<()> {
        if other.large.is_empty() {
            return Ok(());
        }
        self.large.reserve(other.large.len())?;
        let mut moved_bytes = 0usize;
        while let Some(mut block) = crate::kernel::lists::pop(&mut other.large) {
            let index = self.large.len();
            let bytes = block.len() * 8;
            if let [owner, place, ..] = &mut block[..] {
                owner.write(self.owner);
                place.write(index as u64);
            }
            self.large.push(block)?;
            moved_bytes += bytes;
        }
        self.allocated += moved_bytes;
        other.allocated = other.allocated.saturating_sub(moved_bytes);
        Ok(())
    }

    /// Transfers all in-use small chunks from `other` into `self`, dropping `other`'s unused
    /// spare chunks while preserving `self`'s active bump-allocation cursor.
    pub fn adopt_chunks(&mut self, other: &mut Heap) -> KernelResult<()> {
        let count = other.used as usize;
        if count == 0 {
            other.chunks.clear();
            other.from = std::ptr::null_mut();
            other.end = std::ptr::null_mut();
            return Ok(());
        }
        self.chunks.reserve(count)?;
        other.chunks.truncate(count);
        let mut moved_bytes = 0usize;
        while let Some(chunk) = crate::kernel::lists::pop(&mut other.chunks) {
            let bytes = chunk.capacity() * 8;
            let pushed = self.chunks.len();
            self.chunks.push(chunk)?;
            let used = self.used as usize;
            self.chunks.swap(used, pushed);
            self.used = self
                .used
                .checked_add(1)
                .ok_or_else(|| KernelError::invalid("heap chunk count overflow"))?;
            moved_bytes += bytes;
        }
        self.allocated += moved_bytes;
        other.allocated = other.allocated.saturating_sub(moved_bytes);
        other.used = 0;
        other.from = std::ptr::null_mut();
        other.end = std::ptr::null_mut();
        Ok(())
    }

    /// Drops any deferred merge structs allocated inside this heap before its backing chunks and
    /// large blocks are reused or freed.
    fn drop_waiting(&mut self) {
        if let Some(waiting) = self.waiting.take() {
            for &merge in waiting.iter() {
                // SAFETY: all parallel tasks finished (or were aborted) and this heap's chunks
                // and large blocks stay live until after this loop completes.
                unsafe { merge.drop_in_place() };
            }
        }
    }

    /// Frees every block. Keeps the chunks for the next states, unless the heap is to hold
    /// nothing.
    pub fn clear(&mut self, is_kept: bool) {
        self.drop_waiting();
        self.generation = self.generation.wrapping_add(1);
        self.text_bytes = 0;
        self.reown_on_merge = false;
        self.texts.clear();
        self.dictionary = None;
        self.large.clear();
        self.allocated = 0;
        self.used = 0;
        self.from = std::ptr::null_mut();
        self.end = std::ptr::null_mut();
        if !is_kept {
            self.large = AcVec::new_in(self.allocator().clone());
            self.chunks = AcVec::new_in(self.allocator().clone());
            self.texts = AcVec::new_in(self.allocator().clone());
        }
    }
}

impl Drop for Heap {
    fn drop(&mut self) {
        self.drop_waiting();
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::allocator::TestAllocatorState;

    #[test]
    fn blocks_do_not_overlap_and_large_ones_return() {
        let tas = TestAllocatorState::new();
        let mut heap = Heap::new(tas.allocator());
        let sizes = [
            1,
            7,
            8,
            100,
            5000,
            LARGE - 1,
            LARGE,
            3 * LARGE,
            24,
            MAX_CHUNK + 1,
        ];
        let mut blocks = Vec::new();
        for round in 0..3u8 {
            for (index, &size) in sizes.iter().enumerate() {
                let block = heap.allocate(size).unwrap();
                assert!((block as usize).is_multiple_of(8));
                let fill = round * 16 + index as u8;
                unsafe { block.write_bytes(fill, size) };
                blocks.push((block, size, fill));
            }
        }
        for &(block, size, fill) in &blocks {
            let bytes = unsafe { std::slice::from_raw_parts(block, size) };
            assert!(bytes.iter().all(|&byte| byte == fill), "block of {size}");
        }
        let before = tas.rss_mem_used();
        let (block, size, _) = blocks.remove(6);
        assert_eq!(size, LARGE);
        unsafe { heap.free(block, size) };
        assert!(tas.rss_mem_used() <= before - LARGE);
        // the last large block took the place of the freed one
        let (block, size, fill) = blocks.pop().unwrap();
        let bytes = unsafe { std::slice::from_raw_parts(block, size) };
        assert!(bytes.iter().all(|&byte| byte == fill));
        heap.clear(false);
        assert_eq!(tas.rss_mem_used(), 0);
    }

    #[test]
    fn a_heap_uses_its_chunks_again() {
        let tas = TestAllocatorState::new();
        let mut heap = Heap::new(tas.allocator());
        // 5,000 and 20,000 bytes fit few of the first chunks
        let mut sizes: Vec<usize> = (0..400).map(|at| [8, 100, 5_000, 20_000][at % 4]).collect();
        let mut taken = None;
        for round in 0..8 {
            let blocks: Vec<_> = sizes
                .iter()
                .map(|&size| (heap.allocate(size).unwrap(), size))
                .collect();
            for (at, &(block, size)) in blocks.iter().enumerate() {
                unsafe { block.write_bytes((round + at) as u8, size) };
            }
            for (at, &(block, size)) in blocks.iter().enumerate() {
                let bytes = unsafe { std::slice::from_raw_parts(block, size) };
                assert!(bytes.iter().all(|&byte| byte == (round + at) as u8));
            }
            let held = (tas.malloc_count(), heap.held());
            assert_eq!(*taken.get_or_insert(held), held, "round {round}");
            heap.clear(true);
            assert_eq!((heap.allocated(), heap.held()), (0, held.1));
            // the same blocks in another order may leave other ends of the chunks unused
            sizes.truncate(sizes.len() - 40);
            sizes.reverse();
        }
        // what waits for blocks counts among what stays for the next execution
        heap.renew(&mut Excess::new(1));
        assert_eq!((heap.held(), tas.rss_mem_used()), (0, 0));
    }

    #[test]
    fn little_of_a_heap_is_spare() {
        let tas = TestAllocatorState::new();
        let mut heap = Heap::new(tas.allocator());
        for blocks in 1..20_000 {
            heap.allocate(512).unwrap();
            let used = blocks * 512;
            assert!(heap.allocated() <= used + (used / 4 + MIN_CHUNK).min(MAX_CHUNK));
        }
        // a few chunks more than those of the largest size
        assert!(heap.chunks.len() < heap.allocated() / MAX_CHUNK + 32);
    }

    #[test]
    fn a_heap_leaves_the_blocks_of_another() {
        let tas = TestAllocatorState::new();
        let (mut a, mut b) = (Heap::new(tas.allocator()), Heap::new(tas.allocator()));
        let block = a.allocate(LARGE).unwrap();
        b.allocate(LARGE).unwrap();
        let before = tas.rss_mem_used();
        unsafe { b.free(block, LARGE) };
        assert_eq!(tas.rss_mem_used(), before);
        unsafe { a.free(block, LARGE) };
        assert!(tas.rss_mem_used() < before);
    }

    #[test]
    fn a_heap_stops_at_the_limit_of_the_query() {
        let tas = TestAllocatorState::new().with_memory_tracker();
        tas.set_tracker_limit(1 << 16);
        let mut heap = Heap::new(tas.allocator());
        assert!(heap.allocate(1 << 15).is_ok());
        let error = heap.allocate(1 << 16).unwrap_err();
        assert!(error.is_out_of_memory());
        assert!(heap.allocate(16).is_ok());
        drop(heap);
        assert_eq!(tas.tracker_used(), 0);
    }
}
