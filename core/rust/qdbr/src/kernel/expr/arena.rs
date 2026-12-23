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

//! The memory of the values a kernel computes when their size varies.
//!
//! Every vector owns an [`Arena`]. A kernel that computes a text, instead of
//! pointing into one it read, writes the text there and its
//! [`View`](crate::kernel::expr::view::View) into the vector.
//!
//! **An arena never moves or reuses what it stores until the state starts
//! its next evaluation**, which empties the arenas of all vectors at once.
//! No instruction empties an arena, not even its own when it runs again. A
//! view therefore stays valid for the whole evaluation and for the outputs it
//! leaves behind, whether its instruction has one reader or many, and whether
//! it ran once or for several selections of rows.
//!
//! An arena is a list of chunks: a value that does not fit the current chunk
//! goes to the next, so growth copies nothing. The chunks stay allocated from
//! batch to batch, so once they reached the size of a batch's texts, a batch
//! allocates nothing. They grow through the query's allocator, whose refusal
//! is an error the kernel returns.
//!
//! The arena of a VARCHAR that the program returns is memory of the output, see
//! [`crate::kernel::expr::output`]; every other one empties between two pieces of
//! a batch too, see [`crate::kernel::expr::pieces`].

use crate::allocator::{AcVec, QdbAllocator};
use crate::kernel::error::{KernelError, KernelResult};
use crate::kernel::expr::view::copy_bytes;
use std::slice;

/// The size of the first chunk.
const MIN_CHUNK: usize = 1 << 8;
/// The size up to which each chunk is half of those before together, unless the
/// arena knows how much it will hold, see [`Arena::expect`]. A longer value gets a
/// chunk of its own size.
const MAX_CHUNK: usize = 1 << 20;
/// The alignment of a chunk, and so the largest of a value.
const ALIGNMENT: usize = 8;

pub struct Arena {
    chunks: AcVec<AcVec<u64>>,
    /// The chunk that takes the next value.
    current: usize,
    /// The bytes of the current chunk that values take.
    used: usize,
    /// The bytes of the chunks before it that no value takes.
    left: usize,
    /// The bytes the values are expected to take, 0 when nothing tells.
    expected: usize,
}

impl Arena {
    /// The bytes of the chunks.
    pub fn allocated(&self) -> usize {
        self.chunks
            .iter()
            .map(|chunk| chunk.capacity() * size_of::<u64>())
            .sum()
    }

    /// The bytes the values take.
    pub fn taken(&self) -> usize {
        let before: usize = (0..self.current).map(|chunk| self.capacity(chunk)).sum();
        before - self.left + self.used
    }

    /// Tells how many bytes the values will take, so that the chunks take little
    /// more: their owner may keep them for long.
    pub fn expect(&mut self, bytes: usize) {
        self.expected = bytes;
    }

    /// Whether the value at `address` is one of the arena's. `near` is the chunk
    /// of the value before, as values are read in the order they were stored,
    /// and becomes that of this one.
    #[inline]
    pub fn holds(&self, address: u64, near: &mut usize) -> bool {
        let is_in = |chunk: usize| {
            self.chunks.get(chunk).is_some_and(|chunk| {
                address.wrapping_sub(chunk.as_ptr() as u64) < chunk.len() as u64 * 8
            })
        };
        if is_in(*near) {
            return true;
        }
        let found = (*near + 1..self.chunks.len())
            .chain(0..*near)
            .find(|&chunk| is_in(chunk));
        if let Some(chunk) = found {
            *near = chunk;
        }
        found.is_some()
    }

    pub fn new(allocator: QdbAllocator) -> Self {
        Self {
            chunks: AcVec::new_in(allocator),
            current: 0,
            used: 0,
            left: 0,
            expected: 0,
        }
    }

    /// Room for a value of at most `size` bytes, whose start is a multiple of
    /// `align`, a power of two up to 8. The bytes hold anything. The value
    /// lasts once [`Arena::commit`] keeps it.
    #[inline]
    pub fn reserve(&mut self, size: usize, align: usize) -> KernelResult<&mut [u8]> {
        debug_assert!(align.is_power_of_two() && align <= ALIGNMENT);
        let from = self.used.next_multiple_of(align);
        if from.saturating_add(size) > self.capacity(self.current) {
            self.next_chunk(size)?;
        } else {
            self.used = from;
        }
        self.bytes_mut(self.used, size)
    }

    /// Moves on to a chunk of at least `size` bytes.
    #[cold]
    fn next_chunk(&mut self, size: usize) -> KernelResult<()> {
        let next = if self.chunks.is_empty() {
            0
        } else {
            self.current + 1
        };
        let found = match (next..self.chunks.len()).find(|&chunk| self.capacity(chunk) >= size) {
            Some(chunk) => chunk,
            None => {
                self.grow(size)?;
                self.chunks.len() - 1
            }
        };
        let passed: usize = (self.current..found)
            .map(|chunk| self.capacity(chunk))
            .sum();
        self.left += passed.saturating_sub(self.used);
        self.current = found;
        self.used = 0;
        Ok(())
    }

    /// Keeps the first `size` bytes of the last [`Arena::reserve`], and
    /// returns them.
    #[inline]
    pub fn commit(&mut self, size: usize) -> KernelResult<&[u8]> {
        let from = self.used;
        let value: &[u8] = self.bytes_mut(from, size)?;
        // the borrow of the value ends here, the value does not
        let (address, size) = (value.as_ptr(), value.len());
        self.used = from + size;
        // SAFETY: the bytes are the arena's, which does not change them
        // while `self` stays borrowed.
        Ok(unsafe { slice::from_raw_parts(address, size) })
    }

    /// Stores a copy of `value` at a multiple of `align`.
    #[inline]
    pub fn store(&mut self, value: &[u8], align: usize) -> KernelResult<&[u8]> {
        copy_bytes(value, self.reserve(value.len(), align)?);
        self.commit(value.len())
    }

    /// Forgets every value and keeps the chunks: only a state that starts an
    /// evaluation calls it.
    pub fn clear(&mut self) {
        self.current = 0;
        self.used = 0;
        self.left = 0;
        self.expected = 0;
    }

    #[inline]
    fn capacity(&self, chunk: usize) -> usize {
        self.chunks.get(chunk).map_or(0, |chunk| chunk.len() * 8)
    }

    /// Appends a chunk of at least `size` bytes.
    fn grow(&mut self, size: usize) -> KernelResult<()> {
        let allocated = self.allocated();
        let more = match self.expected.saturating_sub(allocated) {
            0 if self.expected > 0 => allocated / 16,
            0 => (allocated / 2).min(MAX_CHUNK),
            rest => rest + spare(self.expected),
        };
        let words = more.max(MIN_CHUNK).max(size).div_ceil(8);
        let mut chunk = AcVec::with_capacity_in(words, self.chunks.allocator().clone())?;
        chunk.resize(words, 0)?;
        self.chunks.push(chunk)?;
        Ok(())
    }

    #[inline]
    fn bytes_mut(&mut self, from: usize, size: usize) -> KernelResult<&mut [u8]> {
        if size == 0 {
            return Ok(&mut []);
        }
        let capacity = self.capacity(self.current);
        let chunk = self
            .chunks
            .get_mut(self.current)
            .filter(|_| from.checked_add(size).is_some_and(|end| end <= capacity))
            .ok_or_else(|| {
                KernelError::invalid(format!(
                    "a value past its arena's chunk [offset={from}, size={size}, chunk={capacity}]"
                ))
            })?;
        // SAFETY: the chunk holds `capacity` initialised bytes, and
        // `from + size` is at most `capacity`.
        Ok(unsafe { slice::from_raw_parts_mut((chunk.as_mut_ptr() as *mut u8).add(from), size) })
    }
}

/// What an output that takes `size` bytes allocates past them, for the batches to
/// come, which differ little in size.
pub fn spare(size: usize) -> usize {
    size / 64
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::allocator::TestAllocatorState;
    use crate::kernel::error::KernelErrorKind;

    #[test]
    fn values_keep_their_place_while_the_arena_grows() {
        let tas = TestAllocatorState::new();
        let mut arena = Arena::new(tas.allocator());
        let mut kept: Vec<(*const u8, Vec<u8>)> = Vec::new();
        for i in 0..5_000usize {
            // sizes around the chunks, empty and longer than any chunk
            let size = match i % 50 {
                0 => 0,
                1 => MIN_CHUNK - 1,
                2 if i > 4_000 => MAX_CHUNK + 1,
                n => n,
            };
            let value = vec![(i % 251) as u8; size];
            kept.push((arena.store(&value, 1).unwrap().as_ptr(), value));
        }
        for (address, value) in kept {
            // SAFETY: the arena stored `value.len()` bytes at `address` and
            // was not cleared.
            let stored = unsafe { slice::from_raw_parts(address, value.len()) };
            assert_eq!(stored, value);
        }
    }

    #[test]
    fn an_arena_that_knows_its_size_takes_little_more() {
        let tas = TestAllocatorState::new();
        let mut arena = Arena::new(tas.allocator());
        arena.store(&[1u8; 3_000], 1).unwrap();
        arena.expect(300_000);
        for _ in 1..100 {
            arena.store(&[1u8; 3_000], 1).unwrap();
        }
        assert_eq!(arena.chunks.len(), 2);
        assert!(
            arena.allocated() < 300_000 + 300_000 / 50,
            "{}",
            arena.allocated()
        );
        // past what it expected, it grows by a little
        arena.store(&[1u8; 8_000], 1).unwrap();
        assert_eq!(arena.chunks.len(), 3);
        assert!(arena.allocated() < 330_000, "{}", arena.allocated());
    }

    #[test]
    fn a_cleared_arena_allocates_nothing_for_the_same_values() {
        let tas = TestAllocatorState::new();
        let mut arena = Arena::new(tas.allocator());
        let fill = |arena: &mut Arena| {
            for i in 0..3_000usize {
                arena.store(&vec![1u8; i % 700], 1).unwrap();
            }
        };
        fill(&mut arena);
        let allocated = (tas.malloc_count(), tas.realloc_count());
        for _ in 0..3 {
            arena.clear();
            fill(&mut arena);
        }
        assert_eq!(allocated, (tas.malloc_count(), tas.realloc_count()));
    }

    #[test]
    fn a_value_keeps_only_what_commit_keeps() {
        let tas = TestAllocatorState::new();
        let mut arena = Arena::new(tas.allocator());
        arena.reserve(100, 1).unwrap()[..3].copy_from_slice(b"abc");
        assert_eq!(arena.commit(3).unwrap(), b"abc");
        let first = arena.used;
        assert_eq!(first, 3);
        // an aligned value skips to its boundary
        let address = arena.store(&[7; 9], 8).unwrap().as_ptr() as usize;
        assert_eq!(address % 8, 0);
        assert_eq!(arena.used, 8 + 9);
        // nothing was reserved past the chunk
        assert!(arena.commit(MIN_CHUNK).is_err());
    }

    #[test]
    fn an_arena_tells_its_values_and_their_bytes() {
        let tas = TestAllocatorState::new();
        let mut arena = Arena::new(tas.allocator());
        let (mut bytes, mut near) = (0, 0);
        let mut kept = Vec::new();
        for size in [1, MIN_CHUNK, 100, 3 * MIN_CHUNK, 5, MAX_CHUNK + 8, 9] {
            kept.push(arena.store(&vec![7; size], 1).unwrap().as_ptr() as u64);
            bytes += size;
            assert_eq!(arena.taken(), bytes);
        }
        for &address in kept.iter().chain(kept.iter().rev()) {
            assert!(arena.holds(address, &mut near));
        }
        let other = [0u8; 8];
        assert!(!arena.holds(other.as_ptr() as u64, &mut near));
        assert!(!arena.holds(0, &mut near));
        arena.clear();
        assert_eq!(arena.taken(), 0);
        assert!(!Arena::new(tas.allocator()).holds(kept[0], &mut 0));
    }

    #[test]
    fn a_refused_chunk_is_an_out_of_memory_error() {
        let tas = TestAllocatorState::new().with_memory_tracker();
        let mut arena = Arena::new(tas.allocator());
        arena.store(b"small", 1).unwrap();
        tas.set_tracker_limit(tas.tracker_used() + MIN_CHUNK);
        let error = arena.reserve(MAX_CHUNK, 1).unwrap_err();
        assert!(matches!(error.kind(), KernelErrorKind::OutOfMemory(_)));
        // the arena still takes what fits
        assert_eq!(arena.store(b"more", 1).unwrap(), b"more");
    }
}
