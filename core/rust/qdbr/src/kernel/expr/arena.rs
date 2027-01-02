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
//! A kernel that computes a text, instead of pointing into one it read, writes the text
//! to an [`Arena`] and its [`View`](crate::kernel::expr::view::View) into the vector.
//! All instructions of a state share one, but for those whose texts go to a VARCHAR that
//! the program returns, which write to that of the output, and those whose texts hold for
//! an execution, see [`Texts`] and [`crate::kernel::expr::output`].
//!
//! **An arena never moves or reuses what it stores until the state starts
//! its next evaluation.** A view therefore stays valid for the whole evaluation and for
//! the outputs it leaves behind, whether its instruction has one reader or many, and
//! whether it ran once or for several selections of rows.
//!
//! An arena is a list of chunks: a value that does not fit the current chunk
//! goes to the next, so growth copies nothing. The chunks stay allocated from
//! batch to batch, so once they reached the size of a batch's texts, a batch
//! allocates nothing. They grow through the query's allocator, whose refusal
//! is an error the kernel returns.
//!
//! The arena that instructions share empties between two pieces of a batch too, see
//! [`crate::kernel::expr::pieces`].

use crate::allocator::{AcVec, QdbAllocator};
use crate::kernel::error::{KernelError, KernelResult};
use crate::kernel::expr::view::{copy_bytes, COPIED_INLINE};
use crate::kernel::lists::{Excess, Renew};
use std::slice;

/// The size of the first chunk.
const MIN_CHUNK: usize = 1 << 8;
/// The size up to which each chunk is half of those before together, unless the
/// arena knows how much it will hold, see [`Arena::expect`]. A longer value gets a
/// chunk of its own size.
const MAX_CHUNK: usize = 1 << 20;
/// The alignment of a chunk, and so the largest of a value.
const ALIGNMENT: usize = 8;

/// A saved position of an [`Arena`], for rewinding uncommitted pieces without freeing chunks.
#[derive(Copy, Clone, Default, PartialEq, Eq)]
pub struct ArenaMark {
    current: usize,
    used: usize,
    left: usize,
}

pub struct Arena {
    chunks: AcVec<AcVec<u64>>,
    /// The chunk that takes the next value.
    current: usize,
    /// The addresses where the next value goes and where the current chunk ends, multiples of
    /// [`ALIGNMENT`] without a chunk.
    top: usize,
    end: usize,
    /// The bytes of the chunks before the current one that no value takes.
    left: usize,
    /// The bytes the values are expected to take, 0 when nothing tells.
    expected: usize,
    /// The most bytes of a chunk that no value asked for, see [`Arena::limit_chunks`].
    ahead: usize,
}

impl Renew for Arena {
    fn renew(&mut self, excess: &mut Excess) {
        if excess.takes(self.allocated()) {
            self.chunks = AcVec::new_in(self.chunks.allocator().clone());
        }
        self.clear();
        self.ahead = MAX_CHUNK;
    }
}

impl Arena {
    /// The bytes of the chunks.
    pub fn allocated(&self) -> usize {
        self.chunks
            .iter()
            .map(|chunk| chunk.capacity() * size_of::<u64>())
            .sum()
    }

    /// The bytes the values take. Must not be called after [`Arena::free`].
    pub fn taken(&self) -> usize {
        debug_assert!(
            self.chunks.iter().all(|chunk| !chunk.is_empty()),
            "Arena::taken() must not be called after Arena::free()"
        );
        let before: usize = (0..self.current).map(|chunk| self.capacity(chunk)).sum();
        before.saturating_sub(self.left) + self.used()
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
        // no chunk after the current one has a value
        let found = (0..=self.current).find(|&chunk| is_in(chunk));
        if let Some(chunk) = found {
            *near = chunk;
        }
        found.is_some()
    }

    pub fn new(allocator: QdbAllocator) -> Self {
        Self {
            chunks: AcVec::new_in(allocator),
            current: 0,
            top: ALIGNMENT,
            end: ALIGNMENT,
            left: 0,
            expected: 0,
            ahead: MAX_CHUNK,
        }
    }

    /// Has the chunks take at most `bytes` bytes ahead of the values, for a query that has
    /// little memory: what one arena leaves unused, no other can use.
    pub fn limit_chunks(&mut self, bytes: usize) {
        self.ahead = bytes.clamp(MIN_CHUNK, MAX_CHUNK);
    }

    /// Whether `[address, address + len)` lies entirely within a live chunk owned by this arena.
    #[inline]
    pub fn owns(&self, address: u64, len: usize) -> bool {
        if len == 0 {
            return false;
        }
        let Some(end_addr) = address.checked_add(len as u64) else {
            return false;
        };
        for chunk in self.chunks.iter() {
            if !chunk.is_empty() {
                let start = chunk.as_ptr() as u64;
                let end = start + (chunk.len() * size_of::<u64>()) as u64;
                if address >= start && end_addr <= end {
                    return true;
                }
            }
        }
        false
    }

    /// The non-empty chunks by their `[start, end)` address ranges, each with its number for
    /// [`Arena::free`].
    pub fn chunks(&self) -> KernelResult<AcVec<(u64, u64, usize)>> {
        let mut chunks =
            AcVec::with_capacity_in(self.chunks.len(), self.chunks.allocator().clone())?;
        for (index, chunk) in self.chunks.iter().enumerate() {
            if !chunk.is_empty() {
                let start = chunk.as_ptr() as u64;
                let end = start + (chunk.len() * size_of::<u64>()) as u64;
                chunks.push((start, end, index))?;
            }
        }
        chunks.sort_unstable();
        Ok(chunks)
    }

    /// Ensures the chunk list can take at least `spare` more chunks without allocating.
    pub fn ensure_chunk_spare(&mut self, spare: usize) -> KernelResult<()> {
        if self.chunks.capacity() - self.chunks.len() < spare {
            self.chunks.reserve(spare)?;
        }
        Ok(())
    }

    /// Moves every remaining non-empty chunk from `other` into `self` without allocating, keeping
    /// all live values in `other` valid after a partial compaction failure. Caller must have
    /// ensured enough spare capacity in `self.chunks` via [`Arena::ensure_chunk_spare`].
    pub fn absorb_remaining(&mut self, other: &mut Arena) {
        let mut moved_any = false;
        for chunk in other.chunks.iter_mut() {
            if !chunk.is_empty() {
                if !moved_any && !self.chunks.is_empty() {
                    self.left += self.end - self.top;
                    for idx in (self.current + 1)..self.chunks.len() {
                        self.left += self.capacity(idx);
                    }
                }
                moved_any = true;
                let taken = std::mem::replace(chunk, AcVec::new_in(chunk.allocator().clone()));
                debug_assert!(self.chunks.len() < self.chunks.capacity());
                let _ = self.chunks.push(taken);
            }
        }
        if moved_any {
            self.enter(self.chunks.len() - 1, usize::MAX);
            other.enter(other.current, 0);
        }
    }

    /// Frees a chunk once no one reads its values. Neither new values nor [`Arena::taken`]
    /// may be used on this arena after `free`.
    pub fn free(&mut self, chunk: usize) {
        if let Some(freed) = self.chunks.get_mut(chunk) {
            *freed = AcVec::new_in(freed.allocator().clone());
            if chunk == self.current {
                self.enter(chunk, 0);
            }
        }
    }

    /// The allocated bytes of `chunk`, or 0 for an out-of-range or freed chunk.
    pub fn chunk_size(&self, chunk: usize) -> usize {
        self.capacity(chunk)
    }

    /// An empty arena with the limits of this one.
    pub fn new_like(&self) -> Self {
        Self {
            ahead: self.ahead,
            ..Self::new(self.chunks.allocator().clone())
        }
    }

    /// Room for a value of at most `size` bytes, whose start is a multiple of
    /// `align`, a power of two up to 8. The bytes hold anything. The value
    /// lasts once [`Arena::commit`] keeps it.
    #[inline]
    pub fn reserve(&mut self, size: usize, align: usize) -> KernelResult<&mut [u8]> {
        self.make_room(size, align)?;
        // SAFETY: the current chunk has the room.
        Ok(unsafe { self.room(size) })
    }

    /// Has the current chunk take a value of `size` bytes at the next multiple of `align`.
    #[inline(always)]
    fn make_room(&mut self, size: usize, align: usize) -> KernelResult<()> {
        let from = self.next_multiple(align);
        if size > self.end - from {
            return self.next_chunk(size);
        }
        self.top = from;
        Ok(())
    }

    /// The next multiple of `align` that no value has: no address behind the chunk, as its end
    /// is one.
    #[inline(always)]
    fn next_multiple(&self, align: usize) -> usize {
        debug_assert!(align.is_power_of_two() && align <= ALIGNMENT);
        (self.top + align - 1) & !(align - 1)
    }

    /// The next `size` bytes, which are initialised and which no value has.
    ///
    /// # Safety
    /// The current chunk has them.
    #[inline(always)]
    unsafe fn room(&mut self, size: usize) -> &mut [u8] {
        // SAFETY: forwarded to the caller. Without a chunk there are none, at an address that
        // is no null.
        unsafe { slice::from_raw_parts_mut(self.top as *mut u8, size) }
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
        self.left += passed.saturating_sub(self.used());
        self.enter(found, 0);
        Ok(())
    }

    /// Has the next value go to `chunk`, behind the first `used` bytes of it.
    fn enter(&mut self, chunk: usize, used: usize) {
        self.current = chunk;
        (self.top, self.end) = match self.chunks.get_mut(chunk) {
            Some(chunk) if !chunk.is_empty() => {
                let (start, size) = (chunk.as_mut_ptr() as usize, chunk.len() * 8);
                (start + used.min(size), start + size)
            }
            _ => (ALIGNMENT, ALIGNMENT),
        };
    }

    /// The bytes of the current chunk that values take.
    #[inline]
    fn used(&self) -> usize {
        self.capacity(self.current) - (self.end - self.top)
    }

    /// Keeps the first `size` bytes of the last [`Arena::reserve`], and
    /// returns them.
    #[inline]
    pub fn commit(&mut self, size: usize) -> KernelResult<&[u8]> {
        if size > self.end - self.top {
            return Err(self.past_chunk(size));
        }
        // SAFETY: the current chunk has the bytes.
        Ok(unsafe { self.keep(size) })
    }

    /// Stores a copy of `value` at a multiple of `align`.
    #[inline]
    pub fn store(&mut self, value: &[u8], align: usize) -> KernelResult<&[u8]> {
        match self.store_short(value, align) {
            // SAFETY: the copy, which the arena does not change while `self` stays borrowed.
            Some(address) => Ok(unsafe { slice::from_raw_parts(address, value.len()) }),
            None => self.store_long(value, align),
        }
    }

    /// Does as [`Arena::store`] and returns the address, unless `value` is longer than
    /// [`COPIED_INLINE`] or than the rest of the chunk. Most values are not, and take no call.
    #[inline(always)]
    pub fn store_short(&mut self, value: &[u8], align: usize) -> Option<*const u8> {
        let from = self.next_multiple(align);
        if value.len() > COPIED_INLINE || value.len() > self.end - from {
            return None;
        }
        self.top = from;
        // SAFETY: the current chunk has the room.
        Some(unsafe { self.put(value) }.as_ptr())
    }

    #[inline(never)]
    fn store_long(&mut self, value: &[u8], align: usize) -> KernelResult<&[u8]> {
        self.make_room(value.len(), align)?;
        // SAFETY: the current chunk has the room.
        Ok(unsafe { self.put(value) })
    }

    /// Keeps a copy of `value`.
    ///
    /// # Safety
    /// The current chunk has as many bytes left.
    #[inline(always)]
    unsafe fn put(&mut self, value: &[u8]) -> &[u8] {
        // SAFETY: forwarded to the caller.
        unsafe {
            copy_bytes(value, self.room(value.len()));
            self.keep(value.len())
        }
    }

    /// Keeps the next `size` bytes.
    ///
    /// # Safety
    /// The current chunk has them.
    #[inline(always)]
    unsafe fn keep(&mut self, size: usize) -> &[u8] {
        let from = self.top;
        self.top = from + size;
        // SAFETY: the bytes are the arena's, which does not change them while `self` stays
        // borrowed.
        unsafe { slice::from_raw_parts(from as *const u8, size) }
    }

    #[cold]
    fn past_chunk(&self, size: usize) -> KernelError {
        let (used, capacity) = (self.used(), self.capacity(self.current));
        KernelError::invalid(format!(
            "a value past its arena's chunk [offset={used}, size={size}, chunk={capacity}]"
        ))
    }

    /// Notes where the arena stands so [`Arena::rewind`] can undo allocations made after it.
    #[inline]
    pub fn mark(&self) -> ArenaMark {
        ArenaMark {
            current: self.current,
            used: self.used(),
            left: self.left,
        }
    }

    /// Rewinds to `mark`, keeping already-allocated chunks for reuse.
    #[inline]
    pub fn rewind(&mut self, mark: ArenaMark) {
        self.enter(mark.current, mark.used);
        self.left = mark.left;
    }

    /// Forgets every value and keeps the chunks: only a state that starts an
    /// evaluation calls it.
    pub fn clear(&mut self) {
        self.enter(0, 0);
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
            0 => (allocated / 2).min(self.ahead),
            rest => rest + spare(self.expected),
        };
        let least = MIN_CHUNK.max(size);
        let allocator = self.chunks.allocator();
        let new_chunk =
            |bytes: usize| AcVec::with_capacity_in(bytes.div_ceil(8), allocator.clone());
        let mut chunk = new_chunk(more.max(least)).or_else(|_| new_chunk(least))?;
        chunk.resize(chunk.capacity(), 0)?;
        self.chunks.push(chunk)?;
        Ok(())
    }
}

/// The arenas of a state, each of which has a number, see
/// [`Instr::arena`](crate::kernel::expr::program::Instr::arena).
pub struct Texts {
    arenas: AcVec<Arena>,
    /// That of the kernel that runs.
    current: usize,
}

impl Renew for Texts {
    fn renew(&mut self, excess: &mut Excess) {
        self.arenas.iter_mut().for_each(|arena| arena.renew(excess));
        self.current = 0;
    }
}

impl Texts {
    /// The arena of the texts between the columns and the outputs.
    pub const SCRATCH: u16 = 0;
    /// The arena of the texts that hold for an execution.
    pub const HELD: u16 = 1;
    /// The arena of the first VARCHAR output, which those of the others follow.
    pub const OUTPUTS: u16 = 2;

    /// The arenas of a program with `outputs` VARCHAR outputs.
    pub fn new(outputs: usize, allocator: &QdbAllocator) -> KernelResult<Self> {
        let count = Self::OUTPUTS as usize + outputs;
        let mut arenas = AcVec::with_capacity_in(count, allocator.clone())?;
        arenas.resize_with(count, || Arena::new(allocator.clone()))?;
        Ok(Self { arenas, current: 0 })
    }

    /// Has the next kernels write to the arena `arena`.
    #[inline(always)]
    pub fn select(&mut self, arena: u16) {
        self.current = arena as usize;
    }

    /// The arena of the kernel that runs.
    #[inline(always)]
    pub fn current(&mut self) -> KernelResult<&mut Arena> {
        self.arenas
            .get_mut(self.current)
            .ok_or_else(|| KernelError::invalid("no arena for the texts of a kernel"))
    }

    pub fn arena_mut(&mut self, arena: u16) -> KernelResult<&mut Arena> {
        self.select(arena);
        self.current()
    }

    /// The bytes of the texts between the columns and the outputs.
    pub fn scratch_bytes(&self) -> usize {
        self.arenas.first().map_or(0, Arena::taken)
    }

    /// The bytes of the texts, but for those that hold for an execution.
    pub fn taken(&self) -> usize {
        self.of_batch().map(Arena::taken).sum()
    }

    /// The bytes that the arenas allocated.
    pub fn allocated(&self) -> usize {
        self.arenas.iter().map(Arena::allocated).sum()
    }

    /// Ends the texts, but for those that hold for an execution.
    pub fn clear(&mut self) {
        for (at, arena) in (0..).zip(self.arenas.iter_mut()) {
            if at != Self::HELD {
                arena.clear();
            }
        }
    }

    /// Ends the texts that hold for an execution.
    pub fn end_execution(&mut self) {
        if let Some(arena) = self.arenas.get_mut(Self::HELD as usize) {
            arena.clear();
        }
    }

    fn of_batch(&self) -> impl Iterator<Item = &Arena> {
        let numbered = (0..).zip(self.arenas.iter());
        numbered.filter_map(|(at, arena)| (at != Self::HELD).then_some(arena))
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
    fn limited_chunks_leave_little_unused() {
        let tas = TestAllocatorState::new();
        let mut arena = Arena::new(tas.allocator());
        arena.limit_chunks(4_000);
        for _ in 0..1_000 {
            arena.store(&[1; 100], 1).unwrap();
        }
        assert_eq!(arena.taken(), 100_000);
        // but for the last chunk, a value less than each has room for
        assert!(arena.allocated() < 107_000, "{}", arena.allocated());
    }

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
        assert_eq!(arena.used(), 3);
        // an aligned value skips to its boundary
        let address = arena.store(&[7; 9], 8).unwrap().as_ptr() as usize;
        assert_eq!(address % 8, 0);
        assert_eq!(arena.used(), 8 + 9);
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
    fn a_value_goes_where_the_chunks_still_have_room() {
        let tas = TestAllocatorState::new();
        let store = |arena: &mut Arena, byte: u8, size: usize| {
            arena.store(&vec![byte; size], 1).unwrap().as_ptr() as u64
        };
        let (mut arena, mut other) = (Arena::new(tas.allocator()), Arena::new(tas.allocator()));
        // a rewound arena stores the next value at the same place
        store(&mut arena, 1, 10);
        let mark = arena.mark();
        let place = store(&mut arena, 2, 20);
        store(&mut arena, 3, MIN_CHUNK);
        assert!(arena.mark() != mark);
        arena.rewind(mark);
        assert!(arena.mark() == mark);
        assert_eq!(arena.taken(), 10);
        assert_eq!(store(&mut arena, 4, 20), place);
        // no arena stores a value in a chunk that is not its own any more
        let moved = [store(&mut other, 5, MIN_CHUNK), store(&mut other, 6, 10)];
        arena.ensure_chunk_spare(2).unwrap();
        arena.absorb_remaining(&mut other);
        let bytes = arena.taken();
        assert!(moved.iter().all(|&address| arena.holds(address, &mut 0)));
        let next = store(&mut other, 7, 3);
        assert!(!arena.holds(next, &mut 0) && other.holds(next, &mut 0));
        let next = store(&mut arena, 8, 3);
        assert!(!other.holds(next, &mut 0));
        assert_eq!(arena.taken(), bytes + 3);
        let (_, _, last) = *arena
            .chunks()
            .unwrap()
            .iter()
            .find(|&&(start, end, _)| (start..end).contains(&next))
            .unwrap();
        arena.free(last);
        assert!(!arena.holds(next, &mut 0));
        assert_eq!(arena.reserve(5, 1).unwrap().len(), 5);
        assert!(arena.holds(moved[0], &mut 0));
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

    #[cfg(debug_assertions)]
    #[test]
    #[should_panic(expected = "Arena::taken()")]
    fn taken_panics_after_free_in_debug() {
        let tas = TestAllocatorState::new();
        let mut arena = Arena::new(tas.allocator());
        arena.store(&[1u8; MIN_CHUNK], 1).unwrap();
        arena.store(&[2u8; MIN_CHUNK], 1).unwrap();
        arena.free(0);
        let _ = arena.taken();
    }
}
