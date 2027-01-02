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

//! The texts of a dictionary, and the way from a key to its text.

use crate::allocator::QdbAllocator;
use crate::kernel::error::{KernelError, KernelResult};
use crate::kernel::text_words::equal_texts;
use std::alloc::{Allocator, Layout};
use std::mem::size_of;
use std::ptr::{null_mut, NonNull};
use std::slice;
use std::sync::atomic::{AtomicPtr, AtomicU64, Ordering};

/// The keys a thread takes at once: it returns to the counter all threads share
/// once in so many new texts.
pub const KEY_BLOCK: u32 = 64;

/// The keys of the first segment, a power of two. Every segment has twice the keys
/// of the one before it.
const FIRST_SEGMENT_BITS: u32 = 10;
/// The segments that hold every key up to `i32::MAX`.
const SEGMENTS: usize = 22;
/// The bits of an address that a slot of a table has room for.
const ADDRESS_BITS: u32 = 48;
/// The first and the largest chunk of texts of one thread.
const MIN_CHUNK_SIZE: usize = 1 << 10;
const MAX_CHUNK_SIZE: usize = 1 << 20;

/// Puts a value that many threads write on cache lines of its own; two lines, as
/// x86 prefetches them in pairs and some ARM cores have lines of 128 bytes.
#[repr(align(128))]
pub struct Apart<T>(pub T);

/// A text and its key, which never change once another thread can see them. The
/// UTF-16 units follow the length, so that a text looks as it does in a STRING
/// column.
#[repr(C)]
pub struct Entry {
    pub hash: u64,
    pub key: i32,
    /// In UTF-16 units.
    len: i32,
}

const _: () = assert!(size_of::<Entry>() == 16);

/// An entry that has no text, not even the empty one.
pub static NO_ENTRY: Entry = Entry { hash: 0, key: 0, len: -1 };

impl Entry {
    /// The address of the text in the layout of a STRING column: its length, and
    /// its units.
    pub fn text_address(entry: *const Entry) -> u64 {
        entry as u64 + (size_of::<Entry>() - size_of::<i32>()) as u64
    }

    /// Whether the text has the UTF-16 units `units`, compared by `COUNT` words of `SIZE`
    /// bytes, see [`text_words`](crate::kernel::text_words).
    ///
    /// # Safety
    /// `entry` is [`NO_ENTRY`] or one of a dictionary that lives.
    #[inline(always)]
    pub unsafe fn has_text<const SIZE: usize, const COUNT: usize>(
        entry: *const Entry,
        units: &[u8],
    ) -> bool {
        // SAFETY: as the caller promises. No text is as long as the length of `NO_ENTRY`
        // is without its sign, and the units follow any other entry, see `Room::write`.
        unsafe {
            (*entry).len as u32 as usize * 2 == units.len()
                && equal_texts::<SIZE, COUNT>(
                    slice::from_raw_parts(entry.add(1).cast(), units.len()),
                    units,
                )
        }
    }
}

/// The addresses of the texts by key, in segments that never move, so that readers
/// read them while threads add keys. Java reads the segments too, see
/// `NativeSymbolTable`.
///
/// An address is 0 as long as no text has the key. A key no value ever has may stay
/// without one, see [`super`].
#[repr(C)]
pub struct Directory {
    segments: [AtomicPtr<AtomicU64>; SEGMENTS],
    /// The keys threads took so far, the first ones of all.
    taken: Apart<AtomicU64>,
}

impl Directory {
    pub(super) fn new() -> Self {
        Self {
            segments: [const { AtomicPtr::new(null_mut()) }; SEGMENTS],
            taken: Apart(AtomicU64::new(0)),
        }
    }

    /// A bound of the keys: every key a thread can know of is below it.
    #[inline]
    pub fn count(&self) -> u32 {
        // a key reaches another thread through a release and an acquire, after its
        // thread took it
        self.taken.0.load(Ordering::Relaxed).min(i32::MAX as u64) as u32
    }

    /// The address of the text of `key` in the layout of a STRING column, 0 for a key
    /// without a text.
    #[inline(always)]
    pub fn text_address(&self, key: i32) -> u64 {
        if key < 0 {
            return 0;
        }
        let (segment, at) = place(key as u32);
        // `place` returns one of the segments
        let start = self.segments[segment].load(Ordering::Acquire);
        if start.is_null() {
            return 0;
        }
        // SAFETY: a segment holds every key that `place` puts there.
        unsafe { &*start.add(at) }.load(Ordering::Acquire)
    }

    /// Gives `key`, which the calling thread took, its text.
    pub(super) fn publish(&self, key: i32, text_address: u64) {
        let (segment, at) = place(key as u32);
        let start = self.segments[segment].load(Ordering::Acquire);
        debug_assert!(!start.is_null());
        // SAFETY: `take` made the segment of every key it returned.
        unsafe { &*start.add(at) }.store(text_address, Ordering::Release);
    }

    /// Takes the next [`KEY_BLOCK`] keys and returns the first.
    pub(super) fn take(&self, allocator: &QdbAllocator) -> KernelResult<u32> {
        let first = self.taken.0.fetch_add(KEY_BLOCK as u64, Ordering::Relaxed);
        if first + KEY_BLOCK as u64 > i32::MAX as u64 {
            return Err(KernelError::query("too many distinct symbols"));
        }
        let (segment, at) = place(first as u32);
        self.ensure(segment, allocator)?;
        // one thread takes the middle of a segment and makes the next one, so that
        // threads rarely make the same segment
        if at == segment_len(segment) / 2 && segment + 1 < SEGMENTS {
            self.ensure(segment + 1, allocator)?;
        }
        Ok(first as u32)
    }

    fn ensure(&self, segment: usize, allocator: &QdbAllocator) -> KernelResult<()> {
        let target = &self.segments[segment];
        if !target.load(Ordering::Acquire).is_null() {
            return Ok(());
        }
        let layout = segment_layout(segment)?;
        let made = allocator.allocate_zeroed(layout)?.cast::<u8>();
        if target
            .compare_exchange(
                null_mut(),
                made.as_ptr().cast(),
                Ordering::AcqRel,
                Ordering::Relaxed,
            )
            .is_err()
        {
            // SAFETY: another thread made the segment, and nothing knows this one.
            unsafe { allocator.deallocate(made, layout) };
        }
        Ok(())
    }

    /// Frees the segments.
    pub(super) fn free(&mut self, allocator: &QdbAllocator) {
        for (segment, start) in self.segments.iter_mut().enumerate() {
            let start = std::mem::replace(start.get_mut(), null_mut());
            if let (Some(start), Ok(layout)) = (NonNull::new(start), segment_layout(segment)) {
                // SAFETY: `ensure` allocated it with this layout, and nobody reads the
                // dictionary any more.
                unsafe { allocator.deallocate(start.cast(), layout) };
            }
        }
    }
}

pub(super) const fn segment_len(segment: usize) -> usize {
    1 << (FIRST_SEGMENT_BITS as usize + segment)
}

fn segment_layout(segment: usize) -> KernelResult<Layout> {
    Layout::array::<AtomicU64>(segment_len(segment))
        .map_err(|_| KernelError::invalid("a segment too large"))
}

/// The segment of a key up to `i32::MAX`, and its position there.
#[inline(always)]
const fn place(key: u32) -> (usize, usize) {
    let n = key + (1 << FIRST_SEGMENT_BITS);
    let bits = n.ilog2();
    (
        (bits - FIRST_SEGMENT_BITS) as usize,
        (n ^ (1 << bits)) as usize,
    )
}

/// The start of a piece of memory of one thread; its texts follow.
#[repr(C)]
struct Chunk {
    older: *mut Chunk,
    size: usize,
}

/// The memory of the texts, which the threads allocate and the dictionary frees.
pub struct Chunks(AtomicPtr<Chunk>);

impl Chunks {
    pub fn new() -> Self {
        Self(AtomicPtr::new(null_mut()))
    }

    /// Allocates a chunk of `size` bytes, of which the caller owns those behind the
    /// [`Chunk`].
    fn add(&self, size: usize, allocator: &QdbAllocator) -> KernelResult<NonNull<u8>> {
        let layout = chunk_layout(size)?;
        let made = allocator.allocate(layout)?.cast::<u8>();
        if (made.as_ptr() as u64).saturating_add(size as u64) >> ADDRESS_BITS != 0 {
            // SAFETY: just allocated, and nothing knows it.
            unsafe { allocator.deallocate(made, layout) };
            return Err(KernelError::invalid(format!(
                "an address of more than {ADDRESS_BITS} bits [address={made:p}]"
            )));
        }
        let chunk = made.as_ptr().cast::<Chunk>();
        let mut older = self.0.load(Ordering::Relaxed);
        loop {
            // SAFETY: the chunk is this thread's until the exchange succeeds.
            unsafe { chunk.write(Chunk { older, size }) };
            match self
                .0
                .compare_exchange_weak(older, chunk, Ordering::Release, Ordering::Relaxed)
            {
                Ok(_) => return Ok(made),
                Err(newest) => older = newest,
            }
        }
    }

    /// Frees the chunks.
    pub fn free(&mut self, allocator: &QdbAllocator) {
        let mut next = std::mem::replace(self.0.get_mut(), null_mut());
        while let Some(chunk) = NonNull::new(next) {
            // SAFETY: `add` wrote the chunk, and nobody reads the dictionary any more.
            let Chunk { older, size } = unsafe { chunk.read() };
            if let Ok(layout) = chunk_layout(size) {
                // SAFETY: allocated with this layout.
                unsafe { allocator.deallocate(chunk.cast(), layout) };
            }
            next = older;
        }
    }
}

fn chunk_layout(size: usize) -> KernelResult<Layout> {
    Layout::from_size_align(size, size_of::<Entry>())
        .map_err(|_| KernelError::invalid("a chunk of texts too large"))
}

/// The memory one thread writes its next texts to: what is left of its last chunk.
pub struct Room {
    at: *mut u8,
    left: usize,
    next_size: usize,
}

impl Room {
    pub fn new() -> Self {
        Self { at: null_mut(), left: 0, next_size: MIN_CHUNK_SIZE }
    }

    /// Writes an entry of the UTF-16 units `units`, which nobody else sees yet.
    pub fn write(
        &mut self,
        hash: u64,
        key: i32,
        units: &[u8],
        chunks: &Chunks,
        allocator: &QdbAllocator,
    ) -> KernelResult<*const Entry> {
        if !units.len().is_multiple_of(2) {
            return Err(KernelError::invalid("odd-length UTF-16 symbol text"));
        }
        let len =
            i32::try_from(units.len() / 2).map_err(|_| KernelError::query("a symbol too long"))?;
        let size = (size_of::<Entry>() + units.len()).next_multiple_of(align_of::<Entry>());
        let at = self.take(size, chunks, allocator)?;
        let entry = at.cast::<Entry>();
        // SAFETY: `take` returned `size` bytes, aligned to 8, that only this thread
        // knows.
        unsafe {
            entry.write(Entry { hash, key, len });
            at.add(size_of::<Entry>())
                .copy_from_nonoverlapping(units.as_ptr(), units.len());
        }
        Ok(entry)
    }

    /// `size` bytes, a multiple of 8, at an address that is one too.
    fn take(
        &mut self,
        size: usize,
        chunks: &Chunks,
        allocator: &QdbAllocator,
    ) -> KernelResult<*mut u8> {
        const HEADER: usize = size_of::<Chunk>();
        if size > self.left {
            if HEADER + size > self.next_size {
                // a chunk of its own, which leaves the room and the next chunk as
                // they are
                let chunk = chunks.add(HEADER + size, allocator)?;
                // SAFETY: the chunk holds the header and `size` bytes.
                return Ok(unsafe { chunk.as_ptr().add(HEADER) });
            }
            let chunk = chunks.add(self.next_size, allocator)?;
            // SAFETY: a chunk is longer than its header.
            self.at = unsafe { chunk.as_ptr().add(HEADER) };
            self.left = self.next_size - HEADER;
            self.next_size = (self.next_size * 2).min(MAX_CHUNK_SIZE);
        }
        let at = self.at;
        // SAFETY: the room has `size` bytes left.
        self.at = unsafe { at.add(size) };
        self.left -= size;
        Ok(at)
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn every_key_has_a_place_of_its_own() {
        assert_eq!(place(0), (0, 0));
        assert_eq!(place(1_023), (0, 1_023));
        assert_eq!(place(1_024), (1, 0));
        assert_eq!(place(3_071), (1, 2_047));
        assert_eq!(place(3_072), (2, 0));
        assert_eq!(place(i32::MAX as u32), (SEGMENTS - 1, 1_023));
        let mut first = 0u64;
        for segment in 0..SEGMENTS - 1 {
            let len = segment_len(segment) as u64;
            assert_eq!(place(first as u32), (segment, 0));
            assert_eq!(place((first + len - 1) as u32), (segment, len as usize - 1));
            // the keys of a block share a segment
            assert_eq!(first % KEY_BLOCK as u64, 0);
            first += len;
        }
        assert_eq!(first, (1 << 31) - 1_024);
    }

    #[test]
    fn room_write_rejects_odd_length_utf16_bytes() {
        use crate::allocator::TestAllocatorState;

        let tas = TestAllocatorState::new();
        let alloc = tas.allocator();
        let mut chunks = Chunks::new();
        let mut room = Room::new();
        let err = room
            .write(0, 0, &[b'a', 0, b'b'], &chunks, &alloc)
            .unwrap_err();
        assert!(err.message().contains("odd-length"), "unexpected: {err}");
        // Even-length UTF-16 still succeeds.
        assert!(room.write(0, 0, &[b'a', 0], &chunks, &alloc).is_ok());
        chunks.free(&alloc);
        assert_eq!(tas.rss_mem_used(), 0);
    }
}
