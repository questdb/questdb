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

//! The rows that a partition of a stream still needs, in memory that grows with them.

use crate::kernel::agg::heap::Heap;
use crate::kernel::error::{KernelError, KernelResult};
use std::ops::Range;

/// The room of a queue that has any. With a million partitions of ten rows, each time that a queue
/// grows costs 2 of 19 nanoseconds per row.
const MIN_ROOM: u64 = 8;

/// The entries of a queue, which its owner numbers in the order in which they came. It says
/// which numbers the queue has; the others are free for entries to come. The memory belongs
/// to the heap of the function, which frees it with the stream.
#[repr(C)]
pub struct Queue<T> {
    entries: *mut T,
    /// How many entries there is room for, a power of two or 0. Entry `n` lies at `n` modulo
    /// the room.
    room: u64,
}

impl<T> Copy for Queue<T> {}

impl<T> Clone for Queue<T> {
    fn clone(&self) -> Self {
        *self
    }
}

impl<T: Copy> Queue<T> {
    pub const EMPTY: Self = Self { entries: std::ptr::null_mut(), room: 0 };

    #[inline(always)]
    fn entry(self, number: u64) -> *mut T {
        self.entries
            .wrapping_add((number & self.room.wrapping_sub(1)) as usize)
    }

    /// # Safety
    /// The queue has the entry.
    #[inline(always)]
    pub unsafe fn read(self, number: u64) -> T {
        // SAFETY: forwarded to the caller.
        unsafe { self.entry(number).read_unaligned() }
    }

    /// # Safety
    /// The queue has the entry, or there is [room](Queue::reserve) for it.
    #[inline(always)]
    pub unsafe fn write(self, number: u64, entry: T) {
        // SAFETY: forwarded to the caller.
        unsafe { self.entry(number).write_unaligned(entry) }
    }

    /// Makes room for one more entry behind the entries `taken`.
    ///
    /// # Safety
    /// The queue has these entries, and its memory is of `heap` or of another one that has not
    /// cleared since, as that of a lane whose partitions others took over.
    #[inline(always)]
    pub unsafe fn reserve(&mut self, taken: Range<u64>, heap: &mut Heap) -> KernelResult<()> {
        if taken.end - taken.start < self.room {
            return Ok(());
        }
        // SAFETY: forwarded to the caller.
        unsafe { self.grow(taken, heap) }
    }

    /// Allocates room for at least `count` entries in a queue that currently holds none.
    ///
    /// # Safety
    /// The queue currently holds no live entries and any previous buffer belongs to `heap`.
    pub unsafe fn reserve_empty(&mut self, count: u64, heap: &mut Heap) -> KernelResult<()> {
        if count <= self.room {
            return Ok(());
        }
        let room = count.next_power_of_two().max(MIN_ROOM);
        let bytes = (room as usize)
            .checked_mul(size_of::<T>())
            .ok_or_else(|| KernelError::invalid("a frame of too many rows"))?;
        let entries = heap.allocate(bytes)?.cast();
        if !self.entries.is_null() {
            if let Some(old_bytes) = (self.room as usize).checked_mul(size_of::<T>()) {
                // SAFETY: forwarded to the caller.
                unsafe { heap.free(self.entries.cast(), old_bytes) };
            }
        }
        *self = Self { entries, room };
        Ok(())
    }

    #[cold]
    #[inline(never)]
    unsafe fn grow(&mut self, taken: Range<u64>, heap: &mut Heap) -> KernelResult<()> {
        let size = |room: u64| (room as usize).checked_mul(size_of::<T>());
        let room = (2 * self.room).max(MIN_ROOM);
        let bytes = size(room).ok_or_else(|| KernelError::invalid("a frame of too many rows"))?;
        let grown = Self { entries: heap.allocate(bytes)?.cast(), room };
        for number in taken {
            // SAFETY: the queue has the entry, and the larger one room for it.
            unsafe { grown.write(number, self.read(number)) };
        }
        if let (Some(bytes), false) = (size(self.room), self.entries.is_null()) {
            // SAFETY: forwarded to the caller. Nothing else points at the block.
            unsafe { heap.free(self.entries.cast(), bytes) };
        }
        *self = grown;
        Ok(())
    }
}
