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

//! The references of the rows of a sort in their order: an array, or in pieces where the
//! entries are.

use crate::allocator::{AcVec, QdbAllocator};
use crate::kernel::error::{KernelError, KernelResult};
use crate::kernel::sort::entry::Entry;
use crate::kernel::sort::make_room;
use crate::kernel::sort::merge::Row;
use crate::kernel::sort::spread::Cut;
use std::alloc::{Allocator, Layout};
use std::mem::{ManuallyDrop, MaybeUninit};
use std::ops::Range;
use std::ptr::{read, slice_from_raw_parts_mut, NonNull};

/// The references of rows, ints or longs.
type Rows<R> = Box<[MaybeUninit<R>], QdbAllocator>;

/// The references of the rows of a sort in their order.
pub enum Order {
    Narrow(Rows<u32>),
    Wide(Rows<u64>),
}

impl Order {
    /// Room for the references of `rows` rows.
    pub fn new(rows: usize, is_wide: bool, allocator: QdbAllocator) -> KernelResult<Self> {
        Ok(if is_wide {
            Self::Wide(Box::try_new_uninit_slice_in(rows, allocator)?)
        } else {
            Self::Narrow(Box::try_new_uninit_slice_in(rows, allocator)?)
        })
    }

    /// The references of the entries at `range`, which is not empty, in their memory.
    pub fn of<E: Entry>(
        entries: AcVec<E>,
        range: Range<usize>,
        is_wide: bool,
    ) -> KernelResult<Self> {
        Ok(if is_wide {
            Self::Wide(rows_of(entries, range)?)
        } else {
            Self::Narrow(rows_of(entries, range)?)
        })
    }

    pub fn address(&mut self) -> *mut u8 {
        match self {
            Self::Narrow(rows) => rows.as_mut_ptr().cast(),
            Self::Wide(rows) => rows.as_mut_ptr().cast(),
        }
    }
}

/// Writes the references of the entries at `range`, which is not empty, over the
/// entries, and frees the rest of their memory.
fn rows_of<E: Entry, R: Row<E>>(entries: AcVec<E>, range: Range<usize>) -> KernelResult<Rows<R>> {
    const { assert!(size_of::<R>() <= size_of::<E>() && align_of::<R>() <= align_of::<E>()) };
    let rows = range.len();
    let is_within = rows > 0 && range.end <= entries.len();
    let layouts = (
        Layout::array::<E>(entries.capacity()),
        Layout::array::<R>(rows),
    );
    let (true, (Ok(old), Ok(new))) = (is_within, layouts) else {
        return Err(KernelError::invalid(format!(
            "rows {range:?} of {}",
            entries.len()
        )));
    };
    let mut entries = ManuallyDrop::new(entries);
    let data = entries.as_mut_ptr();
    // SAFETY: reference `to` ends at or before the end of entry `from`, which was read
    // by then, and before every entry read later. The allocator gave the memory for
    // `old`, which nothing else frees, as nothing else uses the allocator that the
    // forgotten vector had, and `new` is no larger and no more aligned.
    unsafe {
        let allocator = read(entries.allocator());
        for (to, from) in range.enumerate() {
            let entry = data.add(from).read();
            data.cast::<R>().add(to).write(R::of(&entry));
        }
        let data = NonNull::new_unchecked(data.cast::<u8>());
        match allocator.shrink(data, old, new) {
            Ok(data) => {
                let rows = slice_from_raw_parts_mut(data.as_ptr().cast(), rows);
                Ok(Box::from_raw_in(rows, allocator))
            }
            Err(error) => {
                allocator.deallocate(data, old);
                Err(error.into())
            }
        }
    }
}

/// References that follow each other in memory, a fixed distance apart.
pub struct Segment {
    first: *const u8,
    /// The rows of the part up to the last one of the segment.
    end: usize,
}

/// The references of the rows of a part, in segments.
pub struct Segments {
    list: AcVec<Segment>,
    /// The bytes from a reference to the next one.
    distance: usize,
}

impl Segments {
    pub fn new(allocator: QdbAllocator) -> Self {
        Self { list: AcVec::new_in(allocator), distance: 0 }
    }

    /// Makes room for `count` segments.
    pub fn begin(&mut self, count: usize) -> KernelResult<()> {
        make_room(&mut self.list, count)
    }

    /// Lists the references of the rows of `slices` where they are, and nothing else.
    pub fn list<'a, E: Entry>(
        &mut self,
        slices: impl Iterator<Item = &'a [E]>,
    ) -> KernelResult<()> {
        self.distance = size_of::<E>();
        self.list.clear();
        for entries in slices {
            let first = entries.as_ptr().cast::<u8>().wrapping_add(E::ROW_BYTES);
            self.add(first, entries.len())?;
        }
        Ok(())
    }

    /// Writes `rows` over the entries of `cuts`, whole or their references, no more than there is
    /// room for, and lists the references there.
    ///
    /// # Safety
    /// Nobody uses the entries of the cuts, and there are no more rows than these.
    pub unsafe fn write<E: Entry, R: Row<E>>(
        &mut self,
        cuts: &[Cut<E>],
        mut rows: &[E],
    ) -> KernelResult<()> {
        self.distance = size_of::<R>();
        // the reference is the last thing of either
        let offset = size_of::<R>() - size_of::<u64>();
        for cut in cuts {
            if rows.is_empty() {
                break;
            }
            let places = cut.len * (size_of::<E>() / size_of::<R>());
            let (own, others) = rows.split_at(places.min(rows.len()));
            let to = cut.entries.cast::<R>();
            for (at, entry) in own.iter().enumerate() {
                // SAFETY: the cut has the place, and the rest is the caller's.
                unsafe { to.add(at).write(R::of(entry)) };
            }
            self.add(to.cast::<u8>().wrapping_add(offset), own.len())?;
            rows = others;
        }
        Ok(())
    }

    /// Adds the `rows` references of which the first is at `first`.
    fn add(&mut self, first: *const u8, rows: usize) -> KernelResult<()> {
        let end = self.list.last().map_or(0, |last| last.end) + rows;
        Ok(self.list.push(Segment { first, end })?)
    }

    /// Hands out where the references of the rows `rows` are, piece by piece, as many of them as the
    /// segments have, and returns their number. The next reference of a piece is
    /// [`Segments::distance`] bytes after one.
    pub fn visit(&self, rows: Range<usize>, mut each: impl FnMut(*const u8, usize)) -> usize {
        let first = self
            .list
            .partition_point(|segment| segment.end <= rows.start);
        let mut from = rows.start;
        for at in first..self.list.len() {
            let segment = &self.list[at];
            let begin = if at == 0 { 0 } else { self.list[at - 1].end };
            let end = segment.end.min(rows.end);
            each(
                segment.first.wrapping_add((from - begin) * self.distance),
                end - from,
            );
            from = end;
            if end == rows.end {
                break;
            }
        }
        from - rows.start
    }

    pub fn distance(&self) -> usize {
        self.distance
    }
}
