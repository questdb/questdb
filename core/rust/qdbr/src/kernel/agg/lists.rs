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

//! The lists of the groups: values of one type one after another in a block of the heap,
//! and the aggregates that compute their result from all values of a group.

use crate::allocator::AcVec;
use crate::kernel::agg::fold::each_pair;
use crate::kernel::agg::heap::Heap;
use crate::kernel::agg::sets::{each_element, Block};
use crate::kernel::agg::{Aggregate, Finish, SharedStates, State, States};
use crate::kernel::error::KernelResult;
use crate::kernel::expr::errors::CellErrors;
use crate::kernel::expr::vector::{OwnedVector, Sel, Vector};
use crate::kernel::expr::view::copy_bytes;
use crate::kernel::prefetch::prefetch_read;

/// The values of a group: their number and their block.
#[repr(C)]
pub struct List<T> {
    len: usize,
    block: Block<T>,
}

impl<T> Copy for List<T> {}

impl<T> Clone for List<T> {
    fn clone(&self) -> Self {
        *self
    }
}

impl<T: Copy + 'static> List<T> {
    pub const EMPTY: Self = Self { len: 0, block: Block::NONE };

    pub fn len(&self) -> usize {
        self.len
    }

    pub fn is_empty(&self) -> bool {
        self.len == 0
    }

    pub fn values(&self) -> &[T] {
        match self.len {
            0 => &[],
            // SAFETY: the block has as many values, which nobody changes while the list
            // that a state holds stays borrowed.
            len => unsafe { std::slice::from_raw_parts(self.block.values(), len) },
        }
    }

    pub fn values_mut(&mut self) -> &mut [T] {
        match self.len {
            0 => &mut [],
            // SAFETY: as above, and nobody else reads them.
            len => unsafe { std::slice::from_raw_parts_mut(self.block.values(), len) },
        }
    }

    #[inline(always)]
    pub fn push(&mut self, value: T, heap: &mut Heap) -> KernelResult<()> {
        self.block = self.block.with_room(self.len + 1, heap)?;
        // SAFETY: the block has room for one more value.
        unsafe { self.block.values().add(self.len).write(value) };
        self.len += 1;
        Ok(())
    }

    /// Adds the values that `value_of` makes of the rows of `sel` and wants to keep.
    ///
    /// It writes every value and steps over the ones to keep, 0.4 ns per row on an Apple M4
    /// Pro. Vector code that compresses the values would not show: selecting the percentile
    /// takes several times as long.
    #[inline(always)]
    pub fn push_rows(
        &mut self,
        sel: Sel,
        value_of: impl Fn(usize) -> (T, bool),
        heap: &mut Heap,
    ) -> KernelResult<()> {
        self.block = self.block.with_room(self.len + sel.len(), heap)?;
        let values = self.block.values();
        let mut len = self.len;
        sel.for_each(
            #[inline(always)]
            |row| {
                let (value, is_kept) = value_of(row);
                // SAFETY: the block has room for a value per row, kept or not.
                unsafe { values.add(len).write(value) };
                len += is_kept as usize;
            },
        );
        self.len = len;
        Ok(())
    }

    /// Adds all of `values`.
    #[inline(always)]
    pub fn extend(
        &mut self,
        values: impl ExactSizeIterator<Item = T>,
        heap: &mut Heap,
    ) -> KernelResult<()> {
        let room = values.len();
        self.block = self.block.with_room(self.len + room, heap)?;
        let end = self.block.values().wrapping_add(self.len);
        for (index, value) in values.take(room).enumerate() {
            // SAFETY: the block has room for as many values behind its own.
            unsafe { end.add(index).write(value) };
            self.len += 1;
        }
        Ok(())
    }

    /// Adds the values of `other`, whose block goes back.
    pub fn append(&mut self, other: Self, heap: &mut Heap) -> KernelResult<()> {
        self.block = self.block.with_room(self.len + other.len, heap)?;
        // SAFETY: the block has room for the values of the other one behind its own.
        unsafe {
            let end = self.block.values().add(self.len);
            std::ptr::copy_nonoverlapping(other.block.values(), end, other.len);
        }
        self.len += other.len;
        other.block.free(heap);
        Ok(())
    }

    /// The values of this list and of `other`: the longer one takes those of the shorter
    /// one behind its own, unless `heap.reown_on_merge` requires keeping the result in `heap`.
    pub fn merge(self, other: Self, heap: &mut Heap) -> KernelResult<Self> {
        if heap.reown_on_merge {
            let mut into = self;
            if !other.is_empty() {
                into.append(other, heap)?;
            }
            return Ok(into);
        }
        let (mut more, less) = match self.len < other.len {
            true => (other, self),
            false => (self, other),
        };
        if !less.is_empty() {
            more.append(less, heap)?;
        }
        Ok(more)
    }

    /// Hints the CPU to load the place of the next value.
    #[inline(always)]
    pub fn prefetch_end(&self) {
        prefetch_read(self.block.values().wrapping_add(self.len));
    }
}

impl List<u8> {
    /// Adds the bytes of `parts`.
    #[inline(always)]
    pub fn push_bytes<const N: usize>(
        &mut self,
        parts: [&[u8]; N],
        heap: &mut Heap,
    ) -> KernelResult<()> {
        let size: usize = parts.iter().map(|part| part.len()).sum();
        self.block = self.block.with_room(self.len + size, heap)?;
        for part in parts {
            // SAFETY: the block has room for all parts behind what it holds, and none of
            // them is in it.
            let room = unsafe {
                std::slice::from_raw_parts_mut(self.block.values().add(self.len), part.len())
            };
            copy_bytes(part, room);
            self.len += part.len();
        }
        Ok(())
    }
}

/// An aggregate that keeps the values of a group and computes the result from them.
pub trait Listed: Send + Sync {
    type Entry: Copy + 'static;

    /// Whether [`check`](Listed::check) can fail with a query error during updates.
    const CAN_FAIL: bool = false;

    /// What to keep of a row of the batch, and whether to keep it.
    fn entries<'a>(
        args: &'a [Vector],
        sel: Sel,
    ) -> KernelResult<impl Fn(usize) -> (Self::Entry, bool) + 'a>;

    /// Fails the query when no group may have `len` entries.
    #[inline(always)]
    fn check(&self, _len: usize) -> KernelResult<()> {
        Ok(())
    }

    /// Writes the result of each list, whose entries it may move.
    fn finish(
        &self,
        lists: impl ExactSizeIterator<Item = List<Self::Entry>>,
        out: &mut OwnedVector,
        heap: &Heap,
        errors: &mut CellErrors,
    ) -> KernelResult<()>;
}

/// The aggregate of a [`Listed`].
pub struct Lists<L>(pub L);

impl<L: Listed> Lists<L> {
    #[inline(always)]
    fn check(&self, list: &List<L::Entry>) -> KernelResult<()> {
        match list.len() {
            0 => Ok(()),
            len => self.0.check(len),
        }
    }
}

impl<L: Listed> Aggregate for Lists<L> {
    fn state_size(&self) -> usize {
        size_of::<List<L::Entry>>()
    }

    fn grows(&self) -> bool {
        true
    }

    fn can_fail_update(&self) -> bool {
        L::CAN_FAIL
    }

    fn init(&self, states: States) {
        states
            .iter()
            .for_each(|state| state.write(List::<L::Entry>::EMPTY));
    }

    fn update(
        &self,
        args: &[Vector],
        sel: Sel,
        states: States,
        heap: &mut Heap,
    ) -> KernelResult<()> {
        let entries = L::entries(args, sel)?;
        each_element(
            states,
            sel,
            heap,
            #[inline(always)]
            |row| {
                let (entry, is_kept) = entries(row);
                Ok(is_kept.then_some(entry))
            },
            #[inline(always)]
            |state, _| state.read::<List<L::Entry>>().prefetch_end(),
            #[inline(always)]
            |state, &entry, heap| {
                let mut list: List<L::Entry> = state.read();
                list.push(entry, heap)?;
                state.write(list);
                self.check(&list)
            },
        )
    }

    fn update_all(
        &self,
        args: &[Vector],
        sel: Sel,
        state: State,
        heap: &mut Heap,
    ) -> KernelResult<()> {
        let entries = L::entries(args, sel)?;
        let mut list: List<L::Entry> = state.read();
        list.push_rows(sel, entries, heap)?;
        state.write(list);
        self.check(&list)
    }

    fn merge(&self, into: States, from: SharedStates, heap: &mut Heap) -> KernelResult<()> {
        each_pair(into, from, |into, from| {
            let list: List<L::Entry> = into.read();
            let list = list.merge(from.read(), heap)?;
            into.write(list);
            self.check(&list)
        })
    }
}

impl<L: Listed> Finish for Lists<L> {
    fn finish(
        &self,
        states: States,
        out: &mut OwnedVector,
        heap: &mut Heap,
        errors: &mut CellErrors,
    ) -> KernelResult<()> {
        let lists = states.iter().map(State::read);
        self.0.finish(lists, out, heap, errors)
    }
}

/// What a list keeps of a row whose place matters.
pub trait Placed: Copy {
    /// The order token of the row.
    fn token(&self) -> i64;
}

/// Puts the entries of a group into the order of their rows. They come in the order in
/// which the drivers read the rows, so a list is a few ascending runs one after another,
/// often one.
pub struct Sorter<T> {
    scratch: AcVec<T>,
}

impl<T: Placed> Sorter<T> {
    pub fn new(heap: &Heap) -> Self {
        Self { scratch: AcVec::new_in(heap.allocator().clone()) }
    }

    /// Sorts `entries` by token. Those of one row keep their order.
    pub fn sort(&mut self, entries: &mut [T]) -> KernelResult<()> {
        if run_of(entries) == entries.len() {
            return Ok(());
        }
        self.scratch.clear();
        self.scratch.extend(entries.iter().copied())?;
        let (mut from, mut to) = (&mut self.scratch[..], entries);
        let mut is_in_entries = true;
        while merge_runs(from, to) > 1 {
            std::mem::swap(&mut from, &mut to);
            is_in_entries = !is_in_entries;
        }
        if !is_in_entries {
            from.copy_from_slice(to);
        }
        Ok(())
    }
}

/// The length of the ascending run at the start of `entries`.
fn run_of<T: Placed>(entries: &[T]) -> usize {
    let descends = |pair: &[T]| matches!(pair, [a, b] if b.token() < a.token());
    let end = entries.windows(2).position(descends);
    end.map_or(entries.len(), |last| last + 1)
}

/// Merges the ascending runs of `from` in pairs into `to`, and returns the number of
/// runs that `to` has.
fn merge_runs<T: Placed>(mut from: &[T], mut to: &mut [T]) -> usize {
    let mut runs = 0;
    while !from.is_empty() {
        let (a, rest) = from.split_at(run_of(from));
        let (b, rest) = rest.split_at(run_of(rest));
        let (merged, after) = to.split_at_mut(a.len() + b.len());
        merge(a, b, merged);
        (from, to) = (rest, after);
        runs += 1;
    }
    runs
}

fn merge<T: Placed>(mut a: &[T], mut b: &[T], to: &mut [T]) {
    let mut to = to.iter_mut();
    while let ([first_a, rest_a @ ..], [first_b, rest_b @ ..]) = (a, b) {
        let is_b = first_b.token() < first_a.token();
        if let Some(to) = to.next() {
            *to = if is_b { *first_b } else { *first_a };
        }
        (a, b) = if is_b { (a, rest_b) } else { (rest_a, b) };
    }
    to.zip(a.iter().chain(b))
        .for_each(|(to, entry)| *to = *entry);
}
