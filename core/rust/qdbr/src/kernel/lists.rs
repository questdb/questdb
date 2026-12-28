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

//! The lists that a driver keeps between its batches, and what it keeps between two
//! executions.

use crate::allocator::{AcVec, QdbAllocator};
use crate::kernel::error::KernelResult;
use alloc_checked::claim::Claim;

/// What one execution uses after the other.
pub trait Renew {
    /// Forgets all that the last execution left. Lists free their memory while there is
    /// `excess`, and keep it for the next execution otherwise.
    fn renew(&mut self, excess: &mut Excess);
}

/// The bytes that the objects of an execution have to free, as so many are too much to stay for
/// the next one.
pub struct Excess(usize);

impl Excess {
    pub fn new(bytes: usize) -> Self {
        Self(bytes)
    }

    /// Whether more bytes still have to be freed.
    pub fn has_more(&self) -> bool {
        self.0 > 0
    }

    /// Whether a list frees its memory of `bytes` bytes, which then are no more part of the
    /// excess.
    pub fn takes(&mut self, bytes: usize) -> bool {
        let is_freed = self.0 > 0 && bytes > 0;
        self.0 = self.0.saturating_sub(bytes);
        is_freed
    }
}

impl<T> Renew for AcVec<T> {
    fn renew(&mut self, excess: &mut Excess) {
        self.clear();
        renew_room(self, excess);
    }
}

/// As [`Renew::renew`], for a list whose entries hold anything: they stay with its memory.
pub fn renew_room<T>(list: &mut AcVec<T>, excess: &mut Excess) {
    if excess.takes(list.capacity() * size_of::<T>()) {
        *list = AcVec::new_in(list.allocator().clone());
    }
}

/// As [`Renew::renew`], for a list that an object with another allocator may have swapped for its
/// own. Such a list goes: it would charge an execution that ended.
pub fn renew_swapped<T>(list: &mut AcVec<T>, allocator: &QdbAllocator, excess: &mut Excess) {
    if list.allocator().shares_accounts(allocator) {
        list.renew(excess);
    } else {
        *list = AcVec::new_in(allocator.clone());
    }
}

impl<T: Renew> Renew for Option<T> {
    fn renew(&mut self, excess: &mut Excess) {
        self.iter_mut().for_each(|own| own.renew(excess));
    }
}

impl<T: Renew> Renew for Box<T, QdbAllocator> {
    fn renew(&mut self, excess: &mut Excess) {
        (**self).renew(excess);
    }
}

/// Has each of `parts` [renewed](Renew::renew).
pub fn renew_all(parts: &mut [&mut dyn Renew], excess: &mut Excess) {
    parts.iter_mut().for_each(|part| part.renew(excess));
}

/// Takes the last entry of `list`.
pub fn pop<T>(list: &mut AcVec<T>) -> Option<T> {
    let last = list.len().checked_sub(1)?;
    // SAFETY: the entry is initialized, and the list drops only those before it.
    unsafe {
        list.set_len(last);
        Some(list.as_ptr().add(last).read())
    }
}

/// The first `rows` entries of `list`, which hold anything. It grows to the largest batch it
/// gets.
pub fn room_for<T: Copy + Default + Claim>(
    rows: usize,
    list: &mut AcVec<T>,
) -> KernelResult<&mut [T]> {
    if list.len() < rows {
        list.resize(rows, T::default())?;
    }
    Ok(list.get_mut(..rows).unwrap_or_default())
}

/// Copies `from` into an [`AcVec`] backed by `allocator`.
pub fn copied<T: Copy>(from: &[T], allocator: &QdbAllocator) -> KernelResult<AcVec<T>> {
    let mut copy = AcVec::with_capacity_in(from.len(), allocator.clone())?;
    copy.extend(from.iter().copied())?;
    Ok(copy)
}
