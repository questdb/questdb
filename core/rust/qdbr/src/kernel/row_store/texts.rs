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

//! The texts of rows that an operator keeps and that the batches of its output point at.
//!
//! An operator goes on with other rows while someone still reads the batch before, at any time
//! and on any thread. So it does not know when the texts of rows that it no longer needs may go.
//! A batch [holds](SharedTexts::hold) them therefore until it is [written](super::RowBatch::clear)
//! again, and nobody copies them for it.
//!
//! The memory of texts that some batch held [comes back](LeftTexts) once it lets go of them. So
//! an operator has the memory for as many batches as are read at a time, and takes none for later
//! ones. A query with little memory takes it anew instead, as what waits for the next texts is of
//! no use to anything else.

use crate::allocator::{AcVec, QdbAllocator};
use crate::kernel::error::KernelResult;
use crate::kernel::expr::arena::Arena;
use crate::kernel::held::shared;
use crate::kernel::lists::{pop, Excess, Renew};
use std::cell::UnsafeCell;
use std::mem;
use std::sync::atomic::{AtomicUsize, Ordering};
use std::sync::Arc;

/// The part of the memory of a query with a limit that texts may take and still wait for others
/// to take their memory.
const LIMIT_PER_LEFT: usize = 64;

type Shared = Arc<Texts, QdbAllocator>;

/// The texts, which their owner alone reads through the arena, and adds to. A text that it added
/// stays as it is, and in its place, for as long as anyone holds the texts.
pub struct SharedTexts {
    texts: Shared,
}

/// Keeps the texts alive until dropped, and releases the bytes that [`SharedTexts::hold_counted`]
/// attributed to this holder.
pub struct HeldTexts {
    texts: Shared,
    counted: usize,
}

impl Clone for HeldTexts {
    fn clone(&self) -> Self {
        Self { texts: Arc::clone(&self.texts), counted: 0 }
    }
}

impl Drop for HeldTexts {
    fn drop(&mut self) {
        if self.counted > 0 {
            self.texts.counted.fetch_sub(self.counted, Ordering::AcqRel);
        }
    }
}

/// Texts that an operator left, whose memory its next ones take once no one holds them.
pub struct LeftTexts {
    texts: AcVec<Shared>,
}

struct Texts {
    arena: UnsafeCell<Arena>,
    /// Sum of bytes currently attributed to live [`HeldTexts`] handles of this arena.
    counted: AtomicUsize,
}

// SAFETY: the one `SharedTexts` alone reads and changes the arena, and that takes no reference to
// it when it is shared. Whoever holds the texts does no more than to free the arena, when no one
// else has it any more, and reads the bytes of the texts, which nobody writes.
unsafe impl Send for Texts {}
unsafe impl Sync for Texts {}

impl Texts {
    fn new(allocator: &QdbAllocator) -> KernelResult<Shared> {
        shared(
            Self {
                arena: UnsafeCell::new(Arena::new(allocator.clone())),
                counted: AtomicUsize::new(0),
            },
            allocator,
        )
    }

    /// Forgets the texts, unless someone holds them, and returns whether it did.
    fn clear(texts: &mut Shared) -> bool {
        let own = Arc::get_mut(texts);
        own.map(|own| {
            debug_assert_eq!(*own.counted.get_mut(), 0);
            own.arena.get_mut().clear();
        })
        .is_some()
    }
}

/// Texts that someone still holds stay, until the next [`SharedTexts::clear`].
impl Renew for SharedTexts {
    fn renew(&mut self, excess: &mut Excess) {
        if let Some(own) = Arc::get_mut(&mut self.texts) {
            debug_assert_eq!(*own.counted.get_mut(), 0);
            own.arena.get_mut().renew(excess);
        }
    }
}

impl Renew for LeftTexts {
    fn renew(&mut self, excess: &mut Excess) {
        self.texts.renew(excess);
    }
}

impl LeftTexts {
    pub fn new(allocator: &QdbAllocator) -> Self {
        Self { texts: AcVec::new_in(allocator.clone()) }
    }

    /// Drops held spare arenas and vector capacity while `excess` asks to free memory, keeping
    /// warm arenas when `excess` is zero so subsequent executions allocate nothing.
    pub fn trim(&mut self, excess: &mut Excess) {
        let mut i = 0;
        while i < self.texts.len() {
            let drop_it = if let Some(own) = Arc::get_mut(&mut self.texts[i]) {
                excess.takes(own.arena.get_mut().allocated() + size_of::<Texts>())
            } else {
                // Dropping our ref while a batch still holds the arena frees 0 bytes now,
                // so do not consume `excess` budget.
                excess.has_more()
            };
            if drop_it {
                let last = self.texts.len() - 1;
                self.texts.swap(i, last);
                drop(pop(&mut self.texts));
            } else {
                i += 1;
            }
        }
        if self.texts.is_empty() && excess.takes(self.texts.capacity() * size_of::<Shared>()) {
            self.texts = AcVec::new_in(self.texts.allocator().clone());
        }
    }

    /// The place for the next texts.
    fn next(&mut self) -> KernelResult<Shared> {
        if let Some(free) = self.texts.iter_mut().position(Texts::clear) {
            let last = self.texts.len() - 1;
            self.texts.swap(free, last);
            if let Some(texts) = pop(&mut self.texts) {
                return Ok(texts);
            }
        }
        Texts::new(self.texts.allocator())
    }

    /// Takes texts that their operator does not need any more.
    fn keep(&mut self, texts: SharedTexts) -> KernelResult<()> {
        let limit = self.texts.allocator().query_limit();
        if limit.is_none_or(|limit| texts.arena().allocated() <= limit / LIMIT_PER_LEFT) {
            self.texts.push(texts.texts)?;
        }
        Ok(())
    }
}

impl SharedTexts {
    pub fn new(allocator: &QdbAllocator) -> KernelResult<Self> {
        Ok(Self::of(Texts::new(allocator)?))
    }

    fn of(texts: Shared) -> Self {
        Self { texts }
    }

    pub fn arena(&self) -> &Arena {
        // SAFETY: only `arena_mut` changes it, which borrows `self`.
        unsafe { &*self.texts.arena.get() }
    }

    /// The arena, to add texts to. It must not go, nor lose its texts: that is for
    /// [`SharedTexts::clear`].
    pub fn arena_mut(&mut self) -> &mut Arena {
        // SAFETY: as above, and the borrow of `self` is the only one.
        unsafe { &mut *self.texts.arena.get() }
    }

    /// Forgets the texts. They stay among the `left` ones when someone holds them, and the next
    /// ones go elsewhere.
    pub fn clear(&mut self, left: &mut LeftTexts) -> KernelResult<()> {
        if !Texts::clear(&mut self.texts) {
            let old = mem::replace(self, Self::of(left.next()?));
            left.keep(old)?;
        }
        Ok(())
    }

    /// Renews the arena in place when no batch holds it; otherwise swaps with a free arena from
    /// `left` (or detaches via [`Self::free`] when `excess` asks to shrink) so held texts are not
    /// carried into the next execution.
    pub fn detach_into(&mut self, left: &mut LeftTexts, excess: &mut Excess) {
        if let Some(own) = Arc::get_mut(&mut self.texts) {
            debug_assert_eq!(*own.counted.get_mut(), 0);
            own.arena.get_mut().renew(excess);
        } else if excess.has_more() {
            self.free();
        } else {
            let _ = self.clear(left);
        }
    }

    /// Forgets the texts, and frees their memory. When someone holds them, it goes with them, but
    /// for the case that no memory is left for another place: then it waits for
    /// [`SharedTexts::clear`].
    pub fn free(&mut self) {
        if let Some(own) = Arc::get_mut(&mut self.texts) {
            debug_assert_eq!(*own.counted.get_mut(), 0);
            let arena = own.arena.get_mut();
            *arena = arena.new_like();
        } else if let Ok(texts) = Texts::new(Arc::allocator(&self.texts)) {
            *self = Self::of(texts);
        }
    }

    /// Goes on with the texts that `copy` takes over: it gets the arena of those so far, and an
    /// empty one for the others.
    pub fn move_on(
        &mut self,
        left: &mut LeftTexts,
        copy: impl FnOnce(&Arena, &mut Arena) -> KernelResult<()>,
    ) -> KernelResult<()> {
        left.texts.reserve(1)?;
        let old = mem::replace(self, Self::of(left.next()?));
        if let Err(err) = copy(old.arena(), self.arena_mut()) {
            // Retain `old` unconditionally so any rows not yet rewritten into `self` cannot UAF.
            // `reserve(1)` above guarantees room without allocating.
            let _ = left.texts.push(old.texts);
            return Err(err);
        }
        left.keep(old)
    }

    /// Has the texts stay for as long as the caller keeps what this returns.
    pub fn hold(&self) -> HeldTexts {
        HeldTexts { texts: Arc::clone(&self.texts), counted: 0 }
    }

    /// As [`SharedTexts::hold`], for a caller that counts the memory that it keeps from going:
    /// returns the bytes of the arena, minus those that live holders already count.
    pub fn hold_counted(&mut self) -> (HeldTexts, usize) {
        let allocated = self.arena().allocated();
        let mut counted = 0;
        let _ = self
            .texts
            .counted
            .try_update(Ordering::AcqRel, Ordering::Acquire, |others| {
                let added = allocated.saturating_sub(others);
                counted = added;
                (added > 0).then_some(others + added)
            });
        (
            HeldTexts { texts: Arc::clone(&self.texts), counted },
            counted,
        )
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::allocator::TestAllocatorState;
    use std::collections::VecDeque;

    /// Adds a text and returns where it is.
    fn add(texts: &mut SharedTexts, text: &[u8]) -> *const [u8] {
        texts.arena_mut().store(text, 1).unwrap()
    }

    #[test]
    fn texts_stay_until_their_last_holder_goes() {
        let tas = TestAllocatorState::new();
        let mut texts = SharedTexts::new(&tas.allocator()).unwrap();
        let mut left = LeftTexts::new(&tas.allocator());
        let first = add(&mut texts, b"the first text");
        let holders = [texts.hold(), texts.hold()];
        // a holder does not keep the owner from adding more
        let second = add(&mut texts, b"another text");
        texts.clear(&mut left).unwrap();
        assert_eq!(texts.arena().taken(), 0);
        let third = add(&mut texts, b"a text of later rows");
        for holder in holders {
            // SAFETY: someone holds each of the texts.
            unsafe {
                assert_eq!(&*first, b"the first text");
                assert_eq!(&*second, b"another text");
                assert_eq!(&*third, b"a text of later rows");
            }
            std::thread::scope(|scope| scope.spawn(|| drop(holder)).join().unwrap());
        }
        drop((texts, left));
        assert_eq!(tas.rss_mem_used(), 0);
    }

    #[test]
    fn freed_texts_go_with_their_last_holder() {
        let tas = TestAllocatorState::new();
        let mut texts = SharedTexts::new(&tas.allocator()).unwrap();
        let empty = tas.rss_mem_used();
        for is_held in [false, true] {
            let text = add(&mut texts, &[7; 9_000]);
            let holder = is_held.then(|| texts.hold());
            texts.free();
            assert_eq!(texts.arena().allocated(), 0);
            if let Some(holder) = holder {
                // SAFETY: someone holds the text.
                assert_eq!(unsafe { &*text }, [7; 9_000]);
                drop(holder);
            }
            assert_eq!(tas.rss_mem_used(), empty);
        }
    }

    #[test]
    fn one_holder_counts_the_arena() {
        let tas = TestAllocatorState::new();
        let mut texts = SharedTexts::new(&tas.allocator()).unwrap();
        add(&mut texts, &[7; 9_000]);
        let allocated = texts.arena().allocated();
        assert!(allocated >= 9_000);
        let (first, counted) = texts.hold_counted();
        assert_eq!(counted, allocated);
        let (second, counted) = texts.hold_counted();
        assert_eq!(counted, 0);
        // the next one counts what the arena got since
        add(&mut texts, &[7; 90_000]);
        let (third, counted) = texts.hold_counted();
        assert_eq!(counted, texts.arena().allocated() - allocated);
        assert!(counted >= 90_000);
        drop((first, second, third));
        assert_eq!(texts.hold_counted().1, texts.arena().allocated());
    }

    #[test]
    fn hold_counted_resets_after_renew_clear_and_free() {
        let tas = TestAllocatorState::new();
        let mut texts = SharedTexts::new(&tas.allocator()).unwrap();
        let mut left = LeftTexts::new(&tas.allocator());
        add(&mut texts, &[7; 90_000]);
        let (first, counted) = texts.hold_counted();
        assert!(counted >= 90_000);
        drop(first);

        // Renewing shrinks the arena while exclusive; a later uncounted `hold()` followed by
        // `hold_counted()` must not underflow against the old `counted`.
        let mut excess = Excess::new(usize::MAX);
        texts.renew(&mut excess);
        assert_eq!(texts.arena().allocated(), 0);
        add(&mut texts, &[7; 1_000]);
        let small = texts.arena().allocated();
        let uncounted = texts.hold();
        let (second, counted) = texts.hold_counted();
        assert_eq!(counted, small);
        drop((uncounted, second));

        // Exclusive `free()` and `clear()` also reset `counted`.
        texts.free();
        add(&mut texts, &[7; 500]);
        let uncounted = texts.hold();
        let (third, counted) = texts.hold_counted();
        assert_eq!(counted, texts.arena().allocated());
        drop((uncounted, third));

        texts.clear(&mut left).unwrap();
        let uncounted = texts.hold();
        let (fourth, counted) = texts.hold_counted();
        assert_eq!(counted, texts.arena().allocated());
        drop((uncounted, fourth, texts, left));
        assert_eq!(tas.rss_mem_used(), 0);
    }

    #[test]
    fn hold_counted_recounts_after_sliding_window_drop() {
        let tas = TestAllocatorState::new();
        let mut texts = SharedTexts::new(&tas.allocator()).unwrap();
        add(&mut texts, &[7; 90_000]);
        let initial = texts.arena().allocated();
        assert!(initial >= 90_000);

        // Emit batch 1 and batch 2 while both remain live.
        let (b1, c1) = texts.hold_counted();
        assert_eq!(c1, initial);
        let (b2, c2) = texts.hold_counted();
        assert_eq!(c2, 0);

        // Dropping batch 1 while batch 2 still pins the arena frees batch 1's counted share,
        // so batch 3 must recount the full arena instead of reporting 0.
        let b1_clone = b1.clone();
        drop(b1);
        assert_eq!(texts.texts.counted.load(Ordering::Acquire), 0);
        let (b3, c3) = texts.hold_counted();
        assert_eq!(c3, initial);
        // Dropping a clone does not subtract a second time.
        drop(b1_clone);
        assert_eq!(texts.texts.counted.load(Ordering::Acquire), initial);

        // Grow the arena while b2 and b3 stay alive; b4 counts only the growth.
        add(&mut texts, &[9; 120_000]);
        let grown = texts.arena().allocated();
        assert!(grown > initial);
        let (b4, c4) = texts.hold_counted();
        assert_eq!(c4, grown - initial);

        // Drop b3 on another thread while b2 and b4 stay alive; b5 recounts b3's share.
        std::thread::scope(|scope| scope.spawn(|| drop(b3)).join().unwrap());
        assert_eq!(texts.texts.counted.load(Ordering::Acquire), c4);
        let (b5, c5) = texts.hold_counted();
        assert_eq!(c5, initial);
        assert_eq!(texts.texts.counted.load(Ordering::Acquire), grown);

        drop((b2, b4, b5));
        assert_eq!(texts.texts.counted.load(Ordering::Acquire), 0);
        drop(texts);
        assert_eq!(tas.rss_mem_used(), 0);
    }

    /// Texts of `bytes` bytes, which the test expects to find as they are.
    fn text(round: usize, bytes: usize) -> Vec<u8> {
        (0..bytes).map(|at| (round * 31 + at) as u8).collect()
    }

    /// An operator has the texts of rows that it keeps for longer, and those of its last rows.
    #[test]
    fn the_memory_of_texts_comes_back_from_their_holders() {
        const HOLDERS: usize = 3;
        let tas = TestAllocatorState::new();
        let new_texts = || SharedTexts::new(&tas.allocator()).unwrap();
        let (mut kept, mut last) = (new_texts(), new_texts());
        let mut left = LeftTexts::new(&tas.allocator());
        let mut held = VecDeque::new();
        let mut warm = 0;
        for round in 0..60 {
            if round % 3 == 0 {
                let old = text(round, 5_000);
                let copy = |_: &Arena, to: &mut Arena| to.store(&old, 1).map(|_| ());
                kept.move_on(&mut left, copy).unwrap();
            }
            last.clear(&mut left).unwrap();
            let own = [
                add(&mut kept, &text(round, 900)),
                add(&mut last, &text(round, 9_000)),
            ];
            held.push_back((round, own, kept.hold(), last.hold()));
            if held.len() > HOLDERS {
                held.pop_front();
            }
            for (round, [kept, last], ..) in &held {
                // SAFETY: someone holds the texts.
                unsafe {
                    assert_eq!(&**kept, text(*round, 900), "round {round}");
                    assert_eq!(&**last, text(*round, 9_000), "round {round}");
                }
            }
            if round == 20 {
                warm = tas.malloc_count();
            }
        }
        assert_eq!(tas.malloc_count(), warm);
        drop((kept, last, left, held));
        assert_eq!(tas.rss_mem_used(), 0);
    }

    #[test]
    fn texts_that_nobody_holds_give_their_memory_to_the_next_ones() {
        let tas = TestAllocatorState::new();
        let mut texts = SharedTexts::new(&tas.allocator()).unwrap();
        let mut left = LeftTexts::new(&tas.allocator());
        let first = add(&mut texts, b"the first text");
        drop(texts.hold());
        let allocated = tas.malloc_count();
        texts.clear(&mut left).unwrap();
        assert_eq!(
            add(&mut texts, b"the second text") as *const u8,
            first as *const u8
        );
        assert_eq!(tas.malloc_count(), allocated);
    }

    /// The memory of long texts, once some batch held them, is there for the rest of a query
    /// with little of it.
    #[test]
    fn a_query_with_a_limit_keeps_no_memory_for_long_texts() {
        for (limit, is_kept) in [
            (None, true),
            (Some(4 << 20), true),
            (Some(256 << 10), false),
        ] {
            let tas = TestAllocatorState::new().with_memory_tracker();
            if let Some(limit) = limit {
                tas.set_tracker_limit(limit);
            }
            let mut texts = SharedTexts::new(&tas.allocator()).unwrap();
            let mut left = LeftTexts::new(&tas.allocator());
            add(&mut texts, &text(0, 20_000));
            let holder = texts.hold();
            texts.clear(&mut left).unwrap();
            assert!(tas.rss_mem_used() > 20_000);
            drop(holder);
            assert_eq!(tas.rss_mem_used() > 20_000, is_kept, "a limit of {limit:?}");
        }
    }

    #[test]
    fn move_on_retains_old_arena_on_copy_error_without_uaf() {
        let tas = TestAllocatorState::new().with_memory_tracker();
        let mut texts = SharedTexts::new(&tas.allocator()).unwrap();
        let mut left = LeftTexts::new(&tas.allocator());
        let p0 = add(&mut texts, b"first-row-still-in-old-arena");
        let p1 = add(&mut texts, b"second-row-still-in-old-arena");

        // Fail inside `copy` after copying the first row; `old` must stay alive in `left`.
        let err = texts
            .move_on(&mut left, |_, to| {
                // SAFETY: `p0` lives in `old`.
                let _ = to.store(unsafe { &*p0 }, 1)?;
                Err(crate::kernel::error::KernelError::out_of_memory())
            })
            .unwrap_err();
        assert!(err.is_out_of_memory());
        // SAFETY: `old` is retained in `left`, so `p1` must still be readable without UAF.
        assert_eq!(unsafe { &*p1 }, b"second-row-still-in-old-arena");
        drop((texts, left));
        assert_eq!(tas.rss_mem_used(), 0);
    }
}
