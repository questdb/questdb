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

//! The number of elements in the union of large sets, which any number of threads count in
//! parts.
//!
//! The merge of two states adds the elements of one set to the other, on one thread. Where
//! each driver found millions of values for one group, that would take longer than all else.
//! So a merge only lists such sets in a [`Union`], which waits in the heap until the tasks of
//! a round of the GROUP BY count it:
//!
//! * Of the sets with a byte for each number, a task takes a range, ORs that of all sets, and
//!   counts what is set.
//! * Of the tables, a task takes the elements whose hashes agree in a few bits. They are the
//!   highest ones by which the smallest table searches, so in each table those elements are in
//!   a few ranges of slots, and the task reads no others. It counts them with a table of its
//!   own that fits in the L2 cache.
//! * Where a group has sets of both kinds, a round before that sets the byte of each number in
//!   a table that the largest set with bytes has one for. The tasks for the tables then leave
//!   those numbers out.

use crate::allocator::AcVec;
use crate::kernel::agg::heap::Heap;
use crate::kernel::agg::sets::{pack, Block, Set, Slot, AHEAD};
use crate::kernel::error::{KernelError, KernelResult};
use crate::kernel::prefetch::prefetch_read;
use crate::kernel::simd::{dispatch, Simd as IsaSimd, SimdTask, Tier};
use std::cell::UnsafeCell;
use std::ptr::NonNull;
use std::simd::num::SimdUint;
use std::simd::Simd;
use std::sync::atomic::{AtomicU8, AtomicUsize, Ordering};

/// The elements from which on a set waits for the others of its group. One thread adds fewer
/// to another set in about the time that a round takes to begin.
const LARGE: usize = 1 << 12;
const LARGE_BYTES: usize = 1 << 16;

/// Target L2-hot scratch table size per slot task, and minimum slot tasks so all workers stay
/// busy on multi-driver merges.
const TARGET_SCRATCH_BYTES: usize = 1 << 18;
const MIN_SLOT_TASKS: usize = 16;
/// Maximum parallel partition tasks for element-retaining unions (`string_distinct_agg` and
/// `mode`), keeping per-union output metadata compact and k-way merge L1-resident.
pub const MAX_PART_TASKS: usize = 64;
const PART_SLOTS: usize = 1 << 16;
const PART_BYTES: usize = 1 << 18;

/// The least slots of a table that a task reads one after another, a multiple of every bucket.
const MIN_RANGE: usize = 1 << 6;
/// Minimum table capacity pushed directly into `Collect`/`Mode` unions so `min_slots / MIN_RANGE`
/// never degrades below `MAX_PART_TASKS`.
const MIN_UNION_TABLE_CAP: usize = MIN_RANGE * MAX_PART_TASKS;

/// A merge that is too large for one thread.
trait LargeMerge: Send + Sync {
    fn plan(&mut self) -> usize;
    fn run(&self, tier: Tier, task: usize, memory: &mut AcVec<u64>) -> KernelResult<()>;
}

/// A merge that waits for tasks, in the heap that has it.
#[derive(Copy, Clone)]
pub struct Waiting(NonNull<dyn LargeMerge>);

// SAFETY: a merge goes between threads, and the methods say which calls may overlap.
unsafe impl Send for Waiting {}
// SAFETY: as above.
unsafe impl Sync for Waiting {}

impl Waiting {
    /// Plans the next tasks and returns their number, or 0 once the state has its result.
    ///
    /// # Safety
    /// The heap did not clear since it had the merge, and all tasks of the last round ended.
    pub unsafe fn plan(mut self) -> usize {
        // SAFETY: forwarded to the caller.
        unsafe { self.0.as_mut() }.plan()
    }

    /// Runs the task `task` of the round. Any threads may, each task once. What `memory` holds
    /// is of no use before and afterwards.
    ///
    /// # Safety
    /// The heap did not clear since it had the merge.
    pub unsafe fn run(self, tier: Tier, task: usize, memory: &mut AcVec<u64>) -> KernelResult<()> {
        // SAFETY: forwarded to the caller.
        unsafe { self.0.as_ref() }.run(tier, task, memory)
    }

    /// Drops the deferred merge in place so any `QdbAllocator`-backed buffers it owns are freed
    /// before its owning [`Heap`] clears or drops.
    ///
    /// # Safety
    /// Called at most once per `Waiting`, after all `plan`/`run` calls have completed and while
    /// the owning `Heap`'s memory backing the merge is still live.
    pub unsafe fn drop_in_place(self) {
        // SAFETY: forwarded to the caller.
        unsafe { std::ptr::drop_in_place(self.0.as_ptr()) };
    }
}

/// Whether a set waits for the others.
fn is_large<S: Slot>(set: Set<S>) -> bool {
    match set.has_bytes() {
        true => flags_of(set).len() >= LARGE_BYTES,
        false => set.count >= LARGE,
    }
}

/// The bytes of a set that has them.
fn flags_of<'a, S: Slot>(set: Set<S>) -> &'a [u8] {
    let bytes = set.bytes();
    // SAFETY: all of them are written, and nobody changes them while tasks read them.
    unsafe { std::slice::from_raw_parts(bytes.values(), bytes.capacity()) }
}

/// One parallel partition's merged, token-sorted elements and summary metadata.
/// Padded to at least a 64-byte cache line (with 8-byte alignment for [`Heap::allocate`]) so
/// worker threads writing disjoint partitions never false-share.
#[repr(C)]
pub struct PartElements<S> {
    pub items: AcVec<S>,
    pub total_bytes: usize,
    pub all_ascii: bool,
    _pad: [u64; 2],
}

impl<S> PartElements<S> {
    fn new(allocator: &crate::allocator::QdbAllocator) -> Self {
        Self {
            items: AcVec::new_in(allocator.clone()),
            total_bytes: 0,
            all_ascii: true,
            _pad: [0; 2],
        }
    }
}

/// One parallel partition's `mode()` summary from Round 1.
/// Padded to at least a 64-byte cache line with 8-byte alignment.
#[derive(Copy, Clone)]
#[repr(C)]
struct PartSummary<S> {
    winner: S,
    count: usize,
    most: i64,
    has_tie: bool,
    _pad: [u64; 2],
}

impl<S: Slot> PartSummary<S> {
    const EMPTY: Self = Self {
        winner: S::FREE,
        count: 0,
        most: 0,
        has_tie: false,
        _pad: [0; 2],
    };
}

/// Read-only view over finalized per-partition sorted runs produced by a parallel [`Union`].
#[derive(Copy, Clone)]
pub struct PartRuns<'a, S> {
    parts: &'a [UnsafeCell<PartElements<S>>],
}

impl<'a, S> PartRuns<'a, S> {
    #[inline(always)]
    pub fn part(&self, index: usize) -> Option<&'a PartElements<S>> {
        // SAFETY: `PartRuns` is only constructed after `Stage::Counted` when all parallel tasks
        // have finished and no writer exists.
        self.parts.get(index).map(|cell| unsafe { &*cell.get() })
    }

    #[inline(always)]
    pub fn iter(&self) -> impl ExactSizeIterator<Item = &'a PartElements<S>> + 'a {
        // SAFETY: as in `part`.
        self.parts.iter().map(|cell| unsafe { &*cell.get() })
    }
}

/// Finalized result of a parallel `mode()` [`Union`].
pub enum ModeUnionResult<'a, S> {
    /// Resolved in one parallel round (unique winner, `Ties::FirstRow`, or empty).
    Winner(Option<&'a S>),
    /// Tied for `most` under legacy map order: `runs` holds `<= MAX_PART_TASKS` partitions,
    /// each already sorted ascending by first-row token.
    Tied { most: i64, runs: PartRuns<'a, S> },
}

/// What a [`Union`] computes across its deferred source sets.
enum Goal<S> {
    /// `count_distinct`: counts distinct elements across byte sets and hash tables.
    Count { count: AtomicUsize },
    /// `string_distinct_agg`: merges elements with [`Slot::combine`] and retains per-partition
    /// token-sorted [`AcVec`] runs.
    Collect {
        parts: NonNull<[UnsafeCell<PartElements<S>>; MAX_PART_TASKS]>,
        sort_key: fn(&S) -> i64,
        byte_len: fn(&S) -> usize,
        is_ascii: fn(&S) -> bool,
        active_parts: usize,
    },
    /// `mode`: merges tallies in Round 1 to find per-partition winners; only runs Round 2 to
    /// materialize sorted elements when there is a true tie requiring legacy `MapOrder`.
    Mode {
        tie_by_first: bool,
        tally_of: fn(&S) -> (i64, i64),
        summaries: NonNull<[UnsafeCell<PartSummary<S>>; MAX_PART_TASKS]>,
        parts: NonNull<[UnsafeCell<PartElements<S>>; MAX_PART_TASKS]>,
        winner: Option<S>,
        tied: Option<(i64, usize)>,
        active_parts: usize,
    },
}

impl<S> Drop for Goal<S> {
    fn drop(&mut self) {
        match self {
            Goal::Count { .. } => {}
            Goal::Collect { parts, .. } | Goal::Mode { parts, .. } => {
                // SAFETY: `parts` was allocated and initialized in the same `Heap` as its owning
                // `Union` (or dropped on early OOM in `Union::begin`), and the `Heap` stays live
                // until `Goal::drop` completes.
                unsafe { std::ptr::drop_in_place(parts.as_ptr()) };
            }
        }
    }
}

/// The sets of a group that wait for their union. The heap has them, and the list.
pub struct Union<S> {
    sets: Block<Set<S>>,
    len: usize,
    /// Small sets (`table.capacity() < MIN_UNION_TABLE_CAP`) absorbed into an active `Collect` or
    /// `Mode` union, keeping `min_slots` large and avoiding giant single-threaded rehashes.
    small: Set<S>,
    seed: u64,
    stage: Stage,
    goal: Goal<S>,
}

// SAFETY: During `Collecting`, only the merging thread mutates `Union`. During `plan`, only the
// coordinator thread holds `&mut self`. During `run`, workers only read immutable fields (`sets`,
// `small`, `seed`, `stage`) and write strictly disjoint `task` indices in `summaries`/`parts` or
// atomically add to `count`.
unsafe impl<S: Send + Sync> Send for Union<S> {}
unsafe impl<S: Send + Sync> Sync for Union<S> {}

#[derive(Copy, Clone, PartialEq, Eq)]
enum Stage {
    /// Sets come.
    Collecting,
    /// Tasks set the bytes of the numbers in tables (`Goal::Count` mixed mode).
    Marking(Parts),
    /// Tasks count (`Goal::Count`), collect & sort (`Goal::Collect`), or reduce Round 1 (`Goal::Mode`).
    Counting(Parts),
    /// Round 2 of `Goal::Mode` on a legacy `MapOrder` tie: materialize & sort elements per part.
    ModeMaterialize(Parts),
    Counted,
}

/// What the tasks count. The sets with bytes come first, largest first; the tables follow,
/// largest by element count first so the first table inserts directly without duplicate checks.
#[derive(Copy, Clone, Default, PartialEq, Eq)]
struct Parts {
    /// The number of sets with bytes.
    numbered: usize,
    /// The most bytes of a set, and the tasks that count them.
    bytes: usize,
    byte_tasks: usize,
    /// The slots of the smallest table, how many a part has of them, the number of parts,
    /// and the expected initial element capacity per part.
    slots: usize,
    range: usize,
    slot_tasks: usize,
    initial_elements: usize,
}

impl Parts {
    /// The partition index `0..self.slot_tasks` that owns `hash`.
    #[inline(always)]
    fn part_of(&self, hash: u64) -> usize {
        ((hash as usize) >> self.range.trailing_zeros()) & (self.slot_tasks - 1)
    }

    /// The place where a search for `hash` begins in the table of a part: all hashes of the
    /// part have the bits in between.
    #[inline(always)]
    fn place(&self, hash: u64) -> u64 {
        let above = hash >> self.slots.trailing_zeros();
        above << self.range.trailing_zeros() | hash & (self.range as u64 - 1)
    }

    /// The places of up to [`AHEAD`] elements in `table`, the one of a part. Their buckets
    /// load meanwhile.
    #[inline(always)]
    fn places<S: Slot>(&self, elements: &[S], seed: u64, table: &Set<S>) -> [u64; AHEAD] {
        let mut places = [0; AHEAD];
        S::hash_all_seeded(elements, seed, &mut places);
        for place in &mut places[..elements.len().min(AHEAD)] {
            *place = self.place(*place);
            prefetch_read(table.bucket(*place));
        }
        places
    }
}

/// Allocates and initializes an array of `MAX_PART_TASKS` empty [`PartElements`] slots in `heap`.
fn alloc_parts<S>(
    heap: &mut Heap,
) -> KernelResult<NonNull<[UnsafeCell<PartElements<S>>; MAX_PART_TASKS]>> {
    const { assert!(align_of::<UnsafeCell<PartElements<S>>>() <= 8) };
    let allocator = heap.allocator().clone();
    let raw = heap.allocate(size_of::<[UnsafeCell<PartElements<S>>; MAX_PART_TASKS]>())?
        as *mut UnsafeCell<PartElements<S>>;
    let ptr = NonNull::new(raw as *mut [UnsafeCell<PartElements<S>>; MAX_PART_TASKS])
        .ok_or_else(|| KernelError::invalid("a block without an address"))?;
    for i in 0..MAX_PART_TASKS {
        // SAFETY: `raw` points to `MAX_PART_TASKS` 8-byte-aligned slots in `heap`.
        unsafe {
            raw.add(i)
                .write(UnsafeCell::new(PartElements::new(&allocator)))
        };
    }
    Ok(ptr)
}

/// Allocates and initializes an array of `MAX_PART_TASKS` empty [`PartSummary`] slots in `heap`.
fn alloc_summaries<S: Slot>(
    heap: &mut Heap,
) -> KernelResult<NonNull<[UnsafeCell<PartSummary<S>>; MAX_PART_TASKS]>> {
    const { assert!(align_of::<UnsafeCell<PartSummary<S>>>() <= 8) };
    let raw = heap.allocate(size_of::<[UnsafeCell<PartSummary<S>>; MAX_PART_TASKS]>())?
        as *mut UnsafeCell<PartSummary<S>>;
    let ptr = NonNull::new(raw as *mut [UnsafeCell<PartSummary<S>>; MAX_PART_TASKS])
        .ok_or_else(|| KernelError::invalid("a block without an address"))?;
    for i in 0..MAX_PART_TASKS {
        // SAFETY: `raw` points to `MAX_PART_TASKS` 8-byte-aligned slots in `heap`.
        unsafe { raw.add(i).write(UnsafeCell::new(PartSummary::EMPTY)) };
    }
    Ok(ptr)
}

impl<S: Slot> Union<S> {
    /// The merge of two sets when it is one for tasks (`count_distinct`), else `None`.
    #[inline]
    pub fn of(set: Set<S>, other: Set<S>, heap: &mut Heap) -> KernelResult<Option<Set<S>>> {
        if heap.waiting.is_none() || heap.reown_on_merge || set.is_counted() || other.is_counted() {
            if set.union().is_some() || other.union().is_some() {
                return Err(KernelError::invalid(
                    "cannot merge deferred union without waiting queue",
                ));
            }
            return Ok(None);
        }
        let (into, from) = match other.union() {
            Some(_) => (other, set),
            None => (set, other),
        };
        if into.union().is_none() && !(is_large(into) && is_large(from)) {
            return Ok(None);
        }
        Self::join_with(
            into,
            from,
            |_| Ok(Goal::Count { count: AtomicUsize::new(0) }),
            heap,
        )
        .map(Some)
    }

    /// Deferred parallel union that combines duplicate elements via [`Slot::combine`] and retains
    /// per-partition sorted element runs (used by `string_distinct_agg`).
    #[inline]
    pub fn of_collected(
        set: Set<S>,
        other: Set<S>,
        sort_key: fn(&S) -> i64,
        byte_len: fn(&S) -> usize,
        is_ascii: fn(&S) -> bool,
        heap: &mut Heap,
    ) -> KernelResult<Option<Set<S>>> {
        if heap.waiting.is_none() || heap.reown_on_merge || set.is_counted() || other.is_counted() {
            if set.union().is_some() || other.union().is_some() {
                return Err(KernelError::invalid(
                    "cannot merge deferred union without waiting queue",
                ));
            }
            return Ok(None);
        }
        if other.count == 0 {
            return Ok(set.union().map(|_| set));
        }
        if set.count == 0 {
            return Ok(other.union().map(|_| other));
        }
        let (into, from) = match other.union() {
            Some(_) => (other, set),
            None => (set, other),
        };
        if into.union().is_none() && !(into.count >= LARGE && from.count >= LARGE) {
            return Ok(None);
        }
        Self::join_with(
            into,
            from,
            |heap| {
                let parts = alloc_parts::<S>(heap)?;
                Ok(Goal::Collect {
                    parts,
                    sort_key,
                    byte_len,
                    is_ascii,
                    active_parts: 0,
                })
            },
            heap,
        )
        .map(Some)
    }

    /// Deferred parallel union for `mode()`, merging frequency tables across parallel partitions
    /// when both sources hold at least `threshold` distinct elements (or one is already a union).
    #[inline]
    pub fn of_mode(
        set: Set<S>,
        other: Set<S>,
        tie_by_first: bool,
        tally_of: fn(&S) -> (i64, i64),
        threshold: usize,
        heap: &mut Heap,
    ) -> KernelResult<Option<Set<S>>> {
        if heap.waiting.is_none() || heap.reown_on_merge || set.is_counted() || other.is_counted() {
            if set.union().is_some() || other.union().is_some() {
                return Err(KernelError::invalid(
                    "cannot merge deferred union without waiting queue",
                ));
            }
            return Ok(None);
        }
        if other.count == 0 {
            return Ok(set.union().map(|_| set));
        }
        if set.count == 0 {
            return Ok(other.union().map(|_| other));
        }
        let (into, from) = match other.union() {
            Some(_) => (other, set),
            None => (set, other),
        };
        if into.union().is_none() && !(into.count >= threshold && from.count >= threshold) {
            return Ok(None);
        }
        Self::join_with(
            into,
            from,
            |heap| {
                let summaries = alloc_summaries::<S>(heap)?;
                let parts = alloc_parts::<S>(heap)?;
                Ok(Goal::Mode {
                    tie_by_first,
                    tally_of,
                    summaries,
                    parts,
                    winner: None,
                    tied: None,
                    active_parts: 0,
                })
            },
            heap,
        )
        .map(Some)
    }

    #[cold]
    fn join_with(
        into: Set<S>,
        from: Set<S>,
        make_goal: impl FnOnce(&mut Heap) -> KernelResult<Goal<S>>,
        heap: &mut Heap,
    ) -> KernelResult<Set<S>> {
        let result = match into.union() {
            Some(_) => into,
            None => Self::begin(into, make_goal(heap)?, heap)?,
        };
        let Some(union_ptr) = result.union() else {
            return Err(KernelError::invalid("a set without its union"));
        };
        // SAFETY: only the thread that merges knows the union until its first round.
        let union = unsafe { &mut *union_ptr.as_ptr() };
        let is_count = matches!(union.goal, Goal::Count { .. });
        match from.union() {
            Some(other_ptr) => {
                if other_ptr == union_ptr {
                    return Err(KernelError::invalid("cannot merge a union into itself"));
                }
                if union.stage != Stage::Collecting {
                    return Err(KernelError::invalid("cannot merge into a finalized union"));
                }
                // SAFETY: only the thread that merges knows both unions until the first round,
                // and `other_ptr != union_ptr`.
                let other = unsafe { &mut *other_ptr.as_ptr() };
                if other.stage != Stage::Collecting {
                    return Err(KernelError::invalid("cannot merge a finalized union"));
                }
                let count = other.len;
                if count > 0 {
                    union.sets = union.sets.with_room(union.len + count, heap)?;
                    // SAFETY: `count > 0` implies `other.sets` is non-null, `union.sets` has room
                    // for `union.len + count` sets, and both blocks are distinct.
                    unsafe {
                        std::ptr::copy_nonoverlapping(
                            other.sets.values(),
                            union.sets.values().add(union.len),
                            count,
                        );
                    }
                    union.len += count;
                }
                // Disarm `other` before merging `other.small` so an OOM in `add_small` cannot
                // leave `other` armed with sets already copied into `union`.
                let other_small = other.small;
                other.small = Set::EMPTY;
                other.len = 0;
                other.stage = Stage::Counted;
                if other_small.count > 0 {
                    union.add_small(other_small, heap)?;
                }
            }
            None if is_count => {
                if is_large(from) {
                    union.push(from, heap)?;
                } else if let Some(last) = union.sets_mut().last_mut() {
                    *last = last.merge(from, heap)?;
                }
            }
            None => {
                if !from.has_bytes() && from.table.capacity() >= MIN_UNION_TABLE_CAP {
                    union.push(from, heap)?;
                } else if from.count > 0 {
                    union.add_small(from, heap)?;
                }
            }
        }
        Ok(result)
    }

    /// Merges a small set (`table.capacity() < MIN_UNION_TABLE_CAP`) into `self.small`, promoting
    /// it into `self.sets` once its capacity reaches `MIN_UNION_TABLE_CAP`.
    fn add_small(&mut self, from: Set<S>, heap: &mut Heap) -> KernelResult<()> {
        if from.count == 0 {
            return Ok(());
        }
        self.small = self.small.merge(from, heap)?;
        if !self.small.has_bytes() && self.small.table.capacity() >= MIN_UNION_TABLE_CAP {
            let promoted = self.small;
            self.small = Set::EMPTY;
            self.push(promoted, heap)?;
        }
        Ok(())
    }

    /// The set that stands for the union of `set` with others.
    fn begin(set: Set<S>, goal: Goal<S>, heap: &mut Heap) -> KernelResult<Set<S>> {
        const { assert!(align_of::<Self>() <= 8) };
        let address = heap.allocate(size_of::<Self>())? as *mut Self;
        let union = NonNull::new(address)
            .ok_or_else(|| KernelError::invalid("a block without an address"))?;
        let empty = Self {
            sets: Block::NONE,
            len: 0,
            small: Set::EMPTY,
            seed: heap.hash_seed(),
            stage: Stage::Collecting,
            goal,
        };
        // SAFETY: the block has room for the union, at an address that is a multiple of 8.
        unsafe { union.write(empty) };
        // SAFETY: as above, and nobody else knows it.
        if let Err(err) = unsafe { &mut *address }.push(set, heap) {
            // SAFETY: initialized above and not registered in `heap.waiting` yet.
            unsafe { std::ptr::drop_in_place(address) };
            return Err(err);
        }
        if let Some(waiting) = &mut heap.waiting {
            if let Err(err) = waiting.push(Waiting(union)) {
                // SAFETY: initialized above and not registered in `heap.waiting` yet.
                unsafe { std::ptr::drop_in_place(address) };
                return Err(err.into());
            }
        }
        Ok(Set::of_union(union))
    }

    fn push(&mut self, set: Set<S>, heap: &mut Heap) -> KernelResult<()> {
        self.sets = self.sets.with_room(self.len + 1, heap)?;
        // SAFETY: the block has room for one more.
        unsafe { self.sets.values().add(self.len).write(set) };
        self.len += 1;
        Ok(())
    }

    fn sets(&self) -> &[Set<S>] {
        // SAFETY: the block has as many sets.
        unsafe { std::slice::from_raw_parts(self.sets.values(), self.len) }
    }

    fn sets_mut(&mut self) -> &mut [Set<S>] {
        // SAFETY: as above, and the union has the block.
        unsafe { std::slice::from_raw_parts_mut(self.sets.values(), self.len) }
    }

    /// The number of elements, once the tasks counted them (`Goal::Count`).
    pub fn elements(&self) -> Option<usize> {
        if self.stage != Stage::Counted {
            return None;
        }
        match &self.goal {
            Goal::Count { count } => Some(count.load(Ordering::Relaxed)),
            _ => None,
        }
    }

    /// Finalized per-partition sorted element runs (`Goal::Collect`).
    pub fn collected_runs(&self) -> Option<PartRuns<'_, S>> {
        if self.stage != Stage::Counted {
            return None;
        }
        match &self.goal {
            Goal::Collect { parts, active_parts, .. } => {
                // SAFETY: `parts` lives in the same heap as `self` and `active_parts <= MAX_PART_TASKS`.
                let slice = unsafe { &parts.as_ref()[..*active_parts] };
                Some(PartRuns { parts: slice })
            }
            _ => None,
        }
    }

    /// Finalized result for `mode()` (`Goal::Mode`).
    pub fn mode_result(&self) -> Option<ModeUnionResult<'_, S>> {
        if self.stage != Stage::Counted {
            return None;
        }
        match &self.goal {
            Goal::Mode { winner, tied, parts, active_parts, .. } => match *tied {
                None => Some(ModeUnionResult::Winner(winner.as_ref())),
                Some((most, _)) => {
                    // SAFETY: `parts` lives in the same heap as `self` and `active_parts <= MAX_PART_TASKS`.
                    let slice = unsafe { &parts.as_ref()[..*active_parts] };
                    Some(ModeUnionResult::Tied { most, runs: PartRuns { parts: slice } })
                }
            },
            _ => None,
        }
    }

    /// Estimated remaining work for `Mode::prepare_finish_step`: `0` when already resolved to a
    /// winner, or `total_count` when legacy `MapOrder` tie-breaking must run.
    pub fn mode_finish_work(&self) -> Option<usize> {
        if self.stage != Stage::Counted {
            return None;
        }
        match &self.goal {
            Goal::Mode { tied, .. } => Some(tied.map_or(0, |(_, total)| total)),
            _ => None,
        }
    }

    fn parts(&mut self) -> Parts {
        let is_count = matches!(self.goal, Goal::Count { .. });
        let sets = self.sets_mut();
        sets.sort_unstable_by_key(|set| match set.has_bytes() {
            true => (0, usize::MAX - flags_of(*set).len()),
            false => (1, usize::MAX - set.elements()),
        });
        let numbered = sets.partition_point(|set| set.has_bytes());
        let (with_bytes, tables) = sets.split_at(numbered);
        let mut parts = Parts { numbered, ..Parts::default() };
        if let Some(largest) = with_bytes.first() {
            parts.bytes = flags_of(*largest).len();
            parts.byte_tasks = parts.bytes.div_ceil(PART_BYTES);
        }
        if let Some(min_slots) = tables.iter().map(|table| table.slots().len()).min() {
            let elements: usize = tables.iter().map(|table| table.elements()).sum();
            let max_single = tables.first().map_or(0, |t| t.elements());
            parts.slots = min_slots;
            let most = (parts.slots / MIN_RANGE).max(1);
            let part_elements = (TARGET_SCRATCH_BYTES / size_of::<S>() / 2).clamp(2_048, 16_384);
            let tasks = elements
                .div_ceil(part_elements)
                .max(MIN_SLOT_TASKS)
                .next_power_of_two();
            parts.slot_tasks = if is_count {
                tasks.min(most)
            } else {
                tasks.min(most).min(MAX_PART_TASKS)
            };
            parts.range = parts.slots / parts.slot_tasks;
            // Size initial scratch table from the largest single source table (stays L2-hot when
            // drivers share overlapping keys, and grows via `grow_scratch_table` if disjoint).
            let base = max_single.div_ceil(parts.slot_tasks);
            let sum_per_part = elements.div_ceil(parts.slot_tasks);
            parts.initial_elements = (base + base / 2 + 32).min(sum_per_part + 32);
        }
        parts
    }

    fn tables(&self, parts: Parts) -> impl Iterator<Item = &[S]> + Clone {
        self.sets()
            .iter()
            .skip(parts.numbered)
            .map(|set| set.slots())
    }

    /// Sets the bytes of the numbers in the part `task` of the slots of all tables.
    fn mark(&self, parts: Parts, task: usize) -> KernelResult<()> {
        let mut slices = self
            .tables(parts)
            .flat_map(|table| table.chunks(PART_SLOTS));
        let (Some(slots), Some(largest)) = (slices.nth(task), self.sets().first()) else {
            return Err(no_task(task));
        };
        let flags = largest.bytes().values();
        for slot in slots {
            // a free slot has the place 0, whose byte is always set
            if slot.is_below(parts.bytes) {
                // SAFETY: the set has a byte at the place, and in this round all threads only
                // store the same value in its bytes.
                unsafe { AtomicU8::from_ptr(flags.add(slot.place())) }.store(1, Ordering::Relaxed);
            }
        }
        Ok(())
    }

    /// The number of elements in the part `task` of the bytes of all sets.
    #[inline(always)]
    fn count_bytes<I: IsaSimd>(&self, _simd: I, parts: Parts, task: usize) -> usize {
        let from = task * PART_BYTES;
        let to = (from + PART_BYTES).min(parts.bytes);
        let len = to.saturating_sub(from);
        let sets = &self.sets()[..parts.numbered];
        // 255 vectors of u8x64 (0/1 flags) never overflow a u8 lane.
        const CHUNK: usize = 255 * 64;
        let mut count = 0usize;
        for offset in (0..len).step_by(CHUNK) {
            let chunk_from = from + offset;
            let chunk_len = (len - offset).min(CHUNK);
            // `sets` is sorted by byte length descending, so drop already-exhausted sets.
            let mut active = sets.len();
            while active > 0 && flags_of(sets[active - 1]).len() <= chunk_from {
                active -= 1;
            }
            let active_sets = &sets[..active];
            let vectors = chunk_len / 64;
            let mut acc = Simd::<u8, 64>::splat(0);
            for vector in 0..vectors {
                let at = chunk_from + vector * 64;
                let mut combined = Simd::<u8, 64>::splat(0);
                for &set in active_sets {
                    let flags = flags_of(set);
                    if at + 64 <= flags.len() {
                        // SAFETY: `at + 64 <= flags.len()`.
                        let chunk = unsafe { *(flags.as_ptr().add(at) as *const [u8; 64]) };
                        combined |= Simd::from_array(chunk);
                    } else if at < flags.len() {
                        let mut tail = [0u8; 64];
                        let rest = &flags[at..];
                        tail[..rest.len()].copy_from_slice(rest);
                        combined |= Simd::from_array(tail);
                    }
                }
                acc += combined;
            }
            count += acc.cast::<u16>().reduce_sum() as usize;
            let tail_start = chunk_from + vectors * 64;
            for at in tail_start..chunk_from + chunk_len {
                let mut flag = 0u8;
                for &set in active_sets {
                    if let Some(&byte) = flags_of(set).get(at) {
                        flag |= byte;
                    }
                }
                count += flag as usize;
            }
        }
        // the first byte is that of no number, and always set
        count - (task == 0) as usize
    }

    /// The number of elements in the part `part` of all tables, but for the numbers that have
    /// a byte. Runs in a single pass with batched prefetching and SIMD bucket hit checks.
    #[inline(always)]
    fn count_slots(
        &self,
        parts: Parts,
        part: usize,
        memory: &mut AcVec<u64>,
    ) -> KernelResult<usize> {
        if parts.bytes == 0 {
            self.count_slots_with::<false>(parts, part, memory)
        } else {
            self.count_slots_with::<true>(parts, part, memory)
        }
    }

    #[inline(always)]
    fn count_slots_with<const HAS_BYTES: bool>(
        &self,
        parts: Parts,
        part: usize,
        memory: &mut AcVec<u64>,
    ) -> KernelResult<usize> {
        let mut table = empty_table::<S>(parts.initial_elements, memory)?;
        let mut tables = self.tables(parts);
        let seed = self.seed;
        // The first table is the largest, and every element yielded from it is already distinct,
        // so it inserts directly via `find_free` without any equality comparisons.
        if let Some(first) = tables.next() {
            each_of_part_in_table::<S, HAS_BYTES>(
                first,
                parts,
                part,
                seed,
                #[inline(always)]
                |batch| {
                    if table.is_full(batch.len()) {
                        grow_scratch_table(&mut table, parts, seed, batch.len(), memory)?;
                    }
                    let places = parts.places(batch, seed, &table);
                    for (slot, &place) in batch.iter().zip(&places) {
                        // SAFETY: `table` has room for `batch.len()` distinct elements.
                        unsafe { *table.find_free(place) = *slot };
                    }
                    table.count += batch.len();
                    Ok(())
                },
            )?;
        }
        for src in tables {
            each_of_part_in_table::<S, HAS_BYTES>(
                src,
                parts,
                part,
                seed,
                #[inline(always)]
                |batch| {
                    if table.is_full(batch.len()) {
                        grow_scratch_table(&mut table, parts, seed, batch.len(), memory)?;
                    }
                    let places = parts.places(batch, seed, &table);
                    for (slot, &place) in batch.iter().zip(&places) {
                        if S::BUCKET > 1 {
                            // SAFETY: `table.bucket(place)` points to `S::BUCKET` initialized slots.
                            let bucket = unsafe {
                                std::slice::from_raw_parts(table.bucket(place), S::BUCKET)
                            };
                            if slot.is_in(bucket) {
                                continue;
                            }
                        }
                        // SAFETY: `table` has room for `batch.len()` more elements.
                        let target = unsafe { &mut *table.find(slot, place) };
                        if target.is_free() {
                            *target = *slot;
                            table.count += 1;
                        }
                    }
                    Ok(())
                },
            )?;
        }
        Ok(table.count)
    }

    /// Pure SIMD pass: merges partition `part` of all large tables into an L2-hot scratch table
    /// inside `memory`, combining duplicate keys via [`Slot::combine`]. Runs inside
    /// [`MergePartTablesTask`].
    #[inline(always)]
    fn merge_part_tables(
        &self,
        parts: Parts,
        part: usize,
        memory: &mut AcVec<u64>,
    ) -> KernelResult<Set<S>> {
        let mut table = empty_table::<S>(parts.initial_elements, memory)?;
        let mut tables = self.tables(parts);
        let seed = self.seed;
        if let Some(first) = tables.next() {
            each_of_part_in_table::<S, false>(
                first,
                parts,
                part,
                seed,
                #[inline(always)]
                |batch| {
                    if table.is_full(batch.len()) {
                        grow_scratch_table(&mut table, parts, seed, batch.len(), memory)?;
                    }
                    let places = parts.places(batch, seed, &table);
                    for (slot, &place) in batch.iter().zip(&places) {
                        // SAFETY: `table` has room for `batch.len()` distinct elements.
                        unsafe { *table.find_free(place) = *slot };
                    }
                    table.count += batch.len();
                    Ok(())
                },
            )?;
        }
        for src in tables {
            each_of_part_in_table::<S, false>(
                src,
                parts,
                part,
                seed,
                #[inline(always)]
                |batch| {
                    if table.is_full(batch.len()) {
                        grow_scratch_table(&mut table, parts, seed, batch.len(), memory)?;
                    }
                    let places = parts.places(batch, seed, &table);
                    for (slot, &place) in batch.iter().zip(&places) {
                        // SAFETY: `table` has room for `batch.len()` more elements.
                        let target = unsafe { &mut *table.find(slot, place) };
                        if target.is_free() {
                            *target = *slot;
                            table.count += 1;
                        } else {
                            target.combine(slot);
                        }
                    }
                    Ok(())
                },
            )?;
        }
        Ok(table)
    }

    /// Merges partition `part` of all large tables (via dispatched SIMD) and any absorbed
    /// `self.small` elements (outside SIMD dispatch) into an L2-hot scratch table in `memory`.
    fn merge_part(
        &self,
        tier: Tier,
        parts: Parts,
        part: usize,
        memory: &mut AcVec<u64>,
    ) -> KernelResult<Set<S>> {
        let mut table = dispatch(
            tier,
            MergePartTablesTask { union: self, parts, part, memory },
        )?;
        if self.small.count > 0 {
            let seed = self.seed;
            self.small.for_each_element(|slot| {
                let hash = slot.hash_seeded(seed);
                if parts.part_of(hash) == part {
                    if table.is_full(1) {
                        grow_scratch_table(&mut table, parts, seed, 1, memory)?;
                    }
                    let place = parts.place(hash);
                    // SAFETY: `table` has room for at least one more element.
                    let target = unsafe { &mut *table.find(&slot, place) };
                    if target.is_free() {
                        *target = slot;
                        table.count += 1;
                    } else {
                        target.combine(&slot);
                    }
                }
                Ok(())
            })?;
        }
        Ok(table)
    }

    /// Merges partition `part`, compacts its distinct elements, computes byte/ASCII summaries,
    /// and sorts them ascending by `sort_key` in parallel.
    fn collect_part(
        &self,
        tier: Tier,
        parts: Parts,
        part: usize,
        memory: &mut AcVec<u64>,
    ) -> KernelResult<()> {
        let Goal::Collect { parts: out_parts, sort_key, byte_len, is_ascii, .. } = self.goal else {
            return Err(no_task(part));
        };
        if part >= parts.slot_tasks || part >= MAX_PART_TASKS {
            return Err(no_task(part));
        }
        let table = self.merge_part(tier, parts, part, memory)?;
        // SAFETY: each `part` task runs at most once per round, so `out_parts[part]` is unaliased.
        let out = unsafe { &mut *out_parts.as_ref()[part].get() };
        out.items.clear();
        out.items.reserve(table.count)?;
        let mut total_bytes = 0usize;
        let mut all_ascii = true;
        for slot in table.slots() {
            if !slot.is_free() {
                total_bytes += byte_len(slot);
                all_ascii &= is_ascii(slot);
                out.items.push(*slot)?;
            }
        }
        out.items.sort_unstable_by_key(sort_key);
        out.total_bytes = total_bytes;
        out.all_ascii = all_ascii;
        Ok(())
    }

    /// Round 1 of `Goal::Mode`: merges partition `part` and writes its max-frequency summary.
    fn mode_reduce_part(
        &self,
        tier: Tier,
        parts: Parts,
        part: usize,
        summaries: NonNull<[UnsafeCell<PartSummary<S>>; MAX_PART_TASKS]>,
        tally_of: fn(&S) -> (i64, i64),
        memory: &mut AcVec<u64>,
    ) -> KernelResult<()> {
        if part >= parts.slot_tasks || part >= MAX_PART_TASKS {
            return Err(no_task(part));
        }
        let table = self.merge_part(tier, parts, part, memory)?;
        let mut most = 0i64;
        let mut winner = S::FREE;
        let mut winner_first = i64::MAX;
        let mut has_tie = false;
        for slot in table.slots() {
            if !slot.is_free() {
                let (rows, first) = tally_of(slot);
                if rows > most {
                    most = rows;
                    winner = *slot;
                    winner_first = first;
                    has_tie = false;
                } else if rows == most && most > 0 {
                    has_tie = true;
                    if first < winner_first {
                        winner = *slot;
                        winner_first = first;
                    }
                }
            }
        }
        // SAFETY: each `part` task runs at most once per round, so `summaries[part]` is unaliased.
        unsafe {
            *summaries.as_ref()[part].get() = PartSummary {
                winner,
                count: table.count,
                most,
                has_tie,
                _pad: [0; 2],
            };
        }
        Ok(())
    }

    /// Round 2 of `Goal::Mode` (only on a true legacy `MapOrder` tie): materializes partition
    /// `part`'s merged elements sorted ascending by `first` row token.
    fn mode_materialize_part(
        &self,
        tier: Tier,
        parts: Parts,
        part: usize,
        out_parts: NonNull<[UnsafeCell<PartElements<S>>; MAX_PART_TASKS]>,
        tally_of: fn(&S) -> (i64, i64),
        memory: &mut AcVec<u64>,
    ) -> KernelResult<()> {
        if part >= parts.slot_tasks || part >= MAX_PART_TASKS {
            return Err(no_task(part));
        }
        let table = self.merge_part(tier, parts, part, memory)?;
        // SAFETY: each `part` task runs at most once per round, so `out_parts[part]` is unaliased.
        let out = unsafe { &mut *out_parts.as_ref()[part].get() };
        out.items.clear();
        out.items.reserve(table.count)?;
        for slot in table.slots() {
            if !slot.is_free() {
                out.items.push(*slot)?;
            }
        }
        out.items.sort_unstable_by_key(|slot| tally_of(slot).1);
        out.total_bytes = 0;
        out.all_ascii = false;
        Ok(())
    }
}

/// Calls `f` with up to [`AHEAD`] elements at a time of part `part` of `table`.
#[inline(always)]
fn each_of_part_in_table<S: Slot, const HAS_BYTES: bool>(
    table: &[S],
    parts: Parts,
    part: usize,
    seed: u64,
    mut f: impl FnMut(&[S]) -> KernelResult<()>,
) -> KernelResult<()> {
    let Parts { bytes, slots, range, .. } = parts;
    let mask = table.len() - 1;
    let mut batch = [S::FREE; AHEAD];
    if range >= table.len() {
        for own in table.chunks(AHEAD) {
            let count = pack(
                own,
                &mut batch,
                #[inline(always)]
                |slot| !slot.is_free() & (!HAS_BYTES || !slot.is_below(bytes)),
            );
            if count > 0 {
                f(&batch[..count])?;
            }
        }
        return Ok(());
    }
    let mut edge = [S::FREE; AHEAD];
    let mut edge_len = 0;
    for from in (part * range..table.len()).step_by(slots) {
        let is_home =
            |slot: &S| (slot.hash_seeded(seed) as usize).wrapping_sub(from) & mask < range;
        let own = table.get(from..from + range).unwrap_or_default();
        // up to its first free slot, a range may have elements from the one before it,
        // as the next ones may have some of this one
        let lead = own.iter().position(|slot| slot.is_free());
        let (lead, own) = own.split_at(lead.unwrap_or(own.len()));
        let next = (from + range..from + table.len()).map(|index| &table[index & mask]);
        let next = next.take_while(|slot| !slot.is_free());
        for slot in lead.iter().chain(next) {
            if is_home(slot) && (!HAS_BYTES || !slot.is_below(bytes)) {
                edge[edge_len] = *slot;
                edge_len += 1;
                if edge_len == AHEAD {
                    f(&edge)?;
                    edge_len = 0;
                }
            }
        }
        for own in own.chunks(AHEAD) {
            let count = pack(
                own,
                &mut batch,
                #[inline(always)]
                |slot| !slot.is_free() & (!HAS_BYTES || !slot.is_below(bytes)),
            );
            if count > 0 {
                f(&batch[..count])?;
            }
        }
    }
    if edge_len > 0 {
        f(&edge[..edge_len])?;
    }
    Ok(())
}

/// Grows a task's scratch table when hash skew exceeds its initial capacity.
#[cold]
#[inline(never)]
fn grow_scratch_table<S: Slot>(
    table: &mut Set<S>,
    parts: Parts,
    seed: u64,
    added: usize,
    memory: &mut AcVec<u64>,
) -> KernelResult<()> {
    let mut capacity = (table.table.capacity() * 2).max(S::BUCKET);
    while table.count + added >= S::limit(capacity) {
        capacity *= 2;
    }
    let words = (capacity * size_of::<S>()).div_ceil(size_of::<u64>());
    let mut next = AcVec::<u64>::new_in(memory.allocator().clone());
    next.reserve(words)?;
    let slots = next.as_mut_ptr() as *mut S;
    for index in 0..capacity {
        // SAFETY: `next` reserved room for `capacity` slots.
        unsafe { slots.add(index).write(S::FREE) };
    }
    let new_table = Set {
        count: table.count,
        table: Block::of(slots as u64, capacity),
    };
    for slot in table.iter() {
        // SAFETY: all existing slots in `table` are distinct and `new_table` has room.
        unsafe { *new_table.find_free(parts.place(slot.hash_seeded(seed))) = *slot };
    }
    *memory = next;
    *table = new_table;
    Ok(())
}

/// A table in `memory` without an element, for up to `elements` of them.
fn empty_table<S: Slot>(elements: usize, memory: &mut AcVec<u64>) -> KernelResult<Set<S>> {
    const { assert!(align_of::<S>() <= align_of::<u64>()) };
    let mut capacity = (elements + elements / 3 + 1)
        .next_power_of_two()
        .max(S::BUCKET);
    while elements >= S::limit(capacity) {
        capacity *= 2;
    }
    memory.clear();
    memory.reserve((capacity * size_of::<S>()).div_ceil(size_of::<u64>()))?;
    let slots = memory.as_mut_ptr() as *mut S;
    for index in 0..capacity {
        // SAFETY: the memory has room for as many slots.
        unsafe { slots.add(index).write(S::FREE) };
    }
    Ok(Set { count: 0, table: Block::of(slots as u64, capacity) })
}

#[cold]
fn no_task(task: usize) -> KernelError {
    KernelError::invalid(format!(
        "the union of the sets of a group has no task {task}"
    ))
}

/// A task of a union, compiled for the CPU's SIMD tier.
struct Count<'a, S> {
    union: &'a Union<S>,
    parts: Parts,
    task: usize,
    memory: &'a mut AcVec<u64>,
}

impl<S: Slot> SimdTask for Count<'_, S> {
    type Output = KernelResult<usize>;

    #[inline(always)]
    fn run<I: IsaSimd>(self, simd: I) -> KernelResult<usize> {
        let Self { union, parts, task, memory } = self;
        match task.checked_sub(parts.byte_tasks) {
            None => Ok(union.count_bytes(simd, parts, task)),
            Some(part) if part < parts.slot_tasks => union.count_slots(parts, part, memory),
            Some(_) => Err(no_task(task)),
        }
    }
}

/// Pure SIMD table-merge pass of a `Collect` or `Mode` union, compiled for the CPU's SIMD tier.
struct MergePartTablesTask<'a, S> {
    union: &'a Union<S>,
    parts: Parts,
    part: usize,
    memory: &'a mut AcVec<u64>,
}

impl<S: Slot> SimdTask for MergePartTablesTask<'_, S> {
    type Output = KernelResult<Set<S>>;

    #[inline(always)]
    fn run<I: IsaSimd>(self, _simd: I) -> KernelResult<Set<S>> {
        let Self { union, parts, part, memory } = self;
        union.merge_part_tables(parts, part, memory)
    }
}

impl<S: Slot> LargeMerge for Union<S> {
    fn plan(&mut self) -> usize {
        match self.stage {
            Stage::Collecting => {
                if self.len == 0 {
                    self.stage = Stage::Counted;
                    return 0;
                }
                let parts = self.parts();
                match &mut self.goal {
                    Goal::Count { .. } => {
                        let has_both = parts.byte_tasks > 0 && parts.slot_tasks > 0;
                        if has_both {
                            self.stage = Stage::Marking(parts);
                            let tasks = |table: &[S]| table.len().div_ceil(PART_SLOTS);
                            return self.tables(parts).map(tasks).sum();
                        }
                        self.stage = Stage::Counting(parts);
                        parts.byte_tasks + parts.slot_tasks
                    }
                    Goal::Collect { active_parts, .. } | Goal::Mode { active_parts, .. } => {
                        *active_parts = parts.slot_tasks;
                        self.stage = Stage::Counting(parts);
                        parts.slot_tasks
                    }
                }
            }
            Stage::Marking(parts) => {
                self.stage = Stage::Counting(parts);
                parts.byte_tasks + parts.slot_tasks
            }
            Stage::Counting(parts) => {
                if let Goal::Mode {
                    tie_by_first, tally_of, summaries, winner, tied, ..
                } = &mut self.goal
                {
                    let n = parts.slot_tasks.min(MAX_PART_TASKS);
                    let mut global_most = 0i64;
                    let mut best = S::FREE;
                    let mut best_first = i64::MAX;
                    let mut has_global_tie = false;
                    let mut total_count = 0usize;
                    // SAFETY: all Round 1 tasks finished before `plan(&mut self)` runs.
                    let summaries = unsafe { &summaries.as_ref()[..n] };
                    for cell in summaries {
                        // SAFETY: no concurrent tasks run during `plan`.
                        let s = unsafe { *cell.get() };
                        total_count += s.count;
                        if s.most > global_most {
                            global_most = s.most;
                            best = s.winner;
                            best_first = if s.most > 0 {
                                tally_of(&s.winner).1
                            } else {
                                i64::MAX
                            };
                            has_global_tie = s.has_tie;
                        } else if s.most == global_most && global_most > 0 {
                            has_global_tie = true;
                            let s_first = tally_of(&s.winner).1;
                            if s_first < best_first {
                                best = s.winner;
                                best_first = s_first;
                            }
                        }
                    }
                    if global_most == 0 {
                        *winner = None;
                        *tied = None;
                        self.stage = Stage::Counted;
                        return 0;
                    }
                    if !has_global_tie || *tie_by_first {
                        *winner = Some(best);
                        *tied = None;
                        self.stage = Stage::Counted;
                        return 0;
                    }
                    // True tie under legacy `MapOrder`: launch Round 2 to materialize sorted runs.
                    *winner = None;
                    *tied = Some((global_most, total_count));
                    self.stage = Stage::ModeMaterialize(parts);
                    return parts.slot_tasks;
                }
                self.stage = Stage::Counted;
                0
            }
            Stage::ModeMaterialize(_) | Stage::Counted => {
                self.stage = Stage::Counted;
                0
            }
        }
    }

    fn run(&self, tier: Tier, task: usize, memory: &mut AcVec<u64>) -> KernelResult<()> {
        match self.stage {
            Stage::Marking(parts) => self.mark(parts, task),
            Stage::Counting(parts) => match self.goal {
                Goal::Count { ref count } => {
                    let found = dispatch(tier, Count { union: self, parts, task, memory })?;
                    count.fetch_add(found, Ordering::Relaxed);
                    Ok(())
                }
                Goal::Collect { .. } => self.collect_part(tier, parts, task, memory),
                Goal::Mode { summaries, tally_of, .. } => {
                    self.mode_reduce_part(tier, parts, task, summaries, tally_of, memory)
                }
            },
            Stage::ModeMaterialize(parts) => match self.goal {
                Goal::Mode { parts: out_parts, tally_of, .. } => {
                    self.mode_materialize_part(tier, parts, task, out_parts, tally_of, memory)
                }
                _ => Err(no_task(task)),
            },
            Stage::Collecting | Stage::Counted => Err(no_task(task)),
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::allocator::TestAllocatorState;
    use crate::kernel::agg::types::{Ipv4, Uuid};
    use crate::kernel::agg::words::Word;
    use crate::kernel::expr::view::{Utf8, View};
    use crate::kernel::test_seed;
    use rand::rngs::StdRng;
    use rand::seq::SliceRandom;
    use rand::{RngExt, SeedableRng};
    use std::collections::HashSet;

    /// Counts the union of sets of the elements that `element_of` makes of the numbers in
    /// `lists`, with a merge for each list but the first. Returns the number of tasks.
    fn check<S: Slot>(
        lists: &[Vec<u64>],
        element_of: impl Fn(u64) -> S,
        rng: &mut StdRng,
    ) -> usize {
        let tas = TestAllocatorState::new();
        let mut tasks_run = 0;
        {
            let mut heaps: Vec<Heap> = lists.iter().map(|_| Heap::new(tas.allocator())).collect();
            let mut sets = vec![];
            for (list, heap) in lists.iter().zip(&mut heaps) {
                let mut set = Set::<S>::EMPTY;
                for element in list.iter().map(|&number| element_of(number)) {
                    set.add::<false>(&element, element.hash_seeded(heap.hash_seed()), heap)
                        .unwrap();
                }
                sets.push(set);
            }
            let mut heap = Heap::new(tas.allocator());
            heap.defer_large_merges();
            // as the drivers of a tree of merges would, or one after the other
            while sets.len() > 1 {
                let other = sets.swap_remove(rng.random_range(0..sets.len()));
                let into = rng.random_range(0..sets.len());
                sets[into] = match Union::of(sets[into], other, &mut heap).unwrap() {
                    Some(union) => union,
                    None => sets[into].merge(other, &mut heap).unwrap(),
                };
            }
            let waiting: Vec<Waiting> = heap.waiting.as_ref().unwrap().to_vec();
            let mut memory = AcVec::new_in(tas.allocator());
            loop {
                let mut tasks = vec![];
                for &merge in &waiting {
                    // SAFETY: the heap is there, and the tasks run one by one.
                    tasks.extend((0..unsafe { merge.plan() }).map(|task| (merge, task)));
                }
                if tasks.is_empty() {
                    break;
                }
                tasks_run += tasks.len();
                tasks.shuffle(rng);
                for (merge, task) in tasks {
                    // SAFETY: as above.
                    unsafe { merge.run(Tier::detect(), task, &mut memory) }.unwrap();
                }
            }
            let count = match sets[0].union() {
                // SAFETY: the heap is there.
                Some(union) => unsafe { union.as_ref() }.elements().unwrap(),
                None => sets[0].elements(),
            };
            let expected: HashSet<u64> = lists.iter().flatten().copied().collect();
            assert_eq!(count, expected.len());
        }
        assert_eq!(tas.rss_mem_used(), 0);
        tasks_run
    }

    fn lists(ranges: &[(usize, u64)], rng: &mut StdRng) -> Vec<Vec<u64>> {
        let list = |&(count, below): &(usize, u64), rng: &mut StdRng| {
            (0..count).map(|_| rng.random_range(1..below)).collect()
        };
        ranges.iter().map(|range| list(range, rng)).collect()
    }

    #[test]
    fn counts_elements_of_every_kind() {
        let mut rng = StdRng::seed_from_u64(test_seed());
        const WIDE: u64 = 1 << 31;
        for ranges in [
            // tables of one size, of several, and with nearly the same elements
            &[(30_000, WIDE); 4][..],
            &[(5_000, WIDE), (200_000, WIDE), (20_000, WIDE)],
            &[
                (90_000, 40_000_000),
                (30_000, 40_000_000),
                (4_200, 20_000_000),
            ],
            // bytes of one size and of several
            &[(60_000, 100_000); 5],
            &[(200_000, 2_000_000), (90_000, 700_000), (50_000, 70_000)],
            // both
            &[
                (200_000, 2_000_000),
                (30_000, WIDE),
                (9_000, 5_000_000),
                (90_000, 700_000),
            ],
            // sets that are too small to wait
            &[
                (30_000, WIDE),
                (1, WIDE),
                (100, 200),
                (3_000, WIDE),
                (30_000, WIDE),
                (0, 2),
            ],
        ] {
            println!("{ranges:?}");
            let lists = lists(ranges, &mut rng);
            assert!(check(&lists, |number| number as i64, &mut rng) > 0);
            assert!(check(&lists, |number| number as i32, &mut rng) > 0);
            assert!(check(&lists, |number| Ipv4(number as u32), &mut rng) > 0);
            assert!(check(&lists, |number| Uuid([number, number / 3]), &mut rng) > 0);
        }
    }

    #[test]
    fn counts_texts() {
        let mut rng = StdRng::seed_from_u64(test_seed());
        let lists = lists(
            &[(30_000, 60_000), (50_000, 90_000), (5_000, 1 << 40)],
            &mut rng,
        );
        let texts: Vec<String> = (0..1 << 20)
            .map(|number| format!("text {number}"))
            .collect();
        let lists: Vec<Vec<u64>> = lists
            .into_iter()
            .map(|list| list.into_iter().map(|number| number % (1 << 20)).collect())
            .collect();
        let word_of = |number: u64| {
            let text = View::text::<Utf8>(texts[number as usize].as_bytes(), true).unwrap();
            // SAFETY: the texts last.
            unsafe { Word::<()>::of::<Utf8>(text, ()) }.unwrap()
        };
        assert!(check(&lists, word_of, &mut rng) > 0);
    }

    #[test]
    fn small_sets_and_those_of_other_heaps_merge_at_once() {
        let mut rng = StdRng::seed_from_u64(test_seed());
        let few = lists(&[(1_000, 1 << 40); 9], &mut rng);
        assert_eq!(check(&few, |number| number as i64, &mut rng), 0);
        let tas = TestAllocatorState::new();
        let mut heap = Heap::new(tas.allocator());
        let mut sets = [Set::<i64>::EMPTY; 2];
        for number in 0..20_000i64 {
            let element = number << 30;
            let set = &mut sets[number as usize % 2];
            set.add::<true>(&element, element.hash_seeded(heap.hash_seed()), &mut heap)
                .unwrap();
        }
        assert!(Union::of(sets[0], sets[1], &mut heap).unwrap().is_none());
    }

    #[test]
    fn counts_long256_and_grows_scratch_table_under_skew() {
        use crate::kernel::agg::types::Long256;
        let mut rng = StdRng::seed_from_u64(test_seed());
        let lists = lists(
            &[(12_000, 1 << 40), (30_000, 1 << 40), (8_000, 1 << 40)],
            &mut rng,
        );
        assert!(
            check(
                &lists,
                |n| Long256([n, n.wrapping_mul(3), n ^ 0x55aa, n + 7]),
                &mut rng
            ) > 0
        );

        // Force `grow_scratch_table` by seeding `Parts::initial_elements` below actual part size,
        // and verify both exact count and clean OOM unwinding with zero leaked bytes.
        let tas = TestAllocatorState::new();
        {
            let mut heaps: Vec<Heap> = (0..3).map(|_| Heap::new(tas.allocator())).collect();
            let mut sets = vec![];
            let mut expected = HashSet::new();
            for (idx, heap) in heaps.iter_mut().enumerate() {
                let mut set = Set::<i64>::EMPTY;
                for k in 0..10_000i64 {
                    let v = ((idx as i64) * 7_000 + k + 1) << 20;
                    expected.insert(v);
                    set.add::<true>(&v, v.hash_seeded(heap.hash_seed()), heap)
                        .unwrap();
                }
                sets.push(set);
            }
            let mut heap = Heap::new(tas.allocator());
            heap.defer_large_merges();
            let mut merged = Union::of(sets[0], sets[1], &mut heap).unwrap().unwrap();
            merged = Union::of(merged, sets[2], &mut heap).unwrap().unwrap();
            let union_ptr = merged.union().unwrap();
            // SAFETY: exclusive ownership before running tasks.
            let union = unsafe { &mut *union_ptr.as_ptr() };
            let mut parts = union.parts();
            // Tiny initial scratch size forces every part through `grow_scratch_table`.
            parts.initial_elements = 4;
            let mut memory = AcVec::new_in(tas.allocator());
            let mut total = 0usize;
            for part in 0..parts.slot_tasks {
                total += union.count_slots(parts, part, &mut memory).unwrap();
            }
            assert_eq!(total, expected.len());
            // OOM inside `grow_scratch_table` returns Err without leaking memory.
            tas.set_mem_rss_limit(tas.rss_mem_used() + 128);
            let mut tiny_mem = AcVec::new_in(tas.allocator());
            let err = union.count_slots(parts, 0, &mut tiny_mem);
            assert!(err.is_err());
            tas.set_mem_rss_limit(usize::MAX);
        }
        assert_eq!(tas.rss_mem_used(), 0);
    }

    #[test]
    fn counts_mixed_byte_sizes_with_unaligned_tail() {
        let mut rng = StdRng::seed_from_u64(test_seed());
        // Byte capacities: 64 KiB, 128 KiB, 512 KiB (exercises active-set pruning and SIMD OR).
        let lists = lists(
            &[
                (70_000, 60_000),
                (140_000, 120_000),
                (300_000, 450_000),
                (15_000, 1 << 30),
            ],
            &mut rng,
        );
        assert!(check(&lists, |n| n as i32, &mut rng) > 0);
    }

    #[test]
    fn counts_saturated_u8_byte_lanes_above_255_vectors() {
        let mut rng = StdRng::seed_from_u64(test_seed());
        // All-1s byte array exceeding `255 * 64 = 16_320` bytes (65_536 and 70_000 dense keys)
        // verifies `u8x64` accumulators flush before overflowing 255 in both `count_flags` and
        // `Union::count_bytes`.
        for count in [65_536u64, 70_000u64] {
            let d0: Vec<u64> = (0..count).collect();
            let d1: Vec<u64> = (0..count).step_by(2).collect();
            let d2: Vec<u64> = (1..count).step_by(2).collect();
            assert!(check(&[d0.clone(), d1, d2], |n| n as i32, &mut rng) > 0);

            // Also verify single-set SIMD `count_flags` directly on an all-1s byte set > 65_536.
            let tas = TestAllocatorState::new();
            {
                let mut heap = Heap::new(tas.allocator());
                let mut set = Set::<i32>::EMPTY;
                for &n in &d0 {
                    let v = n as i32;
                    set.add::<true>(&v, v.hash_seeded(heap.hash_seed()), &mut heap)
                        .unwrap();
                }
                assert!(set.has_bytes());
                assert_eq!(set.elements_with(Tier::detect()), count as usize);
            }
            assert_eq!(tas.rss_mem_used(), 0);
        }
    }

    #[test]
    fn merging_two_unions_disarms_absorbed_union() {
        let tas = TestAllocatorState::new();
        {
            let mut heaps: Vec<Heap> = (0..5).map(|_| Heap::new(tas.allocator())).collect();
            let mut sets = vec![];
            let mut expected = HashSet::new();
            for (idx, heap) in heaps.iter_mut().enumerate() {
                let mut set = Set::<i64>::EMPTY;
                // First 4 sets are large (trigger deferred Union merges); 5th is small
                // (merges directly into `union.sets_mut().last_mut()`, reallocating/freeing it).
                let count = if idx < 4 { 10_000i64 } else { 200i64 };
                for k in 0..count {
                    let v = ((idx as i64) * 5_000 + k + 1) << 20;
                    expected.insert(v);
                    set.add::<true>(&v, v.hash_seeded(heap.hash_seed()), heap)
                        .unwrap();
                }
                sets.push(set);
            }
            let mut heap = Heap::new(tas.allocator());
            heap.defer_large_merges();
            // Create two separate Unions on the same heap.
            let u1 = Union::of(sets[0], sets[1], &mut heap).unwrap().unwrap();
            let u2 = Union::of(sets[2], sets[3], &mut heap).unwrap().unwrap();
            // Self-merge must fail cleanly.
            assert!(Union::of(u1, u1, &mut heap).is_err());
            // Merge the two Unions; `u1` (or `u2`) is absorbed and disarmed immediately.
            let combined = Union::of(u1, u2, &mut heap).unwrap().unwrap();
            // Merge a small set into `combined`, mutating/reallocating its last absorbed set.
            let combined = Union::of(combined, sets[4], &mut heap).unwrap().unwrap();

            let waiting = std::mem::take(&mut heap.waiting).unwrap();
            let mut live_unions = 0usize;
            let mut disarmed_unions = 0usize;
            let mut memory = AcVec::new_in(tas.allocator());
            for &entry in waiting.iter() {
                let mut rounds = 0usize;
                loop {
                    // SAFETY: heap is live and previous round finished.
                    let tasks = unsafe { entry.plan() };
                    if tasks == 0 {
                        break;
                    }
                    rounds += 1;
                    for task in 0..tasks {
                        // SAFETY: heap is live.
                        unsafe { entry.run(Tier::detect(), task, &mut memory) }.unwrap();
                    }
                }
                if rounds == 0 {
                    disarmed_unions += 1;
                } else {
                    live_unions += 1;
                }
            }
            assert_eq!(live_unions, 1);
            assert_eq!(disarmed_unions, 1);
            // SAFETY: `heap` is still alive and all rounds finished.
            let count = unsafe { combined.union().unwrap().as_ref() }
                .elements()
                .unwrap();
            assert_eq!(count, expected.len());
        }
        assert_eq!(tas.rss_mem_used(), 0);
    }

    #[test]
    fn union_of_rejects_deferred_union_without_waiting_queue() {
        let tas = TestAllocatorState::new();
        {
            let mut h1 = Heap::new(tas.allocator());
            let mut h2 = Heap::new(tas.allocator());
            let mut s1 = Set::<i64>::EMPTY;
            let mut s2 = Set::<i64>::EMPTY;
            for k in 0..10_000i64 {
                let v1 = (k + 1) << 16;
                let v2 = (k + 20_001) << 16;
                s1.add::<true>(&v1, v1.hash_seeded(h1.hash_seed()), &mut h1)
                    .unwrap();
                s2.add::<true>(&v2, v2.hash_seeded(h2.hash_seed()), &mut h2)
                    .unwrap();
            }
            let mut defer_heap = Heap::new(tas.allocator());
            defer_heap.defer_large_merges();
            let union_set = Union::of(s1, s2, &mut defer_heap).unwrap().unwrap();
            assert!(union_set.union().is_some());

            // Merging a deferred union into a heap without a waiting queue must return Err.
            let mut no_queue_heap = Heap::new(tas.allocator());
            let err_left = Union::of(union_set, Set::<i64>::EMPTY, &mut no_queue_heap)
                .err()
                .expect("expected error merging deferred union on left");
            assert!(err_left.message().contains("deferred union"));
            let err_right = Union::of(Set::<i64>::EMPTY, union_set, &mut no_queue_heap)
                .err()
                .expect("expected error merging deferred union on right");
            assert!(err_right.message().contains("deferred union"));
        }
        assert_eq!(tas.rss_mem_used(), 0);
    }
}
