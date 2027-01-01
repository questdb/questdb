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

//! The edges of the morsels of a stream GROUP BY: the buckets that a morsel shares with its
//! neighbours, and how the drivers join them.
//!
//! The *boundary* `b` lies between the morsels `b - 1` and `b`. A [`Run`] is a bucket as far
//! as drivers read it: it is open at a boundary behind which the bucket may go on, and closed
//! at a side where another bucket begins or the input does. A driver brings the first bucket
//! of its morsel as soon as the second one begins, and the last one when the morsel ends; a
//! morsel inside of one bucket, or without a row, is a run that is open on both sides.
//!
//! Where two runs meet at a boundary they become one, if their buckets are the same, or close
//! each other. A run that is closed on both sides is complete. One that is not waits in
//! [`StreamGrouping`] for the driver of a neighbour, so no driver waits for another, and the
//! merges run outside of the lock. Runs next to each other have always met, so those that
//! wait lie next to morsels that did not end: they are as few as the drivers.
//!
//! # Order
//!
//! The driver that completes a bucket returns it with the output of its own morsel, before
//! the other groups of the morsel or after them. This is the right place: a run is completed
//! by a driver whose morsel it touches. So the output of the morsels, one after the other,
//! has the buckets in the order of the input, and needs no other order than that.

use crate::allocator::{AcVec, QdbAllocator};
use crate::kernel::agg::heap::Heap;
use crate::kernel::agg::{SharedStates, States};
use crate::kernel::error::{KernelError, KernelResult};
use crate::kernel::expr::arena::Arena;
use crate::kernel::group::hash::new_heaps_seeded;
use crate::kernel::group::spec::GroupSpec;
use crate::kernel::group::stream::StreamSpec;
use crate::kernel::group::table::{merge_states, GroupRun, Groups, Merging, StoredGroups};
use crate::kernel::key_columns::has_same_key;
use crate::kernel::key_spec::KeySpec;
use crate::kernel::lists::{pop, renew_room, Excess, Renew};
use crate::kernel::row_store::{copy_row, RowArray};
use crate::kernel::simd::Tier;
use crate::kernel::BATCH_ROWS;
use std::sync::{Arc, Mutex, MutexGuard, PoisonError};

/// What the groups of a [`Piece`] point at.
struct Memory {
    heaps: AcVec<Heap>,
    texts: Arena,
}

/// Owned and shared backing memory of a [`Piece`].
///
/// Exclusive per-aggregate `owned` heaps allow subsequent merges to grow in place inside the
/// larger piece's heap and drop the smaller piece's heap immediately instead of accumulating
/// every morsel's heaps until a long bucket finishes.
struct PieceMemory {
    owned: Option<AcVec<Heap>>,
    shared: AcVec<Arc<Memory, QdbAllocator>>,
}

impl PieceMemory {
    fn new(allocator: &QdbAllocator) -> Self {
        Self {
            owned: None,
            shared: AcVec::new_in(allocator.clone()),
        }
    }

    /// Unwraps any exclusively referenced `Arc<Memory>` carrying heaps (and no retained key
    /// texts) into `self.owned` so in-place merge and cross-morsel borrowing can reclaim memory
    /// immediately without allocating.
    fn promote_owned(&mut self) {
        if self.owned.is_some() {
            return;
        }
        let mut idx = 0;
        while idx < self.shared.len() {
            if self.shared[idx].heaps.is_empty() || self.shared[idx].texts.taken() > 0 {
                idx += 1;
                continue;
            }
            if Arc::strong_count(&self.shared[idx]) != 1 {
                break;
            }
            let last = self.shared.len() - 1;
            self.shared.swap(idx, last);
            let Some(arc) = pop(&mut self.shared) else {
                break;
            };
            match Arc::try_unwrap(arc) {
                Ok(Memory { heaps, .. }) => {
                    self.owned = Some(heaps);
                    break;
                }
                Err(arc) => {
                    // Capacity was just freed by pop(), so pushing it back cannot fail.
                    let _ = self.shared.push(arc);
                    break;
                }
            }
        }
    }

    fn has_shared_heaps(&self) -> bool {
        self.shared.iter().any(|mem| !mem.heaps.is_empty())
    }
}

/// Heaps that a driver left for new ones.
struct Former {
    /// The groups that the morsel had by then. No later one points at the heaps.
    groups: usize,
    memory: Arc<Memory, QdbAllocator>,
}

/// The groups of a bucket from which on they stay in a table, which those of the next morsels
/// join.
const TABLE_GROUPS: usize = BATCH_ROWS;

/// The widest bucket key stored inline in a [`Piece`] without heap allocation.
pub(super) const INLINE_KEY_BYTES: usize = 16;
/// The widest single-group aggregate state stored inline in a [`Piece`] without heap allocation.
pub(super) const INLINE_STATE_BYTES: usize = 64;
/// Maximum recycled [`RowArray`] buffers retained per kind in an [`Exchange`].
const MAX_SPARE_ARRAYS: usize = 4;

/// Inline 16-byte-aligned byte buffer for small boundary bucket keys and single-group states.
#[repr(align(16))]
pub(super) struct InlineBytes<const N: usize>([u8; N]);

impl<const N: usize> InlineBytes<N> {
    pub const fn zeroed() -> Self {
        Self([0; N])
    }

    #[inline(always)]
    pub fn as_ptr(&self) -> *const u8 {
        self.0.as_ptr()
    }

    #[inline(always)]
    pub fn as_mut_ptr(&mut self) -> *mut u8 {
        self.0.as_mut_ptr()
    }
}

/// The key of a boundary bucket, stored inline when small to avoid per-morsel heap allocations.
pub(super) enum BucketKey {
    Inline(InlineBytes<INLINE_KEY_BYTES>),
    Heap(Box<RowArray, QdbAllocator>),
}

impl BucketKey {
    #[inline(always)]
    pub fn row(&self) -> u64 {
        match self {
            BucketKey::Inline(bytes) => bytes.as_ptr() as u64,
            BucketKey::Heap(rows) => rows.row(0),
        }
    }

    #[inline(always)]
    pub fn row_mut(&mut self) -> u64 {
        match self {
            BucketKey::Inline(bytes) => bytes.as_mut_ptr() as u64,
            BucketKey::Heap(rows) => rows.row(0),
        }
    }
}

/// The groups of a [`Piece`].
pub(super) enum Held {
    /// A single keyless bucket state stored inline without heap allocation.
    Single {
        state: InlineBytes<INLINE_STATE_BYTES>,
        size: usize,
    },
    Rows(Box<StoredGroups, QdbAllocator>),
    Table(Box<Groups, QdbAllocator>),
    /// A bucket whose update or merge failed with a query error. It holds no groups and only
    /// carries `Piece::bucket` so earlier morsels with a different bucket still close and emit.
    Failed,
    /// A placeholder left behind when another driver borrowed this open bucket's exclusive state
    /// to keep accumulating directly across consecutive morsels of a long bucket.
    Borrowed,
}

impl Held {
    pub(super) fn run(&self) -> GroupRun {
        match self {
            Held::Single { state, size } => GroupRun {
                rows: 1,
                keys: 0,
                key_stride: 0,
                states: state.as_ptr() as u64,
                state_stride: *size,
            },
            Held::Rows(rows) => rows.run(),
            Held::Table(table) => table.run(),
            Held::Failed | Held::Borrowed => GroupRun::EMPTY,
        }
    }

    fn states_mut(&mut self) -> u64 {
        match self {
            Held::Single { state, .. } => state.as_mut_ptr() as u64,
            Held::Rows(rows) => rows.states.row(0),
            Held::Table(table) => table.states().row(0),
            Held::Failed | Held::Borrowed => 0,
        }
    }
}

/// The groups of a bucket in one or more morsels.
pub(super) struct Piece {
    /// The key of the bucket.
    pub bucket: BucketKey,
    groups: Held,
    memory: PieceMemory,
}

impl Piece {
    pub fn groups(&self) -> GroupRun {
        self.groups.run()
    }

    pub fn is_failed(&self) -> bool {
        matches!(self.groups, Held::Failed)
    }

    pub fn is_borrowed(&self) -> bool {
        matches!(self.groups, Held::Borrowed)
    }

    fn failed(bucket: BucketKey, memory: PieceMemory) -> Self {
        Self { bucket, groups: Held::Failed, memory }
    }
}

/// A bucket as far as drivers read it.
pub(super) struct Run {
    /// The boundary where rows before may belong to the bucket. None where it begins.
    pub left: Option<usize>,
    /// The boundary where rows behind may belong to it. None where it ends.
    pub right: Option<usize>,
    /// None without a row.
    pub piece: Option<Piece>,
}

impl Run {
    fn is_complete(&self) -> bool {
        self.left.is_none() && self.right.is_none()
    }
}

/// A stream GROUP BY in one execution: the runs that wait for their neighbours.
pub struct StreamGrouping {
    pub(super) spec: Arc<StreamSpec, QdbAllocator>,
    /// Per-execution hash seed shared by all drivers and boundary merges of this grouping.
    pub(super) hash_seed: u64,
    /// A slot without a run is free.
    waiting: Mutex<AcVec<Option<Run>>>,
}

// SAFETY: the raw pointers of the pieces lead into memory that these own.
unsafe impl Send for StreamGrouping {}
// SAFETY: as above; the mutex guards the pieces.
unsafe impl Sync for StreamGrouping {}

impl Renew for StreamGrouping {
    fn renew(&mut self, excess: &mut Excess) {
        self.hash_seed = crate::kernel::hash::next_execution_seed();
        // the runs of an execution that a panic ended go like all others
        let waiting = self.waiting.get_mut();
        waiting
            .unwrap_or_else(PoisonError::into_inner)
            .renew(excess);
        self.waiting.clear_poison();
    }
}

impl StreamGrouping {
    pub fn new(spec: Arc<StreamSpec, QdbAllocator>, allocator: &QdbAllocator) -> Self {
        Self {
            spec,
            hash_seed: crate::kernel::hash::next_execution_seed(),
            waiting: Mutex::new(AcVec::new_in(allocator.clone())),
        }
    }

    /// Joins `run` to its neighbours, and returns the buckets that are complete now, in the
    /// order of the input, along with any query error met while merging `run`. When a merge fails
    /// with a query error, buckets strictly before `run` still come back, buckets behind it are
    /// dropped, and a failed marker stays at `run.left` if its left neighbour has not arrived yet
    /// so earlier morsels with a different bucket still close and emit. If `run` is not complete,
    /// it waits.
    pub(super) fn meet(
        &self,
        spec: &StreamSpec,
        mut run: Run,
        exchange: &mut Exchange,
        is_strict: bool,
    ) -> KernelResult<([Option<Piece>; 3], Option<KernelError>)> {
        exchange.set_hash_seed(self.hash_seed);
        let mut complete = [None, None, None];
        let mut query_error = None;
        loop {
            let mut waiting = lock(&self.waiting)?;
            let mut same = None;
            for slot in waiting.iter_mut() {
                let Some(other) = slot else {
                    continue;
                };
                let is_before = run.left.is_some() && run.left == other.right;
                let is_behind = run.right.is_some() && run.right == other.left;
                if !is_before && !is_behind {
                    continue;
                }
                let is_same = match (&run.piece, &other.piece) {
                    (Some(piece), Some(other)) => is_same_bucket(&spec.bucket, piece, other)?,
                    _ => true,
                };
                if is_same {
                    if same.is_none() {
                        same = slot.take();
                    }
                    continue;
                }
                if is_strict {
                    if let (Some(piece), Some(other)) = (&run.piece, &other.piece) {
                        if !piece.is_failed() && !other.is_failed() {
                            let (earlier, later) = if is_before {
                                (other, piece)
                            } else {
                                (piece, other)
                            };
                            if is_bucket_before(&spec.bucket, later, earlier)? {
                                return Err(KernelError::query(
                                    "SAMPLE BY FILL(LINEAR) requires ascending designated timestamp order",
                                ));
                            }
                        }
                    }
                }
                let place = if is_before {
                    (run.left, other.right) = (None, None);
                    0
                } else {
                    (run.right, other.left) = (None, None);
                    2
                };
                if other.is_complete() {
                    let piece = slot.take().and_then(|other| other.piece);
                    if piece.as_ref().is_some_and(Piece::is_borrowed) {
                        return Err(KernelError::invalid(
                            "borrowed stream group piece completed without its continuation",
                        ));
                    }
                    let piece = piece.filter(|piece| !piece.is_failed());
                    if place == 0 || query_error.is_none() {
                        complete[place] = piece;
                    }
                }
            }
            let Some(other) = same else {
                if run.is_complete() {
                    if run.piece.as_ref().is_some_and(Piece::is_borrowed) {
                        return Err(KernelError::invalid(
                            "borrowed stream group piece completed without its continuation",
                        ));
                    }
                    if query_error.is_none() {
                        complete[1] = run.piece.filter(|piece| !piece.is_failed());
                    }
                } else if let Some(free) = waiting.iter_mut().find(|slot| slot.is_none()) {
                    *free = Some(run);
                } else {
                    waiting.push(Some(run))?;
                }
                return Ok((complete, query_error));
            };
            drop(waiting);
            let (left, right) = if run.left.is_some() && run.left == other.right {
                (other, run)
            } else {
                (run, other)
            };
            let right_edge = right.right;
            let (piece, right_boundary) = match (left.piece, right.piece) {
                (Some(left), Some(right)) if left.is_failed() || right.is_failed() => {
                    let (failed, dropped) = if left.is_failed() {
                        (left, right)
                    } else {
                        (right, left)
                    };
                    exchange.recycle_piece(dropped);
                    (Some(Piece::failed(failed.bucket, failed.memory)), None)
                }
                (Some(left), Some(right)) if left.is_borrowed() => {
                    exchange.recycle_piece(left);
                    (Some(right), right_edge)
                }
                (Some(left), Some(right)) if right.is_borrowed() => {
                    exchange.recycle_piece(right);
                    (Some(left), right_edge)
                }
                (Some(left), Some(right)) => {
                    match unsafe {
                        exchange.merge_pieces(&spec.groups, left, right, self.hash_seed)
                    } {
                        Ok(merged) => (Some(merged), right_edge),
                        Err((error, bucket, left_memory)) if error.is_query() => {
                            if query_error.is_none() {
                                query_error = Some(error);
                            }
                            if let Some(dropped) = complete[2].take() {
                                exchange.recycle_piece(dropped);
                            }
                            (Some(Piece::failed(bucket, left_memory)), None)
                        }
                        Err((error, _, _)) => return Err(error),
                    }
                }
                (Some(piece), None) | (None, Some(piece)) => {
                    let right_boundary = if piece.is_failed() { None } else { right_edge };
                    (Some(piece), right_boundary)
                }
                (None, None) => (None, right_edge),
            };
            run = Run { left: left.left, right: right_boundary, piece };
        }
    }

    /// Borrows an open keyless bucket's exclusive accumulated state from an earlier waiting run
    /// so a driver working on a later morsel of the same long bucket keeps updating one state per
    /// driver instead of rebuilding and merging a fresh hash table on every morsel.
    pub(super) fn take_open_state(
        &self,
        spec: &StreamSpec,
        bucket_row: u64,
        morsel: usize,
    ) -> KernelResult<Option<(Held, AcVec<Heap>)>> {
        let mut waiting = lock(&self.waiting)?;
        for slot in waiting.iter_mut() {
            let Some(run) = slot.as_mut() else {
                continue;
            };
            if run.right != Some(morsel) {
                continue;
            }
            let Some(piece) = run.piece.as_mut() else {
                continue;
            };
            if piece.is_failed() || piece.is_borrowed() {
                continue;
            }
            if !is_same_bucket_row(&spec.bucket, piece, bucket_row)? {
                continue;
            }
            piece.memory.promote_owned();
            if piece.memory.has_shared_heaps() || !piece.memory.shared.is_empty() {
                continue;
            }
            let Some(heaps) = piece.memory.owned.take() else {
                continue;
            };
            let held = std::mem::replace(&mut piece.groups, Held::Borrowed);
            return Ok(Some((held, heaps)));
        }
        Ok(None)
    }

    /// Takes the last bucket of an input of `morsels` morsels, which all ended.
    pub(super) fn last(&self, morsels: usize) -> KernelResult<Option<Piece>> {
        let mut waiting = lock(&self.waiting)?;
        let mut runs = waiting.iter_mut().filter_map(Option::take);
        let (last, other) = (runs.next(), runs.next());
        let is_whole = match &last {
            None => morsels == 0,
            Some(last) => last.left.is_none() && last.right == Some(morsels),
        };
        if !is_whole || other.is_some() {
            return Err(KernelError::invalid("a GROUP BY that lacks a morsel"));
        }
        Ok(last
            .and_then(|last| last.piece)
            .filter(|piece| !piece.is_failed() && !piece.is_borrowed()))
    }
}

fn lock<T>(shared: &Mutex<T>) -> KernelResult<MutexGuard<'_, T>> {
    shared
        .lock()
        .map_err(|_| KernelError::invalid("a thread of the GROUP BY panicked"))
}

/// Heaps for the aggregates of groups that go out one after another.
fn heaps_of_groups(
    spec: &GroupSpec,
    hash_seed: u64,
    allocator: &QdbAllocator,
) -> KernelResult<AcVec<Heap>> {
    let mut heaps = new_heaps_seeded(spec.aggregations.len(), hash_seed, allocator)?;
    heaps.iter_mut().for_each(|heap| heap.limits_groups = true);
    Ok(heaps)
}

fn is_same_bucket(key: &KeySpec, a: &Piece, b: &Piece) -> KernelResult<bool> {
    is_same_bucket_row(key, a, b.bucket.row())
}

fn is_same_bucket_row(key: &KeySpec, piece: &Piece, row: u64) -> KernelResult<bool> {
    let (a, b) = (piece.bucket.row() as *const u8, row as *const u8);
    // SAFETY: both are keys of buckets, whose texts the caller and piece keep.
    unsafe { has_same_key(&key.shape, &key.layout, a, b) }
}

fn is_bucket_before(key: &KeySpec, a: &Piece, b: &Piece) -> KernelResult<bool> {
    let field = key.layout.field(0)?;
    if !field.ty.is_timestamp() || field.offset + size_of::<i64>() > key.layout.stride() {
        return Err(KernelError::invalid("a strict bucket that is no timestamp"));
    }
    // SAFETY: both rows follow `key.layout`, whose field 0 is an `i64` timestamp at `field.offset`.
    let (a, b) = unsafe {
        let a = (a.bucket.row() as *const u8).add(field.offset) as *const i64;
        let b = (b.bucket.row() as *const u8).add(field.offset) as *const i64;
        (a.read_unaligned(), b.read_unaligned())
    };
    Ok(a < b)
}

/// What a driver needs to hand groups to others, and to join theirs.
pub(super) struct Exchange {
    /// One for each aggregate, for the groups of the driver.
    pub heaps: AcVec<Heap>,
    /// The groups that the morsel had when the heaps were new.
    first: usize,
    /// The heaps before, oldest first, which groups of the morsel and pieces may point at.
    former: AcVec<Former>,
    /// What a piece that joins another one needs, and the table for the next ones.
    merging: Option<Box<Merging, QdbAllocator>>,
    table: Option<Box<Groups, QdbAllocator>>,
    /// Recycled key and state arrays from completed or merged boundary pieces.
    spare_keys: AcVec<RowArray>,
    spare_states: AcVec<RowArray>,
    hash_seed: u64,
    tier: Tier,
}

fn renew_spares(spares: &mut AcVec<RowArray>, excess: &mut Excess) {
    while spares.last_mut().is_some_and(|own| {
        own.renew(excess);
        own.capacity() == 0
    }) {
        pop(spares);
    }
    for own in spares.iter_mut() {
        own.clear();
    }
    if spares.is_empty() {
        renew_room(spares, excess);
    }
}

impl Renew for Exchange {
    fn renew(&mut self, excess: &mut Excess) {
        self.heaps.iter_mut().for_each(|own| own.renew(excess));
        self.first = 0;
        self.former.renew(excess);
        if let Some(merging) = &mut self.merging {
            merging.renew(excess);
            if excess.takes(size_of::<Merging>()) {
                self.merging = None;
            }
        }
        if let Some(table) = &mut self.table {
            table.renew(excess);
            if excess.takes(size_of::<Groups>()) {
                self.table = None;
            }
        }
        renew_spares(&mut self.spare_keys, excess);
        renew_spares(&mut self.spare_states, excess);
    }
}

impl Exchange {
    pub fn new(spec: &GroupSpec, tier: Tier, allocator: &QdbAllocator) -> KernelResult<Self> {
        let hash_seed = crate::kernel::hash::process_seed();
        Ok(Self {
            heaps: heaps_of_groups(spec, hash_seed, allocator)?,
            first: 0,
            former: AcVec::new_in(allocator.clone()),
            merging: None,
            table: None,
            spare_keys: AcVec::new_in(allocator.clone()),
            spare_states: AcVec::new_in(allocator.clone()),
            hash_seed,
            tier,
        })
    }

    /// Syncs the per-execution hash seed onto this driver's heaps when idle/empty.
    pub fn set_hash_seed(&mut self, seed: u64) {
        if self.hash_seed != seed && self.allocated() == 0 && self.former.is_empty() {
            self.hash_seed = seed;
            for heap in self.heaps.iter_mut() {
                heap.set_hash_seed(seed);
            }
        }
    }

    /// Takes a recycled key array of `stride`, or makes an empty one.
    pub fn take_keys(&mut self, stride: usize) -> KernelResult<RowArray> {
        take_spare(&mut self.spare_keys, stride, self.former.allocator())
    }

    /// Takes a recycled state array of `stride`, or makes an empty one.
    pub fn take_states(&mut self, stride: usize) -> KernelResult<RowArray> {
        take_spare(&mut self.spare_states, stride, self.former.allocator())
    }

    /// Returns any reusable buffers owned by `piece` back to this driver's spare pools.
    pub fn recycle_piece(&mut self, piece: Piece) {
        self.recycle_held(piece.groups);
    }

    fn recycle_held(&mut self, groups: Held) {
        if let Held::Rows(stored) = groups {
            self.recycle_stored(*stored);
        }
    }

    fn recycle_stored(&mut self, stored: StoredGroups) {
        let allocator = self.former.allocator();
        recycle_spare(&mut self.spare_keys, stored.keys, allocator);
        recycle_spare(&mut self.spare_states, stored.states, allocator);
    }

    /// Drops what the groups of the last morsel point at.
    pub fn clear(&mut self) {
        for heap in self.heaps.iter_mut() {
            heap.clear(false);
        }
        self.first = 0;
        self.former.clear();
        if self.former.allocator().query_limit().is_some() {
            let mut drop_all = Excess::new(usize::MAX);
            self.merging = None;
            self.table = None;
            renew_spares(&mut self.spare_keys, &mut drop_all);
            renew_spares(&mut self.spare_states, &mut drop_all);
        }
    }

    /// The bytes of the heaps.
    pub fn allocated(&self) -> usize {
        self.heaps.iter().map(Heap::allocated).sum()
    }

    /// Whether a bucket ended since the heaps were new, whose groups are among the first
    /// `complete` ones of the morsel: new heaps let go of what they point at.
    pub fn has_complete(&self, complete: usize) -> bool {
        complete > 0 && complete >= self.first
    }

    /// Goes on with new heaps. The `groups` groups that the morsel has so far keep what they
    /// point at.
    pub fn change_heaps(&mut self, spec: &GroupSpec, groups: usize) -> KernelResult<()> {
        if let Some(memory) = self.take_heaps(spec)? {
            self.former.push(Former { groups, memory })?;
        }
        self.first = groups;
        Ok(())
    }

    /// Whether no earlier `Former` heaps remain retained by this driver.
    pub fn is_former_empty(&self) -> bool {
        self.former.is_empty()
    }

    /// Replaces the driver's empty heaps with borrowed open-bucket heaps and recycles `held`.
    pub fn install_borrowed(&mut self, heaps: AcVec<Heap>, held: Held) {
        self.heaps = heaps;
        self.first = 0;
        self.recycle_held(held);
    }

    /// Lets go of the former heaps that only the first `gone` groups of the morsel point at.
    pub fn drop_former(&mut self, gone: usize) {
        let former = self.former.iter();
        let count = former.take_while(|former| former.groups <= gone).count();
        self.former.rotate_left(count);
        self.former.truncate(self.former.len() - count);
    }

    /// Makes groups of the driver a piece with exclusive ownership of the driver's current heaps
    /// (used when no remaining bucket in the morsel window references them).
    pub fn owned_piece(
        &mut self,
        spec: &GroupSpec,
        bucket: BucketKey,
        groups: Held,
        texts: Arena,
    ) -> KernelResult<Piece> {
        let allocator = self.former.allocator().clone();
        let owned = if self.allocated() > 0 {
            let fresh = heaps_of_groups(spec, self.hash_seed, &allocator)?;
            Some(std::mem::replace(&mut self.heaps, fresh))
        } else {
            None
        };
        self.first = 0;
        let mut shared = AcVec::new_in(allocator.clone());
        if texts.taken() > 0 {
            let texts = Memory { heaps: AcVec::new_in(allocator.clone()), texts };
            shared.push(Arc::try_new_in(texts, allocator)?)?;
        }
        Ok(Piece {
            bucket,
            groups,
            memory: PieceMemory { owned, shared },
        })
    }

    /// Makes groups of the driver a piece, whose keys have the texts `texts`: those from the
    /// group `first` of the morsel on, which it had when the heaps became new.
    pub fn piece(
        &mut self,
        bucket: BucketKey,
        first: usize,
        groups: Held,
        texts: Arena,
    ) -> KernelResult<Piece> {
        let allocator = self.former.allocator();
        let former = self.former.iter().filter(|former| former.groups > first);
        let mut shared = AcVec::new_in(allocator.clone());
        shared.extend(former.map(|former| Arc::clone(&former.memory)))?;
        if texts.taken() > 0 {
            let texts = Memory { heaps: AcVec::new_in(allocator.clone()), texts };
            shared.push(Arc::try_new_in(texts, allocator.clone())?)?;
        }
        Ok(Piece {
            bucket,
            groups,
            memory: PieceMemory { owned: None, shared },
        })
    }

    /// Makes a failed marker for `bucket`, whose key texts live in `texts`.
    pub fn failed_piece(&self, bucket: BucketKey, texts: Arena) -> KernelResult<Piece> {
        let allocator = self.former.allocator();
        let mut shared = AcVec::new_in(allocator.clone());
        if texts.taken() > 0 {
            let texts = Memory { heaps: AcVec::new_in(allocator.clone()), texts };
            shared.push(Arc::try_new_in(texts, allocator.clone())?)?;
        }
        Ok(Piece::failed(bucket, PieceMemory { owned: None, shared }))
    }

    /// Merges two boundary pieces in place into the larger piece's heap whenever both pieces have
    /// exclusive heap ownership, freeing the smaller piece's heap immediately.
    ///
    /// # Safety
    /// Both pieces belong to complete morsel intervals of the same bucket, and no other thread
    /// accesses their states or exclusive heaps.
    unsafe fn merge_pieces(
        &mut self,
        spec: &GroupSpec,
        left: Piece,
        right: Piece,
        hash_seed: u64,
    ) -> Result<Piece, (KernelError, BucketKey, PieceMemory)> {
        self.set_hash_seed(hash_seed);
        let Piece { bucket, mut groups, memory: mut left_memory } = left;
        let Piece {
            bucket: right_bucket,
            groups: mut right_groups,
            memory: mut right_memory,
        } = right;
        drop(right_bucket);
        let allocator = self.former.allocator().clone();
        left_memory.promote_owned();
        right_memory.promote_owned();

        let both_exclusive = !left_memory.has_shared_heaps() && !right_memory.has_shared_heaps();
        if both_exclusive && spec.keys.is_none() {
            let result = unsafe {
                self.merge_keyless_owned(
                    spec,
                    &mut groups,
                    &mut right_groups,
                    &mut left_memory.owned,
                    right_memory.owned.take(),
                    hash_seed,
                )
            };
            self.recycle_held(right_groups);
            // `right_bucket` was dropped and `right_memory` holds no shared heaps, so any
            // retained key texts in `right_memory.shared` are no longer referenced.
            drop(right_memory);
            match result {
                Ok(()) => return Ok(Piece { bucket, groups, memory: left_memory }),
                Err(err) => return Err((err, bucket, left_memory)),
            }
        }

        if both_exclusive && spec.keys.is_some() {
            let mut dst_heaps = match left_memory.owned.take() {
                Some(mut lh) => {
                    for heap in lh.iter_mut() {
                        if heap.allocated() == 0 {
                            heap.set_hash_seed(hash_seed);
                        }
                    }
                    lh
                }
                None => match heaps_of_groups(spec, hash_seed, &allocator) {
                    Ok(h) => h,
                    Err(err) => {
                        self.recycle_held(right_groups);
                        return Err((err, bucket, left_memory));
                    }
                },
            };
            let mut src_heaps = right_memory.owned.take();
            // Adopt `src_heaps`'s large blocks before merging so every existing key merged with
            // `reown_on_merge = true` frees its replaced large blocks immediately, while any
            // newly inserted key retains ownership of its large blocks on `dst_heaps`.
            if let Some(src) = src_heaps.as_mut() {
                for (dst, s) in dst_heaps.iter_mut().zip(src.iter_mut()) {
                    if let Err(err) = dst.adopt_large(s) {
                        left_memory.owned = Some(dst_heaps);
                        self.recycle_held(right_groups);
                        return Err((err, bucket, left_memory));
                    }
                }
            }
            for heap in dst_heaps.iter_mut() {
                heap.reown_on_merge = true;
            }
            let merged =
                unsafe { self.merge_keyed_with_heaps(spec, groups, right_groups, &mut dst_heaps) };
            for heap in dst_heaps.iter_mut() {
                heap.reown_on_merge = false;
            }
            match merged {
                Ok((merged_groups, added_new_keys)) => {
                    if added_new_keys {
                        if let Some(src) = src_heaps.as_mut() {
                            for (dst, s) in dst_heaps.iter_mut().zip(src.iter_mut()) {
                                if let Err(err) = dst.adopt_chunks(s) {
                                    left_memory.owned = Some(dst_heaps);
                                    return Err((err, bucket, left_memory));
                                }
                            }
                        }
                        if let Err(err) = left_memory
                            .shared
                            .extend(right_memory.shared.iter().map(Arc::clone))
                        {
                            left_memory.owned = Some(dst_heaps);
                            return Err((err.into(), bucket, left_memory));
                        }
                    }
                    // When `right` added no new keys, every group in `right` was merged with
                    // `reown_on_merge = true`, so dropping `src_heaps` and `right_memory` frees
                    // all remaining small chunks and key-text arenas immediately.
                    drop(src_heaps);
                    drop(right_memory);
                    left_memory.owned = (dst_heaps.iter().map(Heap::allocated).sum::<usize>() > 0)
                        .then_some(dst_heaps);
                    return Ok(Piece { bucket, groups: merged_groups, memory: left_memory });
                }
                Err(err) => {
                    left_memory.owned = Some(dst_heaps);
                    return Err((err, bucket, left_memory));
                }
            }
        }

        // Fallback when at least one side still shares heaps with a live driver window.
        for heap in self.heaps.iter_mut() {
            if heap.allocated() == 0 {
                heap.set_hash_seed(hash_seed);
            }
            debug_assert_eq!(heap.hash_seed(), hash_seed);
        }
        let merged = unsafe { self.merge_groups(spec, groups, right_groups) };
        match merged {
            Ok(groups) => match self.merge_memory(spec, left_memory, right_memory) {
                Ok(memory) => Ok(Piece { bucket, groups, memory }),
                Err(err) => Err((err, bucket, PieceMemory::new(&allocator))),
            },
            Err(err) => Err((err, bucket, left_memory)),
        }
    }

    /// Merges two keyless boundary states directly into the larger per-aggregate heap and drops
    /// the smaller heap immediately.
    ///
    /// # Safety
    /// `left` and `right` hold valid keyless states for `spec`, exclusively accessed here.
    unsafe fn merge_keyless_owned(
        &mut self,
        spec: &GroupSpec,
        left: &mut Held,
        right: &mut Held,
        left_owned: &mut Option<AcVec<Heap>>,
        right_owned: Option<AcVec<Heap>>,
        hash_seed: u64,
    ) -> KernelResult<()> {
        let allocator = self.former.allocator().clone();
        let left_addr = left.states_mut();
        let right_addr = right.states_mut();
        let left_addrs = [left_addr];
        let right_addrs = [right_addr];
        if !spec.has_growing_aggs && left_owned.is_none() && right_owned.is_none() {
            // SAFETY: both hold valid inline keyless states for `spec`; no growing heap is needed.
            unsafe { merge_states(spec, &left_addrs, &right_addrs, &mut self.heaps) }?;
            return Ok(());
        }
        let can_swap = !spec.merges_in_order;
        let mut left_heaps = match left_owned.take() {
            Some(mut heaps) => {
                for heap in heaps.iter_mut() {
                    if heap.allocated() == 0 {
                        heap.set_hash_seed(hash_seed);
                    }
                }
                heaps
            }
            None => heaps_of_groups(spec, hash_seed, &allocator)?,
        };
        let mut right_heaps = right_owned;
        for (idx, aggregation) in spec.aggregations.iter().enumerate() {
            let offset = aggregation.offset;
            if !aggregation.aggregate.grows() {
                let merged = unsafe {
                    let into = States::new(&left_addrs, offset);
                    let from = SharedStates::new(&right_addrs, offset);
                    aggregation
                        .aggregate
                        .merge(into, from, &mut left_heaps[idx])
                };
                aggregation.located(merged)?;
                continue;
            }
            let right_alloc = right_heaps
                .as_ref()
                .map_or(0, |heaps| heaps[idx].allocated());
            let left_alloc = left_heaps[idx].allocated();
            if can_swap && right_alloc > left_alloc {
                if let Some(rh) = right_heaps.as_mut() {
                    let dst_heap = &mut rh[idx];
                    dst_heap.reown_on_merge = true;
                    let merged = unsafe {
                        let into = States::new(&right_addrs, offset);
                        let from = SharedStates::new(&left_addrs, offset);
                        aggregation.aggregate.merge(into, from, dst_heap)
                    };
                    dst_heap.reown_on_merge = false;
                    aggregation.located(merged)?;
                    let state_size = aggregation.aggregate.state_size();
                    // SAFETY: both state rows hold `state_size` bytes at `offset`.
                    unsafe {
                        copy_row(right_addr + offset, left_addr + offset, state_size);
                    }
                    std::mem::swap(&mut left_heaps[idx], &mut rh[idx]);
                    // Reclaim the old smaller heap immediately rather than waiting for loop end.
                    rh[idx].clear(false);
                    continue;
                }
            }
            let dst_heap = &mut left_heaps[idx];
            dst_heap.reown_on_merge = true;
            let merged = unsafe {
                let into = States::new(&left_addrs, offset);
                let from = SharedStates::new(&right_addrs, offset);
                aggregation.aggregate.merge(into, from, dst_heap)
            };
            dst_heap.reown_on_merge = false;
            aggregation.located(merged)?;
            if let Some(rh) = right_heaps.as_mut() {
                rh[idx].clear(false);
            }
        }
        drop(right_heaps);
        let total: usize = left_heaps.iter().map(Heap::allocated).sum();
        *left_owned = (total > 0).then_some(left_heaps);
        Ok(())
    }

    /// Combines the owned memory of two merged pieces along with any heaps allocated during merge.
    fn merge_memory(
        &mut self,
        spec: &GroupSpec,
        mut left: PieceMemory,
        mut right: PieceMemory,
    ) -> KernelResult<PieceMemory> {
        let allocator = self.former.allocator().clone();
        if let Some(heaps) = left.owned.take() {
            let mem = Memory { heaps, texts: Arena::new(allocator.clone()) };
            left.shared.push(Arc::try_new_in(mem, allocator.clone())?)?;
        }
        if let Some(heaps) = right.owned.take() {
            let mem = Memory { heaps, texts: Arena::new(allocator.clone()) };
            right
                .shared
                .push(Arc::try_new_in(mem, allocator.clone())?)?;
        }
        let (mut shared, other) = if left.shared.len() < right.shared.len() {
            (right.shared, left.shared)
        } else {
            (left.shared, right.shared)
        };
        shared.extend(other.iter().map(Arc::clone))?;
        if let Some(own) = self.take_heaps(spec)? {
            shared.push(own)?;
        }
        Ok(PieceMemory { owned: None, shared })
    }

    /// Adds the groups `right` to `left` using `heaps`, returning `(merged, added_new_keys)`.
    ///
    /// # Safety
    /// As for [`Exchange::merge_groups`].
    unsafe fn merge_keyed_with_heaps(
        &mut self,
        spec: &GroupSpec,
        left: Held,
        right: Held,
        heaps: &mut [Heap],
    ) -> KernelResult<(Held, bool)> {
        let allocator = self.former.allocator().clone();
        let is_limited = allocator.query_limit().is_some();
        if is_limited {
            let mut drop_all = Excess::new(usize::MAX);
            self.merging = None;
            self.table = None;
            renew_spares(&mut self.spare_keys, &mut drop_all);
            renew_spares(&mut self.spare_states, &mut drop_all);
        }
        let mut local_work = is_limited.then(|| Merging::new(spec, &allocator));
        if !is_limited && self.merging.is_none() {
            let work = Merging::new(spec, &allocator);
            self.merging = Some(Box::try_new_in(work, allocator.clone())?);
        }
        let mut table = match left {
            Held::Table(table) => table,
            Held::Rows(rows) => {
                let mut table = match self.table.take() {
                    Some(table) => table,
                    None => Box::try_new_in(
                        Groups::new(spec, self.tier, &allocator)?,
                        allocator.clone(),
                    )?,
                };
                let work = match (&mut local_work, self.merging.as_deref_mut()) {
                    (Some(work), _) | (None, Some(work)) => work,
                    (None, None) => {
                        return Err(KernelError::invalid("missing merge workspace"));
                    }
                };
                // SAFETY: forwarded to the caller, here and below.
                unsafe { table.merge(spec, &rows.run(), false, work, heaps) }?;
                let StoredGroups { keys, states } = *rows;
                recycle_spare(&mut self.spare_keys, keys, &allocator);
                recycle_spare(&mut self.spare_states, states, &allocator);
                table
            }
            Held::Single { .. } | Held::Failed | Held::Borrowed => {
                self.recycle_held(right);
                return Err(KernelError::invalid(
                    "cannot merge a failed, borrowed, or keyless stream group piece with keys",
                ));
            }
        };
        let work = match (&mut local_work, self.merging.as_deref_mut()) {
            (Some(work), _) | (None, Some(work)) => work,
            (None, None) => {
                return Err(KernelError::invalid("missing merge workspace"));
            }
        };
        let before_len = table.len();
        let right_run = right.run();
        unsafe { table.merge(spec, &right_run, false, work, heaps) }?;
        let added_new_keys = table.len() > before_len;
        drop(local_work);
        self.recycle_held(right);
        if table.len() < TABLE_GROUPS {
            let keys = self.take_keys(spec.key_size())?;
            let states = self.take_states(spec.state_size)?;
            let mut rows = table.take_with(keys, states)?;
            if is_limited {
                drop(table);
                let _ = rows.keys.trim();
                let _ = rows.states.trim();
            } else {
                self.table = Some(table);
            }
            Ok((
                Held::Rows(Box::try_new_in(rows, allocator)?),
                added_new_keys,
            ))
        } else {
            Ok((Held::Table(table), added_new_keys))
        }
    }

    /// Adds the groups `right` to `left`, consuming `right` so its buffers release promptly.
    ///
    /// # Safety
    /// What they point at lasts as long as the result, and no one uses the states of `right`
    /// afterwards.
    unsafe fn merge_groups(
        &mut self,
        spec: &GroupSpec,
        mut left: Held,
        right: Held,
    ) -> KernelResult<Held> {
        if spec.keys.is_none() {
            let (into, from) = (left.states_mut(), right.run().states);
            // SAFETY: both have the only group of a bucket; the rest is up to the caller.
            unsafe { merge_states(spec, &[into], &[from], &mut self.heaps) }?;
            self.recycle_held(right);
            return Ok(left);
        }
        let allocator = self.former.allocator().clone();
        let mut heaps = std::mem::replace(&mut self.heaps, AcVec::new_in(allocator));
        let res = unsafe { self.merge_keyed_with_heaps(spec, left, right, &mut heaps) };
        self.heaps = heaps;
        res.map(|(held, _)| held)
    }

    /// Puts new heaps in the place of those that have anything, and returns these.
    fn take_heaps(&mut self, spec: &GroupSpec) -> KernelResult<Option<Arc<Memory, QdbAllocator>>> {
        if self.allocated() == 0 {
            return Ok(None);
        }
        let allocator = self.former.allocator().clone();
        let heaps = heaps_of_groups(spec, self.hash_seed, &allocator)?;
        let memory = Memory {
            heaps: std::mem::replace(&mut self.heaps, heaps),
            texts: Arena::new(allocator.clone()),
        };
        Ok(Some(Arc::try_new_in(memory, allocator)?))
    }
}

fn take_spare(
    spares: &mut AcVec<RowArray>,
    stride: usize,
    allocator: &QdbAllocator,
) -> KernelResult<RowArray> {
    if allocator.query_limit().is_some() {
        let mut drop_all = Excess::new(usize::MAX);
        renew_spares(spares, &mut drop_all);
        let mut array = RowArray::new(stride, allocator)?;
        array.grow_little();
        return Ok(array);
    }
    while let Some(mut array) = pop(spares) {
        if array.stride() == stride && array.shares_accounts(allocator) {
            array.clear();
            return Ok(array);
        }
    }
    RowArray::new(stride, allocator)
}

fn recycle_spare(spares: &mut AcVec<RowArray>, mut array: RowArray, allocator: &QdbAllocator) {
    if allocator.query_limit().is_none()
        && spares.len() < MAX_SPARE_ARRAYS
        && array.capacity() > 0
        && array.shares_accounts(allocator)
    {
        array.clear();
        if spares.push(array).is_err() {
            let _ = crate::allocator::take_last_alloc_error();
        }
    }
}

#[cfg(test)]
mod tests {
    use super::{recycle_spare, take_spare, MAX_SPARE_ARRAYS};
    use crate::allocator::{AcVec, TestAllocatorState};
    use crate::kernel::row_store::RowArray;

    #[test]
    fn spares_recycle_when_unlimited_and_drop_under_query_limit() {
        let tas = TestAllocatorState::new().with_memory_tracker();
        let alloc = tas.allocator();
        let mut spares = AcVec::new_in(alloc.clone());

        // Unlimited query: retains up to MAX_SPARE_ARRAYS buffers and reuses their capacity.
        for _ in 0..MAX_SPARE_ARRAYS + 2 {
            let mut arr = RowArray::new(16, &alloc).unwrap();
            arr.extend(64).unwrap();
            recycle_spare(&mut spares, arr, &alloc);
        }
        assert_eq!(spares.len(), MAX_SPARE_ARRAYS);
        let reused = take_spare(&mut spares, 16, &alloc).unwrap();
        assert!(reused.capacity() >= 64);
        assert_eq!(reused.len(), 0);
        assert_eq!(spares.len(), MAX_SPARE_ARRAYS - 1);
        drop(reused);

        // Tight query memory limit: take_spare clears cached spares and recycle_spare drops buffers.
        tas.set_tracker_limit(1 << 20);
        let fresh = take_spare(&mut spares, 16, &alloc).unwrap();
        assert_eq!(fresh.capacity(), 0);
        assert!(spares.is_empty());
        drop(fresh);

        let used_before = tas.tracker_used();
        let mut arr = RowArray::new(16, &alloc).unwrap();
        arr.extend(256).unwrap();
        assert!(tas.tracker_used() > used_before);
        recycle_spare(&mut spares, arr, &alloc);
        assert!(spares.is_empty());
        assert_eq!(tas.tracker_used(), used_before);

        drop(spares);
        assert_eq!(tas.rss_mem_used(), 0);
    }
}
