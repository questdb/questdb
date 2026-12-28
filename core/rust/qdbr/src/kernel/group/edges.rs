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
use crate::kernel::error::{KernelError, KernelResult};
use crate::kernel::expr::arena::Arena;
use crate::kernel::group::hash::new_heaps;
use crate::kernel::group::spec::GroupSpec;
use crate::kernel::group::stream::StreamSpec;
use crate::kernel::group::table::{merge_states, GroupRun, Groups, Merging, StoredGroups};
use crate::kernel::key_columns::has_same_key;
use crate::kernel::key_spec::KeySpec;
use crate::kernel::lists::{Excess, Renew};
use crate::kernel::row_store::RowArray;
use crate::kernel::simd::Tier;
use crate::kernel::BATCH_ROWS;
use std::sync::{Arc, Mutex, MutexGuard, PoisonError};

/// What the groups of a [`Piece`] point at.
struct Memory {
    _heaps: AcVec<Heap>,
    _texts: Arena,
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

/// The groups of a [`Piece`].
#[allow(clippy::large_enum_variant)] // few pieces are there at once
enum Held {
    Rows(StoredGroups),
    Table(Groups),
    /// A bucket whose update or merge failed with a query error. It holds no groups and only
    /// carries `Piece::bucket` so earlier morsels with a different bucket still close and emit.
    Failed,
}

impl Held {
    fn run(&self) -> GroupRun {
        match self {
            Held::Rows(rows) => rows.run(),
            Held::Table(table) => table.run(),
            Held::Failed => GroupRun::EMPTY,
        }
    }
}

/// The groups of a bucket in one or more morsels.
pub(super) struct Piece {
    /// The key of the bucket.
    pub bucket: RowArray,
    groups: Held,
    memory: AcVec<Arc<Memory, QdbAllocator>>,
}

impl Piece {
    pub fn groups(&self) -> GroupRun {
        self.groups.run()
    }

    pub fn is_failed(&self) -> bool {
        matches!(self.groups, Held::Failed)
    }

    fn failed(bucket: RowArray, memory: AcVec<Arc<Memory, QdbAllocator>>) -> Self {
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
    /// A slot without a run is free.
    waiting: Mutex<AcVec<Option<Run>>>,
}

// SAFETY: the raw pointers of the pieces lead into memory that these own.
unsafe impl Send for StreamGrouping {}
// SAFETY: as above; the mutex guards the pieces.
unsafe impl Sync for StreamGrouping {}

impl Renew for StreamGrouping {
    fn renew(&mut self, excess: &mut Excess) {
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
                    let piece = slot
                        .take()
                        .and_then(|other| other.piece)
                        .filter(|piece| !piece.is_failed());
                    if place == 0 || query_error.is_none() {
                        complete[place] = piece;
                    }
                }
            }
            let Some(other) = same else {
                if run.is_complete() {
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
                    let failed = if left.is_failed() { left } else { right };
                    (Some(Piece::failed(failed.bucket, failed.memory)), None)
                }
                (Some(left), Some(right)) => {
                    let Piece { bucket, groups, memory: left_memory } = left;
                    // SAFETY: the pieces are complete, this is the only use of their states, and
                    // what they point at stays with the result.
                    match unsafe { exchange.merge_groups(&spec.groups, groups, &right.groups()) } {
                        Ok(groups) => {
                            let memory =
                                exchange.merge_memory(&spec.groups, left_memory, right.memory)?;
                            (Some(Piece { bucket, groups, memory }), right_edge)
                        }
                        Err(error) if error.is_query() => {
                            if query_error.is_none() {
                                query_error = Some(error);
                            }
                            complete[2] = None;
                            (Some(Piece::failed(bucket, left_memory)), None)
                        }
                        Err(error) => return Err(error),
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
            .filter(|piece| !piece.is_failed()))
    }
}

fn lock<T>(shared: &Mutex<T>) -> KernelResult<MutexGuard<'_, T>> {
    shared
        .lock()
        .map_err(|_| KernelError::invalid("a thread of the GROUP BY panicked"))
}

/// Heaps for the aggregates of groups that go out one after another.
fn heaps_of_groups(spec: &GroupSpec, allocator: &QdbAllocator) -> KernelResult<AcVec<Heap>> {
    let mut heaps = new_heaps(spec.aggregations.len(), allocator)?;
    heaps.iter_mut().for_each(|heap| heap.limits_groups = true);
    Ok(heaps)
}

fn is_same_bucket(key: &KeySpec, a: &Piece, b: &Piece) -> KernelResult<bool> {
    let (a, b) = (a.bucket.row(0) as *const u8, b.bucket.row(0) as *const u8);
    // SAFETY: both are keys of buckets, whose texts the pieces keep.
    unsafe { has_same_key(&key.shape, &key.layout, a, b) }
}

fn is_bucket_before(key: &KeySpec, a: &Piece, b: &Piece) -> KernelResult<bool> {
    let field = key.layout.field(0)?;
    if !field.ty.is_timestamp() || field.offset + size_of::<i64>() > key.layout.stride() {
        return Err(KernelError::invalid("a strict bucket that is no timestamp"));
    }
    // SAFETY: both rows follow `key.layout`, whose field 0 is an `i64` timestamp at `field.offset`.
    let (a, b) = unsafe {
        let a = (a.bucket.row(0) as *const u8).add(field.offset) as *const i64;
        let b = (b.bucket.row(0) as *const u8).add(field.offset) as *const i64;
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
    merging: Option<Merging>,
    table: Option<Groups>,
    tier: Tier,
}

impl Renew for Exchange {
    fn renew(&mut self, excess: &mut Excess) {
        self.heaps.iter_mut().for_each(|own| own.renew(excess));
        self.first = 0;
        self.former.renew(excess);
        // only the morsels of long buckets need them
        self.merging = None;
        self.table = None;
    }
}

impl Exchange {
    pub fn new(spec: &GroupSpec, tier: Tier, allocator: &QdbAllocator) -> KernelResult<Self> {
        Ok(Self {
            heaps: heaps_of_groups(spec, allocator)?,
            first: 0,
            former: AcVec::new_in(allocator.clone()),
            merging: None,
            table: None,
            tier,
        })
    }

    /// Drops what the groups of the last morsel point at.
    pub fn clear(&mut self) {
        for heap in self.heaps.iter_mut() {
            heap.clear(false);
        }
        self.first = 0;
        self.former.clear();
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

    /// Lets go of the former heaps that only the first `gone` groups of the morsel point at.
    pub fn drop_former(&mut self, gone: usize) {
        let former = self.former.iter();
        let count = former.take_while(|former| former.groups <= gone).count();
        self.former.rotate_left(count);
        self.former.truncate(self.former.len() - count);
    }

    /// Makes groups of the driver a piece, whose keys have the texts `texts`: those from the
    /// group `first` of the morsel on, which it had when the heaps became new.
    pub fn piece(
        &mut self,
        bucket: RowArray,
        first: usize,
        groups: StoredGroups,
        texts: Arena,
    ) -> KernelResult<Piece> {
        let allocator = self.former.allocator();
        let former = self.former.iter().filter(|former| former.groups > first);
        let mut memory = AcVec::new_in(allocator.clone());
        memory.extend(former.map(|former| Arc::clone(&former.memory)))?;
        if texts.taken() > 0 {
            let texts = Memory {
                _heaps: AcVec::new_in(allocator.clone()),
                _texts: texts,
            };
            memory.push(Arc::try_new_in(texts, allocator.clone())?)?;
        }
        let groups = Held::Rows(groups);
        Ok(Piece { bucket, groups, memory })
    }

    /// Makes a failed marker for `bucket`, whose key texts live in `texts`.
    pub fn failed_piece(&self, bucket: RowArray, texts: Arena) -> KernelResult<Piece> {
        let allocator = self.former.allocator();
        let mut memory = AcVec::new_in(allocator.clone());
        if texts.taken() > 0 {
            let texts = Memory {
                _heaps: AcVec::new_in(allocator.clone()),
                _texts: texts,
            };
            memory.push(Arc::try_new_in(texts, allocator.clone())?)?;
        }
        Ok(Piece::failed(bucket, memory))
    }

    /// Combines the owned memory of two merged pieces along with any heaps allocated during merge.
    fn merge_memory(
        &mut self,
        spec: &GroupSpec,
        left: AcVec<Arc<Memory, QdbAllocator>>,
        right: AcVec<Arc<Memory, QdbAllocator>>,
    ) -> KernelResult<AcVec<Arc<Memory, QdbAllocator>>> {
        let (mut memory, other) = if left.len() < right.len() {
            (right, left)
        } else {
            (left, right)
        };
        memory.extend(other.iter().map(Arc::clone))?;
        if let Some(own) = self.take_heaps(spec)? {
            memory.push(own)?;
        }
        Ok(memory)
    }

    /// Adds the groups `right` to `left`.
    ///
    /// # Safety
    /// What they point at lasts as long as the result, and no one uses the states of `right`
    /// afterwards.
    unsafe fn merge_groups(
        &mut self,
        spec: &GroupSpec,
        left: Held,
        right: &GroupRun,
    ) -> KernelResult<Held> {
        if spec.keys.is_none() {
            let (into, from) = (left.run().states, right.states);
            // SAFETY: both have the only group of a bucket; the rest is up to the caller.
            unsafe { merge_states(spec, &[into], &[from], &mut self.heaps) }?;
            return Ok(left);
        }
        let allocator = self.former.allocator();
        let work = match &mut self.merging {
            Some(work) => work,
            none => none.insert(Merging::new(spec, allocator)),
        };
        let mut table = match left {
            Held::Table(table) => table,
            Held::Rows(rows) => {
                let mut table = match self.table.take() {
                    Some(table) => table,
                    None => Groups::new(spec, self.tier, allocator)?,
                };
                // SAFETY: forwarded to the caller, here and below.
                unsafe { table.merge(spec, &rows.run(), false, work, &mut self.heaps) }?;
                table
            }
            Held::Failed => {
                return Err(KernelError::invalid(
                    "cannot merge a failed stream group piece",
                ));
            }
        };
        unsafe { table.merge(spec, right, false, work, &mut self.heaps) }?;
        if table.len() < TABLE_GROUPS {
            let rows = table.take()?;
            self.table = Some(table);
            Ok(Held::Rows(rows))
        } else {
            Ok(Held::Table(table))
        }
    }

    /// Puts new heaps in the place of those that have anything, and returns these.
    fn take_heaps(&mut self, spec: &GroupSpec) -> KernelResult<Option<Arc<Memory, QdbAllocator>>> {
        if self.allocated() == 0 {
            return Ok(None);
        }
        let allocator = self.former.allocator().clone();
        let heaps = heaps_of_groups(spec, &allocator)?;
        let memory = Memory {
            _heaps: std::mem::replace(&mut self.heaps, heaps),
            _texts: Arena::new(allocator.clone()),
        };
        Ok(Some(Arc::try_new_in(memory, allocator)?))
    }
}
