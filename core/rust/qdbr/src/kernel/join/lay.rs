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

//! How a task brings the rows of a partition to their place.
//!
//! With a hashed index the rows are hashed and counted per slot, the counts become the
//! entries, and each row moves behind those of its slot. Then the rows of a key come
//! together, and a table that folds keeps the few that it needs.
//!
//! In a table in the order of its keys the keys get their numbers first. A row alone with its
//! key moves to the number. Else the rows are counted per number, and move behind those of
//! the numbers before.

use crate::allocator::{AcVec, QdbAllocator};
use crate::kernel::error::{KernelError, KernelResult};
use crate::kernel::hash::tag_of;
use crate::kernel::join::collect::{move_failed, move_failures, Source};
use crate::kernel::join::fold::{with_choice, Choice, Fold};
use crate::kernel::join::heavy::HeavyKey;
use crate::kernel::join::index::{address_of, distance, entry_of, rows_of, Hashed, Index, MANY};
use crate::kernel::join::places::{Counted, Numbering, Ordered, Ranks};
use crate::kernel::join::spec::JoinSpec;
use crate::kernel::key_columns::{hash_rows, with_word, KeyForm, StoredWord};
use crate::kernel::lists::{Excess, Renew};
use crate::kernel::prefetch::prefetch_read;
use crate::kernel::row_store::{copy_row, Block, FailedCells, RowBuffer, RowRun};
use crate::kernel::simd::{dispatch, Tier, CHUNK};
use crate::kernel::sort::run::Loop;
use std::hint::select_unpredictable;
use std::ops::Range;

/// The bytes of a partition from which its layout asks for memory ahead.
const FAR_BYTES: usize = 1 << 20;

/// Memory of a driver that every task it runs uses. A list whose memory is too small frees it
/// before it takes as much as a task needs, and no more: a build under a memory limit relies on
/// it, see `lay_together` of the build.
pub struct Scratch {
    hashes: AcVec<u64>,
    places: AcVec<u32>,
    runs: AcVec<RowRun>,
    rows: AcVec<u8>,
    order: AcVec<(u64, u32)>,
    pub(super) utf8_buf: AcVec<u8>,
}

impl Renew for Scratch {
    fn renew(&mut self, excess: &mut Excess) {
        self.hashes.renew(excess);
        self.places.renew(excess);
        self.runs.renew(excess);
        self.rows.renew(excess);
        self.order.renew(excess);
        self.utf8_buf.renew(excess);
    }
}

impl Scratch {
    pub fn allocator(&self) -> &QdbAllocator {
        self.hashes.allocator()
    }

    /// Moves the memory out.
    pub fn take(&mut self) -> Self {
        let empty = Self::new(self.allocator());
        std::mem::replace(self, empty)
    }

    pub fn new(allocator: &QdbAllocator) -> Self {
        Self {
            hashes: AcVec::new_in(allocator.clone()),
            places: AcVec::new_in(allocator.clone()),
            runs: AcVec::new_in(allocator.clone()),
            rows: AcVec::new_in(allocator.clone()),
            order: AcVec::new_in(allocator.clone()),
            utf8_buf: AcVec::new_in(allocator.clone()),
        }
    }
}

/// Empties `list` and makes room for `len` values.
fn make_room<T>(list: &mut AcVec<T>, len: usize) -> KernelResult<()> {
    list.clear();
    if list.capacity() < len {
        let allocator = list.allocator().clone();
        *list = AcVec::new_in(allocator.clone());
        *list = AcVec::with_capacity_in(len, allocator)?;
    }
    Ok(())
}

/// The rows of a partition as the drivers collected them.
pub struct Collection {
    pub partition: usize,
    pub buffers: AcVec<RowBuffer>,
    /// Borrowed pre-sliced row runs (used when an `Ordered` build skips `split_by` on
    /// pre-sorted sources; empty on buffer-owned paths).
    pub runs: AcVec<RowRun>,
    /// The number of its first row in an [`Ordered`] table: that of the rows in the partitions
    /// before.
    pub first: usize,
    /// Where its rows go, with a row to spare behind them, or `None` for memory of their own.
    pub start: Option<u64>,
    /// The keys whose rows later tasks move, which are not in the buffers, by their word.
    pub keys: AcVec<HeavyKey>,
    /// The failed values of the rows, for rows that moved since the drivers noted them.
    pub failed: Option<FailedCells>,
}

/// A partition whose rows are at their place, but for those of the heavy keys.
pub struct Laid {
    /// The memory of the rows, unless they went to [`Collection::start`].
    pub block: Option<Block>,
    pub start: u64,
    pub rows: usize,
    /// The keys whose rows are missing, each with where they start.
    pub keys: AcVec<HeavyKey>,
    pub failed: FailedCells,
    /// Whether some key has two rows.
    pub has_repeats: bool,
    /// Whether two different keys have the same word.
    pub has_collisions: bool,
    /// Whether the numbers of the keys of an [`Ordered`] table are not those of the rows.
    pub needs_entries: bool,
}

/// Lays out a partition and writes its entries.
///
/// # Safety
/// The rows in `collection` are of the layout of `spec`, and those of `sources` that belong
/// to the partition. No other task touches their room at [`Collection::start`], the entries of
/// their keys, nor those of the partition in a hashed index.
pub unsafe fn lay(
    spec: &JoinSpec,
    index: &Index,
    fold: Option<Fold>,
    collection: Collection,
    sources: &[Source],
    tier: Tier,
    scratch: &mut Scratch,
) -> KernelResult<Laid> {
    let allocator = scratch.allocator().clone();
    let stride = spec.layout.stride();
    let Collection {
        partition,
        mut buffers,
        runs: borrowed_runs,
        first,
        start,
        keys,
        mut failed,
    } = collection;
    if let Some(failed) = &mut failed {
        failed.sort();
    }
    scratch.runs.clear();
    let mut own_rows = 0;
    for buffer in buffers.iter_mut() {
        own_rows += buffer.count(stride);
        buffer.runs(stride, &mut scratch.runs)?;
    }
    for &run in borrowed_runs.iter() {
        own_rows += run.rows;
        scratch.runs.push(run)?;
    }
    let rows = own_rows + keys.iter().map(|key| key.rows).sum::<usize>();
    let (block, start) = match start {
        Some(start) => (None, start),
        None => {
            // and a row whose word ends the walk over the last key
            let block = Block::new((rows + 1) * stride, &allocator)?;
            let start = block.ptr() as u64;
            (Some(block), start)
        }
    };
    let mut layout = Layout {
        spec,
        fold,
        tier,
        stride,
        start,
        end: start + (rows * stride) as u64,
        is_far: rows * stride > FAR_BYTES,
        failures: failed
            .as_ref()
            .map_or(Failures::Noted(sources), Failures::Moved),
        failed: FailedCells::new(&allocator),
        buffers,
        has_repeats: !keys.is_empty(),
        has_collisions: false,
        needs_entries: false,
        keys,
    };
    // SAFETY: forwarded to the caller, in this block.
    unsafe {
        with_word!(spec.keys.form(), W => match index {
            Index::Hashed(index) => {
                let lay = #[inline(always)]
                || layout.lay_hashed::<W>(index, partition, scratch);
                dispatch(tier, Loop(lay))?
            }
            Index::Ordered(index) => {
                let part_range = index.partitions().places(partition);
                let part_base = part_range.start;
                let place_bytes = own_rows.saturating_mul(size_of::<u32>());
                let can_cache = own_rows > 0
                    && part_range.end.saturating_sub(part_base) <= u32::MAX as u64 + 1
                    && (scratch.places.capacity() >= own_rows || allocator.has_room(place_bytes));
                if can_cache {
                    make_room(&mut scratch.places, own_rows)?;
                    scratch.places.resize(own_rows, 0)?;
                } else {
                    scratch.places.clear();
                }
                let Scratch { runs, places, .. } = scratch;
                let mut cached = can_cache.then_some(&mut places[..]);
                let lay = #[inline(always)]
                || {
                    layout.lay_ordered::<W>(
                        index,
                        partition,
                        first,
                        runs,
                        part_base,
                        cached.as_deref_mut(),
                        &allocator,
                    )
                };
                dispatch(tier, Loop(lay))?
            }
            Index::Set(_) => return Err(KernelError::invalid("rows for a table without any")),
        });
    }
    // in the order in which they came
    layout.keys.sort_unstable_by_key(|key| key.word);
    Ok(Laid {
        rows: (layout.end - start) as usize / stride,
        keys: layout.keys,
        failed: layout.failed,
        has_repeats: layout.has_repeats,
        has_collisions: layout.has_collisions,
        needs_entries: layout.needs_entries,
        block,
        start,
    })
}

/// Where the failed values of the collected rows are noted.
#[derive(Copy, Clone)]
enum Failures<'a> {
    /// With the drivers that collected the rows.
    Noted(&'a [Source]),
    /// Together, as the rows moved since.
    Moved(&'a FailedCells),
}

impl Failures<'_> {
    fn is_empty(self) -> bool {
        match self {
            Self::Noted(sources) => sources.iter().all(|source| source.failed.is_empty()),
            Self::Moved(failed) => failed.is_empty(),
        }
    }

    /// Adds the failed values of the row at `from` to `target`, as those of the row at `to`.
    fn move_to(self, from: u64, to: u64, target: &mut FailedCells) -> KernelResult<()> {
        match self {
            Self::Noted(sources) => move_failures(sources, from, to, target),
            Self::Moved(failed) => move_failed(failed, from, to, target),
        }
    }
}

/// The layout of one partition, while it is made.
struct Layout<'a> {
    spec: &'a JoinSpec,
    fold: Option<Fold>,
    tier: Tier,
    stride: usize,
    /// Where the rows start and end.
    start: u64,
    end: u64,
    is_far: bool,
    /// The failed values of the collected rows, and those of the rows at their place.
    failures: Failures<'a>,
    failed: FailedCells,
    /// The memory of the collected rows.
    buffers: AcVec<RowBuffer>,
    /// The heavy keys, each with room for its rows.
    keys: AcVec<HeavyKey>,
    has_repeats: bool,
    has_collisions: bool,
    needs_entries: bool,
}

impl Layout<'_> {
    /// Lays out the partition by hash.
    ///
    /// # Safety
    /// The rows start with a `W`, and no other task touches the slots of the partition, for
    /// this and all methods.
    #[inline(always)]
    unsafe fn lay_hashed<W: StoredWord>(
        &mut self,
        index: &Hashed,
        partition: usize,
        scratch: &mut Scratch,
    ) -> KernelResult<()> {
        if (self.end + self.stride as u64) >> 48 != 0 {
            return Err(KernelError::invalid("an address of more than 48 bits"));
        }
        // SAFETY: forwarded to the caller, in this block.
        unsafe {
            self.count(index, &scratch.runs, &mut scratch.hashes)?;
            self.place(index, partition);
            self.fill(index, &scratch.runs, &scratch.hashes)?;
            // the rows are at their place: a long slot takes their memory to sort its own
            self.buffers.clear();
            self.group::<W>(index, partition, scratch)?;
            if let Some(fold) = self.fold {
                with_choice!(fold, choice => {
                    let mut choice = choice;
                    self.fold::<W>(index, partition, &mut choice)?
                });
            }
            self.end_last_key::<W>();
        }
        Ok(())
    }

    /// Hashes the rows and counts them per slot.
    ///
    /// # Safety
    /// As for [`Layout::lay_hashed`].
    #[inline(always)]
    unsafe fn count(
        &mut self,
        index: &Hashed,
        runs: &[RowRun],
        hashes: &mut AcVec<u64>,
    ) -> KernelResult<()> {
        let (slots, stride, is_far) = (index.slots(), self.stride, self.is_far);
        let (form, tier) = (self.spec.keys.form(), self.tier);
        make_room(hashes, runs.iter().map(|run| run.rows).sum())?;
        let mut chunk = [0; CHUNK];
        for run in runs {
            for first in (0..run.rows).step_by(CHUNK) {
                let len = CHUNK.min(run.rows - first);
                let start = run.start as u64 + (first * stride) as u64;
                // SAFETY: the rows are written (caller).
                unsafe { hash_rows(form, tier, start, stride, len, &mut chunk) };
                let own = chunk.get(..len).unwrap_or_default();
                if is_far {
                    let ask = |&hash: &u64| prefetch_read(slots.entry(slots.of(hash)));
                    own.iter().for_each(ask);
                }
                for &hash in own {
                    // SAFETY: the entry is one of the index, and the task's own.
                    unsafe { *slots.entry(slots.of(hash)) += 1 };
                }
                hashes.extend_from_slice(own)?;
            }
        }
        for key in self.keys.iter() {
            // SAFETY: as above.
            unsafe { *slots.entry(slots.of(key.hash)) += key.rows as u64 };
        }
        Ok(())
    }

    /// Turns the counts into entries that lead to the end of their rows, and makes room for
    /// the rows of the heavy keys, at the end of their slot.
    ///
    /// # Safety
    /// As for [`Layout::count`], which ran.
    #[inline(always)]
    unsafe fn place(&mut self, index: &Hashed, partition: usize) {
        let stride = self.stride as u64;
        let slots = index.slots();
        let mut at = self.start;
        for slot in index.partition(partition) {
            let entry = slots.entry(slot);
            // SAFETY: the slot is one of the partition's.
            unsafe {
                let rows = *entry;
                at += rows * stride;
                *entry = select_unpredictable(rows == 0, 0, entry_of(at, rows));
            }
        }
        index.set_end(partition, self.end);
        for key in self.keys.iter_mut() {
            let entry = slots.entry(slots.of(key.hash));
            // SAFETY: as above.
            unsafe {
                *entry -= distance(key.rows * self.stride);
                *entry |= tag_of(key.hash) as u64;
                key.start = address_of(*entry);
            }
        }
    }

    /// Moves each row to its place. The rows of a slot fill it from its end, in the reverse
    /// of their order, so they keep the order, and the entry ends up at the first.
    ///
    /// # Safety
    /// As for [`Layout::place`], which ran.
    #[inline(always)]
    unsafe fn fill(&mut self, index: &Hashed, runs: &[RowRun], hashes: &[u64]) -> KernelResult<()> {
        let (slots, step) = (index.slots(), distance(self.stride));
        let mut left = hashes;
        // SAFETY: the entries are the task's own, and as many rows as an entry counted take
        // room from it.
        unsafe {
            self.move_rows(
                runs,
                #[inline(always)]
                |_, targets| {
                    let hashes;
                    (left, hashes) = left.split_at(left.len() - targets.len());
                    for (&hash, target) in hashes.iter().zip(targets).rev() {
                        let entry = slots.entry(slots.of(hash));
                        let at = (*entry - step) | tag_of(hash) as u64;
                        *entry = at;
                        *target = address_of(at);
                    }
                },
            )
        }
    }

    /// Moves the rows of `runs`, from the last chunk of them to the first, to the addresses
    /// that `place` writes for the rows from an address on.
    ///
    /// # Safety
    /// The rows are written, and each target is room for one that no other gets.
    #[inline(always)]
    unsafe fn move_rows(
        &mut self,
        runs: &[RowRun],
        mut place: impl FnMut(u64, &mut [u64]),
    ) -> KernelResult<()> {
        let mut targets = [0u64; CHUNK];
        for run in runs.iter().rev() {
            for first in (0..run.rows).step_by(CHUNK).rev() {
                let from = run.start as u64 + (first * self.stride) as u64;
                let len = CHUNK.min(run.rows - first);
                let targets = targets.get_mut(..len).unwrap_or_default();
                place(from, targets);
                if self.is_far {
                    for &target in targets.iter() {
                        prefetch_read(target as *const u8);
                    }
                }
                // SAFETY: forwarded to the caller.
                unsafe { copy_rows(from, targets, self.stride) };
                if !self.failures.is_empty() {
                    self.move_failures(from, targets)?;
                }
            }
        }
        self.failed.sort();
        Ok(())
    }

    /// Lays out the partition in the order of its keys, from the row `first` of the table on.
    ///
    /// # Safety
    /// As for [`Layout::lay_hashed`], for the places of the partition.
    #[inline(always)]
    #[allow(clippy::too_many_arguments)]
    unsafe fn lay_ordered<W: StoredWord>(
        &mut self,
        index: &Ordered,
        partition: usize,
        first: usize,
        runs: &[RowRun],
        part_base: u64,
        mut cached_places: Option<&mut [u32]>,
        allocator: &QdbAllocator,
    ) -> KernelResult<()> {
        let end = self.end;
        // SAFETY: forwarded to the caller, in this block.
        unsafe {
            match index.numbering(partition) {
                Numbering::Places(entries, places) => {
                    self.order::<W, _>(
                        index,
                        entries,
                        places,
                        first,
                        runs,
                        part_base,
                        cached_places,
                        false,
                    )?;
                }
                Numbering::Ranks(ranks) => {
                    let heavy = self.keys.iter().map(|key| key.word);
                    let from = first as u64;
                    let (to, has_repeats) = index.rank::<W>(
                        ranks,
                        partition,
                        runs,
                        heavy,
                        from,
                        cached_places.as_deref_mut().map(|buf| (part_base, buf)),
                    );
                    if has_repeats || !self.keys.is_empty() {
                        let entries = index.rank_entries(ranks, allocator)?;
                        self.order::<W, _>(
                            index,
                            entries,
                            from..to,
                            first,
                            runs,
                            part_base,
                            cached_places,
                            true,
                        )?;
                    } else {
                        self.put::<W>(index, ranks, runs, part_base, cached_places.as_deref())?;
                    }
                }
            }
            // else the first row of the next partition ends it, which has another key
            if self.end < end || end == index.row(index.rows()) {
                self.end_last_key::<W>();
            }
        }
        Ok(())
    }

    /// Moves each row to the number of its key, which has no other.
    ///
    /// # Safety
    /// As for [`Layout::lay_ordered`], and the keys have their ranks.
    #[inline(always)]
    unsafe fn put<W: StoredWord>(
        &mut self,
        index: &Ordered,
        ranks: Ranks,
        runs: &[RowRun],
        part_base: u64,
        cached_places: Option<&[u32]>,
    ) -> KernelResult<()> {
        let (places, stride) = (index.places(), self.stride);
        // the first key counts as 1
        let before = index.row(0).wrapping_sub(stride as u64);
        // SAFETY: forwarded to the caller, in this block.
        unsafe {
            if let Some(mut left) = cached_places {
                self.move_rows(
                    runs,
                    #[inline(always)]
                    |_, targets| {
                        let rels;
                        (left, rels) = left.split_at(left.len() - targets.len());
                        for (target, &rel) in targets.iter_mut().zip(rels) {
                            let place = part_base.wrapping_add(rel as u64);
                            *target = before.wrapping_add(ranks.count_to(place).0 * stride as u64);
                        }
                    },
                )
            } else {
                let mut own = [0; CHUNK];
                self.move_rows(
                    runs,
                    #[inline(always)]
                    |from, targets| {
                        places.of_rows::<W>(from, stride, targets.len(), &mut own);
                        for (target, &place) in targets.iter_mut().zip(&own) {
                            *target = before.wrapping_add(ranks.count_to(place).0 * stride as u64);
                        }
                    },
                )
            }
        }
    }

    /// Orders the rows by the numbers of their keys, which are in `numbers`, by counting those
    /// of each. When `cached_places` is `Some` and `has_cached` is `true`, `cached_places` already
    /// holds `(place - part_base) as u32` from `Ordered::rank`; otherwise Pass 1 computes and
    /// retains `(place - part_base) as u32` (or directly replaces them with `number as u32` for
    /// ranked entries) so `move_rows` avoids re-reading keys and recomputing places/ranks.
    ///
    /// # Safety
    /// As for [`Layout::lay_ordered`], and the entries of the numbers are the task's own.
    #[inline(always)]
    #[allow(clippy::too_many_arguments)]
    unsafe fn order<W: StoredWord, E: Counted>(
        &mut self,
        index: &Ordered,
        entries: E,
        numbers: Range<u64>,
        first: usize,
        runs: &[RowRun],
        part_base: u64,
        mut cached_places: Option<&mut [u32]>,
        has_cached: bool,
    ) -> KernelResult<()> {
        let (places, start, stride) = (index.places(), index.row(0), self.stride);
        let mut own = [0; CHUNK];
        // SAFETY: forwarded to the caller, in this block. The number of a row is below that of
        // the rows of the table, which fits a u32.
        unsafe {
            if let Some(buf) = cached_places.as_deref_mut() {
                if has_cached {
                    // `buf` holds `(place - part_base) as u32` from `Ordered::rank`.
                    // Compute `number` once per row and overwrite `buf` with `number as u32`
                    // (fits `u32` because `number < index.rows() <= u32::MAX`) so `move_rows`
                    // skips both key reads and `ranks.count_to`.
                    for slot in buf.iter_mut() {
                        let place = part_base.wrapping_add(*slot as u64);
                        let number = entries.number(place);
                        *slot = number as u32;
                        *entries.entry(number).0 += 1;
                    }
                } else {
                    let mut out_pos = 0usize;
                    for run in runs {
                        for from in (0..run.rows).step_by(CHUNK) {
                            let len = CHUNK.min(run.rows - from);
                            let from = run.start as u64 + (from * stride) as u64;
                            places.of_rows::<W>(from, stride, len, &mut own);
                            let chunk = own.get(..len).unwrap_or_default();
                            if let Some(dst) = buf.get_mut(out_pos..out_pos + len) {
                                for (slot, &place) in dst.iter_mut().zip(chunk) {
                                    *slot = (place.wrapping_sub(part_base)) as u32;
                                    *entries.entry(entries.number(place)).0 += 1;
                                }
                            }
                            out_pos += len;
                        }
                    }
                }
            } else {
                for run in runs {
                    for from in (0..run.rows).step_by(CHUNK) {
                        let len = CHUNK.min(run.rows - from);
                        let from = run.start as u64 + (from * stride) as u64;
                        places.of_rows::<W>(from, stride, len, &mut own);
                        for &place in own.iter().take(len) {
                            *entries.entry(entries.number(place)).0 += 1;
                        }
                    }
                }
            }
            for key in self.keys.iter() {
                *entries.entry(entries.number(places.of(key.word))).0 += key.rows as u32;
            }
            // each entry leads to the end of its rows
            let mut end = first as u32;
            let (mut most, mut is_moved) = (0, false);
            for number in numbers {
                let (entry, base) = entries.entry(number);
                let rows = *entry;
                is_moved |= rows != 0 && end as u64 != number;
                most = most.max(rows);
                end += rows;
                *entry = if rows == 0 { 0 } else { end.wrapping_sub(base) };
            }
            for key in self.keys.iter_mut() {
                let (entry, base) = entries.entry(entries.number(places.of(key.word)));
                *entry -= key.rows as u32;
                key.start = start + (entry.read().wrapping_add(base) as usize * stride) as u64;
            }
            if let Some(buf) = cached_places.as_deref() {
                let mut left = buf;
                if has_cached {
                    // `left` holds precomputed `number as u32` directly.
                    self.move_rows(
                        runs,
                        #[inline(always)]
                        |_, targets| {
                            let nums;
                            (left, nums) = left.split_at(left.len() - targets.len());
                            for (target, &number) in targets.iter_mut().zip(nums).rev() {
                                let (entry, base) = entries.entry(number as u64);
                                let at = *entry - 1;
                                *entry = at;
                                *target = start + (at.wrapping_add(base) as usize * stride) as u64;
                            }
                        },
                    )?;
                } else {
                    // `left` holds `(place - part_base) as u32`.
                    self.move_rows(
                        runs,
                        #[inline(always)]
                        |_, targets| {
                            let rels;
                            (left, rels) = left.split_at(left.len() - targets.len());
                            for (target, &rel) in targets.iter_mut().zip(rels).rev() {
                                let place = part_base.wrapping_add(rel as u64);
                                let (entry, base) = entries.entry(entries.number(place));
                                let at = *entry - 1;
                                *entry = at;
                                *target = start + (at.wrapping_add(base) as usize * stride) as u64;
                            }
                        },
                    )?;
                }
            } else {
                self.move_rows(
                    runs,
                    #[inline(always)]
                    |from, targets| {
                        places.of_rows::<W>(from, stride, targets.len(), &mut own);
                        for (target, &place) in targets.iter_mut().zip(&own).rev() {
                            let (entry, base) = entries.entry(entries.number(place));
                            let at = *entry - 1;
                            *entry = at;
                            *target = start + (at.wrapping_add(base) as usize * stride) as u64;
                        }
                    },
                )?;
            }
            self.needs_entries = is_moved || most > 1;
            match self.fold.filter(|_| most > 1) {
                None => self.has_repeats |= most > 1,
                Some(fold) => with_choice!(fold, choice => {
                    let mut choice = choice;
                    self.fold_ordered::<W, E>(index, entries, first, &mut choice)?
                }),
            }
        }
        Ok(())
    }

    /// Keeps the rows of each key that `choice` keeps, and moves them together.
    ///
    /// # Safety
    /// As for [`Layout::order`], which ran.
    #[inline(always)]
    unsafe fn fold_ordered<W: StoredWord, E: Counted>(
        &mut self,
        index: &Ordered,
        entries: E,
        first: usize,
        choice: &mut impl Choice,
    ) -> KernelResult<()> {
        let stride = self.stride as u64;
        let (mut row, mut to, mut kept) = (self.start, self.start, first as u32);
        self.needs_entries = false;
        while row < self.end {
            // SAFETY: as for `fold`, and the key is one of the partition.
            unsafe {
                let number = entries.number(index.places().of(W::read(row).word()));
                let (entry, base) = entries.entry(number);
                *entry = kept.wrapping_sub(base);
                let target = to;
                (row, to) = self.fold_key::<W>(row..self.end, to, choice)?;
                let rows = ((to - target) / stride) as u32;
                self.needs_entries |= kept as u64 != number || rows > 1;
                kept += rows;
            }
        }
        self.needs_entries |= to < self.end;
        self.end = to;
        Ok(())
    }

    /// Notes the failed values of the collected rows from `from` on, which moved to
    /// `targets`.
    #[cold]
    fn move_failures(&mut self, from: u64, targets: &[u64]) -> KernelResult<()> {
        for (i, &to) in targets.iter().enumerate() {
            let row = from + (i * self.stride) as u64;
            self.failures.move_to(row, to, &mut self.failed)?;
        }
        Ok(())
    }

    /// Brings the rows of each key of a slot together, and looks for keys with several
    /// rows directly per slot with `>= 2` rows (skipping empty and single-row slots), unless
    /// [`Layout::fold`] does.
    ///
    /// # Safety
    /// As for [`Layout::fill`], which ran.
    #[inline(always)]
    unsafe fn group<W: StoredWord>(
        &mut self,
        index: &Hashed,
        partition: usize,
        scratch: &mut Scratch,
    ) -> KernelResult<()> {
        let check_repeats = self.fold.is_none();
        let is_hash = self.spec.keys.form() == KeyForm::Hash;
        let stride = self.stride as u64;
        // SAFETY: the rows but those of the heavy keys are written, in all calls.
        unsafe {
            for slot in index.partition(partition) {
                let entry = *index.entry(slot);
                let count = rows_of(entry);
                if count < 2 {
                    continue;
                }
                if count == 2 {
                    if check_repeats && (!self.has_repeats || (is_hash && !self.has_collisions)) {
                        let first = address_of(entry);
                        let second = first + stride;
                        if W::read(first) == W::read(second) {
                            self.has_repeats = true;
                            if is_hash {
                                self.has_collisions |= !self.spec.has_same_key(first, second)?;
                            }
                        }
                    }
                    continue;
                }
                let rows = self.rows_of_slot(index, slot, entry);
                self.group_slot::<W>(rows.start, rows.end, scratch)?;
                if check_repeats && (!self.has_repeats || (is_hash && !self.has_collisions)) {
                    if self.keys.is_empty() {
                        self.find_repeats::<W>(rows)?;
                    } else {
                        self.find_repeats_skipping_heavy::<W>(rows)?;
                    }
                }
            }
        }
        Ok(())
    }

    /// Runs [`Self::find_repeats`] across the non-heavy segments of `rows` inside a slot that
    /// may contain heavy-key reservations (whose row bytes are filled in a later round).
    ///
    /// # Safety
    /// As for [`Layout::group`].
    #[inline(always)]
    unsafe fn find_repeats_skipping_heavy<W: StoredWord>(
        &mut self,
        rows: Range<u64>,
    ) -> KernelResult<()> {
        self.keys.sort_unstable_by_key(|key| key.start);
        let stride = self.stride as u64;
        let mut from = rows.start;
        for at in 0..self.keys.len() {
            if let Some(&key) = self.keys.get(at) {
                if key.start < rows.start || key.start >= rows.end {
                    continue;
                }
                // SAFETY: forwarded to the caller.
                unsafe { self.find_repeats::<W>(from..key.start)? };
                from = key.start + (key.rows as u64) * stride;
            }
        }
        // SAFETY: forwarded to the caller.
        unsafe { self.find_repeats::<W>(from..rows.end) }
    }

    /// Where the rows of `slot`, whose entry is `entry`, start and end.
    ///
    /// # Safety
    /// As for [`Layout::fill`], which ran.
    #[inline(always)]
    unsafe fn rows_of_slot(&self, index: &Hashed, slot: usize, entry: u64) -> Range<u64> {
        let start = address_of(entry);
        start..if rows_of(entry) < MANY {
            start + rows_of(entry) * self.stride as u64
        } else {
            // SAFETY: the entries are the task's own.
            unsafe { index.slot_end(slot) }
        }
    }

    /// Brings the rows of each key of one slot together, and orders the rows of a long
    /// one by their words, as a search in it relies on.
    ///
    /// # Safety
    /// The rows from `start` to `end` are those of the slot, for the rest see
    /// [`Layout::group`].
    #[inline(always)]
    unsafe fn group_slot<W: StoredWord>(
        &mut self,
        start: u64,
        end: u64,
        scratch: &mut Scratch,
    ) -> KernelResult<()> {
        let stride = self.stride as u64;
        let rows = (end - start) / stride;
        // SAFETY: the rows are written, but for those of a heavy key, whose slot is a long
        // one.
        let word = |i: u64| unsafe { W::read(start + i * stride) };
        if rows < MANY {
            let is_split =
                |i: u64| word(i - 1) != word(i) && (0..i - 1).any(|before| word(before) == word(i));
            if !(2..rows).any(is_split) {
                return Ok(());
            }
        }
        // SAFETY: forwarded to the caller.
        unsafe { self.sort_slot::<W>(start, end, scratch) }
    }

    /// # Safety
    /// As for [`Layout::group_slot`].
    #[inline(never)]
    unsafe fn sort_slot<W: StoredWord>(
        &mut self,
        start: u64,
        end: u64,
        scratch: &mut Scratch,
    ) -> KernelResult<()> {
        let tier = self.tier;
        // SAFETY: forwarded to the caller.
        let sort = #[inline(always)]
        || unsafe { self.sort_slot_inner::<W>(start, end, scratch) };
        dispatch(tier, Loop(sort))
    }

    /// # Safety
    /// As for [`Layout::group_slot`].
    #[inline(always)]
    unsafe fn sort_slot_inner<W: StoredWord>(
        &mut self,
        start: u64,
        end: u64,
        scratch: &mut Scratch,
    ) -> KernelResult<()> {
        let stride = self.stride;
        // the rooms of the slot's heavy keys lie behind its other rows
        let mut own_end = end;
        for key in self
            .keys
            .iter()
            .filter(|key| (start..end).contains(&key.start))
        {
            own_end = own_end.min(key.start);
        }
        let rows = (own_end - start) as usize / stride;
        // SAFETY: the rows of the slot but those of the heavy keys are written.
        let word = |i: usize| unsafe { W::read(start + (i * stride) as u64) }.word();
        if (1..rows).any(|i| word(i - 1) > word(i)) {
            let Scratch { order, rows: copies, .. } = scratch;
            make_room(order, rows)?;
            for i in 0..rows {
                order.push((word(i), i as u32))?;
            }
            order.sort_unstable();
            make_room(copies, rows * stride)?;
            // SAFETY: the copies have room for the rows, which lie back to back.
            unsafe {
                std::ptr::copy_nonoverlapping(
                    start as *const u8,
                    copies.as_mut_ptr(),
                    rows * stride,
                );
                for (to, &(_, from)) in order.iter().enumerate() {
                    let from = copies.as_ptr() as u64 + (from as usize * stride) as u64;
                    copy_row(from, start + (to * stride) as u64, stride);
                }
            }
            if !self.failures.is_empty() {
                self.failed.move_rows(start, own_end, |row| {
                    let from = (row - start) as usize;
                    // SAFETY: the copies hold the rows where they were.
                    let word = unsafe { W::read(copies.as_ptr() as u64 + from as u64) }.word();
                    let to = order.binary_search(&(word, (from / stride) as u32));
                    start + (to.unwrap_or(0) * stride) as u64
                });
            }
        }
        if own_end == end {
            return Ok(());
        }
        // from the largest word down, the rows and the rooms fill the slot from its end
        self.keys
            .sort_unstable_by_key(|key| std::cmp::Reverse(key.word));
        let (mut left, mut to) = (rows, end);
        let in_slot = |key: &&mut HeavyKey| (start..end).contains(&key.start);
        for key in self.keys.iter_mut().filter(in_slot) {
            let before = (0..left).take_while(|&i| word(i) < key.word).count();
            let (from, bytes) = (start + (before * stride) as u64, (left - before) * stride);
            to -= bytes as u64;
            // SAFETY: the rows and the rooms are the slot's.
            unsafe { std::ptr::copy(from as *const u8, to as *mut u8, bytes) };
            if !self.failures.is_empty() {
                let shift = to - from;
                self.failed
                    .move_rows(from, from + bytes as u64, |row| row + shift);
            }
            to -= (key.rows * stride) as u64;
            key.start = to;
            left = before;
        }
        Ok(())
    }

    /// Keeps the rows of each key that `choice` keeps, and moves them together.
    ///
    /// # Safety
    /// As for [`Layout::group`], which ran. The partition has no room for heavy keys, whose
    /// rows were folded before.
    #[inline(always)]
    unsafe fn fold<W: StoredWord>(
        &mut self,
        index: &Hashed,
        partition: usize,
        choice: &mut impl Choice,
    ) -> KernelResult<()> {
        /// The bits of an entry that tell no row.
        const TAGS: u64 = u16::MAX as u64;
        let stride = self.stride as u64;
        let mut to = self.start;
        for slot in index.partition(partition) {
            // SAFETY: the entries and the rows are the task's own, and the rows from `to` on that
            // were not folded yet are as `group` left them, in this block.
            unsafe {
                let entry = *index.entry(slot);
                if entry == 0 {
                    continue;
                }
                let (first, rows) = (to, self.rows_of_slot(index, slot, entry));
                let mut row = rows.start;
                while row < rows.end {
                    (row, to) = self.fold_key::<W>(row..rows.end, to, choice)?;
                }
                *index.entry(slot) = entry & TAGS | entry_of(first, (to - first) / stride);
            }
        }
        index.set_end(partition, to);
        self.end = to;
        Ok(())
    }

    /// Moves the rows that `choice` keeps of the first key in `rows` to `to` and behind, and
    /// returns where the next key starts, and where its rows go.
    ///
    /// # Safety
    /// The rows of a key in `rows` lie together, and are the task's own. `to` is the first of
    /// them, or a row before it that nothing needs.
    #[inline(always)]
    unsafe fn fold_key<W: StoredWord>(
        &mut self,
        rows: Range<u64>,
        mut to: u64,
        choice: &mut impl Choice,
    ) -> KernelResult<(u64, u64)> {
        let (stride, target) = (self.stride as u64, to);
        let (first, mut row) = (rows.start, rows.start + self.stride as u64);
        let mut is_collision = false;
        // SAFETY: forwarded to the caller, in this block. A chosen row lies at its target or
        // behind it, and so do those chosen after it.
        unsafe {
            choice.begin(first);
            while row < rows.end && W::read(row) == W::read(first) {
                if !self.spec.has_same_key(first, row)? {
                    is_collision = true;
                    break;
                }
                choice.add(row);
                row += stride;
            }
            for &from in choice.rows().as_slice() {
                if from != to {
                    copy_row(from, to, self.stride);
                }
                to += stride;
            }
        }
        self.has_collisions |= is_collision;
        self.has_repeats |= is_collision || to - target > stride;
        Ok((row, to))
    }

    /// Notes whether some key has two of the rows in `rows`, where the rows of a key lie
    /// together.
    ///
    /// # Safety
    /// The rows are written, for the rest see [`Layout::group`].
    #[inline(always)]
    unsafe fn find_repeats<W: StoredWord>(&mut self, rows: Range<u64>) -> KernelResult<()> {
        if rows.end <= rows.start + self.stride as u64 {
            return Ok(());
        }
        let is_hash = self.spec.keys.form() == KeyForm::Hash;
        let mut last = rows.start;
        for row in rows.step_by(self.stride).skip(1) {
            // SAFETY: forwarded to the caller, in the block.
            unsafe {
                if W::read(row) == W::read(last) {
                    self.has_repeats = true;
                    if !is_hash {
                        break;
                    }
                    self.has_collisions |= !self.spec.has_same_key(last, row)?;
                }
            }
            last = row;
        }
        Ok(())
    }

    /// Starts the row after the last with another word, so that a walk over the rows of
    /// the last key ends there.
    ///
    /// # Safety
    /// The rows are at their place but for those of the heavy keys, and the row after them is
    /// no one else's.
    #[inline(always)]
    unsafe fn end_last_key<W: StoredWord>(&self) {
        let last = self.end - self.stride as u64;
        let end_of = |key: &HeavyKey| key.start + (key.rows * self.stride) as u64;
        let mut keys = self.keys.iter();
        let heavy = keys.find(|key| (key.start..end_of(key)).contains(&last));
        // SAFETY: the block has a row more than the partition, which has one at least.
        unsafe {
            let word = match heavy {
                Some(key) => key.word,
                None => W::read(last).word(),
            };
            (self.end as *mut W).write_unaligned(W::of(!word));
        }
    }
}

/// Copies the rows from `from` on, `stride` bytes apart, to `targets`.
///
/// # Safety
/// The rows are readable, and the targets are rows of other memory, one for each.
#[inline(always)]
unsafe fn copy_rows(from: u64, targets: &[u64], stride: usize) {
    /// A row of `N` bytes, in a loop that knows its size.
    ///
    /// # Safety
    /// As for [`copy_rows`].
    #[inline(always)]
    unsafe fn each<const N: usize>(from: u64, targets: &[u64]) {
        for (i, &to) in targets.iter().enumerate() {
            let from = from as usize + i * N;
            // SAFETY: forwarded to the caller.
            unsafe { *(to as *mut [u8; N]) = *(from as *const [u8; N]) };
        }
    }
    // SAFETY: forwarded to the caller, in every arm.
    unsafe {
        match stride {
            8 => each::<8>(from, targets),
            16 => each::<16>(from, targets),
            24 => each::<24>(from, targets),
            32 => each::<32>(from, targets),
            40 => each::<40>(from, targets),
            48 => each::<48>(from, targets),
            56 => each::<56>(from, targets),
            64 => each::<64>(from, targets),
            _ => {
                for (i, &to) in targets.iter().enumerate() {
                    let from = from as usize + i * stride;
                    std::ptr::copy_nonoverlapping(from as *const u8, to as *mut u8, stride);
                }
            }
        }
    }
}

#[cfg(test)]
mod tests {
    use super::copy_rows;

    #[test]
    fn copy_rows_covers_all_specialized_strides_including_48_and_56() {
        for stride in [8usize, 16, 24, 32, 40, 48, 56, 64, 72] {
            let rows = 5usize;
            let src: Vec<u8> = (0..rows * stride)
                .map(|i| ((i * 37 + stride) & 0xFF) as u8)
                .collect();
            let mut dst = vec![0u8; rows * stride];
            // Copy in reversed destination order to prove non-sequential target pointers work.
            let targets: Vec<u64> = (0..rows)
                .map(|i| unsafe { dst.as_mut_ptr().add((rows - 1 - i) * stride) as u64 })
                .collect();
            // SAFETY: `src` and `dst` are disjoint buffers sized for `rows * stride` bytes.
            unsafe { copy_rows(src.as_ptr() as u64, &targets, stride) };
            for i in 0..rows {
                let s = &src[i * stride..(i + 1) * stride];
                let d_idx = rows - 1 - i;
                let d = &dst[d_idx * stride..(d_idx + 1) * stride];
                assert_eq!(d, s, "mismatch at stride={stride} row={i}");
            }
        }
    }
}
