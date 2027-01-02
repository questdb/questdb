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

//! SPLICE JOIN of two tables by several drivers: each pairs the rows of a range of time.
//!
//! What a row needs of the time before its range is the last row of its key on the other side. A
//! driver does not know it, unless its range has one, so it sweeps the range without: a pair that
//! lacks a row *waits*, and has the number of the key in the place of the row ([`WAITS`]). When
//! some neighboring ranges are swept, the last rows of each key go from range to range, a
//! partition of the keys at a time ([`links`](super::links)). A waiting pair then finds its row by the
//! number of the key, and a driver puts it out.
//!
//! So the work comes in [`Rounds`]. A round has the tasks that read the waiting pairs of the
//! ranges linked last, and those that sweep the next ranges. A round of tasks that link the swept
//! ranges follows, but where the ranges have few keys the plan of the next round does that.
//! Every row is read once, whatever the keys are.
//!
//! The rows of a range without the waiting ones may go out as soon as they are paired. For a
//! consumer that wants the output in the order of time the driver keeps them until the others are
//! ready too. The first range waits for nothing: a join with one range is a plain sweep.

use crate::allocator::{AcVec, QdbAllocator};
use crate::kernel::dictionary::Dictionary;
use crate::kernel::error::{KernelError, KernelResult};
use crate::kernel::expr::errors::{CellError, CellErrors};
use crate::kernel::expr::input::ColumnDesc;
use crate::kernel::expr::types::SqlType;
use crate::kernel::key_columns::{KeyPart, KeyShape, StoredKeys, Translator};
use crate::kernel::key_map::KeyMap;
use crate::kernel::lists::{copied, renew_all, Excess, Renew};
use crate::kernel::partition::Partitioning;
use crate::kernel::per_driver::PerDriver;
use crate::kernel::rounds::{lock, Next, Rounds};
use crate::kernel::row_store::RowBatch;
use crate::kernel::simd::Tier;
use crate::kernel::symbol_map::SymbolMap;
use crate::kernel::time::kept::{KeptRows, Others, NO_ROW};
use crate::kernel::time::splice::links::{EndedRange, Partition, RangeKeys, NONE};
use crate::kernel::time::splice::store::{SpliceStore, StoreSlices};
use crate::kernel::time::splice::{waited_key, Side, SideParts, Splice, Waiting};
use crate::kernel::time::sweep::SideSymbols;
use crate::kernel::time::table::slices::Slices;
use crate::kernel::BATCH_ROWS;
use alloc_checked::claim::Claim;
use std::mem;
use std::ptr::NonNull;
use std::sync::atomic::{AtomicU32, AtomicU64, Ordering};
use std::sync::{Arc, Mutex};

static NEXT_RANGES_ID: AtomicU64 = AtomicU64::new(1);

/// The entries of all ranges of a round below which one thread links them sooner than several.
const FEW_KEYS: usize = if cfg!(test) { 64 } else { 1 << 10 };
/// Total keys across Round 0 ranges below which Round 0 lists keys inline instead of adding a round.
const INLINE_LIST_KEYS: usize = if cfg!(test) { 128 } else { 16_384 };
/// The tasks of a round that links ranges, for each range.
const LINKS_PER_RANGE: usize = 2;
/// Target bytes of key + latest-row state per partition (L2 residency).
const PARTITION_TARGET_BYTES: usize = 1 << 18;
/// Maximum partitions for adaptive SPLICE key linking.
const MAX_SPLICE_PARTITIONS: usize = 256;
/// Sentinel value for [`Ranges::partitioning_bits`] before the first round with keys selects it.
const UNSET_BITS: u32 = u32::MAX;

/// What makes [`Ranges`].
pub struct RangesParts<'a> {
    pub keys: &'a [KeyPart],
    pub left: SideParts<'a>,
    pub right: SideParts<'a>,
    /// The number of ranges, and how many of them drivers sweep at once.
    pub count: usize,
    pub width: usize,
    /// Whether the consumer wants the output in the order of time.
    pub is_ordered: bool,
    /// Where each side reads its rows from (`[left, right]`).
    pub sources: [SideSource; 2],
}

/// Where one side of a [`Ranges`] join reads its rows from.
#[derive(Copy, Clone)]
pub enum SideSource {
    /// Streamed via [`RangeDriver::push`] (single-range only).
    Stream,
    /// Sliced from a table's frames (`time` is the frame timestamp column; `symbols` carries static
    /// symbol maps on the right side when both sides are tables; the backing table outlives
    /// `Ranges` until `clear_tables` / `renew`).
    Table {
        time: u32,
        symbols: Option<NonNull<[Option<Translator<SymbolMap>>]>>,
    },
    /// Sliced from a finalized [`SpliceStore`].
    Store(*const SpliceStore),
}

/// The side of a join, which all ranges share.
struct SideSpec {
    output: AcVec<(u32, SqlType)>,
    time: (u32, SqlType),
    keys: AcVec<u32>,
}

impl SideSpec {
    fn new(parts: &SideParts, allocator: &QdbAllocator) -> KernelResult<Self> {
        Ok(Self {
            output: copied(parts.output, allocator)?,
            time: parts.time,
            keys: copied(parts.keys, allocator)?,
        })
    }

    fn parts(&self) -> SideParts<'_> {
        SideParts {
            output: &self.output,
            time: self.time,
            keys: &self.keys,
        }
    }
}

/// A SPLICE JOIN in one execution, which its drivers share.
pub struct Ranges {
    id: u64,
    epoch: AtomicU64,
    keys: AcVec<KeyPart>,
    /// `None` without keys.
    shape: Option<KeyShape>,
    sides: [SideSpec; 2],
    sources: [SideSource; 2],
    /// Shared per-key `SYMBOL` dictionaries when `count > 1` and sides cannot use static table maps.
    dictionaries: AcVec<Option<Arc<Dictionary, QdbAllocator>>>,
    count: usize,
    width: usize,
    is_ordered: bool,
    /// Partition bit count chosen lazily from observed distinct keys on the first non-empty round,
    /// or [`UNSET_BITS`] until chosen.
    partitioning_bits: AtomicU32,
    rounds: Rounds<(), Merge, ()>,
    allocator: QdbAllocator,
    tier: Tier,
}

// SAFETY: the raw pointers lead into the batch that a driver takes, which it alone reads. The
// methods say which calls may overlap.
unsafe impl Send for Ranges {}
unsafe impl Sync for Ranges {}

/// A range of time.
struct Range {
    sweep: Splice,
    keys: RangeKeys,
}

impl Renew for Range {
    fn renew(&mut self, excess: &mut Excess) {
        renew_all(&mut [&mut self.sweep, &mut self.keys], excess);
    }
}

impl EndedRange for Range {
    fn keys(&self) -> &RangeKeys {
        &self.keys
    }

    fn rows(&self, side: usize) -> &KeptRows {
        self.sweep.rows(side)
    }
}

/// What a driver does next.
#[derive(Copy, Clone, Debug, PartialEq, Eq)]
enum Task {
    /// Pairs the rows of the range `number`, and keeps those that wait at `place`.
    Sweep { number: usize, place: usize },
    /// Lists the keys of the swept range at `place` once adaptive partitioning is chosen.
    List(usize),
    /// Puts out the waiting pairs of the range at this place.
    Read(usize),
    /// Links some partitions, those of the part of this number.
    Link(usize),
}

impl Claim for Task {}

/// The work between two rounds, and what the tasks of a round read.
struct Merge {
    tasks: AcVec<Task>,
    /// Whether the tasks list the keys of Round 0's swept ranges after choosing partitioning.
    is_listing: bool,
    /// Whether the tasks link the ranges that are swept.
    is_linking: bool,
    /// The ranges that the tasks sweep, and those that were linked last, by place, and how many
    /// they are. The others left their memory for later ones. The only range of a join is not
    /// there: it stays with its driver.
    swept: PerDriver<Range>,
    swept_count: usize,
    linked: PerDriver<Range>,
    linked_count: usize,
    /// The first range that no driver swept.
    next: usize,
    partitions: AcVec<Mutex<Option<Partition>>>,
    /// What the pairs of the linked ranges need besides the rows of their own range.
    others: [Others; 2],
    stored: Option<StoredKeys>,
}

impl Renew for Ranges {
    fn renew(&mut self, excess: &mut Excess) {
        self.epoch.fetch_add(1, Ordering::AcqRel);
        self.sources = [SideSource::Stream, SideSource::Stream];
        for dict in self.dictionaries.iter_mut() {
            if dict.take().is_some() {
                excess.takes(Dictionary::MIN_BYTES);
            }
        }
        self.dictionaries.renew(excess);
        self.count = 1;
        self.width = 1;
        self.is_ordered = false;
        self.partitioning_bits.store(0, Ordering::Release);
        self.rounds.renew_sources(excess, &self.allocator);
    }
}

fn validate_sources(
    keys: &[KeyPart],
    sides: [&SideParts<'_>; 2],
    count: usize,
    sources: [SideSource; 2],
) -> KernelResult<()> {
    if count > 1
        && (matches!(sources[0], SideSource::Stream) || matches!(sources[1], SideSource::Stream))
    {
        return Err(KernelError::invalid("ranges of sides that stream"));
    }
    for (side_idx, source) in sources.iter().copied().enumerate() {
        if let SideSource::Store(store_ptr) = source {
            if store_ptr.is_null() {
                return Err(KernelError::invalid("null splice store"));
            }
            // SAFETY: caller guarantees any non-null store pointer is live and outlives `Ranges`.
            let store = unsafe { &*store_ptr };
            if !store.is_finalized() {
                return Err(KernelError::invalid("splice store is not finalized"));
            }
            let side = sides[side_idx];
            if store.time() != side.time {
                return Err(KernelError::invalid(
                    "splice store time column does not match join side",
                ));
            }
            let col_limit = store.column_count();
            let stored = store.stored_columns();
            let has_col = |col: u32, ty: SqlType| -> bool {
                (col as usize) < col_limit && stored.contains(&(col, ty))
            };
            for &(col, ty) in side.output {
                if !has_col(col, ty) {
                    return Err(KernelError::invalid(
                        "splice store missing output column or type mismatch",
                    ));
                }
            }
            if side.keys.len() != keys.len() {
                return Err(KernelError::invalid(
                    "splice side key count does not match join keys",
                ));
            }
            for (k, &key_col) in side.keys.iter().enumerate() {
                if !has_col(key_col, keys[k].ty) {
                    return Err(KernelError::invalid(
                        "splice store missing key column or type mismatch",
                    ));
                }
            }
        }
    }
    Ok(())
}

fn populate_dictionaries(
    dictionaries: &mut AcVec<Option<Arc<Dictionary, QdbAllocator>>>,
    keys: &[KeyPart],
    count: usize,
    sources: [SideSource; 2],
    allocator: &QdbAllocator,
) -> KernelResult<()> {
    dictionaries.clear();
    let has_table_symbols = matches!(
        sources,
        [
            SideSource::Table { .. },
            SideSource::Table { symbols: Some(_), .. }
        ]
    );
    if count > 1 && !has_table_symbols && !keys.is_empty() {
        dictionaries.reserve(keys.len())?;
        for key in keys.iter() {
            let dict = if key.ty == SqlType::SYMBOL {
                Some(Dictionary::new(allocator)?)
            } else {
                None
            };
            dictionaries.push(dict)?;
        }
    }
    Ok(())
}

impl Ranges {
    pub fn new(parts: RangesParts, allocator: &QdbAllocator) -> KernelResult<Self> {
        let keys = copied(parts.keys, allocator)?;
        let shape = if keys.is_empty() {
            None
        } else {
            Some(KeyShape::new(&keys, allocator)?)
        };
        validate_sources(
            &keys,
            [&parts.left, &parts.right],
            parts.count,
            parts.sources,
        )?;
        let mut dictionaries = AcVec::new_in(allocator.clone());
        populate_dictionaries(
            &mut dictionaries,
            &keys,
            parts.count,
            parts.sources,
            allocator,
        )?;
        let partitioning_bits = if shape.is_some() && parts.count > 1 {
            UNSET_BITS
        } else {
            0
        };
        Ok(Self {
            id: NEXT_RANGES_ID.fetch_add(1, Ordering::Relaxed),
            epoch: AtomicU64::new(0),
            keys,
            shape,
            sides: [
                SideSpec::new(&parts.left, allocator)?,
                SideSpec::new(&parts.right, allocator)?,
            ],
            sources: parts.sources,
            dictionaries,
            count: parts.count,
            width: parts.width.clamp(1, parts.count.max(1)),
            is_ordered: parts.is_ordered,
            partitioning_bits: AtomicU32::new(partitioning_bits),
            rounds: Rounds::new(allocator),
            allocator: allocator.clone(),
            tier: Tier::detect(),
        })
    }

    /// Clears table/store references and drops any execution round state while retaining specs.
    pub fn clear_tables(&mut self) {
        self.epoch.fetch_add(1, Ordering::AcqRel);
        self.sources = [SideSource::Stream, SideSource::Stream];
        self.dictionaries.clear();
        self.count = 1;
        self.width = 1;
        self.is_ordered = false;
        self.partitioning_bits.store(0, Ordering::Release);
        let mut excess = Excess::new(0);
        self.rounds.renew_sources(&mut excess, &self.allocator);
    }

    /// Reconfigures `self` for a new execution's range geometry and side sources.
    pub fn reset(
        &mut self,
        count: usize,
        width: usize,
        is_ordered: bool,
        sources: [SideSource; 2],
    ) -> KernelResult<()> {
        self.clear_tables();
        let [left, right] = &self.sides;
        validate_sources(&self.keys, [&left.parts(), &right.parts()], count, sources)?;
        if let Err(err) = populate_dictionaries(
            &mut self.dictionaries,
            &self.keys,
            count,
            sources,
            &self.allocator,
        ) {
            self.dictionaries.clear();
            return Err(err);
        }
        self.sources = sources;
        self.count = count;
        self.width = width.clamp(1, count.max(1));
        self.is_ordered = is_ordered;
        let bits = if self.shape.is_some() && count > 1 {
            UNSET_BITS
        } else {
            0
        };
        self.partitioning_bits.store(bits, Ordering::Release);
        Ok(())
    }

    fn partitioning(&self) -> Option<Partitioning> {
        let bits = self.partitioning_bits.load(Ordering::Acquire);
        (bits != UNSET_BITS).then_some(Partitioning { prior_bits: 0, bits })
    }

    #[cfg(test)]
    pub(crate) fn partition_count(&self) -> Option<usize> {
        self.partitioning().map(Partitioning::count)
    }

    fn set_partitioning(&self, bits: u32) -> Partitioning {
        self.partitioning_bits.store(bits, Ordering::Release);
        Partitioning { prior_bits: 0, bits }
    }

    /// Plans the next round, once every task of the last one ended, and returns its number of
    /// tasks, or 0 when the join is over. The tasks with the lower numbers have the earlier rows
    /// of the output.
    pub fn next_round(&self) -> KernelResult<usize> {
        let tasks = self
            .rounds
            .next(|_| Merge::new(self), |merge| merge.plan(self))?;
        self.epoch.fetch_add(1, Ordering::AcqRel);
        Ok(tasks)
    }

    /// How many ranges, from the first one on, tasks took so far, those of the round included.
    pub fn planned(&self) -> KernelResult<usize> {
        self.rounds.run(|merge| Ok(merge.next))
    }

    fn new_splice(&self, allocator: &QdbAllocator) -> KernelResult<Splice> {
        let [left, right] = &self.sides;
        let (left, right) = (left.parts(), right.parts());
        Splice::with_dictionaries(&self.keys, left, right, &self.dictionaries, allocator)
    }

    fn new_range(&self, allocator: &QdbAllocator) -> KernelResult<Range> {
        let sweep = self.new_splice(allocator)?;
        let keys = RangeKeys::new(sweep.keys(), allocator)?;
        Ok(Range { sweep, keys })
    }

    fn side_symbols(&self, side: Side) -> SideSymbols<'_> {
        match (&self.sources, side) {
            (
                [SideSource::Table { .. }, SideSource::Table { symbols: Some(maps), .. }],
                Side::Left,
            ) => {
                // SAFETY: the backing `Table` outlives `Ranges` until `clear_tables` / `renew`.
                SideSymbols::Mapped(unsafe { maps.as_ref() })
            }
            (
                [SideSource::Table { .. }, SideSource::Table { symbols: Some(_), .. }],
                Side::Right,
            ) => SideSymbols::Own,
            _ => SideSymbols::Interned,
        }
    }

    fn new_partition<'a>(
        &self,
        mut ranges: impl Iterator<Item = &'a Range>,
    ) -> KernelResult<Partition> {
        let first = ranges.next();
        let stride = |side| first.map_or(0, |range| range.rows(side).layout().stride());
        let strides = [stride(0), stride(1)];
        Partition::new(self.shape.as_ref(), strides, self.tier, &self.allocator)
    }
}

impl Merge {
    fn new(join: &Ranges) -> KernelResult<Self> {
        let allocator = &join.allocator;
        let places = if join.count > 1 { join.width } else { 0 };
        let shape = join.shape.as_ref();
        Ok(Self {
            tasks: AcVec::new_in(allocator.clone()),
            is_listing: false,
            is_linking: false,
            swept: PerDriver::new(places, allocator)?,
            swept_count: 0,
            linked: PerDriver::new(places, allocator)?,
            linked_count: 0,
            next: 0,
            partitions: AcVec::new_in(allocator.clone()),
            others: [(); 2].map(|_| Others::new(allocator)),
            stored: shape.map(|shape| StoredKeys::new(shape.form(), allocator)),
        })
    }

    fn plan(mut self, join: &Ranges) -> KernelResult<Next<Self, ()>> {
        self.tasks.clear();
        if self.is_listing {
            self.is_listing = false;
            if self.begin_linking(join)? {
                return Ok(Next::Tasks(self.tasks.len(), self));
            }
        } else if !self.is_linking && self.needs_links(join) {
            let current = join.partitioning();
            let can_upgrade = current.is_some_and(|p| p.count() == 1) && join.shape.is_some();
            if current.is_none() || can_upgrade {
                // SAFETY: no task runs.
                let ranges = unsafe { self.swept.iter() }.take(self.swept_count);
                let (mut max_keys, mut sum_keys, mut key_bytes) = (0usize, 0usize, 0usize);
                for range in ranges {
                    let count = range.sweep.keys().map_or(1, KeyMap::len);
                    max_keys = max_keys.max(count);
                    sum_keys += count;
                    if key_bytes == 0 && count > 0 {
                        let key_stride = range.sweep.keys().map_or(0, |keys| keys.keys().stride());
                        key_bytes = key_stride
                            + range.rows(0).layout().stride()
                            + range.rows(1).layout().stride()
                            + 32;
                    }
                }
                if sum_keys > 0 {
                    let parts = choose_parts(max_keys, sum_keys, key_bytes, join.width);
                    let needs_list = if current.is_none() {
                        join.set_partitioning(parts.trailing_zeros());
                        true
                    } else if parts > 1 {
                        let partitioning =
                            Partitioning { prior_bits: 0, bits: parts.trailing_zeros() };
                        self.upgrade_partitions(join, partitioning)?;
                        join.set_partitioning(partitioning.bits);
                        true
                    } else {
                        false
                    };
                    if needs_list {
                        let partitioning = join
                            .partitioning()
                            .ok_or_else(|| KernelError::invalid("partitioning not chosen"))?;
                        if sum_keys <= INLINE_LIST_KEYS || self.swept_count <= 1 {
                            for (_, range) in self.swept.iter_mut().take(self.swept_count) {
                                let Range { sweep, keys } = range;
                                keys.list(sweep.keys(), sweep.sides(), partitioning, join.tier)?;
                            }
                            if self.begin_linking(join)? {
                                return Ok(Next::Tasks(self.tasks.len(), self));
                            }
                        } else {
                            self.is_listing = true;
                            self.tasks.extend((0..self.swept_count).map(Task::List))?;
                            return Ok(Next::Tasks(self.tasks.len(), self));
                        }
                    } else if self.begin_linking(join)? {
                        return Ok(Next::Tasks(self.tasks.len(), self));
                    }
                } else if current.is_some() && self.begin_linking(join)? {
                    return Ok(Next::Tasks(self.tasks.len(), self));
                }
            } else if self.begin_linking(join)? {
                return Ok(Next::Tasks(self.tasks.len(), self));
            }
        }
        self.is_linking = false;
        mem::swap(&mut self.swept, &mut self.linked);
        self.linked_count = mem::take(&mut self.swept_count);
        self.gather_others()?;
        for (at, range) in self.linked.iter_mut().take(self.linked_count) {
            // one that has no pair may still tell its error in the place of the pairs
            if range.sweep.has_waiting() || range.sweep.failure().is_some() {
                self.tasks.push(Task::Read(at))?;
            }
        }
        self.swept_count = join.width.min(join.count - self.next);
        let first = self.next;
        self.next += self.swept_count;
        let sweeps =
            (0..self.swept_count).map(|place| Task::Sweep { number: first + place, place });
        self.tasks.extend(sweeps)?;
        if self.tasks.is_empty() {
            return Ok(Next::Result(()));
        }
        Ok(Next::Tasks(self.tasks.len(), self))
    }

    /// Upgrades a single-partition `Merge` to `partitioning` by materializing any pending rows
    /// from `linked` and re-sharding the existing partition's keys across `partitioning.count()`.
    fn upgrade_partitions(
        &mut self,
        join: &Ranges,
        partitioning: Partitioning,
    ) -> KernelResult<()> {
        let Some(shape) = join.shape.as_ref() else {
            return Ok(());
        };
        let mut new_parts = AcVec::new_in(join.allocator.clone());
        let old = if let Some(slot) = self.partitions.first() {
            lock(slot)?.take()
        } else {
            None
        };
        if let Some(mut old_part) = old {
            // SAFETY: no task runs, and `linked`/`swept` ranges are alive.
            let linked = unsafe { self.linked.iter() }.take(self.linked_count);
            let first_swept = unsafe { self.swept.iter() }
                .take(self.swept_count)
                .next()
                .ok_or_else(|| KernelError::invalid("no swept ranges during reshard"))?;
            let layouts = [first_swept.rows(0).layout(), first_swept.rows(1).layout()];
            let mut stored = self.stored.take();
            let resharded = unsafe {
                old_part.reshard(
                    linked,
                    layouts,
                    shape,
                    partitioning,
                    join.tier,
                    &join.allocator,
                    &mut stored,
                )
            };
            self.stored = stored;
            let mut buckets = resharded?;
            new_parts.reserve(buckets.len())?;
            for bucket in buckets.iter_mut() {
                new_parts.push(Mutex::new(bucket.take()))?;
            }
        } else {
            new_parts.resize_with(partitioning.count(), || Mutex::new(None))?;
        }
        self.partitions = new_parts;
        Ok(())
    }

    /// Plans linking of the swept ranges: returns true if parallel link tasks were queued, or
    /// links inline and returns false.
    fn begin_linking(&mut self, join: &Ranges) -> KernelResult<bool> {
        let Some(partitioning) = join.partitioning() else {
            return Ok(false);
        };
        self.partitions
            .resize_with(partitioning.count(), || Mutex::new(None))?;
        // SAFETY: no task runs.
        let ranges = unsafe { self.swept.iter() }.take(self.swept_count);
        let keys = ranges.map(|range| range.keys.total());
        if keys.sum::<usize>() > FEW_KEYS && self.partitions.len() > 1 {
            self.is_linking = true;
            let links = (join.width * LINKS_PER_RANGE).min(self.partitions.len());
            self.tasks.extend((0..links).map(Task::Link))?;
            return Ok(true);
        }
        let mut stored = self.stored.take();
        // SAFETY: no task runs.
        unsafe { self.link(join, 0..self.partitions.len(), stored.as_mut()) }?;
        self.stored = stored;
        Ok(false)
    }

    /// Whether the ranges swept last wait for rows, or later ones may. No range behind one that
    /// failed has any output.
    fn needs_links(&mut self, join: &Ranges) -> bool {
        let mut ranges = self.swept.iter_mut().take(self.swept_count);
        if let Some((at, _)) = ranges.find(|(_, range)| range.sweep.failure().is_some()) {
            self.swept_count = at + 1;
            self.next = join.count;
        }
        self.swept_count > 0 && join.count > 1
    }

    /// Links the ranges swept last, for the partitions `parts`.
    ///
    /// # Safety
    /// No other call has one of the partitions, and nobody changes a range.
    unsafe fn link(
        &self,
        join: &Ranges,
        parts: std::ops::Range<usize>,
        mut stored: Option<&mut StoredKeys>,
    ) -> KernelResult<()> {
        // SAFETY: forwarded to the caller, here and below.
        let (linked, swept) = unsafe { (self.linked.iter(), self.swept.iter()) };
        let (linked, swept) = (linked.take(self.linked_count), swept.take(self.swept_count));
        for part in parts {
            let mut partition = lock(&self.partitions[part])?;
            let partition = match &mut *partition {
                Some(partition) => partition,
                None if swept.clone().all(|range| range.keys.count(part) == 0) => continue,
                none => none.insert(join.new_partition(swept.clone())?),
            };
            unsafe { partition.link(part, linked.clone(), swept.clone(), stored.as_deref_mut()) }?;
        }
        Ok(())
    }

    /// Finds what the pairs of the linked ranges need besides the rows of their own range.
    fn gather_others(&mut self) -> KernelResult<()> {
        // SAFETY: no task runs.
        let ranges = unsafe { self.linked.iter() }.take(self.linked_count);
        for (side, others) in self.others.iter_mut().enumerate() {
            others.clear();
            for range in ranges.clone() {
                others.add(range.rows(side))?;
            }
            for partition in self.partitions.iter() {
                if let Some(partition) = &*lock(partition)? {
                    partition.add_to(side, others)?;
                }
            }
            others.end();
        }
        Ok(())
    }
}

/// Chooses a power-of-two partition count from observed key counts and width.
fn choose_parts(max_keys: usize, sum_keys: usize, key_bytes: usize, width: usize) -> usize {
    if sum_keys <= FEW_KEYS {
        return 1;
    }
    let by_bytes = (max_keys.saturating_mul(key_bytes.max(16)) / PARTITION_TARGET_BYTES).max(1);
    let by_parallel = (sum_keys / (2 * FEW_KEYS)).clamp(1, width.next_power_of_two().min(16));
    by_bytes
        .max(by_parallel)
        .next_power_of_two()
        .min(MAX_SPLICE_PARTITIONS)
}

/// What a driver has to do until its current task ends.
#[derive(Copy, Clone)]
enum Work {
    None,
    /// Sweeps the only range of the join.
    SweepAll {
        join_id: u64,
        epoch: u64,
    },
    /// Sweeps range at `place` in `merge.swept`.
    Sweep {
        join_id: u64,
        epoch: u64,
        place: usize,
    },
    /// Reads waiting pairs of range at `place` in `merge.linked`.
    Read {
        join_id: u64,
        epoch: u64,
        place: usize,
        is_read: bool,
    },
}

#[cold]
fn stale_task() -> KernelError {
    KernelError::invalid("splice task is no longer active in this round")
}

fn check_epoch(join: &Ranges, join_id: u64, epoch: u64) -> KernelResult<()> {
    if join.id != join_id || join.epoch.load(Ordering::Acquire) != epoch {
        return Err(stale_task());
    }
    Ok(())
}

/// Per-side slice cursor held by a [`RangeDriver`].
#[allow(clippy::large_enum_variant)]
enum SideSlices {
    None,
    Table { time: u32, slices: Slices },
    Store(StoreSlices),
}

impl Renew for SideSlices {
    fn renew(&mut self, excess: &mut Excess) {
        match self {
            SideSlices::None => {}
            SideSlices::Table { slices, .. } => slices.renew(excess),
            SideSlices::Store(slices) => slices.renew(excess),
        }
    }
}

/// Reusable scratch buffers for pulling batches out of a [`SpliceStore`].
struct StoreReadBuf {
    batch: RowBatch,
    descs: AcVec<ColumnDesc>,
    lasting: AcVec<u8>,
}

impl StoreReadBuf {
    fn new(allocator: &QdbAllocator) -> Self {
        Self {
            batch: RowBatch::new(allocator),
            descs: AcVec::new_in(allocator.clone()),
            lasting: AcVec::new_in(allocator.clone()),
        }
    }
}

impl Renew for StoreReadBuf {
    fn renew(&mut self, excess: &mut Excess) {
        let Self { batch, descs, lasting } = self;
        renew_all(&mut [batch, descs, lasting], excess);
    }
}

/// The state of one driver of a [`Ranges`]. It takes a task and calls [`RangeDriver::begin_stage`]
/// until that has no batch: then the task is over, or waits for rows of a side.
pub struct RangeDriver {
    work: Work,
    /// The sweep of a join that has no other range.
    only: Option<Splice>,
    /// Per-side table or store slice cursors, boxed cold and initialized by [`RangeDriver::begin_rows`].
    slices: Option<Box<[SideSlices; 2], QdbAllocator>>,
    /// Reusable batch and descriptor arrays used when pulling batches from a [`SpliceStore`].
    store: Option<Box<StoreReadBuf, QdbAllocator>>,
    stored: Option<Box<StoredKeys, QdbAllocator>>,
    addresses: AcVec<u64>,
    /// Side that the active sweep currently waits on, cleared on task completion.
    waits_for: Option<Side>,
    /// Owned copy of the terminal failure once a task completes (after clearing `work`).
    failure: CellErrors,
    failed_side: Option<Side>,
}

/// The driver may go on with the join of another execution, which has the same columns.
impl Renew for RangeDriver {
    fn renew(&mut self, excess: &mut Excess) {
        let Self {
            work,
            only,
            slices,
            store,
            stored,
            addresses,
            waits_for,
            failure,
            failed_side,
        } = self;
        *work = Work::None;
        *waits_for = None;
        *failed_side = None;
        if stored.take().is_some() {
            excess.takes(mem::size_of::<StoredKeys>());
        }
        if let Some(pair) = slices {
            let [left, right] = &mut **pair;
            renew_all(&mut [left, right], excess);
            if excess.takes(mem::size_of::<[SideSlices; 2]>()) {
                *slices = None;
            }
        }
        if let Some(buf) = store {
            buf.renew(excess);
            if excess.takes(mem::size_of::<StoreReadBuf>()) {
                *store = None;
            }
        }
        renew_all(&mut [only, addresses, failure], excess);
    }
}

impl RangeDriver {
    pub fn new(allocator: &QdbAllocator) -> Self {
        Self {
            work: Work::None,
            only: None,
            slices: None,
            store: None,
            stored: None,
            addresses: AcVec::new_in(allocator.clone()),
            waits_for: None,
            failure: CellErrors::new(allocator.clone()),
            failed_side: None,
        }
    }

    /// Begins the task `task` of the round, and returns the number of the range whose rows it takes,
    /// if any.
    ///
    /// # Safety
    /// One driver begins the task, and its calls until the next one end before the round does.
    pub unsafe fn begin(&mut self, join: &Ranges, task: usize) -> KernelResult<Option<usize>> {
        self.work = Work::None;
        self.waits_for = None;
        self.failure.clear();
        self.failed_side = None;
        let join_id = join.id;
        let epoch = join.epoch.load(Ordering::Acquire);
        join.rounds.run(|merge| {
            let task = merge.tasks.get(task).copied();
            match task.ok_or_else(|| KernelError::invalid("no such task in this round"))? {
                Task::Sweep { .. } if join.count == 1 => {
                    if self.only.is_none() {
                        self.only = Some(join.new_splice(self.addresses.allocator())?);
                    }
                    let sweep = self
                        .only
                        .as_mut()
                        .ok_or_else(|| KernelError::invalid("missing single-range splice"))?;
                    sweep.begin(Waiting::None)?;
                    self.waits_for = sweep.waits_for();
                    self.work = Work::SweepAll { join_id, epoch };
                    Ok(Some(0))
                }
                Task::Sweep { number, place } => {
                    // SAFETY: the place is that of this task.
                    let new_range = || join.new_range(&join.allocator);
                    let range = unsafe { merge.swept.get_or_make(place, new_range) }?;
                    let waiting = match (number, join.is_ordered) {
                        (0, _) => Waiting::None,
                        (_, false) => Waiting::Apart,
                        (_, true) => Waiting::All,
                    };
                    range.sweep.begin(waiting)?;
                    self.waits_for = range.sweep.waits_for();
                    self.work = Work::Sweep { join_id, epoch, place };
                    Ok(Some(number))
                }
                Task::List(place) => {
                    let partitioning = join
                        .partitioning()
                        .ok_or_else(|| KernelError::invalid("partitioning not chosen"))?;
                    // SAFETY: each List task owns a distinct `place` in `merge.swept`.
                    let range = unsafe { merge.swept.get(place) }?
                        .ok_or_else(|| KernelError::invalid("no such range"))?;
                    let Range { sweep, keys } = range;
                    keys.list(sweep.keys(), sweep.sides(), partitioning, join.tier)?;
                    Ok(None)
                }
                Task::Read(place) => {
                    // SAFETY: the tasks of the round only read the linked ranges.
                    if unsafe { merge.linked.iter() }.nth(place).is_none() {
                        return Err(KernelError::invalid("no such range"));
                    }
                    self.work = Work::Read { join_id, epoch, place, is_read: false };
                    Ok(None)
                }
                Task::Link(task) => {
                    let links = merge.tasks.len();
                    let end = |task: usize| task * merge.partitions.len() / links;
                    if self.stored.is_none() {
                        if let Some(shape) = join.shape.as_ref() {
                            let own = StoredKeys::new(shape.form(), &join.allocator);
                            self.stored = Some(Box::try_new_in(own, join.allocator.clone())?);
                        }
                    }
                    // SAFETY: each task has other partitions, and none changes a range.
                    unsafe {
                        merge.link(join, end(task)..end(task + 1), self.stored.as_deref_mut())
                    }?;
                    Ok(None)
                }
            }
        })
    }

    /// Begins to read the rows of the range, for each table or store side those from behind `from`
    /// up to `to`. `include_nulls` is true for range 0 so `NULL_TIME` rows belong exclusively there.
    pub fn begin_rows(
        &mut self,
        join: &Ranges,
        times: [(i64, i64); 2],
        include_nulls: bool,
    ) -> KernelResult<()> {
        match self.work {
            Work::SweepAll { join_id, epoch } | Work::Sweep { join_id, epoch, .. } => {
                check_epoch(join, join_id, epoch)?;
            }
            Work::None | Work::Read { .. } => {
                return Err(KernelError::invalid("a task that takes no rows"));
            }
        }
        let allocator = self.addresses.allocator().clone();
        let slices_pair = match &mut self.slices {
            Some(pair) => &mut **pair,
            None => {
                let own = [SideSlices::None, SideSlices::None];
                &mut **self.slices.insert(Box::try_new_in(own, allocator.clone())?)
            }
        };
        for (side_idx, (source, (from, to))) in join.sources.into_iter().zip(times).enumerate() {
            match source {
                SideSource::Stream => {
                    slices_pair[side_idx] = SideSlices::None;
                }
                SideSource::Table { time, .. } => {
                    if !matches!(
                        &slices_pair[side_idx],
                        SideSlices::Table { time: existing, .. } if *existing == time
                    ) {
                        slices_pair[side_idx] =
                            SideSlices::Table { time, slices: Slices::new(time, &allocator) };
                    }
                    if let SideSlices::Table { slices, .. } = &mut slices_pair[side_idx] {
                        slices.begin_range_asc(from, to, include_nulls)?;
                    }
                }
                SideSource::Store(store_ptr) => {
                    // SAFETY: `Ranges::new`/`Ranges::reset` verified `store_ptr` is non-null and
                    // finalized, and callers guarantee the store outlives `Ranges`.
                    let store = unsafe { &*store_ptr };
                    if !matches!(&slices_pair[side_idx], SideSlices::Store(_)) {
                        slices_pair[side_idx] = SideSlices::Store(StoreSlices::new(&allocator));
                    }
                    if let SideSlices::Store(store_slices) = &mut slices_pair[side_idx] {
                        store_slices.begin_range(store, from, to, include_nulls)?;
                    }
                }
            }
        }
        Ok(())
    }

    /// The slices of the table of a side, only while a sweep task of `join` is active.
    pub fn slices(&mut self, join: &Ranges, side: Side) -> KernelResult<&mut Slices> {
        match self.work {
            Work::SweepAll { join_id, epoch } | Work::Sweep { join_id, epoch, .. } => {
                check_epoch(join, join_id, epoch)?;
            }
            Work::None | Work::Read { .. } => {
                return Err(KernelError::invalid(
                    "a driver without an active sweep task",
                ));
            }
        }
        match self
            .slices
            .as_deref_mut()
            .map(|pair| &mut pair[side as usize])
        {
            Some(SideSlices::Table { slices, .. }) => Ok(slices),
            _ => Err(KernelError::invalid(
                "a driver that reads no table on this side",
            )),
        }
    }

    /// Runs `f` on the active [`Splice`] sweep after validating the active `(join_id, epoch)`.
    fn with_sweep_mut<R>(
        &mut self,
        join: &Ranges,
        f: impl FnOnce(&mut Splice) -> KernelResult<R>,
    ) -> KernelResult<R> {
        match self.work {
            Work::SweepAll { join_id, epoch } => {
                check_epoch(join, join_id, epoch)?;
                let sweep = self
                    .only
                    .as_mut()
                    .ok_or_else(|| KernelError::invalid("a task that takes no rows"))?;
                f(sweep)
            }
            Work::Sweep { join_id, epoch, place } => {
                check_epoch(join, join_id, epoch)?;
                join.rounds.run(|merge| {
                    // SAFETY: this driver owns `place` for the active round (`epoch` validated).
                    let range = unsafe { merge.swept.get(place) }?
                        .ok_or_else(|| KernelError::invalid("no such range"))?;
                    f(&mut range.sweep)
                })
            }
            Work::None | Work::Read { .. } => {
                Err(KernelError::invalid("a task that takes no rows"))
            }
        }
    }

    /// Pulls the next batch from a [`SideSource::Store`] side and pushes it into the active sweep.
    /// Returns `true` when a batch was pushed, or `false` after finishing the exhausted side.
    pub fn push_from_store(&mut self, join: &Ranges, side: Side) -> KernelResult<bool> {
        match self.work {
            Work::SweepAll { join_id, epoch } | Work::Sweep { join_id, epoch, .. } => {
                check_epoch(join, join_id, epoch)?;
            }
            Work::None | Work::Read { .. } => {
                return Err(KernelError::invalid("a task that takes no rows"));
            }
        }
        let side_idx = side as usize;
        let SideSource::Store(store_ptr) = join.sources[side_idx] else {
            return Err(KernelError::invalid(
                "side does not read from a splice store",
            ));
        };
        // SAFETY: `Ranges::new`/`Ranges::reset` verified `store_ptr` is non-null and finalized,
        // and it outlives `Ranges`.
        let store = unsafe { &*store_ptr };
        let allocator = self.addresses.allocator().clone();
        let store_buf = match &mut self.store {
            Some(buf) => &mut **buf,
            None => {
                let own = StoreReadBuf::new(&allocator);
                &mut **self.store.insert(Box::try_new_in(own, allocator)?)
            }
        };
        let Some(SideSlices::Store(store_slices)) =
            self.slices.as_deref_mut().map(|pair| &mut pair[side_idx])
        else {
            return Err(KernelError::invalid("store slice not begun for side"));
        };
        let rows = store_slices.next(store, &mut store_buf.batch)?;
        if rows == 0 {
            if store_slices.take_end_failure() {
                self.fail(join, side)?;
            } else {
                self.finish(join, side)?;
            }
            return Ok(false);
        }
        let col_count = store.column_count();
        store_buf.descs.clear();
        store_buf.descs.resize(col_count, ColumnDesc::default())?;
        store_buf.lasting.clear();
        store_buf.lasting.resize(col_count, 0)?;
        let gathered = store_buf.batch.columns();
        for (field, &(orig_col, ty)) in store.stored_columns().iter().enumerate() {
            store_buf.descs[orig_col as usize] = gathered[field];
            // VARCHAR views point into `store`'s immutable chunk arenas (which outlive `Ranges`);
            // STRING/BINARY/ARRAY reside in `store_buf.batch`'s transient output buffers.
            store_buf.lasting[orig_col as usize] = u8::from(ty == SqlType::VARCHAR);
        }
        let symbols = join.side_symbols(side);
        let work = self.work;
        match work {
            Work::SweepAll { .. } => {
                let sweep = self
                    .only
                    .as_mut()
                    .ok_or_else(|| KernelError::invalid("a task that takes no rows"))?;
                // SAFETY: `store_buf.descs` describes `store_buf.batch` and `store` texts/dictionaries
                // outlive `Ranges`.
                unsafe {
                    sweep.push(side, &store_buf.descs, rows, &store_buf.lasting, symbols)?;
                }
            }
            Work::Sweep { place, .. } => {
                join.rounds.run(|merge| {
                    // SAFETY: this driver owns `place` for the active round (`epoch` validated).
                    let range = unsafe { merge.swept.get(place) }?
                        .ok_or_else(|| KernelError::invalid("no such range"))?;
                    // SAFETY: as above.
                    unsafe {
                        range
                            .sweep
                            .push(side, &store_buf.descs, rows, &store_buf.lasting, symbols)
                    }
                })?;
            }
            Work::None | Work::Read { .. } => {
                return Err(KernelError::invalid("a task that takes no rows"));
            }
        }
        Ok(true)
    }

    /// Takes a batch of at most [`BATCH_ROWS`] rows of one side of the range.
    ///
    /// # Safety
    /// As for [`Splice::push`].
    pub unsafe fn push(
        &mut self,
        join: &Ranges,
        side: Side,
        columns: &[ColumnDesc],
        rows: usize,
        lasting: &[u8],
    ) -> KernelResult<()> {
        let symbols = join.side_symbols(side);
        self.with_sweep_mut(join, |sweep| {
            // SAFETY: forwarded to the caller.
            unsafe { sweep.push(side, columns, rows, lasting, symbols) }
        })
    }

    /// Tells that the range has no more rows of a side.
    pub fn finish(&mut self, join: &Ranges, side: Side) -> KernelResult<()> {
        self.with_sweep_mut(join, |sweep| {
            sweep.finish(side);
            Ok(())
        })
    }

    /// Tells that the source of a side failed to read the next row of the range.
    pub fn fail(&mut self, join: &Ranges, side: Side) -> KernelResult<()> {
        self.with_sweep_mut(join, |sweep| sweep.fail(side))
    }

    /// Snapshots a completed task's terminal error into `self.failure` before clearing `self.work`.
    fn record_failure(&mut self, sweep: &Splice, defer_if_waiting: bool) -> KernelResult<()> {
        self.failure.clear();
        self.failed_side = None;
        if defer_if_waiting && sweep.may_wait() {
            return Ok(());
        }
        if let Some(error) = sweep.failure() {
            // SAFETY: `error` lives in `sweep`'s `CellErrors`, which is readable now.
            unsafe { self.failure.push(*error) }?;
            self.failed_side = sweep.failed_side();
        }
        Ok(())
    }

    /// Ends the last stage of the task and begins the next one, see [`Splice::begin_stage`]. Returns
    /// the number of its batches. The task is over when it has none and waits for no side.
    pub fn begin_stage(&mut self, join: &Ranges, wanted: usize) -> KernelResult<usize> {
        match self.work {
            Work::None => Ok(0),
            Work::SweepAll { join_id, epoch } => {
                check_epoch(join, join_id, epoch)?;
                let (batches, waits_for) = {
                    let sweep = self
                        .only
                        .as_mut()
                        .ok_or_else(|| KernelError::invalid("a task that takes no rows"))?;
                    let batches = sweep.begin_stage(wanted)?;
                    (batches, sweep.waits_for())
                };
                self.waits_for = waits_for;
                if batches == 0 && waits_for.is_none() {
                    if let Some(sweep) = self.only.as_ref() {
                        self.failure.clear();
                        self.failed_side = None;
                        if let Some(error) = sweep.failure() {
                            // SAFETY: `error` lives in `sweep`'s `CellErrors`.
                            unsafe { self.failure.push(*error) }?;
                            self.failed_side = sweep.failed_side();
                        }
                    }
                    self.work = Work::None;
                }
                Ok(batches)
            }
            Work::Sweep { join_id, epoch, place } => {
                check_epoch(join, join_id, epoch)?;
                let (batches, waits_for) = join.rounds.run(|merge| {
                    // SAFETY: this driver owns `place` for the active round (`epoch` validated).
                    let range = unsafe { merge.swept.get(place) }?
                        .ok_or_else(|| KernelError::invalid("no such range"))?;
                    let batches = range.sweep.begin_stage(wanted)?;
                    let waits_for = range.sweep.waits_for();
                    if batches == 0 && waits_for.is_none() {
                        if join.count > 1 {
                            if let Some(partitioning) = join.partitioning() {
                                let Range { sweep, keys } = range;
                                keys.list(sweep.keys(), sweep.sides(), partitioning, join.tier)?;
                            }
                        }
                        self.record_failure(&range.sweep, true)?;
                    }
                    Ok((batches, waits_for))
                })?;
                self.waits_for = waits_for;
                if batches == 0 && waits_for.is_none() {
                    self.work = Work::None;
                }
                Ok(batches)
            }
            Work::Read { join_id, epoch, place, is_read } => {
                check_epoch(join, join_id, epoch)?;
                let batches = join.rounds.run(|merge| {
                    // SAFETY: nobody mutates `merge.linked` during a Read round (`epoch` validated).
                    let range = unsafe { merge.linked.iter() }
                        .nth(place)
                        .ok_or_else(|| KernelError::invalid("no such range"))?;
                    if is_read {
                        self.record_failure(&range.sweep, false)?;
                        return Ok(0);
                    }
                    let batches = range.sweep.waiting().len().div_ceil(BATCH_ROWS);
                    if batches == 0 {
                        self.record_failure(&range.sweep, false)?;
                    }
                    Ok(batches)
                })?;
                self.waits_for = None;
                if is_read || batches == 0 {
                    self.work = Work::None;
                } else {
                    self.work = Work::Read { join_id, epoch, place, is_read: true };
                }
                Ok(batches)
            }
        }
    }

    /// The side that the task needs a batch of, or its end, when a stage has no batch.
    pub fn waits_for(&self) -> Option<Side> {
        self.waits_for
    }

    /// The error at which the join is over, once the task is.
    pub fn failure(&self) -> Option<&CellError> {
        self.failure.records().first()
    }

    /// The side whose error ended the join, once the task is.
    pub fn failed_side(&self) -> Option<Side> {
        self.failed_side
    }

    /// Writes the rows of the batch `at` of the stage to `batch`: the columns of the left side, and
    /// then those of the right one.
    ///
    /// # Safety
    /// The texts that the join did not copy, and the dictionaries, are still there.
    pub unsafe fn read(
        &mut self,
        join: &Ranges,
        at: usize,
        batch: &mut RowBatch,
    ) -> KernelResult<()> {
        let Self { work, only, addresses, .. } = self;
        batch.clear();
        // SAFETY: as in `begin_stage`, and forwarded to the caller.
        let pairs = match *work {
            Work::None => {
                return Err(KernelError::invalid("a task that has no rows to read"));
            }
            Work::SweepAll { join_id, epoch } => {
                check_epoch(join, join_id, epoch)?;
                match only {
                    Some(sweep) => unsafe { sweep.read(at, addresses, batch) }?,
                    None => 0,
                }
            }
            Work::Sweep { join_id, epoch, place } => {
                check_epoch(join, join_id, epoch)?;
                join.rounds.run(|merge| {
                    // SAFETY: this driver owns `place` for the active round (`epoch` validated).
                    let range = unsafe { merge.swept.get(place) }?
                        .ok_or_else(|| KernelError::invalid("no such range"))?;
                    unsafe { range.sweep.read(at, addresses, batch) }
                })?
            }
            Work::Read { join_id, epoch, place, .. } => {
                check_epoch(join, join_id, epoch)?;
                join.rounds.run(|merge| {
                    // SAFETY: nobody mutates `merge.linked` or `merge.others` during Read.
                    let range = unsafe { merge.linked.iter() }
                        .nth(place)
                        .ok_or_else(|| KernelError::invalid("no such range"))?;
                    let pairs = range.sweep.waiting().chunks(BATCH_ROWS).nth(at);
                    let pairs = pairs.unwrap_or_default();
                    for (side, others) in merge.others.iter().enumerate() {
                        let own = range.rows(side);
                        let rows = pairs.iter().map(|pair| match waited_key(pair[side]) {
                            None => own.row(pair[side]),
                            Some(key) => match range.keys.before(side, key) {
                                NONE => own.row(NO_ROW),
                                row => row,
                            },
                        });
                        unsafe { own.gather_with(rows, others, addresses, batch) }?;
                    }
                    Ok(pairs.len())
                })?
            }
        };
        batch.end(pairs, None)
    }
}
