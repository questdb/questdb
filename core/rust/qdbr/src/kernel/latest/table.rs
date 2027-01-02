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

//! The latest rows that one driver of a LATEST ON, or several of them, keep.

use crate::allocator::{AcVec, QdbAllocator};
use crate::kernel::error::KernelResult;
use crate::kernel::key_columns::{Keys, StoredKeys};
use crate::kernel::key_map::KeyMap;
use crate::kernel::latest::spec::{LatestSpec, Newness, Order};
use crate::kernel::lists::{Excess, Renew};
use crate::kernel::partition::Partitioning;
use crate::kernel::row_store::{copy_row, Kept, RowArray, RowBuffer, RowLayout};
use crate::kernel::simd::{Tier, CHUNK};

/// The bytes of texts and errors of replaced rows from which a table drops them, and the maximum
/// chunk size allocated ahead for text arenas so chunk-by-chunk compaction fits tight RSS budgets.
const MIN_GARBAGE: usize = 512 << 10;
/// The part of the query's memory limit that stands for [`MIN_GARBAGE`] when it is less.
const LIMIT_SHARE: usize = 64;
/// What the index of the keys takes for each of them once it is full.
const INDEX_BYTES: usize = 32;

/// What the row of a key starts with: how it compares with other rows of the key.
#[derive(Copy, Clone)]
pub(super) struct Head {
    /// The same for all rows unless the times tell the later one, see [`Newness::Time`].
    pub time: i64,
    /// See [`Rank`](crate::kernel::latest::spec::Rank).
    pub rank: u64,
    /// The place of the key in the output, of which only the order matters.
    pub order: u64,
}

/// Where a row has its [`Head`]: the rank, then the time and the order where the rank does not
/// tell them.
#[derive(Copy, Clone)]
pub(super) struct HeadLayout {
    has_time: bool,
    has_order: bool,
}

impl HeadLayout {
    /// The offset of the time.
    pub const TIME: usize = size_of::<u64>();

    pub fn of(spec: &LatestSpec) -> Self {
        Self {
            has_time: matches!(spec.newness, Newness::Time(..)),
            has_order: spec.order != Order::Rows,
        }
    }

    /// The bytes that the head takes.
    pub fn size(self) -> usize {
        (1 + self.has_time as usize + self.has_order as usize) * size_of::<u64>()
    }

    /// The offset of the order, if the row has one.
    fn order(self) -> Option<usize> {
        self.has_order.then_some(self.size() - size_of::<u64>())
    }

    /// Whether a new row whose bytes are all 0 loses against any other, and needs no order.
    fn is_empty_zero(self) -> bool {
        !self.has_time && !self.has_order
    }

    /// # Safety
    /// `row` is the address of a row with this head.
    #[inline(always)]
    pub unsafe fn read(self, row: u64) -> Head {
        // SAFETY: forwarded to the caller, in the whole function.
        let rank = unsafe { rank_of(row) };
        let time = match self.has_time {
            true => unsafe { ((row as usize + Self::TIME) as *const i64).read() },
            false => 0,
        };
        let order = self.order().map_or(rank, |at| unsafe {
            ((row as usize + at) as *const u64).read()
        });
        Head { time, rank, order }
    }

    /// Notes that the key of `row` came with `order`, if no earlier one is known.
    ///
    /// # Safety
    /// As for [`HeadLayout::read`], and no one else uses the row.
    #[inline(always)]
    pub unsafe fn meet(self, row: u64, order: u64) {
        if let Some(at) = self.order() {
            let known = (row as usize + at) as *mut u64;
            // SAFETY: forwarded to the caller.
            unsafe { known.write(known.read().min(order)) };
        }
    }

    /// Makes the head of a new row, whose bytes are all 0, one that loses against any other.
    ///
    /// # Safety
    /// As for [`HeadLayout::meet`].
    unsafe fn begin(self, row: u64, order: u64) {
        // SAFETY: forwarded to the caller, in the whole function.
        if self.has_time {
            unsafe { ((row as usize + Self::TIME) as *mut i64).write(i64::MIN) };
        }
        if let Some(at) = self.order() {
            unsafe { ((row as usize + at) as *mut u64).write(order) };
        }
    }
}

/// The rank of a row that starts with a [`Head`].
///
/// # Safety
/// `row` is the address of such a row.
#[inline(always)]
pub(super) unsafe fn rank_of(row: u64) -> u64 {
    // SAFETY: forwarded to the caller.
    unsafe { (row as *const u64).read() }
}

/// What a row starts with that was the newest one of its symbols when a driver met it.
#[derive(Copy, Clone)]
#[repr(C)]
pub(super) struct SymbolHead {
    /// The place of the key.
    pub place: u32,
    /// How new the row is, see [`Symbols::is_newest`](super::symbols::Symbols::is_newest).
    pub newness: u32,
    /// See [`Rank`](crate::kernel::latest::spec::Rank).
    pub rank: u64,
}

/// The rows that a driver keeps.
#[allow(clippy::large_enum_variant)]
pub(super) enum Found {
    /// Those that won by the array of all symbols, which the drivers share, each behind its
    /// [`SymbolHead`].
    Symbols {
        rows: RowBuffer,
        kept: Kept,
    },
    Keys(Box<Table, QdbAllocator>),
}

impl Renew for Found {
    fn renew(&mut self, excess: &mut Excess) {
        match self {
            Self::Symbols { rows, kept } => {
                rows.renew(excess);
                kept.renew(excess);
            }
            Self::Keys(table) => {
                table.keys.renew(excess);
                table.rows.renew(excess);
                table.kept.renew(excess);
            }
        }
    }
}

impl Found {
    pub fn kept(&self) -> &Kept {
        match self {
            Self::Symbols { kept, .. } => kept,
            Self::Keys(table) => &table.kept,
        }
    }
}

/// The latest row of each key.
pub(super) struct Table {
    pub keys: KeyMap,
    /// By the number of a key its row, behind the [`Head`].
    pub rows: RowArray,
    pub heads: HeadLayout,
    /// What the rows point at. A failed cell goes by the rank of its row, which tells it from
    /// those of the rows before.
    pub kept: Kept,
    /// See [`MIN_GARBAGE`].
    slack: usize,
}

/// The most bytes that a new key takes in a table, but for its texts.
pub(super) fn key_size(spec: &LatestSpec, layout: &RowLayout) -> usize {
    spec.key.layout.stride() + layout.stride() + INDEX_BYTES
}

impl Table {
    /// One of `count` tables that share the memory of the query.
    pub fn new(
        spec: &LatestSpec,
        layout: &RowLayout,
        count: usize,
        allocator: &QdbAllocator,
    ) -> KernelResult<Self> {
        let keys = KeyMap::new(&spec.key.shape, Tier::detect(), allocator)?;
        Self::with_keys(keys, spec, layout, count, allocator)
    }

    /// One for the keys of one of the partitions of `partitioning`. It takes little memory
    /// ahead but for [`Table::make_room`].
    pub fn of_partition(
        spec: &LatestSpec,
        layout: &RowLayout,
        partitioning: Partitioning,
        allocator: &QdbAllocator,
    ) -> KernelResult<Self> {
        let keys = KeyMap::of_partition(&spec.key.shape, Tier::detect(), allocator)?;
        let mut table = Self::with_keys(keys, spec, layout, partitioning.count(), allocator)?;
        table.keys.grow_little();
        table.rows.grow_little();
        Ok(table)
    }

    fn with_keys(
        keys: KeyMap,
        spec: &LatestSpec,
        layout: &RowLayout,
        count: usize,
        allocator: &QdbAllocator,
    ) -> KernelResult<Self> {
        let mut table = Self {
            keys,
            rows: RowArray::new(layout.stride(), allocator)?,
            heads: HeadLayout::of(spec),
            kept: Kept::new(allocator),
            slack: 0,
        };
        table.share_limit(count);
        Ok(table)
    }

    /// Has the empty table be one of `count` that share the memory of the query.
    pub fn share_limit(&mut self, count: usize) {
        let share = |limit| MIN_GARBAGE.min(limit / LIMIT_SHARE / count);
        let limit = self.kept.failed.allocator().query_limit();
        self.slack = limit.map_or(MIN_GARBAGE, share);
        self.keys.share_limit(count, self.slack);
        self.kept.texts.limit_chunks(self.slack);
    }

    /// The bytes of the keys, the rows and what they point at. The table takes at most twice as
    /// much, and as much again while it grows, besides an array of keys and texts ahead.
    pub fn size(&self) -> usize {
        let rows = self.rows.len() * (self.rows.stride() + INDEX_BYTES);
        self.keys.size() + rows + self.kept.size()
    }

    /// Whether `more` new keys take memory for their texts alone.
    pub fn has_room(&self, more: usize) -> bool {
        self.rows.len() + more <= self.rows.capacity() && self.keys.has_room(more)
    }

    /// Makes room for `more` keys and some that may follow, or returns false when `tables`
    /// tables that do the same would leave less than `spare` bytes of the query's memory limit:
    /// what one of them has ahead may not be what another one needs.
    pub fn make_room(&mut self, more: usize, tables: usize, spare: usize) -> KernelResult<bool> {
        let rows = self.rows.len() + more;
        let allocator = self.kept.failed.allocator();
        let size = |rows: usize| self.keys.room_size(rows) + rows * self.rows.stride();
        let own = size(self.rows.capacity());
        let text_per_row = self.kept.size() / self.rows.len().max(1);
        let leaves_spare = |&target: &usize| {
            let extra_texts = target
                .saturating_sub(self.rows.len())
                .saturating_mul(text_per_row);
            // the table has its old memory until it has moved
            allocator
                .has_room(tables * (size(target).saturating_sub(own) + extra_texts) + own + spare)
        };
        let Some(rows) = [2 * rows, rows + rows / 4].into_iter().find(leaves_spare) else {
            return Ok(false);
        };
        self.keys.reserve(rows)?;
        self.rows.reserve(rows)?;
        Ok(true)
    }

    /// Writes to `targets` the address of the row of each of `keys`. A new key gets a row that
    /// loses against any other, and `order` tells its place in the output.
    ///
    /// # Safety
    /// The keys are readable, and no one else uses the table.
    pub unsafe fn find(
        &mut self,
        tier: Tier,
        keys: &mut impl Keys,
        order: impl Fn(u32) -> u64,
        numbers: &mut AcVec<u32>,
        targets: &mut AcVec<u64>,
    ) -> KernelResult<()> {
        let count = keys.rows();
        numbers.resize(count, 0)?;
        targets.resize(count, 0)?;
        // SAFETY: forwarded to the caller.
        unsafe { self.keys.number(keys, numbers) }?;
        let (added, known) = (self.keys.added(), self.rows.len());
        self.rows.extend(added.len())?;
        let size = added.len() * self.rows.stride();
        // SAFETY: these are the new rows. The first writer replaces their values.
        unsafe { (self.rows.row(known) as *mut u8).write_bytes(0, size) };
        self.rows.address_all(tier, numbers, targets);
        if !self.heads.is_empty_zero() {
            for &row in added {
                if let Some(&target) = targets.get(row as usize) {
                    // SAFETY: the target of each row is one of the array.
                    unsafe { self.heads.begin(target, order(row)) };
                }
            }
        }
        Ok(())
    }

    /// Fast path for `Newness::First` on an unshared driver table: only writes targets for
    /// newly discovered keys (`self.keys.added()`), avoiding per-row address computation on
    /// duplicate keys and avoiding zeroing 8-byte rank-only rows.
    ///
    /// # Safety
    /// The keys are readable, and no one else uses the table.
    pub unsafe fn find_first(
        &mut self,
        keys: &mut impl Keys,
        order: impl Fn(u32) -> u64,
        numbers: &mut AcVec<u32>,
        targets: &mut AcVec<u64>,
    ) -> KernelResult<()> {
        let count = keys.rows();
        numbers.resize(count, 0)?;
        // SAFETY: forwarded to the caller.
        unsafe { self.keys.number(keys, numbers) }?;
        let added = self.keys.added();
        targets.clear();
        if added.is_empty() {
            return Ok(());
        }
        let known = self.rows.len();
        self.rows.extend(added.len())?;
        if self.rows.stride() > size_of::<u64>() {
            let size = added.len() * self.rows.stride();
            // SAFETY: these are the new rows. The first writer replaces their values.
            unsafe { (self.rows.row(known) as *mut u8).write_bytes(0, size) };
        }
        targets.reserve(added.len())?;
        let has_head = !self.heads.is_empty_zero();
        for &row in added {
            let number = numbers.get(row as usize).copied().unwrap_or(0) as usize;
            let target = self.rows.row(number);
            targets.push(target)?;
            if has_head {
                // SAFETY: the target of each row is one of the array.
                unsafe { self.heads.begin(target, order(row)) };
            }
        }
        Ok(())
    }

    /// Takes the rows `own` of another table, whose failed cells are sorted. Of a key that both
    /// have, the latest row stays.
    pub fn absorb(&mut self, layout: &RowLayout, other: &Self, own: &[u32]) -> KernelResult<()> {
        let allocator = self.kept.failed.allocator().clone();
        let tier = Tier::detect();
        let mut keys = StoredKeys::new(other.keys.form(), &allocator);
        let (mut numbers, mut targets) = (
            AcVec::new_in(allocator.clone()),
            AcVec::new_in(allocator.clone()),
        );
        // few at a time, as all drivers do this at the moment when memory gets scarce
        for own in own.chunks(CHUNK) {
            let own = own.iter().map(|&number| number as usize);
            // SAFETY: both tables have a key and a row for each number, which no one else uses.
            unsafe {
                keys.read_rows(own.clone().map(|number| other.keys.keys().row(number)))?;
                self.find(tier, &mut keys, |_| u64::MAX, &mut numbers, &mut targets)?;
                self.keys.keep_added()?;
                for (number, &target) in own.zip(targets.iter()) {
                    let row = other.rows.row(number);
                    let (new, own) = (self.heads.read(row), self.heads.read(target));
                    if (new.time, new.rank) >= (own.time, own.rank) {
                        let (old, name) = (Some(target), new.rank);
                        self.kept
                            .take_row(layout, &other.kept, row, old, name, name)?;
                        copy_row(row, target, layout.stride());
                    }
                    self.heads.meet(target, new.order.min(own.order));
                }
            }
            self.collect_garbage(layout)?;
        }
        Ok(())
    }

    /// Drops the texts and the errors of replaced rows, once they are most of all, or take much
    /// of the memory that the query has left.
    pub fn collect_garbage(&mut self, layout: &RowLayout) -> KernelResult<()> {
        let garbage = self.kept.garbage();
        let live = self.kept.size().saturating_sub(garbage);
        let allocator = self.kept.failed.allocator();
        let var_fields = layout
            .fields()
            .iter()
            .filter(|field| field.ty.is_variable())
            .count();
        let retain_room = 4 * garbage + self.rows.len() * 16 * var_fields.max(1);
        let is_scarce = || garbage > live / 8 && !allocator.has_room(retain_room);
        if garbage > (live / 3).max(self.slack) || is_scarce() {
            let rows = self.named_rows();
            // SAFETY: the table has a row for each key, which no one else uses.
            unsafe { self.kept.retain(layout, rows) }?;
        }
        Ok(())
    }

    /// Has the failed cells of the rows go by the addresses of these, and drops all others.
    pub fn name_failed(&mut self) -> KernelResult<()> {
        if self.kept.failed.is_empty() {
            return Ok(());
        }
        self.kept.failed.sort();
        self.kept.failed = self.kept.failed.renamed(self.named_rows())?;
        Ok(())
    }

    /// The address of each row, and its rank, which its failed cells go by.
    fn named_rows(&self) -> impl Iterator<Item = (u64, u64)> + Clone + use<> {
        let (first, stride) = (self.rows.row(0), self.rows.stride() as u64);
        (0..self.rows.len() as u64).map(move |number| {
            let row = first + number * stride;
            // SAFETY: a row of the table starts with a head.
            (row, unsafe { rank_of(row) })
        })
    }
}
