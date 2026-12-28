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
//! The table that all drivers of a LATEST ON write to when a table for each would take too much
//! memory: in parts by the hash of the keys, each with a lock of its own.

use crate::allocator::{AcVec, QdbAllocator};
use crate::kernel::error::{KernelError, KernelResult};
use crate::kernel::key_columns::hash_rows;
use crate::kernel::latest::merge::{Latest, Place};
use crate::kernel::latest::table::{Found, Table};
use crate::kernel::partition::Partitioning;
use crate::kernel::rounds::{lock, try_lock};
use crate::kernel::simd::{Tier, CHUNK};
use std::sync::atomic::{AtomicBool, AtomicUsize, Ordering};
use std::sync::{Arc, Mutex};

/// The most rows that a thread takes to the partitions at once, see [`SharedTable::most_rows`].
const MAX_ROWS: usize = 1 << 14;
/// The partitions for each driver, so that one seldom finds the next partition locked.
const DRIVER_PARTITIONS: usize = 4;
/// Of which a mask has a bit for each.
const MAX_BITS: u32 = 6;
/// The part of the query's memory limit that a partition stands for at least.
const PARTITION_LIMIT: usize = 1 << 21;

/// The latest row of each key of all drivers.
pub(super) struct SharedTable {
    partitioning: Partitioning,
    /// See [`Latest::window`].
    window: usize,
    /// Each partition, or the error that broke it.
    tables: AcVec<Mutex<KernelResult<Table>>>,
    /// Where the next thread starts, which spreads them over the partitions.
    next: AtomicUsize,
    /// What the partitions leave of the memory of the query, for the batches of the drivers,
    /// when they make room ahead. The holder of `growth` alone makes any, so that two of them
    /// never take the same bytes.
    spare: usize,
    growth: Mutex<()>,
    /// Whether no driver has rows of its own any more.
    has_all: AtomicBool,
}

/// The numbers of rows, by the partition of their hashes.
pub(super) struct Parts {
    /// The partition of each row.
    partitions: AcVec<u8>,
    rows: AcVec<u32>,
    /// Where the rows of each partition end, and those of the next one start.
    ends: [u32; 1 << MAX_BITS],
}

impl Parts {
    pub fn new(allocator: &QdbAllocator) -> Self {
        Self {
            partitions: AcVec::new_in(allocator.clone()),
            rows: AcVec::new_in(allocator.clone()),
            ends: [0; 1 << MAX_BITS],
        }
    }

    pub fn clear(&mut self) {
        self.partitions.clear();
    }

    /// Adds a row for each of `hashes`.
    pub fn add(&mut self, table: &SharedTable, hashes: &[u64]) -> KernelResult<()> {
        let partitioning = table.partitioning;
        let partitions = hashes.iter().map(|&hash| partitioning.of(hash) as u8);
        Ok(self.partitions.extend(partitions)?)
    }

    /// Lists the rows, whose numbers start at `first`, by partition, and else in their order.
    pub fn list(&mut self, first: u32) -> KernelResult<()> {
        const MASK: u8 = (1 << MAX_BITS) - 1;
        let Self { partitions, rows, ends } = self;
        let mut counts = [0; 1 << MAX_BITS];
        for &partition in partitions.iter() {
            counts[(partition & MASK) as usize] += 1;
        }
        let mut start = 0;
        for (end, count) in ends.iter_mut().zip(counts) {
            *end = start;
            start += count;
        }
        rows.resize(partitions.len(), 0)?;
        for (row, &partition) in (first..).zip(partitions.iter()) {
            let end = &mut ends[(partition & MASK) as usize];
            if let Some(own) = rows.get_mut(*end as usize) {
                *own = row;
            }
            *end += 1;
        }
        Ok(())
    }

    fn of(&self, partition: usize) -> &[u32] {
        let end = |partition: usize| self.ends.get(partition).copied().unwrap_or(0) as usize;
        let start = partition.checked_sub(1).map_or(0, end);
        self.rows.get(start..end(partition)).unwrap_or_default()
    }
}

impl SharedTable {
    /// One for `drivers` drivers of a query, which leaves them `spare` bytes of its memory.
    pub fn new(
        latest: &Latest,
        drivers: usize,
        spare: usize,
        allocator: &QdbAllocator,
    ) -> KernelResult<Self> {
        let limit = allocator.query_limit().unwrap_or(usize::MAX);
        let count = (drivers * DRIVER_PARTITIONS).min(limit / PARTITION_LIMIT);
        let bits = count.max(1).ilog2().min(MAX_BITS);
        let partitioning = Partitioning { prior_bits: 0, bits };
        let mut tables = AcVec::with_capacity_in(partitioning.count(), allocator.clone())?;
        for _ in 0..partitioning.count() {
            let table = Table::of_partition(&latest.spec, &latest.layout, partitioning, allocator)?;
            tables.push(Mutex::new(Ok(table)))?;
        }
        Ok(Self {
            partitioning,
            window: latest.window,
            tables,
            next: AtomicUsize::new(0),
            spare,
            growth: Mutex::new(()),
            has_all: AtomicBool::new(false),
        })
    }

    /// Moves the rows of `places`, those that the drivers have of their own, here, unless other
    /// threads did, for whom it waits: a row that came before the last of them would take its
    /// memory while some rows still take theirs twice.
    pub fn gather(
        &self,
        latest: &Latest,
        places: &Mutex<AcVec<Arc<Place, QdbAllocator>>>,
    ) -> KernelResult<()> {
        if self.has_all.load(Ordering::Acquire) {
            return Ok(());
        }
        // no driver that comes later has any
        let count = lock(places)?.len();
        let first = self.next.fetch_add(1, Ordering::Relaxed);
        for at in 0..count {
            let place = lock(places)?.get((first + at) % count).cloned();
            let Some(place) = place else {
                continue;
            };
            let mut own = lock(&place)?;
            let result = match &mut *own {
                Ok(found) => match found.take() {
                    Some(Found::Keys(table)) => self.absorb(latest, *table),
                    _ => Ok(()),
                },
                Err(error) => Err(error.clone()),
            };
            if let Err(error) = result {
                *own = Err(error.clone());
                return Err(error);
            }
        }
        self.has_all.store(true, Ordering::Release);
        Ok(())
    }

    /// The rows that a thread takes to the partitions at once: enough for each of them to be
    /// worth its lock, and no more, as each driver has memory for their numbers.
    pub fn most_rows(&self) -> usize {
        MAX_ROWS.min(self.tables.len() * self.window)
    }

    /// Has `write` add the rows of each partition of `parts` to its table, which no one else
    /// uses. The partitions come in any order: those that others use come last. An error breaks
    /// the table, and with it the query.
    pub fn write_all(
        &self,
        parts: &Parts,
        mut write: impl FnMut(&[u32], &mut Table) -> KernelResult<()>,
    ) -> KernelResult<()> {
        let count = self.tables.len();
        let first = self.next.fetch_add(1, Ordering::Relaxed) * DRIVER_PARTITIONS;
        let mut left: u64 = 0;
        for at in (0..count).filter(|&at| !parts.of(at).is_empty()) {
            left |= 1 << at;
        }
        while left != 0 {
            let mut is_locked = true;
            for at in (0..count).map(|at| (first + at) % count) {
                if left & 1 << at == 0 {
                    continue;
                }
                let Some(table) = self.tables.get(at) else {
                    continue;
                };
                if let Some(mut table) = try_lock(table)? {
                    self.write_to(&mut table, parts.of(at), &mut write)?;
                    left &= !(1 << at);
                    is_locked = false;
                }
            }
            if let (true, Some(table)) =
                (is_locked, self.tables.get(left.trailing_zeros() as usize))
            {
                let at = left.trailing_zeros() as usize;
                self.write_to(&mut *lock(table)?, parts.of(at), &mut write)?;
                left &= !(1 << at);
            }
        }
        Ok(())
    }

    fn write_to(
        &self,
        table: &mut KernelResult<Table>,
        rows: &[u32],
        write: &mut impl FnMut(&[u32], &mut Table) -> KernelResult<()>,
    ) -> KernelResult<()> {
        let result = match table {
            Ok(table) if table.has_room(rows.len()) => write(rows, table),
            Ok(table) => self.grow(table, rows, write),
            Err(error) => Err(error.clone()),
        };
        if let Err(error) = &result {
            *table = Err(error.clone());
        }
        result
    }

    /// Writes rows whose keys may take more room than the table has. Where it cannot have that
    /// for all of them, it takes what those keys need that it lacks.
    fn grow(
        &self,
        table: &mut Table,
        rows: &[u32],
        write: &mut impl FnMut(&[u32], &mut Table) -> KernelResult<()>,
    ) -> KernelResult<()> {
        let growth = lock(&self.growth)?;
        if table.make_room(rows.len(), self.tables.len(), self.spare)? {
            drop(growth);
        }
        write(rows, table)
    }

    /// Moves the rows of the table of a driver here.
    fn absorb(&self, latest: &Latest, mut other: Table) -> KernelResult<()> {
        other.kept.failed.sort();
        let (keys, tier) = (other.keys.keys(), Tier::detect());
        let mut parts = Parts::new(other.kept.failed.allocator());
        let mut hashes = [0; CHUNK];
        for first in (0..keys.len()).step_by(self.most_rows()) {
            let end = keys.len().min(first + self.most_rows());
            parts.clear();
            for from in (first..end).step_by(CHUNK) {
                let count = CHUNK.min(end - from);
                let (form, start) = (other.keys.form(), keys.row(from));
                // SAFETY: the map has a key for each number.
                unsafe { hash_rows(form, tier, start, keys.stride(), count, &mut hashes) };
                parts.add(self, hashes.get(..count).unwrap_or_default())?;
            }
            parts.list(first as u32)?;
            self.write_all(&parts, |rows, table| {
                table.absorb(&latest.layout, &other, rows)
            })?;
        }
        Ok(())
    }

    /// Hands over the partitions, which have no key in common.
    pub fn take(&self, mut add: impl FnMut(Found) -> KernelResult<()>) -> KernelResult<()> {
        let allocator = self.tables.allocator();
        for table in self.tables.iter() {
            let mut table = lock(table)?;
            let taken = Err(KernelError::invalid("a table of a LATEST ON after its end"));
            let table = Box::try_new_in(std::mem::replace(&mut *table, taken)?, allocator.clone())?;
            add(Found::Keys(table))?;
        }
        Ok(())
    }
}
