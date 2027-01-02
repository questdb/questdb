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

//! What a driver of a window of [totals](crate::kernel::window::totals) does with its rows.
//!
//! It keeps no row of its own for each of the input, but an *entry* for each key: a row of the
//! store with the key, a state for each call and room for the results. A batch notes which entry
//! each of its rows belongs to, and finds the results there in the end.
//!
//! A map of many keys lies outside the caches of a core, and is worth that only as long as it
//! finds keys again. When it no longer does, the driver goes on with an empty one, or makes an
//! entry for each row for a while when nearly all keys were new. A key may so have several
//! entries of a driver, as it has some of several drivers, and the rounds merge them all.
//!
//! ns per row of `sum(DOUBLE)` over 2 million rows by an INT, one thread, by the number of keys:
//!
//! | | 4 | 100 | 100,000 | 1,000,000 |
//! |---|---|---|---|---|
//! | rows in partitions, as other windows | 15.0 | 13.0 | 18.3 | 27.7 |
//! | entries | 3.9 | 4.3 | 9.8 | 39.3 |
//!
//! Two rows per key are the worst case, and one map for all of them takes 49. A row that finds
//! no key again costs its part of the map that found this out, and the merge.

use crate::allocator::{AcVec, QdbAllocator};
use crate::kernel::agg::heap::Heap;
use crate::kernel::agg::States;
use crate::kernel::error::{KernelError, KernelResult};
use crate::kernel::expr::vector::{Sel, Vector};
use crate::kernel::key_columns::{KeyReader, Keys};
use crate::kernel::key_map::KeyMap;
use crate::kernel::key_spec::KeySpec;
use crate::kernel::partition::Partitioning;
use crate::kernel::row_store::ColumnReader;
use crate::kernel::simd::Tier;
use crate::kernel::window::create::create_total;
use crate::kernel::window::operator::collect::Collected;
use crate::kernel::window::operator::spec::WindowSpec;
use crate::kernel::window::totals::Total;
use crate::kernel::BATCH_ROWS;

/// The keys from which on a driver watches whether its map still finds some: those of a map
/// that fills the second-level cache of a core.
const WATCHED_KEYS: usize = if cfg!(test) { 1 << 8 } else { 1 << 16 };
/// The rows that tell.
const WATCHED_ROWS: usize = if cfg!(test) { 1 << 7 } else { 1 << 14 };
/// The rows that get entries of their own before the driver tries a map again.
const SKIPPED_ROWS: usize = if cfg!(test) { 1 << 11 } else { 1 << 20 };

/// What a driver does with the next batch.
#[derive(Copy, Clone)]
enum Pass {
    /// Finds the entry of each row, until the map has `limit` keys.
    Find { limit: usize },
    /// As before, and counts how many of `rows` rows have one of the first `known` entries.
    Watch {
        known: usize,
        rows: usize,
        old: usize,
    },
    /// Makes an entry for each of the next `rows` rows.
    Skip { rows: usize },
}

/// A call, and the values that it reads of a batch.
struct Added {
    total: Box<dyn Total>,
    args: AcVec<Vector>,
}

/// Adds rows to entries.
pub(super) struct Adder {
    tier: Tier,
    pass: Pass,
    map: KeyMap,
    /// The entry of the first key of the map. The next keys have the next ones.
    first: usize,
    calls: AcVec<Added>,
    /// By row of a batch: the address of its entry.
    addresses: AcVec<u64>,
    /// The rows of a batch that get an entry, in the order of these, and the hashes of their
    /// keys.
    new: AcVec<u32>,
    hashes: AcVec<u64>,
    heap: Heap,
}

impl Adder {
    pub fn new(
        spec: &WindowSpec,
        keys: &KeySpec,
        tier: Tier,
        allocator: &QdbAllocator,
    ) -> KernelResult<Self> {
        let mut calls = AcVec::with_capacity_in(spec.calls.len(), allocator.clone())?;
        for index in 0..spec.calls.len() {
            let call = spec.call(index);
            let mut args = AcVec::new_in(allocator.clone());
            for ty in call.args {
                let width = ty.vector_width();
                let width = width.ok_or_else(|| KernelError::invalid("an argument of no width"))?;
                args.push(Vector::new(width))?;
            }
            let total = create_total(call, tier, allocator)?;
            calls.push(Added { total, args })?;
        }
        let mut addresses = AcVec::new_in(allocator.clone());
        addresses.resize(BATCH_ROWS, 0)?;
        Ok(Self {
            tier,
            pass: Pass::Find { limit: WATCHED_KEYS },
            map: KeyMap::new(&keys.shape, tier, allocator)?,
            first: 0,
            calls,
            addresses,
            new: AcVec::new_in(allocator.clone()),
            hashes: AcVec::new_in(allocator.clone()),
            heap: Heap::new(allocator.clone()),
        })
    }

    /// Adds the rows of a batch, whose keys and kept columns were read, to the entries of
    /// `collected`, and writes the number of the entry of each row to `entries`.
    ///
    /// # Safety
    /// The memory of the batch is still readable, and `collected` has the entries of this
    /// driver.
    pub unsafe fn add(
        &mut self,
        spec: &WindowSpec,
        partitioning: Partitioning,
        keys: &mut KeyReader,
        columns: &[ColumnReader],
        collected: &mut Collected,
        entries: &mut [u32],
    ) -> KernelResult<()> {
        let (Some(own), Some(store)) = (&spec.keys, &mut collected.store) else {
            return Err(KernelError::invalid("totals of no partitions"));
        };
        let rows = entries.len();
        if store.entries.len() + rows > u32::MAX as usize {
            return Err(KernelError::query("too many partitions of a window"));
        }
        let next = store.entries.len();
        let first = if let Pass::Skip { .. } = self.pass {
            keys.hash(self.tier)?;
            self.new.clear();
            self.new.extend(0..rows as u32)?;
            self.hashes.clear();
            self.hashes.extend_from_slice(&keys.hashes()[..rows])?;
            entries.copy_from_slice(&self.new);
            next
        } else {
            let known = self.map.len();
            if known == 0 {
                self.first = next;
            }
            // SAFETY: forwarded to the caller, here and below.
            unsafe { self.map.number(keys, entries) }?;
            let added = self.map.added();
            self.new.resize(added.len(), 0)?;
            self.hashes.resize(added.len(), 0)?;
            if !added.is_empty() {
                keys.hash(self.tier)?;
            }
            for &row in added {
                let at = entries[row as usize] as usize - known;
                self.new[at] = row;
                self.hashes[at] = keys.hashes()[row as usize];
            }
            self.first
        };
        if !self.new.is_empty() {
            let new = store.add_entries(spec, partitioning, &self.hashes)?;
            unsafe { keys.store(&own.layout, &self.new, new, Some(&mut collected.arena)) }?;
            for (call, state) in self.calls.iter().zip(spec.states()) {
                let states = unsafe { States::new(new, state) };
                call.total.aggregate().init(states);
            }
        }
        let addresses = &mut self.addresses[..rows];
        for (entry, address) in entries.iter_mut().zip(addresses.iter_mut()) {
            *entry += first as u32;
            // SAFETY: the map gives its keys the numbers below its length, and there is an
            // entry for each of them from `first` on.
            *address = unsafe { *store.entries.get_unchecked(*entry as usize) };
        }
        for ((call, state), own) in self.calls.iter_mut().zip(spec.states()).zip(&*spec.calls) {
            for (arg, &column) in call.args.iter_mut().zip(own.args.iter()) {
                let values = columns[column as usize].vector();
                unsafe { arg.borrow(values.bytes().as_ptr(), rows, values.is_scalar()) };
            }
            let states = unsafe { States::new(addresses, state) };
            let aggregate = call.total.aggregate();
            aggregate.update(&call.args, Sel::All(rows), states, &mut self.heap)?;
        }
        self.adapt(entries, store.entries.len());
        Ok(())
    }

    /// Decides what to do with the batch after one whose rows have the entries `numbers`, the
    /// last of which made them `entries`.
    fn adapt(&mut self, numbers: &[u32], entries: usize) {
        let (keys, rows) = (self.map.len(), numbers.len());
        self.pass = match self.pass {
            Pass::Find { limit } if keys < limit => return,
            Pass::Find { .. } => Pass::Watch { known: entries, rows: 0, old: 0 },
            Pass::Watch { known, rows: seen, old } => {
                let is_old = |&&number: &&u32| number < known as u32;
                let old = old + numbers.iter().filter(is_old).count();
                let rows = seen + rows;
                if rows < WATCHED_ROWS {
                    Pass::Watch { known, rows, old }
                } else if old * 10 >= rows {
                    // the map still finds what it has
                    Pass::Find { limit: 2 * keys }
                } else {
                    self.map.clear();
                    if (entries - known) * 10 >= rows * 9 {
                        Pass::Skip { rows: SKIPPED_ROWS }
                    } else {
                        Pass::Find { limit: WATCHED_KEYS }
                    }
                }
            }
            Pass::Skip { rows: left } if left > rows => Pass::Skip { rows: left - rows },
            Pass::Skip { .. } => Pass::Find { limit: WATCHED_KEYS },
        };
    }
}
