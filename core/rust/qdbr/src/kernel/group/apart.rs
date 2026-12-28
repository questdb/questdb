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
//! Rows that go to their partitions without a table: each run of rows with one key gets a group
//! of its own there. Whether another run has the same key shows when the partition merges.

use crate::allocator::{AcVec, QdbAllocator};
use crate::kernel::error::{KernelError, KernelResult};
use crate::kernel::expr::arena::Arena;
use crate::kernel::group::inputs::{Runs, Target};
use crate::kernel::group::sample::Sample;
use crate::kernel::group::spec::GroupSpec;
use crate::kernel::key_columns::{KeyForm, KeyReader, Keys, SymbolKeys};
use crate::kernel::key_runs::{RunKeys, Starts, Told};
use crate::kernel::lists::{Excess, Renew};
use crate::kernel::partition::{Partitioning, Spread};
use crate::kernel::row_store::copy_rows;
use crate::kernel::simd::{Tier, CHUNK};
use std::ops::Range;

/// The runs of a batch, in memory for the next one.
pub(super) struct Apart {
    tier: Tier,
    /// They follow each other and have all rows.
    ranges: AcVec<Range<usize>>,
    /// The row of the group of each in its partition.
    groups: AcVec<u64>,
    /// Some of the runs, by their keys.
    pub sample: Sample,
}

impl Renew for Apart {
    fn renew(&mut self, excess: &mut Excess) {
        self.ranges.renew(excess);
        self.groups.renew(excess);
        self.sample.renew(excess);
    }
}

impl Apart {
    pub fn new(tier: Tier, allocator: &QdbAllocator) -> Self {
        Self {
            tier,
            ranges: AcVec::new_in(allocator.clone()),
            groups: AcVec::new_in(allocator.clone()),
            sample: Sample::new(allocator),
        }
    }

    /// Adds a group without rows to `partitions` for each run of the `rows` rows of `keys`, and
    /// returns which of them takes which rows. The keys have their columns, and get their words
    /// here. Texts that do not last go to `texts`.
    ///
    /// # Safety
    /// As for [`Keys::store`].
    pub unsafe fn add(
        &mut self,
        spec: &GroupSpec,
        partitioning: Partitioning,
        keys: &mut KeyReader,
        rows: usize,
        partitions: &mut Spread,
        texts: &mut Arena,
    ) -> KernelResult<Target<'_>> {
        self.ranges.clear();
        self.groups.clear();
        keys.fill_words(rows, SymbolKeys::Own, self.tier)?;
        let keys = &*keys;
        let has_hashes = keys.form() == KeyForm::Hash;
        let (mut starts, mut runs) = (Starts::new(), RunKeys::new());
        let mut making = Making {
            tier: self.tier,
            spec,
            partitioning,
            keys,
            partitions,
            texts,
        };
        for first in (0..rows).step_by(CHUNK) {
            let count = CHUNK.min(rows - first);
            let words = keys.chunks().get(first / CHUNK);
            let words = words.ok_or_else(|| KernelError::invalid("rows without their keys"))?;
            starts.find(self.tier, Told::Words(&words.0), count);
            runs.take(self.tier, &words.0, None, !has_hashes, &starts);
            let hashes = if has_hashes {
                runs.words()
            } else {
                runs.hashes()
            };
            self.sample.add(self.tier, hashes, starts.rows().len());
            let mut groups = [0; CHUNK];
            let groups = groups.get_mut(..starts.rows().len()).unwrap_or_default();
            // SAFETY: forwarded to the caller, in the whole loop.
            unsafe { making.groups(first, starts.rows(), hashes, groups) }?;
            let has_repeats = groups.len() < count;
            if has_hashes && has_repeats && !unsafe { making.has_keys(first, &starts, groups) }? {
                // two keys with one hash, which is rare: each row gets a group of its own
                let mut is_start = [false; CHUNK];
                starts
                    .rows()
                    .iter()
                    .for_each(|&row| is_start[row as usize % CHUNK] = true);
                let is_other = |&row: &u32| !is_start[row as usize % CHUNK];
                let (mut others, mut hashes) = ([0; CHUNK], [0; CHUNK]);
                let mut len = 0;
                for row in (0..count as u32).filter(is_other) {
                    (others[len], hashes[len]) = (row, words.0[row as usize % CHUNK]);
                    len += 1;
                }
                let others = others.get(..len).unwrap_or_default();
                let mut own = [0; CHUNK];
                let own = own.get_mut(..len).unwrap_or_default();
                unsafe { making.groups(first, others, &hashes, own) }?;
                let (mut groups, mut own) = (groups.iter(), own.iter());
                let next = |&is_start: &bool| if is_start { groups.next() } else { own.next() };
                let by_row = is_start.iter().take(count).filter_map(next);
                self.groups.extend(by_row.copied())?;
                self.ranges
                    .extend((first..first + count).map(|row| row..row + 1))?;
                continue;
            }
            self.groups.extend_from_slice(groups)?;
            let ranges = starts.ranges();
            self.ranges
                .extend(ranges.map(|(start, end)| first + start..first + end))?;
        }
        let (ranges, groups, offset) = (&self.ranges, &self.groups, spec.key_size());
        Ok(if groups.len() == rows {
            Target::Each { rows: groups, offset }
        } else {
            Target::Runs(Runs { ranges, states: groups, offset })
        })
    }
}

/// What the groups of a batch are made of, and where they go.
struct Making<'a> {
    tier: Tier,
    spec: &'a GroupSpec,
    partitioning: Partitioning,
    keys: &'a KeyReader,
    partitions: &'a mut Spread,
    texts: &'a mut Arena,
}

impl Making<'_> {
    /// Makes a group without rows for each of `rows`, rows of the chunk that begins at `first`
    /// with `hashes`, and writes where it is to `groups`.
    ///
    /// # Safety
    /// As for [`Keys::store`].
    unsafe fn groups(
        &mut self,
        first: usize,
        rows: &[u32],
        hashes: &[u64; CHUNK],
        groups: &mut [u64],
    ) -> KernelResult<()> {
        let Self { spec, partitioning, keys, partitions, texts, .. } = self;
        let layout = &spec.key()?.layout;
        partitions.place(*partitioning, hashes, spec.row_size(), groups)?;
        let mut at = [0; CHUNK];
        for (at, row) in at.iter_mut().zip(rows) {
            *at = first as u32 + row;
        }
        let at = at.get(..rows.len()).unwrap_or_default();
        let (offset, empty) = (spec.key_size() as u64, spec.empty.as_ptr() as u64);
        // SAFETY: the groups are new rows of the partitions, with room for the key and behind it
        // the states. The rest is forwarded to the caller.
        unsafe {
            keys.store(layout, at, groups, Some(texts))?;
            let states = groups.iter().map(|&group| (empty, group + offset));
            copy_rows(states, spec.state_size);
        }
        Ok(())
    }

    /// Whether every row of the chunk that begins at `first` has the key that the group of its
    /// run has in `groups`, and not another one with the same hash.
    ///
    /// # Safety
    /// As for [`Keys::compare`].
    unsafe fn has_keys(&self, first: usize, starts: &Starts, groups: &[u64]) -> KernelResult<bool> {
        let layout = &self.spec.key()?.layout;
        let rows: [u32; CHUNK] = std::array::from_fn(|row| (first + row) as u32);
        let (mut own, mut is_equal) = ([0; CHUNK], [true; CHUNK]);
        let count = starts.count();
        let own = own.get_mut(..count).unwrap_or_default();
        starts.spread(groups, own);
        let rows = rows.get(..count).unwrap_or_default();
        let is_equal = is_equal.get_mut(..count).unwrap_or_default();
        // SAFETY: forwarded to the caller.
        unsafe { self.keys.compare(layout, self.tier, rows, own, is_equal) }?;
        Ok(is_equal.iter().all(|&is_equal| is_equal))
    }
}
