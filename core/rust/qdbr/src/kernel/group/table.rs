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
//! The groups of one thread: a number for each key, and an array of states by number.

use crate::allocator::{AcVec, QdbAllocator};
use crate::kernel::agg::heap::Heap;
use crate::kernel::agg::{SharedStates, States};
use crate::kernel::error::KernelResult;
use crate::kernel::expr::arena::Arena;
use crate::kernel::expr::input::{ColumnDesc, DictInput};
use crate::kernel::expr::vector::Sel;
use crate::kernel::group::dict_cache::{synthetic_dict_desc, DictGroupCache};
use crate::kernel::group::spec::GroupSpec;
use crate::kernel::key_columns::{hash_rows, KeyReader, PendingDict, StoredKeys, SymbolKeys};
use crate::kernel::key_map::KeyMap;
use crate::kernel::lists::{room_for, Excess, Renew};
use crate::kernel::partition::{Partitioning, Spread};
use crate::kernel::row_store::{copy_row, copy_rows, RowArray};
use crate::kernel::simd::{dispatch, Simd, SimdTask, Tier, CHUNK};
use crate::kernel::BATCH_ROWS;

/// The most bytes that the texts of the groups of a partition take ahead. The last chunk of each is
/// half empty, so chunks that went on growing would leave a fifth of the memory unused.
const TEXTS_AHEAD: usize = 1 << 16;

/// Groups back to back in memory: the key and the states of the group `i` lie `i` strides
/// after the first ones.
#[derive(Copy, Clone, Debug)]
pub(crate) struct GroupRun {
    pub rows: usize,
    pub keys: u64,
    pub key_stride: usize,
    pub states: u64,
    pub state_stride: usize,
}

/// A part of a completed grouping result: `groups` consecutive groups in `run`, starting at `first`.
#[derive(Copy, Clone, Debug)]
pub(crate) struct GroupPart {
    pub run: GroupRun,
    pub first: usize,
    pub groups: usize,
}

impl GroupRun {
    /// No groups.
    pub const EMPTY: Self = Self {
        rows: 0,
        keys: 0,
        key_stride: 0,
        states: 0,
        state_stride: 0,
    };

    /// The address of the key of a group.
    pub fn key(&self, group: usize) -> u64 {
        self.keys + (group * self.key_stride) as u64
    }

    /// The address of the states of a group.
    pub fn state(&self, group: usize) -> u64 {
        self.states + (group * self.state_stride) as u64
    }

    /// The `rows` groups from `start` on that [`Groups::spread`] wrote.
    pub fn of_rows(spec: &GroupSpec, start: u64, rows: usize) -> Self {
        Self {
            rows,
            keys: start,
            key_stride: spec.row_size(),
            states: start + spec.key_size() as u64,
            state_stride: spec.row_size(),
        }
    }
}

/// What merges of groups work in.
pub(super) struct Merging {
    keys: StoredKeys,
    /// The number of each row's group. This list is as long as the largest run yet, and so are
    /// the next ones.
    numbers: AcVec<u32>,
    /// The states to add, and those that take them.
    sources: AcVec<u64>,
    addresses: AcVec<u64>,
}

impl Renew for Merging {
    fn renew(&mut self, excess: &mut Excess) {
        self.keys.renew(excess);
        self.numbers.renew(excess);
        self.sources.renew(excess);
        self.addresses.renew(excess);
    }
}

impl Merging {
    pub fn new(spec: &GroupSpec, allocator: &QdbAllocator) -> Self {
        Self {
            keys: StoredKeys::new(spec.form(), allocator),
            numbers: AcVec::new_in(allocator.clone()),
            sources: AcVec::new_in(allocator.clone()),
            addresses: AcVec::new_in(allocator.clone()),
        }
    }

    /// Moves the addresses of the rows that brought no new key, and those of the states of
    /// their groups, together. Returns their number. `added` has the other rows, whose states
    /// it copies.
    fn take_new(
        &mut self,
        spec: &GroupSpec,
        tier: Tier,
        added: &[u32],
        states: &RowArray,
    ) -> usize {
        let Self { numbers, sources, addresses, keys } = self;
        let rows = keys.rows();
        let (sources, numbers, addresses) = match (
            sources.get_mut(..rows),
            numbers.get(..rows),
            addresses.get_mut(..rows),
        ) {
            (Some(sources), Some(numbers), Some(addresses)) => (sources, numbers, addresses),
            _ => return 0,
        };
        if !added.is_empty() {
            let new = added.iter().filter_map(|&row| {
                let (source, number) = (sources.get(row as usize)?, numbers.get(row as usize)?);
                Some((*source, states.row(*number as usize)))
            });
            // SAFETY: both are the states of a group, in different memory.
            unsafe { copy_rows(new, spec.state_size) };
            if added.len() == rows {
                return 0;
            }
        } else {
            states.address_all(tier, numbers, addresses);
            return rows;
        }
        split_known(
            tier,
            added,
            numbers,
            sources,
            addresses,
            states.row(0),
            states.stride() as u64,
        )
    }
}

/// Compresses the rows not listed in strictly-sorted `added` into the front of `sources` and
/// computes their destination state addresses `base + number * stride` into `addresses`,
/// returning the number of known (non-added) rows.
fn split_known(
    tier: Tier,
    added: &[u32],
    numbers: &[u32],
    sources: &mut [u64],
    addresses: &mut [u64],
    base: u64,
    stride: u64,
) -> usize {
    struct SplitKnown<'a> {
        added: &'a [u32],
        numbers: &'a [u32],
        sources: &'a mut [u64],
        addresses: &'a mut [u64],
        base: u64,
        stride: u64,
    }

    impl SimdTask for SplitKnown<'_> {
        type Output = usize;

        #[inline(always)]
        fn run<S: Simd>(self, simd: S) -> usize {
            let Self { added, numbers, sources, addresses, base, stride } = self;
            let rows = numbers.len();
            debug_assert_eq!(sources.len(), rows);
            debug_assert_eq!(addresses.len(), rows);

            let mut merged = 0usize;
            let mut added_pos = 0usize;
            let mut block_start = 0usize;
            let mut num_out = [0u32; 64];

            while block_start < rows {
                let block_len = 64.min(rows - block_start);
                let block_end = block_start + block_len;

                let mut new_mask = 0u64;
                while let Some(&row) = added.get(added_pos) {
                    let r = row as usize;
                    if r >= block_end {
                        break;
                    }
                    if r >= block_start {
                        new_mask |= 1u64 << (r - block_start);
                    }
                    added_pos += 1;
                }

                let valid_mask = if block_len == 64 {
                    u64::MAX
                } else {
                    (1u64 << block_len) - 1
                };
                let keep_mask = (!new_mask) & valid_mask;
                if keep_mask == 0 {
                    block_start = block_end;
                    continue;
                }

                if keep_mask == valid_mask {
                    if merged != block_start {
                        sources.copy_within(block_start..block_end, merged);
                    }
                    for (dst, &num) in addresses[merged..merged + block_len]
                        .iter_mut()
                        .zip(&numbers[block_start..block_end])
                    {
                        *dst = base.wrapping_add((num as u64).wrapping_mul(stride));
                    }
                    merged += block_len;
                    block_start = block_end;
                    continue;
                }

                if block_len == 64 {
                    // Derive both src and dst from one mutable pointer: `merged <= block_start`
                    // and `rows - merged >= rows - block_start >= 64`, satisfying the safety
                    // contract of `compress_u64_64` (`dst <= src`, >= 64 elements available).
                    let src_base = sources.as_mut_ptr();
                    // SAFETY: `block_start + 64 <= rows`, `merged <= block_start`.
                    let count = unsafe {
                        simd.compress_u64_64(
                            src_base.add(block_start),
                            keep_mask,
                            src_base.add(merged),
                        )
                    };
                    // SAFETY: `block_start + 64 <= rows`, `num_out` has 64 disjoint elements.
                    let num_count = unsafe {
                        simd.compress_u32_64(
                            numbers.as_ptr().add(block_start),
                            keep_mask,
                            num_out.as_mut_ptr(),
                        )
                    };
                    debug_assert_eq!(count, num_count);
                    for (dst, &num) in addresses[merged..merged + count]
                        .iter_mut()
                        .zip(&num_out[..count])
                    {
                        *dst = base.wrapping_add((num as u64).wrapping_mul(stride));
                    }
                    merged += count;
                } else {
                    let mut src_in = [0u64; 64];
                    let mut src_out = [0u64; 64];
                    let mut num_in = [0u32; 64];
                    src_in[..block_len].copy_from_slice(&sources[block_start..block_end]);
                    num_in[..block_len].copy_from_slice(&numbers[block_start..block_end]);
                    // SAFETY: stack arrays hold 64 elements and are disjoint.
                    let count = unsafe {
                        simd.compress_u64_64(src_in.as_ptr(), keep_mask, src_out.as_mut_ptr())
                    };
                    // SAFETY: stack arrays hold 64 elements and are disjoint.
                    let num_count = unsafe {
                        simd.compress_u32_64(num_in.as_ptr(), keep_mask, num_out.as_mut_ptr())
                    };
                    debug_assert_eq!(count, num_count);
                    sources[merged..merged + count].copy_from_slice(&src_out[..count]);
                    for (dst, &num) in addresses[merged..merged + count]
                        .iter_mut()
                        .zip(&num_out[..count])
                    {
                        *dst = base.wrapping_add((num as u64).wrapping_mul(stride));
                    }
                    merged += count;
                }
                block_start = block_end;
            }
            merged
        }
    }

    dispatch(
        tier,
        SplitKnown { added, numbers, sources, addresses, base, stride },
    )
}

/// The groups of a GROUP BY with a key.
pub(super) struct Groups {
    /// The number of each key.
    map: KeyMap,
    states: RowArray,
    /// The number of each row's group, of a batch of the input. This list is as long as the
    /// largest batch yet, and so are the next ones.
    numbers: AcVec<u32>,
    /// Lazily allocated per-RG `code -> group_id` cache for single-key `layout::DICT` inputs.
    dict_cache: Option<Box<DictGroupCache, QdbAllocator>>,
    tier: Tier,
}

impl Renew for Groups {
    fn renew(&mut self, excess: &mut Excess) {
        self.map.renew(excess);
        self.states.renew(excess);
        self.numbers.renew(excess);
        if let Some(cache) = &mut self.dict_cache {
            cache.renew(excess);
            if excess.takes(size_of::<DictGroupCache>()) {
                self.dict_cache = None;
            }
        }
    }
}

impl Groups {
    /// Groups of rows of the input.
    pub fn new(spec: &GroupSpec, tier: Tier, allocator: &QdbAllocator) -> KernelResult<Self> {
        let map = KeyMap::new(&spec.key()?.shape, tier, allocator)?;
        Self::with_map(map, spec, tier, allocator)
    }

    /// Groups of a partition.
    pub fn of_partition(
        spec: &GroupSpec,
        tier: Tier,
        allocator: &QdbAllocator,
    ) -> KernelResult<Self> {
        let mut map = KeyMap::of_partition(&spec.key()?.shape, tier, allocator)?;
        map.share_limit(1, TEXTS_AHEAD);
        Self::with_map(map, spec, tier, allocator)
    }

    fn with_map(
        map: KeyMap,
        spec: &GroupSpec,
        tier: Tier,
        allocator: &QdbAllocator,
    ) -> KernelResult<Self> {
        Ok(Self {
            states: RowArray::new(spec.state_size, allocator)?,
            numbers: AcVec::new_in(allocator.clone()),
            dict_cache: None,
            tier,
            map,
        })
    }

    /// The number of groups.
    pub fn len(&self) -> usize {
        self.states.len()
    }

    /// Drops all groups while keeping the index and key array allocations for reuse.
    pub fn clear(&mut self) {
        self.states.clear();
        self.map.clear();
        if let Some(cache) = &mut self.dict_cache {
            cache.invalidate();
        }
    }

    /// Makes room for `groups` groups, those it has included.
    pub fn reserve(&mut self, groups: usize) -> KernelResult<()> {
        self.states.reserve(groups)?;
        self.map.reserve(groups)
    }

    /// The groups in memory.
    pub fn run(&self) -> GroupRun {
        GroupRun {
            rows: self.len(),
            keys: self.map.keys().row(0),
            key_stride: self.map.keys().stride(),
            states: self.states.row(0),
            state_stride: self.states.stride(),
        }
    }

    /// The number of the group of each row of the last batch.
    pub fn numbers(&self, rows: usize) -> &[u32] {
        self.numbers.get(..rows).unwrap_or_default()
    }

    /// The states by number.
    pub fn states(&self) -> &RowArray {
        &self.states
    }

    /// Finds the group of each row of a batch by the code of its key, when the batches before had
    /// the same few. Returns false when some row has another key, or a failed one: then the batch
    /// is for [`Groups::find`]. The keys are those in `columns` of `spec`.
    ///
    /// # Safety
    /// As for [`KeyCodes::read`](crate::kernel::key_columns::KeyCodes::read).
    pub unsafe fn find_known(
        &mut self,
        spec: &GroupSpec,
        keys: &mut KeyReader,
        columns: &[ColumnDesc],
        rows: usize,
    ) -> KernelResult<bool> {
        let codes = keys.codes();
        if !self.map.takes_codes() {
            codes.clear();
            return Ok(false);
        }
        let key = spec.key()?;
        // SAFETY: forwarded to the caller.
        let has_codes = unsafe { codes.read(&key.shape, columns, &key.columns, rows) }?;
        let numbers = room_for(rows, &mut self.numbers)?;
        let is_known = has_codes && self.map.find_codes(codes, numbers);
        if is_known {
            // for this batch alone
            codes.clear();
        }
        Ok(is_known)
    }

    /// Finds the group of each row of a batch, makes those that are new, without a row, and
    /// returns the number of each and the states by number. The keys have their columns, and get
    /// their words here if the search needs them.
    ///
    /// # Safety
    /// As for [`KeyMap::number`].
    pub unsafe fn find(
        &mut self,
        spec: &GroupSpec,
        keys: &mut KeyReader,
        rows: usize,
    ) -> KernelResult<(&[u32], &RowArray)> {
        let numbers = room_for(rows, &mut self.numbers)?;
        if let Some(pending) = keys.take_pending_dict() {
            // SAFETY: forwarded to the caller.
            return unsafe { self.find_dict(spec, keys, pending, rows) };
        }
        let is_found = keys
            .integers()
            .is_some_and(|integers| self.map.find_integers(integers, numbers));
        if !is_found {
            keys.fill_words(rows, SymbolKeys::Own, self.tier)?;
            // SAFETY: forwarded to the caller.
            let result = (|| -> KernelResult<()> {
                unsafe { self.map.number(keys, numbers) }?;
                add_empty(&mut self.states, spec, self.map.added().len())
            })();
            if let Err(error) = result {
                self.states.clear();
                self.map.clear();
                if let Some(cache) = &mut self.dict_cache {
                    cache.invalidate();
                }
                return Err(error);
            }
        }
        let codes = keys.codes();
        if !is_found && codes.has_rows() && self.map.learn_codes(codes, numbers)? {
            codes.take_long_texts();
        }
        // the next batch may come without a look at its codes
        codes.clear();
        Ok((self.numbers(rows), &self.states))
    }

    /// Resolves group numbers for a single-key [`layout::DICT`] batch via [`DictGroupCache`].
    ///
    /// Pass 1 reads `code_to_group` directly into `self.numbers` and deduplicates misses; on a
    /// 100%-hit batch it returns immediately with zero string reads, zero hashing, and zero
    /// `KeyMap` probes. Pass 2 resolves only unique missed codes once per row group in `self.map`.
    ///
    /// # Safety
    /// As for [`Groups::find`].
    unsafe fn find_dict(
        &mut self,
        spec: &GroupSpec,
        keys: &mut KeyReader,
        pending: PendingDict,
        rows: usize,
    ) -> KernelResult<(&[u32], &RowArray)> {
        let ty = keys.single_ty();
        // SAFETY: forwarded to the caller.
        let dict =
            unsafe { DictInput::parse(&pending.desc, pending.column, ty, rows, Sel::All(rows)) }?;
        if rows == 0 {
            return Ok((self.numbers(0), &self.states));
        }
        let allocator = self.numbers.allocator();
        let cache = match &mut self.dict_cache {
            Some(cache) => cache,
            none => none.insert(Box::try_new_in(
                DictGroupCache::new(allocator),
                allocator.clone(),
            )?),
        };
        cache.prepare(dict.dict_id, dict.dict_len)?;
        let numbers = self.numbers.get_mut(..rows).unwrap_or_default();
        let outcome = cache.probe_pass1(&dict, pending.column, rows, numbers)?;
        if outcome.has_misses {
            let miss_desc = match cache.build_missed_i32(outcome.null_missed) {
                Ok(missed_i32) => synthetic_dict_desc(&pending.desc, missed_i32),
                Err(err) => {
                    cache.clear_pending();
                    return Err(err);
                }
            };
            let miss_count = (miss_desc.data_size / size_of::<i32>() as u64) as usize;
            // SAFETY: `miss_desc` points into `dict_cache.missed_i32` and `pending.desc.aux`,
            // both live for this call.
            if let Err(err) =
                unsafe { keys.read_single_dict(&miss_desc, pending.column, miss_count, self.tier) }
            {
                cache.clear_pending();
                return Err(err);
            }
            let missed_groups = match cache.missed_groups_mut(miss_count) {
                Ok(buf) => buf,
                Err(err) => {
                    cache.clear_pending();
                    return Err(err);
                }
            };
            let result = (|| -> KernelResult<()> {
                // SAFETY: forwarded to the caller.
                unsafe { self.map.number(keys, missed_groups) }?;
                add_empty(&mut self.states, spec, self.map.added().len())
            })();
            if let Err(error) = result {
                self.states.clear();
                self.map.clear();
                cache.invalidate();
                return Err(error);
            }
            cache.commit_misses(outcome.null_missed);
            let numbers = self.numbers.get_mut(..rows).unwrap_or_default();
            cache.gather_pass3(&dict, rows, numbers);
        }
        Ok((self.numbers(rows), &self.states))
    }

    /// Adds the groups of `run`. The texts of their keys last as long as these groups, or the
    /// table `keeps_texts`, a copy for each new key. The states that grow with their group move.
    ///
    /// # Safety
    /// The run is one of groups of `spec` that no one writes, and whose states no one uses
    /// afterwards.
    pub unsafe fn merge(
        &mut self,
        spec: &GroupSpec,
        run: &GroupRun,
        keeps_texts: bool,
        work: &mut Merging,
        heaps: &mut [Heap],
    ) -> KernelResult<()> {
        let rows = run.rows.min(BATCH_ROWS);
        room_for(rows, &mut work.addresses)?;
        room_for(rows, &mut work.sources)?;
        for from in (0..run.rows).step_by(BATCH_ROWS) {
            let rows = BATCH_ROWS.min(run.rows - from);
            let sources = work.sources.get_mut(..rows).unwrap_or_default();
            address_run(run.state(from), run.state_stride, sources);
            let numbers = room_for(rows, &mut work.numbers)?;
            let added = (|| -> KernelResult<()> {
                // SAFETY: the rows start with a key, whose texts last (caller).
                unsafe {
                    work.keys.read(run.key(from), run.key_stride, rows)?;
                    self.map.number(&mut work.keys, numbers)?;
                }
                if keeps_texts {
                    self.map.keep_added()?;
                }
                self.states.extend(self.map.added().len())
            })();
            if let Err(error) = added {
                // Keep `map.len() == states.len()` on OOM so later drops/inspections never diverge.
                self.states.clear();
                self.map.clear();
                if let Some(cache) = &mut self.dict_cache {
                    cache.invalidate();
                }
                return Err(error);
            }
            let merged = work.take_new(spec, self.tier, self.map.added(), &self.states);
            let (into, from) = (work.addresses.get(..merged), work.sources.get(..merged));
            let (into, from) = (into.unwrap_or_default(), from.unwrap_or_default());
            // SAFETY: the states are those of groups of this table and of the run, which the
            // caller gives up.
            unsafe { merge_states(spec, into, from, heaps) }?;
        }
        Ok(())
    }

    /// Frees the memory that only merges need, for groups that wait for the next one.
    pub fn rest(&mut self) {
        self.map.rest();
        if let Some(cache) = &mut self.dict_cache {
            cache.rest();
        }
    }

    /// Whether keys that the table has, or had since [`Groups::clear_texts`], point at texts of its
    /// own.
    pub fn has_texts(&self) -> bool {
        self.map.has_texts()
    }

    /// Where the table keeps the texts of its keys and of those that it [spread](Groups::spread).
    pub fn texts(&mut self) -> &mut Arena {
        self.map.texts()
    }

    /// Drops the texts of the keys that the table spread, unless it has others.
    pub fn clear_texts(&mut self) {
        if self.map.is_empty() {
            self.map.clear_texts();
        }
    }

    /// Frees all but the texts, once the table spread its groups for the last time.
    pub fn free_table(&mut self) {
        self.map.free_keys();
        self.states.renew(&mut Excess::new(usize::MAX));
        self.dict_cache = None;
    }

    /// Copies all groups to `spread`, a row for each, and drops them. The texts of their keys stay
    /// where they are, those of the table as well. The next groups find an index that is no larger
    /// than `most` of them need.
    pub fn spread(
        &mut self,
        spec: &GroupSpec,
        partitioning: Partitioning,
        most: usize,
        spread: &mut Spread,
    ) -> KernelResult<()> {
        let run = self.run();
        let (key_size, state_size) = (spec.key_size(), spec.state_size);
        let mut hashes = [0; CHUNK];
        let mut targets = [0; CHUNK];
        for from in (0..run.rows).step_by(CHUNK) {
            let rows = CHUNK.min(run.rows - from);
            let (first, stride) = (run.key(from), run.key_stride);
            // SAFETY: the rows of the keys are written and start with their word.
            unsafe { hash_rows(spec.form(), self.tier, first, stride, rows, &mut hashes) };
            let targets = targets.get_mut(..rows).unwrap_or_default();
            spread.place(partitioning, &hashes, spec.row_size(), targets)?;
            for (group, &target) in (from..).zip(targets.iter()) {
                // SAFETY: the target has room for the key and the states of a group.
                unsafe {
                    copy_row(run.key(group), target, key_size);
                    copy_row(run.state(group), target + key_size as u64, state_size);
                }
            }
        }
        self.states.clear();
        self.map.clear_keys();
        self.map.shrink_index(most);
        if let Some(cache) = &mut self.dict_cache {
            cache.invalidate();
        }
        Ok(())
    }

    /// Hands over the groups, which all came through [`Groups::merge`], replacing the key and
    /// state arrays with `keys` and `states`.
    pub fn take_with(
        &mut self,
        keys: RowArray,
        mut states: RowArray,
    ) -> KernelResult<StoredGroups> {
        debug_assert_eq!(states.stride(), self.states.stride());
        states.clear();
        let states = std::mem::replace(&mut self.states, states);
        if let Some(cache) = &mut self.dict_cache {
            cache.invalidate();
        }
        Ok(StoredGroups { keys: self.map.take_with(keys)?, states })
    }

    /// Hands over the groups, which all came through [`Groups::merge`], and leaves the table as
    /// it was when it was new.
    pub fn take(&mut self) -> KernelResult<StoredGroups> {
        let keys = RowArray::new(self.map.keys().stride(), self.numbers.allocator())?;
        let states = RowArray::new(self.states.stride(), self.numbers.allocator())?;
        self.take_with(keys, states)
    }

    /// Whether the map currently uses an integer array or can promote to one for `estimated_groups`.
    pub fn is_array_candidate(&self, estimated_groups: usize) -> bool {
        self.map.is_array_candidate(estimated_groups)
    }

    /// Probes up to `max_rows` keys from `buffers` into the (empty) key map without touching
    /// aggregate states, returning `(sampled_rows, sampled_runs, distinct_keys)` and clearing the
    /// map before returning.
    ///
    /// # Safety
    /// Each buffer in `buffers` holds packed `(key, state)` rows of `spec.row_size()` bytes whose
    /// key texts stay readable for the call.
    pub unsafe fn sample_distinct(
        &mut self,
        spec: &GroupSpec,
        buffers: &mut [crate::kernel::row_store::RowBuffer],
        max_rows: usize,
        work: &mut Merging,
    ) -> KernelResult<(usize, usize, usize)> {
        debug_assert!(self.map.is_empty() && self.states.is_empty());
        let row_size = spec.row_size();
        let mut runs_buf = AcVec::new_in(self.numbers.allocator().clone());
        let mut sampled_rows = 0usize;
        let mut sampled_runs = 0usize;
        // Spread the sample budget evenly across all driver buffers so cross-driver duplicates
        // register as collisions instead of reading solely from one deduplicated buffer.
        let per_buffer = max_rows.div_ceil(buffers.len().max(1)).max(1);
        let result = (|| -> KernelResult<()> {
            for buffer in buffers.iter_mut() {
                if sampled_rows >= max_rows {
                    break;
                }
                runs_buf.clear();
                buffer.runs(row_size, &mut runs_buf)?;
                let mut buf_sampled = 0usize;
                let buf_limit = per_buffer.min(max_rows - sampled_rows);
                for run in runs_buf.iter() {
                    let mut from = 0usize;
                    while from < run.rows && buf_sampled < buf_limit {
                        let take = (run.rows - from)
                            .min(BATCH_ROWS)
                            .min(buf_limit - buf_sampled);
                        let start = run.start as u64 + (from * row_size) as u64;
                        let numbers = room_for(take, &mut work.numbers)?;
                        // SAFETY: forwarded to the caller.
                        unsafe {
                            work.keys.read(start, row_size, take)?;
                            self.map.number(&mut work.keys, numbers)?;
                        }
                        if let Some(&first) = numbers.first() {
                            sampled_runs += 1;
                            let mut prev = first;
                            for &n in &numbers[1..] {
                                sampled_runs += (n != prev) as usize;
                                prev = n;
                            }
                        }
                        sampled_rows += take;
                        buf_sampled += take;
                        from += take;
                    }
                    if buf_sampled >= buf_limit {
                        break;
                    }
                }
            }
            Ok(())
        })();
        let distinct = self.map.len();
        self.map.clear();
        result?;
        Ok((sampled_rows, sampled_runs, distinct))
    }

    /// Hands over the groups and their copied key texts, leaving the table empty with its index
    /// intact for reuse.
    pub fn take_with_texts(&mut self) -> KernelResult<(StoredGroups, Arena)> {
        let states = RowArray::new(self.states.stride(), self.numbers.allocator())?;
        let states = std::mem::replace(&mut self.states, states);
        if let Some(cache) = &mut self.dict_cache {
            cache.invalidate();
        }
        let (keys, texts) = self.map.take_with_texts()?;
        Ok((StoredGroups { keys, states }, texts))
    }

    /// The groups, which take no more rows, and the texts of their keys.
    pub fn end(self) -> (StoredGroups, Arena) {
        let (keys, texts) = self.map.into_keys();
        (StoredGroups { keys, states: self.states }, texts)
    }
}

/// Adds each of the states at `from` to those at the same place of `into`.
///
/// # Safety
/// Both are addresses of states of `spec` that no one else uses. Those in `from` are of no use
/// afterwards.
pub(crate) unsafe fn merge_states(
    spec: &GroupSpec,
    into: &[u64],
    from: &[u64],
    heaps: &mut [Heap],
) -> KernelResult<()> {
    if into.is_empty() {
        return Ok(());
    }
    for (aggregation, heap) in spec.aggregations.iter().zip(heaps.iter_mut()) {
        // SAFETY: forwarded to the caller.
        let merged = unsafe {
            let into = States::new(into, aggregation.offset);
            let from = SharedStates::new(from, aggregation.offset);
            aggregation.aggregate.merge(into, from, heap)
        };
        aggregation.located(merged)?;
    }
    Ok(())
}

/// Groups that take no more rows. Their owner has the texts of the keys.
pub(super) struct StoredGroups {
    pub keys: RowArray,
    pub states: RowArray,
}

impl StoredGroups {
    /// The groups in memory.
    pub fn run(&self) -> GroupRun {
        GroupRun {
            rows: self.states.len(),
            keys: self.keys.row(0),
            key_stride: self.keys.stride(),
            states: self.states.row(0),
            state_stride: self.states.stride(),
        }
    }
}

/// Adds `count` groups with no rows.
pub(crate) fn add_empty(states: &mut RowArray, spec: &GroupSpec, count: usize) -> KernelResult<()> {
    let first = states.len();
    states.extend(count)?;
    let size = spec.state_size;
    if count == 0 || size == 0 {
        return Ok(());
    }
    let start = states.row(first) as *mut u8;
    // SAFETY: the array has `count` rows of `size` bytes from `start` on, which no one else
    // uses, and `empty` has `size` bytes.
    unsafe {
        start.copy_from_nonoverlapping(spec.empty.as_ptr() as *const u8, size);
        let mut done = 1;
        while done < count {
            let more = done.min(count - done);
            let next = start.add(done * size);
            next.copy_from_nonoverlapping(start, more * size);
            done += more;
        }
    }
    Ok(())
}

/// Writes the addresses of rows that lie `stride` bytes apart, from `start` on.
pub(crate) fn address_run(start: u64, stride: usize, addresses: &mut [u64]) {
    for (at, address) in (0u32..).zip(addresses.iter_mut()) {
        *address = start + at as u64 * stride as u64;
    }
}

#[cfg(test)]
mod tests {
    use super::split_known;
    use crate::kernel::simd::{Isa, Tier};

    fn scalar_oracle(
        added: &[u32],
        numbers: &[u32],
        sources_in: &[u64],
        base: u64,
        stride: u64,
    ) -> (Vec<u64>, Vec<u64>) {
        let mut expected_sources = Vec::new();
        let mut expected_addresses = Vec::new();
        let mut added_idx = 0usize;
        for (row, (&num, &src)) in numbers.iter().zip(sources_in.iter()).enumerate() {
            if added.get(added_idx) == Some(&(row as u32)) {
                added_idx += 1;
                continue;
            }
            expected_sources.push(src);
            expected_addresses.push(base.wrapping_add((num as u64).wrapping_mul(stride)));
        }
        (expected_sources, expected_addresses)
    }

    fn verify_case(rows: usize, added: &[u32], base: u64, stride: u64) {
        let numbers: Vec<u32> = (0..rows)
            .map(|i| ((i as u32).wrapping_mul(2654435761) >> 16) + 1)
            .collect();
        let sources_in: Vec<u64> = (0..rows)
            .map(|i| 0x1000_0000_0000u64 + (i as u64) * 40)
            .collect();
        let (exp_src, exp_addr) = scalar_oracle(added, &numbers, &sources_in, base, stride);
        for &isa in Isa::ALL {
            let Ok(tier) = Tier::new(isa) else {
                continue;
            };
            let mut sources = sources_in.clone();
            let mut addresses = vec![0xDEAD_BEEF_u64; rows];
            let merged = split_known(
                tier,
                added,
                &numbers,
                &mut sources,
                &mut addresses,
                base,
                stride,
            );
            assert_eq!(merged, exp_src.len(), "tier={tier:?} rows={rows}");
            assert_eq!(
                &sources[..merged],
                exp_src.as_slice(),
                "tier={tier:?} rows={rows}"
            );
            assert_eq!(
                &addresses[..merged],
                exp_addr.as_slice(),
                "tier={tier:?} rows={rows}"
            );
        }
    }

    #[test]
    fn split_known_matches_scalar_oracle_across_patterns_and_boundaries() {
        let base = 0x7FFF_0000_1230u64;
        for &stride in &[0u64, 8, 16, 24, 48] {
            for &rows in &[
                0usize, 1, 2, 7, 63, 64, 65, 127, 128, 129, 255, 256, 257, 2048,
            ] {
                // None new (all known)
                verify_case(rows, &[], base, stride);
                // All new
                let all_new: Vec<u32> = (0..rows as u32).collect();
                verify_case(rows, &all_new, base, stride);
                // Alternating even new
                let evens: Vec<u32> = (0..rows as u32).filter(|r| r % 2 == 0).collect();
                verify_case(rows, &evens, base, stride);
                // Alternating odd new
                let odds: Vec<u32> = (0..rows as u32).filter(|r| r % 2 == 1).collect();
                verify_case(rows, &odds, base, stride);
                // First half new, second half known (crosses 64-row full-skip and full-keep blocks)
                let first_half: Vec<u32> = (0..(rows / 2) as u32).collect();
                verify_case(rows, &first_half, base, stride);
                // Second half new
                let second_half: Vec<u32> = ((rows / 2) as u32..rows as u32).collect();
                verify_case(rows, &second_half, base, stride);
                // Sparse single new rows at block boundaries
                let boundary_new: Vec<u32> = [0usize, 63, 64, 65, 127, 128, rows.saturating_sub(1)]
                    .into_iter()
                    .filter(|&r| r < rows)
                    .map(|r| r as u32)
                    .collect::<std::collections::BTreeSet<_>>()
                    .into_iter()
                    .collect();
                verify_case(rows, &boundary_new, base, stride);
                // Pseudo-random ~30% new
                let mixed: Vec<u32> = (0..rows as u32)
                    .filter(|&r| (r.wrapping_mul(1103515245).wrapping_add(12345) >> 16) % 10 < 3)
                    .collect();
                verify_case(rows, &mixed, base, stride);
            }
        }
    }
}
