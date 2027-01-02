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
use crate::kernel::agg::{MergeStep, SharedState, SharedStates, State, States};
use crate::kernel::error::{KernelError, KernelResult};
use crate::kernel::expr::arena::Arena;
use crate::kernel::expr::input::{ColumnDesc, DictInput};
use crate::kernel::expr::rows::select;
use crate::kernel::expr::vector::{OwnedVector, Sel, Vector};
use crate::kernel::group::dict_cache::{synthetic_dict_desc, DictGroupCache};
use crate::kernel::group::spec::{ArgRowSpec, GroupSpec};
use crate::kernel::key_columns::{hash_rows, KeyReader, PendingDict, StoredKeys, SymbolKeys};
use crate::kernel::key_map::{ArrayView, KeyMap};
use crate::kernel::lists::{room_for, Excess, Renew};
use crate::kernel::partition::{Partitioning, Spread};
use crate::kernel::prefetch::prefetch_read;
use crate::kernel::row_store::{
    copy_row, copy_rows, gather_columns_stride, prepare_dense_ptr, RowArray, RowBuffer,
    MAX_STACK_COLUMNS,
};
use crate::kernel::simd::{dispatch, Simd, SimdTask, Tier, CHUNK};
use crate::kernel::BATCH_ROWS;

#[cfg(target_arch = "aarch64")]
const PREFETCH_LINE: u64 = 128;
#[cfg(not(target_arch = "aarch64"))]
const PREFETCH_LINE: u64 = 64;

/// Picks an L1-resident chunk row count for streaming compact argument rows during partition
/// merge so state cache lines stay hot in L1 across multi-aggregate updates while keeping
/// per-chunk dispatch overhead minimal.
pub(super) fn arg_merge_chunk_rows(spec: &GroupSpec) -> usize {
    if spec.aggregations.len() < 2 {
        BATCH_ROWS
    } else if spec.state_size > 96 {
        512
    } else {
        1_024
    }
}

/// The most bytes that the texts of the groups of a partition take ahead. The last chunk of each is
/// half empty, so chunks that went on growing would leave a fifth of the memory unused.
const TEXTS_AHEAD: usize = 1 << 16;

/// Resumable state for a cooperative bounded [`Groups::merge_step`] call.
pub(super) struct GroupMergeState {
    from: usize,
    in_chunk: Option<ChunkMergeState>,
}

struct ChunkMergeState {
    merged: usize,
    next_agg: usize,
    next_row: usize,
    resume: Option<Box<dyn MergeStep, QdbAllocator>>,
}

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
    #[inline(always)]
    pub fn key(&self, group: usize) -> u64 {
        self.keys + (group * self.key_stride) as u64
    }

    /// The address of the states of a group.
    #[inline(always)]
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

/// Reusable L1-hot columnar scratch buffers for merging compact argument rows into a partition's
/// [`Groups`] table with zero per-chunk heap allocations.
struct ArgMergeWork {
    /// One dense columnar buffer per field in [`ArgRowSpec::fields`] (inputs, then FILTER conditions).
    columns: AcVec<OwnedVector>,
    /// Reusable [`Vector`] slices aliased onto `columns` for each `aggregate.update(...)` call.
    args: AcVec<Vector>,
    /// Selected row indices for `FILTER (WHERE ...)` conditions (empty when unfiltered).
    kept_rows: AcVec<u32>,
    /// Gathered group state addresses matching `kept_rows`.
    filtered_addresses: AcVec<u64>,
}

impl Renew for ArgMergeWork {
    fn renew(&mut self, excess: &mut Excess) {
        for column in self.columns.iter_mut() {
            column.renew(excess);
        }
        for arg in self.args.iter_mut() {
            arg.clear();
        }
        self.kept_rows.renew(excess);
        self.filtered_addresses.renew(excess);
    }
}

impl ArgMergeWork {
    fn new(spec: &GroupSpec, arg_row: &ArgRowSpec, allocator: &QdbAllocator) -> KernelResult<Self> {
        let mut columns = AcVec::with_capacity_in(arg_row.fields.len(), allocator.clone())?;
        for field in arg_row.fields.iter() {
            columns.push(OwnedVector::new(field.width, allocator.clone()))?;
        }
        let max_args = spec
            .aggregations
            .iter()
            .map(|agg| agg.args.len())
            .max()
            .unwrap_or(0);
        let mut args = AcVec::with_capacity_in(max_args, allocator.clone())?;
        args.resize_with(max_args, || Vector::new(0))?;
        Ok(Self {
            columns,
            args,
            kept_rows: AcVec::new_in(allocator.clone()),
            filtered_addresses: AcVec::new_in(allocator.clone()),
        })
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
    /// Lazily allocated columnar scratch for merging compact argument rows.
    arg_work: Option<Box<ArgMergeWork, QdbAllocator>>,
}

impl Renew for Merging {
    fn renew(&mut self, excess: &mut Excess) {
        self.keys.renew(excess);
        self.numbers.renew(excess);
        self.sources.renew(excess);
        self.addresses.renew(excess);
        if let Some(arg_work) = &mut self.arg_work {
            arg_work.renew(excess);
            if excess.takes(size_of::<ArgMergeWork>()) {
                self.arg_work = None;
            }
        }
    }
}

impl Merging {
    pub fn new(spec: &GroupSpec, allocator: &QdbAllocator) -> Self {
        Self {
            keys: StoredKeys::new(spec.form(), allocator),
            numbers: AcVec::new_in(allocator.clone()),
            sources: AcVec::new_in(allocator.clone()),
            addresses: AcVec::new_in(allocator.clone()),
            arg_work: None,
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
        let Self { numbers, sources, addresses, keys, .. } = self;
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

    #[cfg(test)]
    pub(super) fn is_pair_index(&self) -> bool {
        self.map.is_pair_index()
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
                    if self.map.is_pair_index() && run.key_stride >= 24 {
                        work.keys.read_stride_pairs(
                            run.key(from),
                            run.key_stride,
                            rows,
                            self.tier,
                        )?;
                    } else {
                        work.keys.read(run.key(from), run.key_stride, rows)?;
                    }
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

    /// Cooperative bounded version of [`Groups::merge`]. Returns `Ok(true)` once all groups in
    /// `run` have merged into `self`, or `Ok(false)` when a heavy growing-state merge quantum
    /// yielded so the caller can check cancellation and resume with the exact same arguments.
    ///
    /// # Safety
    /// As for [`Groups::merge`], and between calls returning `Ok(false)` the caller must not
    /// modify `self`, `run`, `work`, or `heaps`.
    pub unsafe fn merge_step(
        &mut self,
        spec: &GroupSpec,
        run: &GroupRun,
        keeps_texts: bool,
        work: &mut Merging,
        heaps: &mut [Heap],
        state: &mut Option<GroupMergeState>,
    ) -> KernelResult<bool> {
        if !spec.has_growing_aggs {
            // SAFETY: forwarded to the caller.
            unsafe { self.merge(spec, run, keeps_texts, work, heaps) }?;
            *state = None;
            return Ok(true);
        }
        let st = state.get_or_insert(GroupMergeState { from: 0, in_chunk: None });
        if st.in_chunk.is_none() {
            let rows = run.rows.min(BATCH_ROWS);
            room_for(rows, &mut work.addresses)?;
            room_for(rows, &mut work.sources)?;
        }
        while st.from < run.rows {
            if st.in_chunk.is_none() {
                let rows = BATCH_ROWS.min(run.rows - st.from);
                let sources = work.sources.get_mut(..rows).unwrap_or_default();
                address_run(run.state(st.from), run.state_stride, sources);
                let numbers = room_for(rows, &mut work.numbers)?;
                let added = (|| -> KernelResult<()> {
                    // SAFETY: the rows start with a key, whose texts last (caller).
                    unsafe {
                        if self.map.is_pair_index() && run.key_stride >= 24 {
                            work.keys.read_stride_pairs(
                                run.key(st.from),
                                run.key_stride,
                                rows,
                                self.tier,
                            )?;
                        } else {
                            work.keys.read(run.key(st.from), run.key_stride, rows)?;
                        }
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
                    *state = None;
                    return Err(error);
                }
                let merged = work.take_new(spec, self.tier, self.map.added(), &self.states);
                if merged == 0 {
                    st.from += rows;
                    if st.from < run.rows {
                        return Ok(false);
                    }
                    continue;
                }
                st.in_chunk =
                    Some(ChunkMergeState { merged, next_agg: 0, next_row: 0, resume: None });
            }
            let Some(chunk) = st.in_chunk.as_mut() else {
                *state = None;
                return Err(KernelError::invalid("missing chunk merge state"));
            };
            let into = work.addresses.get(..chunk.merged).unwrap_or_default();
            let from = work.sources.get(..chunk.merged).unwrap_or_default();
            while chunk.next_agg < spec.aggregations.len() {
                let agg_idx = chunk.next_agg;
                let aggregation = &spec.aggregations[agg_idx];
                let Some(heap) = heaps.get_mut(agg_idx) else {
                    *state = None;
                    return Err(KernelError::invalid("an aggregate without a heap"));
                };
                // Use stepped per-row merge when cumulative element count in this chunk exceeds
                // `STEPPED_MERGE_CHUNK_BUDGET` (~32,768 hash slots at ~50% load, matching
                // `mode.rs`'s `MERGE_STEP_SLOTS`; tagged `Set` headers `>= 1 << 61` trip
                // immediately); small-set chunks (such as `mode()` across hundreds of thousands
                // of groups) stay on bulk `merge`.
                const STEPPED_MERGE_CHUNK_BUDGET: usize = 16_384;
                let use_bulk = !aggregation.is_stepped_merge
                    || (chunk.next_row == 0 && chunk.resume.is_none() && {
                        let mut total = 0usize;
                        let mut has_large = false;
                        for (&dst, &src) in into.iter().zip(from.iter()) {
                            // SAFETY: `is_stepped_merge` is set only for `Mode`, whose
                            // `#[repr(C)] Tallies<S>` begins with `#[repr(C)] Set<S>` whose first
                            // field is `count: usize`.
                            let (dst_count, src_count) = unsafe {
                                (
                                    ((dst + aggregation.offset) as *const usize).read_unaligned(),
                                    ((src + aggregation.offset) as *const usize).read_unaligned(),
                                )
                            };
                            total = total.saturating_add(dst_count).saturating_add(src_count);
                            if total > STEPPED_MERGE_CHUNK_BUDGET {
                                has_large = true;
                                break;
                            }
                        }
                        !has_large
                    });
                if use_bulk {
                    // SAFETY: forwarded to the caller.
                    let merged = unsafe {
                        let into_states = States::new(into, aggregation.offset);
                        let from_states = SharedStates::new(from, aggregation.offset);
                        aggregation.aggregate.merge(into_states, from_states, heap)
                    };
                    if let Err(error) = aggregation.located(merged) {
                        *state = None;
                        return Err(error);
                    }
                    chunk.next_agg += 1;
                    chunk.next_row = 0;
                    continue;
                }
                while chunk.next_row < chunk.merged {
                    let row = chunk.next_row;
                    // SAFETY: `into[row]` and `from[row]` are valid group states of `spec`.
                    let into_state =
                        unsafe { State::at((into[row] + aggregation.offset) as *mut u8) };
                    let from_state = SharedState::from(unsafe {
                        State::at((from[row] + aggregation.offset) as *mut u8)
                    });
                    let done = match aggregation.located(aggregation.aggregate.merge_step(
                        into_state,
                        from_state,
                        heap,
                        &mut chunk.resume,
                    )) {
                        Ok(done) => done,
                        Err(error) => {
                            *state = None;
                            return Err(error);
                        }
                    };
                    if !done {
                        return Ok(false);
                    }
                    chunk.next_row += 1;
                }
                chunk.next_agg += 1;
                chunk.next_row = 0;
            }
            let rows = BATCH_ROWS.min(run.rows - st.from);
            st.from += rows;
            st.in_chunk = None;
            if st.from < run.rows {
                return Ok(false);
            }
        }
        *state = None;
        Ok(true)
    }

    /// Merges a contiguous chunk of `rows` (`<= BATCH_ROWS`) compact argument rows starting at
    /// `start` (stride `arg_row.row_size`) into `self`, initializing empty states only once per
    /// newly created group, SIMD-gathering deduplicated fixed-width argument and condition columns
    /// into reusable L1-hot scratch buffers, and running normal vectorized `aggregate.update`.
    ///
    /// # Safety
    /// `start` holds `rows` packed argument rows of `arg_row.row_size` bytes belonging to `spec`,
    /// whose key texts stay readable for the call.
    #[allow(clippy::too_many_arguments)]
    pub unsafe fn merge_arg_chunk(
        &mut self,
        spec: &GroupSpec,
        arg_row: &ArgRowSpec,
        start: u64,
        rows: usize,
        keeps_texts: bool,
        work: &mut Merging,
        heaps: &mut [Heap],
    ) -> KernelResult<()> {
        if rows == 0 {
            return Ok(());
        }
        let numbers = room_for(rows, &mut work.numbers)?;
        let prev_len = self.states.len();
        let added = (|| -> KernelResult<()> {
            // SAFETY: forwarded to the caller.
            unsafe {
                if let Some(pair_hash) = arg_row.pair_hash.as_ref() {
                    work.keys.read_stride_compact_pairs(
                        start,
                        arg_row.row_size,
                        rows,
                        pair_hash,
                        self.tier,
                    )?;
                } else if self.map.is_pair_index() && arg_row.row_size >= 24 {
                    work.keys
                        .read_stride_pairs(start, arg_row.row_size, rows, self.tier)?;
                } else {
                    work.keys.read(start, arg_row.row_size, rows)?;
                }
                self.map.number(&mut work.keys, numbers)?;
            }
            if keeps_texts {
                self.map.keep_added()?;
            }
            if spec.is_sole_count_star && self.map.added().len() == rows {
                self.states.extend(rows)
            } else {
                add_empty(&mut self.states, spec, self.map.added().len())
            }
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
        if spec.aggregations.is_empty() {
            return Ok(());
        }
        let all_new = self.map.added().len() == rows;
        if spec.is_sole_count_star {
            debug_assert_eq!(self.states.stride(), size_of::<i64>());
            let base = self.states.row(0) as *mut i64;
            if all_new {
                // SAFETY: `self.states.extend(rows)` just appended `rows` contiguous uninitialized
                // `i64` count slots at `prev_len..prev_len + rows`.
                unsafe {
                    fill_i64_ones(
                        self.tier,
                        std::slice::from_raw_parts_mut(
                            base.add(prev_len).cast::<std::mem::MaybeUninit<i64>>(),
                            rows,
                        ),
                    );
                }
            } else {
                // SAFETY: every number in `numbers` is `< self.states.len()` and `stride == 8`.
                unsafe {
                    inc_count_star_by_numbers(
                        self.tier,
                        std::slice::from_raw_parts_mut(base, self.states.len()),
                        numbers,
                    );
                }
            }
            return Ok(());
        }
        let addresses = room_for(rows, &mut work.addresses)?;
        self.states.address_all(self.tier, numbers, addresses);

        let allocator = self.numbers.allocator();
        let arg_work = match &mut work.arg_work {
            Some(arg_work) => arg_work,
            none => none.insert(Box::try_new_in(
                ArgMergeWork::new(spec, arg_row, allocator)?,
                allocator.clone(),
            )?),
        };
        let fields = &arg_row.fields[..];
        for col_start in (0..fields.len()).step_by(MAX_STACK_COLUMNS) {
            let col_end = (col_start + MAX_STACK_COLUMNS).min(fields.len());
            let f_slice = &fields[col_start..col_end];
            let mut out_ptrs = [std::ptr::null_mut::<u8>(); MAX_STACK_COLUMNS];
            for (i, field) in f_slice.iter().enumerate() {
                out_ptrs[i] =
                    prepare_dense_ptr(&mut arg_work.columns[col_start + i], field.width, rows)?;
            }
            // SAFETY: `start` holds `rows` readable arg rows of stride `arg_row.row_size`, and
            // `out_ptrs` point to freshly prepared dense scratch buffers disjoint from `start`.
            unsafe {
                gather_columns_stride(
                    self.tier,
                    f_slice,
                    start,
                    arg_row.row_size,
                    rows,
                    &out_ptrs[..f_slice.len()],
                )?;
            }
        }

        let state_span = (self.states.len() as u64).saturating_mul(self.states.stride() as u64);
        let is_prefetched = if all_new {
            // Every row's state was just initialized sequentially by `add_empty` into L1.
            true
        } else if spec.aggregations.len() >= 2 && state_span > (1 << 20) && spec.state_size > 0 {
            let last_off = (spec.state_size - 1) as u64;
            for &base in addresses.iter() {
                let mut off = 0u64;
                loop {
                    prefetch_read(base.wrapping_add(off) as *const u8);
                    let next = off.saturating_add(PREFETCH_LINE);
                    if next > last_off {
                        if off < last_off
                            && (base.wrapping_add(off) / PREFETCH_LINE)
                                != (base.wrapping_add(last_off) / PREFETCH_LINE)
                        {
                            prefetch_read(base.wrapping_add(last_off) as *const u8);
                        }
                        break;
                    }
                    off = next;
                }
            }
            true
        } else {
            false
        };

        let input_count = spec.inputs.len();
        let mut active_cond: Option<(u32, usize)> = None;
        for &at in spec.by_condition.iter() {
            let Some(aggregation) = spec.aggregations.get(at as usize) else {
                return Err(KernelError::invalid("an aggregate without a spec"));
            };
            let (sel, state_bases): (Sel, &[u64]) = match aggregation.condition {
                None => (Sel::All(rows), addresses),
                Some(cond_idx) => {
                    let kept_count = match active_cond {
                        Some((prev, count)) if prev == cond_idx => count,
                        _ => {
                            let cond_vec = arg_work
                                .columns
                                .get(input_count + cond_idx as usize)
                                .ok_or_else(|| {
                                    KernelError::invalid("missing gathered condition column")
                                })?;
                            let kept_buf = room_for(rows, &mut arg_work.kept_rows)?;
                            let count = select(self.tier, cond_vec, Sel::All(rows), kept_buf)?;
                            if count > 0 && count < rows {
                                let filtered = room_for(count, &mut arg_work.filtered_addresses)?;
                                for (dst, &row) in
                                    filtered.iter_mut().zip(arg_work.kept_rows[..count].iter())
                                {
                                    *dst = addresses.get(row as usize).copied().unwrap_or(0);
                                }
                            }
                            active_cond = Some((cond_idx, count));
                            count
                        }
                    };
                    if kept_count == 0 {
                        continue;
                    } else if kept_count == rows {
                        (Sel::All(rows), addresses)
                    } else {
                        (
                            Sel::Rows(&arg_work.kept_rows[..kept_count]),
                            &arg_work.filtered_addresses[..kept_count],
                        )
                    }
                }
            };
            let arg_count = aggregation.args.len();
            if arg_work.args.len() < arg_count {
                arg_work.args.resize_with(arg_count, || Vector::new(0))?;
            }
            for (dst, &input_idx) in arg_work
                .args
                .iter_mut()
                .take(arg_count)
                .zip(aggregation.args.iter())
            {
                let src = arg_work
                    .columns
                    .get(input_idx as usize)
                    .ok_or_else(|| KernelError::invalid("missing gathered arg column"))?;
                *dst = Vector::new(src.room_width());
                // SAFETY: `arg_work.columns` stays live and unmodified during `update`.
                unsafe { dst.alias(src) };
            }
            let args = arg_work.args.get(..arg_count).unwrap_or_default();
            // SAFETY: `state_bases` holds one valid group state base address per row in `sel`.
            let states = if is_prefetched && matches!(sel, Sel::All(_)) {
                unsafe { States::new_prefetched(state_bases, aggregation.offset) }
            } else {
                unsafe { States::new(state_bases, aggregation.offset) }
            };
            let heap = heaps
                .get_mut(at as usize)
                .ok_or_else(|| KernelError::invalid("an aggregate without a heap"))?;
            aggregation.located(aggregation.aggregate.update(args, sel, states, heap))?;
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

    /// Frees the hash/array index while retaining keys, states, and key texts for sequential reads.
    pub fn free_index(&mut self) {
        self.map.free_index();
        self.dict_cache = None;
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

    /// Whether the map currently uses an integer array index.
    pub fn is_array(&self) -> bool {
        self.map.is_array()
    }

    /// Returns a read-only view of the backing dense integer [`Array`] without scanning, or
    /// `None` when using hash lines.
    #[inline(always)]
    pub(super) fn array_view_raw(&self) -> Option<ArrayView<'_>> {
        self.map.array_view_raw()
    }

    /// Returns a trimmed read-only view of the backing dense integer [`Array`] and its `(lo, hi)`
    /// offsets into the raw ticket slice, or `None` when using hash lines.
    pub(super) fn array_view_trimmed(&self) -> Option<(ArrayView<'_>, usize, usize)> {
        self.map.array_view_trimmed()
    }

    /// Whether the map currently uses an integer array or can promote to one for `estimated_groups`.
    pub fn is_array_candidate(&self, estimated_groups: usize) -> bool {
        self.map.is_array_candidate(estimated_groups)
    }

    /// Probes up to `max_rows` keys from `buffers` (packed state rows) and `arg_buffers` (packed
    /// argument rows) into the (empty) key map without touching aggregate states, returning
    /// `(sampled_rows, sampled_runs, distinct_keys)` and clearing the map before returning.
    ///
    /// # Safety
    /// Each buffer in `buffers` holds packed `(key, state)` rows of `spec.row_size()` bytes and
    /// each buffer in `arg_buffers` holds packed `(key, args)` rows of `arg_row.row_size` bytes,
    /// whose key texts stay readable for the call.
    pub unsafe fn sample_distinct(
        &mut self,
        spec: &GroupSpec,
        buffers: &mut [RowBuffer],
        arg_buffers: &mut [RowBuffer],
        max_rows: usize,
        work: &mut Merging,
    ) -> KernelResult<(usize, usize, usize)> {
        debug_assert!(self.map.is_empty() && self.states.is_empty());
        let row_size = spec.row_size();
        let arg_row_size = spec.arg_row.as_ref().map_or(0, |arg_row| arg_row.row_size);
        let mut runs_buf = AcVec::new_in(self.numbers.allocator().clone());
        let mut sampled_rows = 0usize;
        let mut sampled_runs = 0usize;
        // Spread the sample budget evenly across all driver buffers so cross-driver duplicates
        // register as collisions instead of reading solely from one deduplicated buffer.
        let total_buffers = buffers.len() + arg_buffers.len();
        let per_buffer = max_rows.div_ceil(total_buffers.max(1)).max(1);
        let mut buf_idx = 0usize;
        let arg_pair_hash = spec.arg_row.as_ref().and_then(|arg_row| arg_row.pair_hash);
        let result = (|| -> KernelResult<()> {
            for (is_arg, slice, stride) in [
                (false, buffers, row_size),
                (true, arg_buffers, arg_row_size),
            ] {
                if stride == 0 {
                    continue;
                }
                for buffer in slice.iter_mut() {
                    if sampled_rows >= max_rows {
                        break;
                    }
                    runs_buf.clear();
                    buffer.runs(stride, &mut runs_buf)?;
                    let mut buf_sampled = 0usize;
                    let buf_limit = per_buffer.min(max_rows - sampled_rows);
                    let total_buf_rows: usize = runs_buf.iter().map(|r| r.rows).sum();
                    // Offset each buffer's sample window across its runs so drivers emitting
                    // identical keys in the same order do not artificially collide on their prefix.
                    let mut skip = if total_buf_rows > buf_limit {
                        buf_idx.saturating_mul(buf_limit) % (total_buf_rows - buf_limit + 1)
                    } else {
                        0
                    };
                    for run in runs_buf.iter() {
                        if skip >= run.rows {
                            skip -= run.rows;
                            continue;
                        }
                        let mut from = skip;
                        skip = 0;
                        while from < run.rows && buf_sampled < buf_limit {
                            let take = (run.rows - from)
                                .min(BATCH_ROWS)
                                .min(buf_limit - buf_sampled);
                            let start = run.start as u64 + (from * stride) as u64;
                            let numbers = room_for(take, &mut work.numbers)?;
                            // SAFETY: forwarded to the caller.
                            unsafe {
                                if is_arg {
                                    if let Some(pair_hash) = arg_pair_hash.as_ref() {
                                        work.keys.read_stride_compact_pairs(
                                            start, stride, take, pair_hash, self.tier,
                                        )?;
                                    } else if self.map.is_pair_index() && stride >= 24 {
                                        work.keys
                                            .read_stride_pairs(start, stride, take, self.tier)?;
                                    } else {
                                        work.keys.read(start, stride, take)?;
                                    }
                                } else if self.map.is_pair_index() && stride >= 24 {
                                    work.keys
                                        .read_stride_pairs(start, stride, take, self.tier)?;
                                } else {
                                    work.keys.read(start, stride, take)?;
                                }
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
                    buf_idx += 1;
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

    /// Mutable access to the states array for capped probe-only workers.
    pub(super) fn states_mut(&mut self) -> &mut RowArray {
        &mut self.states
    }

    /// Read-only access to the key map (used to build the optional 8-byte prefilter before freeze).
    pub(super) fn map(&self) -> &KeyMap {
        &self.map
    }

    /// Swaps the key map with `replacement` in O(1) (used to freeze Driver 0's `KeyMap`).
    pub(super) fn swap_map(&mut self, replacement: &mut KeyMap) {
        std::mem::swap(&mut self.map, replacement);
        if let Some(cache) = &mut self.dict_cache {
            cache.invalidate();
        }
    }

    /// Probes existing keys in the map without inserting new ones, writing group numbers or
    /// `NO_NUMBER` for misses.
    ///
    /// # Safety
    /// As for [`KeyMap::find`].
    pub(super) unsafe fn probe(
        &mut self,
        keys: &mut KeyReader,
        rows: usize,
    ) -> KernelResult<&[u32]> {
        let numbers = room_for(rows, &mut self.numbers)?;
        // SAFETY: forwarded to the caller.
        unsafe { self.map.find(keys, numbers) }?;
        Ok(self.numbers(rows))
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

/// Adds each of the fixed-size states at `from` to those at the same place of `into` without
/// allocating a per-aggregate `Heap` vector.
///
/// # Safety
/// Both are addresses of states of `spec` that no one else uses, and `!spec.has_growing_aggs`
/// (so no aggregate writes into `dummy_heap`). Those in `from` are of no use afterwards.
pub(crate) unsafe fn merge_fixed_states(
    spec: &GroupSpec,
    into: &[u64],
    from: &[u64],
    dummy_heap: &mut Heap,
) -> KernelResult<()> {
    debug_assert!(!spec.has_growing_aggs);
    if into.is_empty() {
        return Ok(());
    }
    for aggregation in spec.aggregations.iter() {
        // SAFETY: forwarded to the caller.
        let merged = unsafe {
            let into = States::new(into, aggregation.offset);
            let from = SharedStates::new(from, aggregation.offset);
            aggregation.aggregate.merge(into, from, dummy_heap)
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

/// Writes `1i64` to every element of `counts` via the active SIMD tier (for all-new sole
/// `COUNT(*)` argument chunks).
fn fill_i64_ones(tier: Tier, counts: &mut [std::mem::MaybeUninit<i64>]) {
    struct Task<'a>(&'a mut [std::mem::MaybeUninit<i64>]);

    impl SimdTask for Task<'_> {
        type Output = ();

        #[inline(always)]
        fn run<S: Simd>(self, _simd: S) {
            self.0.fill(std::mem::MaybeUninit::new(1));
        }
    }

    dispatch(tier, Task(counts));
}

/// Increments `counts[num] += 1` for every `num` in `numbers` via the active SIMD tier (sole
/// `COUNT(*)` direct update, skipping `address_all` and virtual `aggregate.update`).
///
/// # Safety
/// Every element of `numbers` is `< counts.len()`.
unsafe fn inc_count_star_by_numbers(tier: Tier, counts: &mut [i64], numbers: &[u32]) {
    struct Task<'a> {
        counts: &'a mut [i64],
        numbers: &'a [u32],
    }

    impl SimdTask for Task<'_> {
        type Output = ();

        #[inline(always)]
        fn run<S: Simd>(self, _simd: S) {
            let Self { counts, numbers } = self;
            let ptr = counts.as_mut_ptr();
            let (chunks, rem) = numbers.as_chunks::<4>();
            for &[n0, n1, n2, n3] in chunks {
                // SAFETY: caller guarantees every `n < counts.len()`.
                unsafe {
                    *ptr.add(n0 as usize) += 1;
                    *ptr.add(n1 as usize) += 1;
                    *ptr.add(n2 as usize) += 1;
                    *ptr.add(n3 as usize) += 1;
                }
            }
            for &n in rem {
                // SAFETY: caller guarantees `n < counts.len()`.
                unsafe {
                    *ptr.add(n as usize) += 1;
                }
            }
        }
    }

    dispatch(tier, Task { counts, numbers });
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
