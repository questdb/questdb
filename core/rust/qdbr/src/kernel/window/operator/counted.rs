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

//! Counting sort grouping for partitioned stored windows in delivered order.
//!
//! When all used orders of a partitioned window arrive in input order and the number of distinct
//! partitions stays within [`MAX_COUNTED_KEYS`], each driver numbers its partition keys into a
//! 4-byte local ID per row instead of materializing a row store. After all drivers finish:
//!
//! 1. **Parallel key unification** ([`CountedUnify`]):
//!    - For dense integer / `SYMBOL` keys (`Word32` / `Word64` within [`DENSE_COMPACT_MAX`]),
//!      per-driver key ranges computed at `finish` are unioned in `O(W)`. Contiguous dense ranges
//!      remap directly in parallel with SIMD subtraction; sparse ranges within `DENSE_COMPACT_MAX`
//!      use a tiny L2-resident atomic rank-select bitset (`<= 192 KiB`) to detect overflows early
//!      and assign exact dense global IDs in parallel with zero hashing.
//!    - For hashed / wide-span keys (`VARCHAR`, `UUID`, multi-key), large driver key sets unify
//!      in parallel via radix-partitioned hash buckets (`<= 64` buckets) with an atomic global key
//!      counter for immediate overflow abort.
//! 2. **Parallel per-chunk histograms** (`CountHist`).
//! 3. **Parallel cache-line-aligned SIMD prefix sums** (`CountPrefix`), computing per-slice local
//!    prefix sums in parallel and fusing slice base offsets into `CountScatter` with zero extra
//!    pass over `hists`.
//! 4. **Parallel scatter and `Marks` construction** (`CountScatter`), mutating per-chunk offset
//!    slices in place and populating disjoint `Marks` tasks concurrently.

use crate::allocator::{AcVec, QdbAllocator};
use crate::kernel::error::{KernelError, KernelResult};
use crate::kernel::key_columns::{hash_rows, KeyForm, StoredKeys};
use crate::kernel::key_map::KeyMap;
use crate::kernel::row_store::RowArray;
use crate::kernel::simd::{dispatch, KeyRange, Simd as IsaSimd, SimdTask, Tier, CHUNK};
use crate::kernel::window::marks::{Marks, SUMMARY_WORDS};
use crate::kernel::window::memory::{with_width, Shared};
use crate::kernel::window::operator::batches::Batches;
use crate::kernel::window::operator::collect::{Collected, MAX_COUNTED_KEYS};
use crate::kernel::window::operator::columns::{Column, Scattered, Table};
use crate::kernel::window::operator::spec::WindowSpec;
use crate::kernel::window::sums::after;
use crate::kernel::window::{task_positions, tasks_of};
use crate::kernel::BATCH_ROWS;
use std::cell::UnsafeCell;
use std::ops::Range;
use std::simd::cmp::SimdPartialEq;
use std::simd::num::{SimdInt, SimdUint};
use std::simd::{Select, Simd};
use std::sync::atomic::{AtomicBool, AtomicU32, AtomicU64, AtomicUsize, Ordering::Relaxed};

/// Baseline memory cap for per-chunk histograms (16 MiB); scales with `workers * 1 MiB` for
/// high core counts while always respecting `allocator.free_share(8)`.
const HIST_BUDGET_CAP: usize = 16 << 20;
/// Sub-chunk size during scatter so `local_places` stays hot in L1 cache (8 KiB).
const SCATTER_CHUNK: usize = 2048;
/// Maximum integer key span handled by direct/rank-select bitset unification (1M slots = 128 KiB
/// bitset + 64 KiB word prefix table).
const DENSE_COMPACT_MAX: usize = 1 << 20;
/// Total driver-local keys below which synchronous single-thread unification beats round barrier
/// overhead.
const SERIAL_UNIFY_KEYS: usize = if cfg!(test) { 256 } else { 4_096 };
/// Global key count above which prefix sum splits into parallel key-range slices.
const PARALLEL_PREFIX_MIN_KEYS: usize = if cfg!(test) { 64 } else { 2_048 };
/// Cache-line alignment for parallel prefix-sum key slices (32 u32s = 128 bytes: zero false
/// sharing on both 64B x86-64 and 128B Apple Silicon cache lines).
const PREFIX_SLICE_ALIGN: usize = 32;
/// Maximum radix buckets for parallel hashed key unification (`<= 64`, fits in 6 bits of `u32`).
const MAX_RADIX_BUCKETS: usize = 64;
const PACK_BUCKET_SHIFT: u32 = 26;
const PACK_GID_MASK: u32 = (1u32 << PACK_BUCKET_SHIFT) - 1;

/// Outcome of attempting counted-mode grouping across finished drivers.
#[allow(clippy::large_enum_variant)] // transient plan result; one per execution
pub(super) enum CountedPlan {
    /// Fall back to row-store spilling and hash-spread grouping.
    Spill,
    /// Zero input rows across all drivers.
    Empty,
    /// Exactly one distinct partition: rows stay in input order with zero scatter and no `places`.
    SinglePartition,
    /// `2..=MAX_COUNTED_KEYS` partitions ready for parallel counting sort into dense columns.
    Sort(Counted),
}

/// Result of starting or advancing counted key unification in [`Spreading`](super::execution).
#[allow(clippy::large_enum_variant)]
pub(super) enum UnifyOutcome {
    /// Planning completed (ready to enter evaluation or spill).
    Ready(CountedPlan),
    /// Needs another parallel unification round.
    Running(CountedUnify),
}

/// Multi-round parallel key unification state before [`Counted`] histogram/scatter begins.
pub(super) struct CountedUnify {
    total_rows: usize,
    /// Indices of non-empty counted drivers in `collected`.
    active: AcVec<usize>,
    /// Per-driver remap buffers (`collected.len()` entries); `None` for empty or identity drivers.
    remaps: AcVec<Option<Shared<u32>>>,
    /// Per-driver flag set when a remap turns out to be identity (`remap[i] == i`).
    is_identity: AcVec<AtomicBool>,
    /// Set by any worker hitting OOM or exceeding `MAX_COUNTED_KEYS` so coordinator falls back
    /// cleanly to `CountedPlan::Spill` while `local_keys` remain intact.
    spilled: AtomicBool,
    kind: UnifyKind,
}

enum UnifyKind {
    /// Direct SIMD `(key - min)` remap for contiguous dense integer keys (1 round).
    DenseDirect {
        form: KeyForm,
        min: i64,
        sentinel: i64,
        span: usize,
        global_keys: usize,
    },
    /// Atomic rank-select bitset unification for integer spans `<= DENSE_COMPACT_MAX` (2 rounds).
    DenseBitset {
        stage: DenseStage,
        form: KeyForm,
        min: i64,
        sentinel: i64,
        has_sentinel: bool,
        span: usize,
        bits: AcVec<AtomicU64>,
        word_prefix: AcVec<u32>,
        distinct_non_sentinel: usize,
    },
    /// Parallel radix-partitioned `KeyMap` unification for hashed / wide-span keys (3 rounds).
    HashRadix {
        stage: HashStage,
        form: KeyForm,
        num_buckets: usize,
        /// Per active driver (`active.len()`): `(offsets[num_buckets + 1], sorted local IDs)`.
        /// Written disjointly by slot `at` during `HashStage::Partition` and strictly read-only
        /// during `HashStage::Merge` after `Rounds`'s `RwLock` release/acquire barrier.
        partitions: AcVec<UnsafeCell<DriverBuckets>>,
        /// Atomic sum of distinct keys across all buckets for immediate overflow abort.
        global_key_counter: AtomicUsize,
        /// Distinct keys discovered in each bucket (`num_buckets` entries).
        bucket_counts: AcVec<AtomicU32>,
        /// Exclusive prefix sum of `bucket_counts` (`num_buckets` entries).
        bucket_bases: AcVec<u32>,
        global_keys: usize,
    },
}

#[derive(Copy, Clone, PartialEq, Eq)]
enum DenseStage {
    Mark,
    Remap,
}

#[derive(Copy, Clone, PartialEq, Eq)]
enum HashStage {
    Partition,
    Merge,
    Finalize,
}

struct DriverBuckets {
    offsets: [usize; MAX_RADIX_BUCKETS + 1],
    ids: AcVec<u32>,
}

// SAFETY: `CountedUnify` shares disjoint slices of `remaps`, atomic counters, and per-task
// mutex-guarded slots across concurrent round workers.
unsafe impl Send for CountedUnify {}
// SAFETY: as above.
unsafe impl Sync for CountedUnify {}

impl CountedUnify {
    /// Number of parallel tasks in the active unification round.
    pub fn tasks(&self) -> usize {
        match &self.kind {
            UnifyKind::DenseDirect { .. }
            | UnifyKind::DenseBitset { .. }
            | UnifyKind::HashRadix {
                stage: HashStage::Partition | HashStage::Finalize, ..
            } => self.active.len(),
            UnifyKind::HashRadix { stage: HashStage::Merge, num_buckets, .. } => *num_buckets,
        }
    }

    /// Executes task `at` of the active unification round.
    ///
    /// # Safety
    /// No other call runs `at` in this round; `collected` is immutable and lasting key texts
    /// remain readable for the duration of this call.
    pub unsafe fn run(
        &self,
        spec: &WindowSpec,
        collected: &[Collected],
        tier: Tier,
        at: usize,
    ) -> KernelResult<()> {
        if self.spilled.load(Relaxed) {
            return Ok(());
        }
        match &self.kind {
            UnifyKind::DenseDirect { form, min, sentinel, span, .. } => {
                let driver = self.active[at];
                let Some(lk) = collected[driver].local_keys.as_ref() else {
                    self.spilled.store(true, Relaxed);
                    return Ok(());
                };
                let Some(remap) = self.remaps[driver].as_ref() else {
                    return Ok(());
                };
                // SAFETY: each active driver `at` owns `remaps[driver]` exclusively.
                let dst = unsafe { remap.write(0..lk.len()) }?;
                // SAFETY: `lk` holds `lk.len()` initialized integer keys of `form`.
                unsafe {
                    fill_dense_direct_remap(*form, lk, *min, *sentinel, *span as u32, dst, tier)
                };
                self.is_identity[driver].store(is_identity_remap(tier, dst), Relaxed);
                Ok(())
            }
            UnifyKind::DenseBitset {
                stage: DenseStage::Mark, form, min, sentinel, bits, ..
            } => {
                let driver = self.active[at];
                let Some(lk) = collected[driver].local_keys.as_ref() else {
                    self.spilled.store(true, Relaxed);
                    return Ok(());
                };
                // SAFETY: `lk` holds `lk.len()` initialized integer keys of `form`.
                unsafe { mark_dense_bits(*form, lk, *min, *sentinel, bits) };
                Ok(())
            }
            UnifyKind::DenseBitset {
                stage: DenseStage::Remap,
                form,
                min,
                sentinel,
                span,
                bits,
                word_prefix,
                distinct_non_sentinel,
                ..
            } => {
                let driver = self.active[at];
                let Some(lk) = collected[driver].local_keys.as_ref() else {
                    self.spilled.store(true, Relaxed);
                    return Ok(());
                };
                let Some(remap) = self.remaps[driver].as_ref() else {
                    return Ok(());
                };
                // SAFETY: each active driver `at` owns `remaps[driver]` exclusively.
                let dst = unsafe { remap.write(0..lk.len()) }?;
                if *distinct_non_sentinel == *span {
                    // Contiguous range: direct SIMD subtract with zero bitset lookups.
                    // SAFETY: `lk` holds `lk.len()` initialized integer keys of `form`.
                    unsafe {
                        fill_dense_direct_remap(
                            *form,
                            lk,
                            *min,
                            *sentinel,
                            *distinct_non_sentinel as u32,
                            dst,
                            tier,
                        );
                    }
                } else {
                    // SAFETY: `lk` holds `lk.len()` initialized integer keys of `form`; every
                    // non-sentinel key's bit was set in `bits` during `DenseStage::Mark`.
                    unsafe {
                        fill_dense_rank_remap(
                            *form,
                            lk,
                            *min,
                            *sentinel,
                            *distinct_non_sentinel as u32,
                            bits,
                            word_prefix,
                            dst,
                        );
                    }
                }
                self.is_identity[driver].store(is_identity_remap(tier, dst), Relaxed);
                Ok(())
            }
            UnifyKind::HashRadix {
                stage: HashStage::Partition,
                form,
                num_buckets,
                partitions,
                ..
            } => {
                let driver = self.active[at];
                let Some(lk) = collected[driver].local_keys.as_ref() else {
                    self.spilled.store(true, Relaxed);
                    return Ok(());
                };
                let allocator = self.active.allocator();
                // SAFETY: `HashStage::Partition` assigns each `at` exclusively to one task.
                let part = unsafe { &mut *partitions[at].get() };
                // SAFETY: `lk` holds `lk.len()` valid key rows whose texts remain readable.
                match unsafe {
                    partition_driver_keys(*form, lk, *num_buckets, tier, allocator, part)
                } {
                    Ok(()) => Ok(()),
                    Err(err) if err.is_out_of_memory() => {
                        self.spilled.store(true, Relaxed);
                        Ok(())
                    }
                    Err(err) => Err(err),
                }
            }
            UnifyKind::HashRadix {
                stage: HashStage::Merge,
                form,
                partitions,
                global_key_counter,
                bucket_counts,
                ..
            } => {
                let Some(own_keys) = spec.keys.as_ref() else {
                    self.spilled.store(true, Relaxed);
                    return Ok(());
                };
                let allocator = self.active.allocator();
                let bucket = at;
                let mut map = match KeyMap::of_partition(&own_keys.shape, tier, allocator) {
                    Ok(map) => map,
                    Err(err) if err.is_out_of_memory() => {
                        self.spilled.store(true, Relaxed);
                        return Ok(());
                    }
                    Err(err) => return Err(err),
                };
                if allocator
                    .query_limit()
                    .is_some_and(|limit| limit <= 4 << 20)
                {
                    map.grow_little();
                }
                let stride = own_keys.layout.stride();
                let mut stored = StoredKeys::new(*form, allocator);
                let mut scratch = AcVec::<u8>::new_in(allocator.clone());
                let mut gids = AcVec::<u32>::new_in(allocator.clone());
                let packed_bucket = (bucket as u32) << PACK_BUCKET_SHIFT;

                for (slot_idx, &driver) in self.active.iter().enumerate() {
                    if self.spilled.load(Relaxed)
                        || global_key_counter.load(Relaxed) > MAX_COUNTED_KEYS
                    {
                        self.spilled.store(true, Relaxed);
                        return Ok(());
                    }
                    let Some(lk) = collected[driver].local_keys.as_ref() else {
                        self.spilled.store(true, Relaxed);
                        return Ok(());
                    };
                    let Some(remap) = self.remaps[driver].as_ref() else {
                        self.spilled.store(true, Relaxed);
                        return Ok(());
                    };
                    // SAFETY: `HashStage::Partition` finished before `Rounds`'s `RwLock` barrier;
                    // `partitions[slot_idx]` is strictly read-only during `HashStage::Merge`.
                    let part = unsafe { &*partitions[slot_idx].get() };
                    let id_slice = &part.ids[part.offsets[bucket]..part.offsets[bucket + 1]];
                    if id_slice.is_empty() {
                        continue;
                    }
                    for chunk_ids in id_slice.chunks(BATCH_ROWS) {
                        if self.spilled.load(Relaxed)
                            || global_key_counter.load(Relaxed) > MAX_COUNTED_KEYS
                        {
                            self.spilled.store(true, Relaxed);
                            return Ok(());
                        }
                        let need_bytes = chunk_ids.len() * stride;
                        if scratch.len() < need_bytes {
                            if let Err(err) =
                                scratch.resize(need_bytes, 0u8).map_err(KernelError::from)
                            {
                                if err.is_out_of_memory() {
                                    self.spilled.store(true, Relaxed);
                                    return Ok(());
                                }
                                return Err(err);
                            }
                        }
                        if gids.len() < chunk_ids.len() {
                            if let Err(err) = gids
                                .resize(chunk_ids.len(), 0u32)
                                .map_err(KernelError::from)
                            {
                                if err.is_out_of_memory() {
                                    self.spilled.store(true, Relaxed);
                                    return Ok(());
                                }
                                return Err(err);
                            }
                        }
                        let dst_base = scratch.as_mut_ptr();
                        for (i, &local_id) in chunk_ids.iter().enumerate() {
                            // SAFETY: `local_id < lk.len()` and `dst_base` holds `chunk_ids.len() * stride`.
                            unsafe {
                                std::ptr::copy_nonoverlapping(
                                    lk.row(local_id as usize) as *const u8,
                                    dst_base.add(i * stride),
                                    stride,
                                );
                            }
                        }
                        let prev_len = map.len();
                        let dst_gids = &mut gids[..chunk_ids.len()];
                        // SAFETY: `scratch` holds valid key rows whose texts live in
                        // `collected[driver].key_texts` or lasting input memory.
                        let res = unsafe {
                            stored
                                .read(dst_base as u64, stride, chunk_ids.len())
                                .and_then(|()| map.number(&mut stored, dst_gids))
                        };
                        match res {
                            Ok(()) => {}
                            Err(err) if err.is_out_of_memory() => {
                                self.spilled.store(true, Relaxed);
                                return Ok(());
                            }
                            Err(err) => return Err(err),
                        }
                        let delta = map.len() - prev_len;
                        if delta > 0 {
                            let prev_total = global_key_counter.fetch_add(delta, Relaxed);
                            if prev_total + delta > MAX_COUNTED_KEYS {
                                self.spilled.store(true, Relaxed);
                                return Ok(());
                            }
                        }
                        for (&local_id, &gid) in chunk_ids.iter().zip(dst_gids.iter()) {
                            // SAFETY: each `(driver, local_id)` belongs to exactly one hash bucket,
                            // so writes across concurrent buckets are strictly disjoint.
                            unsafe {
                                remap.put(local_id as usize, packed_bucket | (gid & PACK_GID_MASK));
                            }
                        }
                    }
                }
                bucket_counts[bucket].store(map.len() as u32, Relaxed);
                Ok(())
            }
            UnifyKind::HashRadix { stage: HashStage::Finalize, bucket_bases, .. } => {
                let driver = self.active[at];
                let Some(lk) = collected[driver].local_keys.as_ref() else {
                    self.spilled.store(true, Relaxed);
                    return Ok(());
                };
                let Some(remap) = self.remaps[driver].as_ref() else {
                    return Ok(());
                };
                // SAFETY: each active driver `at` owns `remaps[driver]` exclusively during Finalize.
                let slice = unsafe { remap.write(0..lk.len()) }?;
                for slot in slice.iter_mut() {
                    let raw = *slot;
                    let b = (raw >> PACK_BUCKET_SHIFT) as usize;
                    let gid = raw & PACK_GID_MASK;
                    *slot = bucket_bases[b] + gid;
                }
                self.is_identity[driver].store(is_identity_remap(tier, slice), Relaxed);
                Ok(())
            }
        }
    }

    /// Completes the active unification round and either launches the next round or produces the
    /// final [`CountedPlan`].
    pub fn advance(
        mut self,
        collected: &mut [Collected],
        workers: usize,
        allocator: &QdbAllocator,
    ) -> KernelResult<UnifyOutcome> {
        if self.spilled.load(Relaxed) {
            return Ok(UnifyOutcome::Ready(CountedPlan::Spill));
        }
        match &mut self.kind {
            UnifyKind::DenseDirect { global_keys, .. } => {
                let global_keys = *global_keys;
                finalize_remaps(&mut self.remaps, &self.is_identity);
                let plan = Counted::finish_plan(
                    self.total_rows,
                    global_keys,
                    self.remaps,
                    workers,
                    collected,
                    allocator,
                )?;
                Ok(UnifyOutcome::Ready(plan))
            }
            UnifyKind::DenseBitset {
                stage,
                has_sentinel,
                bits,
                word_prefix,
                distinct_non_sentinel,
                ..
            } => match *stage {
                DenseStage::Mark => {
                    let mut acc = 0u32;
                    for (dst, word) in word_prefix.iter_mut().zip(bits.iter()) {
                        *dst = acc;
                        acc += word.load(Relaxed).count_ones();
                    }
                    *distinct_non_sentinel = acc as usize;
                    let global_keys = *distinct_non_sentinel + usize::from(*has_sentinel);
                    if global_keys == 0 || global_keys > MAX_COUNTED_KEYS {
                        return Ok(UnifyOutcome::Ready(CountedPlan::Spill));
                    }
                    if global_keys == 1 {
                        release_local_keys(collected);
                        return Ok(UnifyOutcome::Ready(CountedPlan::SinglePartition));
                    }
                    // Allocate per-driver remap buffers before launching `Remap`.
                    for &driver in self.active.iter() {
                        let Some(lk) = collected[driver].local_keys.as_ref() else {
                            return Ok(UnifyOutcome::Ready(CountedPlan::Spill));
                        };
                        let Ok(buf) = Shared::new(lk.len(), allocator) else {
                            return Ok(UnifyOutcome::Ready(CountedPlan::Spill));
                        };
                        self.remaps[driver] = Some(buf);
                    }
                    *stage = DenseStage::Remap;
                    Ok(UnifyOutcome::Running(self))
                }
                DenseStage::Remap => {
                    let global_keys = *distinct_non_sentinel + usize::from(*has_sentinel);
                    finalize_remaps(&mut self.remaps, &self.is_identity);
                    let plan = Counted::finish_plan(
                        self.total_rows,
                        global_keys,
                        self.remaps,
                        workers,
                        collected,
                        allocator,
                    )?;
                    Ok(UnifyOutcome::Ready(plan))
                }
            },
            UnifyKind::HashRadix {
                stage,
                num_buckets,
                partitions,
                bucket_counts,
                bucket_bases,
                global_keys,
                ..
            } => match *stage {
                HashStage::Partition => {
                    // Allocate per-driver remap buffers before `Merge`.
                    for &driver in self.active.iter() {
                        let Some(lk) = collected[driver].local_keys.as_ref() else {
                            return Ok(UnifyOutcome::Ready(CountedPlan::Spill));
                        };
                        let Ok(buf) = Shared::new(lk.len(), allocator) else {
                            return Ok(UnifyOutcome::Ready(CountedPlan::Spill));
                        };
                        self.remaps[driver] = Some(buf);
                    }
                    *stage = HashStage::Merge;
                    Ok(UnifyOutcome::Running(self))
                }
                HashStage::Merge => {
                    let mut total = 0usize;
                    for b in 0..*num_buckets {
                        bucket_bases[b] = total as u32;
                        total += bucket_counts[b].load(Relaxed) as usize;
                    }
                    // Partition IDs are no longer needed once Merge finished.
                    partitions.clear();
                    if total == 0 || total > MAX_COUNTED_KEYS {
                        return Ok(UnifyOutcome::Ready(CountedPlan::Spill));
                    }
                    if total == 1 {
                        release_local_keys(collected);
                        return Ok(UnifyOutcome::Ready(CountedPlan::SinglePartition));
                    }
                    *global_keys = total;
                    *stage = HashStage::Finalize;
                    Ok(UnifyOutcome::Running(self))
                }
                HashStage::Finalize => {
                    let global_keys = *global_keys;
                    finalize_remaps(&mut self.remaps, &self.is_identity);
                    let plan = Counted::finish_plan(
                        self.total_rows,
                        global_keys,
                        self.remaps,
                        workers,
                        collected,
                        allocator,
                    )?;
                    Ok(UnifyOutcome::Ready(plan))
                }
            },
        }
    }
}

/// Parallel counting-sort state between driver completion and window evaluation.
pub(super) struct Counted {
    rows: usize,
    keys: usize,
    /// Per-chunk row stride in `hists` (`keys.next_multiple_of(PREFIX_SLICE_ALIGN)` when parallel
    /// prefix sum uses `> 1` slices so slice boundaries stay cache-line-aligned on every row `c`).
    hist_stride: usize,
    chunks: usize,
    /// By driver: mapping from driver-local key ID to global key ID, or `None` when identity.
    remaps: AcVec<Option<Shared<u32>>>,
    /// Per-chunk histograms before prefix sum; per-chunk disjoint write cursors after (`chunks * hist_stride`).
    hists: Shared<u32>,
    /// By global input row index: sorted destination position in `Table` (`rows` entries).
    places: Shared<u32>,
    /// Disjoint cache-line-aligned key slices for parallel prefix sum (`len() == 1` => serial).
    slice_ranges: AcVec<Range<usize>>,
    /// Per-slice non-empty partition local starts (relative to each slice's base).
    /// Written disjointly by slice `slice` during `CountPrefix` and strictly read-only
    /// during `CountScatter` after `Rounds`'s `RwLock` release/acquire barrier.
    slice_starts: AcVec<UnsafeCell<AcVec<u32>>>,
    /// Per-slice total row count written during `CountPrefix`.
    slice_totals: AcVec<AtomicU32>,
    /// Exclusive prefix sum of `slice_totals` (global start row of each slice).
    slice_bases: AcVec<u32>,
    /// Inclusive end row of each slice (`slice_bases[s] + slice_totals[s]`).
    slice_ends: AcVec<u32>,
    /// Partition start `Marks` populated in parallel during `CountScatter` when `prefix_slices > 1`.
    partitions: Option<Marks>,
}

// SAFETY: `Counted` shares `Shared<u32>` buffers and `UnsafeCell<AcVec<u32>>` per-slice vectors
// written disjointly in `CountPrefix` and read immutably across workers in `CountScatter` after
// `Rounds`'s `RwLock` barrier.
unsafe impl Send for Counted {}
// SAFETY: as above.
unsafe impl Sync for Counted {}

impl Counted {
    /// Starts counted-mode key unification across finished drivers. Small inputs and single-driver
    /// inputs complete synchronously; large multi-driver inputs return [`UnifyOutcome::Running`]
    /// to unify keys in parallel across worker rounds.
    ///
    /// # Safety
    /// Lasting key texts referenced by `collected` remain readable for the duration of this call.
    pub unsafe fn begin_unify(
        spec: &WindowSpec,
        collected: &mut [Collected],
        workers: usize,
        tier: Tier,
        allocator: &QdbAllocator,
    ) -> KernelResult<UnifyOutcome> {
        if !spec.is_counted_eligible || !collected.iter().all(|own| own.is_counted) {
            return Ok(UnifyOutcome::Ready(CountedPlan::Spill));
        }
        let total_rows: usize = collected.iter().map(|own| own.rows).sum();
        if total_rows == 0 {
            release_local_keys(collected);
            return Ok(UnifyOutcome::Ready(CountedPlan::Empty));
        }
        if total_rows > u32::MAX as usize {
            return Ok(UnifyOutcome::Ready(CountedPlan::Spill));
        }
        let Some(own_keys) = &spec.keys else {
            return Ok(UnifyOutcome::Ready(CountedPlan::Spill));
        };

        let mut active = AcVec::new_in(allocator.clone());
        let mut total_local_keys = 0usize;
        let mut max_local_keys = 0usize;
        for (driver, own) in collected.iter().enumerate() {
            if own.rows > 0 {
                let Some(lk) = own.local_keys.as_ref() else {
                    return Ok(UnifyOutcome::Ready(CountedPlan::Spill));
                };
                if lk.len() > MAX_COUNTED_KEYS {
                    return Ok(UnifyOutcome::Ready(CountedPlan::Spill));
                }
                total_local_keys += lk.len();
                max_local_keys = max_local_keys.max(lk.len());
                if let Err(err) = active.push(driver).map_err(KernelError::from) {
                    if err.is_out_of_memory() {
                        return Ok(UnifyOutcome::Ready(CountedPlan::Spill));
                    }
                    return Err(err);
                }
            }
        }

        if active.len() <= 1 {
            let global_keys = max_local_keys;
            if global_keys == 0 || global_keys > MAX_COUNTED_KEYS {
                return Ok(UnifyOutcome::Ready(CountedPlan::Spill));
            }
            if global_keys == 1 {
                release_local_keys(collected);
                return Ok(UnifyOutcome::Ready(CountedPlan::SinglePartition));
            }
            let Some(remaps) = empty_remaps(collected.len(), allocator)? else {
                return Ok(UnifyOutcome::Ready(CountedPlan::Spill));
            };
            let plan = Self::finish_plan(
                total_rows,
                global_keys,
                remaps,
                workers,
                collected,
                allocator,
            )?;
            return Ok(UnifyOutcome::Ready(plan));
        }

        let form = own_keys.shape.form();
        let sentinel = own_keys.shape.sentinel();

        // Dense integer / SYMBOL fast path: O(W) range union, zero hash table!
        if form != KeyForm::Hash {
            let range = active.iter().fold(KeyRange::EMPTY, |acc, &d| {
                acc.merge(collected[d].local_key_range)
            });
            if (range.is_empty() && range.has_sentinel)
                || (!range.is_empty() && range.min == range.max && !range.has_sentinel)
            {
                release_local_keys(collected);
                return Ok(UnifyOutcome::Ready(CountedPlan::SinglePartition));
            }
            let dense_span = if range.is_empty() {
                Some(0usize)
            } else if range.distance() < DENSE_COMPACT_MAX as u64 {
                Some(range.distance() as usize + 1)
            } else {
                None
            };
            if let Some(span) = dense_span {
                let total_slots = span + usize::from(range.has_sentinel);
                let is_direct = total_slots <= MAX_COUNTED_KEYS
                    && max_local_keys > 64
                    && total_slots <= max_local_keys.saturating_mul(2);

                if is_direct {
                    let Some(mut remaps) = empty_remaps(collected.len(), allocator)? else {
                        return Ok(UnifyOutcome::Ready(CountedPlan::Spill));
                    };
                    for &driver in active.iter() {
                        let lk = collected[driver].local_keys.as_ref().ok_or_else(|| {
                            KernelError::invalid("counted driver without local keys")
                        })?;
                        let Ok(buf) = Shared::new(lk.len(), allocator) else {
                            return Ok(UnifyOutcome::Ready(CountedPlan::Spill));
                        };
                        remaps[driver] = Some(buf);
                    }
                    if workers <= 1 || total_local_keys <= SERIAL_UNIFY_KEYS {
                        for &driver in active.iter() {
                            let Some(lk) = collected[driver].local_keys.as_ref() else {
                                return Ok(UnifyOutcome::Ready(CountedPlan::Spill));
                            };
                            let Some(remap) = remaps[driver].as_ref() else {
                                continue;
                            };
                            // SAFETY: exclusive access during serial planning.
                            let dst = unsafe { remap.write(0..lk.len()) }?;
                            // SAFETY: `lk` holds initialized integer keys.
                            unsafe {
                                fill_dense_direct_remap(
                                    form,
                                    lk,
                                    range.min,
                                    sentinel,
                                    span as u32,
                                    dst,
                                    tier,
                                );
                            }
                            if is_identity_remap(tier, dst) {
                                remaps[driver] = None;
                            }
                        }
                        let plan = Self::finish_plan(
                            total_rows,
                            total_slots,
                            remaps,
                            workers,
                            collected,
                            allocator,
                        )?;
                        return Ok(UnifyOutcome::Ready(plan));
                    }
                    let Some(is_identity) = alloc_atomic_bools(collected.len(), allocator)? else {
                        return Ok(UnifyOutcome::Ready(CountedPlan::Spill));
                    };
                    return Ok(UnifyOutcome::Running(CountedUnify {
                        total_rows,
                        active,
                        remaps,
                        is_identity,
                        spilled: AtomicBool::new(false),
                        kind: UnifyKind::DenseDirect {
                            form,
                            min: range.min,
                            sentinel,
                            span,
                            global_keys: total_slots,
                        },
                    }));
                }

                // Rank-select bitset compaction for sparse or wide (up to 1M) integer spans.
                let words = span.div_ceil(64);
                let mut bits = AcVec::new_in(allocator.clone());
                if let Err(err) = bits
                    .resize_with(words, || AtomicU64::new(0))
                    .map_err(KernelError::from)
                {
                    if err.is_out_of_memory() {
                        return Ok(UnifyOutcome::Ready(CountedPlan::Spill));
                    }
                    return Err(err);
                }
                let mut word_prefix = AcVec::new_in(allocator.clone());
                if let Err(err) = word_prefix.resize(words, 0u32).map_err(KernelError::from) {
                    if err.is_out_of_memory() {
                        return Ok(UnifyOutcome::Ready(CountedPlan::Spill));
                    }
                    return Err(err);
                }
                let Some(mut remaps) = empty_remaps(collected.len(), allocator)? else {
                    return Ok(UnifyOutcome::Ready(CountedPlan::Spill));
                };
                if workers <= 1 || total_local_keys <= SERIAL_UNIFY_KEYS {
                    for &driver in active.iter() {
                        let Some(lk) = collected[driver].local_keys.as_ref() else {
                            return Ok(UnifyOutcome::Ready(CountedPlan::Spill));
                        };
                        // SAFETY: `lk` holds initialized integer keys.
                        unsafe { mark_dense_bits(form, lk, range.min, sentinel, &bits) };
                    }
                    let mut acc = 0u32;
                    for (dst, word) in word_prefix.iter_mut().zip(bits.iter()) {
                        *dst = acc;
                        acc += word.load(Relaxed).count_ones();
                    }
                    let distinct_non_sentinel = acc as usize;
                    let global_keys = distinct_non_sentinel + usize::from(range.has_sentinel);
                    if global_keys == 0 || global_keys > MAX_COUNTED_KEYS {
                        return Ok(UnifyOutcome::Ready(CountedPlan::Spill));
                    }
                    if global_keys == 1 {
                        release_local_keys(collected);
                        return Ok(UnifyOutcome::Ready(CountedPlan::SinglePartition));
                    }
                    for &driver in active.iter() {
                        let Some(lk) = collected[driver].local_keys.as_ref() else {
                            return Ok(UnifyOutcome::Ready(CountedPlan::Spill));
                        };
                        let Ok(buf) = Shared::new(lk.len(), allocator) else {
                            return Ok(UnifyOutcome::Ready(CountedPlan::Spill));
                        };
                        // SAFETY: exclusive access during serial planning.
                        let dst = unsafe { buf.write(0..lk.len()) }?;
                        if distinct_non_sentinel == span {
                            // SAFETY: `lk` holds initialized integer keys.
                            unsafe {
                                fill_dense_direct_remap(
                                    form,
                                    lk,
                                    range.min,
                                    sentinel,
                                    distinct_non_sentinel as u32,
                                    dst,
                                    tier,
                                );
                            }
                        } else {
                            // SAFETY: `lk` holds initialized integer keys; bits marked above.
                            unsafe {
                                fill_dense_rank_remap(
                                    form,
                                    lk,
                                    range.min,
                                    sentinel,
                                    distinct_non_sentinel as u32,
                                    &bits,
                                    &word_prefix,
                                    dst,
                                );
                            }
                        }
                        if !is_identity_remap(tier, dst) {
                            remaps[driver] = Some(buf);
                        }
                    }
                    let plan = Self::finish_plan(
                        total_rows,
                        global_keys,
                        remaps,
                        workers,
                        collected,
                        allocator,
                    )?;
                    return Ok(UnifyOutcome::Ready(plan));
                }
                let Some(is_identity) = alloc_atomic_bools(collected.len(), allocator)? else {
                    return Ok(UnifyOutcome::Ready(CountedPlan::Spill));
                };
                return Ok(UnifyOutcome::Running(CountedUnify {
                    total_rows,
                    active,
                    remaps,
                    is_identity,
                    spilled: AtomicBool::new(false),
                    kind: UnifyKind::DenseBitset {
                        stage: DenseStage::Mark,
                        form,
                        min: range.min,
                        sentinel,
                        has_sentinel: range.has_sentinel,
                        span,
                        bits,
                        word_prefix,
                        distinct_non_sentinel: 0,
                    },
                }));
            }
        }

        // General hashed / wide-span key unification.
        if workers <= 1 || total_local_keys <= SERIAL_UNIFY_KEYS {
            // SAFETY: forwarded to the caller.
            let plan = unsafe {
                Self::plan_serial_hash(spec, collected, total_rows, workers, tier, allocator)
            }?;
            return Ok(UnifyOutcome::Ready(plan));
        }

        let num_buckets = (workers * 2)
            .next_power_of_two()
            .clamp(4, MAX_RADIX_BUCKETS);
        let Some(remaps) = empty_remaps(collected.len(), allocator)? else {
            return Ok(UnifyOutcome::Ready(CountedPlan::Spill));
        };
        let Some(is_identity) = alloc_atomic_bools(collected.len(), allocator)? else {
            return Ok(UnifyOutcome::Ready(CountedPlan::Spill));
        };
        let mut partitions = AcVec::new_in(allocator.clone());
        if let Err(err) = partitions
            .resize_with(active.len(), || {
                UnsafeCell::new(DriverBuckets {
                    offsets: [0usize; MAX_RADIX_BUCKETS + 1],
                    ids: AcVec::new_in(allocator.clone()),
                })
            })
            .map_err(KernelError::from)
        {
            if err.is_out_of_memory() {
                return Ok(UnifyOutcome::Ready(CountedPlan::Spill));
            }
            return Err(err);
        }
        let mut bucket_counts = AcVec::new_in(allocator.clone());
        if let Err(err) = bucket_counts
            .resize_with(num_buckets, || AtomicU32::new(0))
            .map_err(KernelError::from)
        {
            if err.is_out_of_memory() {
                return Ok(UnifyOutcome::Ready(CountedPlan::Spill));
            }
            return Err(err);
        }
        let mut bucket_bases = AcVec::new_in(allocator.clone());
        if let Err(err) = bucket_bases
            .resize(num_buckets, 0u32)
            .map_err(KernelError::from)
        {
            if err.is_out_of_memory() {
                return Ok(UnifyOutcome::Ready(CountedPlan::Spill));
            }
            return Err(err);
        }

        Ok(UnifyOutcome::Running(CountedUnify {
            total_rows,
            active,
            remaps,
            is_identity,
            spilled: AtomicBool::new(false),
            kind: UnifyKind::HashRadix {
                stage: HashStage::Partition,
                form,
                num_buckets,
                partitions,
                global_key_counter: AtomicUsize::new(0),
                bucket_counts,
                bucket_bases,
                global_keys: 0,
            },
        }))
    }

    /// Synchronous single-thread hash unification for small key totals (`<= SERIAL_UNIFY_KEYS`)
    /// or single-worker executions.
    ///
    /// # Safety
    /// Lasting key texts referenced by `collected` remain readable for the duration of this call.
    unsafe fn plan_serial_hash(
        spec: &WindowSpec,
        collected: &mut [Collected],
        total_rows: usize,
        workers: usize,
        tier: Tier,
        allocator: &QdbAllocator,
    ) -> KernelResult<CountedPlan> {
        let Some(own_keys) = &spec.keys else {
            return Ok(CountedPlan::Spill);
        };
        let Some(mut remaps) = empty_remaps(collected.len(), allocator)? else {
            return Ok(CountedPlan::Spill);
        };
        let mut global_map = match KeyMap::new(&own_keys.shape, tier, allocator) {
            Ok(map) => map,
            Err(err) if err.is_out_of_memory() => return Ok(CountedPlan::Spill),
            Err(err) => return Err(err),
        };
        if allocator
            .query_limit()
            .is_some_and(|limit| limit <= 4 << 20)
        {
            global_map.grow_little();
        }
        let mut stored = StoredKeys::new(own_keys.shape.form(), allocator);
        for (driver, own) in collected.iter().enumerate() {
            if own.rows == 0 {
                continue;
            }
            let Some(lk) = &own.local_keys else {
                return Ok(CountedPlan::Spill);
            };
            let Ok(remap) = Shared::new(lk.len(), allocator) else {
                return Ok(CountedPlan::Spill);
            };
            // SAFETY: exclusive access during serial planning.
            let dst_all = unsafe { remap.write(0..lk.len()) }?;
            for (chunk_idx, dst) in dst_all.chunks_mut(BATCH_ROWS).enumerate() {
                let start = chunk_idx * BATCH_ROWS;
                // SAFETY: `lk` holds valid key rows whose texts live in `own.key_texts` or
                // lasting input storage.
                let num_res = unsafe {
                    stored
                        .read(lk.row(start), lk.stride(), dst.len())
                        .and_then(|()| global_map.number(&mut stored, dst))
                };
                match num_res {
                    Ok(()) => {}
                    Err(err) if err.is_out_of_memory() => return Ok(CountedPlan::Spill),
                    Err(err) => return Err(err),
                }
                if global_map.len() > MAX_COUNTED_KEYS {
                    return Ok(CountedPlan::Spill);
                }
            }
            if !is_identity_remap(tier, dst_all) {
                remaps[driver] = Some(remap);
            }
        }
        let global_keys = global_map.len();
        drop(global_map);
        if global_keys == 0 || global_keys > MAX_COUNTED_KEYS {
            return Ok(CountedPlan::Spill);
        }
        if global_keys == 1 {
            release_local_keys(collected);
            return Ok(CountedPlan::SinglePartition);
        }
        Self::finish_plan(
            total_rows,
            global_keys,
            remaps,
            workers,
            collected,
            allocator,
        )
    }

    /// Allocates counting-sort histograms, `places`, and parallel prefix-sum metadata, releasing
    /// driver `local_keys` and `key_texts` only after every allocation succeeds.
    fn finish_plan(
        total_rows: usize,
        global_keys: usize,
        remaps: AcVec<Option<Shared<u32>>>,
        workers: usize,
        collected: &mut [Collected],
        allocator: &QdbAllocator,
    ) -> KernelResult<CountedPlan> {
        if global_keys == 0 || global_keys > MAX_COUNTED_KEYS {
            return Ok(CountedPlan::Spill);
        }
        if global_keys == 1 {
            release_local_keys(collected);
            return Ok(CountedPlan::SinglePartition);
        }
        let slice_ranges = match build_prefix_slices(global_keys, workers, allocator) {
            Ok(ranges) => ranges,
            Err(err) if err.is_out_of_memory() => return Ok(CountedPlan::Spill),
            Err(err) => return Err(err),
        };
        let hist_stride = if slice_ranges.len() > 1 {
            global_keys.next_multiple_of(PREFIX_SLICE_ALIGN)
        } else {
            global_keys
        };
        // For large key counts (> 4K), 1 chunk per worker halves histogram memory, zeroing cost,
        // and prefix-sum memory traffic while keeping equal row ranges per worker.
        let max_chunks = if global_keys > 4_096 {
            workers.min(tasks_of(total_rows)).max(1)
        } else {
            (workers * 2).min(tasks_of(total_rows)).max(1)
        };
        let budget_cap = HIST_BUDGET_CAP.max(workers.saturating_mul(1 << 20));
        let hist_budget = allocator.free_share(8).min(budget_cap);
        let bytes_per_chunk = hist_stride * size_of::<u32>();
        let chunks = (hist_budget / bytes_per_chunk).min(max_chunks);
        if chunks == 0 {
            return Ok(CountedPlan::Spill);
        }

        let num_slices = slice_ranges.len();
        let mut slice_starts = AcVec::new_in(allocator.clone());
        if let Err(err) = slice_starts
            .resize_with(num_slices, || {
                UnsafeCell::new(AcVec::new_in(allocator.clone()))
            })
            .map_err(KernelError::from)
        {
            if err.is_out_of_memory() {
                return Ok(CountedPlan::Spill);
            }
            return Err(err);
        }
        let mut slice_totals = AcVec::new_in(allocator.clone());
        if let Err(err) = slice_totals
            .resize_with(num_slices, || AtomicU32::new(0))
            .map_err(KernelError::from)
        {
            if err.is_out_of_memory() {
                return Ok(CountedPlan::Spill);
            }
            return Err(err);
        }
        let mut slice_bases = AcVec::new_in(allocator.clone());
        if let Err(err) = slice_bases
            .resize(num_slices, 0u32)
            .map_err(KernelError::from)
        {
            if err.is_out_of_memory() {
                return Ok(CountedPlan::Spill);
            }
            return Err(err);
        }
        let mut slice_ends = AcVec::new_in(allocator.clone());
        if let Err(err) = slice_ends
            .resize(num_slices, 0u32)
            .map_err(KernelError::from)
        {
            if err.is_out_of_memory() {
                return Ok(CountedPlan::Spill);
            }
            return Err(err);
        }

        // Wait until after all budget checks and buffer allocations succeed before releasing
        // `local_keys` so any fallback to `Spill` still sees intact driver keys.
        let Ok(hists) = Shared::new(chunks * hist_stride, allocator) else {
            return Ok(CountedPlan::Spill);
        };
        let Ok(places) = Shared::new(total_rows, allocator) else {
            return Ok(CountedPlan::Spill);
        };
        release_local_keys(collected);

        Ok(CountedPlan::Sort(Self {
            rows: total_rows,
            keys: global_keys,
            hist_stride,
            chunks,
            remaps,
            hists,
            places,
            slice_ranges,
            slice_starts,
            slice_totals,
            slice_bases,
            slice_ends,
            partitions: None,
        }))
    }

    pub fn chunks(&self) -> usize {
        self.chunks
    }

    /// Number of parallel prefix-sum key slices (`1` runs synchronously without an extra round).
    pub fn prefix_slices(&self) -> usize {
        self.slice_ranges.len()
    }

    #[inline(always)]
    fn chunk_range(&self, chunk: usize) -> Range<usize> {
        let start = chunk * self.rows / self.chunks;
        let end = (chunk + 1) * self.rows / self.chunks;
        start..end
    }

    #[inline(always)]
    fn remap_of(&self, driver: usize) -> Option<&[u32]> {
        // SAFETY: `remaps` are immutable after unification completes.
        self.remaps[driver].as_ref().map(|r| unsafe { r.read() })
    }

    /// Builds the partition histogram for `chunk`.
    ///
    /// # Safety
    /// No other call runs `chunk`; all batches in `batches` hold counted local key numbers.
    pub unsafe fn count_hist(&self, batches: &Batches, chunk: usize) -> KernelResult<()> {
        let (g, stride) = (self.keys, self.hist_stride);
        // SAFETY: chunks own disjoint histogram slices in `self.hists`.
        let hist = unsafe { self.hists.write(chunk * stride..chunk * stride + g) }?;
        hist.fill(0);
        let range = self.chunk_range(chunk);
        if g <= 64 {
            let mut h0 = [0u32; 64];
            let mut h1 = [0u32; 64];
            let mut h2 = [0u32; 64];
            let mut h3 = [0u32; 64];
            for (placed, own) in batches.of(range) {
                // SAFETY: counted batches hold valid local numbers.
                let nums = unsafe { &placed.batch.numbers()[own] };
                if let Some(remap) = self.remap_of(placed.driver) {
                    let (quads, rest) = nums.as_chunks::<4>();
                    for &[a, b, c, d] in quads {
                        h0[remap[a as usize] as usize] += 1;
                        h1[remap[b as usize] as usize] += 1;
                        h2[remap[c as usize] as usize] += 1;
                        h3[remap[d as usize] as usize] += 1;
                    }
                    for &n in rest {
                        h0[remap[n as usize] as usize] += 1;
                    }
                } else {
                    let (quads, rest) = nums.as_chunks::<4>();
                    for &[a, b, c, d] in quads {
                        h0[a as usize] += 1;
                        h1[b as usize] += 1;
                        h2[c as usize] += 1;
                        h3[d as usize] += 1;
                    }
                    for &n in rest {
                        h0[n as usize] += 1;
                    }
                }
            }
            let mut i = 0;
            while i + 8 <= g {
                let s = Simd::<u32, 8>::from_slice(&h0[i..i + 8])
                    + Simd::<u32, 8>::from_slice(&h1[i..i + 8])
                    + Simd::<u32, 8>::from_slice(&h2[i..i + 8])
                    + Simd::<u32, 8>::from_slice(&h3[i..i + 8]);
                hist[i..i + 8].copy_from_slice(&s.to_array());
                i += 8;
            }
            while i < g {
                hist[i] = h0[i] + h1[i] + h2[i] + h3[i];
                i += 1;
            }
            return Ok(());
        }
        if g <= 256 {
            let mut h0 = [0u32; 256];
            let mut h1 = [0u32; 256];
            for (placed, own) in batches.of(range) {
                // SAFETY: counted batches hold valid local numbers.
                let nums = unsafe { &placed.batch.numbers()[own] };
                if let Some(remap) = self.remap_of(placed.driver) {
                    let (pairs, rest) = nums.as_chunks::<2>();
                    for &[a, b] in pairs {
                        h0[remap[a as usize] as usize] += 1;
                        h1[remap[b as usize] as usize] += 1;
                    }
                    for &n in rest {
                        h0[remap[n as usize] as usize] += 1;
                    }
                } else {
                    let (pairs, rest) = nums.as_chunks::<2>();
                    for &[a, b] in pairs {
                        h0[a as usize] += 1;
                        h1[b as usize] += 1;
                    }
                    for &n in rest {
                        h0[n as usize] += 1;
                    }
                }
            }
            let mut i = 0;
            while i + 8 <= g {
                let s = Simd::<u32, 8>::from_slice(&h0[i..i + 8])
                    + Simd::<u32, 8>::from_slice(&h1[i..i + 8]);
                hist[i..i + 8].copy_from_slice(&s.to_array());
                i += 8;
            }
            while i < g {
                hist[i] = h0[i] + h1[i];
                i += 1;
            }
            return Ok(());
        }
        for (placed, own) in batches.of(range) {
            // SAFETY: counted batches hold valid local numbers.
            let nums = unsafe { &placed.batch.numbers()[own] };
            if let Some(remap) = self.remap_of(placed.driver) {
                let (quads, rest) = nums.as_chunks::<4>();
                for &[a, b, c, d] in quads {
                    let ga = remap[a as usize] as usize;
                    let gb = remap[b as usize] as usize;
                    let gc = remap[c as usize] as usize;
                    let gd = remap[d as usize] as usize;
                    hist[ga] += 1;
                    hist[gb] += 1;
                    hist[gc] += 1;
                    hist[gd] += 1;
                }
                for &n in rest {
                    hist[remap[n as usize] as usize] += 1;
                }
            } else {
                let (quads, rest) = nums.as_chunks::<4>();
                for &[a, b, c, d] in quads {
                    hist[a as usize] += 1;
                    hist[b as usize] += 1;
                    hist[c as usize] += 1;
                    hist[d as usize] += 1;
                }
                for &n in rest {
                    hist[n as usize] += 1;
                }
            }
        }
        Ok(())
    }

    /// Computes global prefix sums synchronously (used when [`Self::prefix_slices`] == 1).
    ///
    /// # Safety
    /// All [`Counted::count_hist`] tasks have finished and no other thread accesses `hists`.
    pub unsafe fn prefix_sum(
        &mut self,
        tier: Tier,
        allocator: &QdbAllocator,
    ) -> KernelResult<Marks> {
        let (g, stride, p) = (self.keys, self.hist_stride, self.chunks);
        // SAFETY: exclusive access between `CountHist` and `CountScatter`.
        let hists = unsafe { self.hists.write(0..p * stride) }?;
        let mut starts = AcVec::with_capacity_in(g, allocator.clone())?;
        let cursor = dispatch(
            tier,
            PrefixSumTask { hists, g, stride, p, starts: &mut starts },
        )?;
        if cursor as usize != self.rows {
            return Err(KernelError::invalid(
                "counted histogram total disagrees with row count",
            ));
        }
        Marks::of(self.rows, starts.iter().copied(), allocator)
    }

    /// Computes local 8-lane SIMD prefix sums for disjoint key slice `slice` in parallel.
    ///
    /// # Safety
    /// All [`Counted::count_hist`] tasks finished; no other call runs `slice`.
    pub unsafe fn prefix_sum_slice(&self, slice: usize, tier: Tier) -> KernelResult<()> {
        let key_range = self
            .slice_ranges
            .get(slice)
            .cloned()
            .ok_or_else(|| KernelError::invalid("counted prefix slice out of bounds"))?;
        let (g, stride, p) = (self.keys, self.hist_stride, self.chunks);
        assert!(key_range.end <= g && g <= stride && p * stride <= self.hists.len());
        // SAFETY: `CountPrefix` assigns each `slice` exclusively to one task.
        let starts = unsafe { &mut *self.slice_starts[slice].get() };
        starts.clear();
        starts.reserve(key_range.len())?;
        let hists_base = self.hists.address() as *mut u32;
        let total = dispatch(
            tier,
            PrefixSliceTask { hists_base, stride, p, key_range, starts },
        )?;
        self.slice_totals[slice].store(total, Relaxed);
        Ok(())
    }

    /// Links per-slice totals in `O(S)` and allocates the [`Marks`] bitset that `CountScatter`
    /// populates in parallel.
    pub fn finish_prefix(&mut self, allocator: &QdbAllocator) -> KernelResult<()> {
        let mut cursor = 0u64;
        for s in 0..self.slice_ranges.len() {
            let total = self.slice_totals[s].load(Relaxed) as u64;
            self.slice_bases[s] = cursor as u32;
            cursor += total;
            self.slice_ends[s] = cursor as u32;
        }
        if cursor as usize != self.rows {
            return Err(KernelError::invalid(
                "counted histogram total disagrees with row count",
            ));
        }
        self.partitions = Some(Marks::new(self.rows, allocator)?);
        Ok(())
    }

    /// Computes `places`, scatters all read kept columns of `chunk` into `table`, and populates
    /// disjoint [`Marks`] tasks when parallel prefix sums were used.
    ///
    /// # Safety
    /// Prefix sums finished; no other call runs `chunk`; nobody reads `table` yet.
    pub unsafe fn scatter(
        &self,
        batches: &Batches,
        table: &Table,
        chunk: usize,
        tier: Tier,
    ) -> KernelResult<()> {
        let (g, stride) = (self.keys, self.hist_stride);
        let mut stack_off = [0u32; 256];
        // SAFETY: each `chunk` owns `chunk * stride .. chunk * stride + g` in `self.hists`
        // exclusively, and `hists` is dropped immediately after `CountScatter`.
        let offsets: &mut [u32] = if g <= stack_off.len() {
            let init = unsafe { self.hists.read() }
                .get(chunk * stride..chunk * stride + g)
                .ok_or_else(|| KernelError::invalid("counted scatter chunk out of bounds"))?;
            stack_off[..g].copy_from_slice(init);
            &mut stack_off[..g]
        } else {
            unsafe { self.hists.write(chunk * stride..chunk * stride + g) }?
        };
        if self.slice_ranges.len() > 1 {
            dispatch(
                tier,
                AddSliceBasesTask {
                    offsets,
                    ranges: &self.slice_ranges,
                    bases: &self.slice_bases,
                },
            );
        }

        let scattered = table.scattered();
        let mut local_places = [0u32; SCATTER_CHUNK];
        let range = self.chunk_range(chunk);
        for (placed, own) in batches.of(range) {
            // SAFETY: counted batches hold valid local numbers.
            let all_nums = unsafe { placed.batch.numbers() };
            let remap = self.remap_of(placed.driver);
            let mut offset = own.start;
            while offset < own.end {
                let len = SCATTER_CHUNK.min(own.end - offset);
                let sub_nums = &all_nums[offset..offset + len];
                let lp = &mut local_places[..len];
                if let Some(remap) = remap {
                    for (dst, &n) in lp.iter_mut().zip(sub_nums) {
                        let slot = &mut offsets[remap[n as usize] as usize];
                        let pos = *slot;
                        *slot = pos + 1;
                        *dst = pos;
                    }
                } else {
                    for (dst, &n) in lp.iter_mut().zip(sub_nums) {
                        let slot = &mut offsets[n as usize];
                        let pos = *slot;
                        *slot = pos + 1;
                        *dst = pos;
                    }
                }
                let global_start = placed.first + offset;
                // SAFETY: chunks own disjoint input row ranges in `self.places`.
                let dst_places = unsafe { self.places.write(global_start..global_start + len) }?;
                dst_places.copy_from_slice(lp);

                for &Scattered { kept, column: Column { address, width } } in scattered {
                    // SAFETY: kept column with a field always has a readable address in `batch`.
                    let from = unsafe { placed.batch.address(kept, width) }
                        .ok_or_else(|| KernelError::invalid("a counted batch without values"))?;
                    with_width!(width, V => {
                        let src = (from as *const V).wrapping_add(offset);
                        let dst = address as *mut V;
                        for (i, &pos) in lp.iter().enumerate() {
                            // SAFETY: `pos` is strictly unique across all chunks and `< self.rows`.
                            unsafe {
                                dst.add(pos as usize).write_unaligned(src.add(i).read_unaligned());
                            }
                        }
                    });
                }
                offset += len;
            }
        }

        // Populate this chunk's disjoint `Marks` tasks concurrently with zero extra rounds.
        if let Some(marks) = self.partitions.as_ref() {
            let total_tasks = tasks_of(self.rows);
            let t_start = chunk * total_tasks / self.chunks;
            let t_end = (chunk + 1) * total_tasks / self.chunks;
            for task in t_start..t_end {
                // SAFETY: `t_start..t_end` partitions `0..total_tasks` disjointly across chunks.
                unsafe { self.mark_task(marks, task) }?;
            }
        }
        Ok(())
    }

    /// Populates Level-0/1/2 bitset words for `Marks` task `task` from sorted per-slice starts.
    ///
    /// # Safety
    /// No other call populates `task` in `marks`; `slice_starts`, `slice_bases`, and `slice_ends`
    /// are immutable during `CountScatter`.
    unsafe fn mark_task(&self, marks: &Marks, task: usize) -> KernelResult<()> {
        let positions = task_positions(task, self.rows);
        // SAFETY: forwarded to the caller.
        let words = unsafe { marks.task_words_mut(task) }?;
        words.fill(0);
        let mut sum_buf = [0u64; SUMMARY_WORDS];
        let mut task_count = 0u32;
        let mut s = self
            .slice_ends
            .partition_point(|&end| (end as usize) <= positions.start);
        while s < self.slice_starts.len() && (self.slice_bases[s] as usize) < positions.end {
            let base = self.slice_bases[s] as usize;
            // SAFETY: `CountPrefix` finished before `Rounds`'s `RwLock` barrier; `slice_starts[s]`
            // is strictly read-only during `CountScatter`.
            let starts = unsafe { &*self.slice_starts[s].get() };
            let mut idx = if base < positions.start {
                starts.partition_point(|&off| base + (off as usize) < positions.start)
            } else {
                0
            };
            while idx < starts.len() {
                let pos = base + starts[idx] as usize;
                if pos >= positions.end {
                    break;
                }
                let rel = pos - positions.start;
                let w = rel / 64;
                let bit = 1u64 << (rel % 64);
                if (words[w] & bit) == 0 {
                    words[w] |= bit;
                    task_count += 1;
                }
                sum_buf[w / 64] |= 1u64 << (w % 64);
                idx += 1;
            }
            s += 1;
        }
        // SAFETY: forwarded to the caller.
        unsafe { marks.finish_task_summary(task, &sum_buf, task_count) }
    }

    /// Consumes `self`, finalizing parallel [`Marks`] if built during scatter and releasing
    /// histogram and remap buffers immediately while returning `(marks, places)`.
    pub fn finish_scatter(mut self) -> (Option<Marks>, Shared<u32>) {
        if let Some(marks) = self.partitions.as_mut() {
            marks.link();
        }
        (self.partitions, self.places)
    }
}

fn empty_remaps(
    len: usize,
    allocator: &QdbAllocator,
) -> KernelResult<Option<AcVec<Option<Shared<u32>>>>> {
    let mut remaps = AcVec::new_in(allocator.clone());
    match remaps.resize_with(len, || None).map_err(KernelError::from) {
        Ok(()) => Ok(Some(remaps)),
        Err(err) if err.is_out_of_memory() => Ok(None),
        Err(err) => Err(err),
    }
}

fn alloc_atomic_bools(
    len: usize,
    allocator: &QdbAllocator,
) -> KernelResult<Option<AcVec<AtomicBool>>> {
    let mut flags = AcVec::new_in(allocator.clone());
    match flags
        .resize_with(len, || AtomicBool::new(false))
        .map_err(KernelError::from)
    {
        Ok(()) => Ok(Some(flags)),
        Err(err) if err.is_out_of_memory() => Ok(None),
        Err(err) => Err(err),
    }
}

fn finalize_remaps(remaps: &mut [Option<Shared<u32>>], is_identity: &[AtomicBool]) {
    for (slot, flag) in remaps.iter_mut().zip(is_identity.iter()) {
        if flag.load(Relaxed) {
            *slot = None;
        }
    }
}

fn build_prefix_slices(
    g: usize,
    workers: usize,
    allocator: &QdbAllocator,
) -> KernelResult<AcVec<Range<usize>>> {
    let mut ranges = AcVec::new_in(allocator.clone());
    if workers <= 1 || g < PARALLEL_PREFIX_MIN_KEYS {
        ranges.push(0..g)?;
        return Ok(ranges);
    }
    let min_keys_per_slice = if cfg!(test) { 32 } else { 1_024 };
    let target = workers.min(g / min_keys_per_slice).max(1);
    if target <= 1 {
        ranges.push(0..g)?;
        return Ok(ranges);
    }
    let step = (g.div_ceil(target))
        .next_multiple_of(PREFIX_SLICE_ALIGN)
        .max(PREFIX_SLICE_ALIGN);
    let mut start = 0usize;
    while start < g {
        let end = (start + step).min(g);
        ranges.push(start..end)?;
        start = end;
    }
    Ok(ranges)
}

fn release_local_keys(collected: &mut [Collected]) {
    for own in collected.iter_mut() {
        own.local_keys = None;
        own.local_key_range = KeyRange::EMPTY;
        own.key_texts = None;
    }
}

/// Fills `dst[i] = if key == sentinel { sentinel_gid } else { (key - min) as u32 }` using 8-lane
/// SIMD for contiguous 4-byte (`Word32`) and 8-byte (`Word64`) key arrays.
///
/// # Safety
/// `lk` holds `dst.len()` initialized integer key rows of `form`, all non-sentinel keys `>= min`
/// and `< min + sentinel_gid`.
unsafe fn fill_dense_direct_remap(
    form: KeyForm,
    lk: &RowArray,
    min: i64,
    sentinel: i64,
    sentinel_gid: u32,
    dst: &mut [u32],
    tier: Tier,
) {
    let len = dst.len();
    let stride = lk.stride();
    let base = lk.row(0) as *const u8;
    match form {
        KeyForm::Word32 if stride == size_of::<i32>() => {
            // SAFETY: `lk` holds `len` contiguous 4-byte keys.
            let bytes = unsafe { std::slice::from_raw_parts(base, len * size_of::<i32>()) };
            dispatch(
                tier,
                DenseDirectI32Task::<4> {
                    bytes,
                    min: min as i32,
                    sentinel,
                    sentinel_gid,
                    dst,
                },
            );
        }
        KeyForm::Word32 if cfg!(target_endian = "little") && stride == size_of::<u64>() => {
            // SAFETY: `lk` holds `len` contiguous 8-byte key rows with the 4-byte key in the low
            // 32 bits (standard `RowLayout` 8-byte alignment for `Word32`).
            let bytes = unsafe { std::slice::from_raw_parts(base, len * size_of::<u64>()) };
            dispatch(
                tier,
                DenseDirectI32Task::<8> {
                    bytes,
                    min: min as i32,
                    sentinel,
                    sentinel_gid,
                    dst,
                },
            );
        }
        KeyForm::Word64 if stride == size_of::<i64>() => {
            // SAFETY: `lk` holds `len` contiguous 8-byte keys.
            let bytes = unsafe { std::slice::from_raw_parts(base, len * size_of::<i64>()) };
            dispatch(
                tier,
                DenseDirectI64Task { bytes, min, sentinel, sentinel_gid, dst },
            );
        }
        KeyForm::Word32 => {
            for (i, slot) in dst.iter_mut().enumerate() {
                // SAFETY: row `i` starts with a 4-byte signed word.
                let w = unsafe { (lk.row(i) as *const i32).read_unaligned() } as i64;
                *slot = if w == sentinel {
                    sentinel_gid
                } else {
                    w.wrapping_sub(min) as u32
                };
            }
        }
        KeyForm::Word64 => {
            for (i, slot) in dst.iter_mut().enumerate() {
                // SAFETY: row `i` starts with an 8-byte signed word.
                let w = unsafe { (lk.row(i) as *const i64).read_unaligned() };
                *slot = if w == sentinel {
                    sentinel_gid
                } else {
                    w.wrapping_sub(min) as u32
                };
            }
        }
        KeyForm::Hash => {}
    }
}

struct DenseDirectI32Task<'a, const STRIDE: usize> {
    bytes: &'a [u8],
    min: i32,
    sentinel: i64,
    sentinel_gid: u32,
    dst: &'a mut [u32],
}

impl<const STRIDE: usize> SimdTask for DenseDirectI32Task<'_, STRIDE> {
    type Output = ();

    #[inline(always)]
    fn run<S: IsaSimd>(self, _simd: S) {
        let Self { bytes, min, sentinel, sentinel_gid, dst } = self;
        let len = dst.len();
        let ptr = bytes.as_ptr();
        let min_v = Simd::<i32, 8>::splat(min);
        let sentinel_i32 = i32::try_from(sentinel).ok();
        let mut i = 0usize;
        if let Some(s) = sentinel_i32 {
            let s_v = Simd::<i32, 8>::splat(s);
            let s_gid = Simd::<u32, 8>::splat(sentinel_gid);
            while i + 8 <= len {
                let v = if STRIDE == size_of::<i32>() {
                    let mut arr = [0i32; 8];
                    // SAFETY: `i + 8 <= len` guarantees `8 * 4` readable bytes at `ptr.add(i * 4)`.
                    unsafe {
                        std::ptr::copy_nonoverlapping(
                            ptr.add(i * STRIDE),
                            arr.as_mut_ptr().cast::<u8>(),
                            size_of::<[i32; 8]>(),
                        );
                    }
                    Simd::from_array(arr)
                } else {
                    let mut raw = [0u64; 8];
                    // SAFETY: `i + 8 <= len` guarantees `8 * 8` readable bytes at `ptr.add(i * 8)`.
                    unsafe {
                        std::ptr::copy_nonoverlapping(
                            ptr.add(i * STRIDE),
                            raw.as_mut_ptr().cast::<u8>(),
                            size_of::<[u64; 8]>(),
                        );
                    }
                    Simd::from_array(raw).cast::<i32>()
                };
                let is_s = v.simd_eq(s_v);
                let diff = (v - min_v).cast::<u32>();
                dst[i..i + 8].copy_from_slice(&is_s.select(s_gid, diff).to_array());
                i += 8;
            }
        } else {
            while i + 8 <= len {
                let v = if STRIDE == size_of::<i32>() {
                    let mut arr = [0i32; 8];
                    // SAFETY: `i + 8 <= len` guarantees `8 * 4` readable bytes at `ptr.add(i * 4)`.
                    unsafe {
                        std::ptr::copy_nonoverlapping(
                            ptr.add(i * STRIDE),
                            arr.as_mut_ptr().cast::<u8>(),
                            size_of::<[i32; 8]>(),
                        );
                    }
                    Simd::from_array(arr)
                } else {
                    let mut raw = [0u64; 8];
                    // SAFETY: `i + 8 <= len` guarantees `8 * 8` readable bytes at `ptr.add(i * 8)`.
                    unsafe {
                        std::ptr::copy_nonoverlapping(
                            ptr.add(i * STRIDE),
                            raw.as_mut_ptr().cast::<u8>(),
                            size_of::<[u64; 8]>(),
                        );
                    }
                    Simd::from_array(raw).cast::<i32>()
                };
                let diff = (v - min_v).cast::<u32>();
                dst[i..i + 8].copy_from_slice(&diff.to_array());
                i += 8;
            }
        }
        while i < len {
            // SAFETY: `i < len` guarantees `STRIDE >= 4` readable bytes at `ptr.add(i * STRIDE)`.
            let w = unsafe { (ptr.add(i * STRIDE) as *const i32).read_unaligned() };
            dst[i] = if sentinel_i32 == Some(w) {
                sentinel_gid
            } else {
                w.wrapping_sub(min) as u32
            };
            i += 1;
        }
    }
}

struct DenseDirectI64Task<'a> {
    bytes: &'a [u8],
    min: i64,
    sentinel: i64,
    sentinel_gid: u32,
    dst: &'a mut [u32],
}

impl SimdTask for DenseDirectI64Task<'_> {
    type Output = ();

    #[inline(always)]
    fn run<S: IsaSimd>(self, _simd: S) {
        let Self { bytes, min, sentinel, sentinel_gid, dst } = self;
        let len = dst.len();
        let ptr = bytes.as_ptr();
        let min_v = Simd::<i64, 8>::splat(min);
        let s_v = Simd::<i64, 8>::splat(sentinel);
        let s_gid = Simd::<i64, 8>::splat(sentinel_gid as i64);
        let mut i = 0usize;
        while i + 8 <= len {
            let mut arr = [0i64; 8];
            // SAFETY: `i + 8 <= len` guarantees 64 readable bytes at `ptr.add(i * 8)`.
            unsafe {
                std::ptr::copy_nonoverlapping(
                    ptr.add(i * size_of::<i64>()),
                    arr.as_mut_ptr().cast::<u8>(),
                    size_of::<[i64; 8]>(),
                );
            }
            let v = Simd::from_array(arr);
            let is_s = v.simd_eq(s_v);
            let mapped = is_s.select(s_gid, v - min_v).cast::<u32>();
            dst[i..i + 8].copy_from_slice(&mapped.to_array());
            i += 8;
        }
        while i < len {
            // SAFETY: `i < len` guarantees 8 readable bytes at `ptr.add(i * 8)`.
            let w = unsafe { (ptr.add(i * size_of::<i64>()) as *const i64).read_unaligned() };
            dst[i] = if w == sentinel {
                sentinel_gid
            } else {
                w.wrapping_sub(min) as u32
            };
            i += 1;
        }
    }
}

/// Marks the bit for every non-sentinel key in `lk` inside `bits`, checking the word before
/// `fetch_or` to avoid cache-line invalidation storms on shared keys.
///
/// # Safety
/// `lk` holds `lk.len()` initialized integer keys of `form` whose non-sentinel offsets fit `bits`.
unsafe fn mark_dense_bits(
    form: KeyForm,
    lk: &RowArray,
    min: i64,
    sentinel: i64,
    bits: &[AtomicU64],
) {
    let len = lk.len();
    match form {
        KeyForm::Word32 => {
            for i in 0..len {
                // SAFETY: row `i` starts with a 4-byte signed word.
                let w = unsafe { (lk.row(i) as *const i32).read_unaligned() } as i64;
                if w != sentinel {
                    let slot = w.wrapping_sub(min) as usize;
                    let word = &bits[slot >> 6];
                    let mask = 1u64 << (slot & 63);
                    if word.load(Relaxed) & mask == 0 {
                        word.fetch_or(mask, Relaxed);
                    }
                }
            }
        }
        KeyForm::Word64 => {
            for i in 0..len {
                // SAFETY: row `i` starts with an 8-byte signed word.
                let w = unsafe { (lk.row(i) as *const i64).read_unaligned() };
                if w != sentinel {
                    let slot = w.wrapping_sub(min) as usize;
                    let word = &bits[slot >> 6];
                    let mask = 1u64 << (slot & 63);
                    if word.load(Relaxed) & mask == 0 {
                        word.fetch_or(mask, Relaxed);
                    }
                }
            }
        }
        KeyForm::Hash => {}
    }
}

/// Computes exact compact dense global IDs via rank-select on `(bits, word_prefix)`.
///
/// # Safety
/// `lk` holds `dst.len()` initialized integer keys of `form`; every non-sentinel key has its bit
/// set in `bits`.
#[allow(clippy::too_many_arguments)]
unsafe fn fill_dense_rank_remap(
    form: KeyForm,
    lk: &RowArray,
    min: i64,
    sentinel: i64,
    sentinel_gid: u32,
    bits: &[AtomicU64],
    word_prefix: &[u32],
    dst: &mut [u32],
) {
    #[inline(always)]
    fn rank_of(slot: usize, bits: &[AtomicU64], word_prefix: &[u32]) -> u32 {
        let w = slot >> 6;
        let b = slot & 63;
        let before = bits[w].load(Relaxed) & ((1u64 << b) - 1);
        word_prefix[w] + before.count_ones()
    }

    match form {
        KeyForm::Word32 => {
            for (i, slot) in dst.iter_mut().enumerate() {
                // SAFETY: row `i` starts with a 4-byte signed word.
                let w = unsafe { (lk.row(i) as *const i32).read_unaligned() } as i64;
                *slot = if w == sentinel {
                    sentinel_gid
                } else {
                    rank_of(w.wrapping_sub(min) as usize, bits, word_prefix)
                };
            }
        }
        KeyForm::Word64 => {
            for (i, slot) in dst.iter_mut().enumerate() {
                // SAFETY: row `i` starts with an 8-byte signed word.
                let w = unsafe { (lk.row(i) as *const i64).read_unaligned() };
                *slot = if w == sentinel {
                    sentinel_gid
                } else {
                    rank_of(w.wrapping_sub(min) as usize, bits, word_prefix)
                };
            }
        }
        KeyForm::Hash => {}
    }
}

/// Hashes all `lk.len()` local keys of one driver in SIMD `CHUNK`s and counting-sorts their local
/// IDs into `num_buckets` contiguous ranges inside `out`.
///
/// # Safety
/// `lk` holds `lk.len()` valid key rows of `form` whose texts remain readable.
unsafe fn partition_driver_keys(
    form: KeyForm,
    lk: &RowArray,
    num_buckets: usize,
    tier: Tier,
    allocator: &QdbAllocator,
    out: &mut DriverBuckets,
) -> KernelResult<()> {
    let n = lk.len();
    let stride = lk.stride();
    let shift = 64 - num_buckets.trailing_zeros();
    let mut bucket_of = AcVec::new_in(allocator.clone());
    bucket_of.resize(n, 0u8)?;
    let mut counts = [0usize; MAX_RADIX_BUCKETS];
    let mut hashes = [0u64; CHUNK];
    for start in (0..n).step_by(CHUNK) {
        let len = CHUNK.min(n - start);
        // SAFETY: `lk` holds `n` valid key rows.
        unsafe { hash_rows(form, tier, lk.row(start), stride, len, &mut hashes) };
        let dst = &mut bucket_of[start..start + len];
        for (b_slot, &h) in dst.iter_mut().zip(&hashes[..len]) {
            let b = (h >> shift) as usize;
            *b_slot = b as u8;
            counts[b] += 1;
        }
    }
    let mut cursor = 0usize;
    let mut next = [0usize; MAX_RADIX_BUCKETS];
    out.offsets[0] = 0;
    for b in 0..num_buckets {
        next[b] = cursor;
        cursor += counts[b];
        out.offsets[b + 1] = cursor;
    }
    out.ids.resize(n, 0u32)?;
    for (local_id, &b) in bucket_of.iter().enumerate() {
        let slot = &mut next[b as usize];
        out.ids[*slot] = local_id as u32;
        *slot += 1;
    }
    Ok(())
}

struct IsIdentityU32Task<'a> {
    remap: &'a [u32],
}

impl SimdTask for IsIdentityU32Task<'_> {
    type Output = bool;

    #[inline(always)]
    fn run<S: IsaSimd>(self, _simd: S) -> bool {
        let (chunks, tail) = self.remap.as_chunks::<8>();
        let mut expected = Simd::<u32, 8>::from_array([0, 1, 2, 3, 4, 5, 6, 7]);
        let step = Simd::<u32, 8>::splat(8);
        for chunk in chunks {
            if !Simd::from_array(*chunk).simd_eq(expected).all() {
                return false;
            }
            expected += step;
        }
        let base = 8 * chunks.len();
        for (i, &g) in tail.iter().enumerate() {
            if g != (base + i) as u32 {
                return false;
            }
        }
        true
    }
}

/// Checks whether `remap[i] == i` for every index using dispatched 8-lane SIMD comparisons.
#[inline]
pub(super) fn is_identity_remap(tier: Tier, remap: &[u32]) -> bool {
    dispatch(tier, IsIdentityU32Task { remap })
}

/// Adds per-slice global row bases onto a chunk's local histogram offsets in place using 8-lane
/// SIMD vector addition.
struct AddSliceBasesTask<'a> {
    offsets: &'a mut [u32],
    ranges: &'a [Range<usize>],
    bases: &'a [u32],
}

impl SimdTask for AddSliceBasesTask<'_> {
    type Output = ();

    #[inline(always)]
    fn run<S: IsaSimd>(self, _simd: S) {
        let Self { offsets, ranges, bases } = self;
        // Slice 0 always has `base == 0`; start at slice 1.
        for (range, &base) in ranges.iter().zip(bases.iter()).skip(1) {
            if base == 0 {
                continue;
            }
            let add = Simd::<u32, 8>::splat(base);
            let slice = &mut offsets[range.clone()];
            let (chunks, tail) = slice.as_chunks_mut::<8>();
            for chunk in chunks {
                *chunk = (Simd::from_array(*chunk) + add).to_array();
            }
            for v in tail {
                *v += base;
            }
        }
    }
}

/// 8-key L1-blocked SIMD prefix sum over one disjoint key slice `key_range` across all `p` chunks.
struct PrefixSliceTask<'a> {
    hists_base: *mut u32,
    stride: usize,
    p: usize,
    key_range: Range<usize>,
    starts: &'a mut AcVec<u32>,
}

impl SimdTask for PrefixSliceTask<'_> {
    type Output = KernelResult<u32>;

    #[inline(always)]
    fn run<S: IsaSimd>(self, _simd: S) -> KernelResult<u32> {
        let Self { hists_base, stride, p, key_range, starts } = self;
        let zero = Simd::<u32, 8>::splat(0);
        let mut cursor = 0u32;
        let mut key = key_range.start;
        let end = key_range.end;
        while key + 8 <= end {
            let mut total = zero;
            for c in 0..p {
                // SAFETY: caller guarantees `key + 8 <= stride`, `p * stride <= hists.len()`, and
                // this task owns columns `key_range` across all rows `0..p` exclusively.
                let slice =
                    unsafe { std::slice::from_raw_parts(hists_base.add(c * stride + key), 8) };
                total += Simd::<u32, 8>::from_slice(slice);
            }
            let excl = after(total, 0) - total;
            let mut base = excl + Simd::splat(cursor);
            cursor += total.reduce_sum();
            let b_arr = base.to_array();
            if total.simd_ne(zero).all() {
                for s in b_arr {
                    starts.push(s)?;
                }
            } else {
                let t_arr = total.to_array();
                for i in 0..8 {
                    if t_arr[i] > 0 {
                        starts.push(b_arr[i])?;
                    }
                }
            }
            for c in 0..p {
                // SAFETY: same disjoint column ownership as above.
                let slice =
                    unsafe { std::slice::from_raw_parts_mut(hists_base.add(c * stride + key), 8) };
                let cnt = Simd::<u32, 8>::from_slice(slice);
                slice.copy_from_slice(&base.to_array());
                base += cnt;
            }
            key += 8;
        }
        while key < end {
            let start = cursor;
            for c in 0..p {
                // SAFETY: same disjoint column ownership as above.
                let slot = unsafe { &mut *hists_base.add(c * stride + key) };
                let count = *slot;
                *slot = cursor;
                cursor += count;
            }
            if cursor > start {
                starts.push(start)?;
            }
            key += 1;
        }
        Ok(cursor)
    }
}

/// 8-key L1-blocked SIMD prefix sum over `(partition outer, chunk inner)` histograms.
struct PrefixSumTask<'a> {
    hists: &'a mut [u32],
    g: usize,
    stride: usize,
    p: usize,
    starts: &'a mut AcVec<usize>,
}

impl SimdTask for PrefixSumTask<'_> {
    type Output = KernelResult<u32>;

    #[inline(always)]
    fn run<S: IsaSimd>(self, _simd: S) -> KernelResult<u32> {
        let Self { hists, g, stride, p, starts } = self;
        let zero = Simd::<u32, 8>::splat(0);
        let mut cursor = 0u32;
        let mut key = 0usize;
        while key + 8 <= g {
            let mut total = zero;
            for c in 0..p {
                total += Simd::<u32, 8>::from_slice(&hists[c * stride + key..c * stride + key + 8]);
            }
            let excl = after(total, 0) - total;
            let mut base = excl + Simd::splat(cursor);
            cursor += total.reduce_sum();
            let b_arr = base.to_array();
            if total.simd_ne(zero).all() {
                for s in b_arr {
                    starts.push(s as usize)?;
                }
            } else {
                let t_arr = total.to_array();
                for i in 0..8 {
                    if t_arr[i] > 0 {
                        starts.push(b_arr[i] as usize)?;
                    }
                }
            }
            for c in 0..p {
                let slice = &mut hists[c * stride + key..c * stride + key + 8];
                let cnt = Simd::<u32, 8>::from_slice(slice);
                slice.copy_from_slice(&base.to_array());
                base += cnt;
            }
            key += 8;
        }
        while key < g {
            let start = cursor as usize;
            for c in 0..p {
                let slot = &mut hists[c * stride + key];
                let count = *slot;
                *slot = cursor;
                cursor += count;
            }
            if cursor as usize > start {
                starts.push(start)?;
            }
            key += 1;
        }
        Ok(cursor)
    }
}

#[cfg(test)]
pub(crate) fn prefix_sum_with_tier(
    tier: Tier,
    hists: &mut [u32],
    g: usize,
    p: usize,
    starts: &mut AcVec<usize>,
) -> KernelResult<u32> {
    dispatch(tier, PrefixSumTask { hists, g, stride: g, p, starts })
}

#[cfg(test)]
pub(crate) fn prefix_slice_with_tier(
    tier: Tier,
    hists: &mut [u32],
    g: usize,
    p: usize,
    key_range: Range<usize>,
    starts: &mut AcVec<u32>,
) -> KernelResult<u32> {
    assert!(key_range.end <= g && p * g <= hists.len());
    dispatch(
        tier,
        PrefixSliceTask {
            hists_base: hists.as_mut_ptr(),
            stride: g,
            p,
            key_range,
            starts,
        },
    )
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::allocator::TestAllocatorState;
    use crate::kernel::simd::Isa;

    #[test]
    fn prefix_slice_matches_full_prefix_sum_across_tiers() {
        let tas = TestAllocatorState::new();
        let alloc = tas.allocator();
        let g = 103usize;
        let p = 5usize;
        let mut orig = vec![0u32; p * g];
        for c in 0..p {
            for k in 0..g {
                // Include zero-count keys (every 7th key) to verify empty-partition skipping.
                orig[c * g + k] = if k % 7 == 0 {
                    0
                } else {
                    ((c * 13 + k * 5) % 11) as u32
                };
            }
        }
        for &isa in Isa::ALL {
            let Ok(tier) = Tier::new(isa) else {
                continue;
            };
            let mut expected = orig.clone();
            let mut exp_starts = AcVec::new_in(alloc.clone());
            let exp_total =
                prefix_sum_with_tier(tier, &mut expected, g, p, &mut exp_starts).unwrap();

            let mut actual = orig.clone();
            let ranges = [0..32, 32..64, 64..96, 96..g];
            let mut slice_totals = Vec::new();
            let mut slice_starts = Vec::new();
            for range in ranges.iter().cloned() {
                let mut starts = AcVec::new_in(alloc.clone());
                let total =
                    prefix_slice_with_tier(tier, &mut actual, g, p, range, &mut starts).unwrap();
                slice_totals.push(total);
                slice_starts.push(starts);
            }
            let mut bases = Vec::new();
            let mut running = 0u32;
            for &t in &slice_totals {
                bases.push(running);
                running += t;
            }
            assert_eq!(running, exp_total, "tier {tier:?}");
            let mut combined_starts = Vec::new();
            for (&base, starts) in bases.iter().zip(slice_starts.iter()) {
                for &s in starts.iter() {
                    combined_starts.push((base + s) as usize);
                }
            }
            for c in 0..p {
                let row = &mut actual[c * g..c * g + g];
                dispatch(
                    tier,
                    AddSliceBasesTask { offsets: row, ranges: &ranges, bases: &bases },
                );
            }
            assert_eq!(actual, expected, "tier {tier:?}");
            assert_eq!(combined_starts, &exp_starts[..], "tier {tier:?}");
        }
        drop(alloc);
        assert_eq!(tas.rss_mem_used(), 0);
    }

    #[test]
    fn dense_direct_simd_remap_and_identity_cover_sentinels_and_extremes() {
        let tas = TestAllocatorState::new();
        let alloc = tas.allocator();

        // Word32 with i32::MIN sentinel and min = i32::MIN + 1 (wrapping_sub edge case).
        let keys_i32: Vec<i32> = [
            i32::MIN + 1,
            i32::MIN + 2,
            i32::MIN,
            i32::MIN + 15,
            i32::MIN + 1,
            i32::MIN + 8,
            i32::MIN,
            i32::MIN + 3,
            i32::MIN + 10,
            i32::MIN,
            i32::MIN + 4,
        ]
        .to_vec();
        // Test both tightly packed stride-4 and real KeyMap stride-8 (`KeyShape::layout()`) Word32 rows.
        let mut arr32_s4 = RowArray::new(4, &alloc).unwrap();
        let mut arr32_s8 = RowArray::new(8, &alloc).unwrap();
        for (i, &k) in keys_i32.iter().enumerate() {
            arr32_s4.extend(1).unwrap();
            let row4 = arr32_s4.row(i);
            unsafe { (row4 as *mut i32).write_unaligned(k) };
            arr32_s8.extend(1).unwrap();
            let row8 = arr32_s8.row(i);
            // Put distinct non-zero garbage in the upper 4 bytes to prove SIMD only reads the low i32.
            unsafe {
                (row8 as *mut u64).write_unaligned(((k as u32) as u64) | (0xdead_beef_u64 << 32));
            }
        }
        for &isa in Isa::ALL {
            let Ok(tier) = Tier::new(isa) else {
                continue;
            };
            for (label, arr32) in [("stride4", &arr32_s4), ("stride8", &arr32_s8)] {
                let mut dst = vec![0u32; keys_i32.len()];
                unsafe {
                    fill_dense_direct_remap(
                        KeyForm::Word32,
                        arr32,
                        i32::MIN as i64 + 1,
                        i32::MIN as i64,
                        16,
                        &mut dst,
                        tier,
                    );
                }
                let expected: Vec<u32> = keys_i32
                    .iter()
                    .map(|&k| {
                        if k == i32::MIN {
                            16
                        } else {
                            k.wrapping_sub(i32::MIN + 1) as u32
                        }
                    })
                    .collect();
                assert_eq!(dst, expected, "Word32 {label} sentinel tier {tier:?}");

                // Packed SHORT+SHORT Word32 where sentinel is i64::MIN (i32::MIN is a real key).
                let mut dst_nosent = vec![0u32; keys_i32.len()];
                unsafe {
                    fill_dense_direct_remap(
                        KeyForm::Word32,
                        arr32,
                        i32::MIN as i64,
                        i64::MIN,
                        99,
                        &mut dst_nosent,
                        tier,
                    );
                }
                let expected_nosent: Vec<u32> = keys_i32
                    .iter()
                    .map(|&k| k.wrapping_sub(i32::MIN) as u32)
                    .collect();
                assert_eq!(
                    dst_nosent, expected_nosent,
                    "Word32 {label} no-sentinel tier {tier:?}"
                );
            }
        }

        // Word64 with i64::MIN sentinel and min = i64::MIN + 1.
        let keys_i64: Vec<i64> = vec![
            i64::MIN + 1,
            i64::MIN,
            i64::MIN + 50,
            i64::MIN + 2,
            i64::MIN,
            i64::MIN + 100,
            i64::MIN + 1,
            i64::MIN + 3,
            i64::MIN + 7,
        ];
        let mut arr64 = RowArray::new(8, &alloc).unwrap();
        for (i, &k) in keys_i64.iter().enumerate() {
            arr64.extend(1).unwrap();
            let row = arr64.row(i);
            unsafe { (row as *mut i64).write_unaligned(k) };
        }
        for &isa in Isa::ALL {
            let Ok(tier) = Tier::new(isa) else {
                continue;
            };
            let mut dst = vec![0u32; keys_i64.len()];
            unsafe {
                fill_dense_direct_remap(
                    KeyForm::Word64,
                    &arr64,
                    i64::MIN + 1,
                    i64::MIN,
                    101,
                    &mut dst,
                    tier,
                );
            }
            let expected: Vec<u32> = keys_i64
                .iter()
                .map(|&k| {
                    if k == i64::MIN {
                        101
                    } else {
                        k.wrapping_sub(i64::MIN + 1) as u32
                    }
                })
                .collect();
            assert_eq!(dst, expected, "Word64 sentinel tier {tier:?}");
        }

        // Verify SIMD `is_identity_remap` for lengths 0..=19 and mismatches at each position.
        for &isa in Isa::ALL {
            let Ok(tier) = Tier::new(isa) else {
                continue;
            };
            for len in 0..=19 {
                let mut v: Vec<u32> = (0..len as u32).collect();
                assert!(is_identity_remap(tier, &v), "len {len} tier {tier:?}");
                for bad in 0..len {
                    v[bad] = bad as u32 ^ 1;
                    assert!(
                        !is_identity_remap(tier, &v),
                        "len {len} bad {bad} tier {tier:?}"
                    );
                    v[bad] = bad as u32;
                }
            }
        }

        drop((arr32_s4, arr32_s8, arr64, alloc));
        assert_eq!(tas.rss_mem_used(), 0);
    }

    #[test]
    fn parallel_unify_dense_direct_bitset_and_hash_radix_match_oracle() {
        use crate::kernel::expr::input::{layout, ColumnDesc};
        use crate::kernel::expr::types::SqlType;
        use crate::kernel::progress::Progress;
        use crate::kernel::row_store::RowBatch;
        use crate::kernel::sort::keys::KeyDesc;
        use crate::kernel::window::create::Family;
        use crate::kernel::window::frame::{Bound, Exclusion, Frame};
        use crate::kernel::window::operator::collect::{WindowDriver, WindowInput};
        use crate::kernel::window::operator::execution::{WindowExecution, WindowReader};
        use crate::kernel::window::operator::spec::{CallOver, Kept, Order, WindowSpec};
        use std::collections::HashMap;
        use std::sync::Arc;

        fn run_i64_case(keys: &[i64], key_ty: SqlType, num_drivers: usize) {
            let tas = TestAllocatorState::new();
            let alloc = tas.allocator();
            let n = keys.len();
            let ts: Vec<i64> = (0..n as i64).map(|i| i * 10).collect();
            let vals: Vec<f64> = (0..n).map(|i| ((i % 97) as f64) + 0.5).collect();
            let keys_i32: Vec<i32> = keys.iter().map(|&k| k as i32).collect();

            let order_keys = [KeyDesc {
                column: 1,
                ty: SqlType::TIMESTAMP_MICRO.code(),
                flags: 0,
                symbol_count: 0,
            }];
            let spec = Arc::try_new_in(
                WindowSpec::new(
                    &[(0, key_ty)],
                    &[
                        Kept { column: 0, ty: key_ty, is_output: true },
                        Kept {
                            column: 1,
                            ty: SqlType::TIMESTAMP_MICRO,
                            is_output: false,
                        },
                        Kept { column: 2, ty: SqlType::DOUBLE, is_output: false },
                    ],
                    &[Order {
                        keys: &order_keys,
                        delivered_keys: 1,
                        has_exact_peers: false,
                    }],
                    &[CallOver {
                        family: Family::Sum,
                        args: &[2],
                        result: SqlType::DOUBLE,
                        frame: Frame::rows(
                            Bound::UNBOUNDED_PRECEDING,
                            Bound::following(3),
                            Exclusion::NoOthers,
                        )
                        .unwrap(),
                        is_ignoring_nulls: false,
                        params: &[],
                        position: 0,
                        order: 0,
                    }],
                    Some(1),
                    &alloc,
                )
                .unwrap(),
                alloc.clone(),
            )
            .unwrap();

            let exec = WindowExecution::new(Arc::clone(&spec), n as u64, 0, &alloc).unwrap();
            let mut drivers: Vec<_> = (0..num_drivers)
                .map(|_| WindowDriver::new(Arc::clone(&spec), &alloc).unwrap())
                .collect();
            let chunk = 128;
            for (b_idx, lo) in (0..n).step_by(chunk).enumerate() {
                let hi = (lo + chunk).min(n);
                let len = hi - lo;
                let key_desc = if key_ty == SqlType::INT {
                    ColumnDesc {
                        layout: layout::FIXED,
                        ty: SqlType::INT.code(),
                        data: keys_i32[lo..hi].as_ptr() as u64,
                        data_size: (len * 4) as u64,
                        identity_step: 1,
                        ..ColumnDesc::default()
                    }
                } else {
                    ColumnDesc {
                        layout: layout::FIXED,
                        ty: SqlType::LONG.code(),
                        data: keys[lo..hi].as_ptr() as u64,
                        data_size: (len * 8) as u64,
                        identity_step: 1,
                        ..ColumnDesc::default()
                    }
                };
                let ts_desc = ColumnDesc {
                    layout: layout::FIXED,
                    ty: SqlType::TIMESTAMP_MICRO.code(),
                    data: ts[lo..hi].as_ptr() as u64,
                    data_size: (len * 8) as u64,
                    identity_step: 1,
                    ..ColumnDesc::default()
                };
                let val_desc = ColumnDesc {
                    layout: layout::FIXED,
                    ty: SqlType::DOUBLE.code(),
                    data: vals[lo..hi].as_ptr() as u64,
                    data_size: (len * 8) as u64,
                    identity_step: 1,
                    ..ColumnDesc::default()
                };
                let descs = [key_desc, ts_desc, val_desc];
                unsafe {
                    drivers[b_idx % num_drivers]
                        .push(
                            &exec,
                            &WindowInput {
                                columns: &descs,
                                rows: len,
                                first_token: lo as u64,
                                lasting: &[0; 3],
                                owners: &[],
                            },
                        )
                        .unwrap();
                }
            }
            for d in &mut drivers {
                exec.finish(d).unwrap();
            }
            let syms = [0u64; 3];
            loop {
                let tasks = unsafe { exec.next_round(&syms) }.unwrap();
                if tasks == 0 {
                    break;
                }
                let next = AtomicUsize::new(0);
                std::thread::scope(|s| {
                    let exec_ref = &exec;
                    let next_ref = &next;
                    for d in &mut drivers {
                        s.spawn(move || loop {
                            let t = next_ref.fetch_add(1, Relaxed);
                            if t >= tasks {
                                break;
                            }
                            unsafe { exec_ref.run(d, t) }.unwrap();
                        });
                    }
                });
            }

            let mut reader = WindowReader::new(Arc::clone(&spec), &[0, 3], &alloc).unwrap();
            let mut batch = RowBatch::new(&alloc);
            let mut got = Vec::with_capacity(n);
            for part in 0..exec.parts().unwrap() {
                reader.begin(&exec, part).unwrap();
                loop {
                    let prog = reader.next(&exec, &mut batch).unwrap();
                    let col = &batch.columns()[1];
                    let slice =
                        unsafe { std::slice::from_raw_parts(col.data as *const f64, batch.rows()) };
                    got.extend_from_slice(slice);
                    if prog != Progress::HasOutput {
                        break;
                    }
                }
            }
            assert_eq!(got.len(), n);

            let mut by_key: HashMap<i64, Vec<usize>> = HashMap::new();
            for (r, &k) in keys.iter().enumerate() {
                by_key.entry(k).or_default().push(r);
            }
            for rows in by_key.values() {
                let mut prefix = 0.0f64;
                let mut psums = Vec::with_capacity(rows.len());
                for &r in rows {
                    prefix += vals[r];
                    psums.push(prefix);
                }
                for (pos, &r) in rows.iter().enumerate() {
                    let hi = (pos + 3).min(rows.len() - 1);
                    let exp = psums[hi];
                    assert!(
                        (got[r] - exp).abs() <= 1e-9 * exp.abs().max(1.0),
                        "row {r} got {} exp {exp}",
                        got[r]
                    );
                }
            }
            drop((batch, reader, drivers, exec, spec, alloc));
            assert_eq!(tas.rss_mem_used(), 0);
        }

        // 1. DenseDirect (500 contiguous INT keys + NULL sentinel, 4 drivers > SERIAL_UNIFY_KEYS).
        let dense_keys: Vec<i64> = (0..4_000)
            .map(|i| {
                if i % 41 == 0 {
                    i32::MIN as i64
                } else {
                    (i % 500) as i64 - 250
                }
            })
            .collect();
        run_i64_case(&dense_keys, SqlType::INT, 4);

        // 2. DenseBitset (sparse INT keys spanning 200_000 with 400 distinct values + NULL).
        let sparse_keys: Vec<i64> = (0..4_000)
            .map(|i| {
                if i % 37 == 0 {
                    i32::MIN as i64
                } else {
                    ((i % 400) as i64) * 500
                }
            })
            .collect();
        run_i64_case(&sparse_keys, SqlType::INT, 4);

        // 3. HashRadix (wide 64-bit LONG keys exceeding DENSE_COMPACT_MAX + i64::MIN sentinel).
        let wide_longs: Vec<i64> = (0..4_000)
            .map(|i| {
                if i % 29 == 0 {
                    i64::MIN
                } else {
                    ((i % 450) as i64).wrapping_mul(1_000_000_007)
                }
            })
            .collect();
        run_i64_case(&wide_longs, SqlType::LONG, 4);
    }
}
