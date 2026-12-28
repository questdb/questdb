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
//! 4-byte local ID per row instead of materializing a row store. After all drivers finish, this
//! module merges driver-local keys into global IDs, runs a parallel per-chunk histogram, computes
//! prefix sums preserving exact global input order (`first_token`), and scatters only the read
//! argument columns into a dense columnar [`Table`] alongside a 4-byte `places` map. Window
//! functions then evaluate directly on `Order::Same`, and the reader gathers results by `places`.

use crate::allocator::{AcVec, QdbAllocator};
use crate::kernel::error::{KernelError, KernelResult};
use crate::kernel::key_columns::StoredKeys;
use crate::kernel::key_map::KeyMap;
use crate::kernel::simd::{dispatch, Simd as IsaSimd, SimdTask, Tier};
use crate::kernel::window::marks::Marks;
use crate::kernel::window::memory::{with_width, Shared};
use crate::kernel::window::operator::batches::Batches;
use crate::kernel::window::operator::collect::{Collected, MAX_COUNTED_KEYS};
use crate::kernel::window::operator::columns::{Column, Scattered, Table};
use crate::kernel::window::operator::spec::WindowSpec;
use crate::kernel::window::sums::after;
use crate::kernel::window::tasks_of;
use crate::kernel::BATCH_ROWS;
use std::ops::Range;
use std::simd::cmp::SimdPartialEq;
use std::simd::num::SimdUint;
use std::simd::Simd;

/// Maximum memory budget for per-chunk histograms (16 MiB).
const HIST_BUDGET_CAP: usize = 16 << 20;
/// Sub-chunk size during scatter so `local_places` stays hot in L1 cache (8 KiB).
const SCATTER_CHUNK: usize = 2048;

/// Outcome of attempting counted-mode grouping across finished drivers.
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

/// Parallel counting-sort state between driver completion and window evaluation.
pub(super) struct Counted {
    rows: usize,
    keys: usize,
    chunks: usize,
    /// By driver: mapping from driver-local key ID to global key ID, or `None` when identity.
    remaps: AcVec<Option<AcVec<u32>>>,
    /// Per-chunk histograms before prefix sum; per-chunk disjoint write cursors after (`chunks * keys`).
    hists: Shared<u32>,
    /// By global input row index: sorted destination position in `Table` (`rows` entries).
    places: Shared<u32>,
}

impl Counted {
    /// Attempts to merge driver-local keys into a counted plan. On any non-spill plan, releases
    /// driver `local_keys` and `key_texts` immediately before returning.
    ///
    /// # Safety
    /// Lasting key texts referenced by `collected` remain readable for the duration of this call.
    pub unsafe fn plan(
        spec: &WindowSpec,
        collected: &mut [Collected],
        workers: usize,
        tier: Tier,
        allocator: &QdbAllocator,
    ) -> KernelResult<CountedPlan> {
        if !spec.is_counted_eligible || !collected.iter().all(|own| own.is_counted) {
            return Ok(CountedPlan::Spill);
        }
        let total_rows: usize = collected.iter().map(|own| own.rows).sum();
        if total_rows == 0 {
            release_local_keys(collected);
            return Ok(CountedPlan::Empty);
        }
        if total_rows > u32::MAX as usize {
            return Ok(CountedPlan::Spill);
        }
        let Some(own_keys) = &spec.keys else {
            return Ok(CountedPlan::Spill);
        };
        let non_empty: usize = collected.iter().filter(|own| own.rows > 0).count();
        let mut remaps = AcVec::with_capacity_in(collected.len(), allocator.clone())?;
        let global_keys: usize;
        if non_empty <= 1 {
            let mut count = 0usize;
            for own in collected.iter() {
                if let Some(lk) = &own.local_keys {
                    if own.rows > 0 {
                        count = lk.len();
                    }
                }
                if let Err(err) = remaps.push(None).map_err(KernelError::from) {
                    if err.is_out_of_memory() {
                        return Ok(CountedPlan::Spill);
                    }
                    return Err(err);
                }
            }
            global_keys = count;
        } else {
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
            for own in collected.iter() {
                if own.rows == 0 {
                    if let Err(err) = remaps.push(None).map_err(KernelError::from) {
                        if err.is_out_of_memory() {
                            return Ok(CountedPlan::Spill);
                        }
                        return Err(err);
                    }
                    continue;
                }
                let Some(lk) = &own.local_keys else {
                    return Ok(CountedPlan::Spill);
                };
                let mut remap = AcVec::new_in(allocator.clone());
                if let Err(err) = remap.resize(lk.len(), 0u32).map_err(KernelError::from) {
                    if err.is_out_of_memory() {
                        return Ok(CountedPlan::Spill);
                    }
                    return Err(err);
                }
                for (chunk_idx, dst) in remap.chunks_mut(BATCH_ROWS).enumerate() {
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
                let is_identity = is_identity_remap(&remap);
                if let Err(err) = remaps
                    .push((!is_identity).then_some(remap))
                    .map_err(KernelError::from)
                {
                    if err.is_out_of_memory() {
                        return Ok(CountedPlan::Spill);
                    }
                    return Err(err);
                }
            }
            global_keys = global_map.len();
            drop(global_map);
        }

        if global_keys == 0 || global_keys > MAX_COUNTED_KEYS {
            return Ok(CountedPlan::Spill);
        }

        if global_keys == 1 {
            release_local_keys(collected);
            return Ok(CountedPlan::SinglePartition);
        }

        let max_chunks = (workers * 2).min(tasks_of(total_rows)).max(1);
        let hist_budget = allocator.free_share(8).min(HIST_BUDGET_CAP);
        let bytes_per_chunk = global_keys * size_of::<u32>();
        let chunks = (hist_budget / bytes_per_chunk).min(max_chunks);
        if chunks == 0 {
            return Ok(CountedPlan::Spill);
        }

        // Release driver-local key storage before allocating counting-sort buffers so peak memory
        // stays minimal; wait until after checking `chunks > 0` so a spill still sees `local_keys`.
        let Ok(hists) = Shared::new(chunks * global_keys, allocator) else {
            return Ok(CountedPlan::Spill);
        };
        let Ok(places) = Shared::new(total_rows, allocator) else {
            return Ok(CountedPlan::Spill);
        };
        release_local_keys(collected);

        Ok(CountedPlan::Sort(Self {
            rows: total_rows,
            keys: global_keys,
            chunks,
            remaps,
            hists,
            places,
        }))
    }

    pub fn chunks(&self) -> usize {
        self.chunks
    }

    #[inline(always)]
    fn chunk_range(&self, chunk: usize) -> Range<usize> {
        let start = chunk * self.rows / self.chunks;
        let end = (chunk + 1) * self.rows / self.chunks;
        start..end
    }

    /// Builds the partition histogram for `chunk`.
    ///
    /// # Safety
    /// No other call runs `chunk`; all batches in `batches` hold counted local key numbers.
    pub unsafe fn count_hist(&self, batches: &Batches, chunk: usize) -> KernelResult<()> {
        let g = self.keys;
        // SAFETY: chunks own disjoint histogram slices in `self.hists`.
        let hist = unsafe { self.hists.write(chunk * g..(chunk + 1) * g) }?;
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
                if let Some(remap) = &self.remaps[placed.driver] {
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
                if let Some(remap) = &self.remaps[placed.driver] {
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
            if let Some(remap) = &self.remaps[placed.driver] {
                for &n in nums {
                    hist[remap[n as usize] as usize] += 1;
                }
            } else {
                for &n in nums {
                    hist[n as usize] += 1;
                }
            }
        }
        Ok(())
    }

    /// Computes global prefix sums over `(partition outer, chunk inner)` to preserve exact input
    /// order within each partition and returns the partition start [`Marks`].
    ///
    /// # Safety
    /// All [`Counted::count_hist`] tasks have finished and no other thread accesses `hists`.
    pub unsafe fn prefix_sum(
        &mut self,
        tier: Tier,
        allocator: &QdbAllocator,
    ) -> KernelResult<Marks> {
        let (g, p) = (self.keys, self.chunks);
        // SAFETY: exclusive access between `CountHist` and `CountScatter`.
        let hists = unsafe { self.hists.write(0..p * g) }?;
        let mut starts = AcVec::with_capacity_in(g, allocator.clone())?;
        let cursor = dispatch(tier, PrefixSumTask { hists, g, p, starts: &mut starts })?;
        if cursor as usize != self.rows {
            return Err(KernelError::invalid(
                "counted histogram total disagrees with row count",
            ));
        }
        Marks::of(self.rows, starts.iter().copied(), allocator)
    }

    /// Computes `places` and scatters all read kept columns of `chunk` into `table`.
    ///
    /// # Safety
    /// [`Counted::prefix_sum`] finished; no other call runs `chunk`; nobody reads `table` yet.
    pub unsafe fn scatter(
        &self,
        batches: &Batches,
        table: &Table,
        chunk: usize,
        allocator: &QdbAllocator,
    ) -> KernelResult<()> {
        let g = self.keys;
        // SAFETY: `hists` is read-only during `CountScatter`.
        let init = unsafe { self.hists.read() }
            .get(chunk * g..(chunk + 1) * g)
            .ok_or_else(|| KernelError::invalid("counted scatter chunk out of bounds"))?;
        let mut stack_off = [0u32; 256];
        let mut heap_off;
        let offsets: &mut [u32] = if g <= stack_off.len() {
            stack_off[..g].copy_from_slice(init);
            &mut stack_off[..g]
        } else {
            heap_off = AcVec::with_capacity_in(g, allocator.clone())?;
            heap_off.extend_from_slice(init)?;
            &mut heap_off
        };

        let scattered = table.scattered();
        let mut local_places = [0u32; SCATTER_CHUNK];
        let range = self.chunk_range(chunk);
        for (placed, own) in batches.of(range) {
            // SAFETY: counted batches hold valid local numbers.
            let all_nums = unsafe { placed.batch.numbers() };
            let remap = self.remaps[placed.driver].as_deref();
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
        Ok(())
    }

    /// Consumes `self`, releasing histogram and remap buffers immediately while returning the
    /// final `places` array for failure mapping and result gathering.
    pub fn into_places(self) -> Shared<u32> {
        self.places
    }
}

fn release_local_keys(collected: &mut [Collected]) {
    for own in collected.iter_mut() {
        own.local_keys = None;
        own.key_texts = None;
    }
}

/// Checks whether `remap[i] == i` for every index using 8-lane SIMD comparisons.
#[inline(always)]
fn is_identity_remap(remap: &[u32]) -> bool {
    let (chunks, tail) = remap.as_chunks::<8>();
    let mut expected = Simd::<u32, 8>::from_array([0, 1, 2, 3, 4, 5, 6, 7]);
    let step = Simd::<u32, 8>::splat(8);
    for chunk in chunks {
        if !Simd::from_array(*chunk).simd_eq(expected).all() {
            return false;
        }
        expected += step;
    }
    let base = 8 * chunks.len();
    tail.iter()
        .enumerate()
        .all(|(i, &g)| g == (base + i) as u32)
}

/// 8-key L1-blocked SIMD prefix sum over `(partition outer, chunk inner)` histograms.
struct PrefixSumTask<'a> {
    hists: &'a mut [u32],
    g: usize,
    p: usize,
    starts: &'a mut AcVec<usize>,
}

impl SimdTask for PrefixSumTask<'_> {
    type Output = KernelResult<u32>;

    #[inline(always)]
    fn run<S: IsaSimd>(self, _simd: S) -> KernelResult<u32> {
        let Self { hists, g, p, starts } = self;
        let zero = Simd::<u32, 8>::splat(0);
        let mut cursor = 0u32;
        let mut key = 0usize;
        while key + 8 <= g {
            let mut total = zero;
            for c in 0..p {
                total += Simd::<u32, 8>::from_slice(&hists[c * g + key..c * g + key + 8]);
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
                let slice = &mut hists[c * g + key..c * g + key + 8];
                let cnt = Simd::<u32, 8>::from_slice(slice);
                slice.copy_from_slice(&base.to_array());
                base += cnt;
            }
            key += 8;
        }
        while key < g {
            let start = cursor as usize;
            for c in 0..p {
                let slot = &mut hists[c * g + key];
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
    dispatch(tier, PrefixSumTask { hists, g, p, starts })
}
