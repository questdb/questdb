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

//! Parallel range-sliced direct merge for dense integer/symbol `KeyMap` arrays.
//!
//! When all non-empty drivers stayed in dense [`ArrayView`] tables with fixed-size
//! non-growing aggregates, partitioning the union integer key domain into disjoint
//! L1/L2-sized slices lets every worker merge its key range directly by dense index:
//!
//! - Zero hashing, zero `Step::Spread`, zero `Lines` hash tables.
//! - Each slice produces a disjoint contiguous [`StoredGroups`] partition (or feeds a
//!   fused streaming consumer in parallel), eliminating single-threaded compaction.
//! - Pure integer/count additive states (`spec.is_all_u64_add_merge`) run entirely inside
//!   one [`SimdTask`] with SIMD presence bitmasks, SIMD key emission, contiguous `u64x8`
//!   vector addition for sequential ticket runs, and 32-ahead prefetched SIMD `u64x2`/`u64x4`
//!   gather-add for random ticket orders.

use crate::allocator::{AcVec, QdbAllocator};
use crate::kernel::agg::heap::Heap;
use crate::kernel::error::KernelResult;
use crate::kernel::group::spec::GroupSpec;
use crate::kernel::group::table::{merge_fixed_states, StoredGroups};
use crate::kernel::key_columns::KeyForm;
use crate::kernel::key_map::ArrayView;
use crate::kernel::prefetch::prefetch_read;
use crate::kernel::row_store::{copy_row, RowArray};
use crate::kernel::simd::{dispatch, Simd, SimdTask, Tier, CHUNK};
use std::ptr;
use std::simd::cmp::SimdPartialEq;
use std::simd::{u32x16, u64x2, u64x4, u64x8};

/// Minimum dense key slots per parallel slice (fits 8 KiB of `u32` tickets in L1d).
const MIN_ARRAY_SLICE_KEYS: usize = 2_048;
/// Maximum dense key slots per parallel slice (64 x 64-key blocks -> 512 B stack bitmask,
/// 32..96 KiB output states in L2, and 64+ tasks on 250K keys for clean 8T work-stealing).
pub(super) const MAX_ARRAY_SLICE_KEYS: usize = 4_096;
/// Number of 64-key presence bitmask words covering [`MAX_ARRAY_SLICE_KEYS`].
const MASK_WORDS: usize = MAX_ARRAY_SLICE_KEYS / 64;
/// Hard ceiling on total covered dense slots across all merged intervals (16M slots).
const MAX_COVERED_SLOTS: usize = 16 << 20;
/// Maximum stack-resident active drivers before spilling to an [`AcVec`].
const MAX_STACK_DRIVERS: usize = 32;
/// Software prefetch lookahead (in keys) for random-order state gathers across a full L1d tile.
const PREFETCH_AHEAD: usize = 32;
/// Maximum 64-key blocks per driver-major L1d tile (`16 * 64 = 1,024` keys -> 8..24 KiB in L1d).
const MAX_TILE_BLOCKS: usize = 16;

/// Read-only view of one non-empty driver's dense `Array` table and state buffer.
#[derive(Copy, Clone)]
pub(super) struct ArrayDriverView<'a> {
    pub view: ArrayView<'a>,
    pub states_base: u64,
    pub state_stride: usize,
}

/// Disjoint dense key-domain slice assigned to one parallel merge task.
#[derive(Copy, Clone, Debug, PartialEq, Eq)]
pub(super) struct ArraySliceSpec {
    /// First signed integer key in this slice (unused when `slice_len == 0`).
    pub slice_start: i64,
    /// Number of consecutive integer keys in `[slice_start, slice_start + slice_len)`.
    /// Always `<= MAX_ARRAY_SLICE_KEYS`.
    pub slice_len: usize,
    /// Whether this slice is responsible for merging the NULL (`sentinel`) key if present.
    pub include_sentinel: bool,
}

/// Overlap descriptor of one driver's dense ticket array against a single slice.
#[derive(Copy, Clone)]
struct ActiveDriver {
    /// Pointer to `view.tickets[drv_off]`, valid for `slice_end - slice_start` elements.
    tickets_ptr: *const u32,
    states_base: u64,
    /// Offset in `0..slice_len` where this driver's overlap starts.
    slice_start: usize,
    /// Offset in `0..=slice_len` where this driver's overlap ends (exclusive).
    slice_end: usize,
}

/// Plans disjoint [`ArraySliceSpec`] tasks covering the union of all drivers' dense key
/// ranges (plus the NULL sentinel key if any driver holds one).
///
/// Returns `Ok(None)` when the union range is too sparse or exceeds [`MAX_COVERED_SLOTS`],
/// allowing the caller to fall back cleanly to `MergeTables` or `Spread`.
pub(super) fn plan_array_slices(
    views: &[ArrayView<'_>],
    drivers: usize,
    largest_groups: usize,
    allocator: &QdbAllocator,
) -> KernelResult<Option<(AcVec<ArraySliceSpec>, usize)>> {
    let mut intervals = AcVec::<(i128, i128)>::with_capacity_in(views.len(), allocator.clone())?;
    let mut has_any_sentinel = false;
    for view in views {
        if view.sentinel_ticket != 0 {
            has_any_sentinel = true;
        }
        if !view.tickets.is_empty() {
            let start = view.first as i128;
            let end = start + view.tickets.len() as i128;
            intervals.push((start, end))?;
        }
    }
    if intervals.is_empty() {
        if !has_any_sentinel {
            return Ok(None);
        }
        let mut slices = AcVec::with_capacity_in(1, allocator.clone())?;
        slices.push(ArraySliceSpec {
            slice_start: 0,
            slice_len: 0,
            include_sentinel: true,
        })?;
        return Ok(Some((slices, 1)));
    }

    // Sort and coalesce overlapping/adjacent intervals so disjoint driver ranges never scan gaps.
    intervals.sort_unstable_by_key(|&(start, _)| start);
    let mut merged = AcVec::<(i128, i128)>::with_capacity_in(intervals.len(), allocator.clone())?;
    for (start, end) in intervals.iter().copied() {
        if let Some(last) = merged.last_mut() {
            if start <= last.1 {
                if end > last.1 {
                    last.1 = end;
                }
                continue;
            }
        }
        merged.push((start, end))?;
    }

    let mut total_covered: usize = 0;
    for &(start, end) in merged.iter() {
        let len = (end - start) as u128;
        if len > MAX_COVERED_SLOTS as u128 {
            return Ok(None);
        }
        total_covered = total_covered.saturating_add(len as usize);
        if total_covered > MAX_COVERED_SLOTS {
            return Ok(None);
        }
    }

    // Density guard: avoid scanning millions of empty slots if drivers have very sparse arrays.
    let max_scan_slots = largest_groups.saturating_mul(16).max(1 << 16);
    if total_covered > max_scan_slots {
        return Ok(None);
    }

    let target_slices = drivers.saturating_mul(4).max(4);
    let slice_keys = total_covered
        .div_ceil(target_slices)
        .clamp(MIN_ARRAY_SLICE_KEYS, MAX_ARRAY_SLICE_KEYS)
        .next_multiple_of(64)
        .min(MAX_ARRAY_SLICE_KEYS);

    let est_slices = total_covered.div_ceil(slice_keys) + merged.len();
    let mut slices = AcVec::with_capacity_in(est_slices, allocator.clone())?;
    let mut sentinel_assigned = false;
    for &(start, end) in merged.iter() {
        let mut cur = start;
        while cur < end {
            let rem = (end - cur) as usize;
            let len = rem.min(slice_keys);
            let include_sentinel = has_any_sentinel && !sentinel_assigned;
            if include_sentinel {
                sentinel_assigned = true;
            }
            debug_assert!(cur >= i64::MIN as i128 && cur <= i64::MAX as i128);
            slices.push(ArraySliceSpec {
                slice_start: cur as i64,
                slice_len: len,
                include_sentinel,
            })?;
            cur += len as i128;
        }
    }
    Ok(Some((slices, total_covered)))
}

/// Counts distinct live keys in `slice` across `drivers` with zero allocations.
pub(super) fn count_array_slice(
    drivers: &[ArrayDriverView<'_>],
    slice: ArraySliceSpec,
    tier: Tier,
    allocator: &QdbAllocator,
) -> KernelResult<usize> {
    let mut sentinel_present = false;
    if slice.include_sentinel {
        for d in drivers {
            if d.view.sentinel_ticket != 0 {
                sentinel_present = true;
                break;
            }
        }
    }
    if slice.slice_len == 0 {
        return Ok(sentinel_present as usize);
    }
    let mut stack_active = [ActiveDriver {
        tickets_ptr: ptr::null(),
        states_base: 0,
        slice_start: 0,
        slice_end: 0,
    }; MAX_STACK_DRIVERS];
    let mut heap_active = AcVec::new_in(allocator.clone());
    let active = collect_active_drivers(drivers, slice, &mut stack_active, &mut heap_active)?;
    if active.is_empty() {
        return Ok(sentinel_present as usize);
    }
    let mut block_masks = [0u64; MASK_WORDS];
    let live = dispatch(
        tier,
        ScanSliceMasks::<true> {
            active,
            slice_len: slice.slice_len,
            block_masks: &mut block_masks,
        },
    );
    Ok(live + sentinel_present as usize)
}

/// Merges all drivers' dense `Array` states for `slice` into a disjoint contiguous
/// [`StoredGroups`]. Returns `Ok(None)` if zero keys are live in this slice.
///
/// # Safety
/// Every [`ArrayDriverView`] in `drivers` must point to live, immutable ticket arrays and
/// state rows of `spec` for the duration of this call.
pub(super) unsafe fn merge_array_slice(
    spec: &GroupSpec,
    drivers: &[ArrayDriverView<'_>],
    slice: ArraySliceSpec,
    tier: Tier,
    allocator: &QdbAllocator,
) -> KernelResult<Option<StoredGroups>> {
    debug_assert_eq!(spec.key_size(), 8);
    debug_assert!(matches!(spec.form(), KeyForm::Word32 | KeyForm::Word64));
    debug_assert!(!spec.has_growing_aggs);
    for d in drivers {
        debug_assert_eq!(d.state_stride, spec.state_size);
    }

    let is_word32 = spec.form() == KeyForm::Word32;
    let mut sentinel_val: i64 = 0;
    let mut has_sentinel = false;
    if slice.include_sentinel {
        for d in drivers {
            if d.view.sentinel_ticket != 0 {
                sentinel_val = d.view.sentinel;
                has_sentinel = true;
                break;
            }
        }
    }

    let mut stack_active = [ActiveDriver {
        tickets_ptr: ptr::null(),
        states_base: 0,
        slice_start: 0,
        slice_end: 0,
    }; MAX_STACK_DRIVERS];
    let mut heap_active = AcVec::new_in(allocator.clone());
    let active = if slice.slice_len > 0 {
        collect_active_drivers(drivers, slice, &mut stack_active, &mut heap_active)?
    } else {
        &[]
    };

    let mut block_masks = [0u64; MASK_WORDS];
    let live_range = if !active.is_empty() {
        dispatch(
            tier,
            ScanSliceMasks::<false> {
                active,
                slice_len: slice.slice_len,
                block_masks: &mut block_masks,
            },
        )
    } else {
        0
    };
    let total_live = live_range + has_sentinel as usize;
    if total_live == 0 {
        return Ok(None);
    }

    let mut keys = RowArray::new(spec.key_size(), allocator)?;
    let mut states = RowArray::new(spec.state_size, allocator)?;
    keys.extend(total_live)?;
    states.extend(total_live)?;

    let out_keys_ptr = keys.row(0) as *mut u64;
    let out_states_base = if spec.state_size > 0 {
        states.row(0)
    } else {
        0
    };

    if live_range > 0 {
        let num_blocks = slice.slice_len.div_ceil(64);
        if spec.state_size == 0 {
            dispatch(
                tier,
                EmitSliceKeys {
                    slice_start: slice.slice_start,
                    is_word32,
                    block_masks: &block_masks[..num_blocks],
                    out_keys_ptr,
                },
            );
        } else if spec.is_all_u64_add_merge {
            let state_words = spec.state_size / 8;
            macro_rules! dispatch_add {
                ($fw:literal) => {
                    dispatch(
                        tier,
                        MergeU64AddSlice::<$fw> {
                            active,
                            slice_start: slice.slice_start,
                            slice_len: slice.slice_len,
                            is_word32,
                            state_words,
                            block_masks: &block_masks[..num_blocks],
                            out_keys_ptr,
                            out_states_ptr: out_states_base as *mut u64,
                        },
                    )
                };
            }
            match state_words {
                1 => dispatch_add!(1),
                2 => dispatch_add!(2),
                3 => dispatch_add!(3),
                4 => dispatch_add!(4),
                _ => dispatch_add!(0),
            }
        } else {
            dispatch(
                tier,
                EmitSliceKeys {
                    slice_start: slice.slice_start,
                    is_word32,
                    block_masks: &block_masks[..num_blocks],
                    out_keys_ptr,
                },
            );
            // SAFETY: `active` and `out_states_base` are valid for `live_range`.
            unsafe {
                merge_generic_states(
                    spec,
                    tier,
                    active,
                    slice.slice_len,
                    &block_masks[..num_blocks],
                    out_states_base,
                    allocator,
                )?;
            }
        }
    }

    if has_sentinel {
        // SAFETY: `live_range < total_live` so `out_keys_ptr.add(live_range)` and
        // `states.row(live_range)` are valid writable slots.
        unsafe {
            *out_keys_ptr.add(live_range) = encode_key(sentinel_val, is_word32);
            if spec.state_size > 0 {
                let dst = states.row(live_range);
                let mut is_initialized = false;
                if spec.is_all_u64_add_merge {
                    let words = spec.state_size / 8;
                    let dst_u64 = dst as *mut u64;
                    for d in drivers {
                        let ticket = d.view.sentinel_ticket;
                        if ticket == 0 {
                            continue;
                        }
                        let src_u64 = (d.states_base + (ticket - 1) as u64 * d.state_stride as u64)
                            as *const u64;
                        if !is_initialized {
                            ptr::copy_nonoverlapping(src_u64, dst_u64, words);
                            is_initialized = true;
                        } else {
                            for w in 0..words {
                                let cur = dst_u64.add(w).read_unaligned();
                                let add = src_u64.add(w).read_unaligned();
                                dst_u64.add(w).write_unaligned(cur.wrapping_add(add));
                            }
                        }
                    }
                } else {
                    let mut dummy_heap = Heap::new(allocator.clone());
                    for d in drivers {
                        let ticket = d.view.sentinel_ticket;
                        if ticket == 0 {
                            continue;
                        }
                        let src = d.states_base + (ticket - 1) as u64 * d.state_stride as u64;
                        if !is_initialized {
                            copy_row(src, dst, spec.state_size);
                            is_initialized = true;
                        } else {
                            merge_fixed_states(spec, &[dst], &[src], &mut dummy_heap)?;
                        }
                    }
                }
            }
        }
    }

    Ok(Some(StoredGroups { keys, states }))
}

fn collect_active_drivers<'a>(
    drivers: &[ArrayDriverView<'_>],
    slice: ArraySliceSpec,
    stack: &'a mut [ActiveDriver; MAX_STACK_DRIVERS],
    heap: &'a mut AcVec<ActiveDriver>,
) -> KernelResult<&'a [ActiveDriver]> {
    let s_start = slice.slice_start as i128;
    let s_end = s_start + slice.slice_len as i128;
    let mut count = 0usize;
    let mut use_heap = false;
    for d in drivers {
        if d.view.tickets.is_empty() {
            continue;
        }
        let d_start = d.view.first as i128;
        let d_end = d_start + d.view.tickets.len() as i128;
        let ov_start = s_start.max(d_start);
        let ov_end = s_end.min(d_end);
        if ov_start >= ov_end {
            continue;
        }
        let slice_off = (ov_start - s_start) as usize;
        let drv_off = (ov_start - d_start) as usize;
        let ov_len = (ov_end - ov_start) as usize;
        // SAFETY: `drv_off < d.view.tickets.len()` and `drv_off + ov_len <= d.view.tickets.len()`.
        let tickets_ptr = unsafe { d.view.tickets.as_ptr().add(drv_off) };
        let desc = ActiveDriver {
            tickets_ptr,
            states_base: d.states_base,
            slice_start: slice_off,
            slice_end: slice_off + ov_len,
        };
        if !use_heap && count < MAX_STACK_DRIVERS {
            stack[count] = desc;
            count += 1;
        } else {
            if !use_heap {
                heap.reserve(drivers.len())?;
                for &item in &stack[..count] {
                    heap.push(item)?;
                }
                use_heap = true;
            }
            heap.push(desc)?;
        }
    }
    if use_heap {
        Ok(&heap[..])
    } else {
        Ok(&stack[..count])
    }
}

#[inline(always)]
fn encode_key(code: i64, is_word32: bool) -> u64 {
    if is_word32 {
        (code as u32) as u64
    } else {
        code as u64
    }
}

/// Computes the 64-key presence bitmask of `d` for block `[block_base, block_base + block_len)`.
///
/// # Safety
/// `d.tickets_ptr` holds `d.slice_end - d.slice_start` readable `u32` tickets.
#[inline(always)]
unsafe fn driver_block_mask<S: Simd>(
    simd: S,
    d: ActiveDriver,
    block_base: usize,
    block_len: usize,
) -> u64 {
    let block_end = block_base + block_len;
    if block_base >= d.slice_start && block_base + 64 <= d.slice_end {
        // SAFETY: `block_base - d.slice_start + 64 <= d.slice_end - d.slice_start`.
        let blk = unsafe { &*(d.tickets_ptr.add(block_base - d.slice_start) as *const [u32; 64]) };
        let mask = simd.ne_mask_u32_64(blk, 0);
        if block_len == 64 {
            mask
        } else {
            mask & ((1u64 << block_len) - 1)
        }
    } else if block_base < d.slice_end && block_end > d.slice_start {
        let lo = block_base.max(d.slice_start);
        let hi = block_end.min(d.slice_end);
        let mut buf = [0u32; 64];
        let dst_off = lo - block_base;
        let src_off = lo - d.slice_start;
        let len = hi - lo;
        // SAFETY: `src_off + len <= d.slice_end - d.slice_start` and `dst_off + len <= 64`.
        unsafe {
            ptr::copy_nonoverlapping(
                d.tickets_ptr.add(src_off),
                buf.as_mut_ptr().add(dst_off),
                len,
            );
        }
        simd.ne_mask_u32_64(&buf, 0)
    } else {
        0
    }
}

/// Checks in 4 SIMD vector comparisons whether `blk[0..64]` is a contiguous ascending run
/// `base, base + 1, ..., base + 63` with `base > 0`.
#[inline(always)]
fn is_contiguous_tickets_64(blk: &[u32; 64]) -> bool {
    let base = blk[0];
    if base == 0 || blk[63] != base.wrapping_add(63) {
        return false;
    }
    const IOTA16: u32x16 =
        u32x16::from_array([0, 1, 2, 3, 4, 5, 6, 7, 8, 9, 10, 11, 12, 13, 14, 15]);
    let b0 = u32x16::splat(base) + IOTA16;
    let b1 = u32x16::splat(base.wrapping_add(16)) + IOTA16;
    let b2 = u32x16::splat(base.wrapping_add(32)) + IOTA16;
    let b3 = u32x16::splat(base.wrapping_add(48)) + IOTA16;
    let chunks = blk.as_chunks::<16>().0;
    (u32x16::from_array(chunks[0]).simd_eq(b0)
        & u32x16::from_array(chunks[1]).simd_eq(b1)
        & u32x16::from_array(chunks[2]).simd_eq(b2)
        & u32x16::from_array(chunks[3]).simd_eq(b3))
    .all()
}

/// Emits 64 consecutive keys starting at `base_key` via 8x `u64x8` SIMD stores.
///
/// # Safety
/// `dst` has room for 64 writable `u64` entries.
#[inline(always)]
unsafe fn emit_dense_keys_64(base_key: i64, is_word32: bool, dst: *mut u64) {
    const IOTA8: u64x8 = u64x8::from_array([0, 1, 2, 3, 4, 5, 6, 7]);
    let step = u64x8::splat(8);
    let mask32 = u64x8::splat(0xFFFF_FFFF);
    let mut cur = u64x8::splat(base_key as u64) + IOTA8;
    for chunk in 0..8 {
        let out = if is_word32 { cur & mask32 } else { cur };
        // SAFETY: `dst` has 64 writable `u64`s.
        unsafe {
            dst.add(chunk * 8).cast::<u64x8>().write_unaligned(out);
        }
        cur += step;
    }
}

/// Copies `words` `u64` state words from `src` to `dst`, specialized for common widths.
///
/// # Safety
/// `src` and `dst` each hold at least `words` readable/writable `u64` entries (non-overlapping).
#[inline(always)]
unsafe fn copy_u64_words<const FIXED_WORDS: usize>(dst: *mut u64, src: *const u64, words: usize) {
    unsafe {
        match FIXED_WORDS {
            1 => dst.write_unaligned(src.read_unaligned()),
            2 => {
                let v = src.cast::<u64x2>().read_unaligned();
                dst.cast::<u64x2>().write_unaligned(v);
            }
            3 => {
                let v = src.cast::<u64x2>().read_unaligned();
                let w2 = src.add(2).read_unaligned();
                dst.cast::<u64x2>().write_unaligned(v);
                dst.add(2).write_unaligned(w2);
            }
            4 => {
                let v = src.cast::<u64x4>().read_unaligned();
                dst.cast::<u64x4>().write_unaligned(v);
            }
            _ => {
                let mut w = 0usize;
                while w + 4 <= words {
                    let v = src.add(w).cast::<u64x4>().read_unaligned();
                    dst.add(w).cast::<u64x4>().write_unaligned(v);
                    w += 4;
                }
                while w < words {
                    dst.add(w).write_unaligned(src.add(w).read_unaligned());
                    w += 1;
                }
            }
        }
    }
}

/// Adds `words` `u64` state words from `src` into `dst` (wrapping_add per lane), specialized
/// for common widths using SIMD vectors.
///
/// # Safety
/// `src` and `dst` each hold at least `words` readable/writable `u64` entries.
#[inline(always)]
unsafe fn add_u64_words<const FIXED_WORDS: usize>(dst: *mut u64, src: *const u64, words: usize) {
    unsafe {
        match FIXED_WORDS {
            1 => {
                let a = dst.read_unaligned();
                let b = src.read_unaligned();
                dst.write_unaligned(a.wrapping_add(b));
            }
            2 => {
                let a = dst.cast::<u64x2>().read_unaligned();
                let b = src.cast::<u64x2>().read_unaligned();
                dst.cast::<u64x2>().write_unaligned(a + b);
            }
            3 => {
                let a = dst.cast::<u64x2>().read_unaligned();
                let b = src.cast::<u64x2>().read_unaligned();
                let a2 = dst.add(2).read_unaligned();
                let b2 = src.add(2).read_unaligned();
                dst.cast::<u64x2>().write_unaligned(a + b);
                dst.add(2).write_unaligned(a2.wrapping_add(b2));
            }
            4 => {
                let a = dst.cast::<u64x4>().read_unaligned();
                let b = src.cast::<u64x4>().read_unaligned();
                dst.cast::<u64x4>().write_unaligned(a + b);
            }
            _ => {
                let mut w = 0usize;
                while w + 4 <= words {
                    let a = dst.add(w).cast::<u64x4>().read_unaligned();
                    let b = src.add(w).cast::<u64x4>().read_unaligned();
                    dst.add(w).cast::<u64x4>().write_unaligned(a + b);
                    w += 4;
                }
                while w < words {
                    let a = dst.add(w).read_unaligned();
                    let b = src.add(w).read_unaligned();
                    dst.add(w).write_unaligned(a.wrapping_add(b));
                    w += 1;
                }
            }
        }
    }
}

/// Adds `n_words` contiguous `u64` words from `src` into `dst` using `u64x8` SIMD vectors.
///
/// # Safety
/// `src` and `dst` each hold at least `n_words` readable/writable `u64` entries.
#[inline(always)]
unsafe fn add_contiguous_u64_words(dst: *mut u64, src: *const u64, n_words: usize) {
    let mut i = 0usize;
    unsafe {
        while i + 8 <= n_words {
            let a = dst.add(i).cast::<u64x8>().read_unaligned();
            let b = src.add(i).cast::<u64x8>().read_unaligned();
            dst.add(i).cast::<u64x8>().write_unaligned(a + b);
            i += 8;
        }
        while i < n_words {
            let a = dst.add(i).read_unaligned();
            let b = src.add(i).read_unaligned();
            dst.add(i).write_unaligned(a.wrapping_add(b));
            i += 1;
        }
    }
}

/// SIMD task scanning all active drivers' ticket arrays to build per-64-key presence bitmasks.
struct ScanSliceMasks<'a, const COUNT_ONLY: bool> {
    active: &'a [ActiveDriver],
    slice_len: usize,
    block_masks: &'a mut [u64; MASK_WORDS],
}

impl<const COUNT_ONLY: bool> SimdTask for ScanSliceMasks<'_, COUNT_ONLY> {
    type Output = usize;

    #[inline(always)]
    fn run<S: Simd>(self, simd: S) -> usize {
        let num_blocks = self.slice_len.div_ceil(64).min(MASK_WORDS);
        let mut live = 0usize;
        for b in 0..num_blocks {
            let block_base = b * 64;
            let block_len = 64.min(self.slice_len - block_base);
            let full_mask = if block_len == 64 {
                u64::MAX
            } else {
                (1u64 << block_len) - 1
            };
            let mut present = 0u64;
            for &d in self.active {
                // SAFETY: `d` was validated by `collect_active_drivers`.
                present |= unsafe { driver_block_mask(simd, d, block_base, block_len) };
                if present == full_mask {
                    break;
                }
            }
            if !COUNT_ONLY {
                self.block_masks[b] = present;
            }
            live += present.count_ones() as usize;
        }
        live
    }
}

/// SIMD task emitting keys for all live positions recorded in `block_masks`.
struct EmitSliceKeys<'a> {
    slice_start: i64,
    is_word32: bool,
    block_masks: &'a [u64],
    out_keys_ptr: *mut u64,
}

impl SimdTask for EmitSliceKeys<'_> {
    type Output = ();

    #[inline(always)]
    fn run<S: Simd>(self, _simd: S) {
        let mut out_pos = 0usize;
        for (b, &present) in self.block_masks.iter().enumerate() {
            if present == 0 {
                continue;
            }
            let base_key = self.slice_start.wrapping_add((b * 64) as i64);
            if present == u64::MAX {
                // SAFETY: `out_keys_ptr` has room for all set bits in `block_masks`.
                unsafe {
                    emit_dense_keys_64(base_key, self.is_word32, self.out_keys_ptr.add(out_pos));
                }
                out_pos += 64;
            } else {
                let mut m = present;
                while m != 0 {
                    let lane = m.trailing_zeros() as usize;
                    m &= m - 1;
                    // SAFETY: `out_pos < total_live`.
                    unsafe {
                        *self.out_keys_ptr.add(out_pos) =
                            encode_key(base_key.wrapping_add(lane as i64), self.is_word32);
                    }
                    out_pos += 1;
                }
            }
        }
    }
}

/// Full-SIMD merge task for `spec.is_all_u64_add_merge` slices (keys + states in one pass).
///
/// Parameterized on `FIXED_WORDS` (`1..=4`, or `0` for dynamic width) so each width compiles to a
/// lean dedicated ISA tier function instead of monomorphizing all widths into one `SimdTask::run`.
struct MergeU64AddSlice<'a, const FIXED_WORDS: usize> {
    active: &'a [ActiveDriver],
    slice_start: i64,
    slice_len: usize,
    is_word32: bool,
    state_words: usize,
    block_masks: &'a [u64],
    out_keys_ptr: *mut u64,
    out_states_ptr: *mut u64,
}

impl<const FIXED_WORDS: usize> SimdTask for MergeU64AddSlice<'_, FIXED_WORDS> {
    type Output = ();

    #[inline(always)]
    fn run<S: Simd>(self, simd: S) {
        let words = if FIXED_WORDS > 0 {
            FIXED_WORDS
        } else {
            self.state_words
        };
        let stride_bytes = (words * 8) as u64;
        // Keep the active output tile inside L1d (`<= 24 KiB`): 1,024 keys for <= 24B states,
        // 512 keys for >= 32B states.
        let max_tile_blocks = if words <= 3 { MAX_TILE_BLOCKS } else { 8 };
        let num_blocks = self.block_masks.len();
        let mut out_pos = 0usize;
        let mut tile_block_out_pos = [0usize; MAX_TILE_BLOCKS];
        let mut tile_lane_to_out = [[0u8; 64]; MAX_TILE_BLOCKS];
        const MAX_TILE_KEYS: usize = MAX_TILE_BLOCKS * 64;
        let mut copy_dst = [0u16; MAX_TILE_KEYS];
        let mut copy_tkt = [0u32; MAX_TILE_KEYS];
        let mut add_dst = [0u16; MAX_TILE_KEYS];
        let mut add_tkt = [0u32; MAX_TILE_KEYS];
        let mut d_masks = [0u64; MAX_TILE_BLOCKS];

        let mut b_tile = 0usize;
        while b_tile < num_blocks {
            let t_blocks = max_tile_blocks.min(num_blocks - b_tile);
            let tile_start_pos = out_pos;
            let mut tile_all_dense = true;
            let mut any_live = false;

            // 1) Emit keys for the entire L1d tile and compute per-block output offsets.
            for ti in 0..t_blocks {
                let b = b_tile + ti;
                let present = self.block_masks[b];
                tile_block_out_pos[ti] = out_pos;
                if present == 0 {
                    tile_all_dense = false;
                    continue;
                }
                any_live = true;
                let base_key = self.slice_start.wrapping_add((b * 64) as i64);
                if present == u64::MAX {
                    // SAFETY: `out_keys_ptr` has room for all live keys in `block_masks`.
                    unsafe {
                        emit_dense_keys_64(
                            base_key,
                            self.is_word32,
                            self.out_keys_ptr.add(out_pos),
                        );
                    }
                    out_pos += 64;
                } else {
                    tile_all_dense = false;
                    let mut m = present;
                    let mut local = 0usize;
                    while m != 0 {
                        let lane = m.trailing_zeros() as usize;
                        m &= m - 1;
                        tile_lane_to_out[ti][lane] = local as u8;
                        // SAFETY: `out_pos + local < live_range`.
                        unsafe {
                            *self.out_keys_ptr.add(out_pos + local) =
                                encode_key(base_key.wrapping_add(lane as i64), self.is_word32);
                        }
                        local += 1;
                    }
                    out_pos += local;
                }
            }

            if !any_live {
                b_tile += t_blocks;
                continue;
            }

            let tile_base = b_tile * 64;
            let tile_len = t_blocks * 64;
            let tile_end = (tile_base + tile_len).min(self.slice_len);
            let mut initialized = [0u64; MAX_TILE_BLOCKS];
            // Tracks fast-path tile initialization state: 0 = none, 1 = all dense keys initialized,
            // 2 = mixed (partial blocks initialized).
            let mut tile_init_mode: u8 = 0;

            // 2) Merge driver-major across the L1d tile so each driver streams a long contiguous
            //    ticket run with uninterrupted 32-ahead prefetching and zero 64-key pipeline drains.
            for &d in self.active {
                if tile_base >= d.slice_end || tile_end <= d.slice_start {
                    continue;
                }

                // Super-fast path: 100% dense tile AND full driver overlap AND uniform init state.
                // Always record every block's presence mask into `d_masks` during pass 1 so even a
                // single absent key falls through to the prefetched general path with zero
                // redundant `ne_mask_u32_64` scans.
                let mut has_precomputed_masks = false;
                if tile_all_dense
                    && tile_init_mode != 2
                    && tile_base >= d.slice_start
                    && tile_base + tile_len <= d.slice_end
                {
                    // SAFETY: `tile_base - d.slice_start + tile_len <= d.slice_end - d.slice_start`.
                    let t_ptr = unsafe { d.tickets_ptr.add(tile_base - d.slice_start) };
                    let mut all_present = true;
                    let mut contig_mask = 0u16;
                    for (ti, d_mask) in d_masks.iter_mut().enumerate().take(t_blocks) {
                        // SAFETY: `ti * 64 + 64 <= tile_len`.
                        let blk = unsafe { &*(t_ptr.add(ti * 64) as *const [u32; 64]) };
                        let mask = simd.ne_mask_u32_64(blk, 0);
                        *d_mask = mask;
                        if mask != u64::MAX {
                            all_present = false;
                        } else if all_present
                            && blk[63] == blk[0].wrapping_add(63)
                            && is_contiguous_tickets_64(blk)
                        {
                            contig_mask |= 1u16 << ti;
                        }
                    }
                    has_precomputed_masks = true;
                    if all_present {
                        // SAFETY: `tile_start_pos + tile_len <= live_range`.
                        let tile_out = unsafe { self.out_states_ptr.add(tile_start_pos * words) };
                        let is_first = tile_init_mode == 0;
                        if contig_mask != 0 {
                            for ti in 0..t_blocks {
                                let blk_off = ti * 64;
                                // SAFETY: `blk_off + 64 <= tile_len`.
                                let blk = unsafe { &*(t_ptr.add(blk_off) as *const [u32; 64]) };
                                let blk_out = unsafe { tile_out.add(blk_off * words) };
                                if (contig_mask & (1u16 << ti)) != 0 {
                                    let src_base = (d.states_base
                                        + (blk[0] - 1) as u64 * stride_bytes)
                                        as *const u64;
                                    let n_words = 64 * words;
                                    unsafe {
                                        if is_first {
                                            ptr::copy_nonoverlapping(src_base, blk_out, n_words);
                                        } else {
                                            add_contiguous_u64_words(blk_out, src_base, n_words);
                                        }
                                    }
                                } else {
                                    let pf = PREFETCH_AHEAD.min(64);
                                    for &t in &blk[..pf] {
                                        prefetch_read(
                                            (d.states_base + (t - 1) as u64 * stride_bytes)
                                                as *const u8,
                                        );
                                    }
                                    for lane in 0..64 {
                                        if lane + pf < 64 {
                                            let pt = blk[lane + pf];
                                            prefetch_read(
                                                (d.states_base + (pt - 1) as u64 * stride_bytes)
                                                    as *const u8,
                                            );
                                        }
                                        let src = (d.states_base
                                            + (blk[lane] - 1) as u64 * stride_bytes)
                                            as *const u64;
                                        unsafe {
                                            if is_first {
                                                copy_u64_words::<FIXED_WORDS>(
                                                    blk_out.add(lane * words),
                                                    src,
                                                    words,
                                                );
                                            } else {
                                                add_u64_words::<FIXED_WORDS>(
                                                    blk_out.add(lane * words),
                                                    src,
                                                    words,
                                                );
                                            }
                                        }
                                    }
                                }
                            }
                        } else {
                            // Pure unbroken random-order gather loop over the entire L1d tile
                            // with continuous 32-ahead prefetching and zero 64-key drains!
                            let pf = PREFETCH_AHEAD.min(tile_len);
                            for k in 0..pf {
                                // SAFETY: `k < tile_len`.
                                let t = unsafe { *t_ptr.add(k) };
                                prefetch_read(
                                    (d.states_base + (t - 1) as u64 * stride_bytes) as *const u8,
                                );
                            }
                            if is_first {
                                for k in 0..tile_len {
                                    if k + pf < tile_len {
                                        // SAFETY: `k + pf < tile_len`.
                                        let pt = unsafe { *t_ptr.add(k + pf) };
                                        prefetch_read(
                                            (d.states_base + (pt - 1) as u64 * stride_bytes)
                                                as *const u8,
                                        );
                                    }
                                    // SAFETY: `k < tile_len` and `*t_ptr.add(k) > 0`.
                                    let t = unsafe { *t_ptr.add(k) };
                                    let src = (d.states_base + (t - 1) as u64 * stride_bytes)
                                        as *const u64;
                                    unsafe {
                                        copy_u64_words::<FIXED_WORDS>(
                                            tile_out.add(k * words),
                                            src,
                                            words,
                                        );
                                    }
                                }
                            } else {
                                for k in 0..tile_len {
                                    if k + pf < tile_len {
                                        // SAFETY: `k + pf < tile_len`.
                                        let pt = unsafe { *t_ptr.add(k + pf) };
                                        prefetch_read(
                                            (d.states_base + (pt - 1) as u64 * stride_bytes)
                                                as *const u8,
                                        );
                                    }
                                    // SAFETY: `k < tile_len` and `*t_ptr.add(k) > 0`.
                                    let t = unsafe { *t_ptr.add(k) };
                                    let src = (d.states_base + (t - 1) as u64 * stride_bytes)
                                        as *const u64;
                                    unsafe {
                                        add_u64_words::<FIXED_WORDS>(
                                            tile_out.add(k * words),
                                            src,
                                            words,
                                        );
                                    }
                                }
                            }
                        }
                        if is_first {
                            for slot in initialized.iter_mut().take(t_blocks) {
                                *slot = u64::MAX;
                            }
                            tile_init_mode = 1;
                        }
                        continue;
                    }
                }

                // General tile-wide prefetched path: collect all present `(dst_offset, ticket)`
                // pairs across the tile (reusing `d_masks` when already computed), then stream
                // unbroken 32-ahead prefetched copy and add loops so sparse or 99%-present tiles
                // never lose software prefetching.
                let mut n_copy = 0usize;
                let mut n_add = 0usize;
                for ti in 0..t_blocks {
                    let b = b_tile + ti;
                    let present = self.block_masks[b];
                    if present == 0 {
                        continue;
                    }
                    let block_base = b * 64;
                    let block_len = 64.min(self.slice_len - block_base);
                    if block_base >= d.slice_end || block_base + block_len <= d.slice_start {
                        continue;
                    }
                    let is_dense = present == u64::MAX;
                    let block_local_out = tile_block_out_pos[ti] - tile_start_pos;
                    let mut init_b = initialized[ti];

                    if block_base >= d.slice_start && block_base + 64 <= d.slice_end {
                        // SAFETY: full 64-element overlap inside `d.tickets_ptr`.
                        let blk = unsafe {
                            &*(d.tickets_ptr.add(block_base - d.slice_start) as *const [u32; 64])
                        };
                        let mut d_mask = if has_precomputed_masks {
                            d_masks[ti]
                        } else {
                            simd.ne_mask_u32_64(blk, 0)
                        };
                        if block_len < 64 {
                            d_mask &= (1u64 << block_len) - 1;
                        }
                        if d_mask == 0 {
                            continue;
                        }
                        let mut copy_mask = d_mask & !init_b;
                        while copy_mask != 0 {
                            let lane = copy_mask.trailing_zeros() as usize;
                            copy_mask &= copy_mask - 1;
                            let dst_idx = if is_dense {
                                lane
                            } else {
                                tile_lane_to_out[ti][lane] as usize
                            };
                            copy_dst[n_copy] = (block_local_out + dst_idx) as u16;
                            copy_tkt[n_copy] = blk[lane];
                            n_copy += 1;
                        }
                        let mut add_mask = d_mask & init_b;
                        while add_mask != 0 {
                            let lane = add_mask.trailing_zeros() as usize;
                            add_mask &= add_mask - 1;
                            let dst_idx = if is_dense {
                                lane
                            } else {
                                tile_lane_to_out[ti][lane] as usize
                            };
                            add_dst[n_add] = (block_local_out + dst_idx) as u16;
                            add_tkt[n_add] = blk[lane];
                            n_add += 1;
                        }
                        init_b |= d_mask;
                    } else {
                        let lo = block_base.max(d.slice_start);
                        let hi = (block_base + block_len).min(d.slice_end);
                        for slice_idx in lo..hi {
                            // SAFETY: `slice_idx - d.slice_start < d.slice_end - d.slice_start`.
                            let ticket = unsafe { *d.tickets_ptr.add(slice_idx - d.slice_start) };
                            if ticket == 0 {
                                continue;
                            }
                            let lane = slice_idx - block_base;
                            let bit = 1u64 << lane;
                            let dst_idx = if is_dense {
                                lane
                            } else {
                                tile_lane_to_out[ti][lane] as usize
                            };
                            let local = (block_local_out + dst_idx) as u16;
                            if (init_b & bit) == 0 {
                                copy_dst[n_copy] = local;
                                copy_tkt[n_copy] = ticket;
                                n_copy += 1;
                                init_b |= bit;
                            } else {
                                add_dst[n_add] = local;
                                add_tkt[n_add] = ticket;
                                n_add += 1;
                            }
                        }
                    }
                    initialized[ti] = init_b;
                }

                if n_copy > 0 || n_add > 0 {
                    // SAFETY: `tile_start_pos + dst < live_range` for every collected `dst`.
                    let tile_out = unsafe { self.out_states_ptr.add(tile_start_pos * words) };
                    if n_copy > 0 {
                        let pf = PREFETCH_AHEAD.min(n_copy);
                        for &t in copy_tkt.iter().take(pf) {
                            prefetch_read(
                                (d.states_base + (t - 1) as u64 * stride_bytes) as *const u8,
                            );
                        }
                        for k in 0..n_copy {
                            if k + pf < n_copy {
                                let pt = copy_tkt[k + pf];
                                prefetch_read(
                                    (d.states_base + (pt - 1) as u64 * stride_bytes) as *const u8,
                                );
                            }
                            let src = (d.states_base + (copy_tkt[k] - 1) as u64 * stride_bytes)
                                as *const u64;
                            // SAFETY: `copy_tkt[k] > 0` and `copy_dst[k]` is in tile bounds.
                            unsafe {
                                copy_u64_words::<FIXED_WORDS>(
                                    tile_out.add(copy_dst[k] as usize * words),
                                    src,
                                    words,
                                );
                            }
                        }
                    }
                    if n_add > 0 {
                        let pf = PREFETCH_AHEAD.min(n_add);
                        for &t in add_tkt.iter().take(pf) {
                            prefetch_read(
                                (d.states_base + (t - 1) as u64 * stride_bytes) as *const u8,
                            );
                        }
                        for k in 0..n_add {
                            if k + pf < n_add {
                                let pt = add_tkt[k + pf];
                                prefetch_read(
                                    (d.states_base + (pt - 1) as u64 * stride_bytes) as *const u8,
                                );
                            }
                            let src = (d.states_base + (add_tkt[k] - 1) as u64 * stride_bytes)
                                as *const u64;
                            // SAFETY: `add_tkt[k] > 0` and `add_dst[k]` is in tile bounds.
                            unsafe {
                                add_u64_words::<FIXED_WORDS>(
                                    tile_out.add(add_dst[k] as usize * words),
                                    src,
                                    words,
                                );
                            }
                        }
                    }
                    if tile_all_dense {
                        let mut all_full = true;
                        for &mask in initialized.iter().take(t_blocks) {
                            if mask != u64::MAX {
                                all_full = false;
                                break;
                            }
                        }
                        tile_init_mode = if all_full { 1 } else { 2 };
                    }
                }
            }
            for ti in 0..t_blocks {
                debug_assert_eq!(initialized[ti], self.block_masks[b_tile + ti]);
            }
            b_tile += t_blocks;
        }
    }
}

struct ScanGenericGroup<'a> {
    driver: ActiveDriver,
    slice_len: usize,
    b_group: usize,
    group_blocks: usize,
    block_masks: &'a [u64],
    group_out_pos: &'a [usize; 4],
    lane_to_out: &'a [[u8; 64]; 4],
    out_states_base: u64,
    stride_u64: u64,
    initialized: &'a mut [u64; 4],
    copy_dst: &'a mut [u64; CHUNK],
    copy_src: &'a mut [u64; CHUNK],
    into_addrs: &'a mut [u64; CHUNK],
    from_addrs: &'a mut [u64; CHUNK],
}

impl SimdTask for ScanGenericGroup<'_> {
    type Output = (usize, usize);

    #[inline(always)]
    fn run<S: Simd>(self, simd: S) -> (usize, usize) {
        let d = self.driver;
        let mut n_copy = 0usize;
        let mut n_merge = 0usize;
        for bi in 0..self.group_blocks {
            let b = self.b_group + bi;
            let present = self.block_masks[b];
            if present == 0 {
                continue;
            }
            let block_base = b * 64;
            let block_len = 64.min(self.slice_len - block_base);
            let block_end = block_base + block_len;
            if block_base >= d.slice_end || block_end <= d.slice_start {
                continue;
            }
            let is_dense = present == u64::MAX;
            let block_dst_base =
                self.out_states_base + (self.group_out_pos[bi] as u64) * self.stride_u64;
            let mut init_b = self.initialized[bi];
            if block_base >= d.slice_start && block_base + 64 <= d.slice_end {
                // SAFETY: full 64-element overlap inside `d.tickets_ptr`.
                let blk = unsafe {
                    &*(d.tickets_ptr.add(block_base - d.slice_start) as *const [u32; 64])
                };
                let mut d_mask = simd.ne_mask_u32_64(blk, 0);
                if block_len < 64 {
                    d_mask &= (1u64 << block_len) - 1;
                }
                if d_mask == 0 {
                    continue;
                }
                let mut copy_mask = d_mask & !init_b;
                while copy_mask != 0 {
                    let lane = copy_mask.trailing_zeros() as usize;
                    copy_mask &= copy_mask - 1;
                    let dst_idx = if is_dense {
                        lane
                    } else {
                        self.lane_to_out[bi][lane] as usize
                    };
                    self.copy_dst[n_copy] = block_dst_base + (dst_idx as u64) * self.stride_u64;
                    self.copy_src[n_copy] =
                        d.states_base + (blk[lane] - 1) as u64 * self.stride_u64;
                    n_copy += 1;
                }
                let mut merge_mask = d_mask & init_b;
                while merge_mask != 0 {
                    let lane = merge_mask.trailing_zeros() as usize;
                    merge_mask &= merge_mask - 1;
                    let dst_idx = if is_dense {
                        lane
                    } else {
                        self.lane_to_out[bi][lane] as usize
                    };
                    self.into_addrs[n_merge] = block_dst_base + (dst_idx as u64) * self.stride_u64;
                    self.from_addrs[n_merge] =
                        d.states_base + (blk[lane] - 1) as u64 * self.stride_u64;
                    n_merge += 1;
                }
                init_b |= d_mask;
            } else {
                let lo = block_base.max(d.slice_start);
                let hi = block_end.min(d.slice_end);
                for slice_idx in lo..hi {
                    // SAFETY: `slice_idx - d.slice_start < d.slice_end - d.slice_start`.
                    let ticket = unsafe { *d.tickets_ptr.add(slice_idx - d.slice_start) };
                    if ticket == 0 {
                        continue;
                    }
                    let lane = slice_idx - block_base;
                    let bit = 1u64 << lane;
                    let dst_idx = if is_dense {
                        lane
                    } else {
                        self.lane_to_out[bi][lane] as usize
                    };
                    let dst = block_dst_base + (dst_idx as u64) * self.stride_u64;
                    let src = d.states_base + (ticket - 1) as u64 * self.stride_u64;
                    if (init_b & bit) == 0 {
                        self.copy_dst[n_copy] = dst;
                        self.copy_src[n_copy] = src;
                        n_copy += 1;
                        init_b |= bit;
                    } else {
                        self.into_addrs[n_merge] = dst;
                        self.from_addrs[n_merge] = src;
                        n_merge += 1;
                    }
                }
            }
            self.initialized[bi] = init_b;
        }
        (n_copy, n_merge)
    }
}

/// Generic fixed-size aggregate merger for slices where `!spec.is_all_u64_add_merge`
/// (e.g. `SUM(DOUBLE)`, `MIN`, `MAX`, `AVG`, `SUM(INT)`, `STDDEV`).
///
/// Processes 4 blocks (up to `CHUNK = 256` keys) at a time driver-major with SIMD presence scans
/// and 32-ahead software prefetching so every `merge_fixed_states` batch contains strictly unique
/// destination addresses (zero aliasing) and stays hot in L1d.
///
/// # Safety
/// Every [`ActiveDriver`] holds valid pointers and `out_states_base` has room for all live keys.
unsafe fn merge_generic_states(
    spec: &GroupSpec,
    tier: Tier,
    active: &[ActiveDriver],
    slice_len: usize,
    block_masks: &[u64],
    out_states_base: u64,
    allocator: &QdbAllocator,
) -> KernelResult<()> {
    let state_size = spec.state_size;
    let stride_u64 = state_size as u64;
    let mut dummy_heap = Heap::new(allocator.clone());
    let mut copy_dst = [0u64; CHUNK];
    let mut copy_src = [0u64; CHUNK];
    let mut into_addrs = [0u64; CHUNK];
    let mut from_addrs = [0u64; CHUNK];
    let mut lane_to_out = [[0u8; 64]; 4];
    let mut group_out_pos = [0usize; 4];

    let mut out_pos = 0usize;
    let mut b_group = 0usize;
    while b_group < block_masks.len() {
        let group_blocks = 4.min(block_masks.len() - b_group);
        let mut any_live = false;
        for bi in 0..group_blocks {
            let present = block_masks[b_group + bi];
            group_out_pos[bi] = out_pos;
            if present == 0 {
                continue;
            }
            any_live = true;
            if present == u64::MAX {
                out_pos += 64;
            } else {
                let mut m = present;
                let mut local = 0usize;
                while m != 0 {
                    let lane = m.trailing_zeros() as usize;
                    m &= m - 1;
                    lane_to_out[bi][lane] = local as u8;
                    local += 1;
                }
                out_pos += local;
            }
        }
        if !any_live {
            b_group += group_blocks;
            continue;
        }

        let mut initialized = [0u64; 4];
        for &d in active {
            let (n_copy, n_merge) = dispatch(
                tier,
                ScanGenericGroup {
                    driver: d,
                    slice_len,
                    b_group,
                    group_blocks,
                    block_masks,
                    group_out_pos: &group_out_pos,
                    lane_to_out: &lane_to_out,
                    out_states_base,
                    stride_u64,
                    initialized: &mut initialized,
                    copy_dst: &mut copy_dst,
                    copy_src: &mut copy_src,
                    into_addrs: &mut into_addrs,
                    from_addrs: &mut from_addrs,
                },
            );
            if n_copy > 0 {
                let pf = PREFETCH_AHEAD.min(n_copy);
                for &src in &copy_src[..pf] {
                    prefetch_read(src as *const u8);
                }
                for k in 0..n_copy {
                    if k + pf < n_copy {
                        prefetch_read(copy_src[k + pf] as *const u8);
                    }
                    // SAFETY: `copy_src[k]` and `copy_dst[k]` hold valid state rows of `state_size`.
                    unsafe { copy_row(copy_src[k], copy_dst[k], state_size) };
                }
            }
            if n_merge > 0 {
                let pf = PREFETCH_AHEAD.min(n_merge);
                for &src in &from_addrs[..pf] {
                    prefetch_read(src as *const u8);
                }
                // SAFETY: all `into_addrs[..n_merge]` are distinct (at most one per key in the
                // 4-block window for a single driver `d`), and all `from_addrs` are immutable.
                unsafe {
                    merge_fixed_states(
                        spec,
                        &into_addrs[..n_merge],
                        &from_addrs[..n_merge],
                        &mut dummy_heap,
                    )?;
                }
            }
        }
        for bi in 0..group_blocks {
            debug_assert_eq!(initialized[bi], block_masks[b_group + bi]);
        }
        b_group += group_blocks;
    }
    Ok(())
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::allocator::TestAllocatorState;
    use crate::kernel::agg::create::Function;
    use crate::kernel::expr::input::{layout, ColumnDesc};
    use crate::kernel::expr::types::SqlType;
    use crate::kernel::fixtures::read;
    use crate::kernel::group::{
        AggregateCall, GroupDriver, GroupInput, GroupReader, GroupSpec, Grouping, RoundStep,
    };
    use crate::kernel::held::TypedColumn;
    use crate::kernel::lists::Excess;
    use crate::kernel::order_by;
    use crate::kernel::progress::Progress;
    use crate::kernel::row_store::RowBatch;
    use crate::kernel::simd::Isa;
    use crate::kernel::sort::driver::Limit;
    use crate::kernel::sort::keys::{flags as key_flags, KeyDesc};
    use crate::kernel::tokens::Tokens;
    use rand::rngs::StdRng;
    use rand::{RngExt, SeedableRng};
    use std::collections::HashMap;
    use std::sync::Arc;

    fn shared(spec: GroupSpec, alloc: &QdbAllocator) -> Arc<GroupSpec, QdbAllocator> {
        Arc::try_new_in(spec, alloc.clone()).unwrap()
    }

    fn fixed_col<T>(slice: &[T], ty: SqlType) -> ColumnDesc {
        ColumnDesc {
            layout: layout::FIXED,
            ty: ty.code(),
            data: slice.as_ptr() as u64,
            data_size: size_of_val(slice) as u64,
            identity_step: 1,
            ..ColumnDesc::default()
        }
    }

    fn agg<'a>(
        function: Function,
        args: &'a [(u32, SqlType)],
        result: SqlType,
        condition: Option<u32>,
    ) -> AggregateCall<'a> {
        AggregateCall {
            function,
            args,
            result,
            params: &[],
            condition,
            position: 0,
        }
    }

    fn run_merge_rounds(
        grouping: &Grouping,
        spec: &Arc<GroupSpec, QdbAllocator>,
        tier: Tier,
        alloc: &QdbAllocator,
        workers: usize,
    ) -> (usize, usize) {
        let mut drivers: Vec<GroupDriver> = (0..workers.max(1))
            .map(|_| GroupDriver::new_with_tier(Arc::clone(spec), tier, alloc).unwrap())
            .collect();
        let mut rounds = 0usize;
        let mut max_tasks = 0usize;
        loop {
            match grouping.next_round_step().unwrap() {
                RoundStep::NotDone => continue,
                RoundStep::CellFailed => panic!("unexpected CellFailed during merge round"),
                RoundStep::Tasks(0) => break,
                RoundStep::Tasks(tasks) => {
                    rounds += 1;
                    max_tasks = max_tasks.max(tasks);
                    for task in 0..tasks {
                        let w = task % drivers.len();
                        grouping.merge_worker(&mut drivers[w], task, w).unwrap();
                    }
                }
            }
        }
        (rounds, max_tasks)
    }

    fn read_i32_map(
        grouping: &Grouping,
        spec: &Arc<GroupSpec, QdbAllocator>,
        alloc: &QdbAllocator,
    ) -> HashMap<Option<i32>, Vec<Option<Vec<u8>>>> {
        let mut reader = GroupReader::new(Arc::clone(spec), None, alloc).unwrap();
        let mut batch = RowBatch::new(alloc);
        let mut out = HashMap::new();
        for part in 0..grouping.parts().unwrap() {
            reader.begin(part);
            loop {
                let p = unsafe { reader.next(grouping, &mut batch) }.unwrap();
                for row in read(batch.columns(), batch.rows()) {
                    let key = row[0]
                        .as_ref()
                        .map(|b| i32::from_le_bytes(b[..].try_into().unwrap()))
                        .filter(|&v| v != i32::MIN);
                    let prev = out.insert(key, row[1..].to_vec());
                    assert!(prev.is_none(), "duplicate key {key:?} across array slices");
                }
                if p == Progress::NeedsInput {
                    break;
                }
            }
        }
        out
    }

    #[test]
    fn array_slice_merge_all_widths_generic_aggs_sentinels_and_all_isas() {
        let tas = TestAllocatorState::new();
        let alloc = tas.allocator();
        let mut rng = StdRng::seed_from_u64(0xA44A_7001);

        // Build 4 drivers with:
        // - Driver 0: cyclic dense keys `[0..6_000)` + NULL (`i32::MIN`) (hits contiguous SIMD path!)
        // - Driver 1: random dense keys `[-1_500..4_500)` + NULL (shifted negative origin + random gather!)
        // - Driver 2: disjoint range `[20_000..26_000)` (tests coalesced interval union skipping gap!)
        // - Driver 3: NULL-only driver (`tickets.len() == 0, sentinel_ticket != 0`)!
        // Plus Driver 4: empty driver (never pushed).
        let mut d_keys: Vec<Vec<i32>> = vec![Vec::new(); 4];
        let mut d_vals: Vec<Vec<i64>> = vec![Vec::new(); 4];
        let mut d_f64: Vec<Vec<f64>> = vec![Vec::new(); 4];

        for rep in 0..3 {
            for k in 0..6_000i32 {
                d_keys[0].push(k);
                d_vals[0].push((k as i64) * 3 + rep);
                d_f64[0].push((k as f64) * 0.5 + rep as f64);
            }
        }
        d_keys[0].push(i32::MIN);
        d_vals[0].push(111);
        d_f64[0].push(1.5);

        for _ in 0..24_000 {
            let k = rng.random_range(-1_500..4_500i32);
            let v = rng.random_range(-500..500i64);
            d_keys[1].push(k);
            d_vals[1].push(v);
            d_f64[1].push(v as f64 * 0.25);
        }
        d_keys[1].push(i32::MIN);
        d_vals[1].push(222);
        d_f64[1].push(2.5);

        for rep in 0..2 {
            for k in 20_000..26_000i32 {
                d_keys[2].push(k);
                d_vals[2].push((k as i64) - 10_000 + rep);
                d_f64[2].push((k as f64) * 0.125);
            }
        }
        // Driver 3: sentinel-only!
        for i in 0..50i64 {
            d_keys[3].push(i32::MIN);
            d_vals[3].push(i + 1);
            d_f64[3].push(0.5);
        }

        let mut oracle_cnt: HashMap<Option<i32>, i64> = HashMap::new();
        let mut oracle_sum: HashMap<Option<i32>, i64> = HashMap::new();
        let mut oracle_min: HashMap<Option<i32>, i64> = HashMap::new();
        let mut oracle_max: HashMap<Option<i32>, i64> = HashMap::new();
        let mut oracle_fsum: HashMap<Option<i32>, f64> = HashMap::new();
        for d in 0..4 {
            for i in 0..d_keys[d].len() {
                let k = (d_keys[d][i] != i32::MIN).then_some(d_keys[d][i]);
                let v = d_vals[d][i];
                let fv = d_f64[d][i];
                *oracle_cnt.entry(k).or_insert(0) += 1;
                *oracle_sum.entry(k).or_insert(0) += v;
                oracle_min
                    .entry(k)
                    .and_modify(|m| *m = (*m).min(v))
                    .or_insert(v);
                oracle_max
                    .entry(k)
                    .and_modify(|m| *m = (*m).max(v))
                    .or_insert(v);
                *oracle_fsum.entry(k).or_insert(0.0) += fv;
            }
        }

        let v_arg = [(1u32, SqlType::LONG)];
        let f_arg = [(2u32, SqlType::DOUBLE)];
        let cases: &[(&str, Vec<AggregateCall>, bool)] = &[
            ("0w_distinct", vec![], false),
            (
                "1w_cnt",
                vec![agg(Function::CountStar, &[], SqlType::LONG, None)],
                true,
            ),
            (
                "2w_sum",
                vec![agg(Function::Sum, &v_arg, SqlType::LONG, None)],
                true,
            ),
            (
                "3w_sum_cnt",
                vec![
                    agg(Function::Sum, &v_arg, SqlType::LONG, None),
                    agg(Function::CountStar, &[], SqlType::LONG, None),
                ],
                true,
            ),
            (
                "4w_two_sums",
                vec![
                    agg(Function::Sum, &v_arg, SqlType::LONG, None),
                    agg(Function::CountStar, &[], SqlType::LONG, None),
                    agg(Function::Count, &v_arg, SqlType::LONG, None),
                ],
                true,
            ),
            (
                "5w_three_aggs",
                vec![
                    agg(Function::Sum, &v_arg, SqlType::LONG, None),
                    agg(Function::CountStar, &[], SqlType::LONG, None),
                    agg(Function::Count, &v_arg, SqlType::LONG, None),
                    agg(Function::Count, &f_arg, SqlType::LONG, None),
                ],
                true,
            ),
            (
                "generic_min_max_fsum",
                vec![
                    agg(Function::Min, &v_arg, SqlType::LONG, None),
                    agg(Function::Max, &v_arg, SqlType::LONG, None),
                    agg(Function::Sum, &f_arg, SqlType::DOUBLE, None),
                ],
                false,
            ),
        ];

        for &isa in Isa::ALL {
            if !isa.is_supported() {
                continue;
            }
            let tier = Tier::new(isa).unwrap();
            for (name, calls, expected_u64_add) in cases {
                let spec = shared(
                    GroupSpec::new(&[(0, SqlType::INT)], calls, &alloc).unwrap(),
                    &alloc,
                );
                assert_eq!(
                    spec.is_all_u64_add_merge, *expected_u64_add,
                    "is_all_u64_add_merge mismatch for {name}"
                );
                let g = Grouping::new(Arc::clone(&spec), 5, 0, 0, &alloc).unwrap();
                g.set_expected_rows(200_000);
                g.set_key_cardinality_bound(32_000);
                let mut empty_drv =
                    GroupDriver::new_with_tier(Arc::clone(&spec), tier, &alloc).unwrap();
                for d in 0..4 {
                    let mut drv =
                        GroupDriver::new_with_tier(Arc::clone(&spec), tier, &alloc).unwrap();
                    let cols = [
                        fixed_col(&d_keys[d], SqlType::INT),
                        fixed_col(&d_vals[d], SqlType::LONG),
                        fixed_col(&d_f64[d], SqlType::DOUBLE),
                    ];
                    unsafe {
                        drv.push(
                            &g,
                            &GroupInput {
                                columns: &cols,
                                rows: d_keys[d].len(),
                                tokens: Tokens::From(0),
                                lasting: &[],
                            },
                        )
                    }
                    .unwrap();
                    g.finish(&mut drv).unwrap();
                }
                g.finish(&mut empty_drv).unwrap();

                let (rounds, max_tasks) = run_merge_rounds(&g, &spec, tier, &alloc, 4);
                assert_eq!(
                    rounds, 1,
                    "{name}/{isa:?} must merge in 1 parallel slice round"
                );
                assert!(
                    max_tasks >= 2,
                    "{name}/{isa:?} must produce multiple slices"
                );
                assert_eq!(g.count().unwrap(), oracle_cnt.len(), "{name}/{isa:?} count");

                let got = read_i32_map(&g, &spec, &alloc);
                assert_eq!(got.len(), oracle_cnt.len(), "{name}/{isa:?} rows");
                for (&k, &exp_c) in &oracle_cnt {
                    let vals = got.get(&k).expect("missing key");
                    match *name {
                        "0w_distinct" => assert!(vals.is_empty()),
                        "1w_cnt" => {
                            let c = i64::from_le_bytes(
                                vals[0].as_ref().unwrap()[..].try_into().unwrap(),
                            );
                            assert_eq!(c, exp_c, "{name}/{isa:?} key={k:?}");
                        }
                        "2w_sum" => {
                            let s = i64::from_le_bytes(
                                vals[0].as_ref().unwrap()[..].try_into().unwrap(),
                            );
                            assert_eq!(s, oracle_sum[&k], "{name}/{isa:?} key={k:?}");
                        }
                        "3w_sum_cnt" => {
                            let s = i64::from_le_bytes(
                                vals[0].as_ref().unwrap()[..].try_into().unwrap(),
                            );
                            let c = i64::from_le_bytes(
                                vals[1].as_ref().unwrap()[..].try_into().unwrap(),
                            );
                            assert_eq!((s, c), (oracle_sum[&k], exp_c), "{name}/{isa:?} key={k:?}");
                        }
                        "4w_two_sums" | "5w_three_aggs" => {
                            let s = i64::from_le_bytes(
                                vals[0].as_ref().unwrap()[..].try_into().unwrap(),
                            );
                            let c = i64::from_le_bytes(
                                vals[1].as_ref().unwrap()[..].try_into().unwrap(),
                            );
                            let c2 = i64::from_le_bytes(
                                vals[2].as_ref().unwrap()[..].try_into().unwrap(),
                            );
                            assert_eq!((s, c, c2), (oracle_sum[&k], exp_c, exp_c));
                        }
                        "generic_min_max_fsum" => {
                            let mn = i64::from_le_bytes(
                                vals[0].as_ref().unwrap()[..].try_into().unwrap(),
                            );
                            let mx = i64::from_le_bytes(
                                vals[1].as_ref().unwrap()[..].try_into().unwrap(),
                            );
                            let fs = f64::from_le_bytes(
                                vals[2].as_ref().unwrap()[..].try_into().unwrap(),
                            );
                            assert_eq!((mn, mx), (oracle_min[&k], oracle_max[&k]));
                            assert!((fs - oracle_fsum[&k]).abs() < 1e-6);
                        }
                        _ => unreachable!(),
                    }
                }
            }
        }

        drop(alloc);
        assert_eq!(tas.rss_mem_used(), 0);
    }

    #[test]
    fn array_slice_word64_extreme_i64_max_and_count_only() {
        let tas = TestAllocatorState::new();
        let alloc = tas.allocator();
        let calls = [agg(Function::CountStar, &[], SqlType::LONG, None)];

        // Test `i64::MAX` boundary where `first + len == (i64::MAX as i128) + 1`, plus `i64::MIN` (NULL).
        let spec = shared(
            GroupSpec::new(&[(0, SqlType::LONG)], &calls, &alloc).unwrap(),
            &alloc,
        );
        let g = Grouping::new(Arc::clone(&spec), 2, 0, 0, &alloc).unwrap();
        g.set_expected_rows(120_000);
        g.set_key_cardinality_bound(16_000);
        let mut oracle: HashMap<Option<i64>, i64> = HashMap::new();
        for d in 0..2 {
            let mut drv = GroupDriver::new(Arc::clone(&spec), &alloc).unwrap();
            let mut keys = Vec::with_capacity(20_001);
            for _rep in 0..2 {
                for off in 0..10_000i64 {
                    let k = i64::MAX - off - (d * 1_000) as i64;
                    keys.push(k);
                    *oracle.entry(Some(k)).or_insert(0) += 1;
                }
            }
            keys.push(i64::MIN);
            *oracle.entry(None).or_insert(0) += 1;
            let cols = [fixed_col(&keys, SqlType::LONG)];
            unsafe {
                drv.push(
                    &g,
                    &GroupInput {
                        columns: &cols,
                        rows: keys.len(),
                        tokens: Tokens::From(0),
                        lasting: &[],
                    },
                )
            }
            .unwrap();
            g.finish(&mut drv).unwrap();
        }
        let (rounds, _) = run_merge_rounds(&g, &spec, Tier::detect(), &alloc, 2);
        assert_eq!(rounds, 1);
        assert_eq!(g.count().unwrap(), oracle.len());

        let mut reader = GroupReader::new(Arc::clone(&spec), None, &alloc).unwrap();
        let mut batch = RowBatch::new(&alloc);
        let mut got = HashMap::new();
        for part in 0..g.parts().unwrap() {
            reader.begin(part);
            loop {
                let p = unsafe { reader.next(&g, &mut batch) }.unwrap();
                for row in read(batch.columns(), batch.rows()) {
                    let k = row[0]
                        .as_ref()
                        .map(|b| i64::from_le_bytes(b[..].try_into().unwrap()))
                        .filter(|&v| v != i64::MIN);
                    let c = i64::from_le_bytes(row[1].as_ref().unwrap()[..].try_into().unwrap());
                    assert!(got.insert(k, c).is_none());
                }
                if p == Progress::NeedsInput {
                    break;
                }
            }
        }
        assert_eq!(got, oracle);

        // CountOnly mode via `count_array_slice` (zero allocation output, includes sentinel).
        let spec_co = shared(
            GroupSpec::new(&[(0, SqlType::LONG)], &[], &alloc).unwrap(),
            &alloc,
        );
        let g_co = Grouping::new_count_only(Arc::clone(&spec_co), 2, 0, 0, &alloc).unwrap();
        g_co.set_expected_rows(120_000);
        g_co.set_key_cardinality_bound(16_000);
        for d in 0..2 {
            let mut drv = GroupDriver::new(Arc::clone(&spec_co), &alloc).unwrap();
            let mut keys: Vec<i64> = (0..10_000i64)
                .map(|off| i64::MAX - off - (d * 1_000) as i64)
                .collect();
            keys.push(i64::MIN);
            let cols = [fixed_col(&keys, SqlType::LONG)];
            unsafe {
                drv.push(
                    &g_co,
                    &GroupInput {
                        columns: &cols,
                        rows: keys.len(),
                        tokens: Tokens::From(0),
                        lasting: &[],
                    },
                )
            }
            .unwrap();
            g_co.finish(&mut drv).unwrap();
        }
        let (rounds_co, tasks_co) = run_merge_rounds(&g_co, &spec_co, Tier::detect(), &alloc, 2);
        assert_eq!(rounds_co, 1);
        assert!(tasks_co >= 2);
        assert_eq!(g_co.count().unwrap(), oracle.len());
        assert_eq!(g_co.parts().unwrap(), 0);

        drop((batch, reader, g, g_co, spec, spec_co, alloc));
        assert_eq!(tas.rss_mem_used(), 0);
    }

    #[test]
    fn array_slice_fused_topn_outer_agg_consume_whole_slice_and_part_distinct() {
        let tas = TestAllocatorState::new();
        let alloc = tas.allocator();
        let v_arg = [(1u32, SqlType::LONG)];
        let calls = [
            agg(Function::Sum, &v_arg, SqlType::LONG, None),
            agg(Function::CountStar, &[], SqlType::LONG, None),
        ];
        let spec = shared(
            GroupSpec::new(&[(0, SqlType::INT)], &calls, &alloc).unwrap(),
            &alloc,
        );

        let n_groups = 20_000i32;
        let mut oracle: HashMap<i32, (i64, i64)> = HashMap::new();
        let mut per_drv_k = vec![Vec::new(); 4];
        let mut per_drv_v = vec![Vec::new(); 4];
        for d in 0..4usize {
            for r in 0..50_000usize {
                let k = ((r + d * 137) % n_groups as usize) as i32;
                let v = ((k as i64) * 5 + d as i64) & 0xFFFF;
                per_drv_k[d].push(k);
                per_drv_v[d].push(v);
                let e = oracle.entry(k).or_insert((0, 0));
                e.0 += v;
                e.1 += 1;
            }
        }

        // 1. Multi-driver FusedTopN through parallel `Step::MergeArraySlices`.
        {
            let out_cols = [
                TypedColumn { column: 0, ty: SqlType::INT.code() },
                TypedColumn { column: 1, ty: SqlType::LONG.code() },
                TypedColumn { column: 2, ty: SqlType::LONG.code() },
            ];
            let key_desc = [KeyDesc {
                column: 1,
                ty: SqlType::LONG.code(),
                flags: key_flags::DESC,
                symbol_count: 0,
            }];
            let order_spec = order_by::Spec {
                keys: &key_desc,
                dictionaries: &[0],
                columns: &out_cols,
                locator: None,
                has_ids: false,
                tie_mask: 0,
                is_reversed: false,
                limit: Limit { rows: 15, is_first: true, is_presorted: false },
                skip_first: 0,
                skip_last: 0,
                drivers: 4,
                expected_rows: 0,
            };
            let g_top =
                unsafe { Grouping::new_topn(Arc::clone(&spec), &order_spec, &[], 4, 0, 0, &alloc) }
                    .unwrap();
            g_top.set_expected_rows(200_000);
            g_top.set_key_cardinality_bound(24_000);
            for d in 0..4 {
                let mut drv = GroupDriver::new(Arc::clone(&spec), &alloc).unwrap();
                let cols = [
                    fixed_col(&per_drv_k[d], SqlType::INT),
                    fixed_col(&per_drv_v[d], SqlType::LONG),
                ];
                unsafe {
                    drv.push(
                        &g_top,
                        &GroupInput {
                            columns: &cols,
                            rows: per_drv_k[d].len(),
                            tokens: Tokens::From(0),
                            lasting: &[],
                        },
                    )
                }
                .unwrap();
                g_top.finish(&mut drv).unwrap();
            }
            let (rounds, max_tasks) = run_merge_rounds(&g_top, &spec, Tier::detect(), &alloc, 4);
            assert!(rounds >= 1 && max_tasks >= 2);
            assert_eq!(g_top.count().unwrap(), oracle.len());
            assert_eq!(g_top.topn_rows().unwrap(), 15);
            let mut ob = RowBatch::new(&alloc);
            g_top.topn_read(0, 15, &mut ob).unwrap();
            let mut expected_top: Vec<i64> = oracle.values().map(|&(s, _)| s).collect();
            expected_top.sort_unstable_by(|a, b| b.cmp(a));
            for (rank, row) in read(ob.columns(), ob.rows()).iter().enumerate() {
                let k = i32::from_le_bytes(row[0].as_ref().unwrap()[..].try_into().unwrap());
                let s = i64::from_le_bytes(row[1].as_ref().unwrap()[..].try_into().unwrap());
                let c = i64::from_le_bytes(row[2].as_ref().unwrap()[..].try_into().unwrap());
                assert_eq!(s, expected_top[rank]);
                assert_eq!(oracle.get(&k), Some(&(s, c)));
            }
        }

        // 2. Item 1.4.1: Single-driver `whole.rows > PARALLEL_GROUPS` with `drivers == 4` and
        //    `FusedOuterAgg` MUST fan out via parallel `Task::ConsumeWholeSlice` tasks instead of
        //    single-threaded `Step::ConsumeWhole`!
        {
            let outer_calls = [
                agg(Function::Sum, &[(1, SqlType::LONG)], SqlType::LONG, None),
                agg(Function::CountStar, &[], SqlType::LONG, None),
            ];
            let outer_spec = shared(GroupSpec::new(&[], &outer_calls, &alloc).unwrap(), &alloc);
            let g_out = unsafe {
                Grouping::new_outer_agg(
                    Arc::clone(&spec),
                    Arc::clone(&outer_spec),
                    &[],
                    &[],
                    4,
                    0,
                    0,
                    &alloc,
                )
            }
            .unwrap();
            g_out.set_expected_rows(200_000);
            g_out.set_key_cardinality_bound(24_000);
            let mut d0 = GroupDriver::new(Arc::clone(&spec), &alloc).unwrap();
            let cols = [
                fixed_col(&per_drv_k[0], SqlType::INT),
                fixed_col(&per_drv_v[0], SqlType::LONG),
            ];
            unsafe {
                d0.push(
                    &g_out,
                    &GroupInput {
                        columns: &cols,
                        rows: per_drv_k[0].len(),
                        tokens: Tokens::From(0),
                        lasting: &[],
                    },
                )
            }
            .unwrap();
            g_out.finish(&mut d0).unwrap();
            let (rounds, max_tasks) = run_merge_rounds(&g_out, &spec, Tier::detect(), &alloc, 4);
            assert!(
                rounds >= 1 && max_tasks >= 2,
                "single-driver 12K-group FusedOuterAgg with 4 workers must fan out via ConsumeWholeSlice"
            );
            assert_eq!(g_out.count().unwrap(), n_groups as usize);
            let mut ob = RowBatch::new(&alloc);
            g_out.outer_read(&mut ob).unwrap();
            let rows = read(ob.columns(), ob.rows());
            assert_eq!(rows.len(), 1);
            let got_sum = i64::from_le_bytes(rows[0][0].as_ref().unwrap()[..].try_into().unwrap());
            let got_cnt = i64::from_le_bytes(rows[0][1].as_ref().unwrap()[..].try_into().unwrap());
            let exp_sum: i64 = per_drv_v[0].iter().sum();
            assert_eq!((got_sum, got_cnt), (exp_sum, n_groups as i64));
        }

        // 3. Item 1.4.2: `GROUP BY INT, COUNT(DISTINCT LONG)` (`part_distinct`) with >= 4K groups
        //    across 4 drivers MUST NOT enter 1T `bits == 0` direct array merge; it uses `bits > 0`!
        {
            let cd_calls = [agg(Function::CountDistinct, &v_arg, SqlType::LONG, None)];
            let cd_spec = shared(
                GroupSpec::new(&[(0, SqlType::INT)], &cd_calls, &alloc).unwrap(),
                &alloc,
            );
            let g_cd = Grouping::new(Arc::clone(&cd_spec), 4, 0, 0, &alloc).unwrap();
            g_cd.set_expected_rows(200_000);
            g_cd.set_key_cardinality_bound(8_000);
            let mut cd_oracle: HashMap<i32, std::collections::HashSet<i64>> = HashMap::new();
            for d in 0..4usize {
                let mut drv = GroupDriver::new(Arc::clone(&cd_spec), &alloc).unwrap();
                let mut ks = Vec::with_capacity(40_000);
                let mut vs = Vec::with_capacity(40_000);
                for r in 0..40_000usize {
                    let k = (r % 6_000) as i32;
                    let v = ((r / 6_000) * 7 + d) as i64;
                    ks.push(k);
                    vs.push(v);
                    cd_oracle.entry(k).or_default().insert(v);
                }
                let cols = [fixed_col(&ks, SqlType::INT), fixed_col(&vs, SqlType::LONG)];
                unsafe {
                    drv.push(
                        &g_cd,
                        &GroupInput {
                            columns: &cols,
                            rows: ks.len(),
                            tokens: Tokens::From(0),
                            lasting: &[],
                        },
                    )
                }
                .unwrap();
                g_cd.finish(&mut drv).unwrap();
            }
            let (rounds, max_tasks) = run_merge_rounds(&g_cd, &cd_spec, Tier::detect(), &alloc, 4);
            assert!(rounds >= 1 && max_tasks >= 2);
            assert_eq!(g_cd.count().unwrap(), cd_oracle.len());
            let got = read_i32_map(&g_cd, &cd_spec, &alloc);
            for (k, set) in &cd_oracle {
                let c =
                    i64::from_le_bytes(got[&Some(*k)][0].as_ref().unwrap()[..].try_into().unwrap());
                assert_eq!(c as usize, set.len());
            }
        }

        drop((spec, alloc));
        assert_eq!(tas.rss_mem_used(), 0);
    }

    #[test]
    fn array_slice_cyclic_warmup_fold_renew_and_tight_oom_zero_leaks() {
        let tas = TestAllocatorState::new();
        let alloc = tas.allocator();
        let v_arg = [(1u32, SqlType::LONG)];
        let calls = [
            agg(Function::Sum, &v_arg, SqlType::LONG, None),
            agg(Function::CountStar, &[], SqlType::LONG, None),
        ];
        let spec = shared(
            GroupSpec::new(&[(0, SqlType::INT)], &calls, &alloc).unwrap(),
            &alloc,
        );

        // Cyclic 16K INT keys WITHOUT `key_cardinality_bound`: drivers spill a small warmup cycle
        // before `Sample` recaptures into dense `Array`, then `GroupDriver::finish()` folds warmup
        // spills back into `Array` so Stage-2 runs 1-round parallel `MergeArraySlices`!
        let mut g = Grouping::new(Arc::clone(&spec), 4, 0, 0, &alloc).unwrap();
        let mut drivers: Vec<GroupDriver> = (0..4)
            .map(|_| GroupDriver::new(Arc::clone(&spec), &alloc).unwrap())
            .collect();

        for exec in 0..2 {
            if exec == 1 {
                let mut excess = Excess::new(0);
                g.renew(4, &mut excess);
                for drv in &mut drivers {
                    drv.renew(&mut g, &mut excess);
                }
            }
            g.set_expected_rows(320_000);
            let mut oracle: HashMap<i32, (i64, i64)> = HashMap::new();
            for (d, drv) in drivers.iter_mut().enumerate() {
                let mut ks = Vec::with_capacity(80_000);
                let mut vs = Vec::with_capacity(80_000);
                for r in 0..80_000usize {
                    let k = ((r + d * 1_000) % 16_000) as i32 + exec * 100;
                    let v = (k as i64) + (d as i64);
                    ks.push(k);
                    vs.push(v);
                    let e = oracle.entry(k).or_insert((0, 0));
                    e.0 += v;
                    e.1 += 1;
                }
                for off in (0..ks.len()).step_by(2_048) {
                    let end = (off + 2_048).min(ks.len());
                    let cols = [
                        fixed_col(&ks[off..end], SqlType::INT),
                        fixed_col(&vs[off..end], SqlType::LONG),
                    ];
                    unsafe {
                        drv.push(
                            &g,
                            &GroupInput {
                                columns: &cols,
                                rows: end - off,
                                tokens: Tokens::From(0),
                                lasting: &[],
                            },
                        )
                    }
                    .unwrap();
                }
                g.finish(drv).unwrap();
            }
            let (rounds, max_tasks) = run_merge_rounds(&g, &spec, Tier::detect(), &alloc, 4);
            assert_eq!(
                rounds, 1,
                "exec={exec} warmup fold must reach 1-round array slice merge"
            );
            assert!(max_tasks >= 4);
            assert_eq!(g.count().unwrap(), oracle.len());
            let got = read_i32_map(&g, &spec, &alloc);
            assert_eq!(got.len(), oracle.len());
            for (&k, &(es, ec)) in &oracle {
                let vals = &got[&Some(k)];
                let s = i64::from_le_bytes(vals[0].as_ref().unwrap()[..].try_into().unwrap());
                let c = i64::from_le_bytes(vals[1].as_ref().unwrap()[..].try_into().unwrap());
                assert_eq!((s, c), (es, ec));
            }
        }
        drop((drivers, g, spec, alloc));
        assert_eq!(tas.rss_mem_used(), 0);

        // Tight query memory limit OOM sweep: zero leaks whether array slice merge runs,
        // falls back to `MergeTables`, or returns `OutOfMemory`.
        for &limit in &[128 << 10, 512 << 10, 2 << 20, 4 << 20] {
            let tas_lim = TestAllocatorState::new().with_memory_tracker();
            tas_lim.set_tracker_limit(limit);
            let alloc_lim = tas_lim.allocator();
            if let Ok(spec_raw) = GroupSpec::new(&[(0, SqlType::INT)], &calls, &alloc_lim) {
                if let Ok(spec_lim) = Arc::try_new_in(spec_raw, alloc_lim.clone()) {
                    if let Ok(g_lim) = Grouping::new(Arc::clone(&spec_lim), 4, 0, 0, &alloc_lim) {
                        g_lim.set_expected_rows(160_000);
                        g_lim.set_key_cardinality_bound(10_000);
                        let ks: Vec<i32> = (0..40_000i32).map(|i| i % 8_000).collect();
                        let vs: Vec<i64> = vec![1; ks.len()];
                        let mut ok = true;
                        for _ in 0..4 {
                            if let Ok(mut drv) = GroupDriver::new(Arc::clone(&spec_lim), &alloc_lim)
                            {
                                let cols =
                                    [fixed_col(&ks, SqlType::INT), fixed_col(&vs, SqlType::LONG)];
                                if unsafe {
                                    drv.push(
                                        &g_lim,
                                        &GroupInput {
                                            columns: &cols,
                                            rows: ks.len(),
                                            tokens: Tokens::From(0),
                                            lasting: &[],
                                        },
                                    )
                                }
                                .is_err()
                                    || g_lim.finish(&mut drv).is_err()
                                {
                                    ok = false;
                                    break;
                                }
                            } else {
                                ok = false;
                                break;
                            }
                        }
                        if ok {
                            while let Ok(RoundStep::Tasks(tasks)) = g_lim.next_round_step() {
                                if tasks == 0 {
                                    break;
                                }
                                if let Ok(mut drv) =
                                    GroupDriver::new(Arc::clone(&spec_lim), &alloc_lim)
                                {
                                    for t in 0..tasks {
                                        if g_lim.merge(&mut drv, t).is_err() {
                                            break;
                                        }
                                    }
                                } else {
                                    break;
                                }
                            }
                        }
                    }
                }
            }
            drop(alloc_lim);
            assert_eq!(
                tas_lim.rss_mem_used(),
                0,
                "memory leak under tight query_limit={limit}"
            );
        }
    }

    #[test]
    fn array_slice_sum_null_wrap_int_and_counted_semantics() {
        let tas = TestAllocatorState::new();
        let alloc = tas.allocator();

        // 1. `SUM(LONG)` (`is_all_u64_add_merge == true`):
        //    - key 0: all-NULL across both drivers -> NULL (`LONG_NULL`)
        //    - key 1: `i64::MAX` on driver 0 + `2` on driver 1 -> wraps to `i64::MIN + 1`
        //    - key 2: `i64::MAX` on driver 0 + `1` on driver 1 -> wraps to `i64::MIN` (raw bits)
        //    - keys 3..5_000: normal values so >= PARALLEL_GROUPS enters `MergeArraySlices`.
        {
            let v_arg = [(1u32, SqlType::LONG)];
            let calls = [agg(Function::Sum, &v_arg, SqlType::LONG, None)];
            let spec = shared(
                GroupSpec::new(&[(0, SqlType::INT)], &calls, &alloc).unwrap(),
                &alloc,
            );
            assert!(spec.is_all_u64_add_merge);
            let mut k0 = vec![0i32, 1, 2];
            let mut v0 = vec![i64::MIN, i64::MAX, i64::MAX];
            let mut k1 = vec![0i32, 1, 2];
            let mut v1 = vec![i64::MIN, 2, 1];
            for k in 3..10_000i32 {
                k0.push(k);
                v0.push(k as i64);
                k1.push(k);
                v1.push((k as i64) * 2);
            }
            let g = Grouping::new(Arc::clone(&spec), 2, 0, 0, &alloc).unwrap();
            g.set_expected_rows(40_000);
            g.set_key_cardinality_bound(12_000);
            for (ks, vs) in [(&k0, &v0), (&k1, &v1)] {
                let mut drv = GroupDriver::new(Arc::clone(&spec), &alloc).unwrap();
                let cols = [fixed_col(ks, SqlType::INT), fixed_col(vs, SqlType::LONG)];
                unsafe {
                    drv.push(
                        &g,
                        &GroupInput {
                            columns: &cols,
                            rows: ks.len(),
                            tokens: Tokens::From(0),
                            lasting: &[],
                        },
                    )
                }
                .unwrap();
                g.finish(&mut drv).unwrap();
            }
            let (rounds, max_tasks) = run_merge_rounds(&g, &spec, Tier::detect(), &alloc, 2);
            assert_eq!(rounds, 1);
            assert!(max_tasks >= 2);
            let got = read_i32_map(&g, &spec, &alloc);
            let sum_null =
                i64::from_le_bytes(got[&Some(0)][0].as_ref().unwrap()[..].try_into().unwrap());
            assert_eq!(sum_null, i64::MIN, "all-NULL SUM(LONG) must stay LONG_NULL");
            let wrap1 =
                i64::from_le_bytes(got[&Some(1)][0].as_ref().unwrap()[..].try_into().unwrap());
            assert_eq!(wrap1, i64::MIN + 1);
            // Wrapping to `i64::MIN` produces the `LONG_NULL` sentinel in QuestDB's LONG encoding.
            let wrap2 =
                i64::from_le_bytes(got[&Some(2)][0].as_ref().unwrap()[..].try_into().unwrap());
            assert_eq!(wrap2, i64::MIN);
            let norm =
                i64::from_le_bytes(got[&Some(100)][0].as_ref().unwrap()[..].try_into().unwrap());
            assert_eq!(norm, 300);
        }

        // 2. `SUM(INT)` alone (`is_all_u64_add_merge == false`, `SumNarrow<i32>` generic merge)
        //    vs `SUM(INT) + COUNT(INT)` (`SumCounted<i32>`, `is_all_u64_add_merge == true`).
        for with_count in [false, true] {
            let v_arg = [(1u32, SqlType::INT)];
            let calls_one = [agg(Function::Sum, &v_arg, SqlType::LONG, None)];
            let calls_two = [
                agg(Function::Sum, &v_arg, SqlType::LONG, None),
                agg(Function::Count, &v_arg, SqlType::LONG, None),
            ];
            let spec = shared(
                GroupSpec::new(
                    &[(0, SqlType::INT)],
                    if with_count { &calls_two } else { &calls_one },
                    &alloc,
                )
                .unwrap(),
                &alloc,
            );
            assert_eq!(spec.is_all_u64_add_merge, with_count);
            let g = Grouping::new(Arc::clone(&spec), 2, 0, 0, &alloc).unwrap();
            g.set_expected_rows(40_000);
            g.set_key_cardinality_bound(12_000);

            let mut k0 = vec![0i32, 1];
            let mut v0 = vec![i32::MIN, i32::MAX];
            let mut k1 = vec![0i32, 1];
            let mut v1 = vec![i32::MIN, i32::MAX];
            for k in 2..10_000i32 {
                k0.push(k);
                v0.push(k);
                k1.push(k);
                v1.push(if k % 2 == 0 { i32::MIN } else { k * 3 });
            }
            for (ks, vs) in [(&k0, &v0), (&k1, &v1)] {
                let mut drv = GroupDriver::new(Arc::clone(&spec), &alloc).unwrap();
                let cols = [fixed_col(ks, SqlType::INT), fixed_col(vs, SqlType::INT)];
                unsafe {
                    drv.push(
                        &g,
                        &GroupInput {
                            columns: &cols,
                            rows: ks.len(),
                            tokens: Tokens::From(0),
                            lasting: &[],
                        },
                    )
                }
                .unwrap();
                g.finish(&mut drv).unwrap();
            }
            let (rounds, max_tasks) = run_merge_rounds(&g, &spec, Tier::detect(), &alloc, 2);
            assert_eq!(rounds, 1);
            assert!(max_tasks >= 2);
            let got = read_i32_map(&g, &spec, &alloc);
            let sum0 =
                i64::from_le_bytes(got[&Some(0)][0].as_ref().unwrap()[..].try_into().unwrap());
            assert_eq!(sum0, i64::MIN, "all-NULL SUM(INT) must stay LONG_NULL");
            let big =
                i64::from_le_bytes(got[&Some(1)][0].as_ref().unwrap()[..].try_into().unwrap());
            assert_eq!(big, (i32::MAX as i64) * 2);
            let even =
                i64::from_le_bytes(got[&Some(4)][0].as_ref().unwrap()[..].try_into().unwrap());
            assert_eq!(even, 4);
            let odd =
                i64::from_le_bytes(got[&Some(5)][0].as_ref().unwrap()[..].try_into().unwrap());
            assert_eq!(odd, 20);
            if with_count {
                let c0 =
                    i64::from_le_bytes(got[&Some(0)][1].as_ref().unwrap()[..].try_into().unwrap());
                let c4 =
                    i64::from_le_bytes(got[&Some(4)][1].as_ref().unwrap()[..].try_into().unwrap());
                let c5 =
                    i64::from_le_bytes(got[&Some(5)][1].as_ref().unwrap()[..].try_into().unwrap());
                assert_eq!((c0, c4, c5), (0, 1, 2));
            }
        }

        drop(alloc);
        assert_eq!(tas.rss_mem_used(), 0);
    }

    #[test]
    fn array_slice_extreme_int_long_and_ipv4_non_sentinel_keys() {
        let tas = TestAllocatorState::new();
        let alloc = tas.allocator();
        let calls = [agg(Function::CountStar, &[], SqlType::LONG, None)];

        // 1. INT keys starting at `i32::MIN + 1` plus NULL (`i32::MIN`) sentinel.
        {
            let spec = shared(
                GroupSpec::new(&[(0, SqlType::INT)], &calls, &alloc).unwrap(),
                &alloc,
            );
            let g = Grouping::new(Arc::clone(&spec), 2, 0, 0, &alloc).unwrap();
            g.set_expected_rows(40_000);
            g.set_key_cardinality_bound(12_000);
            let mut ks0: Vec<i32> = (0..10_000i32).map(|i| (i32::MIN + 1) + i).collect();
            ks0.push(i32::MIN);
            let mut ks1: Vec<i32> = (2_500..11_500i32).map(|i| (i32::MIN + 1) + i).collect();
            ks1.push(i32::MIN);
            for ks in [&ks0, &ks1] {
                let mut drv = GroupDriver::new(Arc::clone(&spec), &alloc).unwrap();
                let cols = [fixed_col(ks, SqlType::INT)];
                unsafe {
                    drv.push(
                        &g,
                        &GroupInput {
                            columns: &cols,
                            rows: ks.len(),
                            tokens: Tokens::From(0),
                            lasting: &[],
                        },
                    )
                }
                .unwrap();
                g.finish(&mut drv).unwrap();
            }
            let (rounds, max_tasks) = run_merge_rounds(&g, &spec, Tier::detect(), &alloc, 2);
            assert_eq!(rounds, 1);
            assert!(max_tasks >= 2);
            let got = read_i32_map(&g, &spec, &alloc);
            assert_eq!(got.len(), 11_501);
            let c_null =
                i64::from_le_bytes(got[&None][0].as_ref().unwrap()[..].try_into().unwrap());
            let c_min1 = i64::from_le_bytes(
                got[&Some(i32::MIN + 1)][0].as_ref().unwrap()[..]
                    .try_into()
                    .unwrap(),
            );
            let c_ovlp = i64::from_le_bytes(
                got[&Some(i32::MIN + 1 + 3_000)][0].as_ref().unwrap()[..]
                    .try_into()
                    .unwrap(),
            );
            assert_eq!((c_null, c_min1, c_ovlp), (2, 1, 2));
        }

        // 2. LONG keys starting at `i64::MIN + 1` plus NULL (`i64::MIN`) sentinel.
        {
            let spec = shared(
                GroupSpec::new(&[(0, SqlType::LONG)], &calls, &alloc).unwrap(),
                &alloc,
            );
            let g = Grouping::new(Arc::clone(&spec), 2, 0, 0, &alloc).unwrap();
            g.set_expected_rows(40_000);
            g.set_key_cardinality_bound(12_000);
            let mut ks0: Vec<i64> = (0..10_000i64).map(|i| (i64::MIN + 1) + i).collect();
            ks0.push(i64::MIN);
            let mut ks1: Vec<i64> = (2_500..11_500i64).map(|i| (i64::MIN + 1) + i).collect();
            ks1.push(i64::MIN);
            for ks in [&ks0, &ks1] {
                let mut drv = GroupDriver::new(Arc::clone(&spec), &alloc).unwrap();
                let cols = [fixed_col(ks, SqlType::LONG)];
                unsafe {
                    drv.push(
                        &g,
                        &GroupInput {
                            columns: &cols,
                            rows: ks.len(),
                            tokens: Tokens::From(0),
                            lasting: &[],
                        },
                    )
                }
                .unwrap();
                g.finish(&mut drv).unwrap();
            }
            let (rounds, max_tasks) = run_merge_rounds(&g, &spec, Tier::detect(), &alloc, 2);
            assert_eq!(rounds, 1);
            assert!(max_tasks >= 2);
            assert_eq!(g.count().unwrap(), 11_501);
            let mut reader = GroupReader::new(Arc::clone(&spec), None, &alloc).unwrap();
            let mut batch = RowBatch::new(&alloc);
            let mut got: HashMap<Option<i64>, i64> = HashMap::new();
            for part in 0..g.parts().unwrap() {
                reader.begin(part);
                loop {
                    let p = unsafe { reader.next(&g, &mut batch) }.unwrap();
                    for row in read(batch.columns(), batch.rows()) {
                        let k = row[0]
                            .as_ref()
                            .map(|b| i64::from_le_bytes(b[..].try_into().unwrap()))
                            .filter(|&v| v != i64::MIN);
                        let c =
                            i64::from_le_bytes(row[1].as_ref().unwrap()[..].try_into().unwrap());
                        assert!(got.insert(k, c).is_none());
                    }
                    if p == Progress::NeedsInput {
                        break;
                    }
                }
            }
            assert_eq!(got[&None], 2);
            assert_eq!(got[&Some(i64::MIN + 1)], 1);
            assert_eq!(got[&Some(i64::MIN + 1 + 3_000)], 2);
        }

        // 3. IPV4 (`Word32` where `0x8000_0000` is a valid non-sentinel key because `KeyShape::sentinel`
        //    is `i64::MIN`, not `i32::MIN`): verify dense `Array` handles `0x8000_0000` as a normal key.
        {
            let spec = shared(
                GroupSpec::new(&[(0, SqlType::IPV4)], &calls, &alloc).unwrap(),
                &alloc,
            );
            let g = Grouping::new(Arc::clone(&spec), 2, 0, 0, &alloc).unwrap();
            g.set_expected_rows(40_000);
            g.set_key_cardinality_bound(12_000);
            let ks0: Vec<u32> = (0..10_000u32).map(|i| 0x8000_0000u32 + i).collect();
            let ks1: Vec<u32> = (2_500..11_500u32).map(|i| 0x8000_0000u32 + i).collect();
            for ks in [&ks0, &ks1] {
                let mut drv = GroupDriver::new(Arc::clone(&spec), &alloc).unwrap();
                let cols = [fixed_col(ks, SqlType::IPV4)];
                unsafe {
                    drv.push(
                        &g,
                        &GroupInput {
                            columns: &cols,
                            rows: ks.len(),
                            tokens: Tokens::From(0),
                            lasting: &[],
                        },
                    )
                }
                .unwrap();
                g.finish(&mut drv).unwrap();
            }
            let (rounds, max_tasks) = run_merge_rounds(&g, &spec, Tier::detect(), &alloc, 2);
            assert_eq!(rounds, 1);
            assert!(max_tasks >= 2);
            assert_eq!(g.count().unwrap(), 11_500);
            let mut reader = GroupReader::new(Arc::clone(&spec), None, &alloc).unwrap();
            let mut batch = RowBatch::new(&alloc);
            let mut got: HashMap<u32, i64> = HashMap::new();
            for part in 0..g.parts().unwrap() {
                reader.begin(part);
                loop {
                    let p = unsafe { reader.next(&g, &mut batch) }.unwrap();
                    for row in read(batch.columns(), batch.rows()) {
                        let k =
                            u32::from_le_bytes(row[0].as_ref().unwrap()[..].try_into().unwrap());
                        let c =
                            i64::from_le_bytes(row[1].as_ref().unwrap()[..].try_into().unwrap());
                        assert!(got.insert(k, c).is_none());
                    }
                    if p == Progress::NeedsInput {
                        break;
                    }
                }
            }
            assert_eq!(got[&0x8000_0000u32], 1);
            assert_eq!(got[&(0x8000_0000u32 + 3_000)], 2);
            assert_eq!(got[&(0x8000_0000u32 + 11_499)], 1);
        }

        drop(alloc);
        assert_eq!(tas.rss_mem_used(), 0);
    }

    #[test]
    fn array_slice_and_consume_whole_resumable_not_done_and_cell_failed() {
        use crate::kernel::group::hash::MergeTaskStep;

        let tas = TestAllocatorState::new();
        let alloc = tas.allocator();
        let dec256 = SqlType::decimal(76, 0);
        let d_arg = [(1u32, dec256)];
        let err_pos = 42i32;
        let inner_calls = [AggregateCall {
            function: Function::Sum,
            args: &d_arg,
            result: dec256,
            params: &[err_pos as i64],
            condition: None,
            position: err_pos,
        }];
        let inner_spec = shared(
            GroupSpec::new(&[(0, SqlType::INT)], &inner_calls, &alloc).unwrap(),
            &alloc,
        );
        let outer_arg = [(1u32, dec256)];
        let outer_calls = [AggregateCall {
            function: Function::Sum,
            args: &outer_arg,
            result: dec256,
            params: &[err_pos as i64],
            condition: None,
            position: err_pos,
        }];
        let outer_spec = shared(GroupSpec::new(&[], &outer_calls, &alloc).unwrap(), &alloc);
        // `Decimal256` layout is big-endian `[u64; 4]`; `[0x1000_0000_0000_0000, 0, 0, 0]` is
        // ~7.2e75 < 10^76, so summing two distinct groups inside `FusedOuterAgg` overflows cleanly.
        let one = [0u64, 0, 0, 1];
        let huge = [0x1000_0000_0000_0000u64, 0, 0, 0];

        for (is_multi_driver, trigger_overflow) in
            [(true, false), (true, true), (false, false), (false, true)]
        {
            let g_out = unsafe {
                Grouping::new_outer_agg(
                    Arc::clone(&inner_spec),
                    Arc::clone(&outer_spec),
                    &[],
                    &[],
                    2,
                    0,
                    0,
                    &alloc,
                )
            }
            .unwrap();
            g_out.set_expected_rows(80_000);
            g_out.set_key_cardinality_bound(24_000);

            let n_groups = if is_multi_driver {
                10_000i32
            } else {
                18_000i32
            };
            let num_drivers = if is_multi_driver { 2 } else { 1 };
            for d in 0..num_drivers {
                let mut drv = GroupDriver::new(Arc::clone(&inner_spec), &alloc).unwrap();
                let mut ks: Vec<i32> = (0..n_groups).collect();
                let mut vs = vec![one; n_groups as usize];
                if trigger_overflow {
                    // Put `huge` on key 0 across both drivers (or twice on the single driver) so
                    // inner `SUM(DECIMAL256)` overflows during `write_chunk_step` inside
                    // `ArraySliceConsume` / `ConsumeWholeSlice` and propagates `CellFailed`.
                    vs[0] = huge;
                    if !is_multi_driver {
                        ks.push(0);
                        vs.push(huge);
                    }
                } else {
                    for (i, slot) in vs.iter_mut().enumerate() {
                        slot[3] = ((i + d) % 7 + 1) as u64;
                    }
                }
                let cols = [fixed_col(&ks, SqlType::INT), fixed_col(&vs, dec256)];
                unsafe {
                    drv.push(
                        &g_out,
                        &GroupInput {
                            columns: &cols,
                            rows: ks.len(),
                            tokens: Tokens::From(0),
                            lasting: &[],
                        },
                    )
                }
                .unwrap();
                g_out.finish(&mut drv).unwrap();
            }

            let mut workers = [
                GroupDriver::new(Arc::clone(&inner_spec), &alloc).unwrap(),
                GroupDriver::new(Arc::clone(&inner_spec), &alloc).unwrap(),
            ];
            let mut saw_cell_failed = false;
            loop {
                match g_out.next_round_step().unwrap() {
                    RoundStep::NotDone => continue,
                    RoundStep::CellFailed => {
                        saw_cell_failed = true;
                        break;
                    }
                    RoundStep::Tasks(0) => break,
                    RoundStep::Tasks(tasks) => {
                        assert!(tasks >= 2);
                        for task in 0..tasks {
                            let w = task % 2;
                            loop {
                                match g_out.merge_worker_step(&mut workers[w], task, w).unwrap() {
                                    MergeTaskStep::Done => break,
                                    MergeTaskStep::NotDone => {}
                                    MergeTaskStep::CellFailed => {
                                        saw_cell_failed = true;
                                        break;
                                    }
                                }
                            }
                            if saw_cell_failed {
                                break;
                            }
                        }
                        if saw_cell_failed {
                            break;
                        }
                    }
                }
            }
            assert_eq!(
                saw_cell_failed, trigger_overflow,
                "multi={is_multi_driver} overflow={trigger_overflow} cell_failed mismatch"
            );
            if !trigger_overflow {
                assert_eq!(g_out.count().unwrap(), n_groups as usize);
                let mut ob = RowBatch::new(&alloc);
                g_out.outer_read(&mut ob).unwrap();
                assert_eq!(ob.rows(), 1);
            } else {
                assert!(g_out.fused_failure().unwrap().is_some());
            }
        }

        // Also exercise resumable `MergeTaskStep::NotDone` yields inside `Task::ConsumeWholeSlice`
        // (single-driver `whole.rows > PARALLEL_GROUPS` with a growing inner aggregate).
        {
            let v_arg = [(1u32, SqlType::LONG)];
            let cd_inner = shared(
                GroupSpec::new(
                    &[(0, SqlType::INT)],
                    &[agg(Function::CountDistinct, &v_arg, SqlType::LONG, None)],
                    &alloc,
                )
                .unwrap(),
                &alloc,
            );
            let cd_outer = shared(
                GroupSpec::new(
                    &[],
                    &[agg(
                        Function::Sum,
                        &[(1, SqlType::LONG)],
                        SqlType::LONG,
                        None,
                    )],
                    &alloc,
                )
                .unwrap(),
                &alloc,
            );
            let g_cd = unsafe {
                Grouping::new_outer_agg(
                    Arc::clone(&cd_inner),
                    Arc::clone(&cd_outer),
                    &[],
                    &[],
                    2,
                    0,
                    0,
                    &alloc,
                )
            }
            .unwrap();
            g_cd.set_expected_rows(60_000);
            g_cd.set_key_cardinality_bound(24_000);
            let n_groups = 18_000i32;
            let mut drv = GroupDriver::new(Arc::clone(&cd_inner), &alloc).unwrap();
            let ks: Vec<i32> = (0..n_groups).collect();
            let vs: Vec<i64> = (0..n_groups).map(|k| (k % 13) as i64).collect();
            let cols = [fixed_col(&ks, SqlType::INT), fixed_col(&vs, SqlType::LONG)];
            unsafe {
                drv.push(
                    &g_cd,
                    &GroupInput {
                        columns: &cols,
                        rows: ks.len(),
                        tokens: Tokens::From(0),
                        lasting: &[],
                    },
                )
            }
            .unwrap();
            g_cd.finish(&mut drv).unwrap();
            let mut workers = [
                GroupDriver::new(Arc::clone(&cd_inner), &alloc).unwrap(),
                GroupDriver::new(Arc::clone(&cd_inner), &alloc).unwrap(),
            ];
            let mut saw_not_done = false;
            loop {
                match g_cd.next_round_step().unwrap() {
                    RoundStep::NotDone => continue,
                    RoundStep::CellFailed => panic!("unexpected CellFailed"),
                    RoundStep::Tasks(0) => break,
                    RoundStep::Tasks(tasks) => {
                        assert!(tasks >= 2);
                        for task in 0..tasks {
                            let w = task % 2;
                            loop {
                                match g_cd.merge_worker_step(&mut workers[w], task, w).unwrap() {
                                    MergeTaskStep::Done => break,
                                    MergeTaskStep::NotDone => saw_not_done = true,
                                    MergeTaskStep::CellFailed => panic!("unexpected CellFailed"),
                                }
                            }
                        }
                    }
                }
            }
            assert!(
                saw_not_done,
                "ConsumeWholeSlice with growing agg must yield MergeTaskStep::NotDone"
            );
            assert_eq!(g_cd.count().unwrap(), n_groups as usize);
            let mut ob = RowBatch::new(&alloc);
            g_cd.outer_read(&mut ob).unwrap();
            let rows = read(ob.columns(), ob.rows());
            assert_eq!(rows.len(), 1);
            let total = i64::from_le_bytes(rows[0][0].as_ref().unwrap()[..].try_into().unwrap());
            assert_eq!(total, n_groups as i64);
        }

        drop((inner_spec, outer_spec, alloc));
        assert_eq!(tas.rss_mem_used(), 0);
    }

    #[test]
    fn array_merge_single_hole_in_dense_tile_and_generic_states_all_tiers() {
        let tas = TestAllocatorState::new();
        let alloc = tas.allocator();

        // Exercise both pure u64-add (with 1 missing key in a 1024-key dense tile to hit the
        // precomputed-mask general prefetched path!) and generic fixed-size states (`SUM(DOUBLE)`
        // + `MIN(LONG)`), plus parallel `free_part` deferred source cleanup.
        let calls_u64 = [
            AggregateCall {
                function: Function::CountStar,
                args: &[],
                result: SqlType::LONG,
                params: &[],
                condition: None,
                position: 0,
            },
            AggregateCall {
                function: Function::Sum,
                args: &[(1, SqlType::LONG)],
                result: SqlType::LONG,
                params: &[],
                condition: None,
                position: 1,
            },
        ];
        let calls_generic = [
            AggregateCall {
                function: Function::Sum,
                args: &[(1, SqlType::DOUBLE)],
                result: SqlType::DOUBLE,
                params: &[],
                condition: None,
                position: 0,
            },
            AggregateCall {
                function: Function::Min,
                args: &[(2, SqlType::LONG)],
                result: SqlType::LONG,
                params: &[],
                condition: None,
                position: 1,
            },
        ];
        let spec_u64 = shared(
            GroupSpec::new(&[(0, SqlType::INT)], &calls_u64, &alloc).unwrap(),
            &alloc,
        );
        let spec_gen = shared(
            GroupSpec::new(&[(0, SqlType::INT)], &calls_generic, &alloc).unwrap(),
            &alloc,
        );
        assert!(spec_u64.is_all_u64_add_merge);
        assert!(!spec_gen.is_all_u64_add_merge);

        let n_keys = 12_000usize;
        // 4 drivers where each driver drops 1 key per 1024-key tile (so the union is 100% dense
        // across every tile, while each individual driver triggers `all_present == false`!).
        let mut oracle_u64: HashMap<i32, (i64, i64)> = HashMap::with_capacity(n_keys);
        let mut oracle_gen: HashMap<i32, (f64, i64)> = HashMap::with_capacity(n_keys);
        let mut drv_keys: Vec<Vec<i32>> = vec![Vec::new(); 4];
        let mut drv_vals: Vec<Vec<i64>> = vec![Vec::new(); 4];
        let mut drv_dbls: Vec<Vec<f64>> = vec![Vec::new(); 4];
        for d in 0..4usize {
            let mut rng = StdRng::seed_from_u64(0x600D_0000 + d as u64);
            let mut ks: Vec<i32> = (0..n_keys as i32)
                .filter(|&k| (k as usize) % 1_024 != d * 17 + 5)
                .collect();
            // Shuffle into random ticket order to exercise random-gather prefetching.
            for i in (1..ks.len()).rev() {
                let j = rng.random_range(0..=i);
                ks.swap(i, j);
            }
            // Add NULL sentinel on drivers 1 and 3.
            if d % 2 == 1 {
                ks.push(i32::MIN);
            }
            for &k in &ks {
                let v = (k.wrapping_mul(3) as i64) + (d as i64 * 100) + 1;
                let f = ((k & 255) as f64) * 0.5 + d as f64;
                drv_keys[d].push(k);
                drv_vals[d].push(v);
                drv_dbls[d].push(f);
                let e = oracle_u64.entry(k).or_insert((0, 0));
                e.0 += 1;
                e.1 += v;
                let g = oracle_gen.entry(k).or_insert((0.0, i64::MAX));
                g.0 += f;
                g.1 = g.1.min(v);
            }
        }

        // Run u64-add path and free every part to test parallel deferred source teardown.
        {
            let mut g = Grouping::new(Arc::clone(&spec_u64), 4, 0, 0, &alloc).unwrap();
            g.set_expected_rows(200_000);
            let mut drivers: Vec<GroupDriver> = (0..4)
                .map(|_| GroupDriver::new(Arc::clone(&spec_u64), &alloc).unwrap())
                .collect();
            for d in 0..4 {
                let cols = [
                    fixed_col(&drv_keys[d], SqlType::INT),
                    fixed_col(&drv_vals[d], SqlType::LONG),
                ];
                unsafe {
                    drivers[d].push(
                        &g,
                        &GroupInput {
                            columns: &cols,
                            rows: drv_keys[d].len(),
                            tokens: Tokens::From(d as u64 * 100_000),
                            lasting: &[],
                        },
                    )
                }
                .unwrap();
                g.finish(&mut drivers[d]).unwrap();
            }
            let tasks = g.next_round().unwrap();
            assert!(tasks >= 2);
            for t in 0..tasks {
                g.merge(&mut drivers[t % 4], t).unwrap();
            }
            assert_eq!(g.next_round().unwrap(), 0);
            assert_eq!(g.count().unwrap(), oracle_u64.len());

            let parts = g.parts().unwrap();
            assert!(parts >= 2);
            let mut reader = GroupReader::new(Arc::clone(&spec_u64), None, &alloc).unwrap();
            let mut batch = RowBatch::new(&alloc);
            let mut seen = 0usize;
            for part in 0..parts {
                reader.begin(part);
                loop {
                    let p = unsafe { reader.next(&g, &mut batch) }.unwrap();
                    for row in read(batch.columns(), batch.rows()) {
                        let k = match &row[0] {
                            None => i32::MIN,
                            Some(b) => i32::from_le_bytes(b[..].try_into().unwrap()),
                        };
                        let c =
                            i64::from_le_bytes(row[1].as_ref().unwrap()[..].try_into().unwrap());
                        let s =
                            i64::from_le_bytes(row[2].as_ref().unwrap()[..].try_into().unwrap());
                        assert_eq!((c, s), oracle_u64[&k], "u64 array merge mismatch key={k}");
                        seen += 1;
                    }
                    if p == Progress::NeedsInput {
                        break;
                    }
                }
                // SAFETY: reader finished reading `part`.
                unsafe { g.free_part(part) }.unwrap();
            }
            assert_eq!(seen, oracle_u64.len());
            assert_eq!(g.part_bytes().unwrap(), 0);
            let mut all = Excess::new(usize::MAX);
            g.renew(4, &mut all);
        }

        // Run generic fixed-size states path across all supported SIMD tiers via `merge_array_slice`.
        {
            let g = Grouping::new(Arc::clone(&spec_gen), 4, 0, 0, &alloc).unwrap();
            g.set_expected_rows(200_000);
            let mut drivers: Vec<GroupDriver> = (0..4)
                .map(|_| GroupDriver::new(Arc::clone(&spec_gen), &alloc).unwrap())
                .collect();
            for d in 0..4 {
                let cols = [
                    fixed_col(&drv_keys[d], SqlType::INT),
                    fixed_col(&drv_dbls[d], SqlType::DOUBLE),
                    fixed_col(&drv_vals[d], SqlType::LONG),
                ];
                unsafe {
                    drivers[d].push(
                        &g,
                        &GroupInput {
                            columns: &cols,
                            rows: drv_keys[d].len(),
                            tokens: Tokens::From(d as u64 * 100_000),
                            lasting: &[],
                        },
                    )
                }
                .unwrap();
                g.finish(&mut drivers[d]).unwrap();
            }
            let tasks = g.next_round().unwrap();
            assert!(tasks >= 2);
            for t in 0..tasks {
                g.merge(&mut drivers[t % 4], t).unwrap();
            }
            assert_eq!(g.next_round().unwrap(), 0);
            assert_eq!(g.count().unwrap(), oracle_gen.len());

            let parts = g.parts().unwrap();
            let mut reader = GroupReader::new(Arc::clone(&spec_gen), None, &alloc).unwrap();
            let mut batch = RowBatch::new(&alloc);
            let mut seen = 0usize;
            for part in 0..parts {
                reader.begin(part);
                loop {
                    let p = unsafe { reader.next(&g, &mut batch) }.unwrap();
                    for row in read(batch.columns(), batch.rows()) {
                        let k = match &row[0] {
                            None => i32::MIN,
                            Some(b) => i32::from_le_bytes(b[..].try_into().unwrap()),
                        };
                        let sum =
                            f64::from_le_bytes(row[1].as_ref().unwrap()[..].try_into().unwrap());
                        let mn =
                            i64::from_le_bytes(row[2].as_ref().unwrap()[..].try_into().unwrap());
                        let (exp_sum, exp_min) = oracle_gen[&k];
                        assert!(
                            (sum - exp_sum).abs() <= 1e-9,
                            "generic sum mismatch key={k}: got {sum}, expected {exp_sum}"
                        );
                        assert_eq!(mn, exp_min, "generic min mismatch key={k}");
                        seen += 1;
                    }
                    if p == Progress::NeedsInput {
                        break;
                    }
                }
                // SAFETY: reader finished reading `part`.
                unsafe { g.free_part(part) }.unwrap();
            }
            assert_eq!(seen, oracle_gen.len());
        }

        // Direct unit parity of `ScanGenericGroup` / `MergeU64AddSlice` across every supported ISA.
        for &isa in Isa::ALL {
            let Ok(tier) = Tier::new(isa) else {
                continue;
            };
            let n = 1_100usize;
            let mut t0: Vec<u32> = (1..=n as u32).collect();
            let mut t1: Vec<u32> = (1..=n as u32).collect();
            t0[33] = 0; // single hole in first 1024-key tile!
            t1[517] = 0;
            let s0: Vec<u64> = (0..n).map(|i| (i as u64) * 3 + 1).collect();
            let s1: Vec<u64> = (0..n).map(|i| (i as u64) * 5 + 2).collect();
            let active = [
                ActiveDriver {
                    tickets_ptr: t0.as_ptr(),
                    states_base: s0.as_ptr() as u64,
                    slice_start: 0,
                    slice_end: n,
                },
                ActiveDriver {
                    tickets_ptr: t1.as_ptr(),
                    states_base: s1.as_ptr() as u64,
                    slice_start: 0,
                    slice_end: n,
                },
            ];
            let num_blocks = n.div_ceil(64);
            let mut block_masks = [0u64; MASK_WORDS];
            let live = dispatch(
                tier,
                ScanSliceMasks::<false> {
                    active: &active,
                    slice_len: n,
                    block_masks: &mut block_masks,
                },
            );
            assert_eq!(live, n);
            let mut out_keys = vec![0u64; n];
            let mut out_states = vec![0u64; n];
            dispatch(
                tier,
                MergeU64AddSlice::<1> {
                    active: &active,
                    slice_start: 0,
                    slice_len: n,
                    is_word32: true,
                    state_words: 1,
                    block_masks: &block_masks[..num_blocks],
                    out_keys_ptr: out_keys.as_mut_ptr(),
                    out_states_ptr: out_states.as_mut_ptr(),
                },
            );
            for i in 0..n {
                assert_eq!(out_keys[i], i as u64, "isa={isa:?} i={i}");
                let exp = if i == 33 {
                    s1[i]
                } else if i == 517 {
                    s0[i]
                } else {
                    s0[i] + s1[i]
                };
                assert_eq!(out_states[i], exp, "isa={isa:?} i={i}");
            }
        }

        drop((spec_u64, spec_gen, alloc));
        assert_eq!(tas.rss_mem_used(), 0);
    }
}
