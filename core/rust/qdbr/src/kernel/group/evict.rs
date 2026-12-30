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

//! G-2 Fixed-size 4-way set-associative evicting group table with Second-Chance CLOCK eviction.
//!
//! Once a multi-driver local hash table has spilled repeatedly (`>= 2` spills) on a skewed
//! high-cardinality stream where hot keys still repeat (`!are_all_new`), the driver switches from
//! dumping and rebuilding the full local table to this fixed-size 4-way evicting table
//! (`32,768` slots / `<= 2 MiB` per driver, scaling cleanly down under a query memory limit):
//!
//! - **Tag-first exact-slot prefetch**: Pass 1a runs one SIMD 4x`u16` tag compare per row
//!   (`cmeq.4h + fmov` on AArch64 / `vpcmpeqw + vmovq` on x86-64 via raw 64-bit lane mask),
//!   caches the candidate slot index (with bit 31 flagging rare multi-way tag collisions), and
//!   prefetches ONLY the matched row slot (zero row prefetches wasted on cold misses). For
//!   variable-width keys Pass 1b prefetches out-of-line text payloads directly from the cached
//!   candidate slot before Pass 2 compares via [`View`] with zero inline re-packing.
//! - **Zero-hot-write Second-Chance CLOCK**: each set packs a 2-bit hand and 4 reference bits into
//!   a single byte (`8 KiB` total). Once a hot key gets its first repeat hit, its reference bit is
//!   `1` and all subsequent hits are read-only; cold misses sweep past referenced ways so hot keys
//!   remain resident across cold tails while evicted victims batch through [`Spread::place`] +
//!   [`copy_stride_to_targets`] or [`SwwcBuffer::scatter_staged`].
//! - **Fused in-cache state updates**: common unfiltered fixed-width aggregates (`COUNT(*)`,
//!   `COUNT(col)`, `SUM(SHORT/INT/LONG)`) update directly inside the matched row while its cache
//!   line is hot in registers -- zero `batch_states`, zero `dirty_bits`, zero second scatter pass.
//!   Other aggregates accumulate into `batch_states` and flush in one contiguous
//!   [`Inputs::add_all_each`] call whenever no victim slot is dirty.
//! - **Adaptive bypass**: evaluates hit rate every [`EVAL_WINDOW_ROWS`] rows and exits cleanly to
//!   `Pass::Skip` if hit rate falls below `25%` (`window_hits * 4 < window_rows`).

use crate::allocator::{AcVec, QdbAllocator};
use crate::kernel::agg::heap::Heap;
use crate::kernel::error::{KernelError, KernelResult};
use crate::kernel::expr::arena::Arena;
use crate::kernel::expr::types::SqlType;
use crate::kernel::expr::vector::Value;
use crate::kernel::expr::view::View;
use crate::kernel::group::inputs::{GroupInput, Inputs};
use crate::kernel::group::spec::{GroupSpec, InlineEvictOp};
use crate::kernel::group::swwc::SwwcBuffer;
use crate::kernel::hash::hash_word;
use crate::kernel::key_columns::{
    is_pair, is_same_varchar_view_and_stored_inline, DirectFastKey, DirectKeyCols, KeyForm,
    KeyReader, Keys, SymbolKeys,
};
use crate::kernel::lists::{Excess, Renew};
use crate::kernel::partition::{Partitioning, Spread};
use crate::kernel::prefetch::prefetch_read;
use crate::kernel::row_store::{
    copy_row, copy_stride_to_targets, pack_inline_text, Block, MAX_INLINE_TEXT_BYTES,
};
use crate::kernel::simd::{dispatch, Simd, SimdTask, Tier, CHUNK};
use std::hint::select_unpredictable;
use std::ptr;
use std::simd::cmp::SimdPartialEq;
use std::simd::u16x4;

/// Associativity of each set.
const WAYS: usize = 4;
/// Default number of 4-way sets (`8,192 * 4 = 32,768` slots, staying compact and cache-resident
/// while scaling cleanly down for wide rows or under a query memory limit).
const DEFAULT_SETS: usize = 8_192;
/// Minimum number of 4-way sets (`256 * 4 = 1,024` slots) before skipping evicting table activation.
const MIN_SETS: usize = 256;
/// Maximum byte footprint of one driver's evicting table (`2 MiB`).
const MAX_TABLE_BYTES: usize = 2 << 20;
/// Rows per hit-rate evaluation window before deciding whether to exit to `Pass::Skip`.
const EVAL_WINDOW_ROWS: usize = 16_384;
/// Number of evicted victim rows buffered before flushing to `Spread` / `SwwcBuffer`.
/// Buffering across batches avoids scattering into 256..=2,048 partition `RowBuffer`s every 256
/// rows and keeps the evicting table's hot working set cache-resident.
const EVICT_FLUSH_THRESHOLD: usize = 2_048;
/// Maximum number of aggregates fused inline into [`EvictProbeTask`] Pass 2.
const MAX_INLINE_AGGS: usize = 4;
/// Sentinel stored in `cand_slots[i]` when Pass 1a found no matching 16-bit tag.
const CAND_MISS: u32 = u32::MAX;
/// Bit 31 of `cand_slots[i]`: set when `>= 2` ways in the 4-way set matched the same 16-bit tag.
const CAND_MULTI_BIT: u32 = 1 << 31;

/// Returns whether `spec` is eligible for the fixed-size 4-way evicting group table.
#[inline(always)]
pub(super) fn is_evicting_eligible(spec: &GroupSpec) -> bool {
    spec.keys.is_some() && !spec.has_growing_aggs && !spec.merges_in_order && !spec.can_fail_update
}

/// Computes a non-zero 16-bit tag from bits `16..32` of `hash` (disjoint from low set-index bits
/// `0..14` and top partition bits `48..64`).
#[inline(always)]
fn evict_tag(hash: u64) -> u16 {
    ((hash >> 16) as u16) | 1
}

/// Compares 4 `u16` tags against `needle`, returning a 64-bit little-endian lane mask (`0xFFFF`
/// per matching lane, `0x0000` otherwise). Compiles to `cmeq.4h + fmov` (2 instructions) on
/// AArch64 NEON and `vpcmpeqw + vmovq` (2 instructions) on x86-64 without slow `.to_bitmask()`.
#[inline(always)]
fn eq_tags_mask(tags_v: u16x4, needle: u16) -> u64 {
    const { assert!(cfg!(target_endian = "little")) };
    let lanes: [i16; 4] = tags_v.simd_eq(u16x4::splat(needle)).to_simd().to_array();
    // SAFETY: `[i16; 4]` and `u64` have identical 8-byte size and representation.
    unsafe { std::mem::transmute::<[i16; 4], u64>(lanes) }
}

/// Key access specialization for [`EvictingTable`].
#[derive(Copy, Clone, PartialEq, Eq)]
enum EvictKeyMode {
    Word32,
    Word64,
    Pair,
    Generic,
}

impl EvictKeyMode {
    fn of(spec: &GroupSpec) -> KernelResult<Self> {
        let key = spec.key()?;
        Ok(match spec.form() {
            KeyForm::Word32 => Self::Word32,
            KeyForm::Word64 => Self::Word64,
            KeyForm::Hash if is_pair(&key.layout) => Self::Pair,
            KeyForm::Hash => Self::Generic,
        })
    }
}

/// Prepared per-batch inline aggregate update step (resolved raw input pointer + state offset).
#[derive(Copy, Clone)]
enum ResolvedAggKind {
    CountOne,
    CountI32(*const i32),
    CountIpv4(*const u32),
    CountI64(*const i64),
    CountF32(*const f32),
    CountF64(*const f64),
    SumNarrowShort(*const i16),
    SumNarrowInt(*const i32),
    SumCountedInt(*const i32),
    SumCountedLong(*const i64),
}

#[derive(Copy, Clone)]
struct ResolvedInlineAgg {
    offset: u64,
    kind: ResolvedAggKind,
}

/// Zero-allocation bundle of up to [`MAX_INLINE_AGGS`] resolved fixed-width aggregate updaters.
#[derive(Copy, Clone)]
struct InlineAggBatch {
    ops: [ResolvedInlineAgg; MAX_INLINE_AGGS],
    len: usize,
}

impl InlineAggBatch {
    /// Attempts to resolve every aggregation of `spec` to an inline state updater for `input`.
    /// Returns `Ok(None)` when any aggregation needs the general [`Inputs::add_all_each`] path.
    ///
    /// # Safety
    /// `inputs` is intact for `input` (`rows == input.rows`), and `input` columns live through the
    /// batch.
    unsafe fn try_prepare(
        spec: &GroupSpec,
        inputs: &mut Inputs,
        input: &GroupInput,
    ) -> KernelResult<Option<Self>> {
        let count = spec.aggregations.len();
        if count == 0 || count > MAX_INLINE_AGGS || !spec.conditions.is_empty() {
            return Ok(None);
        }
        if !spec.aggregations.iter().all(|a| a.inline_evict.is_some()) {
            return Ok(None);
        }
        // SAFETY: forwarded from caller (`inputs.is_intact()` and no conditions).
        unsafe { inputs.load_all_inputs(spec, input) }?;
        let rows = input.rows;
        #[inline(always)]
        fn dense_arg_ptr<T: Value>(
            inputs: &Inputs,
            spec: &GroupSpec,
            idx: u32,
            rows: usize,
        ) -> KernelResult<Option<*const T>> {
            let Some(v) = inputs.arg_vector(spec, idx as usize) else {
                return Ok(None);
            };
            if v.is_scalar() || v.is_compact() {
                return Ok(None);
            }
            let slice: &[T] = v.values()?;
            Ok((slice.len() >= rows).then_some(slice.as_ptr()))
        }

        let mut ops =
            [ResolvedInlineAgg { offset: 0, kind: ResolvedAggKind::CountOne }; MAX_INLINE_AGGS];
        for (i, agg) in spec.aggregations.iter().enumerate() {
            let Some(op) = agg.inline_evict else {
                return Ok(None);
            };
            let kind = match op {
                InlineEvictOp::CountOne => ResolvedAggKind::CountOne,
                InlineEvictOp::CountI32(idx) => {
                    let Some(ptr) = dense_arg_ptr::<i32>(inputs, spec, idx, rows)? else {
                        return Ok(None);
                    };
                    ResolvedAggKind::CountI32(ptr)
                }
                InlineEvictOp::CountIpv4(idx) => {
                    let Some(ptr) = dense_arg_ptr::<u32>(inputs, spec, idx, rows)? else {
                        return Ok(None);
                    };
                    ResolvedAggKind::CountIpv4(ptr)
                }
                InlineEvictOp::CountI64(idx) => {
                    let Some(ptr) = dense_arg_ptr::<i64>(inputs, spec, idx, rows)? else {
                        return Ok(None);
                    };
                    ResolvedAggKind::CountI64(ptr)
                }
                InlineEvictOp::CountF32(idx) => {
                    let Some(ptr) = dense_arg_ptr::<f32>(inputs, spec, idx, rows)? else {
                        return Ok(None);
                    };
                    ResolvedAggKind::CountF32(ptr)
                }
                InlineEvictOp::CountF64(idx) => {
                    let Some(ptr) = dense_arg_ptr::<f64>(inputs, spec, idx, rows)? else {
                        return Ok(None);
                    };
                    ResolvedAggKind::CountF64(ptr)
                }
                InlineEvictOp::SumNarrowShort(idx) => {
                    let Some(ptr) = dense_arg_ptr::<i16>(inputs, spec, idx, rows)? else {
                        return Ok(None);
                    };
                    ResolvedAggKind::SumNarrowShort(ptr)
                }
                InlineEvictOp::SumNarrowInt(idx) => {
                    let Some(ptr) = dense_arg_ptr::<i32>(inputs, spec, idx, rows)? else {
                        return Ok(None);
                    };
                    ResolvedAggKind::SumNarrowInt(ptr)
                }
                InlineEvictOp::SumCountedInt(idx) => {
                    let Some(ptr) = dense_arg_ptr::<i32>(inputs, spec, idx, rows)? else {
                        return Ok(None);
                    };
                    ResolvedAggKind::SumCountedInt(ptr)
                }
                InlineEvictOp::SumCountedLong(idx) => {
                    let Some(ptr) = dense_arg_ptr::<i64>(inputs, spec, idx, rows)? else {
                        return Ok(None);
                    };
                    ResolvedAggKind::SumCountedLong(ptr)
                }
            };
            ops[i] = ResolvedInlineAgg { offset: agg.offset, kind };
        }
        Ok(Some(Self { ops, len: count }))
    }

    /// Returns `(count_offset, sum_offset, vals_ptr)` when this batch is the common 2-aggregate
    /// combination `COUNT(*) + SUM(LONG)` (in either order) for zero-dispatch straight-line
    /// updates in Pass 2 and Step 2.
    #[inline(always)]
    fn as_count_and_sum_i64(&self) -> Option<(u64, u64, *const i64)> {
        if self.len != 2 {
            return None;
        }
        match (self.ops[0].kind, self.ops[1].kind) {
            (ResolvedAggKind::CountOne, ResolvedAggKind::SumCountedLong(vals)) => {
                Some((self.ops[0].offset, self.ops[1].offset, vals))
            }
            (ResolvedAggKind::SumCountedLong(vals), ResolvedAggKind::CountOne) => {
                Some((self.ops[1].offset, self.ops[0].offset, vals))
            }
            _ => None,
        }
    }

    /// Initializes the state row at `state_addr` directly from batch row `row` (first occurrence).
    ///
    /// # Safety
    /// `row < rows` and `state_addr` points to writable state memory of `spec.state_size` bytes.
    #[inline(always)]
    unsafe fn init_one(&self, row: usize, state_addr: u64) {
        // SAFETY: all slice pointers were validated for `>= rows` elements in `try_prepare`.
        unsafe {
            for op in &self.ops[..self.len] {
                let dst = state_addr + op.offset;
                match op.kind {
                    ResolvedAggKind::CountOne => (dst as *mut i64).write_unaligned(1),
                    ResolvedAggKind::CountI32(p) => {
                        let v = *p.add(row);
                        (dst as *mut i64).write_unaligned(i64::from(v != i32::MIN));
                    }
                    ResolvedAggKind::CountIpv4(p) => {
                        let v = *p.add(row);
                        (dst as *mut i64).write_unaligned(i64::from(v != 0));
                    }
                    ResolvedAggKind::CountI64(p) => {
                        let v = *p.add(row);
                        (dst as *mut i64).write_unaligned(i64::from(v != i64::MIN));
                    }
                    ResolvedAggKind::CountF32(p) => {
                        let v = *p.add(row);
                        (dst as *mut i64).write_unaligned(i64::from(v.is_finite()));
                    }
                    ResolvedAggKind::CountF64(p) => {
                        let v = *p.add(row);
                        (dst as *mut i64).write_unaligned(i64::from(v.is_finite()));
                    }
                    ResolvedAggKind::SumNarrowShort(p) => {
                        let v = *p.add(row) as i64;
                        (dst as *mut i64).write_unaligned(v);
                    }
                    ResolvedAggKind::SumNarrowInt(p) => {
                        let v = *p.add(row);
                        let out = select_unpredictable(v != i32::MIN, v as i64, i64::MIN);
                        (dst as *mut i64).write_unaligned(out);
                    }
                    ResolvedAggKind::SumCountedInt(p) => {
                        let v = *p.add(row);
                        let is_val = v != i32::MIN;
                        let sum = select_unpredictable(is_val, v as i64, 0);
                        (dst as *mut [i64; 2]).write_unaligned([sum, i64::from(is_val)]);
                    }
                    ResolvedAggKind::SumCountedLong(p) => {
                        let v = *p.add(row);
                        let is_val = v != i64::MIN;
                        let sum = select_unpredictable(is_val, v, 0);
                        (dst as *mut [i64; 2]).write_unaligned([sum, i64::from(is_val)]);
                    }
                }
            }
        }
    }

    /// Updates an existing initialized state row at `state_addr` in place with batch row `row`.
    ///
    /// # Safety
    /// `row < rows` and `state_addr` points to initialized state memory of `spec.state_size` bytes.
    #[inline(always)]
    unsafe fn update_one(&self, row: usize, state_addr: u64) {
        // SAFETY: all slice pointers were validated for `>= rows` elements in `try_prepare`.
        unsafe {
            for op in &self.ops[..self.len] {
                let dst = state_addr + op.offset;
                match op.kind {
                    ResolvedAggKind::CountOne => {
                        let p = dst as *mut i64;
                        p.write_unaligned(p.read_unaligned() + 1);
                    }
                    ResolvedAggKind::CountI32(p) => {
                        let v = *p.add(row);
                        let s = dst as *mut i64;
                        s.write_unaligned(s.read_unaligned() + i64::from(v != i32::MIN));
                    }
                    ResolvedAggKind::CountIpv4(p) => {
                        let v = *p.add(row);
                        let s = dst as *mut i64;
                        s.write_unaligned(s.read_unaligned() + i64::from(v != 0));
                    }
                    ResolvedAggKind::CountI64(p) => {
                        let v = *p.add(row);
                        let s = dst as *mut i64;
                        s.write_unaligned(s.read_unaligned() + i64::from(v != i64::MIN));
                    }
                    ResolvedAggKind::CountF32(p) => {
                        let v = *p.add(row);
                        let s = dst as *mut i64;
                        s.write_unaligned(s.read_unaligned() + i64::from(v.is_finite()));
                    }
                    ResolvedAggKind::CountF64(p) => {
                        let v = *p.add(row);
                        let s = dst as *mut i64;
                        s.write_unaligned(s.read_unaligned() + i64::from(v.is_finite()));
                    }
                    ResolvedAggKind::SumNarrowShort(p) => {
                        let v = *p.add(row) as i64;
                        let s = dst as *mut i64;
                        let cur = s.read_unaligned();
                        let start = select_unpredictable(cur == i64::MIN, 0, cur);
                        s.write_unaligned(start.wrapping_add(v));
                    }
                    ResolvedAggKind::SumNarrowInt(p) => {
                        let v = *p.add(row);
                        let is_val = v != i32::MIN;
                        let s = dst as *mut i64;
                        let cur = s.read_unaligned();
                        let start = select_unpredictable(cur == i64::MIN, 0, cur);
                        let next = select_unpredictable(is_val, start.wrapping_add(v as i64), cur);
                        s.write_unaligned(next);
                    }
                    ResolvedAggKind::SumCountedInt(p) => {
                        let v = *p.add(row);
                        let is_val = v != i32::MIN;
                        let s = dst as *mut [i64; 2];
                        let [sum, cnt] = s.read_unaligned();
                        let delta = select_unpredictable(is_val, v as i64, 0);
                        s.write_unaligned([sum.wrapping_add(delta), cnt + i64::from(is_val)]);
                    }
                    ResolvedAggKind::SumCountedLong(p) => {
                        let v = *p.add(row);
                        let is_val = v != i64::MIN;
                        let s = dst as *mut [i64; 2];
                        let [sum, cnt] = s.read_unaligned();
                        let delta = select_unpredictable(is_val, v, 0);
                        s.write_unaligned([sum.wrapping_add(delta), cnt + i64::from(is_val)]);
                    }
                }
            }
        }
    }
}

/// Zero-loop comparison of a [`DirectFastKey`] against an occupied stored row (whose stored hash
/// already matched `hash`).
#[inline(always)]
unsafe fn compare_fast_key(fast: DirectFastKey, row: usize, slot_addr: u64) -> bool {
    // SAFETY: `row < rows` and `slot_addr` holds an occupied key matching `fast`.
    unsafe {
        match fast {
            DirectFastKey::Varchar1 { views, offset, .. } => {
                let v = *views.add(row);
                let other = ((slot_addr as usize + offset) as *const View).read_unaligned();
                is_same_varchar_view_and_stored_inline(v, other)
            }
            DirectFastKey::U64Varchar { fixed, fixed_off, views, text_off, .. } => {
                if ((slot_addr as usize + fixed_off) as *const u64).read_unaligned()
                    != *fixed.add(row)
                {
                    return false;
                }
                let v = *views.add(row);
                let other = ((slot_addr as usize + text_off) as *const View).read_unaligned();
                is_same_varchar_view_and_stored_inline(v, other)
            }
            DirectFastKey::U32Varchar { fixed, fixed_off, views, text_off, .. } => {
                if ((slot_addr as usize + fixed_off) as *const u32).read_unaligned()
                    != *fixed.add(row)
                {
                    return false;
                }
                let v = *views.add(row);
                let other = ((slot_addr as usize + text_off) as *const View).read_unaligned();
                is_same_varchar_view_and_stored_inline(v, other)
            }
        }
    }
}

/// Zero-loop storage of a [`DirectFastKey`] into `slot_addr` (writing `hash` at `+0`, inline
/// packing `<= 12B` strings, and copying non-lasting `> 12B` strings into `texts`).
#[inline(always)]
unsafe fn store_fast_key(
    fast: DirectFastKey,
    row: usize,
    hash: u64,
    slot_addr: u64,
    texts: &mut Arena,
) -> KernelResult<()> {
    // SAFETY: `row < rows` and `slot_addr` holds writable key memory matching `fast`.
    unsafe {
        (slot_addr as *mut u64).write_unaligned(hash);
        match fast {
            DirectFastKey::Varchar1 { views, offset, is_lasting } => {
                let mut v = *views.add(row);
                if v.len() <= MAX_INLINE_TEXT_BYTES {
                    v = pack_inline_text(v, SqlType::VARCHAR);
                } else if !is_lasting {
                    v = v.copy_to(SqlType::VARCHAR, texts)?;
                }
                ((slot_addr as usize + offset) as *mut View).write_unaligned(v);
            }
            DirectFastKey::U64Varchar { fixed, fixed_off, views, text_off, is_lasting } => {
                ((slot_addr as usize + fixed_off) as *mut u64).write_unaligned(*fixed.add(row));
                let mut v = *views.add(row);
                if v.len() <= MAX_INLINE_TEXT_BYTES {
                    v = pack_inline_text(v, SqlType::VARCHAR);
                } else if !is_lasting {
                    v = v.copy_to(SqlType::VARCHAR, texts)?;
                }
                ((slot_addr as usize + text_off) as *mut View).write_unaligned(v);
            }
            DirectFastKey::U32Varchar { fixed, fixed_off, views, text_off, is_lasting } => {
                ((slot_addr as usize + fixed_off) as *mut u32).write_unaligned(*fixed.add(row));
                let mut v = *views.add(row);
                if v.len() <= MAX_INLINE_TEXT_BYTES {
                    v = pack_inline_text(v, SqlType::VARCHAR);
                } else if !is_lasting {
                    v = v.copy_to(SqlType::VARCHAR, texts)?;
                }
                ((slot_addr as usize + text_off) as *mut View).write_unaligned(v);
            }
        }
    }
    Ok(())
}

/// Outcome of one [`EvictingTable::push_batch`] call.
#[derive(Copy, Clone, Debug)]
pub(super) struct EvictBatchOutcome {
    /// True when the evaluated hit rate dropped below `25%`, signaling the driver to flush the
    /// evicting table and transition to `Pass::Skip`.
    pub is_low_hit: bool,
}

/// Fixed-size 4-way set-associative evicting group table with Second-Chance CLOCK eviction.
pub(super) struct EvictingTable {
    /// `num_sets * 4` `u16` tags (`0` = empty, non-zero = occupied).
    tags: Block,
    /// `num_sets` bytes packing a 2-bit CLOCK hand (`bits 0..2`) and 4 per-way reference bits
    /// (`bits 4..8`). Once a hot way's reference bit is `1`, repeat hits perform zero writes.
    clock: Block,
    /// `num_sets * 4 * row_size` bytes storing packed `(key, state)` rows.
    rows: Block,
    /// Bitset marking slots referenced by pending entries in `batch_states` (`1 bit / slot`).
    dirty_bits: AcVec<u64>,
    /// Indices of set bits in `dirty_bits` for O(touched) clearing.
    dirty_slots: AcVec<u32>,
    /// Full-batch state-address buffer indexed by batch row `0..rows` (`0` = already flushed or
    /// unresolved). Used only when aggregates cannot fuse inline into [`EvictProbeTask`].
    batch_states: AcVec<u64>,
    /// Scratch row indices for rare mid-batch partial flushes when an evicted slot is dirty.
    flush_rows: AcVec<u32>,
    /// Scratch state addresses paired with `flush_rows`.
    flush_states: AcVec<u64>,
    /// Cross-batch victim staging buffer (`<= EVICT_FLUSH_THRESHOLD * row_size` bytes), flushed in
    /// one burst so `RowBuffer` scatter does not pollute hot working sets between 256-row chunks.
    evict_stage: AcVec<u8>,
    /// Partition hashes paired with staged victim rows in `evict_stage`.
    evict_hashes: AcVec<u64>,
    /// Number of staged victim rows currently buffered in `evict_stage` / `evict_hashes`.
    evict_count: usize,
    num_sets: usize,
    set_mask: usize,
    row_size: usize,
    key_size: usize,
    state_size: usize,
    mode: EvictKeyMode,
    occupied: usize,
    window_rows: usize,
    window_hits: usize,
    configured_drivers: usize,
    configured_query_limit: Option<usize>,
    #[cfg(test)]
    total_hits: usize,
    #[cfg(test)]
    total_misses: usize,
    #[cfg(test)]
    total_evictions: usize,
}

// SAFETY: `EvictingTable` owns its `Block`s exclusively on one `GroupDriver`.
unsafe impl Send for EvictingTable {}

impl Renew for EvictingTable {
    fn renew(&mut self, excess: &mut Excess) {
        self.clear_metadata();
        self.dirty_slots.renew(excess);
        self.batch_states.renew(excess);
        self.flush_rows.renew(excess);
        self.flush_states.renew(excess);
        self.evict_stage.renew(excess);
        self.evict_hashes.renew(excess);
        self.evict_count = 0;
        if excess.takes(self.total_bytes()) {
            self.tags.free();
            self.clock.free();
            self.rows.free();
            self.dirty_bits.renew(excess);
            self.num_sets = 0;
            self.set_mask = 0;
        }
    }
}

impl EvictingTable {
    /// Computes the target number of 4-way sets for `(row_size, drivers, query_limit)`.
    fn target_sets(row_size: usize, drivers: usize, query_limit: Option<usize>) -> usize {
        if row_size == 0 {
            return 0;
        }
        let budget = match query_limit {
            Some(limit) => (limit / 16 / drivers.max(1)).min(MAX_TABLE_BYTES),
            None => MAX_TABLE_BYTES,
        };
        // Per set: 4 * row_size (rows) + 8 (4 * u16 tags) + 1 (clock) + 1 (dirty bit + overhead).
        let bytes_per_set = WAYS.saturating_mul(row_size).saturating_add(10);
        let mut num_sets = DEFAULT_SETS;
        while num_sets >= MIN_SETS && num_sets.saturating_mul(bytes_per_set) > budget {
            num_sets /= 2;
        }
        if num_sets < MIN_SETS {
            0
        } else {
            num_sets
        }
    }

    /// Attempts to allocate a 4-way evicting table for `spec` within `drivers` and `query_limit`
    /// budgets. Returns `Ok(None)` without failing if `spec` is ineligible or headroom is tight.
    pub(super) fn try_new(
        spec: &GroupSpec,
        drivers: usize,
        allocator: &QdbAllocator,
    ) -> KernelResult<Option<Self>> {
        if !is_evicting_eligible(spec) {
            return Ok(None);
        }
        let row_size = spec.row_size();
        let query_limit = allocator.query_limit();
        let num_sets = Self::target_sets(row_size, drivers, query_limit);
        if num_sets < MIN_SETS {
            return Ok(None);
        }
        let total_slots = num_sets * WAYS;
        let tags_bytes = total_slots * size_of::<u16>();
        let clock_bytes = num_sets;
        let rows_bytes = total_slots * row_size;
        let dirty_words = total_slots.div_ceil(64);
        let needed = tags_bytes
            .saturating_add(clock_bytes)
            .saturating_add(rows_bytes)
            .saturating_add(dirty_words * size_of::<u64>())
            .saturating_add(8_192);
        if !allocator.has_room(needed) {
            return Ok(None);
        }
        let tags = match Block::zeroed_aligned(tags_bytes, allocator) {
            Ok(b) => b,
            Err(err) if err.is_out_of_memory() => return Ok(None),
            Err(err) => return Err(err),
        };
        let clock = match Block::zeroed_aligned(clock_bytes, allocator) {
            Ok(b) => b,
            Err(err) if err.is_out_of_memory() => return Ok(None),
            Err(err) => return Err(err),
        };
        let rows = match Block::new(rows_bytes, allocator) {
            Ok(b) => b,
            Err(err) if err.is_out_of_memory() => return Ok(None),
            Err(err) => return Err(err),
        };
        let mut dirty_bits = AcVec::new_in(allocator.clone());
        match dirty_bits
            .resize(dirty_words, 0u64)
            .map_err(KernelError::from)
        {
            Ok(()) => {}
            Err(err) if err.is_out_of_memory() => return Ok(None),
            Err(err) => return Err(err),
        }
        let mode = EvictKeyMode::of(spec)?;
        Ok(Some(Self {
            tags,
            clock,
            rows,
            dirty_bits,
            dirty_slots: AcVec::new_in(allocator.clone()),
            batch_states: AcVec::new_in(allocator.clone()),
            flush_rows: AcVec::new_in(allocator.clone()),
            flush_states: AcVec::new_in(allocator.clone()),
            evict_stage: AcVec::new_in(allocator.clone()),
            evict_hashes: AcVec::new_in(allocator.clone()),
            evict_count: 0,
            num_sets,
            set_mask: num_sets - 1,
            row_size,
            key_size: spec.key_size(),
            state_size: spec.state_size,
            mode,
            occupied: 0,
            window_rows: 0,
            window_hits: 0,
            configured_drivers: drivers,
            configured_query_limit: query_limit,
            #[cfg(test)]
            total_hits: 0,
            #[cfg(test)]
            total_misses: 0,
            #[cfg(test)]
            total_evictions: 0,
        }))
    }

    /// Returns whether this table's allocated set count still fits the active `(drivers, query_limit)`
    /// budget (checked when reusing across `GroupDriver::renew`).
    #[inline(always)]
    pub(super) fn matches_budget(&self, drivers: usize, query_limit: Option<usize>) -> bool {
        if self.num_sets == 0 {
            return false;
        }
        if self.configured_drivers == drivers && self.configured_query_limit == query_limit {
            return true;
        }
        Self::target_sets(self.row_size, drivers, query_limit) == self.num_sets
    }

    #[inline(always)]
    fn evict_flush_threshold(&self) -> usize {
        (self.num_sets / 4).clamp(CHUNK, EVICT_FLUSH_THRESHOLD)
    }

    #[inline(always)]
    pub(super) fn is_empty(&self) -> bool {
        self.occupied == 0 && self.evict_count == 0
    }

    #[inline(always)]
    pub(super) fn is_allocated(&self) -> bool {
        self.num_sets > 0
    }

    #[cfg(test)]
    pub(super) fn capacity(&self) -> usize {
        self.num_sets * WAYS
    }

    #[cfg(test)]
    pub(super) fn stats(&self) -> (usize, usize, usize) {
        (self.total_hits, self.total_misses, self.total_evictions)
    }

    fn total_bytes(&self) -> usize {
        self.tags
            .size()
            .saturating_add(self.clock.size())
            .saturating_add(self.rows.size())
    }

    /// Zeroes tag and clock arrays and resets counters without releasing backing allocations.
    pub(super) fn clear_metadata(&mut self) {
        if self.num_sets > 0 {
            let total_slots = self.num_sets * WAYS;
            // SAFETY: `self.tags` and `self.clock` are sized for `num_sets`.
            unsafe {
                ptr::write_bytes(self.tags.ptr(), 0, total_slots * size_of::<u16>());
                ptr::write_bytes(self.clock.ptr(), 0, self.num_sets);
            }
        }
        self.clear_dirty();
        self.flush_rows.clear();
        self.flush_states.clear();
        self.evict_count = 0;
        self.occupied = 0;
        self.window_rows = 0;
        self.window_hits = 0;
    }

    #[inline(always)]
    fn is_dirty(&self, slot: usize) -> bool {
        debug_assert!((slot >> 6) < self.dirty_bits.len());
        // SAFETY: `slot < self.num_sets * WAYS` so `slot >> 6 < self.dirty_bits.len()`.
        (unsafe { *self.dirty_bits.get_unchecked(slot >> 6) } & (1u64 << (slot & 63))) != 0
    }

    #[inline(always)]
    fn mark_dirty(&mut self, slot: usize) -> KernelResult<()> {
        let word = slot >> 6;
        let bit = 1u64 << (slot & 63);
        debug_assert!(word < self.dirty_bits.len());
        // SAFETY: `slot < self.num_sets * WAYS` so `word < self.dirty_bits.len()`.
        let entry = unsafe { self.dirty_bits.get_unchecked_mut(word) };
        if (*entry & bit) == 0 {
            *entry |= bit;
            self.dirty_slots.push(slot as u32)?;
        }
        Ok(())
    }

    #[inline(always)]
    fn clear_dirty(&mut self) {
        for &slot in self.dirty_slots.iter() {
            let s = slot as usize;
            debug_assert!((s >> 6) < self.dirty_bits.len());
            // SAFETY: every pushed slot satisfied `s < self.num_sets * WAYS`.
            unsafe { *self.dirty_bits.get_unchecked_mut(s >> 6) &= !(1u64 << (s & 63)) };
        }
        self.dirty_slots.clear();
    }

    #[inline(always)]
    fn row_addr(&self, slot: usize) -> u64 {
        self.rows.ptr() as u64 + (slot * self.row_size) as u64
    }

    /// Computes the 64-bit partition hash of an already-stored row at `row_addr`.
    ///
    /// # Safety
    /// `row_addr` points to an occupied row in `self.rows`.
    #[inline(always)]
    unsafe fn stored_hash(&self, row_addr: u64) -> u64 {
        // SAFETY: forwarded to the caller.
        unsafe {
            match self.mode {
                EvictKeyMode::Word32 => {
                    hash_word((row_addr as *const i32).read_unaligned() as i64 as u64)
                }
                EvictKeyMode::Word64 => hash_word((row_addr as *const u64).read_unaligned()),
                EvictKeyMode::Pair | EvictKeyMode::Generic => {
                    (row_addr as *const u64).read_unaligned()
                }
            }
        }
    }

    /// Flushes all pending non-zero entries in `self.batch_states[scan_start..scan_end]` in
    /// strictly ascending row order and clears `dirty_bits`.
    ///
    /// # Safety
    /// As for [`Inputs::add_selected_each`].
    unsafe fn flush_pending_range(
        &mut self,
        spec: &GroupSpec,
        input: &GroupInput,
        scan_start: usize,
        scan_end: usize,
        inputs: &mut Inputs,
        heaps: &mut [Heap],
    ) -> KernelResult<()> {
        self.flush_rows.clear();
        self.flush_states.clear();
        let states_ptr = self.batch_states.as_mut_ptr();
        for r in scan_start..scan_end {
            // SAFETY: `r < scan_end <= self.batch_states.len()`.
            let addr = unsafe { *states_ptr.add(r) };
            if addr != 0 {
                self.flush_rows.push(r as u32)?;
                self.flush_states.push(addr)?;
                // SAFETY: same bounds as above.
                unsafe { *states_ptr.add(r) = 0 };
            }
        }
        if !self.flush_rows.is_empty() {
            // SAFETY: `self.flush_rows` is strictly ascending and every address is live.
            unsafe {
                inputs.add_selected_each(
                    spec,
                    input,
                    &self.flush_rows,
                    &self.flush_states,
                    heaps,
                )?;
            }
            self.flush_rows.clear();
            self.flush_states.clear();
        }
        self.clear_dirty();
        Ok(())
    }

    /// Flushes `count` staged victim rows from `self.evict_stage` with partition hashes `hashes`
    /// into `partitions` (via `swwc` when active) in one batched call.
    ///
    /// # Safety
    /// `self.evict_stage` holds `count * self.row_size` initialized bytes and `hashes.len() == count`.
    #[allow(clippy::too_many_arguments)]
    unsafe fn flush_staged_victims(
        &self,
        tier: Tier,
        partitioning: Partitioning,
        hashes: &[u64],
        count: usize,
        partitions: &mut Spread,
        swwc: &mut Option<&mut SwwcBuffer>,
        spilled_bytes: &mut usize,
    ) -> KernelResult<()> {
        if count == 0 {
            return Ok(());
        }
        let stage_ptr = self.evict_stage.as_ptr();
        if let Some(swwc) = swwc.as_deref_mut() {
            // SAFETY: `stage_ptr` holds `count * row_size` readable bytes disjoint from `swwc`/`partitions`.
            unsafe {
                swwc.scatter_staged(
                    tier,
                    partitioning,
                    hashes,
                    stage_ptr,
                    count,
                    partitions,
                    spilled_bytes,
                )?;
            }
            return Ok(());
        }
        let row_size = self.row_size;
        let mut dsts = [0u64; CHUNK];
        let mut pos = 0usize;
        while pos < count {
            let take = CHUNK.min(count - pos);
            let target_slice = &mut dsts[..take];
            partitions.place(
                partitioning,
                &hashes[pos..pos + take],
                row_size,
                target_slice,
            )?;
            let src = stage_ptr as u64 + (pos * row_size) as u64;
            // SAFETY: `src` and `target_slice` are disjoint `row_size`-byte rows.
            unsafe { copy_stride_to_targets(tier, src, row_size, target_slice) };
            *spilled_bytes = spilled_bytes.saturating_add(take * row_size);
            pos += take;
        }
        Ok(())
    }

    /// Processes a batch of `rows` rows (whose key columns were read into `keys` and whose input
    /// columns are intact in `inputs`) through the 4-way evicting table, staging and flushing
    /// evicted victims in per-chunk batches.
    ///
    /// # Safety
    /// `keys` and `inputs` hold valid column data for `input` (`rows == input.rows`),
    /// `keys.unequal()` is `None`, and `texts` outlives all evicted and resident rows.
    #[allow(clippy::too_many_arguments)]
    pub(super) unsafe fn push_batch(
        &mut self,
        spec: &GroupSpec,
        tier: Tier,
        partitioning: Partitioning,
        keys: &mut KeyReader,
        inputs: &mut Inputs,
        input: &GroupInput,
        partitions: &mut Spread,
        mut swwc: Option<&mut SwwcBuffer>,
        spilled_bytes: &mut usize,
        texts: &mut Arena,
        heaps: &mut [Heap],
    ) -> KernelResult<EvictBatchOutcome> {
        let rows = input.rows;
        if rows == 0 {
            return Ok(EvictBatchOutcome { is_low_hit: false });
        }
        debug_assert!(keys.unequal().is_none());
        let key_spec = spec.key()?;
        keys.fill_words(rows, SymbolKeys::Own, tier)?;
        keys.hash(tier)?;
        if self.mode == EvictKeyMode::Pair {
            keys.read_pairs(&key_spec.layout, tier)?;
        }

        let direct_cols = if self.mode == EvictKeyMode::Generic {
            keys.prepare_direct_cols(&key_spec.layout, rows)?
        } else {
            None
        };
        let fast_key = direct_cols.and_then(|dc| dc.fast_key());

        let is_sole_count_star = spec.is_sole_count_star;
        let has_state = self.state_size > 0;
        let inline_aggs = if !is_sole_count_star && has_state {
            // SAFETY: forwarded from caller (`inputs.is_intact()`).
            unsafe { InlineAggBatch::try_prepare(spec, inputs, input)? }
        } else {
            None
        };
        let fast_count_sum = inline_aggs.and_then(|b| b.as_count_and_sum_i64());
        let has_batch_states = !is_sole_count_star && has_state && inline_aggs.is_none();
        let key_size = self.key_size;
        let state_size = self.state_size;
        let row_size = self.row_size;
        let set_mask = self.set_mask;

        let flush_threshold = self.evict_flush_threshold();
        let stage_cap_rows = flush_threshold.saturating_add(CHUNK);
        let stage_need = stage_cap_rows.saturating_mul(row_size);
        if self.evict_stage.len() < stage_need {
            self.evict_stage.resize(stage_need, 0)?;
        }
        if self.evict_hashes.len() < stage_cap_rows {
            self.evict_hashes.resize(stage_cap_rows, 0)?;
        }
        if has_batch_states {
            self.clear_dirty();
            if self.batch_states.len() < rows {
                self.batch_states.resize(rows, 0)?;
            }
            self.batch_states[..rows].fill(0);
            self.dirty_slots.reserve(rows)?;
        }

        let mut batch_hits = 0usize;
        let mut has_mid_flush = false;
        let mut min_pending = 0usize;
        let mut chunk_hit_slots = [0u32; CHUNK];
        let mut chunk_miss_rows = [0u32; CHUNK];

        for chunk_start in (0..rows).step_by(CHUNK) {
            let chunk_len = CHUNK.min(rows - chunk_start);
            let hashes = keys.hashes();
            let words = keys.words();
            let pairs = keys.pairs();
            let tags_base = self.tags.ptr() as *const u16;
            let clock_base = self.clock.ptr();
            let rows_base = self.rows.ptr();
            let batch_states_ptr = if has_batch_states {
                self.batch_states.as_mut_ptr()
            } else {
                ptr::null_mut()
            };

            // Step 1: Pure SIMD tag-first exact-slot prefetch + probe over `chunk_start..chunk_end`.
            let (n_hits, n_misses) = match (self.mode, fast_key, direct_cols) {
                (EvictKeyMode::Word32, _, _) => dispatch_evict_probe(
                    tier,
                    is_sole_count_star,
                    inline_aggs,
                    has_batch_states,
                    Word32Probe { words },
                    hashes,
                    chunk_start,
                    chunk_len,
                    tags_base,
                    clock_base,
                    rows_base,
                    set_mask,
                    row_size,
                    key_size,
                    batch_states_ptr,
                    &mut chunk_hit_slots,
                    &mut chunk_miss_rows,
                ),
                (EvictKeyMode::Word64, _, _) => dispatch_evict_probe(
                    tier,
                    is_sole_count_star,
                    inline_aggs,
                    has_batch_states,
                    Word64Probe { words },
                    hashes,
                    chunk_start,
                    chunk_len,
                    tags_base,
                    clock_base,
                    rows_base,
                    set_mask,
                    row_size,
                    key_size,
                    batch_states_ptr,
                    &mut chunk_hit_slots,
                    &mut chunk_miss_rows,
                ),
                (EvictKeyMode::Pair, _, _) => dispatch_evict_probe(
                    tier,
                    is_sole_count_star,
                    inline_aggs,
                    has_batch_states,
                    PairProbe { pairs },
                    hashes,
                    chunk_start,
                    chunk_len,
                    tags_base,
                    clock_base,
                    rows_base,
                    set_mask,
                    row_size,
                    key_size,
                    batch_states_ptr,
                    &mut chunk_hit_slots,
                    &mut chunk_miss_rows,
                ),
                (EvictKeyMode::Generic, Some(DirectFastKey::Varchar1 { views, offset, .. }), _) => {
                    dispatch_evict_probe(
                        tier,
                        is_sole_count_star,
                        inline_aggs,
                        has_batch_states,
                        Varchar1Probe { views, offset },
                        hashes,
                        chunk_start,
                        chunk_len,
                        tags_base,
                        clock_base,
                        rows_base,
                        set_mask,
                        row_size,
                        key_size,
                        batch_states_ptr,
                        &mut chunk_hit_slots,
                        &mut chunk_miss_rows,
                    )
                }
                (
                    EvictKeyMode::Generic,
                    Some(DirectFastKey::U64Varchar { fixed, fixed_off, views, text_off, .. }),
                    _,
                ) => dispatch_evict_probe(
                    tier,
                    is_sole_count_star,
                    inline_aggs,
                    has_batch_states,
                    U64VarcharProbe { fixed, fixed_off, views, text_off },
                    hashes,
                    chunk_start,
                    chunk_len,
                    tags_base,
                    clock_base,
                    rows_base,
                    set_mask,
                    row_size,
                    key_size,
                    batch_states_ptr,
                    &mut chunk_hit_slots,
                    &mut chunk_miss_rows,
                ),
                (
                    EvictKeyMode::Generic,
                    Some(DirectFastKey::U32Varchar { fixed, fixed_off, views, text_off, .. }),
                    _,
                ) => dispatch_evict_probe(
                    tier,
                    is_sole_count_star,
                    inline_aggs,
                    has_batch_states,
                    U32VarcharProbe { fixed, fixed_off, views, text_off },
                    hashes,
                    chunk_start,
                    chunk_len,
                    tags_base,
                    clock_base,
                    rows_base,
                    set_mask,
                    row_size,
                    key_size,
                    batch_states_ptr,
                    &mut chunk_hit_slots,
                    &mut chunk_miss_rows,
                ),
                (EvictKeyMode::Generic, None, Some(dc)) => dispatch_evict_probe(
                    tier,
                    is_sole_count_star,
                    inline_aggs,
                    has_batch_states,
                    DirectGenericProbe { dc },
                    hashes,
                    chunk_start,
                    chunk_len,
                    tags_base,
                    clock_base,
                    rows_base,
                    set_mask,
                    row_size,
                    key_size,
                    batch_states_ptr,
                    &mut chunk_hit_slots,
                    &mut chunk_miss_rows,
                ),
                (EvictKeyMode::Generic, None, None) => {
                    // Rare fallback (>8 key cols or ARRAY keys): scalar probe via `keys.compare`.
                    let mut nh = 0usize;
                    let mut nm = 0usize;
                    for i in 0..chunk_len {
                        let r = chunk_start + i;
                        let hash = hashes[r];
                        let set = (hash as usize) & set_mask;
                        let tag = evict_tag(hash);
                        let set_slot_base = set * WAYS;
                        // SAFETY: `set < self.num_sets`.
                        let tags_v = u16x4::from_array(unsafe {
                            (tags_base.add(set_slot_base) as *const [u16; WAYS]).read()
                        });
                        let mut mk = eq_tags_mask(tags_v, tag);
                        let mut matched_slot = usize::MAX;
                        let mut matched_way = 0usize;
                        while mk != 0 {
                            let w = (mk.trailing_zeros() >> 4) as usize;
                            mk &= !(0xFFFFu64 << (w << 4));
                            let slot = set_slot_base + w;
                            let addr = rows_base as u64 + (slot * row_size) as u64;
                            // SAFETY: `addr` holds an occupied row of `key_spec.layout`.
                            if unsafe { (addr as *const u64).read_unaligned() } == hash {
                                let mut eq = [true];
                                // SAFETY: forwarded from caller.
                                unsafe {
                                    keys.compare(
                                        &key_spec.layout,
                                        tier,
                                        &[r as u32],
                                        &[addr],
                                        &mut eq,
                                    )?;
                                }
                                if eq[0] {
                                    matched_slot = slot;
                                    matched_way = w;
                                    break;
                                }
                            }
                        }
                        if matched_slot != usize::MAX {
                            let ref_bit = 1u8 << (4 + matched_way);
                            // SAFETY: `set < self.num_sets`.
                            let c = unsafe { *clock_base.add(set) };
                            if (c & ref_bit) == 0 {
                                unsafe { *clock_base.add(set) = c | ref_bit };
                            }
                            let state_addr =
                                rows_base as u64 + (matched_slot * row_size + key_size) as u64;
                            if is_sole_count_star {
                                // SAFETY: sole `COUNT(*)` stores `i64` at `key_size`.
                                unsafe {
                                    let dst = state_addr as *mut i64;
                                    dst.write_unaligned(dst.read_unaligned() + 1);
                                }
                            } else if let Some(inline) = inline_aggs {
                                // SAFETY: `r < rows` and `state_addr` is initialized.
                                unsafe { inline.update_one(r, state_addr) };
                            } else if has_batch_states {
                                // SAFETY: `r < rows <= batch_states.len()`, `nh < chunk_len`.
                                unsafe {
                                    *batch_states_ptr.add(r) = state_addr;
                                    chunk_hit_slots[nh] = matched_slot as u32;
                                }
                            }
                            nh += 1;
                        } else {
                            chunk_miss_rows[nm] = r as u32;
                            nm += 1;
                        }
                    }
                    (nh, nm)
                }
            };

            batch_hits += n_hits;
            #[cfg(test)]
            {
                self.total_hits += n_hits;
            }
            if has_batch_states && n_hits > 0 {
                for &slot in &chunk_hit_slots[..n_hits] {
                    self.mark_dirty(slot as usize)?;
                }
            }
            if n_misses == 0 {
                continue;
            }

            // Step 2: Resolve misses in `chunk_miss_rows[..n_misses]`, buffering victims in
            // `self.evict_stage` until `EVICT_FLUSH_THRESHOLD` rows accumulate.
            let tags_mut = self.tags.ptr() as *mut u16;
            let clock_mut = self.clock.ptr();
            let chunk_end = chunk_start + chunk_len;

            for &row_u32 in &chunk_miss_rows[..n_misses] {
                let r = row_u32 as usize;
                // SAFETY: `r < rows <= hashes.len()`.
                let hash = unsafe { *keys.hashes().get_unchecked(r) };
                let set = (hash as usize) & set_mask;
                let tag = evict_tag(hash);
                let set_slot_base = set * WAYS;
                // SAFETY: `set < self.num_sets`.
                let tags_v = u16x4::from_array(unsafe {
                    (tags_mut.add(set_slot_base) as *const [u16; WAYS]).read()
                });

                // Re-probe set: an earlier miss in this same chunk may have installed `r`'s key.
                let mut mk = eq_tags_mask(tags_v, tag);
                let mut hit_slot = usize::MAX;
                let mut hit_way = 0usize;
                while mk != 0 {
                    let w = (mk.trailing_zeros() >> 4) as usize;
                    mk &= !(0xFFFFu64 << (w << 4));
                    let slot = set_slot_base + w;
                    let slot_addr = self.row_addr(slot);
                    // SAFETY: `slot_addr` holds an occupied key of `self.mode`.
                    let is_eq = unsafe {
                        match self.mode {
                            EvictKeyMode::Word32 => {
                                (slot_addr as *const u32).read_unaligned()
                                    == (*keys.words().get_unchecked(r)) as u32
                            }
                            EvictKeyMode::Word64 => {
                                (slot_addr as *const u64).read_unaligned()
                                    == *keys.words().get_unchecked(r)
                            }
                            EvictKeyMode::Pair => {
                                ((slot_addr + 8) as *const [u64; 2]).read_unaligned()
                                    == *keys.pairs().get_unchecked(r)
                            }
                            EvictKeyMode::Generic => {
                                if (slot_addr as *const u64).read_unaligned() != hash {
                                    false
                                } else if let Some(fast) = fast_key {
                                    compare_fast_key(fast, r, slot_addr)
                                } else if let Some(dc) = direct_cols.as_ref() {
                                    dc.compare_one(r, slot_addr)
                                } else {
                                    let mut eq = [true];
                                    keys.compare(
                                        &key_spec.layout,
                                        tier,
                                        &[row_u32],
                                        &[slot_addr],
                                        &mut eq,
                                    )?;
                                    eq[0]
                                }
                            }
                        }
                    };
                    if is_eq {
                        hit_slot = slot;
                        hit_way = w;
                        break;
                    }
                }

                if hit_slot != usize::MAX {
                    batch_hits += 1;
                    #[cfg(test)]
                    {
                        self.total_hits += 1;
                    }
                    let ref_bit = 1u8 << (4 + hit_way);
                    // SAFETY: `set < self.num_sets`.
                    let c = unsafe { *clock_mut.add(set) };
                    if (c & ref_bit) == 0 {
                        unsafe { *clock_mut.add(set) = c | ref_bit };
                    }
                    let state_addr = self.row_addr(hit_slot) + key_size as u64;
                    if is_sole_count_star {
                        // SAFETY: sole `COUNT(*)` stores `i64` at `key_size`.
                        unsafe {
                            let dst = state_addr as *mut i64;
                            dst.write_unaligned(dst.read_unaligned() + 1);
                        }
                    } else if let Some((count_off, sum_off, vals)) = fast_count_sum {
                        // SAFETY: `r < rows` and `state_addr` holds initialized states.
                        unsafe {
                            let cp = (state_addr + count_off) as *mut i64;
                            cp.write_unaligned(cp.read_unaligned() + 1);
                            let v = *vals.add(r);
                            let is_val = v != i64::MIN;
                            let sp = (state_addr + sum_off) as *mut [i64; 2];
                            let [sum, cnt] = sp.read_unaligned();
                            let delta = select_unpredictable(is_val, v, 0);
                            sp.write_unaligned([sum.wrapping_add(delta), cnt + i64::from(is_val)]);
                        }
                    } else if let Some(inline) = inline_aggs {
                        // SAFETY: `r < rows` and `state_addr` is initialized.
                        unsafe { inline.update_one(r, state_addr) };
                    } else if has_batch_states {
                        // SAFETY: `r < rows <= self.batch_states.len()`.
                        unsafe { *self.batch_states.get_unchecked_mut(r) = state_addr };
                        self.mark_dirty(hit_slot)?;
                    }
                    continue;
                }

                #[cfg(test)]
                {
                    self.total_misses += 1;
                }
                let empty_mk = eq_tags_mask(tags_v, 0);
                let (way, is_evicting) = if empty_mk != 0 {
                    let w = (empty_mk.trailing_zeros() >> 4) as usize;
                    // Newly installed keys always start cold (`ref = 0`).
                    // SAFETY: `set < self.num_sets`.
                    unsafe {
                        let clock_ptr = clock_mut.add(set);
                        *clock_ptr &= !(1u8 << (4 + w));
                    }
                    (w, false)
                } else {
                    // Second-Chance CLOCK: sweep past referenced (hot) ways, clearing their ref
                    // bit on pass 1 and evicting the first unreferenced (cold) way.
                    // SAFETY: `set < self.num_sets`.
                    let clock_ptr = unsafe { clock_mut.add(set) };
                    let c = unsafe { *clock_ptr };
                    let mut hand = (c & 3) as usize;
                    let mut refs = c >> 4;
                    let victim = loop {
                        let bit = 1u8 << hand;
                        if (refs & bit) == 0 {
                            break hand;
                        }
                        refs &= !bit;
                        hand = (hand + 1) & 3;
                    };
                    let next_hand = ((victim + 1) & 3) as u8;
                    unsafe { *clock_ptr = (refs << 4) | next_hand };
                    (victim, true)
                };
                let slot = set_slot_base + way;
                let slot_addr = self.row_addr(slot);

                if is_evicting {
                    // Flush pending batch updates ONLY if this exact victim slot is dirty.
                    if has_batch_states && self.is_dirty(slot) {
                        // SAFETY: forwarded from caller.
                        unsafe {
                            self.flush_pending_range(
                                spec,
                                input,
                                min_pending,
                                chunk_end,
                                inputs,
                                heaps,
                            )?;
                        }
                        has_mid_flush = true;
                        min_pending = chunk_start;
                    }
                    // Stage the victim row into the cross-batch victim buffer.
                    // SAFETY: `slot_addr` holds an occupied `row_size`-byte row and
                    // `self.evict_count < EVICT_FLUSH_THRESHOLD + CHUNK`.
                    unsafe {
                        let victim_hash = self.stored_hash(slot_addr);
                        let idx = self.evict_count;
                        let stage_dst =
                            self.evict_stage.as_mut_ptr() as u64 + (idx * row_size) as u64;
                        copy_row(slot_addr, stage_dst, row_size);
                        *self.evict_hashes.get_unchecked_mut(idx) = victim_hash;
                        self.evict_count = idx + 1;
                        // Clear victim tag BEFORE `store_one` (which may OOM in `texts`) so no
                        // stale victim tag remains if key installation fails.
                        *tags_mut.add(slot) = 0;
                    }
                    self.occupied = self.occupied.saturating_sub(1);
                    #[cfg(test)]
                    {
                        self.total_evictions += 1;
                    }
                }

                // Install the new key and initial state into `slot`.
                // SAFETY: `slot_addr` holds `row_size` writable bytes; `r < rows`.
                unsafe {
                    match self.mode {
                        EvictKeyMode::Word32 => {
                            let w32 = (*keys.words().get_unchecked(r)) as u32;
                            (slot_addr as *mut u64).write_unaligned(w32 as u64);
                        }
                        EvictKeyMode::Word64 => {
                            (slot_addr as *mut u64).write_unaligned(*keys.words().get_unchecked(r));
                        }
                        EvictKeyMode::Pair => {
                            let pair = *keys.pairs().get_unchecked(r);
                            debug_assert!(key_size >= 24);
                            (slot_addr as *mut [u64; 3]).write_unaligned([hash, pair[0], pair[1]]);
                            if key_size >= 32 {
                                ((slot_addr + 24) as *mut u64).write_unaligned(0);
                            }
                        }
                        EvictKeyMode::Generic => {
                            if let Some(fast) = fast_key {
                                store_fast_key(fast, r, hash, slot_addr, texts)?;
                            } else if let Some(dc) = direct_cols.as_ref() {
                                dc.store_one(r, hash, slot_addr, Some(texts))?;
                            } else {
                                keys.store(
                                    &key_spec.layout,
                                    &[row_u32],
                                    &[slot_addr],
                                    Some(texts),
                                )?;
                            }
                        }
                    }
                    // Commit tag + occupancy only after key installation succeeds.
                    *tags_mut.add(slot) = tag;
                    self.occupied += 1;
                    let state_addr = slot_addr + key_size as u64;
                    if is_sole_count_star {
                        (state_addr as *mut i64).write_unaligned(1);
                    } else if let Some((count_off, sum_off, vals)) = fast_count_sum {
                        ((state_addr + count_off) as *mut i64).write_unaligned(1);
                        let v = *vals.add(r);
                        let is_val = v != i64::MIN;
                        let sum = select_unpredictable(is_val, v, 0);
                        ((state_addr + sum_off) as *mut [i64; 2])
                            .write_unaligned([sum, i64::from(is_val)]);
                    } else if let Some(inline) = inline_aggs {
                        inline.init_one(r, state_addr);
                    } else if has_state {
                        copy_row(spec.empty.as_ptr() as u64, state_addr, state_size);
                    }
                }
                if has_batch_states {
                    // SAFETY: `r < rows <= self.batch_states.len()`.
                    unsafe {
                        *self.batch_states.get_unchecked_mut(r) = slot_addr + key_size as u64
                    };
                    self.mark_dirty(slot)?;
                }
            }

            if self.evict_count >= flush_threshold {
                let count = self.evict_count;
                // SAFETY: `self.evict_stage` holds `count * row_size` valid victim rows.
                unsafe {
                    self.flush_staged_victims(
                        tier,
                        partitioning,
                        &self.evict_hashes[..count],
                        count,
                        partitions,
                        &mut swwc,
                        spilled_bytes,
                    )?;
                }
                self.evict_count = 0;
            }
        }

        if has_batch_states {
            if !has_mid_flush {
                // Fast path: every row `0..rows` resolved without evicting a dirty slot -> one
                // contiguous `Sel::All(rows)` aggregate pass for the whole batch!
                // SAFETY: `self.batch_states[..rows]` holds initialized live state addresses.
                unsafe {
                    inputs.add_all_each(spec, input, &self.batch_states[..rows], heaps)?;
                }
                self.clear_dirty();
            } else {
                // SAFETY: forwarded from caller.
                unsafe {
                    self.flush_pending_range(spec, input, min_pending, rows, inputs, heaps)?;
                }
            }
        }

        self.window_rows = self.window_rows.saturating_add(rows);
        self.window_hits = self.window_hits.saturating_add(batch_hits);
        let is_low_hit = if self.window_rows >= EVAL_WINDOW_ROWS {
            let is_low = self.window_hits.saturating_mul(4) < self.window_rows;
            self.window_rows = 0;
            self.window_hits = 0;
            is_low
        } else {
            false
        };
        Ok(EvictBatchOutcome { is_low_hit })
    }

    /// Flushes every occupied slot in this evicting table into `partitions` (via `swwc` when
    /// active) in batched chunks and resets the table to empty.
    pub(super) fn flush_all(
        &mut self,
        tier: Tier,
        partitioning: Partitioning,
        partitions: &mut Spread,
        mut swwc: Option<&mut SwwcBuffer>,
        spilled_bytes: &mut usize,
    ) -> KernelResult<()> {
        if self.evict_count > 0 {
            let count = self.evict_count;
            // SAFETY: `self.evict_stage` holds `count * self.row_size` valid victim rows.
            unsafe {
                self.flush_staged_victims(
                    tier,
                    partitioning,
                    &self.evict_hashes[..count],
                    count,
                    partitions,
                    &mut swwc,
                    spilled_bytes,
                )?;
            }
            self.evict_count = 0;
        }
        if self.occupied == 0 || self.num_sets == 0 {
            self.clear_metadata();
            return Ok(());
        }
        let row_size = self.row_size;
        let stage_need = CHUNK.saturating_mul(row_size);
        if self.evict_stage.len() < stage_need {
            self.evict_stage.resize(stage_need, 0)?;
        }
        let total_slots = self.num_sets * WAYS;
        let tags_base = self.tags.ptr() as *mut u16;
        let mut hashes = [0u64; CHUNK];
        let mut count = 0usize;
        for slot in 0..total_slots {
            // SAFETY: `slot < total_slots`.
            let tag = unsafe { *tags_base.add(slot) };
            if tag == 0 {
                continue;
            }
            let addr = self.row_addr(slot);
            // SAFETY: `addr` holds an occupied `(key, state)` row and `count < CHUNK`.
            unsafe {
                hashes[count] = self.stored_hash(addr);
                let dst = self.evict_stage.as_mut_ptr() as u64 + (count * row_size) as u64;
                copy_row(addr, dst, row_size);
                *tags_base.add(slot) = 0;
            }
            count += 1;
            self.occupied = self.occupied.saturating_sub(1);
            if count == CHUNK {
                // SAFETY: `self.evict_stage` holds `CHUNK * row_size` valid rows.
                unsafe {
                    self.flush_staged_victims(
                        tier,
                        partitioning,
                        &hashes[..count],
                        count,
                        partitions,
                        &mut swwc,
                        spilled_bytes,
                    )?;
                }
                count = 0;
            }
        }
        if count > 0 {
            // SAFETY: `self.evict_stage` holds `count * row_size` valid rows.
            unsafe {
                self.flush_staged_victims(
                    tier,
                    partitioning,
                    &hashes[..count],
                    count,
                    partitions,
                    &mut swwc,
                    spilled_bytes,
                )?;
            }
        }
        debug_assert_eq!(self.occupied, 0);
        // SAFETY: `self.clock` holds `self.num_sets` bytes.
        unsafe { ptr::write_bytes(self.clock.ptr(), 0, self.num_sets) };
        self.clear_dirty();
        self.flush_rows.clear();
        self.flush_states.clear();
        self.window_rows = 0;
        self.window_hits = 0;
        Ok(())
    }
}

/// Zero-cost monomorphic key probe used inside [`EvictProbeTask`] (zero closures, zero dynamic dispatch).
trait EvictKeyProbe {
    const HAS_TEXT_PREFETCH: bool;

    #[inline(always)]
    fn has_text_prefetch(&self) -> bool {
        Self::HAS_TEXT_PREFETCH
    }

    /// Prefetches variable-width payloads of stored row `slot_addr` when `HAS_TEXT_PREFETCH` is true.
    ///
    /// # Safety
    /// `slot_addr` points to an occupied row in `EvictingTable::rows`.
    #[inline(always)]
    unsafe fn prefetch_text(&self, _slot_addr: u64) {}

    /// Compares batch row `row` (with precomputed `hash`) against occupied row `slot_addr`.
    ///
    /// # Safety
    /// `row` is within batch bounds and `slot_addr` points to an occupied row in `EvictingTable::rows`.
    unsafe fn is_match(&self, row: usize, hash: u64, slot_addr: u64) -> bool;
}

struct Word32Probe<'a> {
    words: &'a [u64],
}

impl EvictKeyProbe for Word32Probe<'_> {
    const HAS_TEXT_PREFETCH: bool = false;

    #[inline(always)]
    unsafe fn is_match(&self, row: usize, _hash: u64, slot_addr: u64) -> bool {
        // SAFETY: `row < words.len()` and `slot_addr` holds a 4-byte `Word32` key.
        unsafe {
            (slot_addr as *const u32).read_unaligned() == (*self.words.get_unchecked(row)) as u32
        }
    }
}

struct Word64Probe<'a> {
    words: &'a [u64],
}

impl EvictKeyProbe for Word64Probe<'_> {
    const HAS_TEXT_PREFETCH: bool = false;

    #[inline(always)]
    unsafe fn is_match(&self, row: usize, _hash: u64, slot_addr: u64) -> bool {
        // SAFETY: `row < words.len()` and `slot_addr` holds an 8-byte `Word64` key.
        unsafe { (slot_addr as *const u64).read_unaligned() == *self.words.get_unchecked(row) }
    }
}

struct PairProbe<'a> {
    pairs: &'a [[u64; 2]],
}

impl EvictKeyProbe for PairProbe<'_> {
    const HAS_TEXT_PREFETCH: bool = false;

    #[inline(always)]
    unsafe fn is_match(&self, row: usize, _hash: u64, slot_addr: u64) -> bool {
        // SAFETY: `row < pairs.len()` and `slot_addr + 8` holds `[pair0, pair1]`.
        unsafe {
            ((slot_addr + 8) as *const [u64; 2]).read_unaligned() == *self.pairs.get_unchecked(row)
        }
    }
}

/// Prefetches out-of-line `VARCHAR` payload stored at `slot_addr + offset`.
#[inline(always)]
unsafe fn prefetch_varchar_slot(slot_addr: u64, offset: usize) {
    // SAFETY: `slot_addr + offset` holds an inline-packed `VARCHAR` `View`.
    unsafe {
        let view = ((slot_addr as usize + offset) as *const View).read_unaligned();
        let len = view.len();
        if len > MAX_INLINE_TEXT_BYTES {
            let addr = view.address() as *const u8;
            prefetch_read(addr);
            if len > 64 {
                prefetch_read(addr.wrapping_add(64));
            }
        }
    }
}

struct Varchar1Probe {
    views: *const View,
    offset: usize,
}

impl EvictKeyProbe for Varchar1Probe {
    const HAS_TEXT_PREFETCH: bool = true;

    #[inline(always)]
    unsafe fn prefetch_text(&self, slot_addr: u64) {
        // SAFETY: forwarded to caller.
        unsafe { prefetch_varchar_slot(slot_addr, self.offset) };
    }

    #[inline(always)]
    unsafe fn is_match(&self, row: usize, hash: u64, slot_addr: u64) -> bool {
        // SAFETY: `row < rows` and `slot_addr` holds `[hash, View]`.
        unsafe {
            if (slot_addr as *const u64).read_unaligned() != hash {
                return false;
            }
            let v = *self.views.add(row);
            let other = ((slot_addr as usize + self.offset) as *const View).read_unaligned();
            is_same_varchar_view_and_stored_inline(v, other)
        }
    }
}

struct U64VarcharProbe {
    fixed: *const u64,
    fixed_off: usize,
    views: *const View,
    text_off: usize,
}

impl EvictKeyProbe for U64VarcharProbe {
    const HAS_TEXT_PREFETCH: bool = true;

    #[inline(always)]
    unsafe fn prefetch_text(&self, slot_addr: u64) {
        // SAFETY: forwarded to caller.
        unsafe { prefetch_varchar_slot(slot_addr, self.text_off) };
    }

    #[inline(always)]
    unsafe fn is_match(&self, row: usize, hash: u64, slot_addr: u64) -> bool {
        // SAFETY: `row < rows` and `slot_addr` holds `[hash, u64, View]` (or `[hash, View, u64]`).
        unsafe {
            if (slot_addr as *const u64).read_unaligned() != hash {
                return false;
            }
            if ((slot_addr as usize + self.fixed_off) as *const u64).read_unaligned()
                != *self.fixed.add(row)
            {
                return false;
            }
            let v = *self.views.add(row);
            let other = ((slot_addr as usize + self.text_off) as *const View).read_unaligned();
            is_same_varchar_view_and_stored_inline(v, other)
        }
    }
}

struct U32VarcharProbe {
    fixed: *const u32,
    fixed_off: usize,
    views: *const View,
    text_off: usize,
}

impl EvictKeyProbe for U32VarcharProbe {
    const HAS_TEXT_PREFETCH: bool = true;

    #[inline(always)]
    unsafe fn prefetch_text(&self, slot_addr: u64) {
        // SAFETY: forwarded to caller.
        unsafe { prefetch_varchar_slot(slot_addr, self.text_off) };
    }

    #[inline(always)]
    unsafe fn is_match(&self, row: usize, hash: u64, slot_addr: u64) -> bool {
        // SAFETY: `row < rows` and `slot_addr` holds `[hash, u32, View]` (or `[hash, View, u32]`).
        unsafe {
            if (slot_addr as *const u64).read_unaligned() != hash {
                return false;
            }
            if ((slot_addr as usize + self.fixed_off) as *const u32).read_unaligned()
                != *self.fixed.add(row)
            {
                return false;
            }
            let v = *self.views.add(row);
            let other = ((slot_addr as usize + self.text_off) as *const View).read_unaligned();
            is_same_varchar_view_and_stored_inline(v, other)
        }
    }
}

struct DirectGenericProbe {
    dc: DirectKeyCols,
}

impl EvictKeyProbe for DirectGenericProbe {
    const HAS_TEXT_PREFETCH: bool = true;

    #[inline(always)]
    fn has_text_prefetch(&self) -> bool {
        self.dc.has_variable_cols()
    }

    #[inline(always)]
    unsafe fn prefetch_text(&self, slot_addr: u64) {
        // SAFETY: forwarded to the caller.
        unsafe { self.dc.prefetch_stored_texts(slot_addr) };
    }

    #[inline(always)]
    unsafe fn is_match(&self, row: usize, hash: u64, slot_addr: u64) -> bool {
        // SAFETY: forwarded to the caller.
        unsafe {
            (slot_addr as *const u64).read_unaligned() == hash
                && self.dc.compare_one(row, slot_addr)
        }
    }
}

/// Zero-cost monomorphic hit-state updater hoisted outside [`EvictProbeTask`]'s inner loop.
trait EvictStateUpdater {
    /// Applies batch row `row`'s hit on `slot` (with state at `state_addr`, hit index `hit_idx`).
    ///
    /// # Safety
    /// `row < rows`, `hit_idx < CHUNK`, and `state_addr` points to an initialized state row.
    unsafe fn on_hit(&mut self, row: usize, slot: usize, state_addr: u64, hit_idx: usize);
}

struct NoStateUpdater;

impl EvictStateUpdater for NoStateUpdater {
    #[inline(always)]
    unsafe fn on_hit(&mut self, _row: usize, _slot: usize, _state_addr: u64, _hit_idx: usize) {}
}

struct SoleCountStarUpdater;

impl EvictStateUpdater for SoleCountStarUpdater {
    #[inline(always)]
    unsafe fn on_hit(&mut self, _row: usize, _slot: usize, state_addr: u64, _hit_idx: usize) {
        // SAFETY: sole `COUNT(*)` stores `i64` at `state_addr`.
        unsafe {
            let dst = state_addr as *mut i64;
            dst.write_unaligned(dst.read_unaligned() + 1);
        }
    }
}

struct CountAndSumI64Updater {
    count_off: u64,
    sum_off: u64,
    vals: *const i64,
}

impl EvictStateUpdater for CountAndSumI64Updater {
    #[inline(always)]
    unsafe fn on_hit(&mut self, row: usize, _slot: usize, state_addr: u64, _hit_idx: usize) {
        // SAFETY: `row < rows` validated in `InlineAggBatch::try_prepare`; offsets point at
        // `CountRows` (`i64`) and `SumCounted<i64>` (`[sum: i64, count: i64]`).
        unsafe {
            let cp = (state_addr + self.count_off) as *mut i64;
            cp.write_unaligned(cp.read_unaligned() + 1);
            let v = *self.vals.add(row);
            let is_val = v != i64::MIN;
            let sp = (state_addr + self.sum_off) as *mut [i64; 2];
            let [sum, cnt] = sp.read_unaligned();
            let delta = select_unpredictable(is_val, v, 0);
            sp.write_unaligned([sum.wrapping_add(delta), cnt + i64::from(is_val)]);
        }
    }
}

struct InlineBatchUpdater(InlineAggBatch);

impl EvictStateUpdater for InlineBatchUpdater {
    #[inline(always)]
    unsafe fn on_hit(&mut self, row: usize, _slot: usize, state_addr: u64, _hit_idx: usize) {
        // SAFETY: forwarded from caller.
        unsafe { self.0.update_one(row, state_addr) };
    }
}

struct BatchStatesUpdater<'a> {
    batch_states: *mut u64,
    hit_slots: &'a mut [u32; CHUNK],
}

impl EvictStateUpdater for BatchStatesUpdater<'_> {
    #[inline(always)]
    unsafe fn on_hit(&mut self, row: usize, slot: usize, state_addr: u64, hit_idx: usize) {
        // SAFETY: `row < rows` and `hit_idx < CHUNK`.
        unsafe {
            *self.batch_states.add(row) = state_addr;
            *self.hit_slots.get_unchecked_mut(hit_idx) = slot as u32;
        }
    }
}

struct EvictProbeTask<'a, P: EvictKeyProbe, U: EvictStateUpdater> {
    probe: P,
    updater: U,
    hashes: &'a [u64],
    chunk_start: usize,
    chunk_len: usize,
    tags_base: *const u16,
    clock_base: *mut u8,
    rows_base: *const u8,
    set_mask: usize,
    row_size: usize,
    key_size: usize,
    miss_rows: &'a mut [u32; CHUNK],
}

impl<P: EvictKeyProbe, U: EvictStateUpdater> SimdTask for EvictProbeTask<'_, P, U> {
    type Output = (usize, usize);

    #[inline(always)]
    fn run<S: Simd>(self, _simd: S) -> (usize, usize) {
        let Self {
            probe,
            mut updater,
            hashes,
            chunk_start,
            chunk_len,
            tags_base,
            clock_base,
            rows_base,
            set_mask,
            row_size,
            key_size,
            miss_rows,
        } = self;

        // Pass 1a: SIMD 4x`u16` tag check (`cmeq.4h + fmov` / `vpcmpeqw + vmovq`), storing the
        // candidate slot index (with bit 31 flagging rare multi-way tag collisions) and
        // prefetching ONLY the matched row slot (zero row prefetches wasted on cold misses).
        let mut cand_slots = [CAND_MISS; CHUNK];
        for i in 0..chunk_len {
            // SAFETY: `chunk_start + i < hashes.len()`.
            let hash = unsafe { *hashes.get_unchecked(chunk_start + i) };
            let set = (hash as usize) & set_mask;
            let tag = evict_tag(hash);
            let base_slot = set * WAYS;
            // SAFETY: `set < num_sets`.
            let tags_v = u16x4::from_array(unsafe {
                (tags_base.add(base_slot) as *const [u16; WAYS]).read()
            });
            let mk = eq_tags_mask(tags_v, tag);
            if mk != 0 {
                let w = (mk.trailing_zeros() >> 4) as usize;
                let slot = base_slot + w;
                let is_multi = (mk & !(0xFFFFu64 << (w << 4))) != 0;
                // SAFETY: `i < chunk_len <= CHUNK` and `slot < num_sets * WAYS`.
                unsafe {
                    *cand_slots.get_unchecked_mut(i) =
                        (slot as u32) | if is_multi { CAND_MULTI_BIT } else { 0 };
                    prefetch_read(rows_base.add(slot * row_size));
                }
            }
        }

        // Pass 1b (variable-width keys only): prefetch out-of-line text payloads directly from the
        // cached candidate slot without reloading hashes or re-computing set indices.
        if P::HAS_TEXT_PREFETCH && probe.has_text_prefetch() {
            for i in 0..chunk_len {
                // SAFETY: `i < chunk_len <= CHUNK`.
                let cand = unsafe { *cand_slots.get_unchecked(i) };
                if cand != CAND_MISS {
                    let slot = (cand & !CAND_MULTI_BIT) as usize;
                    let slot_addr = rows_base as u64 + (slot * row_size) as u64;
                    // SAFETY: `slot_addr` is an occupied row (`tag >= 1`).
                    unsafe { probe.prefetch_text(slot_addr) };
                }
            }
        }

        // Pass 2: verify exact key directly from cached candidate slot, update CLOCK ref bit only
        // if `0`, and apply fused state updates while the row is hot in L1 registers.
        let mut n_hits = 0usize;
        let mut n_misses = 0usize;
        for i in 0..chunk_len {
            let r = chunk_start + i;
            // SAFETY: `i < chunk_len <= CHUNK`.
            let cand = unsafe { *cand_slots.get_unchecked(i) };
            let mut matched_addr = 0u64;
            let mut matched_slot = 0usize;
            if cand != CAND_MISS {
                // SAFETY: `r < hashes.len()`.
                let hash = unsafe { *hashes.get_unchecked(r) };
                let first_slot = (cand & !CAND_MULTI_BIT) as usize;
                let first_addr = rows_base as u64 + (first_slot * row_size) as u64;
                // SAFETY: `first_addr` is an occupied row matching `probe`.
                if unsafe { probe.is_match(r, hash, first_addr) } {
                    matched_addr = first_addr;
                    matched_slot = first_slot;
                } else if (cand & CAND_MULTI_BIT) != 0 {
                    // Rare (~1 in 32,768) multi-way tag collision: check remaining ways in the set.
                    let base_slot = first_slot & !3;
                    let tag = evict_tag(hash);
                    // SAFETY: `base_slot < num_sets * WAYS`.
                    let tags_v = u16x4::from_array(unsafe {
                        (tags_base.add(base_slot) as *const [u16; WAYS]).read()
                    });
                    let first_w = first_slot & 3;
                    let mut rest = eq_tags_mask(tags_v, tag) & !(0xFFFFu64 << (first_w << 4));
                    while rest != 0 {
                        let w = (rest.trailing_zeros() >> 4) as usize;
                        rest &= !(0xFFFFu64 << (w << 4));
                        let slot = base_slot + w;
                        let slot_addr = rows_base as u64 + (slot * row_size) as u64;
                        // SAFETY: `slot_addr` is an occupied row matching `probe`.
                        if unsafe { probe.is_match(r, hash, slot_addr) } {
                            matched_addr = slot_addr;
                            matched_slot = slot;
                            break;
                        }
                    }
                }
            }
            if matched_addr != 0 {
                let matched_set = matched_slot >> 2;
                let ref_bit = 1u8 << (4 + (matched_slot & 3));
                // SAFETY: `matched_set < num_sets`.
                let c = unsafe { *clock_base.add(matched_set) };
                if (c & ref_bit) == 0 {
                    unsafe { *clock_base.add(matched_set) = c | ref_bit };
                }
                let state_addr = matched_addr + key_size as u64;
                // SAFETY: `r < rows`, `n_hits < CHUNK`, `state_addr` is initialized.
                unsafe { updater.on_hit(r, matched_slot, state_addr, n_hits) };
                n_hits += 1;
            } else {
                // SAFETY: `n_misses < chunk_len <= CHUNK`.
                unsafe { *miss_rows.get_unchecked_mut(n_misses) = r as u32 };
                n_misses += 1;
            }
        }
        (n_hits, n_misses)
    }
}

#[allow(clippy::too_many_arguments)]
#[inline(always)]
fn dispatch_evict_probe<P: EvictKeyProbe>(
    tier: Tier,
    is_sole_count_star: bool,
    inline_aggs: Option<InlineAggBatch>,
    has_batch_states: bool,
    probe: P,
    hashes: &[u64],
    chunk_start: usize,
    chunk_len: usize,
    tags_base: *const u16,
    clock_base: *mut u8,
    rows_base: *const u8,
    set_mask: usize,
    row_size: usize,
    key_size: usize,
    batch_states: *mut u64,
    hit_slots: &mut [u32; CHUNK],
    miss_rows: &mut [u32; CHUNK],
) -> (usize, usize) {
    if is_sole_count_star {
        dispatch(
            tier,
            EvictProbeTask {
                probe,
                updater: SoleCountStarUpdater,
                hashes,
                chunk_start,
                chunk_len,
                tags_base,
                clock_base,
                rows_base,
                set_mask,
                row_size,
                key_size,
                miss_rows,
            },
        )
    } else if let Some(inline) = inline_aggs {
        if let Some((count_off, sum_off, vals)) = inline.as_count_and_sum_i64() {
            dispatch(
                tier,
                EvictProbeTask {
                    probe,
                    updater: CountAndSumI64Updater { count_off, sum_off, vals },
                    hashes,
                    chunk_start,
                    chunk_len,
                    tags_base,
                    clock_base,
                    rows_base,
                    set_mask,
                    row_size,
                    key_size,
                    miss_rows,
                },
            )
        } else {
            dispatch(
                tier,
                EvictProbeTask {
                    probe,
                    updater: InlineBatchUpdater(inline),
                    hashes,
                    chunk_start,
                    chunk_len,
                    tags_base,
                    clock_base,
                    rows_base,
                    set_mask,
                    row_size,
                    key_size,
                    miss_rows,
                },
            )
        }
    } else if has_batch_states {
        dispatch(
            tier,
            EvictProbeTask {
                probe,
                updater: BatchStatesUpdater { batch_states, hit_slots },
                hashes,
                chunk_start,
                chunk_len,
                tags_base,
                clock_base,
                rows_base,
                set_mask,
                row_size,
                key_size,
                miss_rows,
            },
        )
    } else {
        dispatch(
            tier,
            EvictProbeTask {
                probe,
                updater: NoStateUpdater,
                hashes,
                chunk_start,
                chunk_len,
                tags_base,
                clock_base,
                rows_base,
                set_mask,
                row_size,
                key_size,
                miss_rows,
            },
        )
    }
}
