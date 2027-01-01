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

//! G-2 Cross-CPU L1d/L2 Frozen Heavy-Hitter Filter (`HeavyHitterTable`).
//!
//! Once a multi-driver local hash table has spilled repeatedly (`>= 2` spills) on a skewed
//! high-cardinality stream where hot keys still repeat (`!are_all_new`), the driver switches to
//! this cache-sized 4-way set-associative heavy-hitter filter:
//!
//! - **Cross-CPU L1d/L2 sizing**: `tags` is strictly bounded to `<= 16 KiB` (`<= 2,048` 4-way
//!   sets) so Pass 1a probes stay L1d-resident on Intel, AMD, and ARM64 CPUs, while total
//!   `tags + rows` stays within `(l2_cache_bytes() / 4).clamp(64 KiB, 256 KiB)` (or smaller under
//!   a query memory limit).
//! - **Zero-eviction 2-hit Bloom doorkeeper warmup -> Frozen read-only tags**: during warmup
//!   (`WARMUP_ROWS = 4,096`), a reusable 16 KiB 2-hash Bloom filter admits only keys seen `>= 2`
//!   times into empty ways (up to `75%` load) with zero evictions, zero CLOCK metadata, and zero
//!   mid-batch dirty flushes. Once warmed up, the doorkeeper is freed and `tags` becomes 100%
//!   read-only in L1d.
//! - **Zero-write cold-miss bypass to `arg_rows` + SWWC**: cold misses perform zero writes to
//!   `tags` or `rows` and route directly into `spilled.arg_rows` + `arg_swwc` (keeping 8/16/32B
//!   SWWC and Stage-2 `InPlaceArgGroups` / `DirectCountTopK` singleton-skipping active), while
//!   the `<= 4K` resident hot rows flush once at end of Stage-1 (or on bounded drift re-seed) into
//!   `spilled.rows`.
//! - **Principled cost-model exit + Straggler Guard + Bounded Drift Re-Seed**: evaluates hit rate
//!   every [`EVAL_WINDOW_ROWS`] rows against the branchless break-even threshold (`30..=50%`
//!   by key/SWWC/agg weight), protects Stage-2 partitions from single-key skew stragglers via a
//!   zero-inner-loop sampled Misra-Gries tracker, and allows rate-limited drift re-seeding when a
//!   previously productive stream shifts its heavy hitters.

use crate::allocator::{AcVec, QdbAllocator};
use crate::kernel::agg::heap::Heap;
use crate::kernel::error::{KernelError, KernelResult};
use crate::kernel::expr::arena::Arena;
use crate::kernel::expr::types::SqlType;
use crate::kernel::expr::vector::Value;
use crate::kernel::expr::view::View;
use crate::kernel::group::apart::{collect_packed8_args, collect_packed_args};
use crate::kernel::group::hash::Spilled;
use crate::kernel::group::inputs::{GroupInput, Inputs};
use crate::kernel::group::spec::{ArgRowSpec, GroupSpec, InlineEvictOp};
use crate::kernel::group::swwc::SwwcBuffer;
use crate::kernel::hash::hash_word;
use crate::kernel::key_columns::{
    is_pair, is_same_varchar_view_and_stored_inline, DirectFastKey, DirectKeyCols, KeyForm,
    KeyReader, Keys, SymbolKeys,
};
use crate::kernel::lists::{Excess, Renew};
use crate::kernel::partition::{Partitioning, Spread};
use crate::kernel::prefetch::{l2_cache_bytes, prefetch_read};
use crate::kernel::row_store::{
    copy_row, copy_stride_to_targets, pack_inline_text, scatter_arg_columns_selected, Block, Field,
    PackedArg, MAX_INLINE_TEXT_BYTES, MAX_STACK_COLUMNS,
};
use crate::kernel::simd::{dispatch, Simd, SimdTask, Tier, CHUNK};
use std::hint::select_unpredictable;
use std::ptr;
use std::simd::cmp::SimdPartialEq;
use std::simd::u16x4;

/// Associativity of each set.
const WAYS: usize = 4;
/// Maximum number of 4-way sets (`2,048 * 4 * 2 B = 16 KiB` tags, fitting L1d on all CPUs).
const MAX_SETS: usize = 2_048;
/// Minimum number of 4-way sets (`256 * 4 = 1,024` slots) before skipping heavy-hitter activation.
const MIN_SETS: usize = 256;
/// Lower clamp on L2-derived table budget (`64 KiB`, e.g., 256 KiB Skylake L2 / 4).
const MIN_L2_BUDGET_BYTES: usize = 64 << 10;
/// Upper clamp on L2-derived table budget (`256 KiB`, e.g., 1 MiB Zen 5 L2 / 4, bounded on Apple Silicon).
const MAX_L2_BUDGET_BYTES: usize = 256 << 10;
/// Size of the 2-hit Bloom doorkeeper in bits (`131,072` bits = `16 KiB`, L1d-resident).
const DOORKEEPER_BITS: usize = 1 << 17;
const DOORKEEPER_MASK: usize = DOORKEEPER_BITS - 1;
const DOORKEEPER_WORDS: usize = DOORKEEPER_BITS / 64;
const DOORKEEPER_BYTES: usize = DOORKEEPER_WORDS * size_of::<u64>();
/// Rows observed during initial 2-hit doorkeeper warmup before freezing `tags`.
const WARMUP_ROWS: usize = 4_096;
/// Rows observed during a bounded drift re-seed warmup.
const REWARM_ROWS: usize = 4_096;
/// Rows per Frozen hit-rate evaluation window before deciding whether to re-seed or exit to `Pass::Skip`.
const EVAL_WINDOW_ROWS: usize = 16_384;
/// Minimum productive Frozen windows before allowing the first drift re-seed.
const FIRST_RESEED_MIN_WINDOWS: u32 = 1;
/// Minimum productive Frozen windows between subsequent drift re-seeds.
/// Rate-limiting (32K productive rows between subsequent re-seeds) lets time-sorted streaming
/// sessions adapt to recurring heavy-hitter shifts without unbounded re-seed thrashing.
const NEXT_RESEED_MIN_WINDOWS: u32 = 2;
/// Maximum number of aggregates fused inline into [`HeavyHitterProbeTask`] Pass 2.
const MAX_INLINE_AGGS: usize = 4;
/// Sentinel stored in `cand_slots[i]` when Pass 1a found no matching 16-bit tag.
const CAND_MISS: u32 = u32::MAX;
/// Bit 31 of `cand_slots[i]`: set when `>= 2` ways in the 4-way set matched the same 16-bit tag.
const CAND_MULTI_BIT: u32 = 1 << 31;
/// Number of tracked slots in the sampled Misra-Gries single-key straggler detector.
const STRAGGLER_SLOTS: usize = 16;
/// Number of rows sampled per chunk for the straggler detector (4 / 256 rows = 256 samples / window).
const SAMPLES_PER_CHUNK: usize = 4;
/// Coprime stride for chunk sampling (coprime to 256 and small periodic moduli).
const SAMPLE_STRIDE: usize = 61;
/// Alternate prime stride used when `chunk_len` is a multiple of [`SAMPLE_STRIDE`].
const SAMPLE_STRIDE_ALT: usize = 59;

/// Returns a prime sampling stride coprime to `chunk_len` (`<= CHUNK = 256`) so straggler
/// sampling never locksteps onto a single row when `chunk_len` is a multiple of `61`.
#[inline(always)]
fn chunk_sample_stride(chunk_len: usize) -> usize {
    if chunk_len.is_multiple_of(SAMPLE_STRIDE) {
        SAMPLE_STRIDE_ALT
    } else {
        SAMPLE_STRIDE
    }
}

/// Returns whether `spec` is eligible for the L1d/L2 heavy-hitter filter.
#[inline(always)]
pub(super) fn is_evicting_eligible(spec: &GroupSpec) -> bool {
    spec.keys.is_some() && !spec.has_growing_aggs && !spec.merges_in_order && !spec.can_fail_update
}

/// Computes the principled physical cost-model minimum hit-rate percentage (`30..=50%`) required
/// for the branchless [`HeavyHitterTable`] probe to beat direct `Pass::Skip` scatter + Stage-2
/// merge.
#[inline]
pub(super) fn min_hit_pct(spec: &GroupSpec) -> usize {
    let has_varlen = spec
        .keys
        .as_ref()
        .is_some_and(|k| k.layout.fields().iter().any(|f| f.ty.is_variable()));
    let (skip_stride, is_arg_or_key_only) = if let Some(ar) = spec.arg_row.as_ref() {
        (ar.row_size, true)
    } else if spec.aggregations.is_empty() {
        (spec.row_size(), true)
    } else {
        (spec.row_size(), false)
    };
    let is_swwc_stride =
        is_arg_or_key_only && SwwcBuffer::supports_stride(skip_stride) && !spec.merges_in_order;
    if has_varlen {
        if is_swwc_stride && SwwcBuffer::is_single_line_stride(skip_stride) {
            32
        } else {
            30
        }
    } else {
        let is_light_aggs = spec.aggregations.is_empty()
            || spec.is_sole_count_star
            || (spec.conditions.is_empty()
                && spec.aggregations.len() <= 2
                && spec.aggregations.iter().all(|a| a.inline_evict.is_some()));
        if !is_swwc_stride || !is_light_aggs {
            35
        } else if skip_stride <= 8 {
            50
        } else if skip_stride <= 16 {
            45
        } else {
            38
        }
    }
}

/// Computes a non-zero 16-bit tag from bits `16..32` of `hash` (disjoint from low set-index bits
/// `0..11` and top partition bits `48..64`).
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

/// Tests whether `hash` has been observed before in the 16 KiB 2-hash Bloom doorkeeper, setting
/// both bits on first occurrence and returning `true` iff both bits were already set.
#[inline(always)]
fn doorkeeper_check_and_set(dk: &mut [u64], hash: u64) -> bool {
    debug_assert_eq!(dk.len(), DOORKEEPER_WORDS);
    let b1 = (hash as usize) & DOORKEEPER_MASK;
    let b2 = ((hash >> 17) as usize) & DOORKEEPER_MASK;
    let w1 = b1 >> 6;
    let m1 = 1u64 << (b1 & 63);
    let w2 = b2 >> 6;
    let m2 = 1u64 << (b2 & 63);
    // SAFETY: `b1, b2 <= DOORKEEPER_MASK` so `w1, w2 < DOORKEEPER_WORDS == dk.len()`.
    unsafe {
        let v1 = *dk.get_unchecked(w1);
        let v2 = *dk.get_unchecked(w2);
        let seen_before = ((v1 & m1) != 0) & ((v2 & m2) != 0);
        if !seen_before {
            *dk.get_unchecked_mut(w1) = v1 | m1;
            // Re-read `w2` so `w1 == w2` preserves `m1`.
            *dk.get_unchecked_mut(w2) |= m2;
        }
        seen_before
    }
}

/// Sampled 16-slot Misra-Gries tracker detecting single-key partition stragglers across all rows
/// (hits and misses) with zero inner-loop overhead (`4` samples per 256-row chunk).
#[derive(Clone, Debug)]
struct StragglerSampler {
    slots: [u32; STRAGGLER_SLOTS],
    counts: [u16; STRAGGLER_SLOTS],
    total_samples: u32,
}

impl StragglerSampler {
    fn new() -> Self {
        Self {
            slots: [u32::MAX; STRAGGLER_SLOTS],
            counts: [0; STRAGGLER_SLOTS],
            total_samples: 0,
        }
    }

    fn clear(&mut self) {
        self.slots.fill(u32::MAX);
        self.counts.fill(0);
        self.total_samples = 0;
    }

    #[inline(always)]
    fn record(&mut self, slot: u32) {
        self.total_samples = self.total_samples.saturating_add(1);
        if slot == u32::MAX {
            return;
        }
        let mut empty_idx = usize::MAX;
        for i in 0..STRAGGLER_SLOTS {
            if self.counts[i] > 0 && self.slots[i] == slot {
                self.counts[i] = self.counts[i].saturating_add(1);
                return;
            }
            if self.counts[i] == 0 && empty_idx == usize::MAX {
                empty_idx = i;
            }
        }
        if empty_idx != usize::MAX {
            self.slots[empty_idx] = slot;
            self.counts[empty_idx] = 1;
        } else {
            for c in &mut self.counts {
                *c = c.saturating_sub(1);
            }
        }
    }

    /// Returns `true` when any single heavy-hitter slot accounts for at least
    /// `1 / clamp(2 * drivers, 8, 32)` of all sampled rows (`3.125%..12.5%`), preventing
    /// `Pass::Skip` from creating an unsplittable single-partition Stage-2 straggler.
    #[inline]
    fn has_straggler(&self, drivers: usize) -> bool {
        if self.total_samples < 32 {
            return false;
        }
        let max_count = self.counts.iter().copied().max().unwrap_or(0) as usize;
        let denom = drivers.saturating_mul(2).clamp(8, 32);
        max_count >= 4 && max_count.saturating_mul(denom) >= self.total_samples as usize
    }
}

/// Lifecycle phase of [`HeavyHitterTable`].
#[derive(Copy, Clone, Debug, PartialEq, Eq)]
enum TablePhase {
    /// Admitting keys seen `>= 2` times in the 16 KiB 2-hit Bloom doorkeeper into empty ways.
    Warmup {
        target_rows: usize,
        seen_rows: usize,
        hits: usize,
    },
    /// Read-only key set (`tags` frozen in L1d); hits fold in-place, cold misses bypass zero-write.
    Frozen,
}

/// Key access specialization for [`HeavyHitterTable`].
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
    /// Returns `Ok(None)` when any aggregation needs the general [`Inputs::add_selected_each`] path.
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

    /// Returns `(count_offset, sum_offset, vals_ptr)` when this batch is `COUNT(*) + SUM(LONG)`.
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

    /// Reads state at `src_state`, folds batch row `row`, and writes the result to `dst_state`.
    /// When `dst_state` points to a sink dummy slot (on a branchless miss), reads come from
    /// `src_state` with zero store-to-load forwarding dependency across consecutive misses.
    ///
    /// # Safety
    /// `row < rows`, `src_state` points to initialized memory of `spec.state_size` bytes, and
    /// `dst_state` points to writable memory of `spec.state_size` bytes.
    #[inline(always)]
    unsafe fn update_one_to(&self, row: usize, src_state: u64, dst_state: u64) {
        // SAFETY: all slice pointers were validated for `>= rows` elements in `try_prepare`.
        unsafe {
            for op in &self.ops[..self.len] {
                let src = src_state + op.offset;
                let dst = dst_state + op.offset;
                match op.kind {
                    ResolvedAggKind::CountOne => {
                        let cur = (src as *const i64).read_unaligned();
                        (dst as *mut i64).write_unaligned(cur.wrapping_add(1));
                    }
                    ResolvedAggKind::CountI32(p) => {
                        let v = *p.add(row);
                        let cur = (src as *const i64).read_unaligned();
                        (dst as *mut i64)
                            .write_unaligned(cur.wrapping_add(i64::from(v != i32::MIN)));
                    }
                    ResolvedAggKind::CountIpv4(p) => {
                        let v = *p.add(row);
                        let cur = (src as *const i64).read_unaligned();
                        (dst as *mut i64).write_unaligned(cur.wrapping_add(i64::from(v != 0)));
                    }
                    ResolvedAggKind::CountI64(p) => {
                        let v = *p.add(row);
                        let cur = (src as *const i64).read_unaligned();
                        (dst as *mut i64)
                            .write_unaligned(cur.wrapping_add(i64::from(v != i64::MIN)));
                    }
                    ResolvedAggKind::CountF32(p) => {
                        let v = *p.add(row);
                        let cur = (src as *const i64).read_unaligned();
                        (dst as *mut i64)
                            .write_unaligned(cur.wrapping_add(i64::from(v.is_finite())));
                    }
                    ResolvedAggKind::CountF64(p) => {
                        let v = *p.add(row);
                        let cur = (src as *const i64).read_unaligned();
                        (dst as *mut i64)
                            .write_unaligned(cur.wrapping_add(i64::from(v.is_finite())));
                    }
                    ResolvedAggKind::SumNarrowShort(p) => {
                        let v = *p.add(row) as i64;
                        let cur = (src as *const i64).read_unaligned();
                        let start = select_unpredictable(cur == i64::MIN, 0, cur);
                        (dst as *mut i64).write_unaligned(start.wrapping_add(v));
                    }
                    ResolvedAggKind::SumNarrowInt(p) => {
                        let v = *p.add(row);
                        let is_val = v != i32::MIN;
                        let cur = (src as *const i64).read_unaligned();
                        let start = select_unpredictable(cur == i64::MIN, 0, cur);
                        let next = select_unpredictable(is_val, start.wrapping_add(v as i64), cur);
                        (dst as *mut i64).write_unaligned(next);
                    }
                    ResolvedAggKind::SumCountedInt(p) => {
                        let v = *p.add(row);
                        let is_val = v != i32::MIN;
                        let [sum, cnt] = (src as *const [i64; 2]).read_unaligned();
                        let delta = select_unpredictable(is_val, v as i64, 0);
                        (dst as *mut [i64; 2]).write_unaligned([
                            sum.wrapping_add(delta),
                            cnt.wrapping_add(i64::from(is_val)),
                        ]);
                    }
                    ResolvedAggKind::SumCountedLong(p) => {
                        let v = *p.add(row);
                        let is_val = v != i64::MIN;
                        let [sum, cnt] = (src as *const [i64; 2]).read_unaligned();
                        let delta = select_unpredictable(is_val, v, 0);
                        (dst as *mut [i64; 2]).write_unaligned([
                            sum.wrapping_add(delta),
                            cnt.wrapping_add(i64::from(is_val)),
                        ]);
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
        // SAFETY: forwarded from caller.
        unsafe { self.update_one_to(row, state_addr, state_addr) };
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

/// Loads one dense packed argument (`width in {1, 2, 4, 8}`) at batch row `r`, shifted into place.
///
/// # Safety
/// `arg.ptr` has at least `(r + 1) * arg.width` readable bytes.
#[inline(always)]
unsafe fn load_packed_arg(arg: PackedArg, r: usize) -> u64 {
    // SAFETY: forwarded to the caller.
    let raw = unsafe {
        match arg.width {
            1 => *arg.ptr.add(r) as u64,
            2 => (arg.ptr.cast::<u16>().add(r)).read_unaligned() as u64,
            4 => (arg.ptr.cast::<u32>().add(r)).read_unaligned() as u64,
            _ => (arg.ptr.cast::<u64>().add(r)).read_unaligned(),
        }
    };
    raw << arg.shift
}

/// Scatters selected `arg_row.fields` of batch rows `row_indices` into `dsts`.
fn scatter_arg_fields_selected(
    tier: Tier,
    spec: &GroupSpec,
    inputs: &Inputs,
    fields: &[Field],
    row_indices: &[u32],
    dsts: &[u64],
) -> KernelResult<()> {
    for start in (0..fields.len()).step_by(MAX_STACK_COLUMNS) {
        let end = (start + MAX_STACK_COLUMNS).min(fields.len());
        let f_slice = &fields[start..end];
        let mut vecs = [std::mem::MaybeUninit::<&crate::kernel::expr::vector::Vector>::uninit();
            MAX_STACK_COLUMNS];
        for (i, slot) in (start..end).enumerate() {
            let vector = inputs
                .arg_vector(spec, slot)
                .ok_or_else(|| KernelError::invalid("missing arg vector for selected scatter"))?;
            vecs[i].write(vector);
        }
        // SAFETY: `0..f_slice.len()` were initialized above and `dsts` has room for `fields`.
        unsafe {
            let vecs_init = std::slice::from_raw_parts(
                vecs.as_ptr().cast::<&crate::kernel::expr::vector::Vector>(),
                f_slice.len(),
            );
            scatter_arg_columns_selected(tier, f_slice, vecs_init, row_indices, dsts)?;
        }
    }
    Ok(())
}

/// Per-batch resolved zero-write cold-miss bypass plan (computed once per batch outside chunks).
#[derive(Copy, Clone)]
enum BypassPlan<'a> {
    ArgWord32Zero,
    ArgWord32Packed4 { args: [PackedArg; 4], n_args: usize },
    ArgWord64Zero,
    ArgWord64One8 { vals0: &'a [u64] },
    ArgWord64Packed8 { args: [PackedArg; 4], n_args: usize },
    ArgWord64Two8 { vals0: &'a [u64], vals1: &'a [u64] },
    ArgCompactPair16 { args: [PackedArg; 4], n_args: usize },
    ArgCompactPair24 { args: [PackedArg; 4], n_args: usize },
    ArgCompactPairGeneric,
    ArgHashedPair32 { args: [PackedArg; 4], n_args: usize },
    ArgGeneric,
    StateKeysOnly,
    StateInline,
    StateDeferred,
}

impl<'a> BypassPlan<'a> {
    fn prepare(
        mode: EvictKeyMode,
        spec: &GroupSpec,
        arg_row: Option<&ArgRowSpec>,
        inputs: &'a Inputs,
        rows: usize,
        has_batch_states: bool,
    ) -> KernelResult<Self> {
        let Some(ar) = arg_row else {
            return Ok(if spec.state_size == 0 {
                Self::StateKeysOnly
            } else if !has_batch_states {
                Self::StateInline
            } else {
                Self::StateDeferred
            });
        };
        let fields = &ar.fields[..];
        let row_size = ar.row_size;
        if mode == EvictKeyMode::Word32 && row_size == 8 {
            if fields.is_empty() {
                return Ok(Self::ArgWord32Zero);
            }
            if (1..=4).contains(&fields.len()) {
                if let Some((args, n_args)) = collect_packed_args(spec, inputs, fields, 4, 4, rows)?
                {
                    return Ok(Self::ArgWord32Packed4 { args, n_args });
                }
            }
        }
        if mode == EvictKeyMode::Word64 && spec.key_size() == 8 {
            if fields.is_empty() && row_size == 8 {
                return Ok(Self::ArgWord64Zero);
            }
            if fields.len() == 1 && fields[0].offset == 8 && fields[0].width == 8 && row_size == 16
            {
                if let Some(v0) = inputs.arg_vector(spec, 0) {
                    if !v0.is_scalar() && !v0.is_compact() {
                        let vals0: &[u64] = v0.values()?;
                        if vals0.len() >= rows {
                            return Ok(Self::ArgWord64One8 { vals0 });
                        }
                    }
                }
            }
            if row_size == 16 && (1..=4).contains(&fields.len()) {
                if let Some((args, n_args)) = collect_packed8_args(spec, inputs, fields, 8, rows)? {
                    return Ok(Self::ArgWord64Packed8 { args, n_args });
                }
            }
            if fields.len() == 2
                && fields[0].offset == 8
                && fields[0].width == 8
                && fields[1].offset == 16
                && fields[1].width == 8
                && row_size == 24
            {
                if let (Some(v0), Some(v1)) =
                    (inputs.arg_vector(spec, 0), inputs.arg_vector(spec, 1))
                {
                    if !v0.is_scalar() && !v0.is_compact() && !v1.is_scalar() && !v1.is_compact() {
                        let vals0: &[u64] = v0.values()?;
                        let vals1: &[u64] = v1.values()?;
                        if vals0.len() >= rows && vals1.len() >= rows {
                            return Ok(Self::ArgWord64Two8 { vals0, vals1 });
                        }
                    }
                }
            }
        }
        if ar.is_hashless_pair {
            if row_size == 16 && fields.is_empty() {
                return Ok(Self::ArgCompactPair16 {
                    args: [PackedArg { ptr: ptr::null(), width: 0, shift: 0 }; 4],
                    n_args: 0,
                });
            }
            if row_size == 16 && (1..=4).contains(&fields.len()) {
                if let Some((args, n_args)) = collect_packed8_args(spec, inputs, fields, 8, rows)? {
                    return Ok(Self::ArgCompactPair16 { args, n_args });
                }
            }
            if row_size == 24 && (1..=4).contains(&fields.len()) {
                if let Some((args, n_args)) = collect_packed8_args(spec, inputs, fields, 16, rows)?
                {
                    return Ok(Self::ArgCompactPair24 { args, n_args });
                }
            }
            return Ok(Self::ArgCompactPairGeneric);
        }
        if mode == EvictKeyMode::Pair && row_size == 32 {
            if fields.is_empty() {
                return Ok(Self::ArgHashedPair32 {
                    args: [PackedArg { ptr: ptr::null(), width: 0, shift: 0 }; 4],
                    n_args: 0,
                });
            }
            if (1..=4).contains(&fields.len()) {
                if let Some((args, n_args)) = collect_packed8_args(spec, inputs, fields, 24, rows)?
                {
                    return Ok(Self::ArgHashedPair32 { args, n_args });
                }
            }
        }
        Ok(Self::ArgGeneric)
    }
}

/// Outcome of one [`HeavyHitterTable::push_batch`] call.
#[derive(Copy, Clone, Debug)]
pub(super) struct EvictBatchOutcome {
    /// True when the evaluated hit rate dropped below the physical cost-model threshold (without
    /// single-key straggler skew or bounded drift re-seed), signaling exit to `Pass::Skip`.
    pub is_low_hit: bool,
}

/// Cross-CPU L1d/L2 4-way set-associative frozen heavy-hitter table with 2-hit Bloom doorkeeper
/// warmup, zero-write cold-miss bypass to `arg_rows`/SWWC, straggler protection, and bounded
/// drift re-seeding.
pub(super) struct HeavyHitterTable {
    /// `num_sets * 4` `u16` tags (`<= 16 KiB` L1d-resident; `0` = empty, non-zero = occupied).
    tags: Block,
    /// `(num_sets * 4 + 1) * row_size` zeroed bytes storing packed `(key, state)` rows plus one
    /// trailing sink slot at index `num_sets * 4` for branchless miss writes (bounded by L2/4).
    rows: Block,
    /// Reusable `16 KiB` 2-hit Bloom doorkeeper allocated only during [`TablePhase::Warmup`] and
    /// freed immediately upon entering [`TablePhase::Frozen`].
    doorkeeper: Block,
    /// Scratch row indices for non-inline (`has_batch_states`) end-of-batch `add_selected_each`.
    flush_rows: AcVec<u32>,
    /// Scratch state addresses paired with `flush_rows`.
    flush_states: AcVec<u64>,
    /// Reusable L1-resident staging buffer (`<= CHUNK * max(row_size, arg_row_size)`) for generic
    /// SWWC bypass scatter and `flush_all`.
    stage_buf: AcVec<u8>,
    num_sets: usize,
    set_mask: usize,
    max_admit: usize,
    row_size: usize,
    key_size: usize,
    state_size: usize,
    mode: EvictKeyMode,
    min_hit_pct: usize,
    occupied: usize,
    phase: TablePhase,
    window_rows: usize,
    window_hits: usize,
    productive_windows: u32,
    reseed_count: u32,
    sample_cursor: usize,
    straggler: StragglerSampler,
    configured_drivers: usize,
    configured_query_limit: Option<usize>,
    #[cfg(test)]
    total_hits: usize,
    #[cfg(test)]
    total_misses: usize,
    #[cfg(test)]
    total_bypasses: usize,
}

// SAFETY: `HeavyHitterTable` owns its `Block`s exclusively on one `GroupDriver`.
unsafe impl Send for HeavyHitterTable {}

impl Renew for HeavyHitterTable {
    fn renew(&mut self, excess: &mut Excess) {
        self.clear_metadata();
        self.doorkeeper.free();
        self.flush_rows.renew(excess);
        self.flush_states.renew(excess);
        self.stage_buf.renew(excess);
        if excess.takes(self.total_bytes()) {
            self.tags.free();
            self.rows.free();
            self.num_sets = 0;
            self.set_mask = 0;
            self.max_admit = 0;
        }
    }
}

impl HeavyHitterTable {
    /// Computes the cross-CPU target number of 4-way sets for `(row_size, drivers, query_limit,
    /// l2_bytes)`, guaranteeing `tags <= 16 KiB` (L1d) and `tags + rows <= (l2 / 4).clamp(64K, 256K)`.
    pub(super) fn target_sets_for_l2(
        row_size: usize,
        drivers: usize,
        query_limit: Option<usize>,
        l2_bytes: usize,
    ) -> usize {
        if row_size == 0 {
            return 0;
        }
        let l2_budget = (l2_bytes / 4).clamp(MIN_L2_BUDGET_BYTES, MAX_L2_BUDGET_BYTES);
        let budget = match query_limit {
            Some(limit) => (limit / 16 / drivers.max(1)).min(l2_budget),
            None => l2_budget,
        };
        // Per set: 4 * row_size (rows) + 8 (4 * u16 tags). Zero CLOCK / dirty-bit bytes!
        let bytes_per_set = WAYS
            .saturating_mul(row_size)
            .saturating_add(WAYS * size_of::<u16>());
        let mut num_sets = MAX_SETS;
        while num_sets >= MIN_SETS && num_sets.saturating_mul(bytes_per_set) > budget {
            num_sets /= 2;
        }
        if num_sets < MIN_SETS {
            0
        } else {
            num_sets
        }
    }

    /// Computes the target number of 4-way sets using runtime hardware `l2_cache_bytes()`.
    pub(super) fn target_sets(
        row_size: usize,
        drivers: usize,
        query_limit: Option<usize>,
    ) -> usize {
        Self::target_sets_for_l2(row_size, drivers, query_limit, l2_cache_bytes())
    }

    /// Attempts to allocate an L1d/L2 heavy-hitter table for `spec` within `drivers` and
    /// `query_limit` budgets. Returns `Ok(None)` without failing if `spec` is ineligible or
    /// headroom is tight.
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
        // +1 trailing sink slot for branchless miss updates; zero-initialized so empty ways are
        // always safe to load speculatively during branchless fixed-key probes.
        let rows_bytes = (total_slots + 1) * row_size;
        let needed = tags_bytes
            .saturating_add(rows_bytes)
            .saturating_add(DOORKEEPER_BYTES)
            .saturating_add(8_192);
        if !allocator.has_room(needed) {
            return Ok(None);
        }
        let tags = match Block::zeroed_aligned(tags_bytes, allocator) {
            Ok(b) => b,
            Err(err) if err.is_out_of_memory() => return Ok(None),
            Err(err) => return Err(err),
        };
        let rows = match Block::zeroed_aligned(rows_bytes, allocator) {
            Ok(b) => b,
            Err(err) if err.is_out_of_memory() => return Ok(None),
            Err(err) => return Err(err),
        };
        let doorkeeper = match Block::zeroed_aligned(DOORKEEPER_BYTES, allocator) {
            Ok(b) => b,
            Err(err) if err.is_out_of_memory() => return Ok(None),
            Err(err) => return Err(err),
        };
        let mode = EvictKeyMode::of(spec)?;
        Ok(Some(Self {
            tags,
            rows,
            doorkeeper,
            flush_rows: AcVec::new_in(allocator.clone()),
            flush_states: AcVec::new_in(allocator.clone()),
            stage_buf: AcVec::new_in(allocator.clone()),
            num_sets,
            set_mask: num_sets - 1,
            max_admit: (total_slots * 3) / 4,
            row_size,
            key_size: spec.key_size(),
            state_size: spec.state_size,
            mode,
            min_hit_pct: min_hit_pct(spec),
            occupied: 0,
            phase: TablePhase::Warmup { target_rows: WARMUP_ROWS, seen_rows: 0, hits: 0 },
            window_rows: 0,
            window_hits: 0,
            productive_windows: 0,
            reseed_count: 0,
            sample_cursor: 0,
            straggler: StragglerSampler::new(),
            configured_drivers: drivers,
            configured_query_limit: query_limit,
            #[cfg(test)]
            total_hits: 0,
            #[cfg(test)]
            total_misses: 0,
            #[cfg(test)]
            total_bypasses: 0,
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
    pub(super) fn is_empty(&self) -> bool {
        self.occupied == 0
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
        (self.total_hits, self.total_misses, self.total_bypasses)
    }

    #[cfg(test)]
    pub(super) fn reseed_count(&self) -> u32 {
        self.reseed_count
    }

    #[cfg(test)]
    pub(super) fn is_frozen(&self) -> bool {
        self.phase == TablePhase::Frozen
    }

    #[cfg(test)]
    pub(super) fn occupied(&self) -> usize {
        self.occupied
    }

    fn total_bytes(&self) -> usize {
        self.tags
            .size()
            .saturating_add(self.rows.size())
            .saturating_add(self.doorkeeper.size())
    }

    /// Zeroes `tags`, resets doorkeeper/phase/counters without releasing `tags`/`rows` backing blocks.
    pub(super) fn clear_metadata(&mut self) {
        if self.num_sets > 0 {
            let total_slots = self.num_sets * WAYS;
            // SAFETY: `self.tags` is sized for `total_slots` `u16` tags.
            unsafe {
                ptr::write_bytes(self.tags.ptr(), 0, total_slots * size_of::<u16>());
            }
        }
        if self.doorkeeper.size() >= DOORKEEPER_BYTES {
            // SAFETY: `self.doorkeeper` has at least `DOORKEEPER_BYTES` writable bytes.
            unsafe { ptr::write_bytes(self.doorkeeper.ptr(), 0, DOORKEEPER_BYTES) };
        }
        self.flush_rows.clear();
        self.flush_states.clear();
        self.occupied = 0;
        self.phase = TablePhase::Warmup { target_rows: WARMUP_ROWS, seen_rows: 0, hits: 0 };
        self.window_rows = 0;
        self.window_hits = 0;
        self.productive_windows = 0;
        self.reseed_count = 0;
        self.sample_cursor = 0;
        self.straggler.clear();
        #[cfg(test)]
        {
            self.total_hits = 0;
            self.total_misses = 0;
            self.total_bypasses = 0;
        }
    }

    /// Ensures the 16 KiB 2-hit Bloom doorkeeper is allocated and zeroed for warmup.
    /// Returns `Ok(false)` on OOM so callers can exit cleanly to `Pass::Skip`.
    fn ensure_doorkeeper(&mut self, allocator: &QdbAllocator) -> KernelResult<bool> {
        if self.doorkeeper.size() >= DOORKEEPER_BYTES {
            return Ok(true);
        }
        if !allocator.has_room(DOORKEEPER_BYTES.saturating_add(4_096)) {
            return Ok(false);
        }
        match Block::zeroed_aligned(DOORKEEPER_BYTES, allocator) {
            Ok(b) => {
                self.doorkeeper = b;
                Ok(true)
            }
            Err(err) if err.is_out_of_memory() => Ok(false),
            Err(err) => Err(err),
        }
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

    /// Flushes `count` staged rows of `row_size` bytes from `self.stage_buf` with partition hashes
    /// `hashes` into `partitions` (via `swwc` when active) in one batched call.
    ///
    /// # Safety
    /// `self.stage_buf` holds `count * row_size` initialized bytes and `hashes.len() == count`.
    #[allow(clippy::too_many_arguments)]
    unsafe fn flush_staged_rows(
        stage_ptr: *const u8,
        row_size: usize,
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

    /// Writes `key` of batch row `r` into `dst` (for `state_rows` or `arg_rows`).
    ///
    /// # Safety
    /// `dst` holds writable key memory matching `self.mode` (and `is_arg_row`), and `r < rows`.
    #[allow(clippy::too_many_arguments)]
    #[inline(always)]
    unsafe fn store_key_into(
        mode: EvictKeyMode,
        fast_key: Option<DirectFastKey>,
        direct_cols: Option<&DirectKeyCols>,
        key_spec: &crate::kernel::key_spec::KeySpec,
        keys: &KeyReader,
        tier_is_arg_row: bool,
        key_size: usize,
        r: usize,
        hash: u64,
        dst: u64,
        texts: &mut Arena,
    ) -> KernelResult<()> {
        // SAFETY: forwarded to the caller.
        unsafe {
            match mode {
                EvictKeyMode::Word32 => {
                    let w32 = (*keys.words().get_unchecked(r)) as u32;
                    (dst as *mut u64).write_unaligned(w32 as u64);
                }
                EvictKeyMode::Word64 => {
                    (dst as *mut u64).write_unaligned(*keys.words().get_unchecked(r));
                }
                EvictKeyMode::Pair => {
                    let pair = *keys.pairs().get_unchecked(r);
                    debug_assert!(key_size >= 24);
                    (dst as *mut [u64; 3]).write_unaligned([hash, pair[0], pair[1]]);
                    // For state rows with 32B key padding, zero bytes 24..32; for hashed arg rows,
                    // bytes 24..32 hold packed arg fields written by `scatter_arg_fields_selected`.
                    if key_size >= 32 && !tier_is_arg_row {
                        ((dst + 24) as *mut u64).write_unaligned(0);
                    }
                }
                EvictKeyMode::Generic => {
                    if let Some(fast) = fast_key {
                        store_fast_key(fast, r, hash, dst, texts)?;
                    } else if let Some(dc) = direct_cols {
                        dc.store_one(r, hash, dst, Some(texts))?;
                    } else {
                        keys.store(&key_spec.layout, &[r as u32], &[dst], Some(texts))?;
                    }
                }
            }
        }
        Ok(())
    }

    /// Scatters `bypass_rows` (length `1..=CHUNK`) directly to `spilled.arg_rows` + `arg_swwc`
    /// (or `spilled.rows` + `rows_swwc` when `arg_row` is unavailable) with ZERO writes to
    /// `self.tags` or `self.rows`.
    ///
    /// # Safety
    /// Every row index in `bypass_rows` is `< input.rows`, `keys` and `inputs` are intact, and
    /// `texts` outlives all spilled rows.
    #[allow(clippy::too_many_arguments)]
    unsafe fn scatter_bypass_chunk(
        mode: EvictKeyMode,
        spec: &GroupSpec,
        arg_row: Option<&ArgRowSpec>,
        plan: BypassPlan<'_>,
        tier: Tier,
        partitioning: Partitioning,
        keys: &KeyReader,
        inputs: &Inputs,
        fast_key: Option<DirectFastKey>,
        direct_cols: Option<&DirectKeyCols>,
        is_sole_count_star: bool,
        fast_count_sum: Option<(u64, u64, *const i64)>,
        inline_aggs: Option<InlineAggBatch>,
        bypass_rows: &[u32],
        chunk_start: usize,
        chunk_state_addrs: &mut [u64; CHUNK],
        stage_buf: &mut AcVec<u8>,
        spilled: &mut Spilled,
        texts: &mut Arena,
        allocator: &QdbAllocator,
    ) -> KernelResult<()> {
        let n = bypass_rows.len();
        if n == 0 {
            return Ok(());
        }
        let hashes = keys.hashes();
        let words = keys.words();
        let pairs = keys.pairs();
        let key_spec = spec.key()?;
        let key_size = spec.key_size();
        let state_size = spec.state_size;
        let row_size = spec.row_size();
        let has_swwc_support = !spec.merges_in_order;

        match plan {
            BypassPlan::ArgWord32Zero => {
                let (spread, swwc, spilled_bytes) = spilled.ensure_arg_rows_with_swwc(
                    partitioning,
                    8,
                    has_swwc_support,
                    allocator,
                )?;
                if let Some(swwc) = swwc {
                    return swwc.scatter_word32_0_indexed(
                        tier,
                        partitioning,
                        hashes,
                        words,
                        bypass_rows,
                        spread,
                        spilled_bytes,
                    );
                }
                let mut bh = [0u64; CHUNK];
                let mut dsts = [0u64; CHUNK];
                for (i, &r) in bypass_rows.iter().enumerate() {
                    // SAFETY: `r < hashes.len()`.
                    bh[i] = unsafe { *hashes.get_unchecked(r as usize) };
                }
                spread.place(partitioning, &bh[..n], 8, &mut dsts[..n])?;
                for (i, &r) in bypass_rows.iter().enumerate() {
                    // SAFETY: `r < words.len()` and `dsts[i]` has 8 writable bytes.
                    unsafe {
                        let w32 = (*words.get_unchecked(r as usize)) as u32 as u64;
                        (dsts[i] as *mut u64).write_unaligned(w32);
                    }
                }
                *spilled_bytes = spilled_bytes.saturating_add(n * 8);
                Ok(())
            }
            BypassPlan::ArgWord32Packed4 { args, n_args } => {
                let (spread, swwc, spilled_bytes) = spilled.ensure_arg_rows_with_swwc(
                    partitioning,
                    8,
                    has_swwc_support,
                    allocator,
                )?;
                if let Some(swwc) = swwc {
                    // SAFETY: `collect_packed_args` validated `args` pointers for `rows` elements.
                    return unsafe {
                        swwc.scatter_word32_packed4_indexed(
                            tier,
                            partitioning,
                            hashes,
                            words,
                            &args[..n_args],
                            bypass_rows,
                            spread,
                            spilled_bytes,
                        )
                    };
                }
                let mut bh = [0u64; CHUNK];
                let mut dsts = [0u64; CHUNK];
                for (i, &r) in bypass_rows.iter().enumerate() {
                    bh[i] = unsafe { *hashes.get_unchecked(r as usize) };
                }
                spread.place(partitioning, &bh[..n], 8, &mut dsts[..n])?;
                for (i, &r) in bypass_rows.iter().enumerate() {
                    let r = r as usize;
                    // SAFETY: `r < rows` and `dsts[i]` has 8 writable bytes.
                    unsafe {
                        let key32 = (*words.get_unchecked(r)) as u32 as u64;
                        let mut v = 0u64;
                        for &a in &args[..n_args] {
                            v |= load_packed_arg(a, r);
                        }
                        (dsts[i] as *mut u64).write_unaligned(key32 | (v << 32));
                    }
                }
                *spilled_bytes = spilled_bytes.saturating_add(n * 8);
                Ok(())
            }
            BypassPlan::ArgWord64Zero => {
                let (spread, swwc, spilled_bytes) = spilled.ensure_arg_rows_with_swwc(
                    partitioning,
                    8,
                    has_swwc_support,
                    allocator,
                )?;
                if let Some(swwc) = swwc {
                    return swwc.scatter_word64_0_indexed(
                        tier,
                        partitioning,
                        hashes,
                        words,
                        bypass_rows,
                        spread,
                        spilled_bytes,
                    );
                }
                let mut bh = [0u64; CHUNK];
                let mut dsts = [0u64; CHUNK];
                for (i, &r) in bypass_rows.iter().enumerate() {
                    bh[i] = unsafe { *hashes.get_unchecked(r as usize) };
                }
                spread.place(partitioning, &bh[..n], 8, &mut dsts[..n])?;
                for (i, &r) in bypass_rows.iter().enumerate() {
                    // SAFETY: `r < words.len()` and `dsts[i]` has 8 writable bytes.
                    unsafe {
                        (dsts[i] as *mut u64).write_unaligned(*words.get_unchecked(r as usize));
                    }
                }
                *spilled_bytes = spilled_bytes.saturating_add(n * 8);
                Ok(())
            }
            BypassPlan::ArgWord64One8 { vals0 } => {
                let (spread, swwc, spilled_bytes) = spilled.ensure_arg_rows_with_swwc(
                    partitioning,
                    16,
                    has_swwc_support,
                    allocator,
                )?;
                if let Some(swwc) = swwc {
                    return swwc.scatter_word64_1x8_indexed(
                        tier,
                        partitioning,
                        hashes,
                        words,
                        vals0,
                        bypass_rows,
                        spread,
                        spilled_bytes,
                    );
                }
                let mut bh = [0u64; CHUNK];
                let mut dsts = [0u64; CHUNK];
                for (i, &r) in bypass_rows.iter().enumerate() {
                    bh[i] = unsafe { *hashes.get_unchecked(r as usize) };
                }
                spread.place(partitioning, &bh[..n], 16, &mut dsts[..n])?;
                for (i, &r) in bypass_rows.iter().enumerate() {
                    let r = r as usize;
                    // SAFETY: `r < rows` and `dsts[i]` has 16 writable bytes.
                    unsafe {
                        (dsts[i] as *mut [u64; 2])
                            .write_unaligned([*words.get_unchecked(r), *vals0.get_unchecked(r)]);
                    }
                }
                *spilled_bytes = spilled_bytes.saturating_add(n * 16);
                Ok(())
            }
            BypassPlan::ArgWord64Packed8 { args, n_args } => {
                let (spread, swwc, spilled_bytes) = spilled.ensure_arg_rows_with_swwc(
                    partitioning,
                    16,
                    has_swwc_support,
                    allocator,
                )?;
                if let Some(swwc) = swwc {
                    // SAFETY: `collect_packed8_args` validated `args` pointers for `rows` elements.
                    return unsafe {
                        swwc.scatter_word64_packed8_indexed(
                            tier,
                            partitioning,
                            hashes,
                            words,
                            &args[..n_args],
                            bypass_rows,
                            spread,
                            spilled_bytes,
                        )
                    };
                }
                let mut bh = [0u64; CHUNK];
                let mut dsts = [0u64; CHUNK];
                for (i, &r) in bypass_rows.iter().enumerate() {
                    bh[i] = unsafe { *hashes.get_unchecked(r as usize) };
                }
                spread.place(partitioning, &bh[..n], 16, &mut dsts[..n])?;
                for (i, &r) in bypass_rows.iter().enumerate() {
                    let r = r as usize;
                    // SAFETY: `r < rows` and `dsts[i]` has 16 writable bytes.
                    unsafe {
                        let mut v = 0u64;
                        for &a in &args[..n_args] {
                            v |= load_packed_arg(a, r);
                        }
                        (dsts[i] as *mut [u64; 2]).write_unaligned([*words.get_unchecked(r), v]);
                    }
                }
                *spilled_bytes = spilled_bytes.saturating_add(n * 16);
                Ok(())
            }
            BypassPlan::ArgWord64Two8 { vals0, vals1 } => {
                let (spread, swwc, spilled_bytes) = spilled.ensure_arg_rows_with_swwc(
                    partitioning,
                    24,
                    has_swwc_support,
                    allocator,
                )?;
                let mut bh = [0u64; CHUNK];
                for (i, &r) in bypass_rows.iter().enumerate() {
                    bh[i] = unsafe { *hashes.get_unchecked(r as usize) };
                }
                if let Some(swwc) = swwc {
                    let need = n * 24;
                    if stage_buf.len() < need {
                        stage_buf.resize(need, 0)?;
                    }
                    let base = stage_buf.as_mut_ptr();
                    for (i, &r) in bypass_rows.iter().enumerate() {
                        let r = r as usize;
                        // SAFETY: `r < rows` and `base + i * 24` has 24 writable bytes.
                        unsafe {
                            (base.add(i * 24) as *mut [u64; 3]).write_unaligned([
                                *words.get_unchecked(r),
                                *vals0.get_unchecked(r),
                                *vals1.get_unchecked(r),
                            ]);
                        }
                    }
                    // SAFETY: `stage_buf` holds `n * 24` initialized bytes disjoint from `spread`.
                    return unsafe {
                        swwc.scatter_staged(
                            tier,
                            partitioning,
                            &bh[..n],
                            base,
                            n,
                            spread,
                            spilled_bytes,
                        )
                    };
                }
                let mut dsts = [0u64; CHUNK];
                spread.place(partitioning, &bh[..n], 24, &mut dsts[..n])?;
                for (i, &r) in bypass_rows.iter().enumerate() {
                    let r = r as usize;
                    // SAFETY: `r < rows` and `dsts[i]` has 24 writable bytes.
                    unsafe {
                        (dsts[i] as *mut [u64; 3]).write_unaligned([
                            *words.get_unchecked(r),
                            *vals0.get_unchecked(r),
                            *vals1.get_unchecked(r),
                        ]);
                    }
                }
                *spilled_bytes = spilled_bytes.saturating_add(n * 24);
                Ok(())
            }
            BypassPlan::ArgCompactPair16 { args, n_args } => {
                let (spread, swwc, spilled_bytes) = spilled.ensure_arg_rows_with_swwc(
                    partitioning,
                    16,
                    has_swwc_support,
                    allocator,
                )?;
                if let Some(swwc) = swwc {
                    // SAFETY: `pairs` and `args` validated for `rows` elements.
                    return unsafe {
                        swwc.scatter_compact_pair_16_indexed(
                            tier,
                            partitioning,
                            hashes,
                            pairs,
                            &args[..n_args],
                            bypass_rows,
                            spread,
                            spilled_bytes,
                        )
                    };
                }
                let mut bh = [0u64; CHUNK];
                let mut dsts = [0u64; CHUNK];
                for (i, &r) in bypass_rows.iter().enumerate() {
                    bh[i] = unsafe { *hashes.get_unchecked(r as usize) };
                }
                spread.place(partitioning, &bh[..n], 16, &mut dsts[..n])?;
                for (i, &r) in bypass_rows.iter().enumerate() {
                    let r = r as usize;
                    // SAFETY: `r < rows` and `dsts[i]` has 16 writable bytes.
                    unsafe {
                        let mut p = *pairs.get_unchecked(r);
                        let mut v = 0u64;
                        for &a in &args[..n_args] {
                            v |= load_packed_arg(a, r);
                        }
                        p[1] |= v;
                        (dsts[i] as *mut [u64; 2]).write_unaligned(p);
                    }
                }
                *spilled_bytes = spilled_bytes.saturating_add(n * 16);
                Ok(())
            }
            BypassPlan::ArgCompactPair24 { args, n_args } => {
                let (spread, swwc, spilled_bytes) = spilled.ensure_arg_rows_with_swwc(
                    partitioning,
                    24,
                    has_swwc_support,
                    allocator,
                )?;
                let mut bh = [0u64; CHUNK];
                for (i, &r) in bypass_rows.iter().enumerate() {
                    bh[i] = unsafe { *hashes.get_unchecked(r as usize) };
                }
                if let Some(swwc) = swwc {
                    let need = n * 24;
                    if stage_buf.len() < need {
                        stage_buf.resize(need, 0)?;
                    }
                    let base = stage_buf.as_mut_ptr();
                    for (i, &r) in bypass_rows.iter().enumerate() {
                        let r = r as usize;
                        // SAFETY: `r < rows` and `base + i * 24` has 24 writable bytes.
                        unsafe {
                            let p = *pairs.get_unchecked(r);
                            let mut v = 0u64;
                            for &a in &args[..n_args] {
                                v |= load_packed_arg(a, r);
                            }
                            (base.add(i * 24) as *mut [u64; 3]).write_unaligned([p[0], p[1], v]);
                        }
                    }
                    // SAFETY: `stage_buf` holds `n * 24` initialized bytes disjoint from `spread`.
                    return unsafe {
                        swwc.scatter_staged(
                            tier,
                            partitioning,
                            &bh[..n],
                            base,
                            n,
                            spread,
                            spilled_bytes,
                        )
                    };
                }
                let mut dsts = [0u64; CHUNK];
                spread.place(partitioning, &bh[..n], 24, &mut dsts[..n])?;
                for (i, &r) in bypass_rows.iter().enumerate() {
                    let r = r as usize;
                    // SAFETY: `r < rows` and `dsts[i]` has 24 writable bytes.
                    unsafe {
                        let p = *pairs.get_unchecked(r);
                        let mut v = 0u64;
                        for &a in &args[..n_args] {
                            v |= load_packed_arg(a, r);
                        }
                        (dsts[i] as *mut [u64; 3]).write_unaligned([p[0], p[1], v]);
                    }
                }
                *spilled_bytes = spilled_bytes.saturating_add(n * 24);
                Ok(())
            }
            BypassPlan::ArgCompactPairGeneric => {
                let ar = arg_row.ok_or_else(|| KernelError::invalid("missing arg_row spec"))?;
                let ar_size = ar.row_size;
                let (spread, swwc, spilled_bytes) = spilled.ensure_arg_rows_with_swwc(
                    partitioning,
                    ar_size,
                    has_swwc_support,
                    allocator,
                )?;
                let mut bh = [0u64; CHUNK];
                let mut dsts = [0u64; CHUNK];
                for (i, &r) in bypass_rows.iter().enumerate() {
                    bh[i] = unsafe { *hashes.get_unchecked(r as usize) };
                }
                if swwc.is_some() {
                    let need = n.saturating_mul(ar_size);
                    if stage_buf.len() < need {
                        stage_buf.resize(need, 0)?;
                    }
                    let base = stage_buf.as_mut_ptr() as u64;
                    for (i, dst) in dsts[..n].iter_mut().enumerate() {
                        *dst = base + (i * ar_size) as u64;
                    }
                } else {
                    spread.place(partitioning, &bh[..n], ar_size, &mut dsts[..n])?;
                }
                for (i, &r) in bypass_rows.iter().enumerate() {
                    // SAFETY: `r < pairs.len()` and `dsts[i]` has `ar_size >= 16` writable bytes.
                    unsafe {
                        (dsts[i] as *mut [u64; 2])
                            .write_unaligned(*pairs.get_unchecked(r as usize));
                    }
                }
                if !ar.fields.is_empty() {
                    scatter_arg_fields_selected(
                        tier,
                        spec,
                        inputs,
                        &ar.fields,
                        bypass_rows,
                        &dsts[..n],
                    )?;
                }
                if let Some(swwc) = swwc {
                    // SAFETY: `stage_buf` holds `n * ar_size` initialized rows.
                    unsafe {
                        swwc.scatter_staged(
                            tier,
                            partitioning,
                            &bh[..n],
                            stage_buf.as_ptr(),
                            n,
                            spread,
                            spilled_bytes,
                        )?;
                    }
                } else {
                    *spilled_bytes = spilled_bytes.saturating_add(n * ar_size);
                }
                Ok(())
            }
            BypassPlan::ArgHashedPair32 { args, n_args } => {
                let (spread, swwc, spilled_bytes) = spilled.ensure_arg_rows_with_swwc(
                    partitioning,
                    32,
                    has_swwc_support,
                    allocator,
                )?;
                if let Some(swwc) = swwc {
                    // SAFETY: `pairs` and `args` validated for `rows` elements.
                    return unsafe {
                        swwc.scatter_pair_32_indexed(
                            tier,
                            partitioning,
                            hashes,
                            pairs,
                            &args[..n_args],
                            bypass_rows,
                            spread,
                            spilled_bytes,
                        )
                    };
                }
                let mut bh = [0u64; CHUNK];
                let mut dsts = [0u64; CHUNK];
                for (i, &r) in bypass_rows.iter().enumerate() {
                    bh[i] = unsafe { *hashes.get_unchecked(r as usize) };
                }
                spread.place(partitioning, &bh[..n], 32, &mut dsts[..n])?;
                for (i, &r) in bypass_rows.iter().enumerate() {
                    let r = r as usize;
                    // SAFETY: `r < rows` and `dsts[i]` has 32 writable bytes.
                    unsafe {
                        let p = *pairs.get_unchecked(r);
                        let mut v = 0u64;
                        for &a in &args[..n_args] {
                            v |= load_packed_arg(a, r);
                        }
                        (dsts[i] as *mut [u64; 4]).write_unaligned([bh[i], p[0], p[1], v]);
                    }
                }
                *spilled_bytes = spilled_bytes.saturating_add(n * 32);
                Ok(())
            }
            BypassPlan::ArgGeneric => {
                let ar = arg_row.ok_or_else(|| KernelError::invalid("missing arg_row spec"))?;
                let ar_size = ar.row_size;
                let (spread, swwc, spilled_bytes) = spilled.ensure_arg_rows_with_swwc(
                    partitioning,
                    ar_size,
                    has_swwc_support,
                    allocator,
                )?;
                let mut bh = [0u64; CHUNK];
                let mut dsts = [0u64; CHUNK];
                for (i, &r) in bypass_rows.iter().enumerate() {
                    bh[i] = unsafe { *hashes.get_unchecked(r as usize) };
                }
                if swwc.is_some() {
                    let need = n.saturating_mul(ar_size);
                    if stage_buf.len() < need {
                        stage_buf.resize(need, 0)?;
                    }
                    let base = stage_buf.as_mut_ptr() as u64;
                    for (i, dst) in dsts[..n].iter_mut().enumerate() {
                        *dst = base + (i * ar_size) as u64;
                    }
                } else {
                    spread.place(partitioning, &bh[..n], ar_size, &mut dsts[..n])?;
                }
                if mode == EvictKeyMode::Generic && fast_key.is_none() && direct_cols.is_none() {
                    // SAFETY: `dsts[..n]` holds writable key slots for `bypass_rows`.
                    unsafe { keys.store(&key_spec.layout, bypass_rows, &dsts[..n], Some(texts)) }?;
                } else {
                    for (i, &row_u32) in bypass_rows.iter().enumerate() {
                        // SAFETY: `dsts[i]` has `ar_size` writable bytes and `row_u32 < rows`.
                        unsafe {
                            Self::store_key_into(
                                mode,
                                fast_key,
                                direct_cols,
                                key_spec,
                                keys,
                                true,
                                key_size,
                                row_u32 as usize,
                                bh[i],
                                dsts[i],
                                texts,
                            )?;
                        }
                    }
                }
                if !ar.fields.is_empty() {
                    scatter_arg_fields_selected(
                        tier,
                        spec,
                        inputs,
                        &ar.fields,
                        bypass_rows,
                        &dsts[..n],
                    )?;
                }
                if let Some(swwc) = swwc {
                    // SAFETY: `stage_buf` holds `n * ar_size` initialized rows.
                    unsafe {
                        swwc.scatter_staged(
                            tier,
                            partitioning,
                            &bh[..n],
                            stage_buf.as_ptr(),
                            n,
                            spread,
                            spilled_bytes,
                        )?;
                    }
                } else {
                    *spilled_bytes = spilled_bytes.saturating_add(n * ar_size);
                }
                Ok(())
            }
            BypassPlan::StateKeysOnly => {
                let (spread, swwc, spilled_bytes) = spilled.ensure_rows_with_swwc(
                    partitioning,
                    row_size,
                    has_swwc_support,
                    allocator,
                )?;
                if mode == EvictKeyMode::Word64 && row_size == 8 {
                    if let Some(swwc) = swwc {
                        return swwc.scatter_word64_0_indexed(
                            tier,
                            partitioning,
                            hashes,
                            words,
                            bypass_rows,
                            spread,
                            spilled_bytes,
                        );
                    }
                } else if mode == EvictKeyMode::Word32 && row_size == 8 {
                    if let Some(swwc) = swwc {
                        return swwc.scatter_word32_0_indexed(
                            tier,
                            partitioning,
                            hashes,
                            words,
                            bypass_rows,
                            spread,
                            spilled_bytes,
                        );
                    }
                } else if mode == EvictKeyMode::Pair && row_size == 32 {
                    if let Some(swwc) = swwc {
                        // SAFETY: `pairs` validated for `rows` elements and `args` is empty.
                        return unsafe {
                            swwc.scatter_pair_32_indexed(
                                tier,
                                partitioning,
                                hashes,
                                pairs,
                                &[],
                                bypass_rows,
                                spread,
                                spilled_bytes,
                            )
                        };
                    }
                }
                let mut bh = [0u64; CHUNK];
                let mut dsts = [0u64; CHUNK];
                for (i, &r) in bypass_rows.iter().enumerate() {
                    bh[i] = unsafe { *hashes.get_unchecked(r as usize) };
                }
                if swwc.is_some() {
                    let need = n.saturating_mul(row_size);
                    if stage_buf.len() < need {
                        stage_buf.resize(need, 0)?;
                    }
                    let base = stage_buf.as_mut_ptr() as u64;
                    for (i, dst) in dsts[..n].iter_mut().enumerate() {
                        *dst = base + (i * row_size) as u64;
                    }
                } else {
                    spread.place(partitioning, &bh[..n], row_size, &mut dsts[..n])?;
                }
                if mode == EvictKeyMode::Generic && fast_key.is_none() && direct_cols.is_none() {
                    // SAFETY: `dsts[..n]` holds writable key slots for `bypass_rows`.
                    unsafe { keys.store(&key_spec.layout, bypass_rows, &dsts[..n], Some(texts)) }?;
                } else {
                    for (i, &row_u32) in bypass_rows.iter().enumerate() {
                        // SAFETY: `dsts[i]` has `row_size` writable bytes.
                        unsafe {
                            Self::store_key_into(
                                mode,
                                fast_key,
                                direct_cols,
                                key_spec,
                                keys,
                                false,
                                key_size,
                                row_u32 as usize,
                                bh[i],
                                dsts[i],
                                texts,
                            )?;
                        }
                    }
                }
                if let Some(swwc) = swwc {
                    // SAFETY: `stage_buf` holds `n * row_size` initialized rows.
                    unsafe {
                        swwc.scatter_staged(
                            tier,
                            partitioning,
                            &bh[..n],
                            stage_buf.as_ptr(),
                            n,
                            spread,
                            spilled_bytes,
                        )?;
                    }
                } else {
                    *spilled_bytes = spilled_bytes.saturating_add(n * row_size);
                }
                Ok(())
            }
            BypassPlan::StateInline => {
                let (spread, swwc, spilled_bytes) = spilled.ensure_rows_with_swwc(
                    partitioning,
                    row_size,
                    has_swwc_support,
                    allocator,
                )?;
                let mut bh = [0u64; CHUNK];
                let mut dsts = [0u64; CHUNK];
                for (i, &r) in bypass_rows.iter().enumerate() {
                    bh[i] = unsafe { *hashes.get_unchecked(r as usize) };
                }
                if swwc.is_some() {
                    let need = n.saturating_mul(row_size);
                    if stage_buf.len() < need {
                        stage_buf.resize(need, 0)?;
                    }
                    let base = stage_buf.as_mut_ptr() as u64;
                    for (i, dst) in dsts[..n].iter_mut().enumerate() {
                        *dst = base + (i * row_size) as u64;
                    }
                } else {
                    spread.place(partitioning, &bh[..n], row_size, &mut dsts[..n])?;
                }
                for (i, &row_u32) in bypass_rows.iter().enumerate() {
                    let r = row_u32 as usize;
                    let dst = dsts[i];
                    // SAFETY: `dst` has `row_size` writable bytes and `r < rows`.
                    unsafe {
                        Self::store_key_into(
                            mode,
                            fast_key,
                            direct_cols,
                            key_spec,
                            keys,
                            false,
                            key_size,
                            r,
                            bh[i],
                            dst,
                            texts,
                        )?;
                        let state_addr = dst + key_size as u64;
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
                        }
                    }
                }
                if let Some(swwc) = swwc {
                    // SAFETY: `stage_buf` holds `n * row_size` initialized rows.
                    unsafe {
                        swwc.scatter_staged(
                            tier,
                            partitioning,
                            &bh[..n],
                            stage_buf.as_ptr(),
                            n,
                            spread,
                            spilled_bytes,
                        )?;
                    }
                } else {
                    *spilled_bytes = spilled_bytes.saturating_add(n * row_size);
                }
                Ok(())
            }
            BypassPlan::StateDeferred => {
                // Deferred non-inline aggregates without `arg_row`: place directly into pinned
                // `RowBuffer` slots (no SWWC) so end-of-batch `add_selected_each` updates them.
                let (spread, spilled_bytes) =
                    spilled.ensure_rows_direct(partitioning, row_size, allocator)?;
                let mut bh = [0u64; CHUNK];
                let mut dsts = [0u64; CHUNK];
                for (i, &r) in bypass_rows.iter().enumerate() {
                    bh[i] = unsafe { *hashes.get_unchecked(r as usize) };
                }
                spread.place(partitioning, &bh[..n], row_size, &mut dsts[..n])?;
                for (i, &row_u32) in bypass_rows.iter().enumerate() {
                    let r = row_u32 as usize;
                    let dst = dsts[i];
                    // SAFETY: `dst` has `row_size` writable bytes pinned in `RowBuffer`.
                    unsafe {
                        Self::store_key_into(
                            mode,
                            fast_key,
                            direct_cols,
                            key_spec,
                            keys,
                            false,
                            key_size,
                            r,
                            bh[i],
                            dst,
                            texts,
                        )?;
                        let state_addr = dst + key_size as u64;
                        copy_row(spec.empty.as_ptr() as u64, state_addr, state_size);
                        *chunk_state_addrs.get_unchecked_mut(r - chunk_start) = state_addr;
                    }
                }
                *spilled_bytes = spilled_bytes.saturating_add(n * row_size);
                Ok(())
            }
        }
    }

    /// Processes a batch of `rows` rows through the L1d/L2 heavy-hitter filter:
    /// - During [`TablePhase::Warmup`], admits keys seen `>= 2` times in the 16 KiB doorkeeper
    ///   into empty ways (zero evictions) and bypasses remaining misses directly to `arg_rows`/SWWC.
    /// - During [`TablePhase::Frozen`], `tags` is 100% read-only in L1d; hits fold directly into
    ///   hot rows and cold misses bypass zero-write into `spilled.arg_rows` + `arg_swwc` (or
    ///   `spilled.rows` when `arg_row` is unavailable).
    ///
    /// # Safety
    /// `keys` and `inputs` hold valid column data for `input` (`rows == input.rows`),
    /// `keys.unequal()` is `None`, and `texts` outlives all resident and bypassed rows.
    #[allow(clippy::too_many_arguments)]
    pub(super) unsafe fn push_batch(
        &mut self,
        spec: &GroupSpec,
        tier: Tier,
        partitioning: Partitioning,
        drivers: usize,
        keys: &mut KeyReader,
        inputs: &mut Inputs,
        input: &GroupInput,
        spilled: &mut Spilled,
        texts: &mut Arena,
        heaps: &mut [Heap],
        allocator: &QdbAllocator,
    ) -> KernelResult<EvictBatchOutcome> {
        let rows = input.rows;
        if rows == 0 {
            return Ok(EvictBatchOutcome { is_low_hit: false });
        }
        debug_assert!(keys.unequal().is_none());
        let mut should_exit_early = false;
        if matches!(self.phase, TablePhase::Warmup { .. }) && !self.ensure_doorkeeper(allocator)? {
            // Tight memory budget: cannot re-allocate the 16 KiB doorkeeper for warmup.
            // Transition to `Frozen` so every row of this batch still executes through the
            // zero-write bypass path (+ `add_selected_each`) before signalling `Pass::Skip`.
            self.phase = TablePhase::Frozen;
            should_exit_early = true;
        }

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
        let arg_row = spec
            .arg_row
            .as_ref()
            .filter(|_| inputs.is_intact() && inputs.has_all_conditions_active());
        let inline_aggs = if !is_sole_count_star && has_state {
            // SAFETY: forwarded from caller (`inputs.is_intact()`).
            unsafe { InlineAggBatch::try_prepare(spec, inputs, input)? }
        } else {
            None
        };
        if arg_row.is_some() && inline_aggs.is_none() {
            // SAFETY: `arg_row` gated on `inputs.is_intact() && inputs.has_all_conditions_active()`.
            unsafe { inputs.load_all_inputs(spec, input) }?;
        }
        let fast_count_sum = inline_aggs.and_then(|b| b.as_count_and_sum_i64());
        let has_batch_states = !is_sole_count_star && has_state && inline_aggs.is_none();
        let bypass_plan =
            BypassPlan::prepare(self.mode, spec, arg_row, inputs, rows, has_batch_states)?;

        let key_size = self.key_size;
        let state_size = self.state_size;
        let row_size = self.row_size;
        let set_mask = self.set_mask;

        if has_batch_states {
            self.flush_rows.clear();
            self.flush_states.clear();
        }

        let mut chunk_miss_rows = [0u32; CHUNK];
        let mut chunk_bypass_rows = [0u32; CHUNK];
        let mut chunk_state_addrs = [0u64; CHUNK];

        for chunk_start in (0..rows).step_by(CHUNK) {
            let chunk_len = CHUNK.min(rows - chunk_start);
            if has_batch_states {
                chunk_state_addrs[..chunk_len].fill(0);
            }
            let hashes = keys.hashes();
            let words = keys.words();
            let pairs = keys.pairs();
            let tags_base = self.tags.ptr() as *const u16;
            let rows_base = self.rows.ptr();
            let total_slots = self.num_sets * WAYS;
            debug_assert!(self.rows.size() >= (total_slots + 1) * row_size);
            let dummy_state_addr = rows_base as u64 + (total_slots * row_size + key_size) as u64;
            let sample_cursor = self.sample_cursor;
            self.sample_cursor = sample_cursor.wrapping_add(SAMPLES_PER_CHUNK * SAMPLE_STRIDE + 1);

            // Step 1: Pure SIMD read-only L1d tag probe (single-pass branchless for fixed keys;
            // 2-pass text-prefetched with branchless miss compaction for varlen keys).
            let (n_hits, n_misses, samples, n_samples) = match (self.mode, fast_key, direct_cols) {
                (EvictKeyMode::Word32, _, _) => dispatch_probe(
                    tier,
                    is_sole_count_star,
                    inline_aggs,
                    has_batch_states,
                    Word32Probe { words },
                    hashes,
                    chunk_start,
                    chunk_len,
                    tags_base,
                    rows_base,
                    dummy_state_addr,
                    set_mask,
                    row_size,
                    key_size,
                    sample_cursor,
                    &mut chunk_state_addrs,
                    &mut chunk_miss_rows,
                ),
                (EvictKeyMode::Word64, _, _) => dispatch_probe(
                    tier,
                    is_sole_count_star,
                    inline_aggs,
                    has_batch_states,
                    Word64Probe { words },
                    hashes,
                    chunk_start,
                    chunk_len,
                    tags_base,
                    rows_base,
                    dummy_state_addr,
                    set_mask,
                    row_size,
                    key_size,
                    sample_cursor,
                    &mut chunk_state_addrs,
                    &mut chunk_miss_rows,
                ),
                (EvictKeyMode::Pair, _, _) => dispatch_probe(
                    tier,
                    is_sole_count_star,
                    inline_aggs,
                    has_batch_states,
                    PairProbe { pairs },
                    hashes,
                    chunk_start,
                    chunk_len,
                    tags_base,
                    rows_base,
                    dummy_state_addr,
                    set_mask,
                    row_size,
                    key_size,
                    sample_cursor,
                    &mut chunk_state_addrs,
                    &mut chunk_miss_rows,
                ),
                (EvictKeyMode::Generic, Some(DirectFastKey::Varchar1 { views, offset, .. }), _) => {
                    dispatch_probe(
                        tier,
                        is_sole_count_star,
                        inline_aggs,
                        has_batch_states,
                        Varchar1Probe { views, offset },
                        hashes,
                        chunk_start,
                        chunk_len,
                        tags_base,
                        rows_base,
                        dummy_state_addr,
                        set_mask,
                        row_size,
                        key_size,
                        sample_cursor,
                        &mut chunk_state_addrs,
                        &mut chunk_miss_rows,
                    )
                }
                (
                    EvictKeyMode::Generic,
                    Some(DirectFastKey::U64Varchar { fixed, fixed_off, views, text_off, .. }),
                    _,
                ) => dispatch_probe(
                    tier,
                    is_sole_count_star,
                    inline_aggs,
                    has_batch_states,
                    U64VarcharProbe { fixed, fixed_off, views, text_off },
                    hashes,
                    chunk_start,
                    chunk_len,
                    tags_base,
                    rows_base,
                    dummy_state_addr,
                    set_mask,
                    row_size,
                    key_size,
                    sample_cursor,
                    &mut chunk_state_addrs,
                    &mut chunk_miss_rows,
                ),
                (
                    EvictKeyMode::Generic,
                    Some(DirectFastKey::U32Varchar { fixed, fixed_off, views, text_off, .. }),
                    _,
                ) => dispatch_probe(
                    tier,
                    is_sole_count_star,
                    inline_aggs,
                    has_batch_states,
                    U32VarcharProbe { fixed, fixed_off, views, text_off },
                    hashes,
                    chunk_start,
                    chunk_len,
                    tags_base,
                    rows_base,
                    dummy_state_addr,
                    set_mask,
                    row_size,
                    key_size,
                    sample_cursor,
                    &mut chunk_state_addrs,
                    &mut chunk_miss_rows,
                ),
                (EvictKeyMode::Generic, None, Some(dc)) => dispatch_probe(
                    tier,
                    is_sole_count_star,
                    inline_aggs,
                    has_batch_states,
                    DirectGenericProbe { dc },
                    hashes,
                    chunk_start,
                    chunk_len,
                    tags_base,
                    rows_base,
                    dummy_state_addr,
                    set_mask,
                    row_size,
                    key_size,
                    sample_cursor,
                    &mut chunk_state_addrs,
                    &mut chunk_miss_rows,
                ),
                (EvictKeyMode::Generic, None, None) => {
                    // Rare fallback (>8 key cols or ARRAY keys): scalar probe via `keys.compare`.
                    let mut nh = 0usize;
                    let mut nm = 0usize;
                    let mut matched_slots = [u32::MAX; CHUNK];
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
                                    break;
                                }
                            }
                        }
                        if matched_slot != usize::MAX {
                            matched_slots[i] = matched_slot as u32;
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
                                chunk_state_addrs[i] = state_addr;
                            }
                            nh += 1;
                        } else {
                            chunk_miss_rows[nm] = r as u32;
                            nm += 1;
                        }
                    }
                    let ns = SAMPLES_PER_CHUNK.min(chunk_len);
                    let sample_stride = chunk_sample_stride(chunk_len);
                    let mut smp = [u32::MAX; SAMPLES_PER_CHUNK];
                    for (k, slot) in smp[..ns].iter_mut().enumerate() {
                        let idx = sample_cursor.wrapping_add(k * sample_stride) % chunk_len;
                        *slot = matched_slots[idx];
                    }
                    (nh, nm, smp, ns)
                }
            };

            for &slot in &samples[..n_samples] {
                self.straggler.record(slot);
            }

            let mut chunk_extra_hits = 0usize;
            let bypass_slice: &[u32] = match self.phase {
                TablePhase::Frozen => {
                    #[cfg(test)]
                    {
                        self.total_hits += n_hits;
                        self.total_misses += n_misses;
                        self.total_bypasses += n_misses;
                    }
                    self.window_rows = self.window_rows.saturating_add(chunk_len);
                    self.window_hits = self.window_hits.saturating_add(n_hits);
                    &chunk_miss_rows[..n_misses]
                }
                TablePhase::Warmup { target_rows, mut seen_rows, mut hits } => {
                    let mut n_bypass = 0usize;
                    if n_misses > 0 {
                        let tags_mut = self.tags.ptr() as *mut u16;
                        // SAFETY: `ensure_doorkeeper` succeeded at start of `push_batch`.
                        let dk = unsafe {
                            std::slice::from_raw_parts_mut(
                                self.doorkeeper.ptr() as *mut u64,
                                DOORKEEPER_WORDS,
                            )
                        };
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

                            // Re-probe set: an earlier miss in this chunk may have admitted `r`.
                            let mut mk = eq_tags_mask(tags_v, tag);
                            let mut hit_slot = usize::MAX;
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
                                    break;
                                }
                            }

                            if hit_slot != usize::MAX {
                                chunk_extra_hits += 1;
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
                                        sp.write_unaligned([
                                            sum.wrapping_add(delta),
                                            cnt + i64::from(is_val),
                                        ]);
                                    }
                                } else if let Some(inline) = inline_aggs {
                                    // SAFETY: `r < rows` and `state_addr` is initialized.
                                    unsafe { inline.update_one(r, state_addr) };
                                } else if has_batch_states {
                                    // SAFETY: `r - chunk_start < chunk_len <= CHUNK`.
                                    unsafe {
                                        *chunk_state_addrs.get_unchecked_mut(r - chunk_start) =
                                            state_addr;
                                    }
                                }
                                continue;
                            }

                            // Genuine miss: 2-hit doorkeeper admits ONLY repeat keys into empty ways.
                            #[cfg(test)]
                            {
                                self.total_misses += 1;
                            }
                            let is_seen_before = doorkeeper_check_and_set(dk, hash);
                            let empty_mk = if is_seen_before && self.occupied < self.max_admit {
                                eq_tags_mask(tags_v, 0)
                            } else {
                                0
                            };
                            if empty_mk != 0 {
                                let way = (empty_mk.trailing_zeros() >> 4) as usize;
                                let slot = set_slot_base + way;
                                let slot_addr = self.row_addr(slot);
                                // SAFETY: `slot_addr` holds `row_size` writable bytes; `r < rows`.
                                unsafe {
                                    Self::store_key_into(
                                        self.mode,
                                        fast_key,
                                        direct_cols.as_ref(),
                                        key_spec,
                                        keys,
                                        false,
                                        key_size,
                                        r,
                                        hash,
                                        slot_addr,
                                        texts,
                                    )?;
                                    // Commit tag + occupancy ONLY after key storage succeeds (OOM-safe).
                                    *tags_mut.add(slot) = tag;
                                    self.occupied += 1;
                                    let state_addr = slot_addr + key_size as u64;
                                    if is_sole_count_star {
                                        (state_addr as *mut i64).write_unaligned(1);
                                    } else if let Some((count_off, sum_off, vals)) = fast_count_sum
                                    {
                                        ((state_addr + count_off) as *mut i64).write_unaligned(1);
                                        let v = *vals.add(r);
                                        let is_val = v != i64::MIN;
                                        let sum = select_unpredictable(is_val, v, 0);
                                        ((state_addr + sum_off) as *mut [i64; 2])
                                            .write_unaligned([sum, i64::from(is_val)]);
                                    } else if let Some(inline) = inline_aggs {
                                        inline.init_one(r, state_addr);
                                    } else if has_state {
                                        copy_row(
                                            spec.empty.as_ptr() as u64,
                                            state_addr,
                                            state_size,
                                        );
                                        if has_batch_states {
                                            *chunk_state_addrs.get_unchecked_mut(r - chunk_start) =
                                                state_addr;
                                        }
                                    }
                                }
                            } else {
                                // First occurrence, full 4-way set, or >= 75% load: zero-write bypass!
                                // SAFETY: `n_bypass < n_misses <= CHUNK`.
                                unsafe { *chunk_bypass_rows.get_unchecked_mut(n_bypass) = row_u32 };
                                n_bypass += 1;
                            }
                        }
                    }
                    #[cfg(test)]
                    {
                        self.total_hits += n_hits + chunk_extra_hits;
                        self.total_bypasses += n_bypass;
                    }
                    seen_rows = seen_rows.saturating_add(chunk_len);
                    hits = hits.saturating_add(n_hits + chunk_extra_hits);
                    if seen_rows >= target_rows || self.occupied >= self.max_admit {
                        if self.occupied < self.max_admit
                            && hits.saturating_mul(8) < seen_rows
                            && !self.straggler.has_straggler(drivers)
                        {
                            should_exit_early = true;
                        }
                        self.phase = TablePhase::Frozen;
                        self.doorkeeper.free();
                        self.window_rows = 0;
                        self.window_hits = 0;
                        self.straggler.clear();
                    } else {
                        self.phase = TablePhase::Warmup { target_rows, seen_rows, hits };
                    }
                    &chunk_bypass_rows[..n_bypass]
                }
            };

            if !bypass_slice.is_empty() {
                // SAFETY: every row in `bypass_slice` is `< rows` and `keys`/`inputs`/`texts` are valid.
                unsafe {
                    Self::scatter_bypass_chunk(
                        self.mode,
                        spec,
                        arg_row,
                        bypass_plan,
                        tier,
                        partitioning,
                        keys,
                        inputs,
                        fast_key,
                        direct_cols.as_ref(),
                        is_sole_count_star,
                        fast_count_sum,
                        inline_aggs,
                        bypass_slice,
                        chunk_start,
                        &mut chunk_state_addrs,
                        &mut self.stage_buf,
                        spilled,
                        texts,
                        allocator,
                    )?;
                }
            }

            if has_batch_states {
                for (i, &addr) in chunk_state_addrs[..chunk_len].iter().enumerate() {
                    if addr != 0 {
                        self.flush_rows.push((chunk_start + i) as u32)?;
                        self.flush_states.push(addr)?;
                    }
                }
            }
        }

        if has_batch_states && !self.flush_rows.is_empty() {
            // SAFETY: `self.flush_rows` is strictly ascending and every slot in `HeavyHitterTable`
            // (and any pinned `StateDeferred` `RowBuffer` slot) stays live with zero evictions.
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

        if should_exit_early {
            return Ok(EvictBatchOutcome { is_low_hit: true });
        }

        let is_low_hit = if self.phase == TablePhase::Frozen && self.window_rows >= EVAL_WINDOW_ROWS
        {
            let is_productive = self.window_hits.saturating_mul(100)
                >= self.window_rows.saturating_mul(self.min_hit_pct)
                || self.straggler.has_straggler(drivers);
            self.window_rows = 0;
            self.window_hits = 0;
            self.straggler.clear();
            if is_productive {
                self.productive_windows = self.productive_windows.saturating_add(1);
                false
            } else {
                let min_windows = if self.reseed_count == 0 {
                    FIRST_RESEED_MIN_WINDOWS
                } else {
                    NEXT_RESEED_MIN_WINDOWS
                };
                if self.productive_windows >= min_windows {
                    // Bounded drift re-seed: flush stale heavy hitters into `spilled.rows`
                    // (states are 100% up-to-date after `add_selected_each` above) and re-warm!
                    let (rows_spread, swwc, spilled_bytes) = spilled.ensure_rows_with_swwc(
                        partitioning,
                        self.row_size,
                        !spec.merges_in_order,
                        allocator,
                    )?;
                    self.flush_resident_rows(tier, partitioning, rows_spread, swwc, spilled_bytes)?;
                    self.productive_windows = 0;
                    self.reseed_count = self.reseed_count.saturating_add(1);
                    if self.ensure_doorkeeper(allocator)? {
                        // SAFETY: `self.doorkeeper` has at least `DOORKEEPER_BYTES` writable bytes.
                        unsafe { ptr::write_bytes(self.doorkeeper.ptr(), 0, DOORKEEPER_BYTES) };
                        self.phase =
                            TablePhase::Warmup { target_rows: REWARM_ROWS, seen_rows: 0, hits: 0 };
                        false
                    } else {
                        // Tight memory on doorkeeper re-alloc: exit cleanly to `Pass::Skip`.
                        true
                    }
                } else {
                    true
                }
            }
        } else {
            false
        };
        Ok(EvictBatchOutcome { is_low_hit })
    }

    /// Flushes every occupied slot in this table into `partitions` (via `swwc` when active) and
    /// zeroes `tags` without resetting `reseed_count`.
    fn flush_resident_rows(
        &mut self,
        tier: Tier,
        partitioning: Partitioning,
        partitions: &mut Spread,
        mut swwc: Option<&mut SwwcBuffer>,
        spilled_bytes: &mut usize,
    ) -> KernelResult<()> {
        if self.occupied == 0 || self.num_sets == 0 {
            if self.num_sets > 0 {
                let total_slots = self.num_sets * WAYS;
                // SAFETY: `self.tags` holds `total_slots` tags.
                unsafe { ptr::write_bytes(self.tags.ptr(), 0, total_slots * size_of::<u16>()) };
            }
            self.occupied = 0;
            return Ok(());
        }
        let row_size = self.row_size;
        let stage_need = CHUNK.saturating_mul(row_size);
        if self.stage_buf.len() < stage_need {
            self.stage_buf.resize(stage_need, 0)?;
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
                let dst = self.stage_buf.as_mut_ptr() as u64 + (count * row_size) as u64;
                copy_row(addr, dst, row_size);
                *tags_base.add(slot) = 0;
            }
            count += 1;
            self.occupied = self.occupied.saturating_sub(1);
            if count == CHUNK {
                // SAFETY: `self.stage_buf` holds `CHUNK * row_size` valid rows.
                unsafe {
                    Self::flush_staged_rows(
                        self.stage_buf.as_ptr(),
                        row_size,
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
            // SAFETY: `self.stage_buf` holds `count * row_size` valid rows.
            unsafe {
                Self::flush_staged_rows(
                    self.stage_buf.as_ptr(),
                    row_size,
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
        Ok(())
    }

    /// Flushes every occupied slot into `partitions` (via `swwc` when active) and resets the table
    /// to empty (ready for fresh warmup if continued after compaction, or clean release at finish).
    pub(super) fn flush_all(
        &mut self,
        tier: Tier,
        partitioning: Partitioning,
        partitions: &mut Spread,
        swwc: Option<&mut SwwcBuffer>,
        spilled_bytes: &mut usize,
    ) -> KernelResult<()> {
        self.flush_resident_rows(tier, partitioning, partitions, swwc, spilled_bytes)?;
        self.clear_metadata();
        Ok(())
    }
}

/// Zero-cost monomorphic key probe used inside [`HeavyHitterProbeTask`].
trait EvictKeyProbe {
    /// True for inline fixed-width keys (`Word32`, `Word64`, `Pair`) whose `is_match` performs
    /// only pure inline memory loads from zero-initialized `rows` with zero pointer dereferences,
    /// enabling the single-pass branchless probe loop.
    const IS_BRANCHLESS_FIXED: bool;
    const HAS_TEXT_PREFETCH: bool;

    #[inline(always)]
    fn has_text_prefetch(&self) -> bool {
        Self::HAS_TEXT_PREFETCH
    }

    /// Prefetches variable-width payloads of stored row `slot_addr` when `HAS_TEXT_PREFETCH` is true.
    ///
    /// # Safety
    /// `slot_addr` points to an occupied row in `HeavyHitterTable::rows`.
    #[inline(always)]
    unsafe fn prefetch_text(&self, _slot_addr: u64) {}

    /// Compares batch row `row` (with precomputed `hash`) against `slot_addr`.
    ///
    /// # Safety
    /// `row` is within batch bounds and `slot_addr` points to a slot in `HeavyHitterTable::rows`
    /// (occupied when `!Self::IS_BRANCHLESS_FIXED`, or any zero-initialized slot when
    /// `Self::IS_BRANCHLESS_FIXED`).
    unsafe fn is_match(&self, row: usize, hash: u64, slot_addr: u64) -> bool;
}

struct Word32Probe<'a> {
    words: &'a [u64],
}

impl EvictKeyProbe for Word32Probe<'_> {
    const IS_BRANCHLESS_FIXED: bool = true;
    const HAS_TEXT_PREFETCH: bool = false;

    #[inline(always)]
    unsafe fn is_match(&self, row: usize, _hash: u64, slot_addr: u64) -> bool {
        // SAFETY: `row < words.len()` and `slot_addr` holds an initialized 4-byte `Word32` key.
        unsafe {
            (slot_addr as *const u32).read_unaligned() == (*self.words.get_unchecked(row)) as u32
        }
    }
}

struct Word64Probe<'a> {
    words: &'a [u64],
}

impl EvictKeyProbe for Word64Probe<'_> {
    const IS_BRANCHLESS_FIXED: bool = true;
    const HAS_TEXT_PREFETCH: bool = false;

    #[inline(always)]
    unsafe fn is_match(&self, row: usize, _hash: u64, slot_addr: u64) -> bool {
        // SAFETY: `row < words.len()` and `slot_addr` holds an initialized 8-byte `Word64` key.
        unsafe { (slot_addr as *const u64).read_unaligned() == *self.words.get_unchecked(row) }
    }
}

struct PairProbe<'a> {
    pairs: &'a [[u64; 2]],
}

impl EvictKeyProbe for PairProbe<'_> {
    const IS_BRANCHLESS_FIXED: bool = true;
    const HAS_TEXT_PREFETCH: bool = false;

    #[inline(always)]
    unsafe fn is_match(&self, row: usize, _hash: u64, slot_addr: u64) -> bool {
        // SAFETY: `row < pairs.len()` and `slot_addr + 8` holds initialized `[pair0, pair1]`.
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
    const IS_BRANCHLESS_FIXED: bool = false;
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
    const IS_BRANCHLESS_FIXED: bool = false;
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
    const IS_BRANCHLESS_FIXED: bool = false;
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
    const IS_BRANCHLESS_FIXED: bool = false;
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

/// Zero-cost monomorphic branchless state updater hoisted outside [`HeavyHitterProbeTask`]'s inner
/// loop. Reads from `src_state` and writes to `dst_state` (which points to the trailing sink slot
/// on a miss), avoiding both per-row branches and store-to-load forwarding stalls on misses.
trait EvictStateUpdater {
    /// Applies batch row `row` (chunk offset `chunk_idx`).
    ///
    /// # Safety
    /// `row < rows`, `chunk_idx < CHUNK`, `src_state` points to initialized state memory, and
    /// `dst_state` points to writable state memory.
    unsafe fn on_row(
        &mut self,
        row: usize,
        chunk_idx: usize,
        is_hit: bool,
        src_state: u64,
        dst_state: u64,
    );
}

struct NoStateUpdater;

impl EvictStateUpdater for NoStateUpdater {
    #[inline(always)]
    unsafe fn on_row(
        &mut self,
        _row: usize,
        _chunk_idx: usize,
        _is_hit: bool,
        _src_state: u64,
        _dst_state: u64,
    ) {
    }
}

struct SoleCountStarUpdater;

impl EvictStateUpdater for SoleCountStarUpdater {
    #[inline(always)]
    unsafe fn on_row(
        &mut self,
        _row: usize,
        _chunk_idx: usize,
        _is_hit: bool,
        src_state: u64,
        dst_state: u64,
    ) {
        // SAFETY: sole `COUNT(*)` stores `i64` at `state_addr`.
        unsafe {
            let cur = (src_state as *const i64).read_unaligned();
            (dst_state as *mut i64).write_unaligned(cur.wrapping_add(1));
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
    unsafe fn on_row(
        &mut self,
        row: usize,
        _chunk_idx: usize,
        _is_hit: bool,
        src_state: u64,
        dst_state: u64,
    ) {
        // SAFETY: `row < rows` validated in `InlineAggBatch::try_prepare`.
        unsafe {
            let cur_c = ((src_state + self.count_off) as *const i64).read_unaligned();
            ((dst_state + self.count_off) as *mut i64).write_unaligned(cur_c.wrapping_add(1));
            let v = *self.vals.add(row);
            let is_val = v != i64::MIN;
            let [sum, cnt] = ((src_state + self.sum_off) as *const [i64; 2]).read_unaligned();
            let delta = select_unpredictable(is_val, v, 0);
            ((dst_state + self.sum_off) as *mut [i64; 2])
                .write_unaligned([sum.wrapping_add(delta), cnt.wrapping_add(i64::from(is_val))]);
        }
    }
}

struct InlineBatchUpdater(InlineAggBatch);

impl EvictStateUpdater for InlineBatchUpdater {
    #[inline(always)]
    unsafe fn on_row(
        &mut self,
        row: usize,
        _chunk_idx: usize,
        _is_hit: bool,
        src_state: u64,
        dst_state: u64,
    ) {
        // SAFETY: forwarded from caller.
        unsafe { self.0.update_one_to(row, src_state, dst_state) };
    }
}

struct ChunkStatesUpdater<'a> {
    chunk_state_addrs: &'a mut [u64; CHUNK],
}

impl EvictStateUpdater for ChunkStatesUpdater<'_> {
    #[inline(always)]
    unsafe fn on_row(
        &mut self,
        _row: usize,
        chunk_idx: usize,
        is_hit: bool,
        src_state: u64,
        _dst_state: u64,
    ) {
        // SAFETY: `chunk_idx < CHUNK`.
        unsafe {
            *self.chunk_state_addrs.get_unchecked_mut(chunk_idx) =
                select_unpredictable(is_hit, src_state, 0);
        }
    }
}

struct HeavyHitterProbeTask<'a, P: EvictKeyProbe, U: EvictStateUpdater> {
    probe: P,
    updater: U,
    hashes: &'a [u64],
    chunk_start: usize,
    chunk_len: usize,
    tags_base: *const u16,
    rows_base: *const u8,
    dummy_state_addr: u64,
    set_mask: usize,
    row_size: usize,
    key_size: usize,
    sample_cursor: usize,
    miss_rows: &'a mut [u32; CHUNK],
}

impl<P: EvictKeyProbe, U: EvictStateUpdater> SimdTask for HeavyHitterProbeTask<'_, P, U> {
    type Output = (usize, usize, [u32; SAMPLES_PER_CHUNK], usize);

    #[inline(always)]
    fn run<S: Simd>(self, _simd: S) -> (usize, usize, [u32; SAMPLES_PER_CHUNK], usize) {
        let Self {
            probe,
            mut updater,
            hashes,
            chunk_start,
            chunk_len,
            tags_base,
            rows_base,
            dummy_state_addr,
            set_mask,
            row_size,
            key_size,
            sample_cursor,
            miss_rows,
        } = self;

        let mut n_hits = 0usize;
        let mut n_misses = 0usize;

        if P::IS_BRANCHLESS_FIXED {
            // Single-pass branchless 4-way SIMD probe + branchless hit/miss accumulation:
            // eliminates both unpredictable per-row branches (tag hit/miss and exact-key
            // hit/miss) while avoiding `cand_slots` buffer traffic.
            for i in 0..chunk_len {
                let r = chunk_start + i;
                // SAFETY: `r < hashes.len()`, `set < num_sets`, and `rows` is zero-initialized
                // with a trailing sink slot at `num_sets * WAYS`.
                unsafe {
                    let hash = *hashes.get_unchecked(r);
                    let set = (hash as usize) & set_mask;
                    let base_slot = set * WAYS;
                    let tags_v =
                        u16x4::from_array((tags_base.add(base_slot) as *const [u16; WAYS]).read());
                    let mk = eq_tags_mask(tags_v, evict_tag(hash));
                    let mut w = ((mk | (1u64 << 63)).trailing_zeros() >> 4) as usize;
                    let match_bits = mk & 0x0001_0001_0001_0001u64;
                    if (match_bits & match_bits.wrapping_sub(1)) != 0 {
                        // Ultra-cold (<0.01%) multi-way 15-bit tag collision in the same set.
                        let first_addr = rows_base as u64 + ((base_slot + w) * row_size) as u64;
                        if !probe.is_match(r, hash, first_addr) {
                            let mut rest = mk & !(0xFFFFu64 << (w << 4));
                            while rest != 0 {
                                let cand_w = (rest.trailing_zeros() >> 4) as usize;
                                rest &= !(0xFFFFu64 << (cand_w << 4));
                                let cand_addr =
                                    rows_base as u64 + ((base_slot + cand_w) * row_size) as u64;
                                if probe.is_match(r, hash, cand_addr) {
                                    w = cand_w;
                                    break;
                                }
                            }
                        }
                    }
                    let slot = base_slot + w;
                    let slot_addr = rows_base as u64 + (slot * row_size) as u64;
                    let is_hit = (mk != 0) & probe.is_match(r, hash, slot_addr);
                    let state_addr = slot_addr + key_size as u64;
                    let dst_state = select_unpredictable(is_hit, state_addr, dummy_state_addr);
                    updater.on_row(r, i, is_hit, state_addr, dst_state);
                    n_hits += usize::from(is_hit);
                    *miss_rows.get_unchecked_mut(n_misses) = r as u32;
                    n_misses += usize::from(!is_hit);
                }
            }
        } else {
            // Variable-width / generic keys: 2-pass prefetch hides out-of-line text latency,
            // while Pass 2 uses branchless hit/miss compaction into `miss_rows`.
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

            for i in 0..chunk_len {
                let r = chunk_start + i;
                // SAFETY: `i < chunk_len <= CHUNK`.
                let cand = unsafe { *cand_slots.get_unchecked(i) };
                let mut matched_addr = 0u64;
                if cand != CAND_MISS {
                    // SAFETY: `r < hashes.len()`.
                    let hash = unsafe { *hashes.get_unchecked(r) };
                    let first_slot = (cand & !CAND_MULTI_BIT) as usize;
                    let first_addr = rows_base as u64 + (first_slot * row_size) as u64;
                    // SAFETY: `first_addr` is an occupied row matching `probe`.
                    if unsafe { probe.is_match(r, hash, first_addr) } {
                        matched_addr = first_addr;
                    } else if (cand & CAND_MULTI_BIT) != 0 {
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
                                break;
                            }
                        }
                    }
                }
                let is_hit = matched_addr != 0;
                let state_addr = select_unpredictable(
                    is_hit,
                    matched_addr.wrapping_add(key_size as u64),
                    dummy_state_addr,
                );
                // SAFETY: `r < rows`, `i < CHUNK`, `state_addr` is initialized (`dummy` on miss).
                unsafe {
                    updater.on_row(r, i, is_hit, state_addr, state_addr);
                    *miss_rows.get_unchecked_mut(n_misses) = r as u32;
                }
                n_hits += usize::from(is_hit);
                n_misses += usize::from(!is_hit);
            }
        }

        // Zero-inner-loop straggler sampling: inspect `<= 4` coprime positions outside the probe loop.
        let n_samples = SAMPLES_PER_CHUNK.min(chunk_len);
        let sample_stride = chunk_sample_stride(chunk_len);
        let mut samples = [u32::MAX; SAMPLES_PER_CHUNK];
        for (k, out_slot) in samples[..n_samples].iter_mut().enumerate() {
            let idx = sample_cursor.wrapping_add(k * sample_stride) % chunk_len;
            let r = chunk_start + idx;
            // SAFETY: `r < hashes.len()`, `set < num_sets`.
            let hash = unsafe { *hashes.get_unchecked(r) };
            let set = (hash as usize) & set_mask;
            let base_slot = set * WAYS;
            let tags_v = u16x4::from_array(unsafe {
                (tags_base.add(base_slot) as *const [u16; WAYS]).read()
            });
            let mut mk = eq_tags_mask(tags_v, evict_tag(hash));
            while mk != 0 {
                let w = (mk.trailing_zeros() >> 4) as usize;
                mk &= !(0xFFFFu64 << (w << 4));
                let slot = base_slot + w;
                let slot_addr = rows_base as u64 + (slot * row_size) as u64;
                // SAFETY: `slot_addr` is an occupied row (`tag != 0`).
                if unsafe { probe.is_match(r, hash, slot_addr) } {
                    *out_slot = slot as u32;
                    break;
                }
            }
        }
        (n_hits, n_misses, samples, n_samples)
    }
}

#[allow(clippy::too_many_arguments)]
#[inline(always)]
fn dispatch_probe<P: EvictKeyProbe>(
    tier: Tier,
    is_sole_count_star: bool,
    inline_aggs: Option<InlineAggBatch>,
    has_batch_states: bool,
    probe: P,
    hashes: &[u64],
    chunk_start: usize,
    chunk_len: usize,
    tags_base: *const u16,
    rows_base: *const u8,
    dummy_state_addr: u64,
    set_mask: usize,
    row_size: usize,
    key_size: usize,
    sample_cursor: usize,
    chunk_state_addrs: &mut [u64; CHUNK],
    miss_rows: &mut [u32; CHUNK],
) -> (usize, usize, [u32; SAMPLES_PER_CHUNK], usize) {
    if is_sole_count_star {
        dispatch(
            tier,
            HeavyHitterProbeTask {
                probe,
                updater: SoleCountStarUpdater,
                hashes,
                chunk_start,
                chunk_len,
                tags_base,
                rows_base,
                dummy_state_addr,
                set_mask,
                row_size,
                key_size,
                sample_cursor,
                miss_rows,
            },
        )
    } else if let Some(inline) = inline_aggs {
        if let Some((count_off, sum_off, vals)) = inline.as_count_and_sum_i64() {
            dispatch(
                tier,
                HeavyHitterProbeTask {
                    probe,
                    updater: CountAndSumI64Updater { count_off, sum_off, vals },
                    hashes,
                    chunk_start,
                    chunk_len,
                    tags_base,
                    rows_base,
                    dummy_state_addr,
                    set_mask,
                    row_size,
                    key_size,
                    sample_cursor,
                    miss_rows,
                },
            )
        } else {
            dispatch(
                tier,
                HeavyHitterProbeTask {
                    probe,
                    updater: InlineBatchUpdater(inline),
                    hashes,
                    chunk_start,
                    chunk_len,
                    tags_base,
                    rows_base,
                    dummy_state_addr,
                    set_mask,
                    row_size,
                    key_size,
                    sample_cursor,
                    miss_rows,
                },
            )
        }
    } else if has_batch_states {
        dispatch(
            tier,
            HeavyHitterProbeTask {
                probe,
                updater: ChunkStatesUpdater { chunk_state_addrs },
                hashes,
                chunk_start,
                chunk_len,
                tags_base,
                rows_base,
                dummy_state_addr,
                set_mask,
                row_size,
                key_size,
                sample_cursor,
                miss_rows,
            },
        )
    } else {
        dispatch(
            tier,
            HeavyHitterProbeTask {
                probe,
                updater: NoStateUpdater,
                hashes,
                chunk_start,
                chunk_len,
                tags_base,
                rows_base,
                dummy_state_addr,
                set_mask,
                row_size,
                key_size,
                sample_cursor,
                miss_rows,
            },
        )
    }
}
