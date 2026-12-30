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

//! Single-stage radix-partitioned `GROUP BY + COUNT(DISTINCT d)` execution kernel.
//!
//! When a keyed `GROUP BY` has fixed-width keys fitting in one word (`Word32` or `Word64`) and a
//! single fixed-width `COUNT(DISTINCT d)` aggregate (`INT`, `SYMBOL`, `IPV4`, `SHORT`, `LONG`,
//! `DATE`, `TIMESTAMP`), sibling non-distinct aggregates (`SUM`, `COUNT(*)`, `AVG`, ...) stay on
//! the compact L2-resident `group_key`-only hash table while `(group_key, distinct_val)` pairs
//! are filtered through an L1 direct-mapped cache and radix-scattered by combined
//! `hash(group_key, distinct_val)` across 256 key-only partitions.
//!
//! Partitioning by combined `hash(group_key, distinct_val)` eliminates hot-key skew completely
//! (for example, ClickBench `RegionID = 229` with 30% of rows spreads evenly across all 256
//! partitions), keeps every dedup hash set L2-resident via adaptive sub-partitioning, and folds
//! final distinct counts directly into the single-stage `GROUP BY` state without a second SQL
//! operator or intermediate row-batch materialization.

use crate::allocator::{AcVec, QdbAllocator};
use crate::kernel::agg::heap::Heap;
use crate::kernel::agg::sets::Set;
use crate::kernel::agg::types::Ipv4;
use crate::kernel::error::{KernelError, KernelResult};
use crate::kernel::expr::vector::{Sel, Vector};
use crate::kernel::group::spec::{DistinctValueKind, GroupSpec, PartDistinctSpec};
use crate::kernel::group::table::GroupRun;
use crate::kernel::hash::{finish_columns, fold_word, hash_word, COLUMNS_SEED};
#[cfg(not(target_arch = "aarch64"))]
use crate::kernel::hash::{finish_hashes, fold_words};
use crate::kernel::key_columns::{KeyForm, StoredWord};
use crate::kernel::lists::{pop, Excess, Renew};
use crate::kernel::partition::{Partitioning, Spread};
use crate::kernel::prefetch::prefetch_read;
use crate::kernel::row_store::{RowBuffer, RowRun};
use crate::kernel::simd::{dispatch, Simd as IsaSimd, SimdTask, Tier, Words, CHUNK};
use alloc_checked::claim::Claim;
use std::simd::cmp::SimdPartialEq;
use std::simd::num::{SimdInt, SimdUint};
use std::simd::Simd;

/// Per-driver `COUNT(DISTINCT)` heap threshold (256 KiB) above which a driver transitions from
/// per-group `Set<S>` states to radix-partitioned `(group_key, distinct_val)` scatter.
pub(super) const SWITCH_HEAP_BYTES: usize = 256 << 10;

/// Default radix partition bits for `(group_key, distinct_val)` scatter (256 partitions).
const DEFAULT_PART_BITS: u32 = 8;

/// L1 direct-mapped pre-filter size: 1,024 slots x 16 B = 16 KiB (fits inside 32 KiB L1d).
const L1_FILTER_SLOTS: usize = 1_024;
const L1_FILTER_MASK: usize = L1_FILTER_SLOTS - 1;

/// Prefetch lookahead batch size for SIMD bucket probing during partition deduplication.
const AHEAD: usize = 32;

/// Minimum rows in a partition before checking whether L2-hot sub-partitioning pays off.
const RESPLIT_MIN_ROWS: usize = 48_000;
/// Probe sample rows used to detect high-cardinality partitions before sub-partitioning.
const RESPLIT_PROBE_ROWS: usize = 2_048;
/// Minimum unique pairs found in [`RESPLIT_PROBE_ROWS`] to trigger L2-hot sub-partitioning.
const RESPLIT_PROBE_MIN_UNIQUE: usize = 512;
/// Bounded cooperative row quantum per merge step for sub-10ms cancellation responsiveness.
pub(super) const MERGE_DISTINCT_STEP_ROWS: usize = 65_536;

/// Picks the distinct scatter [`Partitioning`] respecting any per-query memory limit.
pub(super) fn distinct_partitioning(query_limit: Option<usize>) -> Partitioning {
    let bits = match query_limit {
        Some(limit) if limit <= 32 << 20 => 5,
        Some(limit) if limit <= 64 << 20 => 6,
        _ => DEFAULT_PART_BITS,
    };
    Partitioning { prior_bits: 0, bits }
}

/// Minimum free memory required before switching a driver into partitioned distinct mode.
pub(super) fn min_switch_room(part: Partitioning) -> usize {
    part.count().saturating_mul(4_096).saturating_add(64 << 10)
}

/// Scalar definition of the combined 64-bit pair hash for `(group_key, distinct_val)`.
#[inline(always)]
pub(super) const fn hash_pair_scalar(key: u64, val: u64) -> u64 {
    finish_columns(fold_word(fold_word(COLUMNS_SEED, key), val))
}

/// NEON 4-wide pair hash matching [`hash_pair_scalar`] bit-for-bit using `vmull_n_u32`.
#[cfg(target_arch = "aarch64")]
#[inline(always)]
fn hash_pairs_four_neon(keys: &[u64; 4], vals: &[u64; 4], out: &mut [u64; 4]) {
    use crate::kernel::hash::{WORD_M0, WORD_M1, WORD_M2, WORD_M3, WORD_S0, WORD_S1};
    use std::arch::aarch64::*;

    #[inline(always)]
    unsafe fn mul_halves(v: uint32x4_t, m: u32) -> (uint64x2_t, uint64x2_t) {
        // SAFETY: register-only NEON arithmetic.
        unsafe { (vmull_n_u32(vget_low_u32(v), m), vmull_high_n_u32(v, m)) }
    }

    #[inline(always)]
    unsafe fn swap_halves(v: uint64x2_t) -> uint64x2_t {
        // SAFETY: register-only NEON arithmetic.
        unsafe { vreinterpretq_u64_u32(vrev64q_u32(vreinterpretq_u32_u64(v))) }
    }

    // SAFETY: `keys`, `vals`, and `out` hold 4 u64 words each.
    unsafe {
        // Round 1: fold `keys` into `COLUMNS_SEED`.
        let k = vld2q_u32(keys.as_ptr() as *const u32);
        let lo0 = veorq_u32(k.0, vdupq_n_u32(WORD_S0));
        let hi0 = veorq_u32(k.1, vdupq_n_u32(WORD_S1));
        let (a01, a23) = mul_halves(lo0, WORD_M0);
        let (b01, b23) = mul_halves(hi0, WORD_M1);
        let h01 = vreinterpretq_u32_u64(veorq_u64(a01, swap_halves(b01)));
        let h23 = vreinterpretq_u32_u64(veorq_u64(a23, swap_halves(b23)));

        // Round 2: fold `vals` into `h`.
        let v = vld2q_u32(vals.as_ptr() as *const u32);
        let lo1 = veorq_u32(vuzp1q_u32(h01, h23), v.0);
        let hi1 = veorq_u32(vuzp2q_u32(h01, h23), v.1);
        let (c01, c23) = mul_halves(lo1, WORD_M0);
        let (d01, d23) = mul_halves(hi1, WORD_M1);
        let x01 = vreinterpretq_u32_u64(veorq_u64(c01, swap_halves(d01)));
        let x23 = vreinterpretq_u32_u64(veorq_u64(c23, swap_halves(d23)));

        // Finish: `x ^= x >> 32`, mix with M2/M3, `y ^= y << 32`.
        let x_hi = vuzp2q_u32(x01, x23);
        let x_lo = veorq_u32(vuzp1q_u32(x01, x23), x_hi);
        let (e01, e23) = mul_halves(x_lo, WORD_M2);
        let (f01, f23) = mul_halves(x_hi, WORD_M3);
        let y01 = veorq_u64(e01, swap_halves(f01));
        let y23 = veorq_u64(e23, swap_halves(f23));
        vst1q_u64(out.as_mut_ptr(), veorq_u64(y01, vshlq_n_u64::<32>(y01)));
        vst1q_u64(
            out.as_mut_ptr().add(2),
            veorq_u64(y23, vshlq_n_u64::<32>(y23)),
        );
    }
}

/// 8-wide SIMD pair hash matching [`hash_pair_scalar`] bit-for-bit.
/// Must be called from inside a `#[target_feature]` [`SimdTask`] so x86-64 AVX2/AVX-512
/// lowers `fold_words::<8>` and `finish_hashes::<8>` to pure VEX/EVEX `vpmuludq` instructions.
#[inline(always)]
fn hash_pairs_8(keys: &[u64; 8], vals: &[u64; 8]) -> [u64; 8] {
    #[cfg(target_arch = "aarch64")]
    {
        let mut out = [0u64; 8];
        let (k4, _) = keys.as_chunks::<4>();
        let (v4, _) = vals.as_chunks::<4>();
        let (o4, _) = out.as_chunks_mut::<4>();
        hash_pairs_four_neon(&k4[0], &v4[0], &mut o4[0]);
        hash_pairs_four_neon(&k4[1], &v4[1], &mut o4[1]);
        out
    }
    #[cfg(not(target_arch = "aarch64"))]
    {
        let h = fold_words(Simd::splat(COLUMNS_SEED), Simd::from_array(*keys));
        let h = fold_words(h, Simd::from_array(*vals));
        finish_hashes(h).to_array()
    }
}

/// Hashes `len` (`<= CHUNK`) `(keys[i], vals[i])` pairs in 8-wide SIMD batches into `hashes`.
#[inline(always)]
fn hash_pairs_chunk(
    keys: &[u64; CHUNK],
    vals: &[u64; CHUNK],
    hashes: &mut [u64; CHUNK],
    len: usize,
) {
    let batches = len.div_ceil(8);
    let (k8, _) = keys.as_chunks::<8>();
    let (v8, _) = vals.as_chunks::<8>();
    let (h8, _) = hashes.as_chunks_mut::<8>();
    for i in 0..batches {
        h8[i] = hash_pairs_8(&k8[i], &v8[i]);
    }
}

/// Hashes `len` (`<= AHEAD`) `(keys[i], vals[i])` pairs in 8-wide SIMD batches into `hashes`.
#[inline(always)]
fn hash_pairs_ahead(
    keys: &[u64; AHEAD],
    vals: &[u64; AHEAD],
    hashes: &mut [u64; AHEAD],
    len: usize,
) {
    let batches = len.div_ceil(8);
    let (k8, _) = keys.as_chunks::<8>();
    let (v8, _) = vals.as_chunks::<8>();
    let (h8, _) = hashes.as_chunks_mut::<8>();
    for i in 0..batches {
        h8[i] = hash_pairs_8(&k8[i], &v8[i]);
    }
}

/// Packed storage encoding of `(group_key, distinct_val)` inside partition [`RowBuffer`]s.
#[derive(Copy, Clone, Debug, PartialEq, Eq)]
enum PairKind {
    /// `Word32` key (4 B) + 32-bit value (4 B) = 8 B.
    K32V32,
    /// `Word32` key (4 B) + 64-bit value (8 B) = 12 B (ClickBench Q09/Q10).
    K32V64,
    /// `Word64` key (8 B) + 32-bit value (4 B) = 12 B.
    K64V32,
    /// `Word64` key (8 B) + 64-bit value (8 B) = 16 B.
    K64V64,
}

impl PairKind {
    #[inline(always)]
    const fn of(spec: PartDistinctSpec) -> Self {
        match (spec.key_form, spec.value_kind.is_32bit()) {
            (KeyForm::Word32, true) => Self::K32V32,
            (KeyForm::Word32, false) => Self::K32V64,
            (KeyForm::Word64, true) => Self::K64V32,
            (KeyForm::Word64, false) | (KeyForm::Hash, _) => Self::K64V64,
        }
    }

    #[inline(always)]
    const fn stride(self) -> usize {
        match self {
            Self::K32V32 => 8,
            Self::K32V64 | Self::K64V32 => 12,
            Self::K64V64 => 16,
        }
    }

    /// Writes `(key, val)` into a `stride()`-byte slot at `dst`.
    ///
    /// # Safety
    /// `dst` points to `self.stride()` writable bytes.
    #[inline(always)]
    unsafe fn write(self, dst: u64, key: u64, val: u64) {
        let p = dst as *mut u8;
        // SAFETY: forwarded to the caller.
        unsafe {
            match self {
                Self::K32V32 => {
                    let packed = (key as u32 as u64) | ((val as u32 as u64) << 32);
                    p.cast::<u64>().write_unaligned(packed);
                }
                Self::K32V64 => {
                    p.cast::<u32>().write_unaligned(key as u32);
                    p.add(4).cast::<u64>().write_unaligned(val);
                }
                Self::K64V32 => {
                    p.cast::<u64>().write_unaligned(key);
                    p.add(8).cast::<u32>().write_unaligned(val as u32);
                }
                Self::K64V64 => {
                    p.cast::<u64>().write_unaligned(key);
                    p.add(8).cast::<u64>().write_unaligned(val);
                }
            }
        }
    }

    /// Reads `(key, val)` from a `stride()`-byte slot at `src`.
    ///
    /// # Safety
    /// `src` points to `self.stride()` readable bytes written by [`Self::write`].
    #[inline(always)]
    unsafe fn read(self, src: u64) -> (u64, u64) {
        let p = src as *const u8;
        // SAFETY: forwarded to the caller.
        unsafe {
            match self {
                Self::K32V32 => {
                    let packed = p.cast::<u64>().read_unaligned();
                    ((packed as u32 as i32 as i64) as u64, packed >> 32)
                }
                Self::K32V64 => (
                    (p.cast::<u32>().read_unaligned() as i32 as i64) as u64,
                    p.add(4).cast::<u64>().read_unaligned(),
                ),
                Self::K64V32 => (
                    p.cast::<u64>().read_unaligned(),
                    p.add(8).cast::<u32>().read_unaligned() as u64,
                ),
                Self::K64V64 => (
                    p.cast::<u64>().read_unaligned(),
                    p.add(8).cast::<u64>().read_unaligned(),
                ),
            }
        }
    }
}

/// Per-driver L1d-resident direct-mapped pre-filter (`16 KiB` total) eliminating temporal session
/// duplicates and single-key hot-pair skew before radix scatter.
pub(super) struct L1PairFilter {
    keys: [u64; L1_FILTER_SLOTS],
    vals: [u64; L1_FILTER_SLOTS],
}

impl L1PairFilter {
    pub fn new_boxed(
        free_val: u64,
        allocator: &QdbAllocator,
    ) -> KernelResult<Box<Self, QdbAllocator>> {
        let mut uninit = Box::<Self, _>::try_new_uninit_in(allocator.clone())?;
        let ptr = uninit.as_mut_ptr();
        // SAFETY: `ptr` points to valid, aligned storage for `Self`; initializing every element
        // of `keys` and `vals` leaves `Self` completely initialized.
        unsafe {
            let keys = (&raw mut (*ptr).keys).cast::<u64>();
            let vals = (&raw mut (*ptr).vals).cast::<u64>();
            for i in 0..L1_FILTER_SLOTS {
                keys.add(i).write(0);
                vals.add(i).write(free_val);
            }
            Ok(uninit.assume_init())
        }
    }

    pub fn reset(&mut self, free_val: u64) {
        self.vals.fill(free_val);
    }
}

/// Source-side radix-partitioned `(group_key, distinct_val)` buffers owned by one driver and
/// transferred into [`Merge`](super::hash::Merge) on [`Grouping::finish`].
pub(super) struct PartDistinctSource {
    pub partitioning: Partitioning,
    pub spread: Spread,
}

impl PartDistinctSource {
    pub fn new(partitioning: Partitioning, allocator: &QdbAllocator) -> KernelResult<Self> {
        Ok(Self {
            partitioning,
            spread: Spread::of_partitions(partitioning, allocator)?,
        })
    }

    pub fn rows(&self) -> usize {
        self.spread.rows()
    }

    pub fn partition_count(&self) -> usize {
        self.partitioning.count()
    }

    pub fn take_partition(
        &mut self,
        partition: usize,
        stride: usize,
        into: &mut AcVec<RowBuffer>,
    ) -> KernelResult<usize> {
        self.spread.take(self.partitioning, partition, stride, into)
    }
}

/// Key source for a pushed batch in [`push_batch`].
#[derive(Copy, Clone)]
pub(super) enum KeySource<'a> {
    /// Zero-copy dense `i32` key slice from `KeyReader::integers()`.
    I32(&'a [i32]),
    /// Canonical `u64` key words from `KeyReader::chunks()`.
    Words(&'a [Words]),
    /// Stored keys in `Groups::run()` indexed by per-row group numbers (fallback for DICT keys).
    Stored {
        numbers: &'a [u32],
        run: GroupRun,
        key_form: KeyForm,
    },
}

impl KeySource<'_> {
    #[inline(always)]
    fn load_chunk(&self, first: usize, count: usize, out: &mut [u64; CHUNK]) {
        match *self {
            Self::I32(ints) => {
                let slice = &ints[first..first + count];
                let (eights, tail) = slice.as_chunks::<8>();
                let (dst8, _) = out.as_chunks_mut::<8>();
                for (src, dst) in eights.iter().zip(dst8.iter_mut()) {
                    *dst = Simd::from_array(*src)
                        .cast::<i64>()
                        .cast::<u64>()
                        .to_array();
                }
                let base = eights.len() * 8;
                for (i, &v) in tail.iter().enumerate() {
                    out[base + i] = v as i64 as u64;
                }
            }
            Self::Words(chunks) => {
                let src = &chunks[first / CHUNK].0;
                out[..count].copy_from_slice(&src[..count]);
            }
            Self::Stored { numbers, run, key_form } => {
                let slice = &numbers[first..first + count];
                match key_form {
                    KeyForm::Word32 => {
                        for (i, &num) in slice.iter().enumerate() {
                            // SAFETY: `num` is a valid group index in `run`.
                            out[i] = unsafe { u32::read(run.key(num as usize)) }.word();
                        }
                    }
                    KeyForm::Word64 | KeyForm::Hash => {
                        for (i, &num) in slice.iter().enumerate() {
                            // SAFETY: `num` is a valid group index in `run`.
                            out[i] = unsafe { u64::read(run.key(num as usize)) };
                        }
                    }
                }
            }
        }
    }

    #[inline(always)]
    fn key_at(&self, row: usize) -> u64 {
        match *self {
            Self::I32(ints) => ints[row] as i64 as u64,
            Self::Words(chunks) => chunks[row / CHUNK].0[row % CHUNK],
            Self::Stored { numbers, run, key_form } => {
                let num = numbers[row] as usize;
                match key_form {
                    // SAFETY: `num` is a valid group index in `run`.
                    KeyForm::Word32 => unsafe { u32::read(run.key(num)) }.word(),
                    // SAFETY: `num` is a valid group index in `run`.
                    KeyForm::Word64 | KeyForm::Hash => unsafe { u64::read(run.key(num)) },
                }
            }
        }
    }
}

/// Vectorized push of one batch into `source.spread` through `filter`.
///
/// Key loading, NULL compaction, zigzag encoding, 8-wide SIMD hashing, and L1
/// filtering run inside allocation-free per-chunk `SimdTask` dispatches (NEON /
/// AVX2 / AVX-512), while `Vector::values` validation and `Spread::place`
/// scatter stay outside `#[target_feature]`.
#[allow(clippy::too_many_arguments)]
pub(super) fn push_batch(
    pd: PartDistinctSpec,
    keys: KeySource<'_>,
    values: &Vector,
    sel: Sel<'_>,
    rows: usize,
    source: &mut PartDistinctSource,
    filter: &mut L1PairFilter,
    tier: Tier,
) -> KernelResult<()> {
    if rows == 0 || sel.is_empty() {
        return Ok(());
    }
    let pair_kind = PairKind::of(pd);
    let mut miss_keys = [0u64; CHUNK];
    let mut miss_vals = [0u64; CHUNK];
    let mut miss_hashes = [0u64; CHUNK];
    let mut targets = [0u64; CHUNK];

    if values.is_scalar() {
        let Some(scalar_val) = read_scalar_nonnull(pd.value_kind, values)? else {
            return Ok(());
        };
        match sel {
            Sel::All(_) => {
                for first in (0..rows).step_by(CHUNK) {
                    let count = CHUNK.min(rows - first);
                    let misses = dispatch(
                        tier,
                        FilterScalarChunkTask {
                            keys,
                            scalar_val,
                            sel: ScalarChunkSel::All { first, count },
                            filter,
                            miss_keys: &mut miss_keys,
                            miss_vals: &mut miss_vals,
                            miss_hashes: &mut miss_hashes,
                        },
                    );
                    if misses > 0 {
                        scatter_misses(
                            pair_kind,
                            &miss_keys,
                            &miss_vals,
                            &miss_hashes,
                            misses,
                            &mut targets,
                            source,
                        )?;
                    }
                }
            }
            Sel::Rows(selected) => {
                for chunk in selected.chunks(CHUNK) {
                    let misses = dispatch(
                        tier,
                        FilterScalarChunkTask {
                            keys,
                            scalar_val,
                            sel: ScalarChunkSel::Rows(chunk),
                            filter,
                            miss_keys: &mut miss_keys,
                            miss_vals: &mut miss_vals,
                            miss_hashes: &mut miss_hashes,
                        },
                    );
                    if misses > 0 {
                        scatter_misses(
                            pair_kind,
                            &miss_keys,
                            &miss_vals,
                            &miss_hashes,
                            misses,
                            &mut targets,
                            source,
                        )?;
                    }
                }
            }
        }
        return Ok(());
    }

    match pd.value_kind {
        DistinctValueKind::I64 => {
            let slice = values.values::<i64>()?;
            match sel {
                Sel::All(_) => {
                    for first in (0..rows).step_by(CHUNK) {
                        let count = CHUNK.min(rows - first);
                        let misses = dispatch(
                            tier,
                            FilterDenseChunkTask {
                                keys,
                                input: DenseChunkInput::I64All {
                                    slice: &slice[first..first + count],
                                    first,
                                },
                                filter,
                                miss_keys: &mut miss_keys,
                                miss_vals: &mut miss_vals,
                                miss_hashes: &mut miss_hashes,
                            },
                        );
                        if misses > 0 {
                            scatter_misses(
                                pair_kind,
                                &miss_keys,
                                &miss_vals,
                                &miss_hashes,
                                misses,
                                &mut targets,
                                source,
                            )?;
                        }
                    }
                }
                Sel::Rows(selected) => {
                    for chunk in selected.chunks(CHUNK) {
                        let misses = dispatch(
                            tier,
                            FilterDenseChunkTask {
                                keys,
                                input: DenseChunkInput::I64Rows { slice, rows: chunk },
                                filter,
                                miss_keys: &mut miss_keys,
                                miss_vals: &mut miss_vals,
                                miss_hashes: &mut miss_hashes,
                            },
                        );
                        if misses > 0 {
                            scatter_misses(
                                pair_kind,
                                &miss_keys,
                                &miss_vals,
                                &miss_hashes,
                                misses,
                                &mut targets,
                                source,
                            )?;
                        }
                    }
                }
            }
        }
        DistinctValueKind::I32 | DistinctValueKind::Ipv4 => {
            let slice = values.values::<u32>()?;
            let null_val = pd.value_kind.free_val() as u32;
            match sel {
                Sel::All(_) => {
                    for first in (0..rows).step_by(CHUNK) {
                        let count = CHUNK.min(rows - first);
                        let misses = dispatch(
                            tier,
                            FilterDenseChunkTask {
                                keys,
                                input: DenseChunkInput::U32All {
                                    slice: &slice[first..first + count],
                                    first,
                                    null_val,
                                },
                                filter,
                                miss_keys: &mut miss_keys,
                                miss_vals: &mut miss_vals,
                                miss_hashes: &mut miss_hashes,
                            },
                        );
                        if misses > 0 {
                            scatter_misses(
                                pair_kind,
                                &miss_keys,
                                &miss_vals,
                                &miss_hashes,
                                misses,
                                &mut targets,
                                source,
                            )?;
                        }
                    }
                }
                Sel::Rows(selected) => {
                    for chunk in selected.chunks(CHUNK) {
                        let misses = dispatch(
                            tier,
                            FilterDenseChunkTask {
                                keys,
                                input: DenseChunkInput::U32Rows { slice, rows: chunk, null_val },
                                filter,
                                miss_keys: &mut miss_keys,
                                miss_vals: &mut miss_vals,
                                miss_hashes: &mut miss_hashes,
                            },
                        );
                        if misses > 0 {
                            scatter_misses(
                                pair_kind,
                                &miss_keys,
                                &miss_vals,
                                &miss_hashes,
                                misses,
                                &mut targets,
                                source,
                            )?;
                        }
                    }
                }
            }
        }
        DistinctValueKind::Short => {
            let slice = values.values::<i16>()?;
            match sel {
                Sel::All(_) => {
                    for first in (0..rows).step_by(CHUNK) {
                        let count = CHUNK.min(rows - first);
                        let misses = dispatch(
                            tier,
                            FilterDenseChunkTask {
                                keys,
                                input: DenseChunkInput::ShortAll {
                                    slice: &slice[first..first + count],
                                    first,
                                },
                                filter,
                                miss_keys: &mut miss_keys,
                                miss_vals: &mut miss_vals,
                                miss_hashes: &mut miss_hashes,
                            },
                        );
                        if misses > 0 {
                            scatter_misses(
                                pair_kind,
                                &miss_keys,
                                &miss_vals,
                                &miss_hashes,
                                misses,
                                &mut targets,
                                source,
                            )?;
                        }
                    }
                }
                Sel::Rows(selected) => {
                    for chunk in selected.chunks(CHUNK) {
                        let misses = dispatch(
                            tier,
                            FilterDenseChunkTask {
                                keys,
                                input: DenseChunkInput::ShortRows { slice, rows: chunk },
                                filter,
                                miss_keys: &mut miss_keys,
                                miss_vals: &mut miss_vals,
                                miss_hashes: &mut miss_hashes,
                            },
                        );
                        if misses > 0 {
                            scatter_misses(
                                pair_kind,
                                &miss_keys,
                                &miss_vals,
                                &miss_hashes,
                                misses,
                                &mut targets,
                                source,
                            )?;
                        }
                    }
                }
            }
        }
    }
    Ok(())
}

fn read_scalar_nonnull(kind: DistinctValueKind, values: &Vector) -> KernelResult<Option<u64>> {
    Ok(match kind {
        DistinctValueKind::I64 => {
            let v = *values.values::<i64>()?.first().unwrap_or(&i64::MIN);
            (v != i64::MIN).then_some(v as u64)
        }
        DistinctValueKind::I32 => {
            let v = *values.values::<i32>()?.first().unwrap_or(&i32::MIN);
            (v != i32::MIN).then_some(v as u32 as u64)
        }
        DistinctValueKind::Ipv4 => {
            let v = *values.values::<u32>()?.first().unwrap_or(&0);
            (v != 0).then_some(v as u64)
        }
        DistinctValueKind::Short => {
            let v = *values.values::<i16>()?.first().unwrap_or(&0) as i32;
            let slot = (v << 1) ^ (v >> 31);
            Some(slot as u32 as u64)
        }
    })
}

/// Filters `(keys[..count], vals[..count])` through `filter` using 8-wide SIMD hashes,
/// collecting surviving misses into `miss_keys`/`miss_vals`/`miss_hashes` and returning
/// the miss count. Allocation-free and safe inside `#[target_feature]` functions.
#[inline(always)]
fn filter_chunk(
    keys: &[u64; CHUNK],
    vals: &[u64; CHUNK],
    count: usize,
    filter: &mut L1PairFilter,
    miss_keys: &mut [u64; CHUNK],
    miss_vals: &mut [u64; CHUNK],
    miss_hashes: &mut [u64; CHUNK],
) -> usize {
    if count == 0 {
        return 0;
    }
    let mut hashes = [0u64; CHUNK];
    hash_pairs_chunk(keys, vals, &mut hashes, count);

    let mut misses = 0usize;
    for i in 0..count {
        let k = keys[i];
        let v = vals[i];
        let h = hashes[i];
        let slot = (h as usize) & L1_FILTER_MASK;
        if filter.vals[slot] == v && filter.keys[slot] == k {
            continue;
        }
        filter.keys[slot] = k;
        filter.vals[slot] = v;
        miss_keys[misses] = k;
        miss_vals[misses] = v;
        miss_hashes[misses] = h;
        misses += 1;
    }
    misses
}

/// Scatters `misses` L1-filter misses into `source.spread` outside `#[target_feature]`.
fn scatter_misses(
    pair_kind: PairKind,
    miss_keys: &[u64; CHUNK],
    miss_vals: &[u64; CHUNK],
    miss_hashes: &[u64; CHUNK],
    misses: usize,
    targets: &mut [u64; CHUNK],
    source: &mut PartDistinctSource,
) -> KernelResult<()> {
    let dsts = &mut targets[..misses];
    let stride = pair_kind.stride();
    source
        .spread
        .place(source.partitioning, miss_hashes, stride, dsts)?;
    for i in 0..misses {
        // SAFETY: `dsts[i]` points to `stride` writable bytes placed by `Spread::place`.
        unsafe { pair_kind.write(dsts[i], miss_keys[i], miss_vals[i]) };
    }
    Ok(())
}

/// Extracts non-NULL `i64` values from `slice` (`len <= CHUNK`) with SIMD NULL detection.
/// Returns `(packed_count, all_non_null)`. When `all_non_null` is true, `out_vals[..len]` is
/// populated directly without moving `keys`; otherwise both `out_keys` and `out_vals` are compacted.
#[inline(always)]
fn pack_i64_nonnull(
    slice: &[i64],
    in_keys: &[u64; CHUNK],
    out_keys: &mut [u64; CHUNK],
    out_vals: &mut [u64; CHUNK],
) -> (usize, bool) {
    let len = slice.len();
    let null = Simd::<i64, 8>::splat(i64::MIN);
    let (eights, tail) = slice.as_chunks::<8>();
    let mut non_null_masks = [0u8; CHUNK / 8];
    let mut all_valid = true;
    for (idx, chunk) in eights.iter().enumerate() {
        let v = Simd::from_array(*chunk);
        let mask = v.simd_ne(null).to_bitmask() as u8;
        non_null_masks[idx] = mask;
        all_valid &= mask == 0xFF;
    }
    let tail_base = eights.len() * 8;
    for &v in tail {
        all_valid &= v != i64::MIN;
    }
    if all_valid {
        let (dst8, _) = out_vals.as_chunks_mut::<8>();
        for (src, dst) in eights.iter().zip(dst8.iter_mut()) {
            *dst = Simd::from_array(*src).cast::<u64>().to_array();
        }
        for (i, &v) in tail.iter().enumerate() {
            out_vals[tail_base + i] = v as u64;
        }
        return (len, true);
    }
    let mut out = 0usize;
    for (idx, chunk) in eights.iter().enumerate() {
        let mut mask = non_null_masks[idx];
        let base = idx * 8;
        while mask != 0 {
            let lane = mask.trailing_zeros() as usize;
            out_keys[out] = in_keys[base + lane];
            out_vals[out] = chunk[lane] as u64;
            out += 1;
            mask &= mask - 1;
        }
    }
    for (i, &v) in tail.iter().enumerate() {
        if v != i64::MIN {
            out_keys[out] = in_keys[tail_base + i];
            out_vals[out] = v as u64;
            out += 1;
        }
    }
    (out, false)
}

/// Extracts non-NULL `u32` values (`I32` with `null_val = i32::MIN as u32`, or `Ipv4` with `0`).
#[inline(always)]
fn pack_u32_nonnull(
    slice: &[u32],
    null_val: u32,
    in_keys: &[u64; CHUNK],
    out_keys: &mut [u64; CHUNK],
    out_vals: &mut [u64; CHUNK],
) -> (usize, bool) {
    let len = slice.len();
    let null = Simd::<u32, 16>::splat(null_val);
    let (sixteens, tail) = slice.as_chunks::<16>();
    let mut non_null_masks = [0u16; CHUNK / 16];
    let mut all_valid = true;
    for (idx, chunk) in sixteens.iter().enumerate() {
        let v = Simd::from_array(*chunk);
        let mask = v.simd_ne(null).to_bitmask() as u16;
        non_null_masks[idx] = mask;
        all_valid &= mask == 0xFFFF;
    }
    let tail_base = sixteens.len() * 16;
    for &v in tail {
        all_valid &= v != null_val;
    }
    if all_valid {
        let (dst8, _) = out_vals.as_chunks_mut::<8>();
        for (idx, chunk) in sixteens.iter().enumerate() {
            let (halves, _) = chunk.as_chunks::<8>();
            dst8[idx * 2] = Simd::from_array(halves[0]).cast::<u64>().to_array();
            dst8[idx * 2 + 1] = Simd::from_array(halves[1]).cast::<u64>().to_array();
        }
        for (i, &v) in tail.iter().enumerate() {
            out_vals[tail_base + i] = v as u64;
        }
        return (len, true);
    }
    let mut out = 0usize;
    for (idx, chunk) in sixteens.iter().enumerate() {
        let mut mask = non_null_masks[idx];
        let base = idx * 16;
        while mask != 0 {
            let lane = mask.trailing_zeros() as usize;
            out_keys[out] = in_keys[base + lane];
            out_vals[out] = chunk[lane] as u64;
            out += 1;
            mask &= mask - 1;
        }
    }
    for (i, &v) in tail.iter().enumerate() {
        if v != null_val {
            out_keys[out] = in_keys[tail_base + i];
            out_vals[out] = v as u64;
            out += 1;
        }
    }
    (out, false)
}

/// Encodes `i16` (`SHORT`, no NULL) values via zigzag `(v << 1) ^ (v >> 31)` in 16-wide SIMD.
#[inline(always)]
fn encode_short_chunk(slice: &[i16], out_vals: &mut [u64; CHUNK]) {
    let (sixteens, tail) = slice.as_chunks::<16>();
    let (dst8, _) = out_vals.as_chunks_mut::<8>();
    for (idx, chunk) in sixteens.iter().enumerate() {
        let v = Simd::from_array(*chunk).cast::<i32>();
        let zz = ((v << Simd::splat(1)) ^ (v >> Simd::splat(31))).cast::<u32>();
        let arr = zz.to_array();
        let (halves, _) = arr.as_chunks::<8>();
        dst8[idx * 2] = Simd::from_array(halves[0]).cast::<u64>().to_array();
        dst8[idx * 2 + 1] = Simd::from_array(halves[1]).cast::<u64>().to_array();
    }
    let base = sixteens.len() * 16;
    for (i, &v) in tail.iter().enumerate() {
        let v = v as i32;
        out_vals[base + i] = ((v << 1) ^ (v >> 31)) as u32 as u64;
    }
}

enum ScalarChunkSel<'a> {
    All { first: usize, count: usize },
    Rows(&'a [u32]),
}

struct FilterScalarChunkTask<'a> {
    keys: KeySource<'a>,
    scalar_val: u64,
    sel: ScalarChunkSel<'a>,
    filter: &'a mut L1PairFilter,
    miss_keys: &'a mut [u64; CHUNK],
    miss_vals: &'a mut [u64; CHUNK],
    miss_hashes: &'a mut [u64; CHUNK],
}

impl SimdTask for FilterScalarChunkTask<'_> {
    type Output = usize;

    #[inline(always)]
    fn run<S: IsaSimd>(self, _simd: S) -> usize {
        let Self {
            keys,
            scalar_val,
            sel,
            filter,
            miss_keys,
            miss_vals,
            miss_hashes,
        } = self;
        let mut key_buf = [0u64; CHUNK];
        let val_buf = [scalar_val; CHUNK];
        let count = match sel {
            ScalarChunkSel::All { first, count } => {
                keys.load_chunk(first, count, &mut key_buf);
                count
            }
            ScalarChunkSel::Rows(chunk) => {
                for (i, &row) in chunk.iter().enumerate() {
                    key_buf[i] = keys.key_at(row as usize);
                }
                chunk.len()
            }
        };
        filter_chunk(
            &key_buf,
            &val_buf,
            count,
            filter,
            miss_keys,
            miss_vals,
            miss_hashes,
        )
    }
}

enum DenseChunkInput<'a> {
    I64All {
        slice: &'a [i64],
        first: usize,
    },
    I64Rows {
        slice: &'a [i64],
        rows: &'a [u32],
    },
    U32All {
        slice: &'a [u32],
        first: usize,
        null_val: u32,
    },
    U32Rows {
        slice: &'a [u32],
        rows: &'a [u32],
        null_val: u32,
    },
    ShortAll {
        slice: &'a [i16],
        first: usize,
    },
    ShortRows {
        slice: &'a [i16],
        rows: &'a [u32],
    },
}

struct FilterDenseChunkTask<'a> {
    keys: KeySource<'a>,
    input: DenseChunkInput<'a>,
    filter: &'a mut L1PairFilter,
    miss_keys: &'a mut [u64; CHUNK],
    miss_vals: &'a mut [u64; CHUNK],
    miss_hashes: &'a mut [u64; CHUNK],
}

impl SimdTask for FilterDenseChunkTask<'_> {
    type Output = usize;

    #[inline(always)]
    fn run<S: IsaSimd>(self, _simd: S) -> usize {
        let Self {
            keys,
            input,
            filter,
            miss_keys,
            miss_vals,
            miss_hashes,
        } = self;
        let mut raw_keys = [0u64; CHUNK];
        let mut compact_keys = [0u64; CHUNK];
        let mut val_buf = [0u64; CHUNK];

        match input {
            DenseChunkInput::I64All { slice, first } => {
                keys.load_chunk(first, slice.len(), &mut raw_keys);
                let (n, all_valid) =
                    pack_i64_nonnull(slice, &raw_keys, &mut compact_keys, &mut val_buf);
                let k = if all_valid { &raw_keys } else { &compact_keys };
                filter_chunk(k, &val_buf, n, filter, miss_keys, miss_vals, miss_hashes)
            }
            DenseChunkInput::I64Rows { slice, rows } => {
                let mut n = 0usize;
                for &row in rows {
                    let v = slice[row as usize];
                    if v != i64::MIN {
                        compact_keys[n] = keys.key_at(row as usize);
                        val_buf[n] = v as u64;
                        n += 1;
                    }
                }
                filter_chunk(
                    &compact_keys,
                    &val_buf,
                    n,
                    filter,
                    miss_keys,
                    miss_vals,
                    miss_hashes,
                )
            }
            DenseChunkInput::U32All { slice, first, null_val } => {
                keys.load_chunk(first, slice.len(), &mut raw_keys);
                let (n, all_valid) =
                    pack_u32_nonnull(slice, null_val, &raw_keys, &mut compact_keys, &mut val_buf);
                let k = if all_valid { &raw_keys } else { &compact_keys };
                filter_chunk(k, &val_buf, n, filter, miss_keys, miss_vals, miss_hashes)
            }
            DenseChunkInput::U32Rows { slice, rows, null_val } => {
                let mut n = 0usize;
                for &row in rows {
                    let v = slice[row as usize];
                    if v != null_val {
                        compact_keys[n] = keys.key_at(row as usize);
                        val_buf[n] = v as u64;
                        n += 1;
                    }
                }
                filter_chunk(
                    &compact_keys,
                    &val_buf,
                    n,
                    filter,
                    miss_keys,
                    miss_vals,
                    miss_hashes,
                )
            }
            DenseChunkInput::ShortAll { slice, first } => {
                keys.load_chunk(first, slice.len(), &mut raw_keys);
                encode_short_chunk(slice, &mut val_buf);
                filter_chunk(
                    &raw_keys,
                    &val_buf,
                    slice.len(),
                    filter,
                    miss_keys,
                    miss_vals,
                    miss_hashes,
                )
            }
            DenseChunkInput::ShortRows { slice, rows } => {
                for (i, &row) in rows.iter().enumerate() {
                    let v = slice[row as usize] as i32;
                    compact_keys[i] = keys.key_at(row as usize);
                    val_buf[i] = ((v << 1) ^ (v >> 31)) as u32 as u64;
                }
                filter_chunk(
                    &compact_keys,
                    &val_buf,
                    rows.len(),
                    filter,
                    miss_keys,
                    miss_vals,
                    miss_hashes,
                )
            }
        }
    }
}

/// Drains every distinct element from `Set<S>` states across a [`GroupRun`] into `target.spread`,
/// clearing each `Set<S>` state slot to [`Set::EMPTY`] so no elements remain in the group states.
///
/// # Safety
/// Every group in `run` belongs to `spec` with valid initialized `Set<S>` states at
/// `pd.state_offset`, and no other thread reads or mutates them.
pub(super) unsafe fn drain_run_sets(
    pd: PartDistinctSpec,
    run: GroupRun,
    target: &mut PartDistinctSource,
) -> KernelResult<()> {
    if run.rows == 0 {
        return Ok(());
    }
    let pair_kind = PairKind::of(pd);
    let stride = pair_kind.stride();
    let mut keys_buf = [0u64; CHUNK];
    let mut vals_buf = [0u64; CHUNK];
    let mut hashes_buf = [0u64; CHUNK];
    let mut targets_buf = [0u64; CHUNK];
    let mut len = 0usize;

    let flush = |keys_buf: &[u64; CHUNK],
                 vals_buf: &[u64; CHUNK],
                 hashes_buf: &mut [u64; CHUNK],
                 targets_buf: &mut [u64; CHUNK],
                 len: &mut usize,
                 target: &mut PartDistinctSource|
     -> KernelResult<()> {
        let count = *len;
        if count == 0 {
            return Ok(());
        }
        for i in 0..count {
            hashes_buf[i] = hash_pair_scalar(keys_buf[i], vals_buf[i]);
        }
        let targets = &mut targets_buf[..count];
        target
            .spread
            .place(target.partitioning, hashes_buf, stride, targets)?;
        for i in 0..count {
            // SAFETY: `targets[i]` points to `stride` writable bytes.
            unsafe { pair_kind.write(targets[i], keys_buf[i], vals_buf[i]) };
        }
        *len = 0;
        Ok(())
    };

    for group in 0..run.rows {
        // SAFETY: `run.key(group)` holds a valid key of `pd.key_form`.
        let key_word = match pd.key_form {
            KeyForm::Word32 => unsafe { u32::read(run.key(group)) }.word(),
            KeyForm::Word64 | KeyForm::Hash => unsafe { u64::read(run.key(group)) },
        };
        let state_ptr = (run.state(group) + pd.state_offset) as *mut u8;
        let mut emit = |val: u64| -> KernelResult<()> {
            keys_buf[len] = key_word;
            vals_buf[len] = val;
            len += 1;
            if len == CHUNK {
                flush(
                    &keys_buf,
                    &vals_buf,
                    &mut hashes_buf,
                    &mut targets_buf,
                    &mut len,
                    target,
                )?;
            }
            Ok(())
        };
        // SAFETY: `state_ptr` points to the `Set<S>` of `pd.value_kind` for this group.
        unsafe {
            match pd.value_kind {
                DistinctValueKind::I32 | DistinctValueKind::Short => {
                    let set = state_ptr.cast::<Set<i32>>().read_unaligned();
                    set.for_each_element(|v| emit(v as u32 as u64))?;
                    state_ptr.cast::<Set<i32>>().write_unaligned(Set::EMPTY);
                }
                DistinctValueKind::Ipv4 => {
                    let set = state_ptr.cast::<Set<Ipv4>>().read_unaligned();
                    set.for_each_element(|v| emit(v.0 as u64))?;
                    state_ptr.cast::<Set<Ipv4>>().write_unaligned(Set::EMPTY);
                }
                DistinctValueKind::I64 => {
                    let set = state_ptr.cast::<Set<i64>>().read_unaligned();
                    set.for_each_element(|v| emit(v as u64))?;
                    state_ptr.cast::<Set<i64>>().write_unaligned(Set::EMPTY);
                }
            }
        }
    }
    flush(
        &keys_buf,
        &vals_buf,
        &mut hashes_buf,
        &mut targets_buf,
        &mut len,
        target,
    )
}

/// Drains `Set<S>` states from a spilled [`Spread`] of packed `(key, state)` rows into `target`.
///
/// # Safety
/// Every row in `spilled_rows` holds a packed `(key, state)` row of `spec.row_size()` bytes.
pub(super) unsafe fn drain_spilled_sets(
    spec: &GroupSpec,
    pd: PartDistinctSpec,
    spilled_rows: &mut Spread,
    target: &mut PartDistinctSource,
    allocator: &QdbAllocator,
) -> KernelResult<()> {
    let mut runs = AcVec::new_in(allocator.clone());
    spilled_rows.runs(spec.row_size(), &mut runs)?;
    for run in runs.iter() {
        let group_run = GroupRun::of_rows(spec, run.start as u64, run.rows);
        // SAFETY: forwarded to the caller.
        unsafe { drain_run_sets(pd, group_run, target) }?;
    }
    Ok(())
}

/// Counts total distinct elements currently held across all `Set<S>` states in `run`.
///
/// # Safety
/// Every group in `run` holds a valid `Set<S>` of `pd.value_kind` at `pd.state_offset`.
pub(super) unsafe fn count_run_sets(pd: PartDistinctSpec, run: GroupRun, tier: Tier) -> usize {
    let mut total = 0usize;
    for group in 0..run.rows {
        let state_ptr = (run.state(group) + pd.state_offset) as *const u8;
        // SAFETY: forwarded to the caller.
        let count = unsafe {
            match pd.value_kind {
                DistinctValueKind::I32 | DistinctValueKind::Short => state_ptr
                    .cast::<Set<i32>>()
                    .read_unaligned()
                    .elements_with(tier),
                DistinctValueKind::Ipv4 => state_ptr
                    .cast::<Set<Ipv4>>()
                    .read_unaligned()
                    .elements_with(tier),
                DistinctValueKind::I64 => state_ptr
                    .cast::<Set<i64>>()
                    .read_unaligned()
                    .elements_with(tier),
            }
        };
        total = total.saturating_add(count);
    }
    total
}

/// Counts total distinct elements across all `Set<S>` states in a spilled [`Spread`].
///
/// # Safety
/// Every row in `spilled_rows` holds a packed `(key, state)` row of `spec.row_size()` bytes.
pub(super) unsafe fn count_spilled_sets(
    spec: &GroupSpec,
    pd: PartDistinctSpec,
    spilled_rows: &mut Spread,
    tier: Tier,
    allocator: &QdbAllocator,
) -> KernelResult<usize> {
    let mut runs = AcVec::new_in(allocator.clone());
    spilled_rows.runs(spec.row_size(), &mut runs)?;
    let mut total = 0usize;
    for run in runs.iter() {
        let group_run = GroupRun::of_rows(spec, run.start as u64, run.rows);
        // SAFETY: forwarded to the caller.
        total = total.saturating_add(unsafe { count_run_sets(pd, group_run, tier) });
    }
    Ok(total)
}

/// Clears `source`'s distinct heap after draining all its `Set<S>` states.
pub(super) fn clear_distinct_heap(heaps: &mut [Heap], pd: PartDistinctSpec) {
    if let Some(heap) = heaps.get_mut(pd.agg_index) {
        heap.clear(true);
    }
}

/// Writes `Set::of_counted(count)` directly into the `Set<S>` state slot at `state_ptr`.
///
/// # Safety
/// `state_ptr` points to a valid `Set<S>` state slot of `pd.value_kind`.
#[inline(always)]
unsafe fn write_counted_set(kind: DistinctValueKind, state_ptr: *mut u8, count: usize) {
    // SAFETY: `Set<S>` has identical `(usize, Block<S>)` layout for all `S`, forwarded to caller.
    unsafe {
        match kind {
            DistinctValueKind::I32 | DistinctValueKind::Short => {
                state_ptr
                    .cast::<Set<i32>>()
                    .write_unaligned(Set::of_counted(count));
            }
            DistinctValueKind::Ipv4 => {
                state_ptr
                    .cast::<Set<Ipv4>>()
                    .write_unaligned(Set::of_counted(count));
            }
            DistinctValueKind::I64 => {
                state_ptr
                    .cast::<Set<i64>>()
                    .write_unaligned(Set::of_counted(count));
            }
        }
    }
}

// ---------------------------------------------------------------------------
// SIMD 64-byte cache-line hash tables for L2-hot partition deduplication
// ---------------------------------------------------------------------------

/// 64-byte cache-line bucket holding 4 `(val, key)` pairs in SoA order for single-line SIMD probe.
#[repr(C, align(64))]
#[derive(Copy, Clone)]
struct Bucket64 {
    vals: [u64; 4],
    keys: [u64; 4],
}

const _: () = assert!(size_of::<Bucket64>() == 64);
impl Claim for Bucket64 {}

/// 64-byte cache-line bucket holding 8 packed `u64` `(key_u32 | (val_u32 << 32))` entries.
#[repr(C, align(64))]
#[derive(Copy, Clone)]
struct BucketPacked64 {
    entries: [u64; 8],
}

const _: () = assert!(size_of::<BucketPacked64>() == 64);
impl Claim for BucketPacked64 {}

/// 64-byte cache-line bucket holding 4 `(key, value)` entries where `values[s] == 0` marks free.
#[repr(C, align(64))]
#[derive(Copy, Clone)]
struct BucketKV64 {
    keys: [u64; 4],
    values: [u64; 4],
}

const _: () = assert!(size_of::<BucketKV64>() == 64);
impl Claim for BucketKV64 {}

const INITIAL_BUCKETS: usize = 256;

/// Reusable L2-hot SIMD open-addressing hash set for `(key: u64, val: u64)` pairs.
struct DedupSet64 {
    buckets: AcVec<Bucket64>,
    len: usize,
    free_val: u64,
}

impl DedupSet64 {
    #[inline(always)]
    fn new(free_val: u64, allocator: &QdbAllocator) -> Self {
        Self {
            buckets: AcVec::new_in(allocator.clone()),
            len: 0,
            free_val,
        }
    }

    #[inline(always)]
    fn reset(&mut self, expected_entries: usize) -> KernelResult<()> {
        let min_buckets = ((expected_entries * 4 / 3).div_ceil(4))
            .next_power_of_two()
            .max(INITIAL_BUCKETS);
        let empty = Bucket64 { vals: [self.free_val; 4], keys: [0; 4] };
        self.len = 0;
        if self.buckets.len() < min_buckets {
            self.buckets.clear();
            self.buckets.resize(min_buckets, empty)?;
        } else {
            // Keep capacity bounded to L2 when reusing after an unusually large partition.
            if self.buckets.len() > min_buckets.saturating_mul(4) && self.buckets.len() > 8_192 {
                self.buckets = AcVec::new_in(self.buckets.allocator().clone());
                self.buckets.resize(min_buckets, empty)?;
            } else {
                self.buckets.fill(empty);
            }
        }
        Ok(())
    }

    #[inline(always)]
    fn is_full(&self, added: usize) -> bool {
        // 75% load factor (3 of 4 slots per cache line).
        self.len.saturating_add(added) >= self.buckets.len().saturating_mul(3)
    }

    #[inline(always)]
    fn bucket_ptr(&self, hash: u64) -> *const Bucket64 {
        let mask = self.buckets.len() - 1;
        // SAFETY: `hash as usize & mask < self.buckets.len()`.
        unsafe { self.buckets.as_ptr().add(hash as usize & mask) }
    }

    /// Probes and inserts `(key, val)` with hash `hash`. Returns `true` iff newly inserted.
    #[inline(always)]
    fn insert(&mut self, key: u64, val: u64, hash: u64) -> bool {
        let mask = self.buckets.len() - 1;
        let free_vec = Simd::<u64, 4>::splat(self.free_val);
        let val_vec = Simd::<u64, 4>::splat(val);
        let key_vec = Simd::<u64, 4>::splat(key);
        let mut idx = hash as usize & mask;
        loop {
            // SAFETY: `idx <= mask < self.buckets.len()`.
            let bucket = unsafe { self.buckets.get_unchecked_mut(idx) };
            let vals = Simd::from_array(bucket.vals);
            let keys = Simd::from_array(bucket.keys);
            if (vals.simd_eq(val_vec) & keys.simd_eq(key_vec)).any() {
                return false;
            }
            if let Some(slot) = vals.simd_eq(free_vec).first_set() {
                bucket.vals[slot] = val;
                bucket.keys[slot] = key;
                self.len += 1;
                return true;
            }
            idx = (idx + 1) & mask;
        }
    }

    /// Doubles capacity and rehashes existing entries using SIMD batch hashing.
    /// Allocates the new bucket array outside `#[target_feature]` so AVX2/AVX-512
    /// functions never call baseline-SSE `AcVec::resize` helpers.
    fn grow(&mut self, tier: Tier, added: usize) -> KernelResult<()> {
        #[inline(always)]
        fn flush_rehash_64(
            k_batch: &[u64; AHEAD],
            v_batch: &[u64; AHEAD],
            h_batch: &mut [u64; AHEAD],
            n: &mut usize,
            free_val: u64,
            mask: usize,
            next: &mut [Bucket64],
        ) {
            let count = *n;
            if count == 0 {
                return;
            }
            hash_pairs_ahead(k_batch, v_batch, h_batch, count);
            for &h in &h_batch[..count] {
                // SAFETY: `h as usize & mask < next.len()`.
                prefetch_read(unsafe { next.as_ptr().add(h as usize & mask) });
            }
            let free_vec = Simd::<u64, 4>::splat(free_val);
            for i in 0..count {
                let mut idx = h_batch[i] as usize & mask;
                loop {
                    // SAFETY: `idx <= mask < next.len()`.
                    let b = unsafe { next.get_unchecked_mut(idx) };
                    if let Some(slot) = Simd::from_array(b.vals).simd_eq(free_vec).first_set() {
                        b.vals[slot] = v_batch[i];
                        b.keys[slot] = k_batch[i];
                        break;
                    }
                    idx = (idx + 1) & mask;
                }
            }
            *n = 0;
        }

        let target = self
            .len
            .checked_add(added)
            .ok_or_else(KernelError::out_of_memory)?;
        let mut cap = self
            .buckets
            .len()
            .checked_mul(2)
            .ok_or_else(KernelError::out_of_memory)?
            .max(INITIAL_BUCKETS);
        while target >= cap.checked_mul(3).ok_or_else(KernelError::out_of_memory)? {
            cap = cap.checked_mul(2).ok_or_else(KernelError::out_of_memory)?;
        }
        let empty = Bucket64 { vals: [self.free_val; 4], keys: [0; 4] };
        let mut next = AcVec::new_in(self.buckets.allocator().clone());
        next.resize(cap, empty)?;

        struct Rehash64Task<'a> {
            old: &'a [Bucket64],
            next: &'a mut [Bucket64],
            free_val: u64,
        }
        impl SimdTask for Rehash64Task<'_> {
            type Output = ();

            #[inline(always)]
            fn run<I: IsaSimd>(self, _simd: I) {
                let mask = self.next.len() - 1;
                let free_val = self.free_val;
                let mut k_batch = [0u64; AHEAD];
                let mut v_batch = [0u64; AHEAD];
                let mut h_batch = [0u64; AHEAD];
                let mut n = 0usize;

                for bucket in self.old.iter() {
                    for s in 0..4 {
                        let v = bucket.vals[s];
                        if v != free_val {
                            k_batch[n] = bucket.keys[s];
                            v_batch[n] = v;
                            n += 1;
                            if n == AHEAD {
                                flush_rehash_64(
                                    &k_batch,
                                    &v_batch,
                                    &mut h_batch,
                                    &mut n,
                                    free_val,
                                    mask,
                                    self.next,
                                );
                            }
                        }
                    }
                }
                flush_rehash_64(
                    &k_batch,
                    &v_batch,
                    &mut h_batch,
                    &mut n,
                    free_val,
                    mask,
                    self.next,
                );
            }
        }
        dispatch(
            tier,
            Rehash64Task {
                old: &self.buckets[..],
                next: &mut next[..],
                free_val: self.free_val,
            },
        );
        self.buckets = next;
        Ok(())
    }
}

/// Reusable L2-hot SIMD open-addressing hash set for packed 8-byte `(u32 key, u32 val)` pairs.
struct DedupSetPacked64 {
    buckets: AcVec<BucketPacked64>,
    len: usize,
    free_entry: u64,
}

impl DedupSetPacked64 {
    #[inline(always)]
    fn new(free_val: u64, allocator: &QdbAllocator) -> Self {
        Self {
            buckets: AcVec::new_in(allocator.clone()),
            len: 0,
            free_entry: free_val << 32,
        }
    }

    #[inline(always)]
    fn reset(&mut self, expected_entries: usize) -> KernelResult<()> {
        let min_buckets = ((expected_entries * 4 / 3).div_ceil(8))
            .next_power_of_two()
            .max(INITIAL_BUCKETS / 2);
        let empty = BucketPacked64 { entries: [self.free_entry; 8] };
        self.len = 0;
        if self.buckets.len() < min_buckets {
            self.buckets.clear();
            self.buckets.resize(min_buckets, empty)?;
        } else if self.buckets.len() > min_buckets.saturating_mul(4) && self.buckets.len() > 4_096 {
            self.buckets = AcVec::new_in(self.buckets.allocator().clone());
            self.buckets.resize(min_buckets, empty)?;
        } else {
            self.buckets.fill(empty);
        }
        Ok(())
    }

    #[inline(always)]
    fn is_full(&self, added: usize) -> bool {
        // 75% load factor (6 of 8 slots per cache line).
        self.len.saturating_add(added) >= self.buckets.len().saturating_mul(6)
    }

    #[inline(always)]
    fn bucket_ptr(&self, hash: u64) -> *const BucketPacked64 {
        let mask = self.buckets.len() - 1;
        // SAFETY: `hash as usize & mask < self.buckets.len()`.
        unsafe { self.buckets.as_ptr().add(hash as usize & mask) }
    }

    #[inline(always)]
    fn insert(&mut self, key: u64, val: u64, hash: u64) -> bool {
        let packed = (key as u32 as u64) | ((val as u32 as u64) << 32);
        let mask = self.buckets.len() - 1;
        let free_vec = Simd::<u64, 8>::splat(self.free_entry);
        let wanted = Simd::<u64, 8>::splat(packed);
        let mut idx = hash as usize & mask;
        loop {
            // SAFETY: `idx <= mask < self.buckets.len()`.
            let bucket = unsafe { self.buckets.get_unchecked_mut(idx) };
            let entries = Simd::from_array(bucket.entries);
            if entries.simd_eq(wanted).any() {
                return false;
            }
            if let Some(slot) = entries.simd_eq(free_vec).first_set() {
                bucket.entries[slot] = packed;
                self.len += 1;
                return true;
            }
            idx = (idx + 1) & mask;
        }
    }

    fn grow(&mut self, tier: Tier, added: usize) -> KernelResult<()> {
        #[inline(always)]
        #[allow(clippy::too_many_arguments)]
        fn flush_rehash_packed64(
            k_batch: &[u64; AHEAD],
            v_batch: &[u64; AHEAD],
            p_batch: &[u64; AHEAD],
            h_batch: &mut [u64; AHEAD],
            n: &mut usize,
            free_entry: u64,
            mask: usize,
            next: &mut [BucketPacked64],
        ) {
            let count = *n;
            if count == 0 {
                return;
            }
            hash_pairs_ahead(k_batch, v_batch, h_batch, count);
            for &h in &h_batch[..count] {
                // SAFETY: `h as usize & mask < next.len()`.
                prefetch_read(unsafe { next.as_ptr().add(h as usize & mask) });
            }
            let free_vec = Simd::<u64, 8>::splat(free_entry);
            for i in 0..count {
                let mut idx = h_batch[i] as usize & mask;
                loop {
                    // SAFETY: `idx <= mask < next.len()`.
                    let b = unsafe { next.get_unchecked_mut(idx) };
                    if let Some(slot) = Simd::from_array(b.entries).simd_eq(free_vec).first_set() {
                        b.entries[slot] = p_batch[i];
                        break;
                    }
                    idx = (idx + 1) & mask;
                }
            }
            *n = 0;
        }

        let target = self
            .len
            .checked_add(added)
            .ok_or_else(KernelError::out_of_memory)?;
        let mut cap = self
            .buckets
            .len()
            .checked_mul(2)
            .ok_or_else(KernelError::out_of_memory)?
            .max(INITIAL_BUCKETS / 2);
        while target >= cap.checked_mul(6).ok_or_else(KernelError::out_of_memory)? {
            cap = cap.checked_mul(2).ok_or_else(KernelError::out_of_memory)?;
        }
        let empty = BucketPacked64 { entries: [self.free_entry; 8] };
        let mut next = AcVec::new_in(self.buckets.allocator().clone());
        next.resize(cap, empty)?;

        struct RehashPacked64Task<'a> {
            old: &'a [BucketPacked64],
            next: &'a mut [BucketPacked64],
            free_entry: u64,
        }
        impl SimdTask for RehashPacked64Task<'_> {
            type Output = ();

            #[inline(always)]
            fn run<I: IsaSimd>(self, _simd: I) {
                let mask = self.next.len() - 1;
                let free_entry = self.free_entry;
                let mut k_batch = [0u64; AHEAD];
                let mut v_batch = [0u64; AHEAD];
                let mut p_batch = [0u64; AHEAD];
                let mut h_batch = [0u64; AHEAD];
                let mut n = 0usize;

                for bucket in self.old.iter() {
                    for &packed in bucket.entries.iter() {
                        if packed != free_entry {
                            k_batch[n] = (packed as u32 as i32 as i64) as u64;
                            v_batch[n] = packed >> 32;
                            p_batch[n] = packed;
                            n += 1;
                            if n == AHEAD {
                                flush_rehash_packed64(
                                    &k_batch,
                                    &v_batch,
                                    &p_batch,
                                    &mut h_batch,
                                    &mut n,
                                    free_entry,
                                    mask,
                                    self.next,
                                );
                            }
                        }
                    }
                }
                flush_rehash_packed64(
                    &k_batch,
                    &v_batch,
                    &p_batch,
                    &mut h_batch,
                    &mut n,
                    free_entry,
                    mask,
                    self.next,
                );
            }
        }
        dispatch(
            tier,
            RehashPacked64Task {
                old: &self.buckets[..],
                next: &mut next[..],
                free_entry: self.free_entry,
            },
        );
        self.buckets = next;
        Ok(())
    }
}

/// Unified L2-hot dedup set dispatching compact 8-byte packed sets (`K32V32`) or 16-byte sets.
enum DedupSet {
    Packed64(DedupSetPacked64),
    Pair64(DedupSet64),
}

impl DedupSet {
    #[inline(always)]
    fn new(pd: PartDistinctSpec, allocator: &QdbAllocator) -> Self {
        let free_val = pd.value_kind.free_val();
        match PairKind::of(pd) {
            PairKind::K32V32 => Self::Packed64(DedupSetPacked64::new(free_val, allocator)),
            _ => Self::Pair64(DedupSet64::new(free_val, allocator)),
        }
    }

    #[inline(always)]
    fn reset(&mut self, expected_entries: usize) -> KernelResult<()> {
        match self {
            Self::Packed64(s) => s.reset(expected_entries),
            Self::Pair64(s) => s.reset(expected_entries),
        }
    }

    #[inline(always)]
    fn is_full(&self, added: usize) -> bool {
        match self {
            Self::Packed64(s) => s.is_full(added),
            Self::Pair64(s) => s.is_full(added),
        }
    }

    fn grow(&mut self, tier: Tier, added: usize) -> KernelResult<()> {
        match self {
            Self::Packed64(s) => s.grow(tier, added),
            Self::Pair64(s) => s.grow(tier, added),
        }
    }

    #[inline(always)]
    fn len(&self) -> usize {
        match self {
            Self::Packed64(s) => s.len,
            Self::Pair64(s) => s.len,
        }
    }

    /// Probes and inserts `count` (`<= AHEAD`) pre-hashed pairs without resizing, collecting both
    /// keys and values of newly inserted pairs and returning how many were new.
    ///
    /// Caller must ensure `!self.is_full(count)` before calling.
    #[inline(always)]
    fn insert_pairs_unchecked(
        &mut self,
        keys: &[u64; AHEAD],
        vals: &[u64; AHEAD],
        hashes: &[u64; AHEAD],
        count: usize,
        out_keys: &mut [u64],
        out_vals: &mut [u64],
    ) -> usize {
        debug_assert!(!self.is_full(count));
        debug_assert!(out_keys.len() >= count && out_vals.len() >= count);
        let mut added = 0usize;
        match self {
            Self::Packed64(set) => {
                for &h in &hashes[..count] {
                    prefetch_read(set.bucket_ptr(h));
                }
                for i in 0..count {
                    if set.insert(keys[i], vals[i], hashes[i]) {
                        out_keys[added] = keys[i];
                        out_vals[added] = vals[i];
                        added += 1;
                    }
                }
            }
            Self::Pair64(set) => {
                for &h in &hashes[..count] {
                    prefetch_read(set.bucket_ptr(h));
                }
                for i in 0..count {
                    if set.insert(keys[i], vals[i], hashes[i]) {
                        out_keys[added] = keys[i];
                        out_vals[added] = vals[i];
                        added += 1;
                    }
                }
            }
        }
        added
    }

    /// Probes and inserts `count` (`<= AHEAD`) pre-hashed pairs without resizing, collecting keys
    /// of newly inserted pairs into `new_keys` and returning how many were new.
    ///
    /// Caller must ensure `!self.is_full(count)` before calling.
    #[inline(always)]
    fn insert_batch_unchecked(
        &mut self,
        keys: &[u64; AHEAD],
        vals: &[u64; AHEAD],
        hashes: &[u64; AHEAD],
        count: usize,
        new_keys: &mut [u64; AHEAD],
    ) -> usize {
        debug_assert!(!self.is_full(count));
        let mut added = 0usize;
        match self {
            Self::Packed64(set) => {
                for &h in &hashes[..count] {
                    prefetch_read(set.bucket_ptr(h));
                }
                for i in 0..count {
                    if set.insert(keys[i], vals[i], hashes[i]) {
                        new_keys[added] = keys[i];
                        added += 1;
                    }
                }
            }
            Self::Pair64(set) => {
                for &h in &hashes[..count] {
                    prefetch_read(set.bucket_ptr(h));
                }
                for i in 0..count {
                    if set.insert(keys[i], vals[i], hashes[i]) {
                        new_keys[added] = keys[i];
                        added += 1;
                    }
                }
            }
        }
        added
    }
}

/// Read-only `group_key -> group_id` index built once from merged `whole` groups when `bits == 0`.
enum KeyToGroup {
    /// Dense integer array (`key - base -> group_id + 1`, with separate sentinel slot for NULL).
    Array {
        base: i64,
        sentinel: i64,
        sentinel_gid: u32,
        slots: AcVec<u32>,
    },
    /// SIMD 4-slot cache-line open-addressing map (`values[s] = group_id + 1`, `0` = empty).
    Hash {
        buckets: AcVec<BucketKV64>,
        mask: usize,
    },
}

impl KeyToGroup {
    /// Builds a read-only `key -> group_id` lookup over `whole` (`whole.rows` distinct groups).
    ///
    /// # Safety
    /// `whole` points to `whole.rows` valid keys of `key_form`.
    pub unsafe fn build(
        whole: GroupRun,
        key_form: KeyForm,
        allocator: &QdbAllocator,
    ) -> KernelResult<Self> {
        let n = whole.rows;
        let sentinel = match key_form {
            KeyForm::Word32 => i32::MIN as i64,
            KeyForm::Word64 | KeyForm::Hash => i64::MIN,
        };
        let mut min_k = i64::MAX;
        let mut max_k = i64::MIN;
        let mut sentinel_gid = u32::MAX;
        for g in 0..n {
            // SAFETY: forwarded to the caller.
            let k = match key_form {
                KeyForm::Word32 => unsafe { u32::read(whole.key(g)) }.word() as i64,
                KeyForm::Word64 | KeyForm::Hash => (unsafe { u64::read(whole.key(g)) }) as i64,
            };
            if k == sentinel {
                sentinel_gid = g as u32;
            } else {
                min_k = min_k.min(k);
                max_k = max_k.max(k);
            }
        }
        let max_array_len = (n.saturating_mul(8)).clamp(4_096, 1 << 20) as u64;
        let span = if min_k <= max_k {
            max_k.wrapping_sub(min_k) as u64
        } else {
            0
        };
        let fits_array = min_k > max_k
            || (span < max_array_len
                && allocator.has_room(((span + 1) as usize).saturating_mul(size_of::<u32>())));
        if fits_array {
            let len = if min_k <= max_k {
                (span + 1) as usize
            } else {
                0
            };
            let mut slots = AcVec::new_in(allocator.clone());
            slots.resize(len, 0u32)?;
            for g in 0..n {
                // SAFETY: forwarded to the caller.
                let k = match key_form {
                    KeyForm::Word32 => unsafe { u32::read(whole.key(g)) }.word() as i64,
                    KeyForm::Word64 | KeyForm::Hash => (unsafe { u64::read(whole.key(g)) }) as i64,
                };
                if k != sentinel {
                    let idx = k.wrapping_sub(min_k) as u64 as usize;
                    slots[idx] = (g as u32) + 1;
                }
            }
            return Ok(Self::Array {
                base: if min_k <= max_k { min_k } else { 0 },
                sentinel,
                sentinel_gid,
                slots,
            });
        }

        let num_buckets = ((n * 4 / 3).div_ceil(4)).next_power_of_two().max(16);
        let mask = num_buckets - 1;
        let mut buckets = AcVec::new_in(allocator.clone());
        buckets.resize(num_buckets, BucketKV64 { keys: [0; 4], values: [0; 4] })?;
        for g in 0..n {
            // SAFETY: forwarded to the caller.
            let k = match key_form {
                KeyForm::Word32 => unsafe { u32::read(whole.key(g)) }.word(),
                KeyForm::Word64 | KeyForm::Hash => unsafe { u64::read(whole.key(g)) },
            };
            let mut idx = hash_word(k) as usize & mask;
            loop {
                let b = &mut buckets[idx];
                if let Some(slot) = b.values.iter().position(|&v| v == 0) {
                    b.keys[slot] = k;
                    b.values[slot] = (g as u64) + 1;
                    break;
                }
                idx = (idx + 1) & mask;
            }
        }
        Ok(Self::Hash { buckets, mask })
    }

    #[inline(always)]
    fn lookup(&self, key: u64) -> Option<usize> {
        match self {
            Self::Array { base, sentinel, sentinel_gid, slots } => {
                let k = key as i64;
                if k == *sentinel {
                    return (*sentinel_gid != u32::MAX).then_some(*sentinel_gid as usize);
                }
                let off = k.wrapping_sub(*base) as u64 as usize;
                let ticket = slots.get(off).copied().unwrap_or(0);
                ticket.checked_sub(1).map(|g| g as usize)
            }
            Self::Hash { buckets, mask } => {
                let wanted = Simd::<u64, 4>::splat(key);
                let zero = Simd::<u64, 4>::splat(0);
                let mut idx = hash_word(key) as usize & *mask;
                loop {
                    // SAFETY: `idx <= *mask < buckets.len()`.
                    let b = unsafe { buckets.get_unchecked(idx) };
                    let vals = Simd::from_array(b.values);
                    let occupied = vals.simd_ne(zero);
                    let hit = Simd::from_array(b.keys).simd_eq(wanted) & occupied;
                    if let Some(slot) = hit.first_set() {
                        return Some((b.values[slot] - 1) as usize);
                    }
                    if (!occupied).any() {
                        return None;
                    }
                    idx = (idx + 1) & *mask;
                }
            }
        }
    }
}

/// Compact SIMD `key -> count` map used per-partition on the `bits > 0` path.
struct KeyCountMap {
    buckets: AcVec<BucketKV64>,
    len: usize,
}

impl KeyCountMap {
    #[inline(always)]
    fn new(allocator: &QdbAllocator) -> Self {
        Self { buckets: AcVec::new_in(allocator.clone()), len: 0 }
    }

    #[inline(always)]
    fn reset(&mut self, expected_keys: usize) -> KernelResult<()> {
        let cap = ((expected_keys * 4 / 3).div_ceil(4))
            .next_power_of_two()
            .max(64);
        let empty = BucketKV64 { keys: [0; 4], values: [0; 4] };
        self.len = 0;
        if self.buckets.len() < cap {
            self.buckets.clear();
            self.buckets.resize(cap, empty)?;
        } else if self.buckets.len() > cap.saturating_mul(4) && self.buckets.len() > 4_096 {
            self.buckets = AcVec::new_in(self.buckets.allocator().clone());
            self.buckets.resize(cap, empty)?;
        } else {
            self.buckets.fill(empty);
        }
        Ok(())
    }

    #[inline(always)]
    fn is_full(&self, added: usize) -> bool {
        self.len.saturating_add(added) >= self.buckets.len().saturating_mul(3)
    }

    /// Increments the count for `key` without resizing.
    /// Caller must ensure `!self.is_full(1)` before calling.
    #[inline(always)]
    fn increment_unchecked(&mut self, key: u64) {
        debug_assert!(!self.is_full(1));
        let mask = self.buckets.len() - 1;
        let wanted = Simd::<u64, 4>::splat(key);
        let zero = Simd::<u64, 4>::splat(0);
        let mut idx = hash_word(key) as usize & mask;
        loop {
            // SAFETY: `idx <= mask < self.buckets.len()`.
            let b = unsafe { self.buckets.get_unchecked_mut(idx) };
            let vals = Simd::from_array(b.values);
            let occupied = vals.simd_ne(zero);
            let hit = Simd::from_array(b.keys).simd_eq(wanted) & occupied;
            if let Some(slot) = hit.first_set() {
                b.values[slot] += 1;
                return;
            }
            if let Some(slot) = (!occupied).first_set() {
                b.keys[slot] = key;
                b.values[slot] = 1;
                self.len += 1;
                return;
            }
            idx = (idx + 1) & mask;
        }
    }

    /// Doubles capacity and rehashes existing entries outside `#[target_feature]` so AVX2/AVX-512
    /// functions never call baseline-SSE `AcVec::resize` helpers.
    fn grow(&mut self, tier: Tier, added: usize) -> KernelResult<()> {
        let target = self
            .len
            .checked_add(added)
            .ok_or_else(KernelError::out_of_memory)?;
        let mut cap = self
            .buckets
            .len()
            .checked_mul(2)
            .ok_or_else(KernelError::out_of_memory)?
            .max(64);
        while target >= cap.checked_mul(3).ok_or_else(KernelError::out_of_memory)? {
            cap = cap.checked_mul(2).ok_or_else(KernelError::out_of_memory)?;
        }
        let empty = BucketKV64 { keys: [0; 4], values: [0; 4] };
        let mut next = AcVec::new_in(self.buckets.allocator().clone());
        next.resize(cap, empty)?;

        struct RehashKVTask<'a> {
            old: &'a [BucketKV64],
            next: &'a mut [BucketKV64],
        }
        impl SimdTask for RehashKVTask<'_> {
            type Output = ();

            #[inline(always)]
            fn run<I: IsaSimd>(self, _simd: I) {
                let mask = self.next.len() - 1;
                let zero = Simd::<u64, 4>::splat(0);
                for b in self.old.iter() {
                    for s in 0..4 {
                        let v = b.values[s];
                        if v != 0 {
                            let k = b.keys[s];
                            let mut idx = hash_word(k) as usize & mask;
                            loop {
                                // SAFETY: `idx <= mask < self.next.len()`.
                                let dst = unsafe { self.next.get_unchecked_mut(idx) };
                                if let Some(slot) =
                                    Simd::from_array(dst.values).simd_eq(zero).first_set()
                                {
                                    dst.keys[slot] = k;
                                    dst.values[slot] = v;
                                    break;
                                }
                                idx = (idx + 1) & mask;
                            }
                        }
                    }
                }
            }
        }
        dispatch(
            tier,
            RehashKVTask { old: &self.buckets[..], next: &mut next[..] },
        );
        self.buckets = next;
        Ok(())
    }

    /// Emits every `(key, count)` pair as a synthetic `(key, spec.empty + Set::of_counted(count))`
    /// row into `out`, partitioned by `group_part` (`hash(key)`).
    fn flush_to_group_spread(
        &self,
        spec: &GroupSpec,
        pd: PartDistinctSpec,
        group_part: Partitioning,
        out: &mut Spread,
    ) -> KernelResult<()> {
        if self.len == 0 {
            return Ok(());
        }
        let row_size = spec.row_size();
        let key_size = spec.key_size();
        let state_size = spec.state_size;
        let empty_ptr = spec.empty.as_ptr() as *const u8;
        let mut keys = [0u64; CHUNK];
        let mut counts = [0u64; CHUNK];
        let mut hashes = [0u64; CHUNK];
        let mut targets = [0u64; CHUNK];
        let mut n = 0usize;

        let flush_chunk = |keys: &[u64; CHUNK],
                           counts: &[u64; CHUNK],
                           hashes: &mut [u64; CHUNK],
                           targets: &mut [u64; CHUNK],
                           n: &mut usize,
                           out: &mut Spread|
         -> KernelResult<()> {
            let len = *n;
            if len == 0 {
                return Ok(());
            }
            for i in 0..len {
                hashes[i] = hash_word(keys[i]);
            }
            let dsts = &mut targets[..len];
            out.place(group_part, hashes, row_size, dsts)?;
            for i in 0..len {
                let row = dsts[i] as *mut u8;
                // SAFETY: `row` has `row_size = key_size + state_size` writable bytes.
                unsafe {
                    match pd.key_form {
                        KeyForm::Word32 => row.cast::<u32>().write_unaligned(keys[i] as u32),
                        KeyForm::Word64 | KeyForm::Hash => {
                            row.cast::<u64>().write_unaligned(keys[i])
                        }
                    }
                    std::ptr::copy_nonoverlapping(empty_ptr, row.add(key_size), state_size);
                    write_counted_set(
                        pd.value_kind,
                        row.add(key_size + pd.state_offset as usize),
                        counts[i] as usize,
                    );
                }
            }
            *n = 0;
            Ok(())
        };

        for b in self.buckets.iter() {
            for s in 0..4 {
                let c = b.values[s];
                if c != 0 {
                    keys[n] = b.keys[s];
                    counts[n] = c;
                    n += 1;
                    if n == CHUNK {
                        flush_chunk(&keys, &counts, &mut hashes, &mut targets, &mut n, out)?;
                    }
                }
            }
        }
        flush_chunk(&keys, &counts, &mut hashes, &mut targets, &mut n, out)
    }
}

/// Reusable per-driver scratch for merging distinct partitions (avoiding repeated dedup-table
/// allocations across the 256 merge tasks).
pub(super) struct PartDistinctScratch {
    dedup: DedupSet,
    key_counts: KeyCountMap,
}

impl Renew for PartDistinctScratch {
    fn renew(&mut self, excess: &mut Excess) {
        match &mut self.dedup {
            DedupSet::Packed64(s) => {
                s.len = 0;
                if excess.takes(s.buckets.capacity() * size_of::<BucketPacked64>()) {
                    s.buckets = AcVec::new_in(s.buckets.allocator().clone());
                }
            }
            DedupSet::Pair64(s) => {
                s.len = 0;
                if excess.takes(s.buckets.capacity() * size_of::<Bucket64>()) {
                    s.buckets = AcVec::new_in(s.buckets.allocator().clone());
                }
            }
        }
        self.key_counts.len = 0;
        if excess.takes(self.key_counts.buckets.capacity() * size_of::<BucketKV64>()) {
            self.key_counts.buckets = AcVec::new_in(self.key_counts.buckets.allocator().clone());
        }
    }
}

impl PartDistinctScratch {
    pub fn new(pd: PartDistinctSpec, allocator: &QdbAllocator) -> Self {
        Self {
            dedup: DedupSet::new(pd, allocator),
            key_counts: KeyCountMap::new(allocator),
        }
    }
}

/// Shared state across the parallel `Step::MergeDistinctDirect` round when `bits == 0`.
pub(super) struct DirectDistinctMerge {
    lookup: KeyToGroup,
    num_groups: usize,
    worker_counts: AcVec<std::sync::Mutex<AcVec<u64>>>,
}

impl DirectDistinctMerge {
    /// Builds shared direct-merge state over the merged `whole` groups.
    ///
    /// # Safety
    /// `whole` points to `whole.rows` valid merged groups of `pd.key_form`.
    pub unsafe fn new(
        whole: GroupRun,
        pd: PartDistinctSpec,
        workers: usize,
        allocator: &QdbAllocator,
    ) -> KernelResult<Self> {
        let lookup = unsafe { KeyToGroup::build(whole, pd.key_form, allocator) }?;
        let worker_count = workers.max(1);
        let mut worker_counts = AcVec::with_capacity_in(worker_count, allocator.clone())?;
        for _ in 0..worker_count {
            worker_counts.push(std::sync::Mutex::new(AcVec::new_in(allocator.clone())))?;
        }
        Ok(Self { lookup, num_groups: whole.rows, worker_counts })
    }

    /// Folds all workers' per-group counts directly into `whole.states` as `Set::of_counted`.
    ///
    /// # Safety
    /// `whole.states` has `self.num_groups` writable group states with `pd.state_offset` valid,
    /// and no parallel worker accesses `self.worker_counts`.
    pub unsafe fn fold_into_whole(
        &mut self,
        whole: GroupRun,
        pd: PartDistinctSpec,
    ) -> KernelResult<()> {
        let mut totals = AcVec::new_in(self.worker_counts.allocator().clone());
        totals.resize(self.num_groups, 0u64)?;
        for slot in self.worker_counts.iter_mut() {
            let counts = slot
                .get_mut()
                .map_err(|_| KernelError::invalid("distinct worker counts poisoned"))?;
            if counts.len() == self.num_groups {
                for (dst, &src) in totals.iter_mut().zip(counts.iter()) {
                    *dst += src;
                }
            }
        }
        for (g, &total) in totals.iter().enumerate() {
            let state_ptr = (whole.state(g) + pd.state_offset) as *mut u8;
            // SAFETY: forwarded to the caller.
            unsafe { write_counted_set(pd.value_kind, state_ptr, total as usize) };
        }
        Ok(())
    }
}

/// Counts sink used by [`dedup_run_simd`].
enum CountSink<'a> {
    Direct {
        lookup: &'a KeyToGroup,
        counts: &'a mut [u64],
    },
    Map(&'a mut KeyCountMap),
}

impl CountSink<'_> {
    #[inline(always)]
    fn needs_grow(&self, max_added: usize) -> bool {
        match self {
            Self::Direct { .. } => false,
            Self::Map(map) => map.is_full(max_added),
        }
    }

    #[inline(always)]
    fn add_keys_unchecked(&mut self, keys: &[u64]) {
        match self {
            Self::Direct { lookup, counts } => {
                for &k in keys {
                    if let Some(gid) = lookup.lookup(k) {
                        // SAFETY: `gid < counts.len()` by `KeyToGroup::build` construction.
                        unsafe { *counts.get_unchecked_mut(gid) += 1 };
                    }
                }
            }
            Self::Map(map) => {
                for &k in keys {
                    map.increment_unchecked(k);
                }
            }
        }
    }
}

enum DedupRunProgress {
    Done,
    GrowDedup { next_offset: usize, needed: usize },
    GrowKeyCounts { next_offset: usize, needed: usize },
}

/// Deduplicates all `(key, val)` pairs in `run` using 8-wide SIMD hashing, 32-ahead bucket
/// prefetching, and SIMD bucket probing. Resizing happens outside `#[target_feature]` so the
/// AVX2/AVX-512 loop stays allocation-free and never calls baseline-SSE `AcVec::resize` helpers.
fn dedup_run_simd(
    tier: Tier,
    pair_kind: PairKind,
    run: RowRun,
    dedup: &mut DedupSet,
    sink: &mut CountSink<'_>,
) -> KernelResult<()> {
    struct DedupRunTask<'a, 'b> {
        pair_kind: PairKind,
        run: RowRun,
        offset: usize,
        dedup: &'a mut DedupSet,
        sink: &'a mut CountSink<'b>,
    }

    impl SimdTask for DedupRunTask<'_, '_> {
        type Output = DedupRunProgress;

        #[inline(always)]
        fn run<S: IsaSimd>(self, _simd: S) -> DedupRunProgress {
            let Self { pair_kind, run, mut offset, dedup, sink } = self;
            let stride = pair_kind.stride();
            let mut keys = [0u64; AHEAD];
            let mut vals = [0u64; AHEAD];
            let mut hashes = [0u64; AHEAD];
            let mut new_keys = [0u64; AHEAD];
            while offset < run.rows {
                let count = AHEAD.min(run.rows - offset);
                if dedup.is_full(count) {
                    return DedupRunProgress::GrowDedup { next_offset: offset, needed: count };
                }
                if sink.needs_grow(count) {
                    return DedupRunProgress::GrowKeyCounts { next_offset: offset, needed: count };
                }
                let base = run.start as u64 + (offset * stride) as u64;
                for i in 0..count {
                    // SAFETY: `base + i * stride` lies inside `run`.
                    let (k, v) = unsafe { pair_kind.read(base + (i * stride) as u64) };
                    keys[i] = k;
                    vals[i] = v;
                }
                hash_pairs_ahead(&keys, &vals, &mut hashes, count);
                let added =
                    dedup.insert_batch_unchecked(&keys, &vals, &hashes, count, &mut new_keys);
                if added > 0 {
                    sink.add_keys_unchecked(&new_keys[..added]);
                }
                offset += count;
            }
            DedupRunProgress::Done
        }
    }

    let mut offset = 0usize;
    loop {
        match dispatch(tier, DedupRunTask { pair_kind, run, offset, dedup, sink }) {
            DedupRunProgress::Done => return Ok(()),
            DedupRunProgress::GrowDedup { next_offset, needed } => {
                dedup.grow(tier, needed)?;
                offset = next_offset;
            }
            DedupRunProgress::GrowKeyCounts { next_offset, needed } => {
                if let CountSink::Map(map) = sink {
                    map.grow(tier, needed)?;
                }
                offset = next_offset;
            }
        }
    }
}

/// Compacts one partition of `source` in place by deduplicating its `(group_key, distinct_val)`
/// pairs through `dedup` and replacing the partition with a freshly packed [`RowBuffer`] of unique
/// pairs. Returns `(input_rows, unique_rows)`.
pub(super) fn compact_partition(
    pd: PartDistinctSpec,
    source: &mut PartDistinctSource,
    partition: usize,
    tier: Tier,
    scratch: &mut PartDistinctScratch,
    allocator: &QdbAllocator,
) -> KernelResult<(usize, usize)> {
    let dedup = &mut scratch.dedup;
    const EMIT_CAP: usize = 512;

    enum CompactRunProgress {
        Done {
            emitted: usize,
        },
        Flush {
            next_offset: usize,
            emitted: usize,
        },
        GrowDedup {
            next_offset: usize,
            needed: usize,
            emitted: usize,
        },
    }

    struct CompactRunTask<'a> {
        pair_kind: PairKind,
        run: RowRun,
        offset: usize,
        dedup: &'a mut DedupSet,
        out_keys: &'a mut [u64; EMIT_CAP],
        out_vals: &'a mut [u64; EMIT_CAP],
    }

    impl SimdTask for CompactRunTask<'_> {
        type Output = CompactRunProgress;

        #[inline(always)]
        fn run<S: IsaSimd>(self, _simd: S) -> CompactRunProgress {
            let Self {
                pair_kind,
                run,
                mut offset,
                dedup,
                out_keys,
                out_vals,
            } = self;
            let stride = pair_kind.stride();
            let mut keys = [0u64; AHEAD];
            let mut vals = [0u64; AHEAD];
            let mut hashes = [0u64; AHEAD];
            let mut emitted = 0usize;
            while offset < run.rows {
                let count = AHEAD.min(run.rows - offset);
                if emitted + count > EMIT_CAP {
                    return CompactRunProgress::Flush { next_offset: offset, emitted };
                }
                if dedup.is_full(count) {
                    return CompactRunProgress::GrowDedup {
                        next_offset: offset,
                        needed: count,
                        emitted,
                    };
                }
                let base = run.start as u64 + (offset * stride) as u64;
                for i in 0..count {
                    // SAFETY: `base + i * stride` lies inside `run`.
                    let (k, v) = unsafe { pair_kind.read(base + (i * stride) as u64) };
                    keys[i] = k;
                    vals[i] = v;
                }
                hash_pairs_ahead(&keys, &vals, &mut hashes, count);
                let added = dedup.insert_pairs_unchecked(
                    &keys,
                    &vals,
                    &hashes,
                    count,
                    &mut out_keys[emitted..],
                    &mut out_vals[emitted..],
                );
                emitted += added;
                offset += count;
            }
            CompactRunProgress::Done { emitted }
        }
    }

    let pair_kind = PairKind::of(pd);
    let stride = pair_kind.stride();
    let mut buffers = AcVec::new_in(allocator.clone());
    let input_rows = source.take_partition(partition, stride, &mut buffers)?;
    if input_rows == 0 {
        return Ok((0, 0));
    }
    let mut runs = AcVec::new_in(allocator.clone());
    for buf in buffers.iter_mut() {
        buf.runs(stride, &mut runs)?;
    }
    dedup.reset(input_rows.min(16_384))?;
    let mut out = RowBuffer::new(allocator);
    let mut out_keys = [0u64; EMIT_CAP];
    let mut out_vals = [0u64; EMIT_CAP];

    let emit_pairs =
        |out: &mut RowBuffer, keys: &[u64], vals: &[u64], count: usize| -> KernelResult<()> {
            for i in 0..count {
                let dst = out.add_nonzero(stride)? as u64;
                // SAFETY: `dst` points to `stride` writable bytes allocated by `out.add_nonzero`.
                unsafe { pair_kind.write(dst, keys[i], vals[i]) };
            }
            Ok(())
        };

    for run in runs.iter().copied() {
        let mut offset = 0usize;
        loop {
            match dispatch(
                tier,
                CompactRunTask {
                    pair_kind,
                    run,
                    offset,
                    dedup,
                    out_keys: &mut out_keys,
                    out_vals: &mut out_vals,
                },
            ) {
                CompactRunProgress::Done { emitted } => {
                    if emitted > 0 {
                        emit_pairs(&mut out, &out_keys, &out_vals, emitted)?;
                    }
                    break;
                }
                CompactRunProgress::Flush { next_offset, emitted } => {
                    if emitted > 0 {
                        emit_pairs(&mut out, &out_keys, &out_vals, emitted)?;
                    }
                    offset = next_offset;
                }
                CompactRunProgress::GrowDedup { next_offset, needed, emitted } => {
                    if emitted > 0 {
                        emit_pairs(&mut out, &out_keys, &out_vals, emitted)?;
                    }
                    dedup.grow(tier, needed)?;
                    offset = next_offset;
                }
            }
        }
    }

    let unique_rows = dedup.len();
    // Free old bloated partition buffers before storing the compacted buffer.
    drop(runs);
    drop(buffers);
    source
        .spread
        .put_part(source.partitioning, partition, out, unique_rows)?;
    Ok((input_rows, unique_rows))
}

/// Probes up to `RESPLIT_PROBE_ROWS` across `buffers` to estimate cardinality inside a large
/// partition before choosing direct dedup vs L2-hot sub-partitioning.
fn probe_partition_unique(
    tier: Tier,
    pair_kind: PairKind,
    buffers: &mut [RowBuffer],
    dedup: &mut DedupSet,
    runs: &mut AcVec<RowRun>,
) -> KernelResult<usize> {
    struct ProbeRunTask<'a> {
        pair_kind: PairKind,
        run: RowRun,
        limit: usize,
        dedup: &'a mut DedupSet,
    }

    impl SimdTask for ProbeRunTask<'_> {
        type Output = usize;

        #[inline(always)]
        fn run<S: IsaSimd>(self, _simd: S) -> usize {
            let Self { pair_kind, run, limit, dedup } = self;
            let stride = pair_kind.stride();
            let mut keys = [0u64; AHEAD];
            let mut vals = [0u64; AHEAD];
            let mut hashes = [0u64; AHEAD];
            let mut new_keys = [0u64; AHEAD];
            let mut offset = 0usize;
            while offset < run.rows && offset < limit {
                let count = AHEAD.min(run.rows - offset).min(limit - offset);
                let base = run.start as u64 + (offset * stride) as u64;
                for i in 0..count {
                    // SAFETY: `base + i * stride` lies inside `run`.
                    let (k, v) = unsafe { pair_kind.read(base + (i * stride) as u64) };
                    keys[i] = k;
                    vals[i] = v;
                }
                hash_pairs_ahead(&keys, &vals, &mut hashes, count);
                let _ = dedup.insert_batch_unchecked(&keys, &vals, &hashes, count, &mut new_keys);
                offset += count;
            }
            offset
        }
    }

    dedup.reset(RESPLIT_PROBE_ROWS + AHEAD)?;
    assert!(!dedup.is_full(RESPLIT_PROBE_ROWS));
    let stride = pair_kind.stride();
    let mut seen = 0usize;
    for buffer in buffers.iter_mut() {
        if seen >= RESPLIT_PROBE_ROWS {
            break;
        }
        runs.clear();
        buffer.runs(stride, runs)?;
        for run in runs.iter() {
            if seen >= RESPLIT_PROBE_ROWS {
                break;
            }
            let limit = RESPLIT_PROBE_ROWS - seen;
            seen += dispatch(tier, ProbeRunTask { pair_kind, run: *run, limit, dedup });
        }
    }
    Ok(dedup.len())
}

/// Sub-partitions `buffers` by the next `sub.bits` hash bits into L2-hot sub-buffers using
/// 8-wide SIMD hashing, freeing each input `RowBuffer` as it is consumed.
fn resplit_buffers_simd(
    tier: Tier,
    pair_kind: PairKind,
    sub: Partitioning,
    buffers: &mut AcVec<RowBuffer>,
    sub_spread: &mut Spread,
    runs: &mut AcVec<RowRun>,
) -> KernelResult<()> {
    struct HashChunkTask<'a> {
        pair_kind: PairKind,
        base: u64,
        count: usize,
        keys: &'a mut [u64; CHUNK],
        vals: &'a mut [u64; CHUNK],
        hashes: &'a mut [u64; CHUNK],
    }

    impl SimdTask for HashChunkTask<'_> {
        type Output = ();

        #[inline(always)]
        fn run<S: IsaSimd>(self, _simd: S) {
            let Self { pair_kind, base, count, keys, vals, hashes } = self;
            let stride = pair_kind.stride();
            for i in 0..count {
                // SAFETY: `base + i * stride` lies inside the caller's validated `RowRun`.
                let (k, v) = unsafe { pair_kind.read(base + (i * stride) as u64) };
                keys[i] = k;
                vals[i] = v;
            }
            hash_pairs_chunk(keys, vals, hashes, count);
        }
    }

    let stride = pair_kind.stride();
    let mut keys = [0u64; CHUNK];
    let mut vals = [0u64; CHUNK];
    let mut hashes = [0u64; CHUNK];
    let mut targets = [0u64; CHUNK];
    while let Some(mut buffer) = pop(buffers) {
        runs.clear();
        buffer.runs(stride, runs)?;
        for run in runs.iter() {
            let mut off = 0usize;
            while off < run.rows {
                let count = CHUNK.min(run.rows - off);
                let base = run.start as u64 + (off * stride) as u64;
                dispatch(
                    tier,
                    HashChunkTask {
                        pair_kind,
                        base,
                        count,
                        keys: &mut keys,
                        vals: &mut vals,
                        hashes: &mut hashes,
                    },
                );
                let dsts = &mut targets[..count];
                sub_spread.place(sub, &hashes, stride, dsts)?;
                for i in 0..count {
                    // SAFETY: `dsts[i]` points to `stride` writable bytes.
                    unsafe { pair_kind.write(dsts[i], keys[i], vals[i]) };
                }
                off += count;
            }
        }
    }
    Ok(())
}

/// Shared per-worker output spreads across the parallel `Step::MergeDistinctToSpread` round
/// when `bits > 0`. Sharing at most `workers` spreads avoids 256x256 slab amplification and
/// bounds the number of distinct-count buffers merged per group partition.
pub(super) struct SpreadDistinctMerge {
    group_part: Partitioning,
    worker_spreads: AcVec<std::sync::Mutex<Option<Spread>>>,
}

impl SpreadDistinctMerge {
    pub fn new(
        group_part: Partitioning,
        workers: usize,
        allocator: &QdbAllocator,
    ) -> KernelResult<Self> {
        let worker_count = workers.max(1);
        let mut worker_spreads = AcVec::with_capacity_in(worker_count, allocator.clone())?;
        for _ in 0..worker_count {
            worker_spreads.push(std::sync::Mutex::new(None))?;
        }
        Ok(Self { group_part, worker_spreads })
    }

    /// Moves every non-empty worker [`Spread`] into `into` after all parallel distinct tasks end.
    pub fn drain_spreads(&mut self, into: &mut AcVec<Spread>) -> KernelResult<()> {
        for slot in self.worker_spreads.iter_mut() {
            let spread = slot
                .get_mut()
                .map_err(|_| KernelError::invalid("distinct worker spreads poisoned"))?;
            if let Some(spread) = spread.take().filter(|s| s.rows() > 0) {
                into.push(spread)?;
            }
        }
        Ok(())
    }
}

/// Shared output target for a parallel distinct-partition merge round (`bits == 0` vs `bits > 0`).
pub(super) enum DistinctMergeTarget {
    Direct(Box<DirectDistinctMerge, QdbAllocator>),
    Spread(Box<SpreadDistinctMerge, QdbAllocator>),
}

/// Resumable state for one parallel distinct-partition merge task (`Direct` or `ToSpread`).
pub(super) struct ActiveDistinctTask {
    buffers: AcVec<RowBuffer>,
    sub: Option<(Partitioning, Spread, usize)>,
    sub_buffers: AcVec<RowBuffer>,
    runs: AcVec<RowRun>,
    initialized: bool,
    dedup: Option<DedupSet>,
    key_counts: Option<KeyCountMap>,
}

// SAFETY: `ActiveDistinctTask` owns all its buffers and scratch exclusively; `runs` is cleared
// before yielding across steps.
unsafe impl Send for ActiveDistinctTask {}

impl ActiveDistinctTask {
    pub fn new(buffers: AcVec<RowBuffer>, allocator: &QdbAllocator) -> Self {
        Self {
            buffers,
            sub: None,
            sub_buffers: AcVec::new_in(allocator.clone()),
            runs: AcVec::new_in(allocator.clone()),
            initialized: false,
            dedup: None,
            key_counts: None,
        }
    }
}

/// Outcome of one bounded cooperative step of [`step_distinct_task`].
pub(super) enum DistinctStepOutcome {
    NotDone,
    Done,
}

/// Advances one distinct-partition merge task by up to [`MERGE_DISTINCT_STEP_ROWS`] rows,
/// dispatching chunk hashing, dedup probing, and rehashing via `dispatch(tier, ...)` while
/// keeping allocations, spread placement, and locking outside `#[target_feature]`.
#[allow(clippy::too_many_arguments)]
pub(super) fn step_distinct_task(
    task: &mut ActiveDistinctTask,
    spec: &GroupSpec,
    pd: PartDistinctSpec,
    distinct_part: Partitioning,
    target: &DistinctMergeTarget,
    scratch: &mut Option<Box<PartDistinctScratch, QdbAllocator>>,
    worker_id: usize,
    tier: Tier,
    allocator: &QdbAllocator,
) -> KernelResult<DistinctStepOutcome> {
    let direct = match target {
        DistinctMergeTarget::Direct(d) => Some(d.as_ref()),
        DistinctMergeTarget::Spread(_) => None,
    };
    let pair_kind = PairKind::of(pd);
    let stride = pair_kind.stride();

    // Check out reusable scratch on first step.
    if !task.initialized {
        let total_rows: usize = task.buffers.iter().map(|b| b.count(stride)).sum();
        if total_rows == 0 {
            task.initialized = true;
            return Ok(DistinctStepOutcome::Done);
        }
        let mut dedup = match scratch.as_mut() {
            Some(s) => std::mem::replace(&mut s.dedup, DedupSet::new(pd, allocator)),
            None => DedupSet::new(pd, allocator),
        };
        let mut key_counts = if direct.is_none() {
            let mut kc = match scratch.as_mut() {
                Some(s) => std::mem::replace(&mut s.key_counts, KeyCountMap::new(allocator)),
                None => KeyCountMap::new(allocator),
            };
            kc.reset(total_rows.min(16_384))?;
            Some(kc)
        } else {
            None
        };

        let next_prior = distinct_part.prior_bits + distinct_part.bits;
        let mut chosen_sub: Option<(Partitioning, Spread)> = None;
        if total_rows > RESPLIT_MIN_ROWS && next_prior + 3 <= 60 {
            let probe_unique = probe_partition_unique(
                tier,
                pair_kind,
                &mut task.buffers,
                &mut dedup,
                &mut task.runs,
            )?;
            if probe_unique > RESPLIT_PROBE_MIN_UNIQUE {
                let sub_bits = (total_rows / 16_384)
                    .next_power_of_two()
                    .trailing_zeros()
                    .clamp(3, 5)
                    .min(60 - next_prior);
                let needed = total_rows
                    .saturating_mul(stride)
                    .saturating_add((1usize << sub_bits) * 4_096);
                if allocator.has_room(needed) {
                    let sub = Partitioning { prior_bits: next_prior, bits: sub_bits };
                    let mut sub_spread = Spread::of_partitions(sub, allocator)?;
                    resplit_buffers_simd(
                        tier,
                        pair_kind,
                        sub,
                        &mut task.buffers,
                        &mut sub_spread,
                        &mut task.runs,
                    )?;
                    chosen_sub = Some((sub, sub_spread));
                }
            }
        }
        if let Some((sub, sub_spread)) = chosen_sub {
            task.sub = Some((sub, sub_spread, 0));
        } else {
            dedup.reset(total_rows.min(65_536))?;
        }
        task.dedup = Some(dedup);
        task.key_counts = key_counts.take();
        task.initialized = true;
    }

    let mut step_rows = 0usize;
    if let Some((sub, sub_spread, sub_idx)) = task.sub.as_mut() {
        let sub = *sub;
        let dedup = task
            .dedup
            .as_mut()
            .ok_or_else(|| KernelError::invalid("missing distinct dedup set"))?;
        while *sub_idx < sub.count() {
            task.sub_buffers.clear();
            let sub_rows = sub_spread.take(sub, *sub_idx, stride, &mut task.sub_buffers)?;
            *sub_idx += 1;
            if sub_rows == 0 {
                continue;
            }
            dedup.reset(sub_rows.min(65_536))?;
            if let Some(direct) = direct {
                let slot = worker_id % direct.worker_counts.len();
                let mut guard = direct.worker_counts[slot]
                    .lock()
                    .map_err(|_| KernelError::invalid("distinct worker counts poisoned"))?;
                if guard.len() != direct.num_groups {
                    guard.resize(direct.num_groups, 0u64)?;
                }
                let mut sink = CountSink::Direct { lookup: &direct.lookup, counts: &mut guard[..] };
                while let Some(mut buf) = pop(&mut task.sub_buffers) {
                    task.runs.clear();
                    buf.runs(stride, &mut task.runs)?;
                    for run in task.runs.iter() {
                        dedup_run_simd(tier, pair_kind, *run, dedup, &mut sink)?;
                    }
                }
            } else {
                let kc = task
                    .key_counts
                    .as_mut()
                    .ok_or_else(|| KernelError::invalid("missing key count map"))?;
                let mut sink = CountSink::Map(kc);
                while let Some(mut buf) = pop(&mut task.sub_buffers) {
                    task.runs.clear();
                    buf.runs(stride, &mut task.runs)?;
                    for run in task.runs.iter() {
                        dedup_run_simd(tier, pair_kind, *run, dedup, &mut sink)?;
                    }
                }
            }
            step_rows += sub_rows;
            if *sub_idx < sub.count() && step_rows >= MERGE_DISTINCT_STEP_ROWS {
                task.runs.clear();
                return Ok(DistinctStepOutcome::NotDone);
            }
        }
        task.sub = None;
    } else {
        let dedup = task
            .dedup
            .as_mut()
            .ok_or_else(|| KernelError::invalid("missing distinct dedup set"))?;
        if let Some(direct) = direct {
            let slot = worker_id % direct.worker_counts.len();
            let mut guard = direct.worker_counts[slot]
                .lock()
                .map_err(|_| KernelError::invalid("distinct worker counts poisoned"))?;
            if guard.len() != direct.num_groups {
                guard.resize(direct.num_groups, 0u64)?;
            }
            let mut sink = CountSink::Direct { lookup: &direct.lookup, counts: &mut guard[..] };
            while let Some(mut buf) = pop(&mut task.buffers) {
                task.runs.clear();
                buf.runs(stride, &mut task.runs)?;
                for run in task.runs.iter() {
                    dedup_run_simd(tier, pair_kind, *run, dedup, &mut sink)?;
                    step_rows += run.rows;
                }
                if !task.buffers.is_empty() && step_rows >= MERGE_DISTINCT_STEP_ROWS {
                    task.runs.clear();
                    return Ok(DistinctStepOutcome::NotDone);
                }
            }
        } else {
            let kc = task
                .key_counts
                .as_mut()
                .ok_or_else(|| KernelError::invalid("missing key count map"))?;
            let mut sink = CountSink::Map(kc);
            while let Some(mut buf) = pop(&mut task.buffers) {
                task.runs.clear();
                buf.runs(stride, &mut task.runs)?;
                for run in task.runs.iter() {
                    dedup_run_simd(tier, pair_kind, *run, dedup, &mut sink)?;
                    step_rows += run.rows;
                }
                if !task.buffers.is_empty() && step_rows >= MERGE_DISTINCT_STEP_ROWS {
                    task.runs.clear();
                    return Ok(DistinctStepOutcome::NotDone);
                }
            }
        }
    }

    task.runs.clear();
    if let DistinctMergeTarget::Spread(spread_merge) = target {
        if let Some(kc) = task.key_counts.as_ref().filter(|kc| kc.len > 0) {
            let slot = worker_id % spread_merge.worker_spreads.len();
            let mut guard = spread_merge.worker_spreads[slot]
                .lock()
                .map_err(|_| KernelError::invalid("distinct worker spreads poisoned"))?;
            let spread = match guard.as_mut() {
                Some(s) => s,
                None => guard.insert(Spread::of_partitions(spread_merge.group_part, allocator)?),
            };
            kc.flush_to_group_spread(spec, pd, spread_merge.group_part, spread)?;
        }
    }
    let target_scratch = match scratch.as_mut() {
        Some(s) => s,
        None => scratch.insert(Box::try_new_in(
            PartDistinctScratch::new(pd, allocator),
            allocator.clone(),
        )?),
    };
    if let Some(dedup) = task.dedup.take() {
        target_scratch.dedup = dedup;
    }
    if let Some(kc) = task.key_counts.take() {
        target_scratch.key_counts = kc;
    }
    Ok(DistinctStepOutcome::Done)
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::allocator::TestAllocatorState;
    use crate::kernel::simd::{Isa, Tier};

    #[test]
    fn simd_pair_hash_matches_scalar_across_all_tiers() {
        let mut keys = [0u64; CHUNK];
        let mut vals = [0u64; CHUNK];
        for i in 0..CHUNK {
            keys[i] = (i as u64).wrapping_mul(0x9E37_79B9_7F4A_7C15) ^ (i as u64);
            vals[i] = ((i as i64) - 128) as u64 ^ 0xDEAD_BEEF_CAFE_BABE;
        }
        struct CheckHash<'a> {
            keys: &'a [u64; CHUNK],
            vals: &'a [u64; CHUNK],
        }
        impl SimdTask for CheckHash<'_> {
            type Output = [u64; CHUNK];

            #[inline(always)]
            fn run<S: IsaSimd>(self, _simd: S) -> [u64; CHUNK] {
                let mut hashes = [0u64; CHUNK];
                hash_pairs_chunk(self.keys, self.vals, &mut hashes, CHUNK);
                hashes
            }
        }
        let expected: [u64; CHUNK] = std::array::from_fn(|i| hash_pair_scalar(keys[i], vals[i]));
        for &isa in Isa::ALL {
            if let Ok(tier) = Tier::new(isa) {
                let got = dispatch(tier, CheckHash { keys: &keys, vals: &vals });
                assert_eq!(got, expected, "pair hash mismatch on tier {tier:?}");
            }
        }
    }

    #[test]
    fn dedup_sets_and_key_count_map_handle_growth_and_null_keys() {
        let tas = TestAllocatorState::new();
        let alloc = tas.allocator();
        let tier = Tier::detect();
        {
            let mut set64 = DedupSet64::new(i64::MIN as u64, &alloc);
            set64.reset(16).unwrap();
            let mut inserted = 0usize;
            for g in [0u64, 229, i32::MIN as i64 as u64, i64::MIN as u64, u64::MAX] {
                for v in 0..400i64 {
                    if set64.is_full(1) {
                        set64.grow(tier, 1).unwrap();
                    }
                    let h = hash_pair_scalar(g, v as u64);
                    assert!(set64.insert(g, v as u64, h));
                    assert!(!set64.insert(g, v as u64, h));
                    inserted += 1;
                }
            }
            assert_eq!(set64.len, inserted);

            let mut set32 = DedupSetPacked64::new(i32::MIN as u32 as u64, &alloc);
            set32.reset(16).unwrap();
            let mut inserted32 = 0usize;
            for g in [0u64, 229, i32::MIN as i64 as u64] {
                for v in -200..200i32 {
                    if set32.is_full(1) {
                        set32.grow(tier, 1).unwrap();
                    }
                    let val = v as u32 as u64;
                    let h = hash_pair_scalar(g, val);
                    assert!(set32.insert(g, val, h));
                    assert!(!set32.insert(g, val, h));
                    inserted32 += 1;
                }
            }
            assert_eq!(set32.len, inserted32);

            let mut kv = KeyCountMap::new(&alloc);
            kv.reset(8).unwrap();
            let test_keys = [
                0u64,
                1,
                229,
                i32::MIN as i64 as u64,
                i64::MIN as u64,
                u64::MAX,
            ];
            for &k in &test_keys {
                for _ in 0..7 {
                    if kv.is_full(1) {
                        kv.grow(tier, 1).unwrap();
                    }
                    kv.increment_unchecked(k);
                }
            }
            for i in 1_000..1_500u64 {
                if kv.is_full(1) {
                    kv.grow(tier, 1).unwrap();
                }
                kv.increment_unchecked(i);
            }
            assert_eq!(kv.len, test_keys.len() + 500);

            // Verify `dedup_run_simd` resumes cleanly across multiple mid-run `GrowDedup`
            // and `GrowKeyCounts` yields for both `Pair64` and `Packed64` sets.
            for (pd, pair_kind) in [
                (
                    PartDistinctSpec {
                        agg_index: 0,
                        input_index: 1,
                        condition_index: None,
                        state_offset: 0,
                        value_kind: DistinctValueKind::I64,
                        key_form: KeyForm::Word64,
                        pair_stride: 16,
                    },
                    PairKind::K64V64,
                ),
                (
                    PartDistinctSpec {
                        agg_index: 0,
                        input_index: 1,
                        condition_index: None,
                        state_offset: 0,
                        value_kind: DistinctValueKind::I32,
                        key_form: KeyForm::Word32,
                        pair_stride: 8,
                    },
                    PairKind::K32V32,
                ),
            ] {
                let stride = pair_kind.stride();
                let num_keys = 400usize;
                let vals_per_key = 5usize;
                let total_rows = num_keys * vals_per_key * 2;
                let mut raw = vec![0u8; total_rows * stride];
                let mut idx = 0usize;
                for _dup in 0..2 {
                    for k in 0..num_keys {
                        for v in 0..vals_per_key {
                            let key = (k as i32 - 200) as i64 as u64;
                            let val = v as u64;
                            let dst = raw.as_mut_ptr() as u64 + (idx * stride) as u64;
                            // SAFETY: `dst` points to `stride` writable bytes inside `raw`.
                            unsafe { pair_kind.write(dst, key, val) };
                            idx += 1;
                        }
                    }
                }
                let run = RowRun { start: raw.as_ptr(), rows: total_rows };
                let mut dedup = DedupSet::new(pd, &alloc);
                dedup.reset(16).unwrap();
                let mut map = KeyCountMap::new(&alloc);
                map.reset(8).unwrap();
                let mut sink = CountSink::Map(&mut map);
                dedup_run_simd(tier, pair_kind, run, &mut dedup, &mut sink).unwrap();
                assert_eq!(dedup.len(), num_keys * vals_per_key);
                assert_eq!(map.len, num_keys);
                let mut total_counted = 0u64;
                for b in map.buckets.iter() {
                    for &c in b.values.iter() {
                        if c != 0 {
                            assert_eq!(c, vals_per_key as u64);
                            total_counted += c;
                        }
                    }
                }
                assert_eq!(total_counted, (num_keys * vals_per_key) as u64);
            }
        }
        assert_eq!(tas.rss_mem_used(), 0);
    }

    fn write_pairs_into_buffers(
        pair_kind: PairKind,
        pairs: &[(u64, u64)],
        split_at: usize,
        alloc: &QdbAllocator,
    ) -> AcVec<RowBuffer> {
        let stride = pair_kind.stride();
        let single = Partitioning { prior_bits: 0, bits: 0 };
        let mut buffers = AcVec::new_in(alloc.clone());
        let slices = if split_at > 0 && split_at < pairs.len() {
            vec![&pairs[..split_at], &pairs[split_at..]]
        } else {
            vec![pairs]
        };
        let hashes = [0u64; CHUNK];
        let mut targets = [0u64; CHUNK];
        for slice in slices {
            let mut spread = Spread::of_partitions(single, alloc).unwrap();
            for chunk in slice.chunks(CHUNK) {
                let dsts = &mut targets[..chunk.len()];
                spread.place(single, &hashes, stride, dsts).unwrap();
                for (i, &(k, v)) in chunk.iter().enumerate() {
                    // SAFETY: `dsts[i]` points to `stride` writable bytes from `Spread::place`.
                    unsafe { pair_kind.write(dsts[i], k, v) };
                }
            }
            spread.take(single, 0, stride, &mut buffers).unwrap();
        }
        buffers
    }

    #[test]
    fn dedup_run_simd_edge_cases_direct_oom_and_all_tiers() {
        let pd64 = PartDistinctSpec {
            agg_index: 0,
            input_index: 1,
            condition_index: None,
            state_offset: 0,
            value_kind: DistinctValueKind::I64,
            key_form: KeyForm::Word64,
            pair_stride: 16,
        };
        let pd32 = PartDistinctSpec {
            agg_index: 0,
            input_index: 1,
            condition_index: None,
            state_offset: 0,
            value_kind: DistinctValueKind::I32,
            key_form: KeyForm::Word32,
            pair_stride: 8,
        };

        // 1. All supported SIMD tiers: non-AHEAD/non-8 tails, simultaneous GrowDedup +
        //    GrowKeyCounts at the same offset (starting uninitialized at buckets.len() == 0
        //    and crossing cap*3 = 768 together), and CountSink::Direct across GrowDedup.
        for &isa in Isa::ALL {
            let Ok(tier) = Tier::new(isa) else {
                continue;
            };
            let tas = TestAllocatorState::new();
            let alloc = tas.allocator();
            {
                for (pd, pair_kind) in [(pd64, PairKind::K64V64), (pd32, PairKind::K32V32)] {
                    let stride = pair_kind.stride();
                    // 1,013 unique (key, val) pairs (not divisible by AHEAD=32 or 8),
                    // with vals_per_key = 1 so DedupSet64 and KeyCountMap hit cap*3 = 768
                    // at the exact same offset, followed by 37 duplicate pairs.
                    let unique_rows = 1_013usize;
                    let total_rows = unique_rows + 37;
                    let mut raw = vec![0u8; total_rows * stride];
                    for i in 0..total_rows {
                        let base_i = if i < unique_rows { i } else { i - unique_rows };
                        let key = (base_i as i32 - 500) as i64 as u64;
                        let val = (base_i as i32 + 1) as u32 as u64;
                        let dst = raw.as_mut_ptr() as u64 + (i * stride) as u64;
                        // SAFETY: `dst` points to `stride` writable bytes inside `raw`.
                        unsafe { pair_kind.write(dst, key, val) };
                    }
                    let run = RowRun { start: raw.as_ptr(), rows: total_rows };

                    // Map sink starting from buckets.len() == 0 (triggers both GrowDedup and
                    // GrowKeyCounts at offset 0 AND again together at offset 768).
                    let mut dedup = DedupSet::new(pd, &alloc);
                    let mut map = KeyCountMap::new(&alloc);
                    let mut sink = CountSink::Map(&mut map);
                    dedup_run_simd(tier, pair_kind, run, &mut dedup, &mut sink).unwrap();
                    assert_eq!(dedup.len(), unique_rows);
                    assert_eq!(map.len, unique_rows);
                    let mut total_count = 0u64;
                    for b in map.buckets.iter() {
                        for &c in b.values.iter() {
                            if c != 0 {
                                assert_eq!(c, 1);
                                total_count += c;
                            }
                        }
                    }
                    assert_eq!(total_count, unique_rows as u64);

                    // Direct sink starting from buckets.len() == 0 across GrowDedup.
                    let key_size = match pd.key_form {
                        KeyForm::Word32 => size_of::<u32>(),
                        KeyForm::Word64 | KeyForm::Hash => size_of::<u64>(),
                    };
                    let mut key_bytes = vec![0u8; unique_rows * key_size];
                    for i in 0..unique_rows {
                        let k = (i as i32 - 500) as i64 as u64;
                        let dst = key_bytes.as_mut_ptr() as u64 + (i * key_size) as u64;
                        // SAFETY: `dst` points to `key_size` writable bytes.
                        unsafe {
                            match pd.key_form {
                                KeyForm::Word32 => (dst as *mut u32).write_unaligned(k as u32),
                                KeyForm::Word64 | KeyForm::Hash => {
                                    (dst as *mut u64).write_unaligned(k)
                                }
                            }
                        }
                    }
                    let whole = GroupRun {
                        rows: unique_rows,
                        keys: key_bytes.as_ptr() as u64,
                        key_stride: key_size,
                        states: 0,
                        state_stride: 0,
                    };
                    // SAFETY: `whole` holds `unique_rows` valid keys of `pd.key_form`.
                    let lookup = unsafe { KeyToGroup::build(whole, pd.key_form, &alloc).unwrap() };
                    let mut counts = vec![0u64; unique_rows];
                    let mut dedup_direct = DedupSet::new(pd, &alloc);
                    let mut direct_sink =
                        CountSink::Direct { lookup: &lookup, counts: &mut counts };
                    dedup_run_simd(tier, pair_kind, run, &mut dedup_direct, &mut direct_sink)
                        .unwrap();
                    assert_eq!(dedup_direct.len(), unique_rows);
                    assert!(counts.iter().all(|&c| c == 1));
                }
            }
            assert_eq!(tas.rss_mem_used(), 0);
        }

        // 2. Mid-run OOM inside GrowDedup and GrowKeyCounts + reset() OOM hygiene (zero leaks).
        let tier = Tier::detect();
        {
            let stride = PairKind::K64V64.stride();
            let rows = 1_200usize;
            let mut raw = vec![0u8; rows * stride];
            for i in 0..rows {
                let dst = raw.as_mut_ptr() as u64 + (i * stride) as u64;
                // SAFETY: `dst` points to `stride` writable bytes inside `raw`.
                unsafe { PairKind::K64V64.write(dst, i as u64, i as u64) };
            }
            let run = RowRun { start: raw.as_ptr(), rows };

            // Tight limit allowing initial buckets (16 KiB + 4 KiB) but failing GrowKeyCounts
            // (8 KiB) or GrowDedup (32 KiB) mid-run with zero leaks.
            let mut saw_oom = false;
            for limit in [8 << 10, 24 << 10, 40 << 10] {
                let tas = TestAllocatorState::new().with_memory_tracker();
                tas.set_tracker_limit(limit);
                let alloc = tas.allocator();
                {
                    let mut dedup = DedupSet::new(pd64, &alloc);
                    let mut map = KeyCountMap::new(&alloc);
                    let mut sink = CountSink::Map(&mut map);
                    let res = dedup_run_simd(tier, PairKind::K64V64, run, &mut dedup, &mut sink);
                    if let Err(err) = res {
                        assert!(err.is_out_of_memory(), "expected OOM, got {err:?}");
                        saw_oom = true;
                    }
                }
                assert_eq!(tas.rss_mem_used(), 0, "RSS leak at limit {limit}");
            }
            assert!(saw_oom, "expected at least one mid-run OOM failure");

            // Verify reset() clears `len` to 0 even when resize hits OOM.
            let tas = TestAllocatorState::new().with_memory_tracker();
            tas.set_tracker_limit(32 << 10);
            let alloc = tas.allocator();
            {
                let mut set64 = DedupSet64::new(i64::MIN as u64, &alloc);
                set64.reset(16).unwrap();
                assert!(set64.insert(1, 2, hash_pair_scalar(1, 2)));
                assert_eq!(set64.len, 1);
                assert!(set64.reset(100_000).unwrap_err().is_out_of_memory());
                assert_eq!(set64.len, 0);

                let mut set32 = DedupSetPacked64::new(i32::MIN as u32 as u64, &alloc);
                set32.reset(16).unwrap();
                assert!(set32.insert(1, 2, hash_pair_scalar(1, 2)));
                assert_eq!(set32.len, 1);
                assert!(set32.reset(100_000).unwrap_err().is_out_of_memory());
                assert_eq!(set32.len, 0);

                let mut kv = KeyCountMap::new(&alloc);
                kv.reset(8).unwrap();
                kv.increment_unchecked(42);
                assert_eq!(kv.len, 1);
                assert!(kv.reset(100_000).unwrap_err().is_out_of_memory());
                assert_eq!(kv.len, 0);

                // Verify overflow guard in grow() returns OOM cleanly.
                assert!(set64.grow(tier, usize::MAX).unwrap_err().is_out_of_memory());
                assert!(set32.grow(tier, usize::MAX).unwrap_err().is_out_of_memory());
                assert!(kv.grow(tier, usize::MAX).unwrap_err().is_out_of_memory());
            }
            assert_eq!(tas.rss_mem_used(), 0);
        }
    }

    #[test]
    fn probe_resplit_and_sub_partition_step_distinct_task() {
        let tas = TestAllocatorState::new();
        let alloc = tas.allocator();

        // 1. `probe_partition_unique` across multiple buffers/runs stopping at RESPLIT_PROBE_ROWS
        //    on every supported SIMD tier for both Pair64 and Packed64.
        for &isa in Isa::ALL {
            let Ok(tier) = Tier::new(isa) else {
                continue;
            };
            for (pd, pair_kind) in [
                (
                    PartDistinctSpec {
                        agg_index: 0,
                        input_index: 1,
                        condition_index: None,
                        state_offset: 0,
                        value_kind: DistinctValueKind::I64,
                        key_form: KeyForm::Word64,
                        pair_stride: 16,
                    },
                    PairKind::K64V64,
                ),
                (
                    PartDistinctSpec {
                        agg_index: 0,
                        input_index: 1,
                        condition_index: None,
                        state_offset: 0,
                        value_kind: DistinctValueKind::I32,
                        key_form: KeyForm::Word32,
                        pair_stride: 8,
                    },
                    PairKind::K32V32,
                ),
            ] {
                let total = RESPLIT_PROBE_ROWS + 777;
                let pairs: Vec<(u64, u64)> = (0..total)
                    .map(|i| (((i % 13) as i32 - 6) as i64 as u64, (i as u32 + 1) as u64))
                    .collect();
                let mut buffers = write_pairs_into_buffers(pair_kind, &pairs, 1_111, &alloc);
                let mut dedup = DedupSet::new(pd, &alloc);
                let mut runs = AcVec::new_in(alloc.clone());
                let unique =
                    probe_partition_unique(tier, pair_kind, &mut buffers, &mut dedup, &mut runs)
                        .unwrap();
                assert_eq!(unique, RESPLIT_PROBE_ROWS);
            }
        }

        // 2. `resplit_buffers_simd` (HashChunkTask) across all 4 PairKinds and non-CHUNK-aligned
        //    row counts, verifying exact hash-bit placement and pair fidelity.
        let tier = Tier::detect();
        let sub = Partitioning { prior_bits: 8, bits: 4 };
        for pair_kind in [
            PairKind::K32V32,
            PairKind::K32V64,
            PairKind::K64V32,
            PairKind::K64V64,
        ] {
            let n = CHUNK * 2 + 37;
            let pairs: Vec<(u64, u64)> = (0..n)
                .map(|i| {
                    let k = match pair_kind {
                        PairKind::K32V32 | PairKind::K32V64 => (i as i32 - 500) as i64 as u64,
                        PairKind::K64V32 | PairKind::K64V64 => (i as i64 * 1_000_003 - 777) as u64,
                    };
                    let v = match pair_kind {
                        PairKind::K32V32 | PairKind::K64V32 => (i as u32 + 10) as u64,
                        PairKind::K32V64 | PairKind::K64V64 => {
                            (i as i64 * 7_919 + 123_456_789_012) as u64
                        }
                    };
                    (k, v)
                })
                .collect();
            let mut buffers = write_pairs_into_buffers(pair_kind, &pairs, CHUNK + 19, &alloc);
            let mut sub_spread = Spread::of_partitions(sub, &alloc).unwrap();
            let mut runs = AcVec::new_in(alloc.clone());
            resplit_buffers_simd(
                tier,
                pair_kind,
                sub,
                &mut buffers,
                &mut sub_spread,
                &mut runs,
            )
            .unwrap();
            assert!(buffers.is_empty());

            let stride = pair_kind.stride();
            let mut seen = Vec::with_capacity(n);
            let mut part_bufs = AcVec::new_in(alloc.clone());
            for p in 0..sub.count() {
                part_bufs.clear();
                sub_spread.take(sub, p, stride, &mut part_bufs).unwrap();
                while let Some(mut buf) = pop(&mut part_bufs) {
                    runs.clear();
                    buf.runs(stride, &mut runs).unwrap();
                    for run in runs.iter() {
                        for row in 0..run.rows {
                            let addr = run.start as u64 + (row * stride) as u64;
                            // SAFETY: `addr` lies inside `run`.
                            let (k, v) = unsafe { pair_kind.read(addr) };
                            assert_eq!(sub.of(hash_pair_scalar(k, v)), p);
                            seen.push((k, v));
                        }
                    }
                }
            }
            seen.sort_unstable();
            let mut expected = pairs;
            expected.sort_unstable();
            assert_eq!(seen, expected);
        }

        // 3. `step_distinct_task` sub-partitioning path (`total_rows > RESPLIT_MIN_ROWS`) for
        //    both Direct and Spread targets, stepping cooperatively through NotDone -> Done.
        {
            use crate::kernel::agg::create::Function;
            use crate::kernel::expr::types::SqlType;
            use crate::kernel::group::AggregateCall;

            let calls = [AggregateCall {
                function: Function::CountDistinct,
                args: &[(1, SqlType::LONG)],
                result: SqlType::LONG,
                params: &[],
                condition: None,
                position: 0,
            }];
            let spec = GroupSpec::new(&[(0, SqlType::INT)], &calls, &alloc).unwrap();
            let pd = spec.part_distinct.unwrap();
            let pair_kind = PairKind::of(pd);
            let num_groups = 16usize;
            let distinct_per_group = (RESPLIT_MIN_ROWS / num_groups) + 125;
            let total_rows = num_groups * distinct_per_group;
            let pairs: Vec<(u64, u64)> = (0..total_rows)
                .map(|i| {
                    (
                        ((i % num_groups) as i32) as i64 as u64,
                        (i / num_groups + 1) as u64,
                    )
                })
                .collect();
            let distinct_part = Partitioning { prior_bits: 0, bits: 8 };

            // Direct target with cooperative resplit stepping.
            let mut key_words: Vec<u32> = (0..num_groups as u32).collect();
            let mut state_buf = vec![0u8; num_groups * spec.state_size];
            // SAFETY: `spec.empty` spans `spec.state_size` initialized bytes.
            let empty_bytes = unsafe {
                std::slice::from_raw_parts(spec.empty.as_ptr() as *const u8, spec.state_size)
            };
            for g in 0..num_groups {
                state_buf[g * spec.state_size..(g + 1) * spec.state_size]
                    .copy_from_slice(empty_bytes);
            }
            let whole = GroupRun {
                rows: num_groups,
                keys: key_words.as_mut_ptr() as u64,
                key_stride: size_of::<u32>(),
                states: state_buf.as_mut_ptr() as u64,
                state_stride: spec.state_size,
            };
            // SAFETY: `whole` owns `num_groups` valid keys and states.
            let direct = unsafe { DirectDistinctMerge::new(whole, pd, 1, &alloc).unwrap() };
            let mut target =
                DistinctMergeTarget::Direct(Box::try_new_in(direct, alloc.clone()).unwrap());
            let buffers = write_pairs_into_buffers(pair_kind, &pairs, total_rows / 2, &alloc);
            let mut task = ActiveDistinctTask::new(buffers, &alloc);
            let mut scratch = None;
            let mut steps = 0usize;
            loop {
                steps += 1;
                match step_distinct_task(
                    &mut task,
                    &spec,
                    pd,
                    distinct_part,
                    &target,
                    &mut scratch,
                    0,
                    tier,
                    &alloc,
                )
                .unwrap()
                {
                    DistinctStepOutcome::NotDone => {
                        assert!(
                            task.sub.is_some(),
                            "expected sub-partition resplit to engage"
                        );
                    }
                    DistinctStepOutcome::Done => break,
                }
            }
            assert!(steps >= 1);
            if let DistinctMergeTarget::Direct(ref mut d) = target {
                // SAFETY: all workers done, `whole` states valid.
                unsafe { d.fold_into_whole(whole, pd).unwrap() };
            }
            for g in 0..num_groups {
                let ptr = (whole.state(g) + pd.state_offset) as *const Set<i64>;
                // SAFETY: `fold_into_whole` initialized each group's `Set<i64>`.
                let set = unsafe { ptr.read_unaligned() };
                assert!(set.is_counted());
                assert_eq!(set.counted_value(), distinct_per_group);
            }

            // Spread target with cooperative resplit stepping.
            let group_part = Partitioning { prior_bits: 0, bits: 4 };
            let spread_merge = SpreadDistinctMerge::new(group_part, 1, &alloc).unwrap();
            let mut spread_target =
                DistinctMergeTarget::Spread(Box::try_new_in(spread_merge, alloc.clone()).unwrap());
            let buffers2 = write_pairs_into_buffers(pair_kind, &pairs, total_rows / 2, &alloc);
            let mut task2 = ActiveDistinctTask::new(buffers2, &alloc);
            while let DistinctStepOutcome::NotDone = step_distinct_task(
                &mut task2,
                &spec,
                pd,
                distinct_part,
                &spread_target,
                &mut scratch,
                0,
                tier,
                &alloc,
            )
            .unwrap()
            {
                assert!(
                    task2.sub.is_some(),
                    "expected sub-partition resplit to engage"
                );
            }
            let mut drained = AcVec::new_in(alloc.clone());
            if let DistinctMergeTarget::Spread(ref mut sm) = spread_target {
                sm.drain_spreads(&mut drained).unwrap();
            }
            assert_eq!(drained.len(), 1);
            assert_eq!(drained[0].rows(), num_groups);
        }

        assert_eq!(tas.rss_mem_used(), 0);
    }

    fn run_rounds_single(
        grouping: &crate::kernel::group::Grouping,
        driver: &mut crate::kernel::group::GroupDriver,
    ) -> KernelResult<()> {
        loop {
            let tasks = grouping.next_round()?;
            if tasks == 0 {
                return Ok(());
            }
            for task in 0..tasks {
                grouping.merge(driver, task)?;
            }
        }
    }

    #[test]
    fn part_distinct_q09_and_q10_direct_merge_skew_nulls_mixed_drivers_and_renew() {
        use crate::kernel::agg::create::Function;
        use crate::kernel::expr::input::{layout, ColumnDesc};
        use crate::kernel::expr::types::SqlType;
        use crate::kernel::fixtures::read;
        use crate::kernel::group::{
            AggregateCall, GroupDriver, GroupInput, GroupReader, GroupSpec, Grouping,
        };
        use crate::kernel::lists::Excess;
        use crate::kernel::progress::Progress;
        use crate::kernel::row_store::RowBatch;
        use crate::kernel::tokens::Tokens;
        use crate::kernel::BATCH_ROWS;
        use std::collections::{HashMap, HashSet};
        use std::sync::Arc;

        let tas = TestAllocatorState::new();
        let alloc = tas.allocator();
        {
            let calls = [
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
                    args: &[(2, SqlType::LONG)],
                    result: SqlType::LONG,
                    params: &[],
                    condition: None,
                    position: 0,
                },
                AggregateCall {
                    function: Function::CountDistinct,
                    args: &[(1, SqlType::LONG)],
                    result: SqlType::LONG,
                    params: &[],
                    condition: None,
                    position: 0,
                },
            ];
            let spec = Arc::try_new_in(
                GroupSpec::new(&[(0, SqlType::INT)], &calls, &alloc).unwrap(),
                alloc.clone(),
            )
            .unwrap();
            assert!(spec.part_distinct.is_some());
            assert!(!spec.has_other_growing_aggs);

            let mut grouping = Grouping::new(Arc::clone(&spec), 4, 0, 0, &alloc).unwrap();
            let mut drivers: Vec<GroupDriver> = (0..4)
                .map(|_| GroupDriver::new(Arc::clone(&spec), &alloc).unwrap())
                .collect();
            let mut reader = GroupReader::new(Arc::clone(&spec), None, &alloc).unwrap();
            let mut out = RowBatch::new(&alloc);

            // Run twice with `renew()` between executions to verify L1 filter & scratch reset.
            for run_idx in 0..2i64 {
                let mut oracle_cnt: HashMap<i32, i64> = HashMap::new();
                let mut oracle_sum: HashMap<i32, i64> = HashMap::new();
                let mut oracle_dist: HashMap<i32, HashSet<i64>> = HashMap::new();

                // Drivers 0..3 get 70K rows each with 64-bit UserIDs (crossing SWITCH_HEAP_BYTES = 256 KiB);
                // driver 3 gets only 100 rows (stays in Set<i64> mode until Merge::new drains it).
                let driver_rows = [70_000usize, 70_000, 70_000, 100];
                let mut ks = vec![0i32; BATCH_ROWS];
                let mut ds = vec![0i64; BATCH_ROWS];
                let mut vs = vec![0i64; BATCH_ROWS];

                for (d, &total) in driver_rows.iter().enumerate() {
                    let mut pushed = 0usize;
                    while pushed < total {
                        let len = BATCH_ROWS.min(total - pushed);
                        for i in 0..len {
                            let x = (d * 100_000 + pushed + i) as i64;
                            let k = if x % 2 == 0 {
                                229 // 50% hot-key skew
                            } else if x % 503 == 0 {
                                i32::MIN // NULL group key
                            } else if x % 509 == 0 {
                                999 // group whose distinct values are ALL NULL
                            } else {
                                ((x * 37) % 500) as i32
                            };
                            let dist_v = if k == 999 || x % 29 == 0 {
                                i64::MIN
                            } else {
                                5_000_000_000
                                    + (x.wrapping_mul(2_654_435_761) + 12_345 + run_idx * 99_991)
                                        .rem_euclid(70_003)
                            };
                            let v = (x % 17) + 1;
                            ks[i] = k;
                            ds[i] = dist_v;
                            vs[i] = v;

                            *oracle_cnt.entry(k).or_insert(0) += 1;
                            *oracle_sum.entry(k).or_insert(0) += v;
                            let entry = oracle_dist.entry(k).or_default();
                            if dist_v != i64::MIN {
                                entry.insert(dist_v);
                            }
                        }
                        let cols = [
                            ColumnDesc {
                                layout: layout::FIXED,
                                ty: SqlType::INT.code(),
                                data: ks.as_ptr() as u64,
                                data_size: (len * 4) as u64,
                                identity_step: 1,
                                ..ColumnDesc::default()
                            },
                            ColumnDesc {
                                layout: layout::FIXED,
                                ty: SqlType::LONG.code(),
                                data: ds.as_ptr() as u64,
                                data_size: (len * 8) as u64,
                                identity_step: 1,
                                ..ColumnDesc::default()
                            },
                            ColumnDesc {
                                layout: layout::FIXED,
                                ty: SqlType::LONG.code(),
                                data: vs.as_ptr() as u64,
                                data_size: (len * 8) as u64,
                                identity_step: 1,
                                ..ColumnDesc::default()
                            },
                        ];
                        let input = GroupInput {
                            columns: &cols,
                            rows: len,
                            tokens: Tokens::From(0),
                            lasting: &[],
                        };
                        // SAFETY: column slices stay live for the call.
                        unsafe { drivers[d].push(&grouping, &input) }.unwrap();
                        pushed += len;
                    }
                    if d < 3 {
                        assert!(
                            drivers[d].is_part_distinct_active(),
                            "driver {d} expected to activate part_distinct"
                        );
                    } else {
                        assert!(
                            !drivers[d].is_part_distinct_active(),
                            "driver {d} expected to stay below 256 KiB switch threshold"
                        );
                    }
                    grouping.finish(&mut drivers[d]).unwrap();
                }

                run_rounds_single(&grouping, &mut drivers[0]).unwrap();
                assert!(
                    grouping.used_part_distinct(),
                    "expected single-stage partitioned distinct merge"
                );
                // Dense INT keys with direct array merge stay in 1 partition (`bits == 0`).
                assert_eq!(grouping.parts().unwrap(), 1);
                assert_eq!(grouping.count().unwrap(), oracle_cnt.len());

                let mut seen = HashMap::new();
                reader.begin(0);
                loop {
                    let prog = unsafe { reader.next(&grouping, &mut out) }.unwrap();
                    if out.rows() > 0 {
                        for r in read(out.columns(), out.rows()) {
                            let k = r[0].as_ref().map_or(i32::MIN, |b| {
                                i32::from_le_bytes(b.as_slice().try_into().unwrap())
                            });
                            let c = i64::from_le_bytes(
                                r[1].as_ref().unwrap().as_slice().try_into().unwrap(),
                            );
                            let s = i64::from_le_bytes(
                                r[2].as_ref().unwrap().as_slice().try_into().unwrap(),
                            );
                            let u = i64::from_le_bytes(
                                r[3].as_ref().unwrap().as_slice().try_into().unwrap(),
                            );
                            seen.insert(k, (c, s, u));
                        }
                    }
                    if prog == Progress::NeedsInput {
                        break;
                    }
                }
                assert_eq!(seen.len(), oracle_cnt.len());
                assert_eq!(seen[&999].2, 0, "all-NULL distinct group must report 0");
                assert!(
                    seen[&999].0 > 0,
                    "all-NULL distinct group must keep COUNT(*) > 0"
                );
                assert!(
                    seen.contains_key(&i32::MIN),
                    "NULL group key must be preserved"
                );
                for (k, &exp_cnt) in &oracle_cnt {
                    let (got_cnt, got_sum, got_dist) = seen[k];
                    assert_eq!(got_cnt, exp_cnt, "COUNT(*) mismatch for key {k}");
                    assert_eq!(got_sum, oracle_sum[k], "SUM mismatch for key {k}");
                    assert_eq!(
                        got_dist,
                        oracle_dist[k].len() as i64,
                        "COUNT(DISTINCT) mismatch for key {k}"
                    );
                }

                let mut excess = Excess::new(0);
                grouping.renew(4, &mut excess);
                for driver in &mut drivers {
                    driver.renew(&mut grouping, &mut excess);
                }
                reader.renew(&mut excess);
            }
        }
        assert_eq!(tas.rss_mem_used(), 0);
    }

    #[test]
    fn part_distinct_high_group_count_spread_merge_and_sparse_hash_keys() {
        use crate::kernel::agg::create::Function;
        use crate::kernel::expr::input::{layout, ColumnDesc};
        use crate::kernel::expr::types::SqlType;
        use crate::kernel::fixtures::read;
        use crate::kernel::group::{
            AggregateCall, GroupDriver, GroupInput, GroupReader, GroupSpec, Grouping,
        };
        use crate::kernel::progress::Progress;
        use crate::kernel::row_store::RowBatch;
        use crate::kernel::tokens::Tokens;
        use crate::kernel::BATCH_ROWS;
        use std::collections::{HashMap, HashSet};
        use std::sync::Arc;

        let tas = TestAllocatorState::new();
        let alloc = tas.allocator();
        {
            // Case A: Skewed prefix crosses 256 KiB in Pass::Group on both drivers, followed by
            // 70K distinct INT keys -> forces `bits > 0` (`Step::MergeDistinctToSpread` ->
            // `SpreadDistinctMerge` -> `Step::CollectDistinctSpread` -> `Set::of_counted` merge!).
            let calls = [
                AggregateCall {
                    function: Function::CountDistinct,
                    args: &[(1, SqlType::INT)],
                    result: SqlType::LONG,
                    params: &[],
                    condition: None,
                    position: 0,
                },
                AggregateCall {
                    function: Function::CountStar,
                    args: &[],
                    result: SqlType::LONG,
                    params: &[],
                    condition: None,
                    position: 0,
                },
            ];
            let spec = Arc::try_new_in(
                GroupSpec::new(&[(0, SqlType::INT)], &calls, &alloc).unwrap(),
                alloc.clone(),
            )
            .unwrap();
            let grouping = Grouping::new(Arc::clone(&spec), 2, 0, 0, &alloc).unwrap();
            let mut d0 = GroupDriver::new(Arc::clone(&spec), &alloc).unwrap();
            let mut d1 = GroupDriver::new(Arc::clone(&spec), &alloc).unwrap();
            let mut oracle: HashMap<i32, (HashSet<i32>, i64)> = HashMap::new();
            let mut ks = vec![0i32; BATCH_ROWS];
            let mut ds = vec![0i32; BATCH_ROWS];
            let prefix_rows = 45_000usize;
            let high_rows = 90_000usize;
            for (d_idx, drv) in [&mut d0, &mut d1].into_iter().enumerate() {
                // Phase 1: 45K rows over 32 keys with unique INT values crosses 256 KiB while
                // staying in `Pass::Group` so `part_distinct` activates.
                for start in (0..prefix_rows).step_by(BATCH_ROWS) {
                    let len = BATCH_ROWS.min(prefix_rows - start);
                    for i in 0..len {
                        let x = (d_idx * prefix_rows + start + i) as i32;
                        let k = if x % 997 == 0 { i32::MIN } else { x % 32 };
                        let v = if x % 23 == 0 { i32::MIN } else { x + 100_000 };
                        ks[i] = k;
                        ds[i] = v;
                        let e = oracle.entry(k).or_insert_with(|| (HashSet::new(), 0));
                        e.1 += 1;
                        if v != i32::MIN {
                            e.0.insert(v);
                        }
                    }
                    let cols = [
                        ColumnDesc {
                            layout: layout::FIXED,
                            ty: SqlType::INT.code(),
                            data: ks.as_ptr() as u64,
                            data_size: (len * 4) as u64,
                            identity_step: 1,
                            ..ColumnDesc::default()
                        },
                        ColumnDesc {
                            layout: layout::FIXED,
                            ty: SqlType::INT.code(),
                            data: ds.as_ptr() as u64,
                            data_size: (len * 4) as u64,
                            identity_step: 1,
                            ..ColumnDesc::default()
                        },
                    ];
                    let input = GroupInput {
                        columns: &cols,
                        rows: len,
                        tokens: Tokens::From(0),
                        lasting: &[],
                    };
                    unsafe { drv.push(&grouping, &input) }.unwrap();
                }
                assert!(
                    drv.is_part_distinct_active(),
                    "driver {d_idx} must activate part_distinct before high-cardinality phase"
                );
                // Phase 2: 90K rows spread across 70K distinct keys to force `bits > 0` merge.
                for start in (0..high_rows).step_by(BATCH_ROWS) {
                    let len = BATCH_ROWS.min(high_rows - start);
                    for i in 0..len {
                        let x = (d_idx * high_rows + start + i) as i32;
                        let k = if x % 70_001 == 0 {
                            i32::MIN
                        } else {
                            x % 70_000
                        };
                        let v = if x % 19 == 0 {
                            i32::MIN
                        } else {
                            (x.wrapping_mul(31) % 40_000).abs()
                        };
                        ks[i] = k;
                        ds[i] = v;
                        let e = oracle.entry(k).or_insert_with(|| (HashSet::new(), 0));
                        e.1 += 1;
                        if v != i32::MIN {
                            e.0.insert(v);
                        }
                    }
                    let cols = [
                        ColumnDesc {
                            layout: layout::FIXED,
                            ty: SqlType::INT.code(),
                            data: ks.as_ptr() as u64,
                            data_size: (len * 4) as u64,
                            identity_step: 1,
                            ..ColumnDesc::default()
                        },
                        ColumnDesc {
                            layout: layout::FIXED,
                            ty: SqlType::INT.code(),
                            data: ds.as_ptr() as u64,
                            data_size: (len * 4) as u64,
                            identity_step: 1,
                            ..ColumnDesc::default()
                        },
                    ];
                    let input = GroupInput {
                        columns: &cols,
                        rows: len,
                        tokens: Tokens::From(0),
                        lasting: &[],
                    };
                    unsafe { drv.push(&grouping, &input) }.unwrap();
                }
                grouping.finish(drv).unwrap();
            }
            run_rounds_single(&grouping, &mut d0).unwrap();
            assert!(
                grouping.used_part_distinct(),
                "Case A must execute Step::MergeDistinctToSpread"
            );
            assert!(
                grouping.parts().unwrap() > 1,
                "expected partitioned bits > 0 merge for 70K groups"
            );
            assert_eq!(grouping.count().unwrap(), oracle.len());
            let mut reader = GroupReader::new(Arc::clone(&spec), None, &alloc).unwrap();
            let mut out = RowBatch::new(&alloc);
            let mut checked = 0usize;
            for p in 0..grouping.parts().unwrap() {
                reader.begin(p);
                loop {
                    let prog = unsafe { reader.next(&grouping, &mut out) }.unwrap();
                    if out.rows() > 0 {
                        for r in read(out.columns(), out.rows()) {
                            let k = r[0].as_ref().map_or(i32::MIN, |b| {
                                i32::from_le_bytes(b.as_slice().try_into().unwrap())
                            });
                            let u = i64::from_le_bytes(
                                r[1].as_ref().unwrap().as_slice().try_into().unwrap(),
                            );
                            let c = i64::from_le_bytes(
                                r[2].as_ref().unwrap().as_slice().try_into().unwrap(),
                            );
                            let (ref set, exp_c) = oracle[&k];
                            assert_eq!(u, set.len() as i64);
                            assert_eq!(c, exp_c);
                            checked += 1;
                        }
                    }
                    if prog == Progress::NeedsInput {
                        break;
                    }
                }
            }
            assert_eq!(checked, oracle.len());

            // Case B: Sparse LONG keys (span > 1M -> `KeyToGroup::Hash`) with SHORT distinct values
            // (including i16::MIN and i16::MAX) and IPv4 distinct values.
            let calls_short = [AggregateCall {
                function: Function::CountDistinct,
                args: &[(1, SqlType::SHORT)],
                result: SqlType::LONG,
                params: &[],
                condition: None,
                position: 0,
            }];
            let spec_short = Arc::try_new_in(
                GroupSpec::new(&[(0, SqlType::LONG)], &calls_short, &alloc).unwrap(),
                alloc.clone(),
            )
            .unwrap();
            let grouping_s = Grouping::new(Arc::clone(&spec_short), 1, 0, 0, &alloc).unwrap();
            let mut ds_drv = GroupDriver::new(Arc::clone(&spec_short), &alloc).unwrap();
            let mut ks64 = vec![0i64; BATCH_ROWS];
            let mut sh = vec![0i16; BATCH_ROWS];
            let mut oracle_s: HashMap<i64, HashSet<i16>> = HashMap::new();
            for start in (0..90_000usize).step_by(BATCH_ROWS) {
                let len = BATCH_ROWS.min(90_000 - start);
                for i in 0..len {
                    let x = (start + i) as i64;
                    let k = if x % 997 == 0 {
                        i64::MIN
                    } else {
                        (x % 20) * 10_000_000_007
                    };
                    let v = match x % 65_536 {
                        0 => i16::MIN,
                        1 => i16::MAX,
                        r => (r as i32 - 32_768) as i16,
                    };
                    ks64[i] = k;
                    sh[i] = v;
                    oracle_s.entry(k).or_default().insert(v);
                }
                let cols = [
                    ColumnDesc {
                        layout: layout::FIXED,
                        ty: SqlType::LONG.code(),
                        data: ks64.as_ptr() as u64,
                        data_size: (len * 8) as u64,
                        identity_step: 1,
                        ..ColumnDesc::default()
                    },
                    ColumnDesc {
                        layout: layout::FIXED,
                        ty: SqlType::SHORT.code(),
                        data: sh.as_ptr() as u64,
                        data_size: (len * 2) as u64,
                        identity_step: 1,
                        ..ColumnDesc::default()
                    },
                ];
                let input = GroupInput {
                    columns: &cols,
                    rows: len,
                    tokens: Tokens::From(0),
                    lasting: &[],
                };
                unsafe { ds_drv.push(&grouping_s, &input) }.unwrap();
            }
            grouping_s.finish(&mut ds_drv).unwrap();
            run_rounds_single(&grouping_s, &mut ds_drv).unwrap();
            assert!(
                grouping_s.used_part_distinct(),
                "Case B must execute single-stage partitioned distinct with KeyToGroup::Hash"
            );
            assert_eq!(grouping_s.parts().unwrap(), 1);
            let mut reader_s = GroupReader::new(Arc::clone(&spec_short), None, &alloc).unwrap();
            reader_s.begin(0);
            let mut got_s = 0usize;
            loop {
                let prog = unsafe { reader_s.next(&grouping_s, &mut out) }.unwrap();
                if out.rows() > 0 {
                    for r in read(out.columns(), out.rows()) {
                        let k = r[0].as_ref().map_or(i64::MIN, |b| {
                            i64::from_le_bytes(b.as_slice().try_into().unwrap())
                        });
                        let u = i64::from_le_bytes(
                            r[1].as_ref().unwrap().as_slice().try_into().unwrap(),
                        );
                        assert_eq!(u, oracle_s[&k].len() as i64);
                        got_s += 1;
                    }
                }
                if prog == Progress::NeedsInput {
                    break;
                }
            }
            assert_eq!(got_s, oracle_s.len());
        }
        assert_eq!(tas.rss_mem_used(), 0);
    }

    #[test]
    fn part_distinct_oom_under_tight_memory_limit_leaves_zero_leaks() {
        use crate::kernel::agg::create::Function;
        use crate::kernel::expr::input::{layout, ColumnDesc};
        use crate::kernel::expr::types::SqlType;
        use crate::kernel::group::{AggregateCall, GroupDriver, GroupInput, GroupSpec, Grouping};
        use crate::kernel::tokens::Tokens;
        use crate::kernel::BATCH_ROWS;
        use std::sync::Arc;

        // Sweep tight query memory limits through activation and merge phases; every limit must
        // either succeed cleanly or return OOM with zero leaked RSS memory.
        for limit in [256 << 10, 512 << 10, 1 << 20, 2 << 20] {
            let tas = TestAllocatorState::new().with_memory_tracker();
            tas.set_tracker_limit(limit);
            let alloc = tas.allocator();
            let outcome: KernelResult<()> = (|| {
                let calls = [AggregateCall {
                    function: Function::CountDistinct,
                    args: &[(1, SqlType::LONG)],
                    result: SqlType::LONG,
                    params: &[],
                    condition: None,
                    position: 0,
                }];
                let spec = Arc::try_new_in(
                    GroupSpec::new(&[(0, SqlType::INT)], &calls, &alloc)?,
                    alloc.clone(),
                )?;
                let grouping = Grouping::new(Arc::clone(&spec), 1, 0, 0, &alloc)?;
                let mut driver = GroupDriver::new(Arc::clone(&spec), &alloc)?;
                let mut ks = vec![0i32; BATCH_ROWS];
                let mut ds = vec![0i64; BATCH_ROWS];
                for start in (0..80_000usize).step_by(BATCH_ROWS) {
                    let len = BATCH_ROWS.min(80_000 - start);
                    for i in 0..len {
                        let x = (start + i) as i64;
                        ks[i] = (x % 64) as i32;
                        ds[i] = x;
                    }
                    let cols = [
                        ColumnDesc {
                            layout: layout::FIXED,
                            ty: SqlType::INT.code(),
                            data: ks.as_ptr() as u64,
                            data_size: (len * 4) as u64,
                            identity_step: 1,
                            ..ColumnDesc::default()
                        },
                        ColumnDesc {
                            layout: layout::FIXED,
                            ty: SqlType::LONG.code(),
                            data: ds.as_ptr() as u64,
                            data_size: (len * 8) as u64,
                            identity_step: 1,
                            ..ColumnDesc::default()
                        },
                    ];
                    let input = GroupInput {
                        columns: &cols,
                        rows: len,
                        tokens: Tokens::From(0),
                        lasting: &[],
                    };
                    unsafe { driver.push(&grouping, &input) }?;
                }
                grouping.finish(&mut driver)?;
                run_rounds_single(&grouping, &mut driver)?;
                Ok(())
            })();
            if let Err(err) = outcome {
                assert!(
                    err.is_out_of_memory(),
                    "unexpected error: {}",
                    err.message()
                );
            }
            assert_eq!(tas.rss_mem_used(), 0, "leaked memory at limit {limit}");
        }
    }

    #[test]
    fn part_distinct_spread_merge_tight_memory_and_mixed_driver_oom() {
        use crate::kernel::agg::create::Function;
        use crate::kernel::expr::input::{layout, ColumnDesc};
        use crate::kernel::expr::types::SqlType;
        use crate::kernel::fixtures::read;
        use crate::kernel::group::{
            AggregateCall, GroupDriver, GroupInput, GroupReader, GroupSpec, Grouping,
        };
        use crate::kernel::progress::Progress;
        use crate::kernel::row_store::RowBatch;
        use crate::kernel::tokens::Tokens;
        use crate::kernel::BATCH_ROWS;
        use std::collections::{HashMap, HashSet};
        use std::sync::Arc;

        // 4 drivers: drivers 0..3 receive a 38K-row skewed prefix over 32 keys to cross
        // SWITCH_HEAP_BYTES (256 KiB) while in `Pass::Group`, followed by 40K high-cardinality
        // keys across 70K distinct INT groups (`bits > 0` -> `Step::MergeDistinctToSpread` ->
        // `SpreadDistinctMerge` -> `Step::CollectDistinctSpread`); driver 3 gets only 200 rows
        // (stays in `Set<i64>` mode until `Merge::new` drains it).
        let run_case = |limit: usize,
                        verify_exact: bool|
         -> (KernelResult<(usize, usize, bool)>, usize) {
            let tas = TestAllocatorState::new().with_memory_tracker();
            tas.set_tracker_limit(limit);
            let alloc = tas.allocator();
            let outcome: KernelResult<(usize, usize, bool)> = (|| {
                let calls = [
                    AggregateCall {
                        function: Function::CountDistinct,
                        args: &[(1, SqlType::LONG)],
                        result: SqlType::LONG,
                        params: &[],
                        condition: None,
                        position: 0,
                    },
                    AggregateCall {
                        function: Function::CountStar,
                        args: &[],
                        result: SqlType::LONG,
                        params: &[],
                        condition: None,
                        position: 0,
                    },
                ];
                let spec = Arc::try_new_in(
                    GroupSpec::new(&[(0, SqlType::INT)], &calls, &alloc)?,
                    alloc.clone(),
                )?;
                let grouping = Grouping::new(Arc::clone(&spec), 4, 0, 0, &alloc)?;
                let mut drivers: Vec<GroupDriver> = Vec::with_capacity(4);
                for _ in 0..4 {
                    drivers.push(GroupDriver::new(Arc::clone(&spec), &alloc)?);
                }
                let mut oracle: HashMap<i32, (HashSet<i64>, i64)> = HashMap::new();
                let mut ks = vec![0i32; BATCH_ROWS];
                let mut ds = vec![0i64; BATCH_ROWS];
                let prefix_rows = 38_000usize;
                let high_rows = 40_000usize;

                for (d, driver) in drivers.iter_mut().enumerate() {
                    if d < 3 {
                        // Phase 1: skewed prefix activates `part_distinct` in `Pass::Group`.
                        let mut pushed = 0usize;
                        while pushed < prefix_rows {
                            let len = BATCH_ROWS.min(prefix_rows - pushed);
                            for i in 0..len {
                                let x = (d * 200_000 + pushed + i) as i64;
                                let k = (x % 32) as i32;
                                let v = if x % 29 == 0 { i64::MIN } else { x + 1_000_000 };
                                ks[i] = k;
                                ds[i] = v;
                                if verify_exact {
                                    let e = oracle.entry(k).or_insert_with(|| (HashSet::new(), 0));
                                    e.1 += 1;
                                    if v != i64::MIN {
                                        e.0.insert(v);
                                    }
                                }
                            }
                            let cols = [
                                ColumnDesc {
                                    layout: layout::FIXED,
                                    ty: SqlType::INT.code(),
                                    data: ks.as_ptr() as u64,
                                    data_size: (len * 4) as u64,
                                    identity_step: 1,
                                    ..ColumnDesc::default()
                                },
                                ColumnDesc {
                                    layout: layout::FIXED,
                                    ty: SqlType::LONG.code(),
                                    data: ds.as_ptr() as u64,
                                    data_size: (len * 8) as u64,
                                    identity_step: 1,
                                    ..ColumnDesc::default()
                                },
                            ];
                            let input = GroupInput {
                                columns: &cols,
                                rows: len,
                                tokens: Tokens::From(0),
                                lasting: &[],
                            };
                            unsafe { driver.push(&grouping, &input) }?;
                            pushed += len;
                        }
                        if verify_exact {
                            assert!(
                                driver.is_part_distinct_active(),
                                "driver {d} must activate part_distinct on skewed prefix"
                            );
                        }
                        // Phase 2: 70K high-cardinality keys force `bits > 0` spread merge.
                        let mut pushed = 0usize;
                        while pushed < high_rows {
                            let len = BATCH_ROWS.min(high_rows - pushed);
                            for i in 0..len {
                                let x = (d * high_rows + pushed + i) as i64;
                                let k = (x % 70_000) as i32;
                                let v = if x % 31 == 0 {
                                    i64::MIN
                                } else {
                                    (x * 1_103_515_245 + 12_345) % 90_000
                                };
                                ks[i] = k;
                                ds[i] = v;
                                if verify_exact {
                                    let e = oracle.entry(k).or_insert_with(|| (HashSet::new(), 0));
                                    e.1 += 1;
                                    if v != i64::MIN {
                                        e.0.insert(v);
                                    }
                                }
                            }
                            let cols = [
                                ColumnDesc {
                                    layout: layout::FIXED,
                                    ty: SqlType::INT.code(),
                                    data: ks.as_ptr() as u64,
                                    data_size: (len * 4) as u64,
                                    identity_step: 1,
                                    ..ColumnDesc::default()
                                },
                                ColumnDesc {
                                    layout: layout::FIXED,
                                    ty: SqlType::LONG.code(),
                                    data: ds.as_ptr() as u64,
                                    data_size: (len * 8) as u64,
                                    identity_step: 1,
                                    ..ColumnDesc::default()
                                },
                            ];
                            let input = GroupInput {
                                columns: &cols,
                                rows: len,
                                tokens: Tokens::From(0),
                                lasting: &[],
                            };
                            unsafe { driver.push(&grouping, &input) }?;
                            pushed += len;
                        }
                    } else {
                        // Driver 3 stays below 256 KiB and is drained in `Merge::new`.
                        let len = 200usize;
                        for i in 0..len {
                            let k = (i % 64) as i32;
                            let v = 9_000_000 + i as i64;
                            ks[i] = k;
                            ds[i] = v;
                            if verify_exact {
                                let e = oracle.entry(k).or_insert_with(|| (HashSet::new(), 0));
                                e.1 += 1;
                                e.0.insert(v);
                            }
                        }
                        let cols = [
                            ColumnDesc {
                                layout: layout::FIXED,
                                ty: SqlType::INT.code(),
                                data: ks.as_ptr() as u64,
                                data_size: (len * 4) as u64,
                                identity_step: 1,
                                ..ColumnDesc::default()
                            },
                            ColumnDesc {
                                layout: layout::FIXED,
                                ty: SqlType::LONG.code(),
                                data: ds.as_ptr() as u64,
                                data_size: (len * 8) as u64,
                                identity_step: 1,
                                ..ColumnDesc::default()
                            },
                        ];
                        let input = GroupInput {
                            columns: &cols,
                            rows: len,
                            tokens: Tokens::From(0),
                            lasting: &[],
                        };
                        unsafe { driver.push(&grouping, &input) }?;
                        if verify_exact {
                            assert!(
                                !driver.is_part_distinct_active(),
                                "driver 3 must stay below 256 KiB switch threshold"
                            );
                        }
                    }
                    grouping.finish(driver)?;
                }
                loop {
                    let tasks = grouping.next_round()?;
                    if tasks == 0 {
                        break;
                    }
                    for task in 0..tasks {
                        grouping.merge_worker(&mut drivers[task % 4], task, task % 4)?;
                    }
                }
                let parts = grouping.parts()?;
                let count = grouping.count()?;
                let used_pd = grouping.used_part_distinct();
                if verify_exact {
                    let mut reader = GroupReader::new(Arc::clone(&spec), None, &alloc)?;
                    let mut out = RowBatch::new(&alloc);
                    let mut checked = 0usize;
                    for p in 0..parts {
                        reader.begin(p);
                        loop {
                            let prog = unsafe { reader.next(&grouping, &mut out) }?;
                            if out.rows() > 0 {
                                for r in read(out.columns(), out.rows()) {
                                    let k = i32::from_le_bytes(
                                        r[0].as_ref().unwrap().as_slice().try_into().unwrap(),
                                    );
                                    let u = i64::from_le_bytes(
                                        r[1].as_ref().unwrap().as_slice().try_into().unwrap(),
                                    );
                                    let c = i64::from_le_bytes(
                                        r[2].as_ref().unwrap().as_slice().try_into().unwrap(),
                                    );
                                    let (ref exp_set, exp_c) = oracle[&k];
                                    assert_eq!(
                                        u,
                                        exp_set.len() as i64,
                                        "COUNT(DISTINCT) mismatch for key {k}"
                                    );
                                    assert_eq!(c, exp_c, "COUNT(*) mismatch for key {k}");
                                    checked += 1;
                                }
                            }
                            if prog == Progress::NeedsInput {
                                break;
                            }
                        }
                    }
                    assert_eq!(checked, oracle.len());
                }
                Ok((parts, count, used_pd))
            })();
            let leaked = tas.rss_mem_used();
            (outcome, leaked)
        };

        // Must activate `part_distinct`, execute `Step::MergeDistinctToSpread` (`parts > 1`),
        // match the exact oracle, and fit comfortably inside 28 MiB (proving shared
        // `worker_spreads` avoids the old 68 MiB 256x256 slab amplification).
        let (ok_res, ok_leaked) = run_case(28 << 20, true);
        let (parts, count, used_pd) =
            ok_res.expect("bits > 0 shared worker_spreads must fit in 28 MiB");
        assert!(
            used_pd,
            "expected partitioned distinct activation on bits > 0"
        );
        assert!(parts > 1, "expected partitioned bits > 0 merge");
        assert_eq!(count, 70_000);
        assert_eq!(ok_leaked, 0);

        // Tight limits across activation and spread merge must trigger OOM at least once and
        // leave 0 leaked bytes at every limit.
        let mut oom_hits = 0usize;
        for limit in [1 << 20, 2 << 20, 4 << 20, 8 << 20, 12 << 20] {
            let (res, leaked) = run_case(limit, false);
            if let Err(err) = res {
                assert!(
                    err.is_out_of_memory(),
                    "unexpected error at {limit}: {}",
                    err.message()
                );
                oom_hits += 1;
            }
            assert_eq!(leaked, 0, "leaked memory at limit {limit}");
        }
        assert!(
            oom_hits > 0,
            "expected at least one tight limit to exercise OOM cleanup on bits > 0"
        );
    }

    #[test]
    fn part_distinct_same_row_cell_error_tie_breaks_by_agg_index() {
        use crate::kernel::agg::create::Function;
        use crate::kernel::expr::errors::CellError;
        use crate::kernel::expr::input::{layout, ColumnDesc};
        use crate::kernel::expr::types::SqlType;
        use crate::kernel::group::{AggregateCall, GroupDriver, GroupInput, GroupSpec, Grouping};
        use crate::kernel::progress::Progress;
        use crate::kernel::tokens::Tokens;
        use crate::kernel::BATCH_ROWS;
        use std::sync::Arc;

        let tas = TestAllocatorState::new();
        let alloc = tas.allocator();
        {
            // Verify both aggregate orderings:
            // (distinct_first = false): agg 0 = Sum(col 2), agg 1 = CountDistinct(col 1) -> col 2 wins.
            // (distinct_first = true):  agg 0 = CountDistinct(col 1), agg 1 = Sum(col 2) -> col 1 wins.
            for distinct_first in [false, true] {
                let sum_call = AggregateCall {
                    function: Function::Sum,
                    args: &[(2, SqlType::LONG)],
                    result: SqlType::LONG,
                    params: &[],
                    condition: None,
                    position: 10,
                };
                let dist_call = AggregateCall {
                    function: Function::CountDistinct,
                    args: &[(1, SqlType::LONG)],
                    result: SqlType::LONG,
                    params: &[],
                    condition: None,
                    position: 20,
                };
                let calls = if distinct_first {
                    [dist_call, sum_call]
                } else {
                    [sum_call, dist_call]
                };
                let spec = Arc::try_new_in(
                    GroupSpec::new(&[(0, SqlType::INT)], &calls, &alloc).unwrap(),
                    alloc.clone(),
                )
                .unwrap();
                assert!(spec.part_distinct.is_some());
                let grouping = Grouping::new(Arc::clone(&spec), 1, 0, 0, &alloc).unwrap();
                let mut driver = GroupDriver::new(Arc::clone(&spec), &alloc).unwrap();

                // Push > 40K unique pairs so this driver crosses SWITCH_HEAP_BYTES (256 KiB).
                let mut ks = vec![0i32; BATCH_ROWS];
                let mut ds = vec![0i64; BATCH_ROWS];
                let mut vs = vec![0i64; BATCH_ROWS];
                for start in (0..50_000usize).step_by(BATCH_ROWS) {
                    let len = BATCH_ROWS.min(50_000 - start);
                    for i in 0..len {
                        let x = (start + i) as i64;
                        ks[i] = (x % 32) as i32;
                        ds[i] = x;
                        vs[i] = 1;
                    }
                    let cols = [
                        ColumnDesc {
                            layout: layout::FIXED,
                            ty: SqlType::INT.code(),
                            data: ks.as_ptr() as u64,
                            data_size: (len * 4) as u64,
                            identity_step: 1,
                            ..ColumnDesc::default()
                        },
                        ColumnDesc {
                            layout: layout::FIXED,
                            ty: SqlType::LONG.code(),
                            data: ds.as_ptr() as u64,
                            data_size: (len * 8) as u64,
                            identity_step: 1,
                            ..ColumnDesc::default()
                        },
                        ColumnDesc {
                            layout: layout::FIXED,
                            ty: SqlType::LONG.code(),
                            data: vs.as_ptr() as u64,
                            data_size: (len * 8) as u64,
                            identity_step: 1,
                            ..ColumnDesc::default()
                        },
                    ];
                    let input = GroupInput {
                        columns: &cols,
                        rows: len,
                        tokens: Tokens::From(0),
                        lasting: &[],
                    };
                    assert_eq!(
                        unsafe { driver.push(&grouping, &input) }.unwrap(),
                        Progress::NeedsInput
                    );
                }
                assert!(
                    driver.is_part_distinct_active(),
                    "driver must activate part_distinct before CellError tie-break batch"
                );

                // Now push one batch with out-of-order errors where row 5 fails in BOTH columns.
                let err_dist_late = CellError { row: 11, position: 111, ..CellError::default() };
                let err_dist_same = CellError { row: 5, position: 201, ..CellError::default() };
                let err_sum_same = CellError { row: 5, position: 302, ..CellError::default() };
                let dist_errs = [err_dist_late, err_dist_same];
                let sum_errs = [err_sum_same];
                let len = 16usize;
                let cols = [
                    ColumnDesc {
                        layout: layout::FIXED,
                        ty: SqlType::INT.code(),
                        data: ks.as_ptr() as u64,
                        data_size: (len * 4) as u64,
                        identity_step: 1,
                        ..ColumnDesc::default()
                    },
                    ColumnDesc {
                        layout: layout::FIXED,
                        ty: SqlType::LONG.code(),
                        data: ds.as_ptr() as u64,
                        data_size: (len * 8) as u64,
                        identity_step: 1,
                        errors: dist_errs.as_ptr() as u64,
                        error_count: dist_errs.len() as u64,
                        ..ColumnDesc::default()
                    },
                    ColumnDesc {
                        layout: layout::FIXED,
                        ty: SqlType::LONG.code(),
                        data: vs.as_ptr() as u64,
                        data_size: (len * 8) as u64,
                        identity_step: 1,
                        errors: sum_errs.as_ptr() as u64,
                        error_count: sum_errs.len() as u64,
                        ..ColumnDesc::default()
                    },
                ];
                let input = GroupInput {
                    columns: &cols,
                    rows: len,
                    tokens: Tokens::From(0),
                    lasting: &[],
                };
                assert_eq!(
                    unsafe { driver.push(&grouping, &input) }.unwrap(),
                    Progress::Failed
                );
                let failure = driver.failure().expect("expected CellError");
                assert_eq!(failure.row, 5);
                let expected_pos = if distinct_first { 201 } else { 302 };
                assert_eq!(
                    failure.position, expected_pos,
                    "same-row tie-break mismatch for distinct_first={distinct_first}"
                );
            }
        }
        assert_eq!(tas.rss_mem_used(), 0);
    }
}
