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

//! Hash join runtime dynamic filters (Bloom filter of 64-bit words + exact dense bitset +
//! typed Min/Max + small exact value set + two-tier SYMBOL acceleration).
//!
//! # Concurrency & publication contract
//!
//! A [`RuntimeFilter`] transitions through [`FilterState`]:
//! - `Unbuilt (0)`: initial state and after [`RuntimeFilter::renew`]. Probing returns an error.
//! - `Empty (1)`: build produced 0 matchable rows; probe short-circuits to 0 rows immediately.
//! - `Ready (2)`: Min/Max, exact values, exact dense bitset and/or Bloom filter are
//!   published and immutable for lock-free concurrent probing by any number of drivers.
//! - `MinMaxOnly (3)`: Bloom/bitset allocation hit OOM or exceeded [`MAX_BLOOM_KEYS`], but typed
//!   Min/Max bounds are valid and published.
//! - `Bypassed (4)`: pass-all (e.g. `BuildSide.SMALLER` flipped direction, or OOM / >8M keys on a
//!   type without usable range bounds).
//!
//! State transitions publish via `Ordering::Release` after writing `FilterData`; probe hot paths
//! perform a single `Ordering::Acquire` load of `state` with zero mutexes or atomics per batch.

pub(crate) mod bloom;
#[cfg(feature = "jni-exports")]
pub mod ffi;
pub(crate) mod minmax;
pub(crate) mod probe;
pub(crate) mod symbol;
#[cfg(test)]
mod tests;

use crate::allocator::{take_last_alloc_error, AcVec, QdbAllocator};
use crate::kernel::error::{KernelError, KernelResult};
use crate::kernel::expr::symbols::Symbols;
use crate::kernel::expr::types::{nulls, tag, SqlType};
use crate::kernel::expr::view::{Encoding, Utf16, View};
use crate::kernel::hash::{finish_columns, fold_word, hash_var, hash_word, COLUMNS_SEED};
use crate::kernel::key_columns::hash_array;
use crate::kernel::lists::{Excess, Renew};
use crate::kernel::row_store::{Field, RowRun};
use crate::kernel::runtime_filter::bloom::{ExactBitset, WordBloom, MAX_BLOOM_KEYS};
use crate::kernel::runtime_filter::minmax::{
    decimal128_to_i128, is_decimal256_null, is_long256_null, is_nullable_type, is_uuid_null,
    utf16_bytes_to_canonical_utf8, ExactValues, MinMax,
};
pub(crate) use crate::kernel::runtime_filter::probe::are_key_types_compatible;
use crate::kernel::runtime_filter::symbol::SymbolFilterCache;
use crate::kernel::simd::{dispatch, KeyRange, Simd, SimdTask, Tier, Words, CHUNK};
use std::cell::UnsafeCell;
use std::sync::atomic::{AtomicI32, AtomicU64, Ordering};
use std::sync::{Mutex, PoisonError};

/// Distinct non-zero word folded into composite-key hashes when a key component is NULL and
/// `is_null_equal` is true, separating NULL from empty strings and zero integers.
pub(crate) const COMPOSITE_NULL_WORD: u64 = 0x5A17_9E37_79B9_7F4A;

/// Bypass reason codes written to [`FilterStats::bypass_reason`].
pub const BYPASS_REASON_NONE: i32 = 0;
pub const BYPASS_REASON_CARDINALITY: i32 = 1;
pub const BYPASS_REASON_COST: i32 = 2;

/// Bit flags for [`RuntimeFilter::set_build_hints`].
pub const BUILD_HINT_UNFILTERED: i32 = 1;
pub const BUILD_HINT_HAS_PRUNING: i32 = 1 << 1;

/// Build row threshold above which an unfiltered build skips Bloom construction (avoiding large
/// cache-polluting filters that cannot reject rows on full-table foreign-key builds).
pub const UNFILTERED_BUILD_BLOOM_LIMIT: usize = 65_536;

/// Lifecycle state of a [`RuntimeFilter`], C-ABI compatible.
#[repr(i32)]
#[derive(Copy, Clone, Debug, PartialEq, Eq)]
pub enum FilterState {
    Unbuilt = 0,
    Empty = 1,
    Ready = 2,
    MinMaxOnly = 3,
    Bypassed = 4,
}

impl FilterState {
    #[inline(always)]
    pub fn from_i32(code: i32) -> Self {
        match code {
            0 => Self::Unbuilt,
            1 => Self::Empty,
            2 => Self::Ready,
            3 => Self::MinMaxOnly,
            4 => Self::Bypassed,
            _ => Self::Bypassed,
        }
    }
}

/// Statistics snapshot of a finalized [`RuntimeFilter`], C-ABI compatible.
#[repr(C)]
#[derive(Copy, Clone, Debug, Default, PartialEq, Eq)]
pub struct FilterStats {
    pub state: i32,
    pub has_null: i32,
    pub has_minmax: i32,
    pub exact_value_count: i32,
    pub build_rows: u64,
    pub distinct_keys: u64,
    pub bloom_bytes: u64,
    pub bitset_bytes: u64,
    pub has_non_null: i32,
    pub bypass_reason: i32,
}

/// Specification of one key column participating in a [`RuntimeFilter`].
#[derive(Copy, Clone, Debug, PartialEq, Eq)]
pub struct RuntimeFilterKeySpec {
    pub ty: SqlType,
    /// Whether `NULL = NULL` matches in the producing join (true for QuestDB standard hash joins).
    pub is_null_equal: bool,
}

/// Immutable specification of a single-key (`key_count == 1`) or composite-key (`key_count >= 2`)
/// runtime filter.
pub struct RuntimeFilterSpec {
    keys: AcVec<RuntimeFilterKeySpec>,
}

impl RuntimeFilterSpec {
    pub fn new(keys: &[RuntimeFilterKeySpec], allocator: &QdbAllocator) -> KernelResult<Self> {
        if keys.is_empty() {
            return Err(KernelError::invalid(
                "runtime filter requires at least one key",
            ));
        }
        let mut out = AcVec::with_capacity_in(keys.len(), allocator.clone())?;
        for &k in keys {
            if k.ty.vector_width().is_none() || matches!(k.ty.tag(), tag::UNDEFINED | tag::RECORD) {
                return Err(KernelError::invalid(format!(
                    "unsupported runtime filter key type {}",
                    k.ty
                )));
            }
            out.push(k)?;
        }
        Ok(Self { keys: out })
    }

    #[inline(always)]
    pub fn keys(&self) -> &[RuntimeFilterKeySpec] {
        &self.keys
    }

    #[inline(always)]
    pub fn key_count(&self) -> usize {
        self.keys.len()
    }

    #[inline(always)]
    pub fn is_single_key(&self) -> bool {
        self.keys.len() == 1
    }

    #[inline(always)]
    pub fn primary_type(&self) -> SqlType {
        self.keys[0].ty
    }

    #[inline(always)]
    pub fn primary_is_null_equal(&self) -> bool {
        self.keys[0].is_null_equal
    }

    #[inline(always)]
    pub fn all_keys_null_equal(&self) -> bool {
        self.keys.iter().all(|k| k.is_null_equal)
    }
}

/// Payload populated during build and read lock-free after `state` is published with `Release`.
pub(crate) struct FilterData {
    pub(crate) build_rows: u64,
    pub(crate) distinct_keys: u64,
    pub(crate) probe_row_bound: i64,
    pub(crate) build_hints: i32,
    pub(crate) bypass_reason: i32,
    pub(crate) has_null: bool,
    /// True if at least one non-NULL value was observed (for single-key filters) or at least one
    /// matchable row was inserted (for composite keys).
    pub(crate) has_non_null: bool,
    /// True when `known_range` already populated exact `MinMax::Signed64` bounds so row ingestion
    /// can skip redundant min/max updates.
    pub(crate) has_exact_minmax: bool,
    pub(crate) minmax: MinMax,
    pub(crate) exact_values: ExactValues,
    pub(crate) exact_bitset: ExactBitset,
    pub(crate) bloom: WordBloom,
    pub(crate) symbol_cache: SymbolFilterCache,
}

impl FilterData {
    fn new(spec: &RuntimeFilterSpec, allocator: &QdbAllocator) -> Self {
        let exact_width = exact_value_width(spec);
        Self {
            build_rows: 0,
            distinct_keys: 0,
            probe_row_bound: -1,
            build_hints: 0,
            bypass_reason: BYPASS_REASON_NONE,
            has_null: false,
            has_non_null: false,
            has_exact_minmax: false,
            minmax: MinMax::None,
            exact_values: ExactValues::new(exact_width, allocator),
            exact_bitset: ExactBitset::empty(allocator),
            bloom: WordBloom::empty(allocator),
            symbol_cache: SymbolFilterCache::new(allocator),
        }
    }

    fn reset(&mut self, spec: &RuntimeFilterSpec) {
        self.build_rows = 0;
        self.distinct_keys = 0;
        self.bypass_reason = BYPASS_REASON_NONE;
        self.has_null = false;
        self.has_non_null = false;
        self.has_exact_minmax = false;
        self.minmax = MinMax::None;
        let width = exact_value_width(spec);
        self.exact_values.reset(width);
        if !spec.is_single_key() || !supports_exact_values(spec.primary_type()) {
            self.exact_values.mark_overflowed();
        }
        self.exact_bitset.clear_and_free();
        self.bloom.clear_and_free();
        self.symbol_cache.clear();
    }

    fn reset_and_free(&mut self) {
        self.build_rows = 0;
        self.distinct_keys = 0;
        self.bypass_reason = BYPASS_REASON_NONE;
        self.has_null = false;
        self.has_non_null = false;
        self.has_exact_minmax = false;
        self.minmax = MinMax::None;
        self.exact_values.mark_overflowed();
        self.exact_bitset.clear_and_free();
        self.bloom.clear_and_free();
        self.symbol_cache.clear_and_free();
    }

    fn renew(&mut self, spec: &RuntimeFilterSpec, excess: &mut Excess) {
        self.build_rows = 0;
        self.distinct_keys = 0;
        self.probe_row_bound = -1;
        self.build_hints = 0;
        self.bypass_reason = BYPASS_REASON_NONE;
        self.has_null = false;
        self.has_non_null = false;
        self.has_exact_minmax = false;
        self.minmax = MinMax::None;
        self.exact_values.renew(excess);
        self.exact_values.reset(exact_value_width(spec));
        if !spec.is_single_key() || !supports_exact_values(spec.primary_type()) {
            self.exact_values.mark_overflowed();
        }
        self.exact_bitset.renew(excess);
        self.bloom.renew(excess);
        self.symbol_cache.renew(excess);
    }
}

#[inline(always)]
fn should_bypass_for_cost(build_rows: usize, probe_row_bound: i64, build_hints: i32) -> bool {
    (probe_row_bound > 0 && build_rows as i64 >= probe_row_bound)
        || ((build_hints & BUILD_HINT_UNFILTERED) != 0
            && build_rows >= UNFILTERED_BUILD_BLOOM_LIMIT)
}

/// Returns the fixed byte width stored in [`ExactValues`] for `spec`, or `0` for UTF-8 text.
fn exact_value_width(spec: &RuntimeFilterSpec) -> usize {
    if !spec.is_single_key() {
        return 0;
    }
    let ty = spec.primary_type();
    if ty.is_text() {
        0
    } else {
        ty.fixed_width().unwrap_or(0)
    }
}

/// Whether `ExactValues` is supported for single-key type `ty`.
pub(crate) fn supports_exact_values(ty: SqlType) -> bool {
    !matches!(ty.tag(), tag::BINARY | tag::ARRAY | tag::NULL)
}

/// Whether `ty` produces usable [`MinMax`] range bounds.
pub(crate) fn supports_minmax(ty: SqlType) -> bool {
    !matches!(
        ty.tag(),
        tag::LONG256
            | tag::GEOBYTE
            | tag::GEOSHORT
            | tag::GEOINT
            | tag::GEOLONG
            | tag::BINARY
            | tag::ARRAY
            | tag::INTERVAL
            | tag::NULL
    )
}

/// Per-execution runtime dynamic filter built from a hash join's build side and probed
/// lock-free across all probe drivers (and Level 1/2/3/4 pushdown consumers).
pub struct RuntimeFilter {
    allocator: QdbAllocator,
    tier: Tier,
    spec: RuntimeFilterSpec,
    state: AtomicI32,
    generation: AtomicU64,
    data: UnsafeCell<FilterData>,
    write_lock: Mutex<()>,
}

// SAFETY: `FilterData` is mutated exclusively while `state == Unbuilt` (guarded by `write_lock`
// or during `JoinBuild` merge before probe drivers start) and read immutably after `Release`
// publication (except `symbol_cache`, which uses internal `Mutex` + `AtomicU8` synchronization).
unsafe impl Send for RuntimeFilter {}
// SAFETY: as above.
unsafe impl Sync for RuntimeFilter {}

/// Worker-local accumulator produced when populating a [`RuntimeFilter`] in parallel during
/// `JoinBuild::Merge` and reduced on the coordinator thread before publishing.
pub struct FilterPartial {
    pub has_null: bool,
    pub has_non_null: bool,
    pub minmax: MinMax,
    pub exact_values: ExactValues,
}

impl FilterPartial {
    pub fn new(spec: &RuntimeFilterSpec, allocator: &QdbAllocator) -> Self {
        let mut exact_values = ExactValues::new(exact_value_width(spec), allocator);
        if !spec.is_single_key() || !supports_exact_values(spec.primary_type()) {
            exact_values.mark_overflowed();
        }
        Self {
            has_null: false,
            has_non_null: false,
            minmax: MinMax::None,
            exact_values,
        }
    }
}

/// Plan returned by [`RuntimeFilter::begin_join_build`] telling `JoinBuild::Merge` whether
/// build rows still need to be scanned into the filter or the filter is already finalized.
#[derive(Copy, Clone, Debug, PartialEq, Eq)]
pub enum JoinBuildPlan {
    /// Filter is already finalized (e.g. `Empty`, `Bypassed`, null-only `Ready`, or `MinMaxOnly`
    /// from precomputed `KeyRange`). No row scan needed.
    Done,
    /// Scan build rows into the filter's active `ExactBitset` / `WordBloom` and/or `MinMax`.
    ScanRows,
}

impl RuntimeFilter {
    pub fn new(spec: RuntimeFilterSpec, allocator: &QdbAllocator) -> Self {
        Self::with_tier(spec, Tier::detect(), allocator)
    }

    pub fn with_tier(spec: RuntimeFilterSpec, tier: Tier, allocator: &QdbAllocator) -> Self {
        let mut data = FilterData::new(&spec, allocator);
        if !spec.is_single_key() || !supports_exact_values(spec.primary_type()) {
            data.exact_values.mark_overflowed();
        }
        Self {
            allocator: allocator.clone(),
            tier,
            spec,
            state: AtomicI32::new(FilterState::Unbuilt as i32),
            generation: AtomicU64::new(1),
            data: UnsafeCell::new(data),
            write_lock: Mutex::new(()),
        }
    }

    #[inline(always)]
    pub(crate) fn generation(&self) -> u64 {
        self.generation.load(Ordering::Relaxed)
    }

    #[inline(always)]
    fn publish_state(&self, state: FilterState) {
        self.generation.fetch_add(1, Ordering::Relaxed);
        self.state.store(state as i32, Ordering::Release);
    }

    #[inline(always)]
    pub fn allocator(&self) -> &QdbAllocator {
        &self.allocator
    }

    #[inline(always)]
    pub fn tier(&self) -> Tier {
        self.tier
    }

    #[inline(always)]
    pub fn spec(&self) -> &RuntimeFilterSpec {
        &self.spec
    }

    #[inline(always)]
    pub fn state(&self) -> FilterState {
        FilterState::from_i32(self.state.load(Ordering::Acquire))
    }

    /// Resets the filter back to `Unbuilt` for pooled cursor / `toTop()` reuse, releasing buffers
    /// according to `excess`. Must be called only when no probe drivers are active.
    pub fn renew_in_place(&self, excess: &mut Excess) {
        let _guard = self
            .write_lock
            .lock()
            .unwrap_or_else(PoisonError::into_inner);
        self.publish_state(FilterState::Unbuilt);
        // SAFETY: `write_lock` excludes writers and the caller guarantees no concurrent probes.
        let data = unsafe { &mut *self.data.get() };
        data.renew(&self.spec, excess);
    }

    /// Marks an `Unbuilt` filter `Empty` (0 build rows -> short-circuit probes immediately, 0
    /// bytes). Rejects calling after publication so concurrent readers never observe mutation.
    pub fn set_empty(&self) -> KernelResult<()> {
        let _guard = self
            .write_lock
            .lock()
            .unwrap_or_else(PoisonError::into_inner);
        if self.state.load(Ordering::Acquire) != FilterState::Unbuilt as i32 {
            return Err(KernelError::invalid(
                "cannot mark an already built runtime filter empty",
            ));
        }
        // SAFETY: `write_lock` held while transitioning from `Unbuilt` to `Empty`.
        let data = unsafe { &mut *self.data.get() };
        data.reset_and_free();
        self.publish_state(FilterState::Empty);
        Ok(())
    }

    /// Stores probe-size and build-side hints before `JoinBuild::Merge` runs `plan_runtime_filters`.
    /// Safe to call only while `state == Unbuilt`.
    pub fn set_build_hints(&self, probe_row_bound: i64, flags: i32) {
        let _guard = self
            .write_lock
            .lock()
            .unwrap_or_else(PoisonError::into_inner);
        if self.state.load(Ordering::Acquire) != FilterState::Unbuilt as i32 {
            return;
        }
        // SAFETY: `write_lock` held while `state == Unbuilt`.
        let data = unsafe { &mut *self.data.get() };
        data.probe_row_bound = probe_row_bound;
        data.build_hints = flags;
    }

    /// Marks the filter `Bypassed` (pass-all, zero probe work). Releases any buffered filter
    /// structures immediately when called while still `Unbuilt` (before probe readers exist).
    pub fn set_bypassed(&self) {
        let _guard = self
            .write_lock
            .lock()
            .unwrap_or_else(PoisonError::into_inner);
        let prev = self.state.load(Ordering::Acquire);
        if prev == FilterState::Unbuilt as i32 {
            // SAFETY: `write_lock` held and state is still `Unbuilt`, so no concurrent probe readers exist.
            let data = unsafe { &mut *self.data.get() };
            data.reset_and_free();
        }
        self.publish_state(FilterState::Bypassed);
    }

    /// Marks the filter `Bypassed` and unconditionally releases all filter memory.
    ///
    /// # Safety
    /// Caller guarantees no probe drivers have started reading this filter yet (called exclusively
    /// during `JoinBuild::Merge` before the build completes).
    pub(crate) unsafe fn bypass_and_free_before_publish(&self) {
        let _guard = self
            .write_lock
            .lock()
            .unwrap_or_else(PoisonError::into_inner);
        // SAFETY: forwarded to the caller; `write_lock` serializes mutations before publication.
        let data = unsafe { &mut *self.data.get() };
        data.reset_and_free();
        self.publish_state(FilterState::Bypassed);
    }

    /// Returns a statistics snapshot of the filter.
    pub fn stats(&self) -> FilterStats {
        let state = self.state();
        if matches!(state, FilterState::Unbuilt | FilterState::Empty) {
            return FilterStats { state: state as i32, ..FilterStats::default() };
        }
        if state == FilterState::Bypassed {
            let _guard = self
                .write_lock
                .lock()
                .unwrap_or_else(PoisonError::into_inner);
            // SAFETY: `write_lock` serializes access to `data` when bypassed.
            let data = unsafe { &*self.data.get() };
            return FilterStats {
                state: state as i32,
                build_rows: data.build_rows,
                distinct_keys: data.distinct_keys,
                bypass_reason: data.bypass_reason,
                ..FilterStats::default()
            };
        }
        // SAFETY: `state` Acquire load observed publication (`Ready` or `MinMaxOnly`).
        let data = unsafe { &*self.data.get() };
        FilterStats {
            state: state as i32,
            has_null: data.has_null as i32,
            has_minmax: data.minmax.has_bounds() as i32,
            exact_value_count: if data.exact_values.is_valid() {
                data.exact_values.count() as i32
            } else {
                0
            },
            build_rows: data.build_rows,
            distinct_keys: data.distinct_keys,
            bloom_bytes: data.bloom.bytes() as u64,
            bitset_bytes: data.exact_bitset.bytes() as u64,
            has_non_null: data.has_non_null as i32,
            bypass_reason: BYPASS_REASON_NONE,
        }
    }

    /// Returns `(has_null, &MinMax)` when the filter is published (`Ready` or `MinMaxOnly`).
    pub fn minmax(&self) -> Option<(bool, &MinMax)> {
        let state = self.state();
        if !matches!(state, FilterState::Ready | FilterState::MinMaxOnly) {
            return None;
        }
        // SAFETY: `state` Acquire load observed publication.
        let data = unsafe { &*self.data.get() };
        Some((data.has_null, &data.minmax))
    }

    /// Returns a reference to [`ExactValues`] when published and non-overflowed (`<= 64` values).
    pub fn exact_values(&self) -> Option<&ExactValues> {
        let state = self.state();
        if !matches!(state, FilterState::Ready | FilterState::MinMaxOnly) {
            return None;
        }
        // SAFETY: `state` Acquire load observed publication.
        let data = unsafe { &*self.data.get() };
        (data.exact_values.is_valid() && data.exact_values.count() > 0)
            .then_some(&data.exact_values)
    }

    /// Returns whether a NULL key passes this filter (useful for Level 2 Parquet `isNullMatching`
    /// and `DictionaryFilter`).
    pub fn passes_null(&self) -> bool {
        let state = self.state();
        match state {
            FilterState::Empty => false,
            FilterState::Bypassed => true,
            FilterState::Unbuilt => true,
            FilterState::Ready | FilterState::MinMaxOnly => {
                // SAFETY: `state` Acquire load observed publication.
                let data = unsafe { &*self.data.get() };
                self.spec.all_keys_null_equal() && data.has_null
            }
        }
    }

    /// Returns whether the integer value `0` (also `false` for `BOOLEAN`) may match this filter.
    /// Used for non-nullable types (`BOOLEAN`, `BYTE`, `SHORT`) where absent/null storage slots
    /// materialize as `0`/`false`.
    #[inline]
    pub fn passes_zero_value(&self) -> bool {
        match self.state() {
            FilterState::Empty => false,
            FilterState::Bypassed | FilterState::Unbuilt => true,
            FilterState::Ready | FilterState::MinMaxOnly => {
                // SAFETY: `state` Acquire load observed publication.
                let data = unsafe { &*self.data.get() };
                if !data.has_non_null {
                    return false;
                }
                if data.exact_bitset.is_active() {
                    return data.exact_bitset.contains_raw(0);
                }
                match data.minmax {
                    MinMax::Signed64 { min, max } => {
                        if 0 < min || 0 > max {
                            return false;
                        }
                        if data.exact_values.is_valid() && data.exact_values.count() > 0 {
                            let w = data.exact_values.value_width();
                            if w > 0 && w <= 8 {
                                let zero = [0u8; 8];
                                return data
                                    .exact_values
                                    .data()
                                    .chunks_exact(w)
                                    .any(|c| c == &zero[..w]);
                            }
                        }
                    }
                    MinMax::Float64 { .. } if !data.minmax.contains_float64(0.0) => {
                        return false;
                    }
                    _ => {}
                }
                if data.bloom.is_active() {
                    return data.bloom.probe_hash(hash_word(0));
                }
                true
            }
        }
    }

    /// Returns whether at least one non-NULL build key was observed (false for null-only builds).
    #[inline(always)]
    pub fn has_non_null(&self) -> bool {
        let state = self.state();
        if !matches!(state, FilterState::Ready | FilterState::MinMaxOnly) {
            return state == FilterState::Bypassed;
        }
        // SAFETY: `state` Acquire load observed publication.
        let data = unsafe { &*self.data.get() };
        data.has_non_null
    }

    /// Probes a single sign-extended integer / temporal / decimal<=64 word against this filter's
    /// published `ExactBitset` or `WordBloom`. Returns `true` conservatively when `MinMaxOnly` /
    /// `Bypassed` / `Unbuilt`.
    #[inline]
    pub fn contains_int_word(&self, word: u64) -> bool {
        match self.state() {
            FilterState::Empty => false,
            FilterState::Bypassed | FilterState::Unbuilt | FilterState::MinMaxOnly => true,
            FilterState::Ready => {
                // SAFETY: `state` Acquire load observed publication.
                let data = unsafe { &*self.data.get() };
                if !data.has_non_null {
                    return false;
                }
                if data.exact_bitset.is_active() {
                    data.exact_bitset.contains_raw(word)
                } else if data.bloom.is_active() {
                    data.bloom.probe_hash(hash_word(word))
                } else {
                    true
                }
            }
        }
    }

    /// Probes raw IEEE-754 float/double bit representation (`f32::to_bits() as u64` or
    /// `f64::to_bits()`) against this filter's published `WordBloom`.
    #[inline]
    pub fn contains_float_bits(&self, bits: u64) -> bool {
        match self.state() {
            FilterState::Empty => false,
            FilterState::Bypassed | FilterState::Unbuilt | FilterState::MinMaxOnly => true,
            FilterState::Ready => {
                // SAFETY: `state` Acquire load observed publication.
                let data = unsafe { &*self.data.get() };
                if !data.has_non_null {
                    return false;
                }
                if data.bloom.is_active() {
                    data.bloom.probe_hash(hash_word(bits))
                } else {
                    true
                }
            }
        }
    }

    /// Probes a canonical UTF-8 byte slice against this filter's published `ExactValues` or
    /// `WordBloom`.
    #[inline]
    pub fn contains_utf8(&self, bytes: &[u8]) -> bool {
        match self.state() {
            FilterState::Empty => false,
            FilterState::Bypassed | FilterState::Unbuilt | FilterState::MinMaxOnly => true,
            FilterState::Ready => {
                // SAFETY: `state` Acquire load observed publication.
                let data = unsafe { &*self.data.get() };
                if !data.has_non_null {
                    return false;
                }
                if data.exact_values.is_valid() && data.exact_values.count() > 0 {
                    data.exact_values.contains_utf8(bytes)
                } else if data.bloom.is_active() {
                    data.bloom.probe_hash(hash_var(bytes))
                } else {
                    true
                }
            }
        }
    }

    /// Probes a 128-bit pair (`UUID`/`LONG128` `[lo, hi]` or `DECIMAL128` `[hi, lo]`) against this
    /// filter's published `WordBloom`.
    #[inline]
    pub fn contains_pair_words(&self, words: [u64; 2]) -> bool {
        match self.state() {
            FilterState::Empty => false,
            FilterState::Bypassed | FilterState::Unbuilt | FilterState::MinMaxOnly => true,
            FilterState::Ready => {
                // SAFETY: `state` Acquire load observed publication.
                let data = unsafe { &*self.data.get() };
                if !data.has_non_null {
                    return false;
                }
                if data.bloom.is_active() {
                    data.bloom.probe_hash(hash_pair_words(words))
                } else {
                    true
                }
            }
        }
    }

    /// Probes a 256-bit quad (`DECIMAL256` `[hh, hl, lh, ll]` or `LONG256`) against this filter's
    /// published `WordBloom`.
    #[inline]
    pub fn contains_quad_words(&self, words: [u64; 4]) -> bool {
        match self.state() {
            FilterState::Empty => false,
            FilterState::Bypassed | FilterState::Unbuilt | FilterState::MinMaxOnly => true,
            FilterState::Ready => {
                // SAFETY: `state` Acquire load observed publication.
                let data = unsafe { &*self.data.get() };
                if !data.has_non_null {
                    return false;
                }
                if data.bloom.is_active() {
                    data.bloom.probe_hash(hash_quad_words(words))
                } else {
                    true
                }
            }
        }
    }

    /// Internal accessor for finalized `FilterData` (caller must already have observed
    /// `Ready` or `MinMaxOnly` via `self.state()`).
    #[inline(always)]
    pub(crate) unsafe fn published_data(&self) -> &FilterData {
        // SAFETY: forwarded to the caller.
        unsafe { &*self.data.get() }
    }

    // -------------------------------------------------------------------------
    // JoinBuild::Merge integration API (single-threaded & parallel merge hooks)
    // -------------------------------------------------------------------------

    /// Populates a single-key `SYMBOL` filter directly from `JoinBuild`'s merged `seen` symbol
    /// bitset in `O(distinct_build_symbols)` time (zero scan over build rows!).
    ///
    /// # Safety
    /// `build_symbols` (if `Some`) is a live, valid dictionary for this build.
    #[cfg(test)]
    pub unsafe fn populate_from_seen_symbols(
        &self,
        build_rows: usize,
        has_null: bool,
        build_symbols: Option<&Symbols>,
        seen: &[u64],
    ) -> KernelResult<()> {
        // SAFETY: forwarded to caller.
        unsafe {
            self.populate_from_seen_symbols_with_budget(
                build_rows,
                has_null,
                build_symbols,
                seen,
                usize::MAX,
            )
        }
    }

    /// Populates a single-key `SYMBOL` filter directly from `JoinBuild`'s merged `seen` symbol
    /// bitset while honoring `max_bytes` and cost-based bypass hints.
    ///
    /// # Safety
    /// `build_symbols` (if `Some`) is a live, valid dictionary for this build.
    pub unsafe fn populate_from_seen_symbols_with_budget(
        &self,
        build_rows: usize,
        has_null: bool,
        build_symbols: Option<&Symbols>,
        seen: &[u64],
        max_bytes: usize,
    ) -> KernelResult<()> {
        let _guard = self
            .write_lock
            .lock()
            .unwrap_or_else(PoisonError::into_inner);
        if self.state.load(Ordering::Acquire) != FilterState::Unbuilt as i32 {
            return Ok(());
        }
        // SAFETY: `write_lock` held and state is `Unbuilt`.
        let data = unsafe { &mut *self.data.get() };
        let probe_row_bound = data.probe_row_bound;
        let build_hints = data.build_hints;
        data.reset(&self.spec);
        data.build_rows = build_rows as u64;
        if build_rows == 0 {
            self.publish_state(FilterState::Empty);
            return Ok(());
        }
        if should_bypass_for_cost(build_rows, probe_row_bound, build_hints) {
            data.bypass_reason = BYPASS_REASON_COST;
            self.publish_state(FilterState::Bypassed);
            return Ok(());
        }

        let Some(symbols) = build_symbols else {
            // Absent build dictionary on a non-empty build: every build SYMBOL row reads as NULL.
            data.has_null = true;
            data.has_non_null = false;
            data.distinct_keys = 1;
            let final_state = if self.spec.primary_is_null_equal() {
                FilterState::Ready
            } else {
                FilterState::Empty
            };
            self.publish_state(final_state);
            return Ok(());
        };

        let seen_bits: usize = seen.iter().map(|w| w.count_ones() as usize).sum();
        data.has_null = has_null;
        if seen_bits == 0 {
            data.has_non_null = false;
            data.distinct_keys = u64::from(has_null);
            let final_state = if has_null && self.spec.primary_is_null_equal() {
                FilterState::Ready
            } else {
                FilterState::Empty
            };
            self.publish_state(final_state);
            return Ok(());
        }

        let sym_count = symbols.count();
        let has_bloom = data
            .bloom
            .prepare_with_budget(seen_bits, &self.allocator, max_bytes);
        let mut utf8_buf = AcVec::new_in(self.allocator.clone());
        let mut hashes = [0u64; CHUNK];
        let mut hash_len = 0usize;
        let mut non_null_seen = 0usize;
        let mut oom_utf8 = false;
        let mut track_exact = data.exact_values.is_valid();
        'words: for (word_idx, &word) in seen.iter().enumerate() {
            let mut bits = word;
            while bits != 0 {
                let bit = bits.trailing_zeros();
                bits &= bits - 1;
                let sym_id = (word_idx * 64) as u32 + bit;
                if sym_id >= sym_count {
                    // Out-of-range symbol ID reads as NULL in QuestDB.
                    data.has_null = true;
                    continue;
                }
                // SAFETY: forwarded to the caller.
                let view = unsafe { symbols.text(sym_id as i32) }?;
                if view.is_null() {
                    data.has_null = true;
                    continue;
                }
                // SAFETY: `view` is a live non-NULL UTF-16 slice into `symbols`.
                let units = Utf16::bytes(unsafe { view.units::<Utf16>() });
                if utf16_bytes_to_canonical_utf8(units, &mut utf8_buf).is_err() {
                    let _ = take_last_alloc_error();
                    oom_utf8 = true;
                    break 'words;
                }
                non_null_seen += 1;
                data.minmax.update_utf8(&utf8_buf);
                if track_exact {
                    data.exact_values.insert_utf8(&utf8_buf);
                    track_exact = data.exact_values.is_valid();
                }
                if has_bloom {
                    hashes[hash_len] = hash_var(&utf8_buf);
                    hash_len += 1;
                    if hash_len == CHUNK {
                        data.bloom.insert_hashes(&hashes);
                        hash_len = 0;
                    }
                }
            }
        }
        if has_bloom && hash_len > 0 && !oom_utf8 {
            data.bloom.insert_hashes(&hashes[..hash_len]);
        }
        drop(utf8_buf);

        if oom_utf8 {
            // Incomplete scan due to OOM on UTF-8 scratch -> drop partial structures and Bypass!
            data.reset(&self.spec);
            self.publish_state(FilterState::Bypassed);
            return Ok(());
        }

        data.has_non_null = non_null_seen > 0;
        data.distinct_keys = non_null_seen as u64 + u64::from(data.has_null);
        if non_null_seen == 0 {
            data.bloom.clear_and_free();
            data.exact_values.mark_overflowed();
            let final_state = if data.has_null && self.spec.primary_is_null_equal() {
                FilterState::Ready
            } else {
                FilterState::Empty
            };
            self.publish_state(final_state);
            return Ok(());
        }

        data.symbol_cache.capture_build_seen(symbols, seen);
        let final_state =
            if has_bloom || (data.exact_values.is_valid() && data.exact_values.count() > 0) {
                FilterState::Ready
            } else if data.minmax.has_bounds() {
                FilterState::MinMaxOnly
            } else {
                FilterState::Bypassed
            };
        self.publish_state(final_state);
        Ok(())
    }

    /// Prepares this filter at the start of `JoinBuild::Merge` (once `build_rows` and optional
    /// precomputed `known_range` are known).
    ///
    /// Returns [`JoinBuildPlan::Done`] if the filter was immediately finalized (`Empty`,
    /// `Bypassed`, null-only `Ready`, or `MinMaxOnly`), or [`JoinBuildPlan::ScanRows`] if the
    /// caller should ingest build rows via [`Self::ingest_join_run_with_buf`] (single-thread) or
    /// [`Self::ingest_join_run_atomic_with_buf`] (parallel) and then call [`Self::finish_join_build`].
    #[cfg(test)]
    pub fn begin_join_build(
        &self,
        build_rows: usize,
        known_range: Option<KeyRange>,
    ) -> JoinBuildPlan {
        self.begin_join_build_with_budget(build_rows, known_range, usize::MAX)
    }

    /// Like `begin_join_build`, honoring `max_bytes` for Bloom/bitset memory and skipping Bloom
    /// construction when build-side cost hints indicate the filter cannot pay off.
    pub fn begin_join_build_with_budget(
        &self,
        build_rows: usize,
        known_range: Option<KeyRange>,
        max_bytes: usize,
    ) -> JoinBuildPlan {
        let _guard = self
            .write_lock
            .lock()
            .unwrap_or_else(PoisonError::into_inner);
        if self.state.load(Ordering::Acquire) != FilterState::Unbuilt as i32 {
            return JoinBuildPlan::Done;
        }
        // SAFETY: `write_lock` held while `state == Unbuilt`.
        let data = unsafe { &mut *self.data.get() };
        let probe_row_bound = data.probe_row_bound;
        let build_hints = data.build_hints;
        data.reset(&self.spec);
        data.build_rows = build_rows as u64;

        if build_rows == 0 {
            self.publish_state(FilterState::Empty);
            return JoinBuildPlan::Done;
        }

        let is_cost_bypass = should_bypass_for_cost(build_rows, probe_row_bound, build_hints);
        if is_cost_bypass {
            let has_pruning = (build_hints & BUILD_HINT_HAS_PRUNING) != 0;
            if has_pruning && self.spec.is_single_key() {
                let ty = self.spec.primary_type();
                if let Some(range) = known_range {
                    if has_exact_key_range(ty) {
                        let has_null = is_nullable_type(ty)
                            && self.spec.primary_is_null_equal()
                            && range.has_sentinel;
                        data.has_null = has_null;
                        if range.is_empty() {
                            let final_state = if has_null && self.spec.primary_is_null_equal() {
                                data.distinct_keys = 1;
                                FilterState::Ready
                            } else {
                                FilterState::Empty
                            };
                            self.publish_state(final_state);
                            return JoinBuildPlan::Done;
                        }
                        data.has_non_null = true;
                        data.has_exact_minmax = true;
                        data.minmax = MinMax::Signed64 { min: range.min, max: range.max };
                        data.distinct_keys = build_rows as u64;
                        self.publish_state(FilterState::MinMaxOnly);
                        return JoinBuildPlan::Done;
                    }
                }
            }
            data.bypass_reason = BYPASS_REASON_COST;
            self.publish_state(FilterState::Bypassed);
            return JoinBuildPlan::Done;
        }

        if self.spec.is_single_key() {
            let ty = self.spec.primary_type();
            // Fast path 1: precomputed `KeyRange` from `JoinBuild`'s 1-key integer `Collected`.
            // Only valid for types where `KeyShape::sentinel()` equals the type's NULL sentinel
            // (so `DECIMAL8/16/32` scan rows instead of treating `i8/i16/i32::MIN` as non-NULL).
            if let Some(range) = known_range {
                if has_exact_key_range(ty) {
                    let has_null = is_nullable_type(ty)
                        && self.spec.primary_is_null_equal()
                        && range.has_sentinel;
                    data.has_null = has_null;
                    if range.is_empty() {
                        let final_state = if has_null && self.spec.primary_is_null_equal() {
                            data.distinct_keys = 1;
                            FilterState::Ready
                        } else {
                            FilterState::Empty
                        };
                        self.publish_state(final_state);
                        return JoinBuildPlan::Done;
                    }
                    data.has_non_null = true;
                    data.has_exact_minmax = true;
                    data.minmax = MinMax::Signed64 { min: range.min, max: range.max };
                    let dist = range.distance();
                    if ExactBitset::is_dense(dist, build_rows)
                        && data
                            .exact_bitset
                            .prepare_with_budget(range.min as u64, dist, max_bytes)
                    {
                        return JoinBuildPlan::ScanRows;
                    }
                    if build_rows <= MAX_BLOOM_KEYS
                        && data
                            .bloom
                            .prepare_with_budget(build_rows, &self.allocator, max_bytes)
                    {
                        return JoinBuildPlan::ScanRows;
                    }
                    // Too many keys or OOM -> keep exact precomputed Min/Max (0 leaked bytes)!
                    self.publish_state(FilterState::MinMaxOnly);
                    return JoinBuildPlan::Done;
                }
            }

            // Fast path 2: fixed tiny-domain types (`BOOLEAN`, `BYTE`, `SHORT`, `CHAR`) always
            // fit in an L1-resident ExactBitset (`<= 8 KiB`, 0% FPP, 0 hashing).
            let fixed_domain: Option<(u64, u64)> = match ty.tag() {
                tag::BOOLEAN => Some((0, 1)),
                tag::BYTE => Some((i8::MIN as i64 as u64, 255)),
                tag::SHORT => Some((i16::MIN as i64 as u64, 65_535)),
                tag::CHAR => Some((1, 65_534)),
                _ => None,
            };
            if let Some((min_raw, span)) = fixed_domain {
                if data
                    .exact_bitset
                    .prepare_with_budget(min_raw, span, max_bytes)
                {
                    return JoinBuildPlan::ScanRows;
                }
                // OOM on bitset -> still scan for Min/Max if possible!
                return JoinBuildPlan::ScanRows;
            }

            // General single-key type: prepare Bloom if within key budget.
            if build_rows <= MAX_BLOOM_KEYS {
                let _ = data
                    .bloom
                    .prepare_with_budget(build_rows, &self.allocator, max_bytes);
            }
            if data.bloom.is_active() || supports_minmax(ty) || supports_exact_values(ty) {
                return JoinBuildPlan::ScanRows;
            }
            // No Bloom (OOM or >8M keys) and type has no usable Min/Max -> Bypass immediately!
            data.bypass_reason = if build_rows > MAX_BLOOM_KEYS {
                BYPASS_REASON_CARDINALITY
            } else {
                BYPASS_REASON_NONE
            };
            self.publish_state(FilterState::Bypassed);
            return JoinBuildPlan::Done;
        }

        // Composite-key filter (`key_count >= 2`): Bloom only (no range bounds).
        if build_rows <= MAX_BLOOM_KEYS
            && data
                .bloom
                .prepare_with_budget(build_rows, &self.allocator, max_bytes)
        {
            return JoinBuildPlan::ScanRows;
        }
        data.bypass_reason = if build_rows > MAX_BLOOM_KEYS {
            BYPASS_REASON_CARDINALITY
        } else {
            BYPASS_REASON_NONE
        };
        self.publish_state(FilterState::Bypassed);
        JoinBuildPlan::Done
    }

    /// Single-threaded non-atomic ingestion of a contiguous `JoinBuild` [`RowRun`] (zero atomics!).
    ///
    /// # Safety
    /// `run` holds `run.rows` valid rows of stride `stride` whose key fields match `fields`, and
    /// `key_symbols` (one per key in `fields`) point to live dictionaries for `SYMBOL` keys.
    /// Must be called only between [`Self::begin_join_build`] and [`Self::finish_join_build`].
    #[cfg(test)]
    pub unsafe fn ingest_join_run(
        &self,
        run: RowRun,
        stride: usize,
        fields: &[Field],
        key_symbols: &[Option<Symbols>],
    ) -> KernelResult<()> {
        let mut utf8_buf = AcVec::new_in(self.allocator.clone());
        // SAFETY: forwarded to the caller.
        unsafe { self.ingest_join_run_with_buf(run, stride, fields, key_symbols, &mut utf8_buf) }
    }

    /// Single-threaded non-atomic ingestion reusing a caller-owned `utf8_buf` across runs.
    ///
    /// # Safety
    /// `run` holds `run.rows` valid rows of stride `stride` whose key fields match `fields`, and
    /// `key_symbols` (one per key in `fields`) point to live dictionaries for `SYMBOL` keys.
    /// Must be called only between [`Self::begin_join_build`] and [`Self::finish_join_build`].
    pub(crate) unsafe fn ingest_join_run_with_buf(
        &self,
        run: RowRun,
        stride: usize,
        fields: &[Field],
        key_symbols: &[Option<Symbols>],
        utf8_buf: &mut AcVec<u8>,
    ) -> KernelResult<()> {
        // SAFETY: called exclusively by single-threaded merge while `state == Unbuilt`.
        let data = unsafe { &mut *self.data.get() };
        let sink = ExclusiveSink {
            bitset: data
                .exact_bitset
                .is_active()
                .then_some(&mut data.exact_bitset),
            bloom: data.bloom.is_active().then_some(&mut data.bloom),
        };
        if self.spec.is_single_key() {
            let ty = self.spec.primary_type();
            let field = fields[0];
            let sym = key_symbols.first().copied().flatten();
            // SAFETY: forwarded to the caller.
            unsafe {
                ingest_single_run_impl(
                    self.tier,
                    run,
                    stride,
                    field,
                    ty,
                    sym,
                    data.has_exact_minmax,
                    &mut data.has_null,
                    &mut data.has_non_null,
                    &mut data.minmax,
                    &mut data.exact_values,
                    sink,
                    utf8_buf,
                )?;
            }
        } else {
            // SAFETY: forwarded to the caller.
            unsafe {
                ingest_composite_run_impl(
                    run,
                    stride,
                    fields,
                    self.spec.keys(),
                    key_symbols,
                    &mut data.has_null,
                    &mut data.has_non_null,
                    sink,
                    utf8_buf,
                )?;
            }
        }
        Ok(())
    }

    /// Parallel lock-free ingestion of a `JoinBuild` [`RowRun`] into the pre-allocated Bloom /
    /// ExactBitset, accumulating worker-local `MinMax` and `ExactValues` into `partial`.
    ///
    /// # Safety
    /// Same as [`Self::ingest_join_run`]. Multiple worker threads may call this concurrently
    /// between [`Self::begin_join_build`] and [`Self::finish_join_build`].
    #[cfg(test)]
    pub unsafe fn ingest_join_run_atomic(
        &self,
        run: RowRun,
        stride: usize,
        fields: &[Field],
        key_symbols: &[Option<Symbols>],
        partial: &mut FilterPartial,
    ) -> KernelResult<()> {
        let mut utf8_buf = AcVec::new_in(self.allocator.clone());
        // SAFETY: forwarded to the caller.
        unsafe {
            self.ingest_join_run_atomic_with_buf(
                run,
                stride,
                fields,
                key_symbols,
                partial,
                &mut utf8_buf,
            )
        }
    }

    /// Parallel lock-free ingestion reusing a caller-owned `utf8_buf` across runs.
    ///
    /// # Safety
    /// Same as [`Self::ingest_join_run_with_buf`]. Multiple worker threads may call this
    /// concurrently between [`Self::begin_join_build`] and [`Self::finish_join_build`].
    pub(crate) unsafe fn ingest_join_run_atomic_with_buf(
        &self,
        run: RowRun,
        stride: usize,
        fields: &[Field],
        key_symbols: &[Option<Symbols>],
        partial: &mut FilterPartial,
        utf8_buf: &mut AcVec<u8>,
    ) -> KernelResult<()> {
        // SAFETY: `exact_bitset` and `bloom` backing buffers are fixed and only mutated through
        // relaxed atomics during parallel merge while `state == Unbuilt`.
        let data = unsafe { &*self.data.get() };
        let sink = AtomicSink {
            bitset: data.exact_bitset.is_active().then_some(&data.exact_bitset),
            bloom: data.bloom.is_active().then_some(&data.bloom),
        };
        if self.spec.is_single_key() {
            let ty = self.spec.primary_type();
            let field = fields[0];
            let sym = key_symbols.first().copied().flatten();
            // SAFETY: forwarded to the caller.
            unsafe {
                ingest_single_run_impl(
                    self.tier,
                    run,
                    stride,
                    field,
                    ty,
                    sym,
                    data.has_exact_minmax,
                    &mut partial.has_null,
                    &mut partial.has_non_null,
                    &mut partial.minmax,
                    &mut partial.exact_values,
                    sink,
                    utf8_buf,
                )?;
            }
        } else {
            // SAFETY: forwarded to the caller.
            unsafe {
                ingest_composite_run_impl(
                    run,
                    stride,
                    fields,
                    self.spec.keys(),
                    key_symbols,
                    &mut partial.has_null,
                    &mut partial.has_non_null,
                    sink,
                    utf8_buf,
                )?;
            }
        }
        Ok(())
    }

    /// Merges one worker [`FilterPartial`] on the single merge-coordinator thread before
    /// [`Self::finish_join_build`].
    pub fn merge_partial(&self, partial: &FilterPartial) {
        let _guard = self
            .write_lock
            .lock()
            .unwrap_or_else(PoisonError::into_inner);
        if self.state.load(Ordering::Acquire) != FilterState::Unbuilt as i32 {
            return;
        }
        // SAFETY: `write_lock` held while `state == Unbuilt`.
        let data = unsafe { &mut *self.data.get() };
        data.has_null |= partial.has_null;
        data.has_non_null |= partial.has_non_null;
        if !data.has_exact_minmax {
            data.minmax.merge_from(&partial.minmax);
        }
        data.exact_values.merge_from(&partial.exact_values);
    }

    /// Finalizes and publishes the filter with `Ordering::Release` after all build rows have been
    /// ingested.
    pub fn finish_join_build(&self) {
        let _guard = self
            .write_lock
            .lock()
            .unwrap_or_else(PoisonError::into_inner);
        if self.state.load(Ordering::Acquire) != FilterState::Unbuilt as i32 {
            return;
        }
        // SAFETY: `write_lock` held while `state == Unbuilt`.
        let data = unsafe { &mut *self.data.get() };

        // Estimate distinct key count accurately when exact structures exist.
        if data.exact_values.is_valid() && data.exact_values.count() > 0 {
            data.distinct_keys = data.exact_values.count() as u64 + u64::from(data.has_null);
        } else if data.exact_bitset.is_active() {
            data.distinct_keys = data.exact_bitset.count_ones(self.tier) + u64::from(data.has_null);
        } else {
            data.distinct_keys = data.build_rows;
        }

        let final_state = if !data.has_non_null && !data.has_null {
            FilterState::Empty
        } else if !data.has_non_null && data.has_null {
            if self.spec.all_keys_null_equal() {
                // Only NULLs exist in build -> free unnecessary Bloom/bitset and mark Ready.
                data.bloom.clear_and_free();
                data.exact_bitset.clear_and_free();
                FilterState::Ready
            } else {
                data.bloom.clear_and_free();
                data.exact_bitset.clear_and_free();
                FilterState::Empty
            }
        } else if data.exact_bitset.is_active() || data.bloom.is_active() {
            FilterState::Ready
        } else if data.minmax.has_bounds() {
            FilterState::MinMaxOnly
        } else if data.exact_values.is_valid() && data.exact_values.count() > 0 {
            FilterState::Ready
        } else {
            FilterState::Bypassed
        };

        self.publish_state(final_state);
    }

    /// Convenience helper for standalone callers & tests: builds an `Unbuilt` single-key filter
    /// directly from typed signed `i64` values (including NULLs per `spec.primary_type()`).
    #[cfg(test)]
    pub fn build_from_i64_values(&self, values: &[i64]) -> KernelResult<()> {
        let _guard = self
            .write_lock
            .lock()
            .unwrap_or_else(PoisonError::into_inner);
        if self.state.load(Ordering::Acquire) != FilterState::Unbuilt as i32 {
            return Err(KernelError::invalid(
                "cannot build an already published runtime filter",
            ));
        }
        // SAFETY: `write_lock` held while `state == Unbuilt`.
        let data = unsafe { &mut *self.data.get() };
        data.reset(&self.spec);
        data.build_rows = values.len() as u64;
        if values.is_empty() {
            self.publish_state(FilterState::Empty);
            return Ok(());
        }
        let ty = self.spec.primary_type();
        let sentinel = minmax::signed64_null_sentinel(ty);
        let mut range = KeyRange::EMPTY;
        for &v in values {
            if sentinel == Some(v) {
                range.has_sentinel = true;
            } else {
                range.min = range.min.min(v);
                range.max = range.max.max(v);
            }
        }
        data.has_null = range.has_sentinel;
        if range.is_empty() {
            let st = if data.has_null && self.spec.primary_is_null_equal() {
                data.distinct_keys = 1;
                FilterState::Ready
            } else {
                FilterState::Empty
            };
            self.publish_state(st);
            return Ok(());
        }
        data.has_non_null = true;
        data.minmax = MinMax::Signed64 { min: range.min, max: range.max };
        let dist = range.distance();
        let use_bitset = ExactBitset::is_dense(dist, values.len())
            && data.exact_bitset.prepare(range.min as u64, dist);
        let use_bloom = !use_bitset
            && values.len() <= MAX_BLOOM_KEYS
            && data.bloom.prepare(values.len(), &self.allocator);

        let w = data.exact_values.value_width();
        for &v in values {
            if sentinel == Some(v) {
                continue;
            }
            if w > 0 && w <= 8 {
                let bytes = v.to_le_bytes();
                data.exact_values.insert_fixed(&bytes[..w]);
            }
            if use_bitset {
                data.exact_bitset.insert_raw(v as u64);
            } else if use_bloom {
                data.bloom.insert_hash(hash_word(v as u64));
            }
        }
        if data.exact_values.is_valid() && data.exact_values.count() > 0 {
            data.distinct_keys = data.exact_values.count() as u64 + u64::from(data.has_null);
        } else if use_bitset {
            data.distinct_keys = data.exact_bitset.count_ones(self.tier) + u64::from(data.has_null);
        } else {
            data.distinct_keys = values.len() as u64;
        }
        let st = if use_bitset || use_bloom {
            FilterState::Ready
        } else {
            FilterState::MinMaxOnly
        };
        self.publish_state(st);
        Ok(())
    }
}

impl Renew for RuntimeFilter {
    fn renew(&mut self, excess: &mut Excess) {
        self.renew_in_place(excess);
    }
}

/// Whether `JoinBuild`'s precomputed `KeyRange` uses the exact NULL sentinel of `ty`.
#[inline(always)]
const fn has_exact_key_range(ty: SqlType) -> bool {
    matches!(
        ty.tag(),
        tag::BOOLEAN
            | tag::BYTE
            | tag::SHORT
            | tag::INT
            | tag::LONG
            | tag::DATE
            | tag::TIMESTAMP
            | tag::DECIMAL64
    )
}

#[inline(always)]
pub(crate) fn hash_pair_words(w: [u64; 2]) -> u64 {
    finish_columns(fold_word(fold_word(COLUMNS_SEED, w[0]), w[1]))
}

#[inline(always)]
pub(crate) fn hash_quad_words(w: [u64; 4]) -> u64 {
    let half = fold_word(fold_word(COLUMNS_SEED, w[0]), w[1]);
    finish_columns(fold_word(fold_word(half, w[2]), w[3]))
}

/// Monomorphized insertion sink unifying single-threaded non-atomic and parallel atomic builds.
trait BuildSink {
    fn has_bitset(&self) -> bool;
    fn has_bloom(&self) -> bool;
    fn insert_bitset(&mut self, value: u64);
    fn insert_bloom_batch(&mut self, hashes: &[u64]);
}

struct ExclusiveSink<'a> {
    bitset: Option<&'a mut ExactBitset>,
    bloom: Option<&'a mut WordBloom>,
}

impl BuildSink for ExclusiveSink<'_> {
    #[inline(always)]
    fn has_bitset(&self) -> bool {
        self.bitset.is_some()
    }

    #[inline(always)]
    fn has_bloom(&self) -> bool {
        self.bloom.is_some()
    }

    #[inline(always)]
    fn insert_bitset(&mut self, value: u64) {
        if let Some(bs) = self.bitset.as_deref_mut() {
            bs.insert_raw(value);
        }
    }

    #[inline(always)]
    fn insert_bloom_batch(&mut self, hashes: &[u64]) {
        if let Some(bl) = self.bloom.as_deref_mut() {
            bl.insert_hashes(hashes);
        }
    }
}

struct AtomicSink<'a> {
    bitset: Option<&'a ExactBitset>,
    bloom: Option<&'a WordBloom>,
}

impl BuildSink for AtomicSink<'_> {
    #[inline(always)]
    fn has_bitset(&self) -> bool {
        self.bitset.is_some()
    }

    #[inline(always)]
    fn has_bloom(&self) -> bool {
        self.bloom.is_some()
    }

    #[inline(always)]
    fn insert_bitset(&mut self, value: u64) {
        if let Some(bs) = self.bitset {
            bs.insert_raw_atomic(value);
        }
    }

    #[inline(always)]
    fn insert_bloom_batch(&mut self, hashes: &[u64]) {
        if let Some(bl) = self.bloom {
            bl.insert_hashes_atomic(hashes);
        }
    }
}

struct IngestSingleTask<'a, K: BuildSink> {
    run: RowRun,
    stride: usize,
    field: Field,
    ty: SqlType,
    sym: Option<Symbols>,
    skip_minmax: bool,
    has_null: &'a mut bool,
    has_non_null: &'a mut bool,
    minmax: &'a mut MinMax,
    exact: &'a mut ExactValues,
    sink: K,
    utf8_buf: &'a mut AcVec<u8>,
}

impl<K: BuildSink> SimdTask for IngestSingleTask<'_, K> {
    type Output = KernelResult<()>;

    #[inline(always)]
    fn run<S: Simd>(self, simd: S) -> KernelResult<()> {
        let Self {
            run,
            stride,
            field,
            ty,
            sym,
            skip_minmax,
            has_null,
            has_non_null,
            minmax,
            exact,
            mut sink,
            utf8_buf,
        } = self;
        let rows = run.rows;
        if rows == 0 {
            return Ok(());
        }
        let base = run.start as usize + field.offset;
        let has_bitset = sink.has_bitset();
        let has_bloom = sink.has_bloom();

        macro_rules! ingest_signed_words {
            ($read:expr, $is_null:expr, $exact_len:expr) => {{
                let mut words = Words::new();
                let mut hashes = [0u64; CHUNK];
                let mut range = KeyRange::EMPTY;
                let mut r = 0usize;
                while r < rows {
                    let end = (r + CHUNK).min(rows);
                    let mut n = 0usize;
                    let mut track_exact = exact.is_valid();
                    while r < end {
                        let addr = (base + r * stride) as *const u8;
                        // SAFETY: caller guarantees `run` holds `rows` valid rows of `stride`.
                        let v = unsafe { $read(addr) };
                        if $is_null(v) {
                            *has_null = true;
                        } else {
                            let w = v as i64 as u64;
                            words.0[n] = w;
                            n += 1;
                            if track_exact {
                                let bytes = v.to_le_bytes();
                                exact.insert_fixed(&bytes[..$exact_len]);
                                track_exact = exact.is_valid();
                            }
                        }
                        r += 1;
                    }
                    if n > 0 {
                        *has_non_null = true;
                        if !skip_minmax {
                            words.pad(n);
                            simd.fold_range(&words, n, i64::MIN, &mut range);
                        }
                        if has_bitset {
                            for &w in &words.0[..n] {
                                sink.insert_bitset(w);
                            }
                        } else if has_bloom {
                            if skip_minmax {
                                words.pad(n);
                            }
                            simd.hash_words(&words, &mut hashes, n);
                            sink.insert_bloom_batch(&hashes[..n]);
                        }
                    }
                }
                if !skip_minmax && !range.is_empty() {
                    minmax.update_signed64(range.min);
                    minmax.update_signed64(range.max);
                }
            }};
        }

        macro_rules! ingest_unsigned32_words {
            ($read:expr, $exact_len:expr) => {{
                let mut words = Words::new();
                let mut hashes = [0u64; CHUNK];
                let mut range = KeyRange::EMPTY;
                let mut r = 0usize;
                while r < rows {
                    let end = (r + CHUNK).min(rows);
                    let mut n = 0usize;
                    let mut track_exact = exact.is_valid();
                    while r < end {
                        let addr = (base + r * stride) as *const u8;
                        // SAFETY: caller guarantees `run` holds `rows` valid rows of `stride`.
                        let v = unsafe { $read(addr) };
                        if v == 0 {
                            *has_null = true;
                        } else {
                            words.0[n] = v as u64;
                            n += 1;
                            if track_exact {
                                let bytes = v.to_le_bytes();
                                exact.insert_fixed(&bytes[..$exact_len]);
                                track_exact = exact.is_valid();
                            }
                        }
                        r += 1;
                    }
                    if n > 0 {
                        *has_non_null = true;
                        words.pad(n);
                        // Non-zero `u16`/`u32` values zero-extended into `i64` are positive, so
                        // signed `i64` order matches unsigned `u32` order identically.
                        simd.fold_range(&words, n, i64::MIN, &mut range);
                        if has_bitset {
                            for &w in &words.0[..n] {
                                sink.insert_bitset(w);
                            }
                        } else if has_bloom {
                            simd.hash_words(&words, &mut hashes, n);
                            sink.insert_bloom_batch(&hashes[..n]);
                        }
                    }
                }
                if !range.is_empty() {
                    minmax.update_unsigned32(range.min as u32);
                    minmax.update_unsigned32(range.max as u32);
                }
            }};
        }

        macro_rules! ingest_geohash_words {
            ($read:expr, $exact_len:expr) => {{
                let mut words = Words::new();
                let mut hashes = [0u64; CHUNK];
                let mut r = 0usize;
                while r < rows {
                    let end = (r + CHUNK).min(rows);
                    let mut n = 0usize;
                    let mut track_exact = exact.is_valid();
                    while r < end {
                        let addr = (base + r * stride) as *const u8;
                        // SAFETY: caller guarantees `run` holds `rows` valid rows of `stride`.
                        let v = unsafe { $read(addr) };
                        if v == -1 {
                            *has_null = true;
                        } else {
                            words.0[n] = v as i64 as u64;
                            n += 1;
                            if track_exact {
                                let bytes = v.to_le_bytes();
                                exact.insert_fixed(&bytes[..$exact_len]);
                                track_exact = exact.is_valid();
                            }
                        }
                        r += 1;
                    }
                    if n > 0 {
                        *has_non_null = true;
                        if has_bloom {
                            words.pad(n);
                            simd.hash_words(&words, &mut hashes, n);
                            sink.insert_bloom_batch(&hashes[..n]);
                        }
                    }
                }
            }};
        }

        match ty.tag() {
            tag::BOOLEAN => ingest_signed_words!(|a: *const u8| (*a != 0) as u8, |_| false, 1),
            tag::BYTE => ingest_signed_words!(|a: *const u8| *(a as *const i8), |_| false, 1),
            tag::SHORT => ingest_signed_words!(
                |a: *const u8| (a as *const i16).read_unaligned(),
                |_| false,
                2
            ),
            tag::DECIMAL8 => {
                ingest_signed_words!(|a: *const u8| *(a as *const i8), |v: i8| v == i8::MIN, 1)
            }
            tag::DECIMAL16 => ingest_signed_words!(
                |a: *const u8| (a as *const i16).read_unaligned(),
                |v: i16| v == i16::MIN,
                2
            ),
            tag::INT | tag::DECIMAL32 => ingest_signed_words!(
                |a: *const u8| (a as *const i32).read_unaligned(),
                |v: i32| v == nulls::INT,
                4
            ),
            tag::LONG | tag::DATE | tag::TIMESTAMP | tag::DECIMAL64 => ingest_signed_words!(
                |a: *const u8| (a as *const i64).read_unaligned(),
                |v: i64| v == nulls::LONG,
                8
            ),
            tag::CHAR => {
                ingest_unsigned32_words!(|a: *const u8| (a as *const u16).read_unaligned(), 2)
            }
            tag::IPV4 => {
                ingest_unsigned32_words!(|a: *const u8| (a as *const u32).read_unaligned(), 4)
            }
            tag::FLOAT => {
                let mut words = Words::new();
                let mut hashes = [0u64; CHUNK];
                let mut fmin = f64::INFINITY;
                let mut fmax = f64::NEG_INFINITY;
                let mut has_finite = false;
                let mut has_neg_inf = false;
                let mut has_pos_inf = false;
                let mut r = 0usize;
                while r < rows {
                    let end = (r + CHUNK).min(rows);
                    let mut n = 0usize;
                    let mut track_exact = exact.is_valid();
                    while r < end {
                        let addr = (base + r * stride) as *const u8;
                        // SAFETY: caller guarantees `run` holds `rows` valid rows of `stride`.
                        let bits = unsafe { (addr as *const u32).read_unaligned() };
                        let f = f32::from_bits(bits);
                        if f.is_nan() {
                            *has_null = true;
                        } else {
                            let fd = f as f64;
                            if fd.is_infinite() {
                                if fd.is_sign_negative() {
                                    has_neg_inf = true;
                                } else {
                                    has_pos_inf = true;
                                }
                            } else if !has_finite {
                                fmin = fd;
                                fmax = fd;
                                has_finite = true;
                            } else {
                                if fd < fmin {
                                    fmin = fd;
                                }
                                if fd > fmax {
                                    fmax = fd;
                                }
                            }
                            words.0[n] = bits as u64;
                            n += 1;
                            if track_exact {
                                exact.insert_fixed(&bits.to_le_bytes());
                                track_exact = exact.is_valid();
                            }
                        }
                        r += 1;
                    }
                    if n > 0 {
                        *has_non_null = true;
                        if has_bloom {
                            words.pad(n);
                            simd.hash_words(&words, &mut hashes, n);
                            sink.insert_bloom_batch(&hashes[..n]);
                        }
                    }
                }
                if has_finite {
                    minmax.update_float64(fmin);
                    minmax.update_float64(fmax);
                }
                if has_neg_inf {
                    minmax.update_float64(f64::NEG_INFINITY);
                }
                if has_pos_inf {
                    minmax.update_float64(f64::INFINITY);
                }
            }
            tag::DOUBLE => {
                let mut words = Words::new();
                let mut hashes = [0u64; CHUNK];
                let mut fmin = f64::INFINITY;
                let mut fmax = f64::NEG_INFINITY;
                let mut has_finite = false;
                let mut has_neg_inf = false;
                let mut has_pos_inf = false;
                let mut r = 0usize;
                while r < rows {
                    let end = (r + CHUNK).min(rows);
                    let mut n = 0usize;
                    let mut track_exact = exact.is_valid();
                    while r < end {
                        let addr = (base + r * stride) as *const u8;
                        // SAFETY: caller guarantees `run` holds `rows` valid rows of `stride`.
                        let bits = unsafe { (addr as *const u64).read_unaligned() };
                        let f = f64::from_bits(bits);
                        if f.is_nan() {
                            *has_null = true;
                        } else {
                            if f.is_infinite() {
                                if f.is_sign_negative() {
                                    has_neg_inf = true;
                                } else {
                                    has_pos_inf = true;
                                }
                            } else if !has_finite {
                                fmin = f;
                                fmax = f;
                                has_finite = true;
                            } else {
                                if f < fmin {
                                    fmin = f;
                                }
                                if f > fmax {
                                    fmax = f;
                                }
                            }
                            words.0[n] = bits;
                            n += 1;
                            if track_exact {
                                exact.insert_fixed(&bits.to_le_bytes());
                                track_exact = exact.is_valid();
                            }
                        }
                        r += 1;
                    }
                    if n > 0 {
                        *has_non_null = true;
                        if has_bloom {
                            words.pad(n);
                            simd.hash_words(&words, &mut hashes, n);
                            sink.insert_bloom_batch(&hashes[..n]);
                        }
                    }
                }
                if has_finite {
                    minmax.update_float64(fmin);
                    minmax.update_float64(fmax);
                }
                if has_neg_inf {
                    minmax.update_float64(f64::NEG_INFINITY);
                }
                if has_pos_inf {
                    minmax.update_float64(f64::INFINITY);
                }
            }
            tag::GEOBYTE => ingest_geohash_words!(|a: *const u8| *(a as *const i8), 1),
            tag::GEOSHORT => {
                ingest_geohash_words!(|a: *const u8| (a as *const i16).read_unaligned(), 2)
            }
            tag::GEOINT => {
                ingest_geohash_words!(|a: *const u8| (a as *const i32).read_unaligned(), 4)
            }
            tag::GEOLONG => {
                ingest_geohash_words!(|a: *const u8| (a as *const i64).read_unaligned(), 8)
            }
            tag::DECIMAL128 => {
                let mut hashes = [0u64; CHUNK];
                let mut n = 0usize;
                let mut track_exact = exact.is_valid();
                for r in 0..rows {
                    let addr = (base + r * stride) as *const [u64; 2];
                    // SAFETY: caller guarantees `run` holds `rows` valid rows of `stride`.
                    let w = unsafe { addr.read_unaligned() };
                    let val = decimal128_to_i128(w);
                    if val == i128::MIN {
                        *has_null = true;
                    } else {
                        *has_non_null = true;
                        minmax.update_signed128(val);
                        if track_exact {
                            let mut raw = [0u8; 16];
                            raw[..8].copy_from_slice(&w[0].to_le_bytes());
                            raw[8..16].copy_from_slice(&w[1].to_le_bytes());
                            exact.insert_fixed(&raw);
                            track_exact = exact.is_valid();
                        }
                        if has_bloom {
                            hashes[n] = hash_pair_words(w);
                            n += 1;
                            if n == CHUNK {
                                sink.insert_bloom_batch(&hashes);
                                n = 0;
                            }
                        }
                    }
                }
                if n > 0 {
                    sink.insert_bloom_batch(&hashes[..n]);
                }
            }
            tag::UUID | tag::LONG128 => {
                let mut hashes = [0u64; CHUNK];
                let mut n = 0usize;
                let mut track_exact = exact.is_valid();
                for r in 0..rows {
                    let addr = (base + r * stride) as *const [u64; 2];
                    // SAFETY: caller guarantees `run` holds `rows` valid rows of `stride`.
                    let w = unsafe { addr.read_unaligned() };
                    if is_uuid_null(w) {
                        *has_null = true;
                    } else {
                        *has_non_null = true;
                        minmax.update_unsigned128(w[0], w[1]);
                        if track_exact {
                            let mut raw = [0u8; 16];
                            raw[..8].copy_from_slice(&w[0].to_le_bytes());
                            raw[8..16].copy_from_slice(&w[1].to_le_bytes());
                            exact.insert_fixed(&raw);
                            track_exact = exact.is_valid();
                        }
                        if has_bloom {
                            hashes[n] = hash_pair_words(w);
                            n += 1;
                            if n == CHUNK {
                                sink.insert_bloom_batch(&hashes);
                                n = 0;
                            }
                        }
                    }
                }
                if n > 0 {
                    sink.insert_bloom_batch(&hashes[..n]);
                }
            }
            tag::INTERVAL => {
                let mut hashes = [0u64; CHUNK];
                let mut n = 0usize;
                let mut track_exact = exact.is_valid();
                for r in 0..rows {
                    let addr = (base + r * stride) as *const [u64; 2];
                    // SAFETY: caller guarantees `run` holds `rows` valid rows of `stride`.
                    let w = unsafe { addr.read_unaligned() };
                    if is_uuid_null(w) {
                        *has_null = true;
                    } else {
                        *has_non_null = true;
                        if track_exact {
                            let mut raw = [0u8; 16];
                            raw[..8].copy_from_slice(&w[0].to_le_bytes());
                            raw[8..16].copy_from_slice(&w[1].to_le_bytes());
                            exact.insert_fixed(&raw);
                            track_exact = exact.is_valid();
                        }
                        if has_bloom {
                            hashes[n] = hash_pair_words(w);
                            n += 1;
                            if n == CHUNK {
                                sink.insert_bloom_batch(&hashes);
                                n = 0;
                            }
                        }
                    }
                }
                if n > 0 {
                    sink.insert_bloom_batch(&hashes[..n]);
                }
            }
            tag::DECIMAL256 => {
                let mut hashes = [0u64; CHUNK];
                let mut n = 0usize;
                let mut track_exact = exact.is_valid();
                for r in 0..rows {
                    let addr = (base + r * stride) as *const [u64; 4];
                    // SAFETY: caller guarantees `run` holds `rows` valid rows of `stride`.
                    let w = unsafe { addr.read_unaligned() };
                    if is_decimal256_null(w) {
                        *has_null = true;
                    } else {
                        *has_non_null = true;
                        minmax.update_signed256(w);
                        if track_exact {
                            let mut raw = [0u8; 32];
                            for (i, limb) in w.iter().enumerate() {
                                raw[i * 8..i * 8 + 8].copy_from_slice(&limb.to_le_bytes());
                            }
                            exact.insert_fixed(&raw);
                            track_exact = exact.is_valid();
                        }
                        if has_bloom {
                            hashes[n] = hash_quad_words(w);
                            n += 1;
                            if n == CHUNK {
                                sink.insert_bloom_batch(&hashes);
                                n = 0;
                            }
                        }
                    }
                }
                if n > 0 {
                    sink.insert_bloom_batch(&hashes[..n]);
                }
            }
            tag::LONG256 => {
                let mut hashes = [0u64; CHUNK];
                let mut n = 0usize;
                let mut track_exact = exact.is_valid();
                for r in 0..rows {
                    let addr = (base + r * stride) as *const [u64; 4];
                    // SAFETY: caller guarantees `run` holds `rows` valid rows of `stride`.
                    let w = unsafe { addr.read_unaligned() };
                    if is_long256_null(w) {
                        *has_null = true;
                    } else {
                        *has_non_null = true;
                        if track_exact {
                            let mut raw = [0u8; 32];
                            for (i, limb) in w.iter().enumerate() {
                                raw[i * 8..i * 8 + 8].copy_from_slice(&limb.to_le_bytes());
                            }
                            exact.insert_fixed(&raw);
                            track_exact = exact.is_valid();
                        }
                        if has_bloom {
                            hashes[n] = hash_quad_words(w);
                            n += 1;
                            if n == CHUNK {
                                sink.insert_bloom_batch(&hashes);
                                n = 0;
                            }
                        }
                    }
                }
                if n > 0 {
                    sink.insert_bloom_batch(&hashes[..n]);
                }
            }
            tag::VARCHAR | tag::VARCHAR_SLICE => {
                let mut hashes = [0u64; CHUNK];
                let mut n = 0usize;
                let mut track_exact = exact.is_valid();
                for r in 0..rows {
                    let addr = (base + r * stride) as *const View;
                    // SAFETY: caller guarantees `run` holds `rows` valid rows of `stride`.
                    let view = unsafe { addr.read_unaligned() };
                    if view.is_null() {
                        *has_null = true;
                    } else {
                        *has_non_null = true;
                        // SAFETY: `view` is a live non-NULL VARCHAR view.
                        let bytes = unsafe { view.bytes(SqlType::VARCHAR) };
                        minmax.update_utf8(bytes);
                        if track_exact {
                            exact.insert_utf8(bytes);
                            track_exact = exact.is_valid();
                        }
                        if has_bloom {
                            hashes[n] = hash_var(bytes);
                            n += 1;
                            if n == CHUNK {
                                sink.insert_bloom_batch(&hashes);
                                n = 0;
                            }
                        }
                    }
                }
                if n > 0 {
                    sink.insert_bloom_batch(&hashes[..n]);
                }
            }
            tag::STRING => {
                let mut hashes = [0u64; CHUNK];
                let mut n = 0usize;
                let mut track_exact = exact.is_valid();
                for r in 0..rows {
                    let addr = (base + r * stride) as *const View;
                    // SAFETY: caller guarantees `run` holds `rows` valid rows of `stride`.
                    let view = unsafe { addr.read_unaligned() };
                    if view.is_null() {
                        *has_null = true;
                    } else {
                        *has_non_null = true;
                        // SAFETY: `view` is a live non-NULL UTF-16 view.
                        let units = Utf16::bytes(unsafe { view.units::<Utf16>() });
                        utf16_bytes_to_canonical_utf8(units, utf8_buf)?;
                        minmax.update_utf8(utf8_buf);
                        if track_exact {
                            exact.insert_utf8(utf8_buf);
                            track_exact = exact.is_valid();
                        }
                        if has_bloom {
                            hashes[n] = hash_var(utf8_buf);
                            n += 1;
                            if n == CHUNK {
                                sink.insert_bloom_batch(&hashes);
                                n = 0;
                            }
                        }
                    }
                }
                if n > 0 {
                    sink.insert_bloom_batch(&hashes[..n]);
                }
            }
            tag::SYMBOL => {
                let Some(symbols) = sym else {
                    *has_null = true;
                    return Ok(());
                };
                let sym_count = symbols.count();
                let mut hashes = [0u64; CHUNK];
                let mut n = 0usize;
                let mut track_exact = exact.is_valid();
                for r in 0..rows {
                    let addr = (base + r * stride) as *const i32;
                    // SAFETY: caller guarantees `run` holds `rows` valid rows of `stride`.
                    let key = unsafe { addr.read_unaligned() };
                    if key < 0 || (key as u32) >= sym_count {
                        *has_null = true;
                    } else {
                        // SAFETY: caller guarantees `symbols` is live and valid.
                        let view = unsafe { symbols.text(key) }?;
                        if view.is_null() {
                            *has_null = true;
                        } else {
                            *has_non_null = true;
                            // SAFETY: `view` is a live non-NULL UTF-16 view into `symbols`.
                            let units = Utf16::bytes(unsafe { view.units::<Utf16>() });
                            utf16_bytes_to_canonical_utf8(units, utf8_buf)?;
                            minmax.update_utf8(utf8_buf);
                            if track_exact {
                                exact.insert_utf8(utf8_buf);
                                track_exact = exact.is_valid();
                            }
                            if has_bloom {
                                hashes[n] = hash_var(utf8_buf);
                                n += 1;
                                if n == CHUNK {
                                    sink.insert_bloom_batch(&hashes);
                                    n = 0;
                                }
                            }
                        }
                    }
                }
                if n > 0 {
                    sink.insert_bloom_batch(&hashes[..n]);
                }
            }
            tag::BINARY => {
                let mut hashes = [0u64; CHUNK];
                let mut n = 0usize;
                for r in 0..rows {
                    let addr = (base + r * stride) as *const View;
                    // SAFETY: caller guarantees `run` holds `rows` valid rows of `stride`.
                    let view = unsafe { addr.read_unaligned() };
                    if view.is_null() {
                        *has_null = true;
                    } else {
                        *has_non_null = true;
                        if has_bloom {
                            // SAFETY: `view` is a live non-NULL BINARY view.
                            let bytes = unsafe { view.bytes(SqlType::BINARY) };
                            hashes[n] = hash_var(bytes);
                            n += 1;
                            if n == CHUNK {
                                sink.insert_bloom_batch(&hashes);
                                n = 0;
                            }
                        }
                    }
                }
                if n > 0 {
                    sink.insert_bloom_batch(&hashes[..n]);
                }
            }
            tag::ARRAY => {
                let mut hashes = [0u64; CHUNK];
                let mut n = 0usize;
                for r in 0..rows {
                    let addr = (base + r * stride) as *const View;
                    // SAFETY: caller guarantees `run` holds `rows` valid rows of `stride`.
                    let view = unsafe { addr.read_unaligned() };
                    if view.is_null() {
                        *has_null = true;
                    } else {
                        *has_non_null = true;
                        if has_bloom {
                            // SAFETY: `view` is a live non-NULL ARRAY view.
                            hashes[n] = unsafe { hash_array(view, ty) };
                            n += 1;
                            if n == CHUNK {
                                sink.insert_bloom_batch(&hashes);
                                n = 0;
                            }
                        }
                    }
                }
                if n > 0 {
                    sink.insert_bloom_batch(&hashes[..n]);
                }
            }
            tag::NULL => {
                *has_null = true;
            }
            _ => {}
        }
        Ok(())
    }
}

/// Reads one key column from a `JoinBuild` row run and inserts via `K` (non-atomic or atomic),
/// with type dispatch hoisted outside the row loop and 256-row SIMD hashing + Bloom prefetching.
#[allow(clippy::too_many_arguments)]
unsafe fn ingest_single_run_impl<K: BuildSink>(
    tier: Tier,
    run: RowRun,
    stride: usize,
    field: Field,
    ty: SqlType,
    sym: Option<Symbols>,
    skip_minmax: bool,
    has_null: &mut bool,
    has_non_null: &mut bool,
    minmax: &mut MinMax,
    exact: &mut ExactValues,
    sink: K,
    utf8_buf: &mut AcVec<u8>,
) -> KernelResult<()> {
    dispatch(
        tier,
        IngestSingleTask {
            run,
            stride,
            field,
            ty,
            sym,
            skip_minmax,
            has_null,
            has_non_null,
            minmax,
            exact,
            sink,
            utf8_buf,
        },
    )
}

/// Folds one component of a composite key at raw row address `addr` into `acc`, returning
/// `(new_acc, is_null)`.
#[inline(always)]
unsafe fn fold_row_field(
    acc: u64,
    addr: *const u8,
    ty: SqlType,
    sym: Option<Symbols>,
    utf8_buf: &mut AcVec<u8>,
) -> KernelResult<(u64, bool)> {
    // SAFETY: forwarded to the caller.
    unsafe {
        Ok(match ty.tag() {
            tag::BOOLEAN => (fold_word(acc, ((*addr != 0) as u8) as u64), false),
            tag::BYTE => (fold_word(acc, (*(addr as *const i8)) as i64 as u64), false),
            tag::SHORT => (
                fold_word(acc, (addr as *const i16).read_unaligned() as i64 as u64),
                false,
            ),
            tag::CHAR => {
                let v = (addr as *const u16).read_unaligned();
                if v == 0 {
                    (fold_word(acc, COMPOSITE_NULL_WORD), true)
                } else {
                    (fold_word(acc, v as u64), false)
                }
            }
            tag::INT | tag::DECIMAL32 => {
                let v = (addr as *const i32).read_unaligned();
                if v == nulls::INT {
                    (fold_word(acc, COMPOSITE_NULL_WORD), true)
                } else {
                    (fold_word(acc, v as i64 as u64), false)
                }
            }
            tag::LONG | tag::DATE | tag::TIMESTAMP | tag::DECIMAL64 => {
                let v = (addr as *const i64).read_unaligned();
                if v == nulls::LONG {
                    (fold_word(acc, COMPOSITE_NULL_WORD), true)
                } else {
                    (fold_word(acc, v as u64), false)
                }
            }
            tag::DECIMAL8 => {
                let v = *(addr as *const i8);
                if v == i8::MIN {
                    (fold_word(acc, COMPOSITE_NULL_WORD), true)
                } else {
                    (fold_word(acc, v as i64 as u64), false)
                }
            }
            tag::DECIMAL16 => {
                let v = (addr as *const i16).read_unaligned();
                if v == i16::MIN {
                    (fold_word(acc, COMPOSITE_NULL_WORD), true)
                } else {
                    (fold_word(acc, v as i64 as u64), false)
                }
            }
            tag::IPV4 => {
                let v = (addr as *const u32).read_unaligned();
                if v == 0 {
                    (fold_word(acc, COMPOSITE_NULL_WORD), true)
                } else {
                    (fold_word(acc, v as u64), false)
                }
            }
            tag::FLOAT => {
                let bits = (addr as *const u32).read_unaligned();
                if f32::from_bits(bits).is_nan() {
                    (fold_word(acc, COMPOSITE_NULL_WORD), true)
                } else {
                    (fold_word(acc, bits as u64), false)
                }
            }
            tag::DOUBLE => {
                let bits = (addr as *const u64).read_unaligned();
                if f64::from_bits(bits).is_nan() {
                    (fold_word(acc, COMPOSITE_NULL_WORD), true)
                } else {
                    (fold_word(acc, bits), false)
                }
            }
            tag::GEOBYTE => {
                let v = *(addr as *const i8);
                if v == -1 {
                    (fold_word(acc, COMPOSITE_NULL_WORD), true)
                } else {
                    (fold_word(acc, v as i64 as u64), false)
                }
            }
            tag::GEOSHORT => {
                let v = (addr as *const i16).read_unaligned();
                if v == -1 {
                    (fold_word(acc, COMPOSITE_NULL_WORD), true)
                } else {
                    (fold_word(acc, v as i64 as u64), false)
                }
            }
            tag::GEOINT => {
                let v = (addr as *const i32).read_unaligned();
                if v == -1 {
                    (fold_word(acc, COMPOSITE_NULL_WORD), true)
                } else {
                    (fold_word(acc, v as i64 as u64), false)
                }
            }
            tag::GEOLONG => {
                let v = (addr as *const i64).read_unaligned();
                if v == -1 {
                    (fold_word(acc, COMPOSITE_NULL_WORD), true)
                } else {
                    (fold_word(acc, v as u64), false)
                }
            }
            tag::DECIMAL128 => {
                let w = (addr as *const [u64; 2]).read_unaligned();
                if decimal128_to_i128(w) == i128::MIN {
                    (fold_word(acc, COMPOSITE_NULL_WORD), true)
                } else {
                    (fold_word(fold_word(acc, w[0]), w[1]), false)
                }
            }
            tag::UUID | tag::LONG128 | tag::INTERVAL => {
                let w = (addr as *const [u64; 2]).read_unaligned();
                if is_uuid_null(w) {
                    (fold_word(acc, COMPOSITE_NULL_WORD), true)
                } else {
                    (fold_word(fold_word(acc, w[0]), w[1]), false)
                }
            }
            tag::DECIMAL256 => {
                let w = (addr as *const [u64; 4]).read_unaligned();
                if is_decimal256_null(w) {
                    (fold_word(acc, COMPOSITE_NULL_WORD), true)
                } else {
                    let half = fold_word(fold_word(acc, w[0]), w[1]);
                    (fold_word(fold_word(half, w[2]), w[3]), false)
                }
            }
            tag::LONG256 => {
                let w = (addr as *const [u64; 4]).read_unaligned();
                if is_long256_null(w) {
                    (fold_word(acc, COMPOSITE_NULL_WORD), true)
                } else {
                    let half = fold_word(fold_word(acc, w[0]), w[1]);
                    (fold_word(fold_word(half, w[2]), w[3]), false)
                }
            }
            tag::VARCHAR | tag::VARCHAR_SLICE => {
                let view = (addr as *const View).read_unaligned();
                if view.is_null() {
                    (fold_word(acc, COMPOSITE_NULL_WORD), true)
                } else {
                    (
                        fold_word(acc, hash_var(view.bytes(SqlType::VARCHAR))),
                        false,
                    )
                }
            }
            tag::STRING => {
                let view = (addr as *const View).read_unaligned();
                if view.is_null() {
                    (fold_word(acc, COMPOSITE_NULL_WORD), true)
                } else {
                    let units = Utf16::bytes(view.units::<Utf16>());
                    utf16_bytes_to_canonical_utf8(units, utf8_buf)?;
                    (fold_word(acc, hash_var(utf8_buf)), false)
                }
            }
            tag::SYMBOL => {
                let key = (addr as *const i32).read_unaligned();
                let Some(symbols) = sym else {
                    return Ok((fold_word(acc, COMPOSITE_NULL_WORD), true));
                };
                if key < 0 || (key as u32) >= symbols.count() {
                    (fold_word(acc, COMPOSITE_NULL_WORD), true)
                } else {
                    let view = symbols.text(key)?;
                    if view.is_null() {
                        (fold_word(acc, COMPOSITE_NULL_WORD), true)
                    } else {
                        let units = Utf16::bytes(view.units::<Utf16>());
                        utf16_bytes_to_canonical_utf8(units, utf8_buf)?;
                        (fold_word(acc, hash_var(utf8_buf)), false)
                    }
                }
            }
            tag::BINARY => {
                let view = (addr as *const View).read_unaligned();
                if view.is_null() {
                    (fold_word(acc, COMPOSITE_NULL_WORD), true)
                } else {
                    (fold_word(acc, hash_var(view.bytes(SqlType::BINARY))), false)
                }
            }
            tag::ARRAY => {
                let view = (addr as *const View).read_unaligned();
                if view.is_null() {
                    (fold_word(acc, COMPOSITE_NULL_WORD), true)
                } else {
                    (fold_word(acc, hash_array(view, ty)), false)
                }
            }
            tag::NULL => (fold_word(acc, COMPOSITE_NULL_WORD), true),
            _ => (acc, false),
        })
    }
}

#[allow(clippy::too_many_arguments)]
unsafe fn ingest_composite_run_impl<K: BuildSink>(
    run: RowRun,
    stride: usize,
    fields: &[Field],
    keys: &[RuntimeFilterKeySpec],
    key_symbols: &[Option<Symbols>],
    has_null: &mut bool,
    has_non_null: &mut bool,
    mut sink: K,
    utf8_buf: &mut AcVec<u8>,
) -> KernelResult<()> {
    if !sink.has_bloom() {
        return Ok(());
    }
    let mut hashes = [0u64; CHUNK];
    let mut n = 0usize;
    for r in 0..run.rows {
        let row_addr = run.start as usize + r * stride;
        let mut acc = COLUMNS_SEED;
        let mut row_skip = false;
        for (i, (field, key)) in fields.iter().zip(keys).enumerate() {
            let sym = key_symbols.get(i).copied().flatten();
            // SAFETY: forwarded to the caller.
            let (next_acc, is_null) = unsafe {
                fold_row_field(
                    acc,
                    (row_addr + field.offset) as *const u8,
                    key.ty,
                    sym,
                    utf8_buf,
                )?
            };
            acc = next_acc;
            if is_null {
                *has_null = true;
                if !key.is_null_equal {
                    row_skip = true;
                    break;
                }
            }
        }
        if !row_skip {
            *has_non_null = true;
            hashes[n] = finish_columns(acc);
            n += 1;
            if n == CHUNK {
                sink.insert_bloom_batch(&hashes);
                n = 0;
            }
        }
    }
    if n > 0 {
        sink.insert_bloom_batch(&hashes[..n]);
    }
    Ok(())
}
