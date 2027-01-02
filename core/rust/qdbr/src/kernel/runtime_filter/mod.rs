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

//! Hash join runtime dynamic filters (`WordBloom`, `ExactBitset`, typed `MinMax`, `ExactValues`,
//! and two-tier `SYMBOL` acceleration). State publication uses `Release`/`Acquire` atomics so
//! probe hot paths run lock-free.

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
use crate::kernel::expr::view::{Encoding, Utf16, View, NULL_HEAD};
use crate::kernel::hash::{finish_columns, fold_word, hash_var, hash_word, COLUMNS_SEED};
use crate::kernel::join::JoinSpec;
use crate::kernel::key_columns::{hash_array, hash_utf8, word_of_utf8, KeyForm};
use crate::kernel::lists::{Excess, Renew};
use crate::kernel::row_store::{Field, RowRun};
use crate::kernel::runtime_filter::bloom::{ExactBitset, WordBloom, MAX_BLOOM_KEYS};
use crate::kernel::runtime_filter::minmax::{
    decimal128_to_i128, is_decimal256_null, is_long256_null, is_nullable_type, is_uuid_null,
    utf16_bytes_to_canonical_utf8, ExactValues, MinMax,
};
pub(crate) use crate::kernel::runtime_filter::probe::are_key_types_compatible;
pub use crate::kernel::runtime_filter::probe::ProbeScratch;
use crate::kernel::runtime_filter::symbol::SymbolFilterCache;
use crate::kernel::simd::{dispatch, KeyRange, Simd, SimdTask, Tier, Words, CHUNK};
use std::cell::UnsafeCell;
use std::ops::Range;
use std::sync::atomic::{AtomicI32, AtomicU64, Ordering};
use std::sync::{Mutex, MutexGuard, PoisonError};

/// Process-wide monotonic generation counter preventing ABA cache collisions across filter reuse
/// or reallocation at the same heap address.
static NEXT_FILTER_GEN: AtomicU64 = AtomicU64::new(1);

pub(crate) const NULL_TEXT_WORD: u64 = NULL_HEAD;
pub const BYPASS_REASON_NONE: i32 = 0;
pub const BYPASS_REASON_CARDINALITY: i32 = 1;
pub const BYPASS_REASON_COST: i32 = 2;
pub const BUILD_HINT_UNFILTERED: i32 = 1;
pub const BUILD_HINT_HAS_PRUNING: i32 = 1 << 1;
pub const BUILD_HINT_MINMAX_ONLY: i32 = 1 << 2;
pub const UNFILTERED_BUILD_BLOOM_LIMIT: usize = 65_536;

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
            _ => Self::Bypassed,
        }
    }
}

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

#[derive(Copy, Clone, Debug, PartialEq, Eq)]
pub struct RuntimeFilterKeySpec {
    pub ty: SqlType,
    pub is_null_equal: bool,
}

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

    /// Canonical `KeyForm` for composite hashing: matches `KeyShape` unless `SYMBOL`/`STRING`
    /// requires canonical UTF-8 hashing (`KeyForm::Hash`).
    #[inline]
    pub(crate) fn composite_form(&self) -> KeyForm {
        if self
            .keys
            .iter()
            .any(|k| k.ty.is_variable() || matches!(k.ty.tag(), tag::SYMBOL | tag::STRING))
        {
            return KeyForm::Hash;
        }
        match self
            .keys
            .iter()
            .map(|k| k.ty.fixed_width().unwrap_or(16))
            .sum::<usize>()
        {
            0..=4 => KeyForm::Word32,
            5..=8 => KeyForm::Word64,
            _ => KeyForm::Hash,
        }
    }
}

/// Returns `Some(KeyForm::Hash)` when `JoinBuild`'s stored key hash at byte offset 0 of every
/// build row matches `rf_spec`'s exact filter hash representation (single-key `VARCHAR`).
pub(crate) fn can_use_join_stored_word(
    spec: &JoinSpec,
    key_indices: &[usize],
    rf_spec: &RuntimeFilterSpec,
) -> Option<KeyForm> {
    (rf_spec.is_single_key()
        && key_indices.len() == 1
        && spec.keys().columns().len() == 1
        && key_indices[0] == 0
        && rf_spec.primary_type().tag() == tag::VARCHAR)
        .then_some(KeyForm::Hash)
}

pub(crate) struct FilterData {
    pub(crate) build_rows: u64,
    pub(crate) distinct_keys: u64,
    pub(crate) probe_row_bound: i64,
    pub(crate) build_hints: i32,
    pub(crate) bypass_reason: i32,
    pub(crate) has_null: bool,
    pub(crate) has_non_null: bool,
    pub(crate) has_exact_minmax: bool,
    pub(crate) minmax: MinMax,
    pub(crate) exact_values: ExactValues,
    pub(crate) exact_bitset: ExactBitset,
    pub(crate) bloom: WordBloom,
    pub(crate) symbol_cache: SymbolFilterCache,
}

impl FilterData {
    fn new(spec: &RuntimeFilterSpec, alloc: &QdbAllocator) -> Self {
        let mut d = Self {
            build_rows: 0,
            distinct_keys: 0,
            probe_row_bound: -1,
            build_hints: 0,
            bypass_reason: BYPASS_REASON_NONE,
            has_null: false,
            has_non_null: false,
            has_exact_minmax: false,
            minmax: MinMax::None,
            exact_values: ExactValues::new(exact_value_width(spec), alloc),
            exact_bitset: ExactBitset::empty(alloc),
            bloom: WordBloom::empty(alloc),
            symbol_cache: SymbolFilterCache::new(alloc),
        };
        d.reset_exact(spec);
        d
    }

    fn reset_exact(&mut self, spec: &RuntimeFilterSpec) {
        self.exact_values.reset(exact_value_width(spec));
        if !spec.is_single_key() || !supports_exact_values(spec.primary_type()) {
            self.exact_values.mark_overflowed();
        }
    }

    fn reset_fields(&mut self) {
        (self.build_rows, self.distinct_keys, self.bypass_reason) = (0, 0, BYPASS_REASON_NONE);
        (self.has_null, self.has_non_null, self.has_exact_minmax) = (false, false, false);
        self.minmax = MinMax::None;
    }

    fn reset(&mut self, spec: &RuntimeFilterSpec) {
        self.reset_fields();
        self.reset_exact(spec);
        self.exact_bitset.clear_and_free();
        self.bloom.clear_and_free();
        self.symbol_cache.clear();
    }

    fn reset_and_free(&mut self) {
        self.reset_fields();
        self.exact_values.mark_overflowed();
        self.exact_bitset.clear_and_free();
        self.bloom.clear_and_free();
        self.symbol_cache.clear_and_free();
    }

    fn renew(&mut self, spec: &RuntimeFilterSpec, excess: &mut Excess) {
        self.reset_fields();
        (self.probe_row_bound, self.build_hints) = (-1, 0);
        self.exact_values.renew(excess);
        self.reset_exact(spec);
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

fn exact_value_width(spec: &RuntimeFilterSpec) -> usize {
    if !spec.is_single_key() || spec.primary_type().is_text() {
        0
    } else {
        spec.primary_type().fixed_width().unwrap_or(0)
    }
}

pub(crate) fn supports_exact_values(ty: SqlType) -> bool {
    !matches!(ty.tag(), tag::BINARY | tag::ARRAY | tag::NULL)
}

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

pub struct RuntimeFilter {
    allocator: QdbAllocator,
    tier: Tier,
    spec: RuntimeFilterSpec,
    state: AtomicI32,
    generation: AtomicU64,
    data: UnsafeCell<FilterData>,
    write_lock: Mutex<()>,
}

// SAFETY: `FilterData` is mutated only while `Unbuilt` (under `write_lock` or `JoinBuild::Merge`)
// and read immutably after `Release` publication (except `symbol_cache`, internally synchronized).
unsafe impl Send for RuntimeFilter {}
// SAFETY: as above.
unsafe impl Sync for RuntimeFilter {}

pub struct FilterPartial {
    pub has_null: bool,
    pub has_non_null: bool,
    pub minmax: MinMax,
    pub exact_values: ExactValues,
}

impl FilterPartial {
    pub fn new(spec: &RuntimeFilterSpec, alloc: &QdbAllocator) -> Self {
        let mut exact_values = ExactValues::new(exact_value_width(spec), alloc);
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

#[derive(Copy, Clone, Debug, PartialEq, Eq)]
pub enum JoinBuildPlan {
    Done,
    ScanRows,
}

impl RuntimeFilter {
    pub fn new(spec: RuntimeFilterSpec, allocator: &QdbAllocator) -> Self {
        Self::with_tier(spec, Tier::detect(), allocator)
    }

    pub fn with_tier(spec: RuntimeFilterSpec, tier: Tier, allocator: &QdbAllocator) -> Self {
        let data = FilterData::new(&spec, allocator);
        Self {
            allocator: allocator.clone(),
            tier,
            spec,
            state: AtomicI32::new(FilterState::Unbuilt as i32),
            generation: AtomicU64::new(NEXT_FILTER_GEN.fetch_add(1, Ordering::Relaxed)),
            data: UnsafeCell::new(data),
            write_lock: Mutex::new(()),
        }
    }

    #[inline(always)]
    fn lock(&self) -> MutexGuard<'_, ()> {
        self.write_lock
            .lock()
            .unwrap_or_else(PoisonError::into_inner)
    }
    #[inline(always)]
    pub(crate) fn generation(&self) -> u64 {
        let _ = self.state.load(Ordering::Acquire);
        self.generation.load(Ordering::Acquire)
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

    #[inline(always)]
    fn publish_state(&self, state: FilterState) {
        self.generation.store(
            NEXT_FILTER_GEN.fetch_add(1, Ordering::Relaxed),
            Ordering::Relaxed,
        );
        self.state.store(state as i32, Ordering::Release);
    }

    pub fn renew_in_place(&self, excess: &mut Excess) {
        let _g = self.lock();
        self.publish_state(FilterState::Unbuilt);
        // SAFETY: `write_lock` excludes writers and caller guarantees no active probes.
        unsafe { (&mut *self.data.get()).renew(&self.spec, excess) };
    }

    pub fn set_empty(&self) -> KernelResult<()> {
        let _g = self.lock();
        if self.state.load(Ordering::Acquire) != FilterState::Unbuilt as i32 {
            return Err(KernelError::invalid(
                "cannot mark an already built runtime filter empty",
            ));
        }
        // SAFETY: `write_lock` held while `Unbuilt`.
        unsafe { (&mut *self.data.get()).reset_and_free() };
        self.publish_state(FilterState::Empty);
        Ok(())
    }

    pub fn set_build_hints(&self, probe_row_bound: i64, flags: i32) {
        let _g = self.lock();
        if self.state.load(Ordering::Acquire) == FilterState::Unbuilt as i32 {
            // SAFETY: `write_lock` held while `Unbuilt`.
            let d = unsafe { &mut *self.data.get() };
            (d.probe_row_bound, d.build_hints) = (probe_row_bound, flags);
        }
    }

    /// Publishes [`FilterState::Bypassed`] without freeing or mutating filter buffers so
    /// concurrent `PopulateFilters` tasks still writing atomically cannot hit use-after-free.
    /// Backing buffers are released in [`Self::renew_in_place`] or [`Drop`] once all tasks stop.
    pub fn set_bypassed(&self) {
        let _g = self.lock();
        self.publish_state(FilterState::Bypassed);
    }

    /// # Safety
    /// Caller guarantees no probe drivers are reading this filter yet.
    pub(crate) unsafe fn bypass_and_free_before_publish(&self) {
        let _g = self.lock();
        // SAFETY: forwarded to caller; `write_lock` serializes mutation before publication.
        unsafe { (&mut *self.data.get()).reset_and_free() };
        self.publish_state(FilterState::Bypassed);
    }

    pub fn stats(&self) -> FilterStats {
        let state = self.state();
        match state {
            FilterState::Unbuilt | FilterState::Empty => {
                FilterStats { state: state as i32, ..FilterStats::default() }
            }
            FilterState::Bypassed => {
                let _g = self.lock();
                // SAFETY: `write_lock` serializes access when bypassed.
                let d = unsafe { &*self.data.get() };
                FilterStats {
                    state: state as i32,
                    build_rows: d.build_rows,
                    distinct_keys: d.distinct_keys,
                    bypass_reason: d.bypass_reason,
                    ..FilterStats::default()
                }
            }
            FilterState::Ready | FilterState::MinMaxOnly => {
                // SAFETY: `state` Acquire load observed publication.
                let d = unsafe { &*self.data.get() };
                FilterStats {
                    state: state as i32,
                    has_null: d.has_null as i32,
                    has_minmax: d.minmax.has_bounds() as i32,
                    exact_value_count: if d.exact_values.is_valid() {
                        d.exact_values.count() as i32
                    } else {
                        0
                    },
                    build_rows: d.build_rows,
                    distinct_keys: d.distinct_keys,
                    bloom_bytes: d.bloom.bytes() as u64,
                    bitset_bytes: d.exact_bitset.bytes() as u64,
                    has_non_null: d.has_non_null as i32,
                    bypass_reason: BYPASS_REASON_NONE,
                }
            }
        }
    }

    pub fn minmax(&self) -> Option<(bool, &MinMax)> {
        matches!(self.state(), FilterState::Ready | FilterState::MinMaxOnly).then(|| {
            // SAFETY: `state` Acquire load observed publication.
            let d = unsafe { &*self.data.get() };
            (d.has_null, &d.minmax)
        })
    }

    pub fn exact_values(&self) -> Option<&ExactValues> {
        self.minmax().and_then(|_| {
            // SAFETY: `minmax()` observed `Ready` or `MinMaxOnly`.
            let d = unsafe { &*self.data.get() };
            (d.exact_values.is_valid() && d.exact_values.count() > 0).then_some(&d.exact_values)
        })
    }

    pub fn passes_null(&self) -> bool {
        match self.state() {
            FilterState::Empty => false,
            FilterState::Bypassed | FilterState::Unbuilt => true,
            // SAFETY: `state` Acquire load observed publication.
            FilterState::Ready | FilterState::MinMaxOnly => {
                self.spec.all_keys_null_equal() && unsafe { &*self.data.get() }.has_null
            }
        }
    }

    #[inline]
    pub fn passes_zero_value(&self) -> bool {
        match self.state() {
            FilterState::Empty => false,
            FilterState::Bypassed | FilterState::Unbuilt => true,
            FilterState::Ready | FilterState::MinMaxOnly => {
                // SAFETY: `state` Acquire load observed publication.
                let d = unsafe { &*self.data.get() };
                if !d.has_non_null {
                    return false;
                }
                if d.exact_bitset.is_active() {
                    return d.exact_bitset.contains_raw(0);
                }
                match d.minmax {
                    MinMax::Signed64 { min, max } => {
                        if 0 < min || 0 > max {
                            return false;
                        }
                        let w = d.exact_values.value_width();
                        if d.exact_values.is_valid()
                            && d.exact_values.count() > 0
                            && w > 0
                            && w <= 8
                        {
                            return d
                                .exact_values
                                .data()
                                .chunks_exact(w)
                                .any(|c| c == &[0u8; 8][..w]);
                        }
                    }
                    MinMax::Float64 { .. } if !d.minmax.contains_float64(0.0) => return false,
                    _ => {}
                }
                !d.bloom.is_active() || d.bloom.probe_hash(hash_word(0))
            }
        }
    }

    #[inline(always)]
    pub fn has_non_null(&self) -> bool {
        match self.state() {
            FilterState::Bypassed => true,
            // SAFETY: `state` Acquire load observed publication.
            FilterState::Ready | FilterState::MinMaxOnly => {
                unsafe { &*self.data.get() }.has_non_null
            }
            _ => false,
        }
    }

    #[inline(always)]
    fn ready_data(&self) -> Result<&FilterData, bool> {
        match self.state() {
            FilterState::Empty => Err(false),
            // SAFETY: `state` Acquire load observed publication.
            FilterState::Ready => {
                let d = unsafe { &*self.data.get() };
                if d.has_non_null {
                    Ok(d)
                } else {
                    Err(false)
                }
            }
            _ => Err(true),
        }
    }

    #[inline(always)]
    fn contains_bloom_hash(&self, hash: u64) -> bool {
        match self.ready_data() {
            Err(r) => r,
            Ok(d) => !d.bloom.is_active() || d.bloom.probe_hash(hash),
        }
    }

    #[inline]
    pub fn contains_int_word(&self, word: u64) -> bool {
        match self.ready_data() {
            Err(r) => r,
            Ok(d) if d.exact_bitset.is_active() => d.exact_bitset.contains_raw(word),
            Ok(d) => !d.bloom.is_active() || d.bloom.probe_hash(hash_word(word)),
        }
    }

    #[inline]
    pub fn contains_float_bits(&self, bits: u64) -> bool {
        self.contains_bloom_hash(hash_word(bits))
    }
    #[inline]
    pub fn contains_pair_words(&self, w: [u64; 2]) -> bool {
        self.contains_bloom_hash(hash_pair_words(w))
    }
    #[inline]
    pub fn contains_quad_words(&self, w: [u64; 4]) -> bool {
        self.contains_bloom_hash(hash_quad_words(w))
    }

    #[inline]
    pub fn contains_utf8(&self, bytes: &[u8]) -> bool {
        match self.ready_data() {
            Err(r) => r,
            Ok(d) if d.exact_values.is_valid() && d.exact_values.count() > 0 => {
                d.exact_values.contains_utf8(bytes)
            }
            Ok(d) => !d.bloom.is_active() || d.bloom.probe_hash(hash_utf8(bytes)),
        }
    }

    /// # Safety
    /// Caller must already have observed `Ready` or `MinMaxOnly` via `self.state()`.
    #[inline(always)]
    pub(crate) unsafe fn published_data(&self) -> &FilterData {
        // SAFETY: forwarded to caller.
        unsafe { &*self.data.get() }
    }

    /// Shared lock-held prelude: checks `Unbuilt`, resets data, handles empty builds.
    /// Returns `Some((probe_bound, hints))` when build should continue.
    fn start_build_locked(
        &self,
        _guard: &MutexGuard<'_, ()>,
        build_rows: usize,
    ) -> Option<(i64, i32)> {
        if self.state.load(Ordering::Acquire) != FilterState::Unbuilt as i32 {
            return None;
        }
        // SAFETY: `write_lock` held while `Unbuilt`.
        let data = unsafe { &mut *self.data.get() };
        let (probe_bound, hints) = (data.probe_row_bound, data.build_hints);
        data.reset(&self.spec);
        data.build_rows = build_rows as u64;
        if build_rows == 0 {
            self.publish_state(FilterState::Empty);
            return None;
        }
        Some((probe_bound, hints))
    }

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
        let g = self.lock();
        let Some((probe_bound, hints)) = self.start_build_locked(&g, build_rows) else {
            return Ok(());
        };
        // SAFETY: `write_lock` held while `Unbuilt`.
        let data = unsafe { &mut *self.data.get() };
        let cost_bypass = should_bypass_for_cost(build_rows, probe_bound, hints);
        if cost_bypass && (hints & (BUILD_HINT_HAS_PRUNING | BUILD_HINT_MINMAX_ONLY)) == 0 {
            data.bypass_reason = BYPASS_REASON_COST;
            self.publish_state(FilterState::Bypassed);
            return Ok(());
        }
        let minmax_only = cost_bypass || (hints & BUILD_HINT_MINMAX_ONLY) != 0;
        let null_state = |hn: bool| {
            if hn && self.spec.primary_is_null_equal() {
                FilterState::Ready
            } else {
                FilterState::Empty
            }
        };
        let Some(symbols) = build_symbols else {
            (data.has_null, data.distinct_keys) = (true, 1);
            self.publish_state(null_state(true));
            return Ok(());
        };
        let seen_bits: usize = seen.iter().map(|w| w.count_ones() as usize).sum();
        data.has_null = has_null;
        if seen_bits == 0 {
            data.distinct_keys = u64::from(has_null);
            self.publish_state(null_state(has_null));
            return Ok(());
        }
        let sym_count = symbols.count();
        let has_bloom = !minmax_only
            && data
                .bloom
                .prepare_with_budget(seen_bits, &self.allocator, max_bytes);
        let (mut utf8_buf, mut hashes) = (AcVec::new_in(self.allocator.clone()), [0u64; CHUNK]);
        let (mut hash_len, mut non_null, mut oom) = (0usize, 0usize, false);
        let mut track = data.exact_values.is_valid();
        'words: for (w_idx, &word) in seen.iter().enumerate() {
            let mut bits = word;
            while bits != 0 {
                let sym_id = (w_idx * 64) as u32 + bits.trailing_zeros();
                bits &= bits - 1;
                if sym_id >= sym_count {
                    data.has_null = true;
                    continue;
                }
                // SAFETY: forwarded to caller.
                let view = unsafe { symbols.text(sym_id as i32) }?;
                if view.is_null() {
                    data.has_null = true;
                    continue;
                }
                // SAFETY: `view` is a live non-NULL UTF-16 slice into `symbols`.
                if utf16_bytes_to_canonical_utf8(
                    Utf16::bytes(unsafe { view.units::<Utf16>() }),
                    &mut utf8_buf,
                )
                .is_err()
                {
                    let _ = take_last_alloc_error();
                    oom = true;
                    break 'words;
                }
                non_null += 1;
                data.minmax.update_utf8(&utf8_buf);
                if track {
                    data.exact_values.insert_utf8(&utf8_buf);
                    track = data.exact_values.is_valid();
                }
                if has_bloom {
                    hashes[hash_len] = hash_utf8(&utf8_buf);
                    hash_len += 1;
                    if hash_len == CHUNK {
                        data.bloom.insert_hashes(&hashes);
                        hash_len = 0;
                    }
                }
            }
        }
        if has_bloom && hash_len > 0 && !oom {
            data.bloom.insert_hashes(&hashes[..hash_len]);
        }
        drop(utf8_buf);
        if oom {
            data.reset(&self.spec);
            self.publish_state(FilterState::Bypassed);
            return Ok(());
        }
        (data.has_non_null, data.distinct_keys) =
            (non_null > 0, non_null as u64 + u64::from(data.has_null));
        if non_null == 0 {
            data.bloom.clear_and_free();
            data.exact_values.mark_overflowed();
            self.publish_state(null_state(data.has_null));
            return Ok(());
        }
        if !minmax_only {
            let rem_bytes = max_bytes.saturating_sub(data.bloom.bytes());
            let pass_null = data.has_null && self.spec.primary_is_null_equal();
            // SAFETY: forwarded to caller; `symbols` is live for this build.
            unsafe {
                data.symbol_cache
                    .capture_build_seen_with_budget(symbols, seen, pass_null, rem_bytes);
            }
        }
        self.publish_state(
            if has_bloom || (data.exact_values.is_valid() && data.exact_values.count() > 0) {
                FilterState::Ready
            } else if data.minmax.has_bounds() {
                FilterState::MinMaxOnly
            } else {
                FilterState::Bypassed
            },
        );
        Ok(())
    }

    /// Prepares a single-key `SYMBOL` runtime filter for parallel chunked population from `seen`.
    /// Returns [`JoinBuildPlan::ScanRows`] when workers should call
    /// [`Self::ingest_seen_symbols_chunk_atomic`] over disjoint word ranges of `seen`, followed by
    /// [`Self::merge_symbol_partial`] and [`Self::finish_seen_symbols_build`].
    ///
    /// # Safety
    /// `build_symbols` (if `Some`) is a live, valid dictionary for this build.
    pub unsafe fn begin_seen_symbols_build_with_budget(
        &self,
        build_rows: usize,
        has_null: bool,
        build_symbols: Option<&Symbols>,
        seen: &[u64],
        seen_bits: usize,
        max_bytes: usize,
    ) -> JoinBuildPlan {
        let g = self.lock();
        let Some((probe_bound, hints)) = self.start_build_locked(&g, build_rows) else {
            return JoinBuildPlan::Done;
        };
        // SAFETY: `write_lock` held while `Unbuilt`.
        let data = unsafe { &mut *self.data.get() };
        let cost_bypass = should_bypass_for_cost(build_rows, probe_bound, hints);
        if cost_bypass && (hints & (BUILD_HINT_HAS_PRUNING | BUILD_HINT_MINMAX_ONLY)) == 0 {
            data.bypass_reason = BYPASS_REASON_COST;
            self.publish_state(FilterState::Bypassed);
            return JoinBuildPlan::Done;
        }
        let minmax_only = cost_bypass || (hints & BUILD_HINT_MINMAX_ONLY) != 0;
        let null_state = |hn: bool| {
            if hn && self.spec.primary_is_null_equal() {
                FilterState::Ready
            } else {
                FilterState::Empty
            }
        };
        let Some(symbols) = build_symbols else {
            (data.has_null, data.distinct_keys) = (true, 1);
            self.publish_state(null_state(true));
            return JoinBuildPlan::Done;
        };
        data.has_null = has_null;
        if seen_bits == 0 {
            data.distinct_keys = u64::from(has_null);
            self.publish_state(null_state(has_null));
            return JoinBuildPlan::Done;
        }
        if !minmax_only {
            let _ = data
                .bloom
                .prepare_with_budget(seen_bits, &self.allocator, max_bytes);
            let rem_bytes = max_bytes.saturating_sub(data.bloom.bytes());
            let pass_null = has_null && self.spec.primary_is_null_equal();
            // SAFETY: forwarded to caller; `symbols` is live for this build.
            unsafe {
                data.symbol_cache
                    .capture_build_seen_with_budget(symbols, seen, pass_null, rem_bytes);
            }
        }
        JoinBuildPlan::ScanRows
    }

    /// Populates bloom (atomically) and thread-local `partial` metadata for `seen[word_range]`.
    /// Returns the number of non-NULL symbols seen in this chunk.
    ///
    /// # Safety
    /// `begin_seen_symbols_build_with_budget` returned `ScanRows`, `build_symbols` is live, and no
    /// probe driver reads this filter yet.
    pub unsafe fn ingest_seen_symbols_chunk_atomic(
        &self,
        build_symbols: &Symbols,
        seen: &[u64],
        word_range: Range<usize>,
        partial: &mut FilterPartial,
        utf8_buf: &mut AcVec<u8>,
    ) -> KernelResult<usize> {
        // SAFETY: backing bloom buffer is fixed and mutated solely via relaxed atomics while Unbuilt.
        let d = unsafe { &*self.data.get() };
        let sym_count = build_symbols.count();
        let has_bloom = d.bloom.is_active();
        let mut hashes = [0u64; CHUNK];
        let (mut hash_len, mut non_null) = (0usize, 0usize);
        let mut track = partial.exact_values.is_valid();
        let end = word_range.end.min(seen.len());
        for (w_idx, &word) in seen.iter().enumerate().take(end).skip(word_range.start) {
            let mut bits = word;
            while bits != 0 {
                let sym_id = (w_idx * 64) as u32 + bits.trailing_zeros();
                bits &= bits - 1;
                if sym_id >= sym_count {
                    partial.has_null = true;
                    continue;
                }
                // SAFETY: forwarded to caller; `sym_id < sym_count`.
                let view = unsafe { build_symbols.text(sym_id as i32) }?;
                if view.is_null() {
                    partial.has_null = true;
                    continue;
                }
                // SAFETY: `view` is a live non-NULL UTF-16 slice into `build_symbols`.
                utf16_bytes_to_canonical_utf8(
                    Utf16::bytes(unsafe { view.units::<Utf16>() }),
                    utf8_buf,
                )?;
                non_null += 1;
                partial.has_non_null = true;
                partial.minmax.update_utf8(utf8_buf);
                if track {
                    partial.exact_values.insert_utf8(utf8_buf);
                    track = partial.exact_values.is_valid();
                }
                if has_bloom {
                    hashes[hash_len] = hash_utf8(utf8_buf);
                    hash_len += 1;
                    if hash_len == CHUNK {
                        d.bloom.insert_hashes_atomic(&hashes);
                        hash_len = 0;
                    }
                }
            }
        }
        if has_bloom && hash_len > 0 {
            d.bloom.insert_hashes_atomic(&hashes[..hash_len]);
        }
        Ok(non_null)
    }

    pub fn merge_symbol_partial(&self, partial: &FilterPartial, non_null: usize) {
        let _g = self.lock();
        if self.state.load(Ordering::Acquire) != FilterState::Unbuilt as i32 {
            return;
        }
        // SAFETY: `write_lock` held while `Unbuilt`.
        let d = unsafe { &mut *self.data.get() };
        d.has_null |= partial.has_null;
        d.has_non_null |= partial.has_non_null;
        d.distinct_keys = d.distinct_keys.saturating_add(non_null as u64);
        d.minmax.merge_from(&partial.minmax);
        d.exact_values.merge_from(&partial.exact_values);
    }

    pub fn finish_seen_symbols_build(&self) {
        let _g = self.lock();
        if self.state.load(Ordering::Acquire) != FilterState::Unbuilt as i32 {
            return;
        }
        // SAFETY: `write_lock` held while `Unbuilt`.
        let d = unsafe { &mut *self.data.get() };
        let non_null = d.distinct_keys;
        d.distinct_keys = non_null.saturating_add(u64::from(d.has_null));
        if non_null == 0 {
            d.bloom.clear_and_free();
            d.exact_values.mark_overflowed();
            d.symbol_cache.clear();
            let st = if d.has_null && self.spec.primary_is_null_equal() {
                FilterState::Ready
            } else {
                FilterState::Empty
            };
            self.publish_state(st);
            return;
        }
        let st = if d.bloom.is_active() || (d.exact_values.is_valid() && d.exact_values.count() > 0)
        {
            FilterState::Ready
        } else if d.minmax.has_bounds() {
            FilterState::MinMaxOnly
        } else {
            FilterState::Bypassed
        };
        self.publish_state(st);
    }

    pub fn begin_join_build_with_budget(
        &self,
        build_rows: usize,
        known_range: Option<KeyRange>,
        max_bytes: usize,
    ) -> JoinBuildPlan {
        let g = self.lock();
        let Some((probe_bound, hints)) = self.start_build_locked(&g, build_rows) else {
            return JoinBuildPlan::Done;
        };
        // SAFETY: `write_lock` held while `Unbuilt`.
        let data = unsafe { &mut *self.data.get() };
        let init_range = |d: &mut FilterData, ty: SqlType, r: KeyRange| -> Option<FilterState> {
            d.has_null =
                is_nullable_type(ty) && self.spec.primary_is_null_equal() && r.has_sentinel;
            if r.is_empty() {
                return Some(if d.has_null {
                    d.distinct_keys = 1;
                    FilterState::Ready
                } else {
                    FilterState::Empty
                });
            }
            (d.has_non_null, d.has_exact_minmax, d.minmax) =
                (true, true, MinMax::Signed64 { min: r.min, max: r.max });
            None
        };
        let cost_bypass = should_bypass_for_cost(build_rows, probe_bound, hints);
        let minmax_only = (hints & BUILD_HINT_MINMAX_ONLY) != 0;
        if cost_bypass || minmax_only {
            if ((hints & BUILD_HINT_HAS_PRUNING) != 0 || minmax_only) && self.spec.is_single_key() {
                let ty = self.spec.primary_type();
                if let Some(r) = known_range.filter(|_| has_exact_key_range(ty)) {
                    let st = init_range(data, ty, r).unwrap_or_else(|| {
                        data.distinct_keys = build_rows as u64;
                        FilterState::MinMaxOnly
                    });
                    self.publish_state(st);
                    return JoinBuildPlan::Done;
                }
                if supports_minmax(ty) {
                    return JoinBuildPlan::ScanRows;
                }
            }
            data.bypass_reason = if cost_bypass {
                BYPASS_REASON_COST
            } else {
                BYPASS_REASON_NONE
            };
            self.publish_state(FilterState::Bypassed);
            return JoinBuildPlan::Done;
        }
        if self.spec.is_single_key() {
            let ty = self.spec.primary_type();
            if let Some(r) = known_range.filter(|_| has_exact_key_range(ty)) {
                if let Some(st) = init_range(data, ty, r) {
                    self.publish_state(st);
                    return JoinBuildPlan::Done;
                }
                let dist = r.distance();
                if (ExactBitset::is_dense(dist, build_rows)
                    && data
                        .exact_bitset
                        .prepare_with_budget(r.min as u64, dist, max_bytes))
                    || (build_rows <= MAX_BLOOM_KEYS
                        && data
                            .bloom
                            .prepare_with_budget(build_rows, &self.allocator, max_bytes))
                {
                    return JoinBuildPlan::ScanRows;
                }
                data.distinct_keys = build_rows as u64;
                self.publish_state(FilterState::MinMaxOnly);
                return JoinBuildPlan::Done;
            }
            if let Some((min_raw, span)) = match ty.tag() {
                tag::BOOLEAN => Some((0u64, 1u64)),
                tag::BYTE => Some((i8::MIN as i64 as u64, 255)),
                tag::SHORT => Some((i16::MIN as i64 as u64, 65_535)),
                tag::CHAR => Some((1, 65_534)),
                _ => None,
            } {
                let _ = data
                    .exact_bitset
                    .prepare_with_budget(min_raw, span, max_bytes);
                return JoinBuildPlan::ScanRows;
            }
            if build_rows <= MAX_BLOOM_KEYS {
                let _ = data
                    .bloom
                    .prepare_with_budget(build_rows, &self.allocator, max_bytes);
            }
            if data.bloom.is_active() || supports_minmax(ty) || supports_exact_values(ty) {
                return JoinBuildPlan::ScanRows;
            }
        } else if build_rows <= MAX_BLOOM_KEYS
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

    /// # Safety
    /// `run` holds valid rows matching `fields`, `key_symbols` are live, and `stored_word` (when
    /// `Some`) matches byte offset 0 of every row.
    pub(crate) unsafe fn ingest_join_run_with_stored_word(
        &self,
        run: RowRun,
        stride: usize,
        fields: &[Field],
        key_symbols: &[Option<Symbols>],
        stored_word: Option<KeyForm>,
        utf8_buf: &mut AcVec<u8>,
    ) -> KernelResult<()> {
        let _g = self.lock();
        if self.state.load(Ordering::Acquire) != FilterState::Unbuilt as i32 {
            return Ok(());
        }
        // SAFETY: `write_lock` held while `Unbuilt`.
        let d = unsafe { &mut *self.data.get() };
        let sink = Sink::Exclusive(&mut d.exact_bitset, &mut d.bloom);
        let acc = BuildAcc {
            has_null: &mut d.has_null,
            has_non_null: &mut d.has_non_null,
            minmax: &mut d.minmax,
            exact: &mut d.exact_values,
        };
        // SAFETY: forwarded to caller.
        unsafe {
            ingest_run(IngestArgs {
                tier: self.tier,
                spec: &self.spec,
                run,
                stride,
                fields,
                key_symbols,
                stored_word,
                skip_minmax: d.has_exact_minmax,
                acc,
                sink,
                utf8_buf,
            })
        }
    }

    /// # Safety
    /// Same as [`Self::ingest_join_run_with_stored_word`].
    #[allow(clippy::too_many_arguments)]
    pub(crate) unsafe fn ingest_join_run_atomic_with_stored_word(
        &self,
        run: RowRun,
        stride: usize,
        fields: &[Field],
        key_symbols: &[Option<Symbols>],
        stored_word: Option<KeyForm>,
        partial: &mut FilterPartial,
        utf8_buf: &mut AcVec<u8>,
    ) -> KernelResult<()> {
        // SAFETY: backing buffers are fixed and only mutated via relaxed atomics while `Unbuilt`.
        let d = unsafe { &*self.data.get() };
        let sink = Sink::Atomic(&d.exact_bitset, &d.bloom);
        let acc = BuildAcc {
            has_null: &mut partial.has_null,
            has_non_null: &mut partial.has_non_null,
            minmax: &mut partial.minmax,
            exact: &mut partial.exact_values,
        };
        // SAFETY: forwarded to caller.
        unsafe {
            ingest_run(IngestArgs {
                tier: self.tier,
                spec: &self.spec,
                run,
                stride,
                fields,
                key_symbols,
                stored_word,
                skip_minmax: d.has_exact_minmax,
                acc,
                sink,
                utf8_buf,
            })
        }
    }

    pub fn merge_partial(&self, partial: &FilterPartial) {
        let _g = self.lock();
        if self.state.load(Ordering::Acquire) != FilterState::Unbuilt as i32 {
            return;
        }
        // SAFETY: `write_lock` held while `Unbuilt`.
        let d = unsafe { &mut *self.data.get() };
        d.has_null |= partial.has_null;
        d.has_non_null |= partial.has_non_null;
        if !d.has_exact_minmax {
            d.minmax.merge_from(&partial.minmax);
        }
        d.exact_values.merge_from(&partial.exact_values);
    }

    pub fn finish_join_build(&self) {
        let _g = self.lock();
        if self.state.load(Ordering::Acquire) != FilterState::Unbuilt as i32 {
            return;
        }
        // SAFETY: `write_lock` held while `Unbuilt`.
        let d = unsafe { &mut *self.data.get() };
        d.distinct_keys = compute_distinct_keys(d, self.tier);
        let state = if !d.has_non_null {
            d.bloom.clear_and_free();
            d.exact_bitset.clear_and_free();
            if d.has_null && self.spec.all_keys_null_equal() {
                FilterState::Ready
            } else {
                FilterState::Empty
            }
        } else if d.exact_bitset.is_active()
            || d.bloom.is_active()
            || (d.exact_values.is_valid() && d.exact_values.count() > 0)
        {
            FilterState::Ready
        } else if d.minmax.has_bounds() {
            FilterState::MinMaxOnly
        } else {
            FilterState::Bypassed
        };
        self.publish_state(state);
    }
}

fn compute_distinct_keys(d: &FilterData, tier: Tier) -> u64 {
    if d.exact_values.is_valid() && d.exact_values.count() > 0 {
        d.exact_values.count() as u64 + u64::from(d.has_null)
    } else if d.exact_bitset.is_active() {
        d.exact_bitset.count_ones(tier) + u64::from(d.has_null)
    } else {
        d.build_rows
    }
}

impl Renew for RuntimeFilter {
    fn renew(&mut self, excess: &mut Excess) {
        self.renew_in_place(excess);
    }
}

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
    finish_columns(fold_word(
        fold_word(fold_word(fold_word(COLUMNS_SEED, w[0]), w[1]), w[2]),
        w[3],
    ))
}

enum Sink<'a> {
    Exclusive(&'a mut ExactBitset, &'a mut WordBloom),
    Atomic(&'a ExactBitset, &'a WordBloom),
}

impl Sink<'_> {
    #[inline(always)]
    fn has_bitset(&self) -> bool {
        match self {
            Self::Exclusive(b, _) => b.is_active(),
            Self::Atomic(b, _) => b.is_active(),
        }
    }
    #[inline(always)]
    fn has_bloom(&self) -> bool {
        match self {
            Self::Exclusive(_, b) => b.is_active(),
            Self::Atomic(_, b) => b.is_active(),
        }
    }
    #[inline(always)]
    fn insert_bitset(&mut self, v: &[u64]) {
        match self {
            Self::Exclusive(b, _) => b.insert_raw_batch(v),
            Self::Atomic(b, _) => b.insert_raw_batch_atomic(v),
        }
    }
    #[inline(always)]
    fn insert_bloom(&mut self, h: &[u64]) {
        match self {
            Self::Exclusive(_, b) => b.insert_hashes(h),
            Self::Atomic(_, b) => b.insert_hashes_atomic(h),
        }
    }
}

struct BuildAcc<'a> {
    has_null: &'a mut bool,
    has_non_null: &'a mut bool,
    minmax: &'a mut MinMax,
    exact: &'a mut ExactValues,
}

/// Reads canonical UTF-8 bytes from a text/symbol cell at `addr` (`None` when NULL).
///
/// # Safety
/// `addr` points to a valid value of type `ty`, and `sym` (if `Some`) is live.
#[inline(always)]
pub(crate) unsafe fn read_row_utf8(
    addr: *const u8,
    ty: SqlType,
    sym: Option<Symbols>,
    utf8_buf: &mut AcVec<u8>,
) -> KernelResult<Option<&[u8]>> {
    // SAFETY: forwarded to caller.
    unsafe {
        match ty.tag() {
            tag::VARCHAR | tag::VARCHAR_SLICE => {
                let v = (addr as *const View).read_unaligned();
                Ok((!v.is_null()).then(|| v.bytes(SqlType::VARCHAR)))
            }
            tag::STRING => {
                let v = (addr as *const View).read_unaligned();
                if v.is_null() {
                    return Ok(None);
                }
                utf16_bytes_to_canonical_utf8(Utf16::bytes(v.units::<Utf16>()), utf8_buf)?;
                Ok(Some(utf8_buf.as_slice()))
            }
            _ => {
                let k = (addr as *const i32).read_unaligned();
                let Some(s) = sym.filter(|s| {
                    k >= 0 && (k as u32) < s.count() && (!s.is_shared() || s.has_text(k))
                }) else {
                    return Ok(None);
                };
                let v = s.text(k)?;
                if v.is_null() {
                    return Ok(None);
                }
                utf16_bytes_to_canonical_utf8(Utf16::bytes(v.units::<Utf16>()), utf8_buf)?;
                Ok(Some(utf8_buf.as_slice()))
            }
        }
    }
}

struct IngestArgs<'a> {
    tier: Tier,
    spec: &'a RuntimeFilterSpec,
    run: RowRun,
    stride: usize,
    fields: &'a [Field],
    key_symbols: &'a [Option<Symbols>],
    stored_word: Option<KeyForm>,
    skip_minmax: bool,
    acc: BuildAcc<'a>,
    sink: Sink<'a>,
    utf8_buf: &'a mut AcVec<u8>,
}

unsafe fn ingest_run(args: IngestArgs<'_>) -> KernelResult<()> {
    if args.run.rows == 0 {
        return Ok(());
    }
    if args.spec.is_single_key() {
        return dispatch(
            args.tier,
            IngestSingleTask {
                run: args.run,
                stride: args.stride,
                field: args.fields[0],
                ty: args.spec.primary_type(),
                sym: args.key_symbols.first().copied().flatten(),
                use_stored_hash: args.stored_word == Some(KeyForm::Hash),
                skip_minmax: args.skip_minmax,
                acc: args.acc,
                sink: args.sink,
                utf8_buf: args.utf8_buf,
            },
        );
    }
    if !args.sink.has_bloom() {
        return Ok(());
    }
    // SAFETY: forwarded to caller.
    unsafe { ingest_composite_fallback(args) }
}

struct IngestSingleTask<'a> {
    run: RowRun,
    stride: usize,
    field: Field,
    ty: SqlType,
    sym: Option<Symbols>,
    use_stored_hash: bool,
    skip_minmax: bool,
    acc: BuildAcc<'a>,
    sink: Sink<'a>,
    utf8_buf: &'a mut AcVec<u8>,
}

impl SimdTask for IngestSingleTask<'_> {
    type Output = KernelResult<()>;
    #[inline(always)]
    fn run<S: Simd>(self, simd: S) -> KernelResult<()> {
        let Self {
            run,
            stride,
            field,
            ty,
            sym,
            use_stored_hash,
            skip_minmax,
            acc,
            mut sink,
            utf8_buf,
        } = self;
        let BuildAcc { has_null, has_non_null, minmax, exact } = acc;
        let (rows, row_base, base) = (
            run.rows,
            run.start as usize,
            run.start as usize + field.offset,
        );
        let (has_bitset, has_bloom) = (sink.has_bitset(), sink.has_bloom());

        macro_rules! ingest_int {
            ($mode:ident, $t:ty, $null:expr, $signed:literal) => {{
                let (mut words, mut hashes, mut range, mut r) =
                    (Words::new(), [0u64; CHUNK], KeyRange::EMPTY, 0);
                while r < rows {
                    let end = (r + CHUNK).min(rows);
                    let (mut n, mut track) = (0, exact.is_valid());
                    while r < end {
                        // SAFETY: `run` holds `rows` valid rows of `stride`.
                        let mut v = unsafe { ((base + r * stride) as *const $t).read_unaligned() };
                        if stringify!($mode) == "bool" {
                            v = (v != 0) as $t;
                        }
                        if $null == Some(v) {
                            *has_null = true;
                        } else {
                            words.0[n] = if $signed { v as i64 as u64 } else { v as u64 };
                            n += 1;
                            if track {
                                exact.insert_fixed(&v.to_le_bytes());
                                track = exact.is_valid();
                            }
                        }
                        r += 1;
                    }
                    if n > 0 {
                        *has_non_null = true;
                        if stringify!($mode) != "geo"
                            && (!skip_minmax || stringify!($mode) == "u32")
                        {
                            words.pad(n);
                            simd.fold_range(&words, n, i64::MIN, &mut range);
                        }
                        if has_bitset {
                            sink.insert_bitset(&words.0[..n]);
                        } else if has_bloom {
                            words.pad(n);
                            simd.hash_words(&words, &mut hashes, n);
                            sink.insert_bloom(&hashes[..n]);
                        }
                    }
                }
                if !range.is_empty() {
                    if stringify!($mode) == "u32" {
                        minmax.update_unsigned32(range.min as u32);
                        minmax.update_unsigned32(range.max as u32);
                    } else if stringify!($mode) != "geo" && !skip_minmax {
                        minmax.update_signed64(range.min);
                        minmax.update_signed64(range.max);
                    }
                }
            }};
        }

        macro_rules! ingest_float {
            ($bits:ty, $f:ty) => {{
                let (mut words, mut hashes, mut r) = (Words::new(), [0u64; CHUNK], 0);
                while r < rows {
                    let end = (r + CHUNK).min(rows);
                    let (mut n, mut track) = (0, exact.is_valid());
                    while r < end {
                        // SAFETY: `run` holds `rows` valid rows of `stride`.
                        let b = unsafe { ((base + r * stride) as *const $bits).read_unaligned() };
                        let f = <$f>::from_bits(b);
                        if f.is_nan() {
                            *has_null = true;
                        } else {
                            let canon = (f + 0.0).to_bits();
                            minmax.update_float64(f as f64);
                            words.0[n] = canon as u64;
                            n += 1;
                            if track {
                                exact.insert_fixed(&canon.to_le_bytes());
                                track = exact.is_valid();
                            }
                        }
                        r += 1;
                    }
                    if n > 0 {
                        *has_non_null = true;
                        if has_bloom {
                            words.pad(n);
                            simd.hash_words(&words, &mut hashes, n);
                            sink.insert_bloom(&hashes[..n]);
                        }
                    }
                }
            }};
        }

        macro_rules! ingest_wide {
            ($N:literal, $w:ident => $is_null:expr, $mm_stmt:block, $hash_fn:ident) => {{
                let (mut hashes, mut n, mut track) = ([0u64; CHUNK], 0, exact.is_valid());
                for r in 0..rows {
                    // SAFETY: `run` holds `rows` valid rows of `stride`.
                    let $w = unsafe { ((base + r * stride) as *const [u64; $N]).read_unaligned() };
                    if $is_null {
                        *has_null = true;
                    } else {
                        *has_non_null = true;
                        $mm_stmt
                        if track {
                            let mut raw = [0u8; $N * 8];
                            for (i, limb) in $w.iter().enumerate() {
                                raw[i * 8..i * 8 + 8].copy_from_slice(&limb.to_le_bytes());
                            }
                            exact.insert_fixed(&raw);
                            track = exact.is_valid();
                        }
                        if has_bloom {
                            hashes[n] = $hash_fn($w);
                            n += 1;
                            if n == CHUNK {
                                sink.insert_bloom(&hashes);
                                n = 0;
                            }
                        }
                    }
                }
                if n > 0 {
                    sink.insert_bloom(&hashes[..n]);
                }
            }};
        }

        match ty.tag() {
            tag::BOOLEAN => ingest_int!(bool, u8, None::<u8>, false),
            tag::BYTE => ingest_int!(i64, i8, None::<i8>, true),
            tag::SHORT => ingest_int!(i64, i16, None::<i16>, true),
            tag::DECIMAL8 => ingest_int!(i64, i8, Some(i8::MIN), true),
            tag::DECIMAL16 => ingest_int!(i64, i16, Some(i16::MIN), true),
            tag::INT | tag::DECIMAL32 => ingest_int!(i64, i32, Some(nulls::INT), true),
            tag::LONG | tag::DATE | tag::TIMESTAMP | tag::DECIMAL64 => {
                ingest_int!(i64, i64, Some(nulls::LONG), true)
            }
            tag::CHAR => ingest_int!(u32, u16, Some(0u16), false),
            tag::IPV4 => ingest_int!(u32, u32, Some(0u32), false),
            tag::GEOBYTE => ingest_int!(geo, i8, Some(-1i8), true),
            tag::GEOSHORT => ingest_int!(geo, i16, Some(-1i16), true),
            tag::GEOINT => ingest_int!(geo, i32, Some(-1i32), true),
            tag::GEOLONG => ingest_int!(geo, i64, Some(-1i64), true),
            tag::FLOAT => ingest_float!(u32, f32),
            tag::DOUBLE => ingest_float!(u64, f64),
            tag::DECIMAL128 => {
                ingest_wide!(2, w => decimal128_to_i128(w) == i128::MIN, { minmax.update_signed128(decimal128_to_i128(w)); }, hash_pair_words)
            }
            tag::UUID | tag::LONG128 => {
                ingest_wide!(2, w => is_uuid_null(w), { minmax.update_unsigned128(w[0], w[1]); }, hash_pair_words)
            }
            tag::INTERVAL => ingest_wide!(2, w => is_uuid_null(w), {}, hash_pair_words),
            tag::DECIMAL256 => {
                ingest_wide!(4, w => is_decimal256_null(w), { minmax.update_signed256(w); }, hash_quad_words)
            }
            tag::LONG256 => ingest_wide!(4, w => is_long256_null(w), {}, hash_quad_words),
            tag::VARCHAR | tag::VARCHAR_SLICE | tag::STRING | tag::SYMBOL => {
                if ty.tag() == tag::SYMBOL && sym.is_none() {
                    *has_null = true;
                    return Ok(());
                }
                let (mut hashes, mut n, mut track) = ([0u64; CHUNK], 0, exact.is_valid());
                for r in 0..rows {
                    // SAFETY: `run` holds `rows` valid rows of `stride`; `sym` is live.
                    let Some(bytes) = (unsafe {
                        read_row_utf8((base + r * stride) as *const u8, ty, sym, utf8_buf)?
                    }) else {
                        *has_null = true;
                        continue;
                    };
                    *has_non_null = true;
                    minmax.update_utf8(bytes);
                    if track {
                        exact.insert_utf8(bytes);
                        track = exact.is_valid();
                    }
                    if has_bloom {
                        hashes[n] = if use_stored_hash && ty.tag() == tag::VARCHAR {
                            // SAFETY: single-key `VARCHAR` rows store their hash at offset 0.
                            unsafe { ((row_base + r * stride) as *const u64).read_unaligned() }
                        } else {
                            hash_utf8(bytes)
                        };
                        n += 1;
                        if n == CHUNK {
                            sink.insert_bloom(&hashes);
                            n = 0;
                        }
                    }
                }
                if n > 0 {
                    sink.insert_bloom(&hashes[..n]);
                }
            }
            tag::BINARY | tag::ARRAY => {
                let (mut hashes, mut n) = ([0u64; CHUNK], 0);
                for r in 0..rows {
                    // SAFETY: `run` holds `rows` valid rows of `stride`.
                    let v = unsafe { ((base + r * stride) as *const View).read_unaligned() };
                    if v.is_null() {
                        *has_null = true;
                    } else {
                        *has_non_null = true;
                        if has_bloom {
                            hashes[n] = if ty.tag() == tag::ARRAY {
                                unsafe { hash_array(v, ty) }
                            } else {
                                hash_var(unsafe { v.bytes(SqlType::BINARY) })
                            };
                            n += 1;
                            if n == CHUNK {
                                sink.insert_bloom(&hashes);
                                n = 0;
                            }
                        }
                    }
                }
                if n > 0 {
                    sink.insert_bloom(&hashes[..n]);
                }
            }
            tag::NULL => *has_null = true,
            _ => {}
        }
        Ok(())
    }
}

/// Folds one component of a composite key at `addr` into `acc`, returning `(next_acc, is_null)`.
/// Shared by both composite build fallback and composite probe fallback.
///
/// # Safety
/// `addr` points to a readable value of type `ty`, and `sym` (if `Some`) is live.
#[inline(always)]
pub(crate) unsafe fn fold_row_field(
    acc: u64,
    packed_shift: Option<u32>,
    addr: *const u8,
    ty: SqlType,
    sym: Option<Symbols>,
    utf8_buf: &mut AcVec<u8>,
) -> KernelResult<(u64, bool)> {
    #[inline(always)]
    fn put(acc: u64, shift: Option<u32>, w: u64) -> u64 {
        match shift {
            Some(s) => acc | (w << s),
            None => fold_word(acc, w),
        }
    }
    // SAFETY: forwarded to caller.
    unsafe {
        Ok(match ty.tag() {
            tag::BOOLEAN => (put(acc, packed_shift, u64::from(*addr != 0)), false),
            tag::BYTE | tag::DECIMAL8 | tag::GEOBYTE => {
                let v = *addr;
                let n = (ty.tag() == tag::DECIMAL8 && v == i8::MIN as u8)
                    || (ty.tag() == tag::GEOBYTE && v == (-1i8) as u8);
                (put(acc, packed_shift, v as u64), n)
            }
            tag::SHORT | tag::CHAR | tag::DECIMAL16 | tag::GEOSHORT => {
                let v = (addr as *const u16).read_unaligned();
                let n = match ty.tag() {
                    tag::CHAR => v == 0,
                    tag::DECIMAL16 => v == i16::MIN as u16,
                    tag::GEOSHORT => v == (-1i16) as u16,
                    _ => false,
                };
                (put(acc, packed_shift, v as u64), n)
            }
            tag::INT | tag::DECIMAL32 | tag::IPV4 | tag::GEOINT | tag::FLOAT => {
                let v = (addr as *const u32).read_unaligned();
                let (w, n) = match ty.tag() {
                    tag::IPV4 => (v as u64, v == 0),
                    tag::GEOINT => (v as u64, v == (-1i32) as u32),
                    tag::FLOAT => {
                        let f = f32::from_bits(v);
                        let is_n = f.is_nan();
                        (
                            if is_n {
                                f32::NAN.to_bits() as u64
                            } else {
                                (f + 0.0).to_bits() as u64
                            },
                            is_n,
                        )
                    }
                    _ => (v as u64, v == nulls::INT as u32),
                };
                (put(acc, packed_shift, w), n)
            }
            tag::LONG
            | tag::DATE
            | tag::TIMESTAMP
            | tag::DECIMAL64
            | tag::GEOLONG
            | tag::DOUBLE => {
                let v = (addr as *const u64).read_unaligned();
                let (w, n) = match ty.tag() {
                    tag::GEOLONG => (v, v == (-1i64) as u64),
                    tag::DOUBLE => {
                        let f = f64::from_bits(v);
                        let is_n = f.is_nan();
                        (
                            if is_n {
                                f64::NAN.to_bits()
                            } else {
                                (f + 0.0).to_bits()
                            },
                            is_n,
                        )
                    }
                    _ => (v, v == nulls::LONG as u64),
                };
                (put(acc, packed_shift, w), n)
            }
            tag::DECIMAL128 | tag::UUID | tag::LONG128 | tag::INTERVAL => {
                let w = (addr as *const [u64; 2]).read_unaligned();
                let n = if ty.tag() == tag::DECIMAL128 {
                    decimal128_to_i128(w) == i128::MIN
                } else {
                    is_uuid_null(w)
                };
                (fold_word(fold_word(acc, w[0]), w[1]), n)
            }
            tag::DECIMAL256 | tag::LONG256 => {
                let w = (addr as *const [u64; 4]).read_unaligned();
                let n = if ty.tag() == tag::DECIMAL256 {
                    is_decimal256_null(w)
                } else {
                    is_long256_null(w)
                };
                (
                    fold_word(fold_word(fold_word(fold_word(acc, w[0]), w[1]), w[2]), w[3]),
                    n,
                )
            }
            tag::VARCHAR | tag::VARCHAR_SLICE | tag::STRING | tag::SYMBOL => {
                match read_row_utf8(addr, ty, sym, utf8_buf)? {
                    Some(b) => (fold_word(acc, word_of_utf8(b)), false),
                    None => (fold_word(acc, NULL_TEXT_WORD), true),
                }
            }
            tag::BINARY | tag::ARRAY => {
                let view = (addr as *const View).read_unaligned();
                if view.is_null() {
                    (fold_word(acc, View::NULL.head()), true)
                } else {
                    (
                        fold_word(
                            acc,
                            if ty.tag() == tag::ARRAY {
                                hash_array(view, ty)
                            } else {
                                hash_var(view.bytes(SqlType::BINARY))
                            },
                        ),
                        false,
                    )
                }
            }
            tag::NULL => (put(acc, packed_shift, 0), true),
            _ => (acc, false),
        })
    }
}

unsafe fn ingest_composite_fallback(mut args: IngestArgs<'_>) -> KernelResult<()> {
    let (form, keys) = (args.spec.composite_form(), args.spec.keys());
    let (mut hashes, mut n) = ([0u64; CHUNK], 0usize);
    for r in 0..args.run.rows {
        let row_addr = args.run.start as usize + r * args.stride;
        let (mut cur, mut shift, mut skip) = (
            if form == KeyForm::Hash {
                COLUMNS_SEED
            } else {
                0
            },
            0u32,
            false,
        );
        for (i, (field, key)) in args.fields.iter().zip(keys).enumerate() {
            let sym = args.key_symbols.get(i).copied().flatten();
            // SAFETY: forwarded to caller.
            let (next, is_n) = unsafe {
                fold_row_field(
                    cur,
                    (form != KeyForm::Hash).then_some(shift),
                    (row_addr + field.offset) as *const u8,
                    key.ty,
                    sym,
                    args.utf8_buf,
                )?
            };
            cur = next;
            shift += 8 * key.ty.fixed_width().unwrap_or(0) as u32;
            if is_n {
                *args.acc.has_null = true;
                if !key.is_null_equal {
                    skip = true;
                    break;
                }
            }
        }
        if !skip {
            *args.acc.has_non_null = true;
            hashes[n] = match form {
                KeyForm::Hash => finish_columns(cur),
                KeyForm::Word32 => hash_word(cur as i32 as i64 as u64),
                KeyForm::Word64 => hash_word(cur),
            };
            n += 1;
            if n == CHUNK {
                args.sink.insert_bloom(&hashes);
                n = 0;
            }
        }
    }
    if n > 0 {
        args.sink.insert_bloom(&hashes[..n]);
    }
    Ok(())
}
