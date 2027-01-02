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
//! Probe-only admission cap for aggregated `GROUP BY ... LIMIT N` without `ORDER BY`.
//!
//! # Protocol
//!
//! 1. **Phase 1 (`STATE_ADMITTING`, Driver 0 alone).** Driver 0 admits distinct keys into its own
//!    `Groups` table until either `cap` distinct keys are admitted or [`ADMISSION_SCAN_ROWS`] rows
//!    have been scanned:
//!    - When `groups.len() == cap`: Driver 0 swaps its populated `KeyMap` into [`FrozenKeySet`],
//!      builds an optional L1 prefilter for a fixed-width key column, and publishes
//!      [`STATE_FROZEN`] with `Ordering::Release`.
//!    - When [`ADMISSION_SCAN_ROWS`] rows finish with fewer than `cap` distinct keys (or Java's
//!      lead coordinator calls [`CappedState::end_admission`]): publishes [`STATE_DISABLED`] so all
//!      drivers run normal full-parallel `HashGroups`, retaining Driver 0's partial groups.
//! 2. **Phase 2 (`STATE_FROZEN`, all workers lock-free in parallel).** Each worker probes the
//!    frozen `KeyMap` directly via `KeyMap::find_integers_any(&self)` (direct array lookup for
//!    dense 32-bit integer/symbol keys) or `KeyMap::find(&self)`:
//!    - Admission capping is restricted to fixed-state specs (`!spec.has_growing_aggs`), so
//!      unmatched rows (`NO_NUMBER`) map branchlessly to an unused dummy state slot `cap` and run
//!      ordinary `Target::Numbered` aggregate updates at full uncapped speed.
//!    - For dense fixed-width keys (e.g. `UserID`), an L1-resident SIMD prefilter skips
//!      non-matching rows while few rows match, and disables itself on skewed high-hit batches.
//! 3. **Phase 3 ([`merge_capped_sources`]).** Swaps the largest populated worker to index `0`,
//!    merges worker `1..W` slots `0..cap` into worker `0`, and exposes `FrozenKeySet`'s frozen
//!    `KeyMap` keys alongside worker `0`'s merged states.

use crate::allocator::{AcVec, QdbAllocator};
use crate::kernel::error::{KernelError, KernelResult};
use crate::kernel::expr::input::{layout, ColumnDesc};
use crate::kernel::expr::types::{null_bytes, tag, SqlType};
use crate::kernel::group::hash::{Found, GroupDriver, Grouping};
use crate::kernel::group::inputs::GroupInput;
use crate::kernel::group::spec::GroupSpec;
use crate::kernel::group::table::{merge_states, GroupRun};
use crate::kernel::hash::{hash_lanes, hash_word};
use crate::kernel::key_columns::SymbolKeys;
use crate::kernel::key_map::{KeyMap, NO_NUMBER};
use crate::kernel::key_spec::KeySpec;
use crate::kernel::lists::{room_for, Excess, Renew};
use crate::kernel::progress::Progress;
use crate::kernel::simd::{dispatch, has_any, RowList, Simd, SimdTask, Tier, CHUNK, WORD};
use crate::kernel::tokens::Tokens;
use crate::kernel::BATCH_ROWS;
use std::cell::UnsafeCell;
use std::hint::select_unpredictable;
use std::simd::cmp::SimdPartialEq;
use std::simd::num::SimdUint;
use std::simd::{u32x16, u32x8, u64x8};
use std::sync::atomic::{AtomicBool, AtomicU8, AtomicUsize, Ordering};

/// Maximum `LIMIT N` group count eligible for probe-only admission capping.
pub(super) const MAX_CAPPED_GROUPS: usize = 4_096;

/// Maximum rows Driver 0 scans during Phase 1 before falling back to uncapped full-parallel
/// `HashGroups` on low-cardinality inputs.
pub(super) const ADMISSION_SCAN_ROWS: usize = 65_536;

/// Normal uncapped `HashGroups` mode (or fallback after low-cardinality / high-match Phase 1).
pub(super) const STATE_DISABLED: u8 = 0;
/// Phase 1: Driver 0 is admitting up to `cap` distinct keys before releasing peers.
pub(super) const STATE_ADMITTING: u8 = 1;
/// Phase 2: `FrozenKeySet` is immutable and all drivers probe lock-free in parallel.
pub(super) const STATE_FROZEN: u8 = 2;

/// Return code of [`FrozenKeySet::scan_prefilter_column`] when the prefilter cannot run on the
/// supplied column (e.g., not frozen, no 8-byte prefilter, or column type mismatch).
pub(super) const PREFILTER_SCAN_UNSUPPORTED: i64 = -1;
/// Return code of [`FrozenKeySet::scan_prefilter_column`] when an absent column's canonical NULL
/// matches the frozen key set so every row in the window survives.
pub(super) const PREFILTER_SCAN_MATCH_ALL: i64 = -2;

/// Maximum distinct 8-byte values handled by exact SIMD register equality.
const MAX_EXACT_VALUES: usize = 16;

/// Rows scanned per SIMD prefilter window on dense 8-byte keys.
const SCAN_WINDOW_ROWS: usize = 4_096;

/// Computes the 3-bit mask within a 64-bit split Bloom block.
#[inline(always)]
fn bloom_mask(hash: u64) -> u64 {
    (1u64 << ((hash >> 16) & 63)) | (1u64 << ((hash >> 22) & 63)) | (1u64 << ((hash >> 28) & 63))
}

/// Computes the block index within a power-of-two split Bloom table.
#[inline(always)]
fn bloom_block(hash: u64, block_mask: usize) -> usize {
    (hash as usize) & block_mask
}

/// Column metadata for an optional L1-resident SIMD prefilter over a fixed-width key column.
#[derive(Copy, Clone)]
struct PrefilterCol {
    batch_col: u32,
    ty: SqlType,
    width: u8,
}

/// Reads a 1-, 2-, 4-, or 8-byte little-endian unsigned value at `ptr` widened to `u64`.
///
/// # Safety
/// `ptr` points to at least `width` readable bytes.
#[inline(always)]
unsafe fn read_width_u64(ptr: *const u8, width: u8) -> u64 {
    // SAFETY: forwarded to the caller.
    unsafe {
        match width {
            1 => *ptr as u64,
            2 => (ptr as *const u16).read_unaligned() as u64,
            4 => (ptr as *const u32).read_unaligned() as u64,
            _ => (ptr as *const u64).read_unaligned(),
        }
    }
}

/// Optional L1-resident SIMD prefilter over a 1-, 2-, 4-, or 8-byte fixed-width key column.
enum Prefilter {
    None,
    /// Exact 256-bit table for 1-byte keys (`BYTE`), zero false positives.
    Bitset256 {
        col: PrefilterCol,
        bits: [u64; 4],
    },
    /// Exact value set (`<= 16` distinct values), zero-extended to `u64`.
    Exact {
        col: PrefilterCol,
        count: usize,
        vals: [u64; MAX_EXACT_VALUES],
    },
    /// Split 64-bit Bloom filter over values zero-extended to `u64`.
    Bloom {
        col: PrefilterCol,
        block_mask: usize,
        blocks: AcVec<u64>,
    },
}

impl Prefilter {
    fn build(
        key: &KeySpec,
        map: &KeyMap,
        cap: usize,
        allocator: &QdbAllocator,
    ) -> KernelResult<Self> {
        // Prefer the widest fixed-width non-BOOLEAN key column (8 > 4 > 2 > 1) so composite
        // `(LONG, VARCHAR)` keys prefilter on the 8-byte key first.
        let mut best: Option<(usize, PrefilterCol, usize)> = None;
        for (col_idx, field) in map.layout().fields().iter().enumerate() {
            // Skip floating-point columns: raw bit prefiltering would falsely reject `-0.0`
            // and non-canonical `NaN` payloads that `KeyMap` canonicalizes to `+0.0` / qNaN.
            if field.ty.is_variable()
                || matches!(field.ty.tag(), tag::BOOLEAN | tag::FLOAT | tag::DOUBLE)
                || !matches!(field.width, 1 | 2 | 4 | 8)
            {
                continue;
            }
            let width = field.width as u8;
            if best.is_none_or(|(_, cur, _)| width > cur.width) {
                best = Some((
                    col_idx,
                    PrefilterCol {
                        batch_col: key.columns[col_idx],
                        ty: field.ty,
                        width,
                    },
                    field.offset,
                ));
                if width == 8 {
                    break;
                }
            }
        }
        let Some((_, col, offset)) = best else {
            return Ok(Self::None);
        };
        let keys = map.keys();

        let mut uniq = [0u64; MAX_EXACT_VALUES];
        let mut count = 0usize;
        let mut overflowed = false;
        for slot in 0..cap {
            // SAFETY: `offset` addresses `col.width` readable bytes inside `map.keys()`.
            let v = unsafe {
                read_width_u64((keys.row(slot) as usize + offset) as *const u8, col.width)
            };
            if !uniq[..count].contains(&v) {
                if count < MAX_EXACT_VALUES {
                    uniq[count] = v;
                    count += 1;
                } else {
                    overflowed = true;
                    break;
                }
            }
        }
        if !overflowed {
            let first = uniq[0];
            uniq[count..].fill(first);
            return Ok(Self::Exact { col, count, vals: uniq });
        }
        if col.width == 1 {
            let mut bits = [0u64; 4];
            for slot in 0..cap {
                // SAFETY: as above.
                let b = unsafe { *((keys.row(slot) as usize + offset) as *const u8) } as usize;
                bits[b >> 6] |= 1u64 << (b & 63);
            }
            return Ok(Self::Bitset256 { col, bits });
        }
        // 16 bits per key on average -> < 0.2% false-positive rate with 3 bits/block, <= 8 KiB.
        let num_blocks = cap.div_ceil(4).next_power_of_two().clamp(8, 1_024);
        let block_mask = num_blocks - 1;
        let mut blocks = AcVec::new_in(allocator.clone());
        blocks.resize(num_blocks, 0u64)?;
        for slot in 0..cap {
            // SAFETY: as above.
            let v = unsafe {
                read_width_u64((keys.row(slot) as usize + offset) as *const u8, col.width)
            };
            let h = hash_word(v);
            blocks[bloom_block(h, block_mask)] |= bloom_mask(h);
        }
        Ok(Self::Bloom { col, block_mask, blocks })
    }

    fn column(&self) -> Option<PrefilterCol> {
        match *self {
            Self::None => None,
            Self::Bitset256 { col, .. } | Self::Exact { col, .. } | Self::Bloom { col, .. } => {
                Some(col)
            }
        }
    }

    fn test_u64(&self, v: u64) -> bool {
        match self {
            Self::None => true,
            Self::Bitset256 { bits, .. } => {
                let b = (v as u8) as usize;
                ((bits[b >> 6] >> (b & 63)) & 1) != 0
            }
            Self::Exact { count, vals, .. } => vals[..*count].contains(&v),
            Self::Bloom { block_mask, blocks, .. } => {
                let h = hash_word(v);
                let m = bloom_mask(h);
                (blocks[bloom_block(h, *block_mask)] & m) == m
            }
        }
    }

    fn scan_bytes(
        &self,
        tier: Tier,
        bytes: &[u8],
        rows: usize,
        base_row: usize,
        out: &mut [u32],
    ) -> usize {
        if rows == 0 {
            return 0;
        }
        match self {
            Self::None => 0,
            Self::Bitset256 { bits, .. } => {
                let mut count = 0usize;
                for (i, &b) in bytes[..rows].iter().enumerate() {
                    if ((bits[(b as usize) >> 6] >> (b & 63)) & 1) != 0 {
                        out[count] = (base_row + i) as u32;
                        count += 1;
                    }
                }
                count
            }
            Self::Exact { col, count, vals } => dispatch(
                tier,
                ScanExact {
                    bytes,
                    width: col.width,
                    rows,
                    base_row,
                    count: *count,
                    vals,
                    out,
                },
            ),
            Self::Bloom { col, block_mask, blocks } => dispatch(
                tier,
                ScanBloom {
                    bytes,
                    width: col.width,
                    rows,
                    base_row,
                    block_mask: *block_mask,
                    blocks,
                    out,
                },
            ),
        }
    }
}

/// Immutable snapshot of the `cap` admitted keys (Driver 0's frozen [`KeyMap`]) and optional
/// fixed-width SIMD prefilter, shared lock-free across all workers during Phase 2 and read in Phase 3.
pub(super) struct FrozenKeySet {
    cap: usize,
    map: KeyMap,
    prefilter: Prefilter,
}

impl Renew for FrozenKeySet {
    fn renew(&mut self, excess: &mut Excess) {
        self.cap = 0;
        self.map.renew(excess);
        if let Prefilter::Bloom { blocks, .. } = &mut self.prefilter {
            blocks.renew(excess);
        }
        self.prefilter = Prefilter::None;
    }
}

impl FrozenKeySet {
    fn new(key: &KeySpec, tier: Tier, allocator: &QdbAllocator) -> KernelResult<Self> {
        Ok(Self {
            cap: 0,
            map: KeyMap::new(&key.shape, tier, allocator)?,
            prefilter: Prefilter::None,
        })
    }

    pub(super) fn cap(&self) -> usize {
        self.cap
    }

    pub(super) fn keys_row0(&self) -> u64 {
        self.map.keys().row(0)
    }

    pub(super) fn key_stride(&self) -> usize {
        self.map.keys().stride()
    }

    /// Returns the input batch column index of the active fixed-width SIMD prefilter, or `None`
    /// when no eligible fixed-width key column exists.
    pub(super) fn prefilter_column(&self) -> Option<u32> {
        self.prefilter.column().map(|c| c.batch_col)
    }

    /// Scans `rows` contiguous fixed-width values in `bytes` (or canonical NULL for every row when
    /// `is_absent` is true) through the immutable frozen SIMD prefilter, writing strictly ascending
    /// matching row offsets `0..rows` into `out`.
    pub(super) fn scan_prefilter_column(
        &self,
        tier: Tier,
        bytes: &[u8],
        col_type: i32,
        rows: usize,
        is_absent: bool,
        out: &mut [u32],
    ) -> KernelResult<i64> {
        let Some(col) = self.prefilter.column() else {
            return Ok(PREFILTER_SCAN_UNSUPPORTED);
        };
        if col_type != col.ty.code() {
            return Ok(PREFILTER_SCAN_UNSUPPORTED);
        }
        if rows == 0 {
            return Ok(0);
        }
        if rows > u32::MAX as usize {
            return Err(KernelError::invalid("prefilter row count overflows u32"));
        }
        let width = col.width as usize;
        if is_absent {
            let Some(null_raw) = null_bytes(col.ty) else {
                return Ok(PREFILTER_SCAN_UNSUPPORTED);
            };
            if null_raw.len() < width {
                return Err(KernelError::invalid(
                    "prefilter null bytes shorter than width",
                ));
            }
            // SAFETY: `null_raw.len() >= width`.
            let null_val = unsafe { read_width_u64(null_raw.as_ptr(), col.width) };
            let is_hit = self.prefilter.test_u64(null_val);
            return Ok(if is_hit { PREFILTER_SCAN_MATCH_ALL } else { 0 });
        }
        let needed_bytes = rows
            .checked_mul(width)
            .ok_or_else(|| KernelError::invalid("prefilter row byte count overflow"))?;
        if bytes.len() < needed_bytes {
            return Err(KernelError::invalid(
                "prefilter data buffer shorter than rows * width",
            ));
        }
        // `scan_bytes` may write up to `WORD` trailing lanes past `rows` via SIMD stores.
        let required_out = rows
            .checked_add(WORD)
            .ok_or_else(|| KernelError::invalid("prefilter output capacity overflow"))?;
        if out.len() < required_out {
            return Err(KernelError::invalid(
                "prefilter output buffer smaller than rows + WORD",
            ));
        }
        Ok(self
            .prefilter
            .scan_bytes(tier, &bytes[..needed_bytes], rows, 0, out) as i64)
    }
}

/// Shared execution-level state for capped admission, owned by [`Grouping`].
pub(super) struct CappedState {
    state: AtomicU8,
    /// Guards exclusive access to the `UnsafeCell` fields during `STATE_ADMITTING`.
    /// Never touched on the lock-free `STATE_FROZEN` hot path.
    admit_active: AtomicBool,
    /// Address of the sole [`GroupDriver`] that admitted keys during `STATE_ADMITTING` (`0` = none yet).
    /// Synchronized by `admit_active` (`Acquire`/`Release`); never touched on `STATE_FROZEN`.
    admit_owner: AtomicUsize,
    cap: usize,
    /// Rows processed by Driver 0 during Phase 1 (exclusive while `admit_active` is held).
    admitted_seen_rows: UnsafeCell<usize>,
    /// Whether Phase 1 is probing batches in lookup-only mode after seeing 0 new keys.
    use_find_mode: UnsafeCell<bool>,
    /// Immutable frozen key set once `state == STATE_FROZEN`.
    frozen: UnsafeCell<FrozenKeySet>,
}

// SAFETY: `admit_owner`, `admitted_seen_rows`, `use_find_mode`, and `frozen` are mutated only
// while holding `admit_active` during `STATE_ADMITTING` before the Release transition to
// `STATE_FROZEN`/`STATE_DISABLED`, or under `&mut self` in `Grouping::renew` /
// `set_admission_cap`. Peer workers read `frozen` only after an Acquire load observes
// `STATE_FROZEN`, and `KeyMap::find(&self)` has no interior mutability.
unsafe impl Send for CappedState {}
// SAFETY: as above.
unsafe impl Sync for CappedState {}

struct AdmitGuard<'a>(&'a AtomicBool);

impl Drop for AdmitGuard<'_> {
    fn drop(&mut self) {
        self.0.store(false, Ordering::Release);
    }
}

impl Renew for CappedState {
    fn renew(&mut self, excess: &mut Excess) {
        self.state.store(STATE_DISABLED, Ordering::Relaxed);
        self.admit_active.store(false, Ordering::Relaxed);
        self.admit_owner.store(0, Ordering::Relaxed);
        self.cap = 0;
        *self.admitted_seen_rows.get_mut() = 0;
        *self.use_find_mode.get_mut() = false;
        self.frozen.get_mut().renew(excess);
    }
}

impl CappedState {
    pub(super) fn new(key: &KeySpec, tier: Tier, allocator: &QdbAllocator) -> KernelResult<Self> {
        Ok(Self {
            state: AtomicU8::new(STATE_DISABLED),
            admit_active: AtomicBool::new(false),
            admit_owner: AtomicUsize::new(0),
            cap: 0,
            admitted_seen_rows: UnsafeCell::new(0),
            use_find_mode: UnsafeCell::new(false),
            frozen: UnsafeCell::new(FrozenKeySet::new(key, tier, allocator)?),
        })
    }

    pub(super) fn arm(&mut self, cap: usize) {
        debug_assert!((1..=MAX_CAPPED_GROUPS).contains(&cap));
        self.cap = cap;
        self.admit_active.store(false, Ordering::Relaxed);
        self.admit_owner.store(0, Ordering::Relaxed);
        *self.admitted_seen_rows.get_mut() = 0;
        *self.use_find_mode.get_mut() = false;
        self.state.store(STATE_ADMITTING, Ordering::Release);
    }

    pub(super) fn disable(&mut self) {
        self.cap = 0;
        self.admit_active.store(false, Ordering::Relaxed);
        self.admit_owner.store(0, Ordering::Relaxed);
        *self.admitted_seen_rows.get_mut() = 0;
        *self.use_find_mode.get_mut() = false;
        self.state.store(STATE_DISABLED, Ordering::Release);
    }

    #[inline(always)]
    pub(super) fn state(&self) -> u8 {
        self.state.load(Ordering::Acquire)
    }

    #[inline(always)]
    pub(super) fn is_decided(&self) -> bool {
        self.state.load(Ordering::Acquire) != STATE_ADMITTING
    }

    #[inline(always)]
    pub(super) fn is_frozen(&self) -> bool {
        self.state.load(Ordering::Acquire) == STATE_FROZEN
    }

    /// Transitions `STATE_ADMITTING -> STATE_DISABLED` when the coordinator ends the lead phase
    /// early (e.g., selective filter or slow IO). Leaves `STATE_FROZEN` untouched and returns
    /// the resulting state.
    pub(super) fn end_admission(&self) -> u8 {
        match self.state.compare_exchange(
            STATE_ADMITTING,
            STATE_DISABLED,
            Ordering::Release,
            Ordering::Acquire,
        ) {
            Ok(_) => STATE_DISABLED,
            Err(actual) => actual,
        }
    }

    #[inline(always)]
    pub(super) fn frozen(&self) -> Option<&FrozenKeySet> {
        if self.state.load(Ordering::Acquire) == STATE_FROZEN {
            // SAFETY: `frozen` is finalized before Release store of `STATE_FROZEN` and immutable
            // until `&mut self` renew/arm/drop.
            Some(unsafe { &*self.frozen.get() })
        } else {
            None
        }
    }
}

/// Reusable per-driver scratch buffers for Phase 1 / Phase 2 capped probing (zero per-batch alloc).
pub(super) struct CappedScratch {
    admit_cols: AcVec<ColumnDesc>,
    sub_cols: AcVec<ColumnDesc>,
    work: ProbeWork,
}

struct ProbeWork {
    numbers: AcVec<u32>,
    cand_rows: AcVec<u32>,
    remapped_cols: AcVec<ColumnDesc>,
    remapped_tokens: AcVec<u64>,
    phys_indices: AcVec<i32>,
    unique_maps: AcVec<(u64, i32, i32, usize)>,
    col_map_offset: AcVec<usize>,
    /// Disables the 8-byte prefilter for the remainder of this execution if hit rate is skewed high.
    prefilter_enabled: bool,
}

impl Renew for CappedScratch {
    fn renew(&mut self, excess: &mut Excess) {
        self.admit_cols.renew(excess);
        self.sub_cols.renew(excess);
        self.work.renew(excess);
    }
}

impl Renew for ProbeWork {
    fn renew(&mut self, excess: &mut Excess) {
        self.numbers.renew(excess);
        self.cand_rows.renew(excess);
        self.remapped_cols.renew(excess);
        self.remapped_tokens.renew(excess);
        self.phys_indices.renew(excess);
        self.unique_maps.renew(excess);
        self.col_map_offset.renew(excess);
        self.prefilter_enabled = true;
    }
}

impl CappedScratch {
    pub(super) fn new(allocator: &QdbAllocator) -> Self {
        Self {
            admit_cols: AcVec::new_in(allocator.clone()),
            sub_cols: AcVec::new_in(allocator.clone()),
            work: ProbeWork {
                numbers: AcVec::new_in(allocator.clone()),
                cand_rows: AcVec::new_in(allocator.clone()),
                remapped_cols: AcVec::new_in(allocator.clone()),
                remapped_tokens: AcVec::new_in(allocator.clone()),
                phys_indices: AcVec::new_in(allocator.clone()),
                unique_maps: AcVec::new_in(allocator.clone()),
                col_map_offset: AcVec::new_in(allocator.clone()),
                prefilter_enabled: true,
            },
        }
    }
}

/// Phase 1: Driver 0 admits distinct keys up to `capped.cap` without overshooting, then either
/// disables the cap (`STATE_DISABLED`) on high-match small tables or freezes its existing `KeyMap`
/// into `FrozenKeySet` (`STATE_FROZEN`) for lock-free parallel probing.
///
/// # Safety
/// As for [`GroupDriver::push`], and only Driver 0 calls this while `state == STATE_ADMITTING`.
pub(super) unsafe fn push_admitting(
    driver: &mut GroupDriver,
    grouping: &Grouping,
    capped: &CappedState,
    input: &GroupInput,
) -> KernelResult<Progress> {
    if input.rows == 0 && !driver.is_ended() {
        return Ok(Progress::NeedsInput);
    }
    driver.validate_push(grouping)?;
    // Acquire exclusive admission access before reading/mutating the `UnsafeCell` fields.
    // If a peer concurrently enters `push_admitting`, try to transition `STATE_ADMITTING ->
    // STATE_DISABLED`. If the lead driver already committed `STATE_FROZEN`, route this peer to
    // `push_frozen` so it never inserts unaligned local groups under `STATE_FROZEN`.
    if capped
        .admit_active
        .compare_exchange(false, true, Ordering::Acquire, Ordering::Relaxed)
        .is_err()
    {
        if capped.end_admission() == STATE_FROZEN {
            if let Some(frozen) = capped.frozen() {
                return unsafe { push_frozen(driver, grouping, frozen, input) };
            }
        }
        return unsafe { driver.push_step_uncapped(grouping, input) };
    }
    let admit_guard = AdmitGuard(&capped.admit_active);
    match capped.state() {
        STATE_ADMITTING => {}
        STATE_FROZEN => {
            drop(admit_guard);
            if let Some(frozen) = capped.frozen() {
                return unsafe { push_frozen(driver, grouping, frozen, input) };
            }
            return unsafe { driver.push_step_uncapped(grouping, input) };
        }
        _ => {
            drop(admit_guard);
            return unsafe { driver.push_step_uncapped(grouping, input) };
        }
    }
    // Enforce single-driver ownership across sequential Phase-1 batches: if another driver
    // already admitted partial groups into its own table, disable capping so no driver holds
    // unaligned local groups when a different driver later freezes `STATE_FROZEN`.
    let driver_id = (driver as *const GroupDriver) as usize;
    let owner = capped.admit_owner.load(Ordering::Relaxed);
    if owner == 0 {
        capped.admit_owner.store(driver_id, Ordering::Relaxed);
    } else if owner != driver_id {
        let state = capped.end_admission();
        drop(admit_guard);
        debug_assert_eq!(state, STATE_DISABLED);
        return unsafe { driver.push_step_uncapped(grouping, input) };
    }
    let spec = &*grouping.spec;
    let key = spec.key()?;
    let cap = capped.cap;

    driver.ensure_open()?;
    let allocator = driver.allocator().clone();
    let mut scratch = driver.take_capped_scratch(&allocator)?;

    driver.set_ended(true);
    let mut offset = 0usize;
    // SAFETY: Driver 0 has exclusive access to these cells while `state == STATE_ADMITTING`.
    let mut seen = unsafe { *capped.admitted_seen_rows.get() };
    let mut use_find_mode = unsafe { *capped.use_find_mode.get() };

    let result: KernelResult<Progress> = (|| {
        while offset < input.rows {
            let current_groups = driver.table_group_count();
            if current_groups >= cap {
                return Err(KernelError::invalid(
                    "capped admission driver reached cap without freezing",
                ));
            }
            if use_find_mode {
                let step = BATCH_ROWS.min(input.rows - offset);
                let sub = input.part(offset, step, &mut scratch.admit_cols)?;
                // SAFETY: forwarded to the caller.
                let (failure, miss) = unsafe { driver.probe_existing_admitting(spec, key, &sub) }?;
                if let Some(error) = failure {
                    unsafe { driver.record_failure(error) }?;
                    return Ok(Progress::Failed);
                }
                if miss == step {
                    if let Some(error) = unsafe { driver.add_existing_admitting(spec, &sub, step) }?
                    {
                        unsafe { driver.record_failure(error) }?;
                        return Ok(Progress::Failed);
                    }
                    offset += step;
                    seen = seen.saturating_add(step);
                    driver.add_seen_rows(step);
                    if seen >= ADMISSION_SCAN_ROWS {
                        return unsafe {
                            disable_and_finish_tail(
                                driver,
                                grouping,
                                capped,
                                input,
                                offset,
                                seen,
                                use_find_mode,
                                &mut scratch.admit_cols,
                            )
                        };
                    }
                    continue;
                }
                if miss > 0 {
                    let sub_hit = input.part(offset, miss, &mut scratch.admit_cols)?;
                    if let Some(error) =
                        unsafe { driver.read_and_add_existing_admitting(spec, &sub_hit, miss) }?
                    {
                        unsafe { driver.record_failure(error) }?;
                        return Ok(Progress::Failed);
                    }
                    offset += miss;
                    seen = seen.saturating_add(miss);
                    driver.add_seen_rows(miss);
                }
                use_find_mode = false;
                continue;
            }

            let step = (cap - current_groups)
                .min(BATCH_ROWS)
                .min(input.rows - offset);
            let sub = input.part(offset, step, &mut scratch.admit_cols)?;
            // SAFETY: forwarded to the caller.
            if let Some(error) = unsafe { driver.add_batch_admitting(spec, grouping, &sub) }? {
                unsafe { driver.record_failure(error) }?;
                return Ok(Progress::Failed);
            }
            offset += step;
            seen = seen.saturating_add(step);
            driver.add_seen_rows(step);

            let new_groups = driver.table_group_count();
            if new_groups >= cap {
                // Only drop the cap when a static dictionary bound proves the entire key domain
                // fits comfortably near `cap` (never guess from hit rate, which misclassifies
                // clustered/run-ordered high-cardinality streams and causes full-table grouping).
                let known_bound = grouping.key_cardinality_bound() as usize;
                let is_known_small_set = known_bound > 0 && known_bound <= cap.saturating_mul(2);
                if is_known_small_set {
                    return unsafe {
                        disable_and_finish_tail(
                            driver,
                            grouping,
                            capped,
                            input,
                            offset,
                            seen,
                            false,
                            &mut scratch.admit_cols,
                        )
                    };
                }
                // Freeze Driver 0's KeyMap via CAS. If `end_admission()` won the race
                // (`STATE_DISABLED`), fall back to uncapped ingestion from `offset` with zero
                // lost or double-counted rows.
                if !unsafe { freeze_driver_map(driver, key, capped, cap, seen, &allocator) }? {
                    return unsafe {
                        disable_and_finish_tail(
                            driver,
                            grouping,
                            capped,
                            input,
                            offset,
                            seen,
                            false,
                            &mut scratch.admit_cols,
                        )
                    };
                }
                if offset < input.rows {
                    let tail = input.part(offset, input.rows - offset, &mut scratch.admit_cols)?;
                    // SAFETY: `STATE_FROZEN` is published and `frozen` is now immutable.
                    let frozen = unsafe { &*capped.frozen.get() };
                    let progress = unsafe {
                        push_frozen_inner(
                            driver,
                            grouping,
                            frozen,
                            &tail,
                            &mut scratch.sub_cols,
                            &mut scratch.work,
                        )
                    }?;
                    if progress == Progress::Failed {
                        return Ok(Progress::Failed);
                    }
                }
                driver.set_ended(false);
                return Ok(Progress::NeedsInput);
            }

            if seen >= ADMISSION_SCAN_ROWS {
                return unsafe {
                    disable_and_finish_tail(
                        driver,
                        grouping,
                        capped,
                        input,
                        offset,
                        seen,
                        use_find_mode,
                        &mut scratch.admit_cols,
                    )
                };
            }

            if new_groups == current_groups {
                use_find_mode = true;
            }
        }

        unsafe {
            *capped.admitted_seen_rows.get() = seen;
            *capped.use_find_mode.get() = use_find_mode;
        }
        driver.set_ended(false);
        Ok(Progress::NeedsInput)
    })();

    driver.put_capped_scratch(scratch);
    result
}

#[allow(clippy::too_many_arguments)]
unsafe fn disable_and_finish_tail(
    driver: &mut GroupDriver,
    grouping: &Grouping,
    capped: &CappedState,
    input: &GroupInput,
    offset: usize,
    seen: usize,
    use_find_mode: bool,
    admit_cols: &mut AcVec<ColumnDesc>,
) -> KernelResult<Progress> {
    unsafe {
        *capped.admitted_seen_rows.get() = seen;
        *capped.use_find_mode.get() = use_find_mode;
    }
    capped.end_admission();
    debug_assert_eq!(capped.state(), STATE_DISABLED);
    driver.set_ended(false);
    if offset < input.rows {
        let tail = input.part(offset, input.rows - offset, admit_cols)?;
        return unsafe { driver.push_step_uncapped(grouping, &tail) };
    }
    Ok(Progress::NeedsInput)
}

/// Builds the optional 8-byte prefilter, swaps Driver 0's populated `KeyMap` into
/// `capped.frozen`, and publishes `STATE_FROZEN` via `compare_exchange(STATE_ADMITTING,
/// STATE_FROZEN)`. Returns `Ok(true)` if frozen, or rolls back `frozen.map` into `driver` and
/// returns `Ok(false)` when `end_admission()` concurrently transitioned to `STATE_DISABLED`.
/// Exception-safe on OOM.
unsafe fn freeze_driver_map(
    driver: &mut GroupDriver,
    key: &KeySpec,
    capped: &CappedState,
    cap: usize,
    seen: usize,
    allocator: &QdbAllocator,
) -> KernelResult<bool> {
    let prefilter = Prefilter::build(key, driver.table_map_ref()?, cap, allocator)?;
    // SAFETY: Driver 0 has exclusive access to `capped.frozen` before `STATE_FROZEN` Release CAS.
    let frozen = unsafe { &mut *capped.frozen.get() };
    driver.swap_table_map(&mut frozen.map)?;
    frozen.cap = cap;
    frozen.prefilter = prefilter;
    unsafe {
        *capped.admitted_seen_rows.get() = seen;
        *capped.use_find_mode.get() = false;
    }
    if capped
        .state
        .compare_exchange(
            STATE_ADMITTING,
            STATE_FROZEN,
            Ordering::Release,
            Ordering::Acquire,
        )
        .is_err()
    {
        // `end_admission()` concurrently published `STATE_DISABLED`; restore Driver 0's KeyMap
        // so uncapped ingestion continues seamlessly without an orphaned dummy state row.
        driver.swap_table_map(&mut frozen.map)?;
        frozen.cap = 0;
        frozen.prefilter = Prefilter::None;
        return Ok(false);
    }
    Ok(true)
}

/// Phase 2: Lock-free probe-only batch ingestion against an immutable frozen `KeyMap`.
///
/// # Safety
/// As for [`GroupDriver::push`], and `frozen` stays immutable for the duration of this call.
pub(super) unsafe fn push_frozen(
    driver: &mut GroupDriver,
    grouping: &Grouping,
    frozen: &FrozenKeySet,
    input: &GroupInput,
) -> KernelResult<Progress> {
    if input.rows == 0 && !driver.is_ended() {
        return Ok(Progress::NeedsInput);
    }
    driver.validate_push(grouping)?;
    driver.set_ended(true);
    let allocator = driver.allocator().clone();
    let mut scratch = driver.take_capped_scratch(&allocator)?;
    // SAFETY: forwarded to the caller.
    let result = unsafe {
        push_frozen_inner(
            driver,
            grouping,
            frozen,
            input,
            &mut scratch.sub_cols,
            &mut scratch.work,
        )
    };
    driver.put_capped_scratch(scratch);
    let progress = result?;
    if progress == Progress::NeedsInput {
        driver.set_ended(false);
    }
    Ok(progress)
}

/// Inner Phase 2 implementation reusing `sub_cols` and `work` without borrow conflicts on `driver`.
///
/// # Safety
/// As for [`push_frozen`].
unsafe fn push_frozen_inner(
    driver: &mut GroupDriver,
    grouping: &Grouping,
    frozen: &FrozenKeySet,
    input: &GroupInput,
    sub_cols: &mut AcVec<ColumnDesc>,
    work: &mut ProbeWork,
) -> KernelResult<Progress> {
    if input.rows == 0 {
        return Ok(Progress::NeedsInput);
    }
    let spec = &*grouping.spec;
    let key = spec.key()?;
    let tier = driver.tier();
    let has_errors = has_column_errors(spec, key, input)?;

    // Optional L1 SIMD prefilter for dense 8-byte key columns (e.g. ClickBench Q17 `UserID`)
    // when error-free and hit rate stays low.
    if !has_errors && work.prefilter_enabled {
        if let Some(col) = frozen.prefilter.column().filter(|c| c.width == 8) {
            let desc = input.columns[col.batch_col as usize];
            if desc.ty == col.ty.code() {
                if let Some(bytes) = dense_fixed_u64_bytes(&desc, input.rows) {
                    let mut win_start = 0usize;
                    while win_start < input.rows {
                        let win_len = SCAN_WINDOW_ROWS.min(input.rows - win_start);
                        if !work.prefilter_enabled {
                            let progress = unsafe {
                                probe_range_direct(
                                    driver, spec, key, frozen, input, win_start, input.rows, false,
                                    sub_cols, work,
                                )
                            }?;
                            return Ok(progress);
                        }
                        let win_bytes = &bytes[win_start * 8..(win_start + win_len) * 8];
                        let out = room_for(win_len + WORD, &mut work.cand_rows)?;
                        let cand_count = frozen
                            .prefilter
                            .scan_bytes(tier, win_bytes, win_len, win_start, out);
                        if cand_count == 0 {
                            win_start += win_len;
                            continue;
                        }
                        if cand_count * 4 <= win_len {
                            // Sparse candidates (<= 25%): remap only surviving rows for KeyMap::find.
                            let mut pos = 0usize;
                            while pos < cand_count {
                                let take = BATCH_ROWS.min(cand_count - pos);
                                let progress = unsafe {
                                    probe_candidate_slice(
                                        driver, spec, key, frozen, input, work, pos, take,
                                    )
                                }?;
                                if progress == Progress::Failed {
                                    return Ok(Progress::Failed);
                                }
                                pos += take;
                            }
                        } else {
                            // High prefilter pass rate: probe directly via KeyMap::find without remapping.
                            if cand_count * 2 > win_len {
                                work.prefilter_enabled = false;
                            }
                            let progress = unsafe {
                                probe_range_direct(
                                    driver,
                                    spec,
                                    key,
                                    frozen,
                                    input,
                                    win_start,
                                    win_start + win_len,
                                    false,
                                    sub_cols,
                                    work,
                                )
                            }?;
                            if progress == Progress::Failed {
                                return Ok(Progress::Failed);
                            }
                        }
                        win_start += win_len;
                    }
                    return Ok(Progress::NeedsInput);
                }
            }
        }
    }

    unsafe {
        probe_range_direct(
            driver, spec, key, frozen, input, 0, input.rows, has_errors, sub_cols, work,
        )
    }
}

/// Probes `input[from..end]` in `BATCH_ROWS` chunks directly via `frozen.map.find(&self)`.
#[allow(clippy::too_many_arguments)]
unsafe fn probe_range_direct(
    driver: &mut GroupDriver,
    spec: &GroupSpec,
    key: &KeySpec,
    frozen: &FrozenKeySet,
    input: &GroupInput,
    mut from: usize,
    end: usize,
    has_errors: bool,
    sub_cols: &mut AcVec<ColumnDesc>,
    work: &mut ProbeWork,
) -> KernelResult<Progress> {
    while from < end {
        let len = BATCH_ROWS.min(end - from);
        let sub = input.part(from, len, sub_cols)?;
        let progress =
            unsafe { probe_and_update_chunk(driver, spec, key, frozen, &sub, has_errors, work) }?;
        if progress == Progress::Failed {
            return Ok(Progress::Failed);
        }
        from += len;
    }
    Ok(Progress::NeedsInput)
}

/// Remaps `work.cand_rows[pos..pos + take]` into a dense sub-batch and runs
/// [`probe_and_update_chunk`].
#[allow(clippy::too_many_arguments)]
unsafe fn probe_candidate_slice(
    driver: &mut GroupDriver,
    spec: &GroupSpec,
    key: &KeySpec,
    frozen: &FrozenKeySet,
    input: &GroupInput,
    work: &mut ProbeWork,
    pos: usize,
    take: usize,
) -> KernelResult<Progress> {
    // SAFETY: `pos + take <= work.cand_rows.len()`, and `remap_input_rows` does not touch `cand_rows`.
    let cand_ptr = work.cand_rows.as_ptr();
    let cand_rows = unsafe { std::slice::from_raw_parts(cand_ptr.add(pos), take) };
    unsafe {
        remap_input_rows(
            input,
            cand_rows,
            Some(&key.columns),
            spec,
            &mut work.remapped_cols,
            &mut work.remapped_tokens,
            &mut work.phys_indices,
            &mut work.unique_maps,
            &mut work.col_map_offset,
        )?;
    }
    let sub_cols_ptr = work.remapped_cols.as_ptr();
    let sub_cols_len = work.remapped_cols.len();
    let tier = driver.tier();
    {
        // SAFETY: `work.remapped_cols` is immutable until after this block.
        let sub_cols = unsafe { std::slice::from_raw_parts(sub_cols_ptr, sub_cols_len) };
        let keys = driver.keys_mut()?;
        if let Some(error) =
            unsafe { keys.read_columns(&key.shape, sub_cols, &key.columns, take, tier) }?
        {
            unsafe { driver.record_failure(error) }?;
            return Ok(Progress::Failed);
        }
        keys.fill_words(take, SymbolKeys::Own, tier)?;
        let numbers = room_for(take, &mut work.numbers)?;
        unsafe { frozen.map.find(keys, numbers) }?;
    }
    debug_assert!(!spec.has_growing_aggs);
    let sub = GroupInput {
        columns: &work.remapped_cols,
        rows: take,
        tokens: Tokens::Each(&work.remapped_tokens),
        lasting: &[],
    };
    unsafe { apply_found_fixed(driver, spec, frozen.cap, &sub, false, &mut work.numbers) }
}

/// Probes `sub` (`<= BATCH_ROWS`) against `frozen.map` via `KeyMap::find(&self)` and updates
/// matched fixed-size group states via [`apply_found_fixed`].
unsafe fn probe_and_update_chunk(
    driver: &mut GroupDriver,
    spec: &GroupSpec,
    key: &KeySpec,
    frozen: &FrozenKeySet,
    sub: &GroupInput,
    has_errors: bool,
    work: &mut ProbeWork,
) -> KernelResult<Progress> {
    let tier = driver.tier();
    {
        let keys = driver.keys_mut()?;
        // SAFETY: forwarded to the caller.
        if let Some(error) =
            unsafe { keys.read_columns(&key.shape, sub.columns, &key.columns, sub.rows, tier) }?
        {
            unsafe { driver.record_failure(error) }?;
            return Ok(Progress::Failed);
        }
        let numbers = room_for(sub.rows, &mut work.numbers)?;
        let is_found = keys
            .integers()
            .is_some_and(|integers| frozen.map.find_integers_any(integers, numbers));
        if !is_found {
            keys.fill_words(sub.rows, SymbolKeys::Own, tier)?;
            // SAFETY: `frozen.map` is immutable during `STATE_FROZEN`.
            unsafe { frozen.map.find(keys, numbers) }?;
        }
    }
    debug_assert!(!spec.has_growing_aggs);
    unsafe { apply_found_fixed(driver, spec, frozen.cap, sub, has_errors, &mut work.numbers) }
}

/// Fixed-state helper: maps `NO_NUMBER` branchlessly to dummy state slot `cap` and runs ordinary
/// `Target::Numbered` aggregate updates with zero remapping.
unsafe fn apply_found_fixed(
    driver: &mut GroupDriver,
    spec: &GroupSpec,
    cap: usize,
    sub: &GroupInput,
    has_errors: bool,
    numbers_vec: &mut AcVec<u32>,
) -> KernelResult<Progress> {
    let numbers = numbers_vec.get_mut(..sub.rows).unwrap_or_default();
    let dummy = cap as u32;
    let mut any_hit = false;
    for n in numbers.iter_mut() {
        let is_hit = *n != NO_NUMBER;
        any_hit |= is_hit;
        *n = select_unpredictable(is_hit, *n, dummy);
    }
    if !any_hit {
        if has_errors {
            if let Some(error) = unsafe { driver.read_inputs_only(spec, sub) }? {
                unsafe { driver.record_failure(error) }?;
                return Ok(Progress::Failed);
            }
        }
        return Ok(Progress::NeedsInput);
    }
    driver.ensure_capped_states(spec, cap)?;
    if let Some(error) = unsafe { driver.read_and_add_numbered_capped(spec, sub, numbers) }? {
        unsafe { driver.record_failure(error) }?;
        return Ok(Progress::Failed);
    }
    Ok(Progress::NeedsInput)
}

/// Checks whether any column read by `spec` (keys, aggregate inputs, filter conditions) has cell
/// errors in `input` and verifies every referenced column index is in bounds.
fn has_column_errors(spec: &GroupSpec, key: &KeySpec, input: &GroupInput) -> KernelResult<bool> {
    let mut has_err = false;
    for &col in key.columns.iter() {
        let desc = input
            .columns
            .get(col as usize)
            .ok_or_else(|| KernelError::invalid(format!("a batch without its key column {col}")))?;
        has_err |= desc.error_count > 0;
    }
    for in_col in spec.inputs.iter() {
        let desc = input.columns.get(in_col.column as usize).ok_or_else(|| {
            KernelError::invalid(format!("a batch without its column {}", in_col.column))
        })?;
        has_err |= desc.error_count > 0;
    }
    for &col in spec.conditions.iter() {
        let desc = input
            .columns
            .get(col as usize)
            .ok_or_else(|| KernelError::invalid(format!("a batch without its column {col}")))?;
        has_err |= desc.error_count > 0;
    }
    Ok(has_err)
}

/// Returns the contiguous `rows * 8` byte slice for a dense 8-byte FIXED column, if eligible.
fn dense_fixed_u64_bytes(desc: &ColumnDesc, rows: usize) -> Option<&[u8]> {
    if desc.layout != layout::FIXED
        || desc.index != 0
        || desc.identity_step != 1
        || desc.identity_start < 0
        || desc.data == 0
    {
        return None;
    }
    let start_byte = (desc.identity_start as usize).checked_mul(8)?;
    let byte_len = rows.checked_mul(8)?;
    let end_byte = start_byte.checked_add(byte_len)?;
    if end_byte as u64 > desc.data_size {
        return None;
    }
    // SAFETY: `desc` describes `desc.data_size` readable bytes starting at `desc.data`.
    Some(unsafe { std::slice::from_raw_parts((desc.data as *const u8).add(start_byte), byte_len) })
}

/// Remaps the columns required by `spec` (plus optional `key_cols`) and `input.tokens` to the
/// selected logical row indices `rows`. Deduplicates identical physical index mappings across
/// columns.
#[allow(clippy::too_many_arguments)]
unsafe fn remap_input_rows(
    input: &GroupInput,
    rows: &[u32],
    key_cols: Option<&[u32]>,
    spec: &GroupSpec,
    out_cols: &mut AcVec<ColumnDesc>,
    out_tokens: &mut AcVec<u64>,
    phys_indices: &mut AcVec<i32>,
    unique_maps: &mut AcVec<(u64, i32, i32, usize)>,
    col_map_offset: &mut AcVec<usize>,
) -> KernelResult<()> {
    let orig_cols = input.columns;
    out_cols.clear();
    out_cols.extend_from_slice(orig_cols)?;
    phys_indices.clear();
    unique_maps.clear();
    col_map_offset.clear();
    col_map_offset.resize(orig_cols.len(), usize::MAX)?;

    let mut register = |col_idx: usize| -> KernelResult<()> {
        if col_map_offset[col_idx] != usize::MAX {
            return Ok(());
        }
        let desc = &orig_cols[col_idx];
        if matches!(desc.layout, layout::ABSENT | layout::UNREAD)
            || (desc.index == 0 && desc.identity_step == 0)
        {
            return Ok(());
        }
        let map_key = (desc.index, desc.identity_start, desc.identity_step);
        if let Some(&(_, _, _, existing_off)) = unique_maps
            .iter()
            .find(|&&(idx, start, step, _)| (idx, start, step) == map_key)
        {
            col_map_offset[col_idx] = existing_off;
            return Ok(());
        }
        let off = phys_indices.len();
        phys_indices.reserve(rows.len())?;
        if desc.index != 0 {
            let src_idx = desc.index as *const i32;
            for &r in rows {
                // SAFETY: `r < input.rows`, and `desc.index` holds `input.rows` readable `i32`s.
                phys_indices.push(unsafe { *src_idx.add(r as usize) })?;
            }
        } else {
            let start = desc.identity_start;
            let step = desc.identity_step;
            for &r in rows {
                let phys = i32::try_from(r)
                    .ok()
                    .and_then(|ri| ri.checked_mul(step))
                    .and_then(|d| start.checked_add(d))
                    .ok_or_else(|| KernelError::invalid(format!("no row {r} in a column")))?;
                phys_indices.push(phys)?;
            }
        }
        unique_maps.push((desc.index, desc.identity_start, desc.identity_step, off))?;
        col_map_offset[col_idx] = off;
        Ok(())
    };

    if let Some(cols) = key_cols {
        for &c in cols {
            register(c as usize)?;
        }
    }
    for in_col in spec.inputs.iter() {
        register(in_col.column as usize)?;
    }
    for &cond_col in spec.conditions.iter() {
        register(cond_col as usize)?;
    }

    let base_ptr = phys_indices.as_ptr();
    for (col_idx, &off) in col_map_offset.iter().enumerate() {
        if off != usize::MAX {
            let d = &mut out_cols[col_idx];
            // SAFETY: `off + rows.len() <= phys_indices.len()`.
            d.index = unsafe { base_ptr.add(off) } as u64;
            d.identity_start = 0;
            d.identity_step = 1;
        }
    }

    out_tokens.clear();
    out_tokens.reserve(rows.len())?;
    match input.tokens {
        Tokens::From(base) => {
            for &r in rows {
                let tok = base
                    .checked_add(r as u64)
                    .ok_or_else(|| KernelError::invalid("order token range overflows"))?;
                out_tokens.push(tok)?;
            }
        }
        Tokens::Down(base) => {
            for &r in rows {
                let tok = base
                    .checked_sub(r as u64)
                    .ok_or_else(|| KernelError::invalid("order token range underflows"))?;
                out_tokens.push(tok)?;
            }
        }
        Tokens::Each(slice) => {
            for &r in rows {
                let tok = *slice
                    .get(r as usize)
                    .ok_or_else(|| KernelError::invalid("token row out of bounds"))?;
                out_tokens.push(tok)?;
            }
        }
    }
    Ok(())
}

/// Phase 3: Combines all workers' `0..cap` state arrays directly into `sources[0]` slot-by-slot
/// (`O(workers * cap)`), returning the single unpartitioned [`GroupRun`] whose keys live in
/// `frozen.map` and whose merged states live in `sources[0]`.
pub(super) fn merge_capped_sources(
    spec: &GroupSpec,
    frozen: &FrozenKeySet,
    sources: &mut AcVec<Found>,
) -> KernelResult<GroupRun> {
    let cap = frozen.cap();
    if sources.is_empty() {
        return Ok(GroupRun::EMPTY);
    }
    // Swap the largest populated source (preferring one with at least `cap` state slots, then
    // largest `state_bytes()`) to index 0 so peer workers that finished before Driver 0 with 0
    // hits never sit at `sources[0]`.
    if let Some((best_idx, _)) = sources.iter().enumerate().max_by_key(|(_, source)| {
        let states_len = source.groups_ref().map_or(0, |g| g.states().len());
        (states_len >= cap, source.state_bytes(), states_len)
    }) {
        sources.swap(0, best_idx);
    }
    let Some((first, others)) = sources.split_first_mut() else {
        return Ok(GroupRun::EMPTY);
    };
    let first_base = {
        let Some(first_groups) = first.groups_ref() else {
            return Err(KernelError::invalid("capped merge source missing groups"));
        };
        if first_groups.states().len() < cap {
            return Err(KernelError::invalid(format!(
                "capped merge source has {} state rows for frozen cap {cap}",
                first_groups.states().len()
            )));
        }
        first_groups.states().row(0)
    };

    if !others.is_empty() {
        first.defer_large_merges();
        let state_stride = spec.state_size;
        let heaps = first.heaps_mut();
        let mut into = [0u64; CHUNK];
        let mut from = [0u64; CHUNK];
        for other in others.iter() {
            let Some(other_groups) = other.groups_ref() else {
                continue;
            };
            if other_groups.states().is_empty() {
                continue;
            }
            if other_groups.states().len() < cap {
                return Err(KernelError::invalid(format!(
                    "capped merge peer source has {} state rows for frozen cap {cap}",
                    other_groups.states().len()
                )));
            }
            let other_base = other_groups.states().row(0);
            for start in (0..cap).step_by(CHUNK) {
                let len = CHUNK.min(cap - start);
                for i in 0..len {
                    let off = ((start + i) * state_stride) as u64;
                    into[i] = first_base + off;
                    from[i] = other_base + off;
                }
                // SAFETY: `first` and `other` hold disjoint state arrays of `spec` with at least
                // `cap` slots; slot `cap` (dummy) is never merged or read.
                unsafe { merge_states(spec, &into[..len], &from[..len], heaps) }?;
            }
        }
    }

    let states = first
        .groups_ref()
        .ok_or_else(|| KernelError::invalid("capped merge source missing groups"))?
        .states();
    Ok(GroupRun {
        rows: cap,
        keys: frozen.keys_row0(),
        key_stride: frozen.key_stride(),
        states: states.row(0),
        state_stride: spec.state_size,
    })
}

// =================================================================================================
// SIMD Pre-Filter Kernels (NEON, SSE2, AVX2, AVX-512 via `SimdTask` + `dispatch`)
// =================================================================================================

#[inline(always)]
unsafe fn read_u64x8(ptr: *const u8) -> u64x8 {
    // SAFETY: forwarded to the caller (64 readable bytes).
    u64x8::from_array(unsafe { (ptr as *const [u64; 8]).read_unaligned() })
}

#[inline(always)]
unsafe fn read_u32x8(ptr: *const u8) -> u32x8 {
    // SAFETY: forwarded to the caller (32 readable bytes).
    u32x8::from_array(unsafe { (ptr as *const [u32; 8]).read_unaligned() })
}

#[inline(always)]
unsafe fn read_u32x16(ptr: *const u8) -> u32x16 {
    // SAFETY: forwarded to the caller (64 readable bytes).
    u32x16::from_array(unsafe { (ptr as *const [u32; 16]).read_unaligned() })
}

struct ScanExact<'a> {
    bytes: &'a [u8],
    width: u8,
    rows: usize,
    base_row: usize,
    count: usize,
    vals: &'a [u64; MAX_EXACT_VALUES],
    out: &'a mut [u32],
}

impl SimdTask for ScanExact<'_> {
    type Output = usize;

    #[inline(always)]
    fn run<S: Simd>(self, simd: S) -> usize {
        let Self { bytes, width, rows, base_row, count, vals, out } = self;
        let ptr = bytes.as_ptr();
        let stride = width as usize;
        let mut list = RowList::from_row(base_row as u32, out);
        let full = rows & !31;

        if width == 4 {
            let mut i = 0usize;
            while i < full {
                // SAFETY: `i + 32 <= rows` and `bytes.len() >= rows * 4`.
                let (x0, x1) = unsafe {
                    let b = ptr.add(i * 4);
                    (read_u32x16(b), read_u32x16(b.add(64)))
                };
                let v0 = u32x16::splat(vals[0] as u32);
                let mut m0 = x0.simd_eq(v0);
                let mut m1 = x1.simd_eq(v0);
                let mut k = 1usize;
                while k < count {
                    let vk = u32x16::splat(vals[k] as u32);
                    m0 |= x0.simd_eq(vk);
                    m1 |= x1.simd_eq(vk);
                    k += 1;
                }
                if has_any(m0 | m1) {
                    let bits = m0.to_bitmask() | (m1.to_bitmask() << 16);
                    list.put(simd, bits, i);
                }
                i += 32;
            }
        } else {
            let mut i = 0usize;
            while i < full {
                let (x0, x1, x2, x3) = if width == 8 {
                    // SAFETY: `i + 32 <= rows` and `bytes.len() >= rows * 8`.
                    unsafe {
                        let b = ptr.add(i * 8);
                        (
                            read_u64x8(b),
                            read_u64x8(b.add(64)),
                            read_u64x8(b.add(128)),
                            read_u64x8(b.add(192)),
                        )
                    }
                } else {
                    let mut wide = [0u64; 32];
                    for (j, slot) in wide.iter_mut().enumerate() {
                        // SAFETY: `(i + j) < rows` and `bytes.len() >= rows * stride`.
                        *slot = unsafe { read_width_u64(ptr.add((i + j) * stride), width) };
                    }
                    (
                        u64x8::from_slice(&wide[0..8]),
                        u64x8::from_slice(&wide[8..16]),
                        u64x8::from_slice(&wide[16..24]),
                        u64x8::from_slice(&wide[24..32]),
                    )
                };
                let v0 = u64x8::splat(vals[0]);
                let mut m0 = x0.simd_eq(v0);
                let mut m1 = x1.simd_eq(v0);
                let mut m2 = x2.simd_eq(v0);
                let mut m3 = x3.simd_eq(v0);
                let mut k = 1usize;
                while k < count {
                    let vk = u64x8::splat(vals[k]);
                    m0 |= x0.simd_eq(vk);
                    m1 |= x1.simd_eq(vk);
                    m2 |= x2.simd_eq(vk);
                    m3 |= x3.simd_eq(vk);
                    k += 1;
                }
                if has_any((m0 | m1) | (m2 | m3)) {
                    let bits = m0.to_bitmask()
                        | (m1.to_bitmask() << 8)
                        | (m2.to_bitmask() << 16)
                        | (m3.to_bitmask() << 24);
                    list.put(simd, bits, i);
                }
                i += 32;
            }
        }

        if full < rows {
            let mut tail_bits = 0u64;
            for r in full..rows {
                // SAFETY: `r < rows` and `bytes.len() >= rows * stride`.
                let v = unsafe { read_width_u64(ptr.add(r * stride), width) };
                let mut hit = false;
                for &target in &vals[..count] {
                    hit |= v == target;
                }
                tail_bits |= (hit as u64) << (r - full);
            }
            if tail_bits != 0 {
                list.put(simd, tail_bits, full);
            }
        }
        list.count()
    }
}

struct ScanBloom<'a> {
    bytes: &'a [u8],
    width: u8,
    rows: usize,
    base_row: usize,
    block_mask: usize,
    blocks: &'a [u64],
    out: &'a mut [u32],
}

impl SimdTask for ScanBloom<'_> {
    type Output = usize;

    #[inline(always)]
    fn run<S: Simd>(self, simd: S) -> usize {
        let Self {
            bytes,
            width,
            rows,
            base_row,
            block_mask,
            blocks,
            out,
        } = self;
        let ptr = bytes.as_ptr();
        let stride = width as usize;
        let blocks_ptr = blocks.as_ptr();
        let mut list = RowList::from_row(base_row as u32, out);
        let mut i = 0usize;
        while i < rows {
            let len = WORD.min(rows - i);
            let mut bits = 0u64;
            let vec_len = len & !7;
            let mut g = 0usize;
            while g < vec_len {
                let words = if width == 8 {
                    // SAFETY: `i + g + 8 <= rows` and `bytes.len() >= rows * 8`.
                    unsafe { (ptr.add((i + g) * 8) as *const [u64; 8]).read_unaligned() }
                } else if width == 4 {
                    // SAFETY: `i + g + 8 <= rows` and `bytes.len() >= rows * 4`.
                    unsafe { read_u32x8(ptr.add((i + g) * 4)) }
                        .cast::<u64>()
                        .to_array()
                } else {
                    let mut wide = [0u64; 8];
                    for (lane, slot) in wide.iter_mut().enumerate() {
                        // SAFETY: `i + g + lane < rows` and `bytes.len() >= rows * stride`.
                        *slot = unsafe { read_width_u64(ptr.add((i + g + lane) * stride), width) };
                    }
                    wide
                };
                let hashes = hash_lanes(&words);
                for (lane, &h) in hashes.iter().enumerate() {
                    let m = bloom_mask(h);
                    // SAFETY: `bloom_block(h, block_mask) <= block_mask < blocks.len()`.
                    let hit = (unsafe { *blocks_ptr.add(bloom_block(h, block_mask)) } & m) == m;
                    bits |= (hit as u64) << (g + lane);
                }
                g += 8;
            }
            for j in vec_len..len {
                // SAFETY: `i + j < rows` and `bytes.len() >= rows * stride`; `bloom_block <= block_mask`.
                let hit = unsafe {
                    let v = read_width_u64(ptr.add((i + j) * stride), width);
                    let h = hash_word(v);
                    let m = bloom_mask(h);
                    (*blocks_ptr.add(bloom_block(h, block_mask)) & m) == m
                };
                bits |= (hit as u64) << j;
            }
            if bits != 0 {
                list.put(simd, bits, i);
            }
            i += len;
        }
        list.count()
    }
}

#[cfg(test)]
mod unit_tests {
    use super::*;
    use crate::kernel::simd::Isa;

    #[test]
    fn scan_exact_and_bloom_simd_match_scalar_all_widths_and_tiers() {
        for &width in &[2u8, 4, 8] {
            let stride = width as usize;
            let targets: [u64; 6] = match width {
                2 => [0, 7, 255, 1_024, 32_768, 65_535],
                4 => [0, 7, 1_000_003, 0x7FFF_FFFF, 0x8000_0000, u32::MAX as u64],
                _ => [0, 7, 1_000_003, i64::MIN as u64, i64::MAX as u64, u64::MAX],
            };
            let mut vals = [0u64; MAX_EXACT_VALUES];
            vals[..targets.len()].copy_from_slice(&targets);

            let block_count = 16usize;
            let block_mask = block_count - 1;
            let mut blocks = vec![0u64; block_count];
            for &t in &targets {
                let h = hash_word(t);
                blocks[bloom_block(h, block_mask)] |= bloom_mask(h);
            }

            for &rows in &[0usize, 1, 7, 8, 15, 16, 31, 32, 33, 63, 64, 65, 130] {
                let mut bytes = vec![0u8; rows * stride];
                let mut expected_exact = Vec::new();
                let mut expected_bloom = Vec::new();
                let base_row = 17usize;
                for r in 0..rows {
                    let v = if r % 11 == 0 {
                        targets[(r / 11) % targets.len()]
                    } else {
                        let raw = ((r as u64).wrapping_mul(2654435761) ^ 0x1234_5678) + 100;
                        match width {
                            2 => raw & 0xFFFF,
                            4 => raw & 0xFFFF_FFFF,
                            _ => raw,
                        }
                    };
                    let le = v.to_le_bytes();
                    bytes[r * stride..(r + 1) * stride].copy_from_slice(&le[..stride]);
                    if targets.contains(&v) {
                        expected_exact.push((base_row + r) as u32);
                    }
                    let h = hash_word(v);
                    let m = bloom_mask(h);
                    if (blocks[bloom_block(h, block_mask)] & m) == m {
                        expected_bloom.push((base_row + r) as u32);
                    }
                }

                let mut out = vec![0u32; rows + 64];
                for &isa in Isa::ALL {
                    let Ok(tier) = Tier::new(isa) else {
                        continue;
                    };
                    let n_exact = dispatch(
                        tier,
                        ScanExact {
                            bytes: &bytes,
                            width,
                            rows,
                            base_row,
                            count: targets.len(),
                            vals: &vals,
                            out: &mut out,
                        },
                    );
                    assert_eq!(
                        &out[..n_exact],
                        expected_exact.as_slice(),
                        "ScanExact mismatch width={width} rows={rows} isa={isa:?}"
                    );

                    let n_bloom = dispatch(
                        tier,
                        ScanBloom {
                            bytes: &bytes,
                            width,
                            rows,
                            base_row,
                            block_mask,
                            blocks: &blocks,
                            out: &mut out,
                        },
                    );
                    assert_eq!(
                        &out[..n_bloom],
                        expected_bloom.as_slice(),
                        "ScanBloom mismatch width={width} rows={rows} isa={isa:?}"
                    );
                }
            }
        }
    }
}
