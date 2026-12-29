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
//! Probe-only admission cap for aggregated `GROUP BY ... LIMIT N` without `ORDER BY`.
//!
//! # Protocol
//!
//! 1. **Phase 1 (`STATE_ADMITTING`, Driver 0 alone).** Driver 0 admits distinct keys in arrival
//!    order into its own `Groups` table until either `cap` distinct keys are admitted or
//!    [`ADMISSION_SCAN_ROWS`] rows have been scanned:
//!    - When `groups.len() == cap`: Driver 0 snapshots the `cap` keys (copying all non-inline
//!      variable-width values into an owned `Arena`), builds a compact L1-resident SIMD pre-filter
//!      and open-addressed lookup table inside [`FrozenKeySet`], publishes [`STATE_FROZEN`] with
//!      `Ordering::Release`, and immediately switches the remainder of its batch to Phase 2.
//!    - When [`ADMISSION_SCAN_ROWS`] rows finish with fewer than `cap` distinct keys (or Java's
//!      lead coordinator calls [`CappedState::end_admission`]): publishes [`STATE_DISABLED`] so all
//!      drivers run normal full-parallel `HashGroups`, retaining Driver 0's already-accumulated
//!      partial groups with zero re-reading.
//! 2. **Phase 2 (`STATE_FROZEN`, all workers lock-free in parallel).** Each worker scans batches
//!    through the SIMD pre-filter (exact SIMD register equality for `<= 16` distinct pre-filter
//!    values, 256-bit register bitset for `u8`, or L1 split-block Bloom for `17..=4_096`). Only
//!    the rare surviving candidate rows touch remaining key columns (e.g., `VARCHAR`), `KeyReader`,
//!    or aggregate inputs, accumulating into worker-private `cap`-slot state arrays with zero hash
//!    table resizing or partitioning.
//! 3. **Phase 3 ([`merge_capped_sources`]).** Merges worker `1..W` `cap`-slot state arrays
//!    slot-by-slot into worker `0` and exposes `FrozenKeySet`'s owned keys alongside worker `0`'s
//!    merged states as a single unpartitioned [`GroupRun`].

use crate::allocator::{AcVec, QdbAllocator};
use crate::kernel::error::{KernelError, KernelResult};
use crate::kernel::expr::arena::Arena;
use crate::kernel::expr::errors::CellError;
use crate::kernel::expr::input::{layout, ColumnDesc};
use crate::kernel::expr::pieces::column_from;
use crate::kernel::expr::types::{tag, SqlType};
use crate::kernel::group::hash::{Found, GroupDriver, Grouping};
use crate::kernel::group::inputs::GroupInput;
use crate::kernel::group::spec::GroupSpec;
use crate::kernel::group::table::{merge_states, GroupRun};
use crate::kernel::hash::hash_word;
use crate::kernel::key_columns::{with_word, KeyForm, KeyReader, Keys, StoredWord, SymbolKeys};
use crate::kernel::key_spec::KeySpec;
use crate::kernel::lists::{room_for, Excess, Renew};
use crate::kernel::progress::Progress;
use crate::kernel::row_store::{copy_row, ColumnReader, RowArray, RowLayout};
use crate::kernel::simd::{
    dispatch, first_rows, has_any, RowList, Simd, SimdTask, Tier, Words, CHUNK, WORD,
};
use crate::kernel::tokens::Tokens;
use crate::kernel::BATCH_ROWS;
use std::cell::UnsafeCell;
use std::simd::cmp::SimdPartialEq;
use std::simd::{u16x32, u32x16, u64x8, u8x64};
use std::sync::atomic::{AtomicU8, Ordering};

/// Maximum `LIMIT N` group count eligible for probe-only admission capping.
pub(super) const MAX_CAPPED_GROUPS: usize = 4_096;

/// Maximum rows Driver 0 scans during Phase 1 before falling back to uncapped full-parallel
/// `HashGroups` on low-cardinality inputs.
pub(super) const ADMISSION_SCAN_ROWS: usize = 65_536;

/// Normal uncapped `HashGroups` mode (or fallback after low-cardinality Phase 1).
pub(super) const STATE_DISABLED: u8 = 0;
/// Phase 1: Driver 0 is admitting up to `cap` distinct keys before releasing peers.
pub(super) const STATE_ADMITTING: u8 = 1;
/// Phase 2: `FrozenKeySet` is immutable and all drivers probe lock-free in parallel.
pub(super) const STATE_FROZEN: u8 = 2;

/// Return code of [`FrozenKeySet::scan_prefilter_column`] when the prefilter cannot run on the
/// supplied column (e.g., not frozen, no fixed-width prefilter, or column type mismatch).
pub(super) const PREFILTER_SCAN_UNSUPPORTED: i64 = -1;
/// Return code of [`FrozenKeySet::scan_prefilter_column`] when an absent column's canonical NULL
/// matches the frozen key set so every row in the window survives.
pub(super) const PREFILTER_SCAN_MATCH_ALL: i64 = -2;

/// Maximum distinct pre-filter values handled by exact SIMD register equality.
const MAX_EXACT_VALUES: usize = 16;

/// Rows scanned per SIMD pre-filter window before checking whether to flush candidates.
const SCAN_WINDOW_ROWS: usize = 4_096;

/// Computes the 1-byte non-zero H2 tag for the open-addressed table.
#[inline(always)]
fn h2_tag(hash: u64) -> u8 {
    ((hash >> 57) as u8) | 0x80
}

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

/// Pre-filter strategy over a single fixed-width key column (or none when all keys are variable).
enum Prefilter {
    None,
    ExactU64 {
        batch_col: u32,
        ty: SqlType,
        is_sole_key: bool,
        count: usize,
        vals: [u64; MAX_EXACT_VALUES],
    },
    ExactU32 {
        batch_col: u32,
        ty: SqlType,
        is_sole_key: bool,
        count: usize,
        vals: [u32; MAX_EXACT_VALUES],
    },
    ExactU16 {
        batch_col: u32,
        ty: SqlType,
        is_sole_key: bool,
        count: usize,
        vals: [u16; MAX_EXACT_VALUES],
    },
    ExactU8 {
        batch_col: u32,
        ty: SqlType,
        is_sole_key: bool,
        count: usize,
        vals: [u8; MAX_EXACT_VALUES],
    },
    BitsetU8 {
        batch_col: u32,
        ty: SqlType,
        table: [u64; 16],
    },
    Bloom {
        batch_col: u32,
        ty: SqlType,
        width: usize,
        block_mask: usize,
        blocks: AcVec<u64>,
    },
}

/// Fast SIMD filter over 64-bit composite key hashes when `Prefilter::None` is active.
enum HashFilter {
    Exact {
        count: usize,
        hashes: [u64; MAX_EXACT_VALUES],
    },
    Bloom {
        block_mask: usize,
        blocks: AcVec<u64>,
    },
}

/// Immutable snapshot of the `cap` admitted keys and their L1-resident SIMD filters and lookup
/// index, shared lock-free across all worker drivers during Phase 2 and read in Phase 3.
pub(super) struct FrozenKeySet {
    cap: usize,
    form: KeyForm,
    layout: RowLayout,
    keys: RowArray,
    texts: Arena,
    hashes: AcVec<u64>,
    words: AcVec<u64>,
    tags: AcVec<u8>,
    slots: AcVec<u16>,
    table_mask: usize,
    prefilter: Prefilter,
    hash_filter: HashFilter,
}

impl Renew for FrozenKeySet {
    fn renew(&mut self, excess: &mut Excess) {
        self.cap = 0;
        self.keys.renew(excess);
        self.texts.renew(excess);
        self.hashes.renew(excess);
        self.words.renew(excess);
        self.tags.renew(excess);
        self.slots.renew(excess);
        self.table_mask = 0;
        if let Prefilter::Bloom { blocks, .. } = &mut self.prefilter {
            blocks.renew(excess);
        }
        self.prefilter = Prefilter::None;
        if let HashFilter::Bloom { blocks, .. } = &mut self.hash_filter {
            blocks.renew(excess);
        }
        self.hash_filter = HashFilter::Exact { count: 0, hashes: [0; MAX_EXACT_VALUES] };
    }
}

impl FrozenKeySet {
    fn new(key: &KeySpec, allocator: &QdbAllocator) -> KernelResult<Self> {
        let layout = key.shape.layout(allocator)?;
        let stride = layout.stride();
        Ok(Self {
            cap: 0,
            form: key.shape.form(),
            layout,
            keys: RowArray::new(stride, allocator)?,
            texts: Arena::new(allocator.clone()),
            hashes: AcVec::new_in(allocator.clone()),
            words: AcVec::new_in(allocator.clone()),
            tags: AcVec::new_in(allocator.clone()),
            slots: AcVec::new_in(allocator.clone()),
            table_mask: 0,
            prefilter: Prefilter::None,
            hash_filter: HashFilter::Exact { count: 0, hashes: [0; MAX_EXACT_VALUES] },
        })
    }

    /// Snapshots `cap` distinct keys from `source_run` (owned by Driver 0's `Groups`), copying
    /// all non-inline variable-width payloads into `self.texts`, and builds the L1 lookup table
    /// and SIMD pre-filter.
    ///
    /// # Safety
    /// `source_run` has `rows == cap`, key layout matching `key.layout`, and all key texts live
    /// for the duration of this call.
    unsafe fn build_from(
        &mut self,
        key: &KeySpec,
        source_run: GroupRun,
        cap: usize,
        allocator: &QdbAllocator,
    ) -> KernelResult<()> {
        debug_assert_eq!(source_run.rows, cap);
        debug_assert_eq!(source_run.key_stride, self.layout.stride());
        debug_assert!((1..=MAX_CAPPED_GROUPS).contains(&cap));

        self.cap = 0;
        self.keys.clear();
        self.texts.clear();
        self.hashes.clear();
        self.words.clear();

        let stride = self.layout.stride();
        self.keys.reserve(cap)?;
        self.keys.extend(cap)?;
        self.hashes.reserve(cap)?;
        self.words.reserve(cap)?;

        let has_texts = self.layout.has_texts();
        for slot in 0..cap {
            let src = source_run.key(slot);
            let dst = self.keys.row(slot);
            // SAFETY: `src` and `dst` are disjoint `stride`-byte key rows.
            unsafe { copy_row(src, dst, stride) };
            if has_texts {
                // SAFETY: `dst` holds a valid key row of `self.layout` whose texts are live.
                unsafe { self.layout.copy_texts(dst, &mut self.texts) }?;
            }
            let word = with_word!(self.form, W => {
                // SAFETY: every key row starts with its `W` word.
                unsafe { W::read(dst) }.word()
            });
            let hash = if self.form == KeyForm::Hash {
                word
            } else {
                hash_word(word)
            };
            self.words.push(word)?;
            self.hashes.push(hash)?;
        }

        // Open-addressed (tag, slot) lookup table at <= 50% load factor.
        let table_len = (cap * 2).next_power_of_two().max(16);
        self.table_mask = table_len - 1;
        self.tags.clear();
        self.tags.resize(table_len, 0)?;
        self.slots.clear();
        self.slots.resize(table_len, 0)?;
        for slot in 0..cap {
            let h = self.hashes[slot];
            let tag = h2_tag(h);
            let mut idx = (h as usize) & self.table_mask;
            while self.tags[idx] != 0 {
                idx = (idx + 1) & self.table_mask;
            }
            self.tags[idx] = tag;
            self.slots[idx] = slot as u16;
        }

        // Hash filter (used when all keys are variable-width or when pre-filter column mismatches).
        if cap <= MAX_EXACT_VALUES {
            let mut exact = [self.hashes[0]; MAX_EXACT_VALUES];
            exact[..cap].copy_from_slice(&self.hashes[..cap]);
            self.hash_filter = HashFilter::Exact { count: cap, hashes: exact };
        } else {
            let blocks = build_bloom_blocks(&self.hashes, allocator)?;
            let block_mask = blocks.len() - 1;
            self.hash_filter = HashFilter::Bloom { block_mask, blocks };
        }

        // Choose the highest-priority fixed-width non-boolean key column for the SIMD pre-filter.
        self.prefilter = self.build_prefilter(key, cap, allocator)?;
        self.cap = cap;
        Ok(())
    }

    fn build_prefilter(
        &self,
        key: &KeySpec,
        cap: usize,
        allocator: &QdbAllocator,
    ) -> KernelResult<Prefilter> {
        let mut best: Option<(usize, usize, SqlType, usize, usize)> = None;
        for (col_idx, field) in self.layout.fields().iter().enumerate() {
            if field.ty.is_variable() || field.ty.tag() == tag::BOOLEAN {
                continue;
            }
            if !matches!(field.width, 1 | 2 | 4 | 8) {
                continue;
            }
            let priority = match field.width {
                8 => 4,
                4 => 3,
                2 => 2,
                1 => 1,
                _ => 0,
            };
            if best.is_none_or(|(p, ..)| priority > p) {
                best = Some((priority, col_idx, field.ty, field.offset, field.width));
            }
        }
        let Some((_, col_idx, ty, offset, width)) = best else {
            return Ok(Prefilter::None);
        };
        let batch_col = key.columns[col_idx];
        let is_sole_key = key.columns.len() == 1;

        match width {
            8 => {
                let mut uniq = [0u64; MAX_EXACT_VALUES];
                let mut count = 0usize;
                let mut overflowed = false;
                for slot in 0..cap {
                    // SAFETY: `offset` holds a `u64` field in each frozen key row.
                    let v = unsafe {
                        ((self.keys.row(slot) as usize + offset) as *const u64).read_unaligned()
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
                    for item in &mut uniq[count..MAX_EXACT_VALUES] {
                        *item = first;
                    }
                    Ok(Prefilter::ExactU64 { batch_col, ty, is_sole_key, count, vals: uniq })
                } else {
                    let mut val_hashes = AcVec::with_capacity_in(cap, allocator.clone())?;
                    for slot in 0..cap {
                        let v = unsafe {
                            ((self.keys.row(slot) as usize + offset) as *const u64).read_unaligned()
                        };
                        val_hashes.push(hash_word(v))?;
                    }
                    let blocks = build_bloom_blocks(&val_hashes, allocator)?;
                    let block_mask = blocks.len() - 1;
                    Ok(Prefilter::Bloom { batch_col, ty, width: 8, block_mask, blocks })
                }
            }
            4 => {
                let mut uniq = [0u32; MAX_EXACT_VALUES];
                let mut count = 0usize;
                let mut overflowed = false;
                for slot in 0..cap {
                    let v = unsafe {
                        ((self.keys.row(slot) as usize + offset) as *const u32).read_unaligned()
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
                    for item in &mut uniq[count..MAX_EXACT_VALUES] {
                        *item = first;
                    }
                    Ok(Prefilter::ExactU32 { batch_col, ty, is_sole_key, count, vals: uniq })
                } else {
                    let mut val_hashes = AcVec::with_capacity_in(cap, allocator.clone())?;
                    for slot in 0..cap {
                        let v = unsafe {
                            ((self.keys.row(slot) as usize + offset) as *const u32).read_unaligned()
                        };
                        val_hashes.push(hash_word(v as u64))?;
                    }
                    let blocks = build_bloom_blocks(&val_hashes, allocator)?;
                    let block_mask = blocks.len() - 1;
                    Ok(Prefilter::Bloom { batch_col, ty, width: 4, block_mask, blocks })
                }
            }
            2 => {
                let mut uniq = [0u16; MAX_EXACT_VALUES];
                let mut count = 0usize;
                let mut overflowed = false;
                for slot in 0..cap {
                    let v = unsafe {
                        ((self.keys.row(slot) as usize + offset) as *const u16).read_unaligned()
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
                    for item in &mut uniq[count..MAX_EXACT_VALUES] {
                        *item = first;
                    }
                    Ok(Prefilter::ExactU16 { batch_col, ty, is_sole_key, count, vals: uniq })
                } else {
                    let mut val_hashes = AcVec::with_capacity_in(cap, allocator.clone())?;
                    for slot in 0..cap {
                        let v = unsafe {
                            ((self.keys.row(slot) as usize + offset) as *const u16).read_unaligned()
                        };
                        val_hashes.push(hash_word(v as u64))?;
                    }
                    let blocks = build_bloom_blocks(&val_hashes, allocator)?;
                    let block_mask = blocks.len() - 1;
                    Ok(Prefilter::Bloom { batch_col, ty, width: 2, block_mask, blocks })
                }
            }
            1 => {
                let mut uniq = [0u8; MAX_EXACT_VALUES];
                let mut count = 0usize;
                let mut overflowed = false;
                for slot in 0..cap {
                    let v = unsafe { *((self.keys.row(slot) as usize + offset) as *const u8) };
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
                    for item in &mut uniq[count..MAX_EXACT_VALUES] {
                        *item = first;
                    }
                    Ok(Prefilter::ExactU8 { batch_col, ty, is_sole_key, count, vals: uniq })
                } else {
                    let mut table = [0u64; 16];
                    for slot in 0..cap {
                        let v = unsafe { *((self.keys.row(slot) as usize + offset) as *const u8) }
                            as usize;
                        table[v >> 6] |= 1u64 << (v & 63);
                    }
                    Ok(Prefilter::BitsetU8 { batch_col, ty, table })
                }
            }
            _ => Ok(Prefilter::None),
        }
    }

    pub(super) fn cap(&self) -> usize {
        self.cap
    }

    pub(super) fn keys_row0(&self) -> u64 {
        self.keys.row(0)
    }

    pub(super) fn key_stride(&self) -> usize {
        self.keys.stride()
    }

    /// Returns the input batch column index of the active fixed-width SIMD prefilter, or `None`
    /// when all keys are variable-width / boolean (`Prefilter::None`).
    pub(super) fn prefilter_column(&self) -> Option<u32> {
        match &self.prefilter {
            Prefilter::None => None,
            Prefilter::ExactU64 { batch_col, .. }
            | Prefilter::ExactU32 { batch_col, .. }
            | Prefilter::ExactU16 { batch_col, .. }
            | Prefilter::ExactU8 { batch_col, .. }
            | Prefilter::BitsetU8 { batch_col, .. }
            | Prefilter::Bloom { batch_col, .. } => Some(*batch_col),
        }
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
        let (ty, width, pf) = match &self.prefilter {
            Prefilter::None => return Ok(PREFILTER_SCAN_UNSUPPORTED),
            Prefilter::ExactU64 { ty, count, vals, .. } => (
                *ty,
                8usize,
                PrefilterDispatch::ExactU64 { count: *count, vals },
            ),
            Prefilter::ExactU32 { ty, count, vals, .. } => (
                *ty,
                4usize,
                PrefilterDispatch::ExactU32 { count: *count, vals },
            ),
            Prefilter::ExactU16 { ty, count, vals, .. } => (
                *ty,
                2usize,
                PrefilterDispatch::ExactU16 { count: *count, vals },
            ),
            Prefilter::ExactU8 { ty, count, vals, .. } => (
                *ty,
                1usize,
                PrefilterDispatch::ExactU8 { count: *count, vals },
            ),
            Prefilter::BitsetU8 { ty, table, .. } => {
                (*ty, 1usize, PrefilterDispatch::BitsetU8 { table })
            }
            Prefilter::Bloom { ty, width, block_mask, blocks, .. } => (
                *ty,
                *width,
                PrefilterDispatch::Bloom { width: *width, block_mask: *block_mask, blocks },
            ),
        };
        if col_type != ty.code() {
            return Ok(PREFILTER_SCAN_UNSUPPORTED);
        }
        if rows == 0 {
            return Ok(0);
        }
        if rows > u32::MAX as usize {
            return Err(KernelError::invalid("prefilter row count overflows u32"));
        }
        if is_absent {
            let Some(null_raw) = crate::kernel::expr::types::null_bytes(ty) else {
                return Ok(PREFILTER_SCAN_UNSUPPORTED);
            };
            let (is_hit, _) = pf.test_scalar(&null_raw[..width], false)?;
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
        let matched = pf.scan_bytes(tier, &bytes[..needed_bytes], rows, 0, out);
        Ok(matched as i64)
    }
}

fn build_bloom_blocks(hashes: &[u64], allocator: &QdbAllocator) -> KernelResult<AcVec<u64>> {
    // 16 bits per key on average -> < 0.2% false-positive rate with 3 bits/block, <= 8 KiB total.
    let num_blocks = (hashes.len().div_ceil(4))
        .next_power_of_two()
        .clamp(8, 1_024);
    let block_mask = num_blocks - 1;
    let mut blocks = AcVec::new_in(allocator.clone());
    blocks.resize(num_blocks, 0u64)?;
    for &h in hashes {
        blocks[bloom_block(h, block_mask)] |= bloom_mask(h);
    }
    Ok(blocks)
}

/// Shared execution-level state for capped admission, owned by [`Grouping`].
pub(super) struct CappedState {
    state: AtomicU8,
    cap: usize,
    /// Rows processed by Driver 0 during Phase 1 (Driver 0 exclusive before Release transition).
    admitted_seen_rows: UnsafeCell<usize>,
    /// Whether Phase 1 is probing batches in lookup-only mode after seeing 0 new keys.
    use_find_mode: UnsafeCell<bool>,
    /// Immutable frozen key set once `state == STATE_FROZEN`.
    frozen: UnsafeCell<FrozenKeySet>,
}

// SAFETY: `admitted_seen_rows`, `use_find_mode`, and `frozen` are mutated only by Driver 0 during
// Phase 1 before the Release transition to `STATE_FROZEN`/`STATE_DISABLED`, or under `&mut self`
// in `Grouping::renew` / `set_admission_cap`. Peer workers read `frozen` only after an Acquire load
// observes `STATE_FROZEN`.
unsafe impl Send for CappedState {}
// SAFETY: as above.
unsafe impl Sync for CappedState {}

impl Renew for CappedState {
    fn renew(&mut self, excess: &mut Excess) {
        self.state.store(STATE_DISABLED, Ordering::Relaxed);
        self.cap = 0;
        *self.admitted_seen_rows.get_mut() = 0;
        *self.use_find_mode.get_mut() = false;
        self.frozen.get_mut().renew(excess);
    }
}

impl CappedState {
    pub(super) fn new(key: &KeySpec, allocator: &QdbAllocator) -> KernelResult<Self> {
        Ok(Self {
            state: AtomicU8::new(STATE_DISABLED),
            cap: 0,
            admitted_seen_rows: UnsafeCell::new(0),
            use_find_mode: UnsafeCell::new(false),
            frozen: UnsafeCell::new(FrozenKeySet::new(key, allocator)?),
        })
    }

    pub(super) fn arm(&mut self, cap: usize) {
        debug_assert!((1..=MAX_CAPPED_GROUPS).contains(&cap));
        self.cap = cap;
        *self.admitted_seen_rows.get_mut() = 0;
        *self.use_find_mode.get_mut() = false;
        self.state.store(STATE_ADMITTING, Ordering::Release);
    }

    pub(super) fn disable(&mut self) {
        self.cap = 0;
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
    /// early (e.g., selective filter or slow IO). Leaves `STATE_FROZEN` untouched.
    pub(super) fn end_admission(&self) {
        let _ = self.state.compare_exchange(
            STATE_ADMITTING,
            STATE_DISABLED,
            Ordering::Release,
            Ordering::Acquire,
        );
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

/// Disjoint probe/accumulation scratch buffers so `sub_cols` and `admit_cols` can be borrowed
/// alongside `work` without borrow conflicts.
struct ProbeWork {
    cand_rows: AcVec<u32>,
    cand_cols: AcVec<ColumnDesc>,
    matched_rows: AcVec<u32>,
    matched_slots: AcVec<u32>,
    matched_cols: AcVec<ColumnDesc>,
    matched_tokens: AcVec<u64>,
    phys_indices: AcVec<i32>,
    /// Deduplication table of `(orig_index_ptr, identity_start, identity_step, phys_offset)` per
    /// remapped batch.
    unique_maps: AcVec<(u64, i32, i32, usize)>,
    /// Per-column offset into `phys_indices`, or `usize::MAX` when unchanged.
    col_map_offset: AcVec<usize>,
    /// Open probe rows for hash-key collision resolution: `(row, next_table_idx, hash, tag)`.
    probe_pending: AcVec<(u32, usize, u64, u8)>,
    verify_at: AcVec<u32>,
    verify_rows: AcVec<u64>,
    verify_slots: AcVec<u32>,
    verify_next: AcVec<usize>,
    verify_hashes: AcVec<u64>,
    verify_tags: AcVec<u8>,
    verify_eq: AcVec<bool>,
    /// Single-column reader for non-dense pre-filter columns (e.g. filtered, `DICT`, `ABSENT`).
    pf_reader: Option<ColumnReader>,
    pf_reader_ty: SqlType,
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
        self.cand_rows.renew(excess);
        self.cand_cols.renew(excess);
        self.matched_rows.renew(excess);
        self.matched_slots.renew(excess);
        self.matched_cols.renew(excess);
        self.matched_tokens.renew(excess);
        self.phys_indices.renew(excess);
        self.unique_maps.renew(excess);
        self.col_map_offset.renew(excess);
        self.probe_pending.renew(excess);
        self.verify_at.renew(excess);
        self.verify_rows.renew(excess);
        self.verify_slots.renew(excess);
        self.verify_next.renew(excess);
        self.verify_hashes.renew(excess);
        self.verify_tags.renew(excess);
        self.verify_eq.renew(excess);
        if let Some(reader) = &mut self.pf_reader {
            reader.renew(excess);
        }
    }
}

impl CappedScratch {
    pub(super) fn new(allocator: &QdbAllocator) -> Self {
        Self {
            admit_cols: AcVec::new_in(allocator.clone()),
            sub_cols: AcVec::new_in(allocator.clone()),
            work: ProbeWork {
                cand_rows: AcVec::new_in(allocator.clone()),
                cand_cols: AcVec::new_in(allocator.clone()),
                matched_rows: AcVec::new_in(allocator.clone()),
                matched_slots: AcVec::new_in(allocator.clone()),
                matched_cols: AcVec::new_in(allocator.clone()),
                matched_tokens: AcVec::new_in(allocator.clone()),
                phys_indices: AcVec::new_in(allocator.clone()),
                unique_maps: AcVec::new_in(allocator.clone()),
                col_map_offset: AcVec::new_in(allocator.clone()),
                probe_pending: AcVec::new_in(allocator.clone()),
                verify_at: AcVec::new_in(allocator.clone()),
                verify_rows: AcVec::new_in(allocator.clone()),
                verify_slots: AcVec::new_in(allocator.clone()),
                verify_next: AcVec::new_in(allocator.clone()),
                verify_hashes: AcVec::new_in(allocator.clone()),
                verify_tags: AcVec::new_in(allocator.clone()),
                verify_eq: AcVec::new_in(allocator.clone()),
                pf_reader: None,
                pf_reader_ty: SqlType::UNDEFINED,
            },
        }
    }
}

fn ensure_pf_reader<'a>(
    slot: &'a mut Option<ColumnReader>,
    cached_ty: &mut SqlType,
    ty: SqlType,
    allocator: &QdbAllocator,
) -> KernelResult<&'a mut ColumnReader> {
    if slot.is_none() || *cached_ty != ty {
        let reader = ColumnReader::new(ty, allocator)?;
        *cached_ty = ty;
        return Ok(slot.insert(reader));
    }
    slot.as_mut()
        .ok_or_else(|| KernelError::invalid("prefilter reader not initialized"))
}

#[inline]
fn read_le_u64(bytes: &[u8]) -> KernelResult<u64> {
    let arr: [u8; 8] = bytes
        .get(..8)
        .and_then(|s| s.try_into().ok())
        .ok_or_else(|| KernelError::invalid("prefilter slice shorter than 8 bytes"))?;
    Ok(u64::from_le_bytes(arr))
}

#[inline]
fn read_le_u32(bytes: &[u8]) -> KernelResult<u32> {
    let arr: [u8; 4] = bytes
        .get(..4)
        .and_then(|s| s.try_into().ok())
        .ok_or_else(|| KernelError::invalid("prefilter slice shorter than 4 bytes"))?;
    Ok(u32::from_le_bytes(arr))
}

#[inline]
fn read_le_u16(bytes: &[u8]) -> KernelResult<u16> {
    let arr: [u8; 2] = bytes
        .get(..2)
        .and_then(|s| s.try_into().ok())
        .ok_or_else(|| KernelError::invalid("prefilter slice shorter than 2 bytes"))?;
    Ok(u16::from_le_bytes(arr))
}

#[inline]
fn read_u8(bytes: &[u8]) -> KernelResult<u8> {
    bytes
        .first()
        .copied()
        .ok_or_else(|| KernelError::invalid("prefilter slice shorter than 1 byte"))
}

/// Phase 1: Driver 0 admits distinct keys up to `capped.cap` without overshooting, freezing into
/// `FrozenKeySet` immediately upon reaching `cap` or disabling on low-cardinality inputs.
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
    let spec = &*grouping.spec;
    let key = spec.key()?;
    let cap = capped.cap;

    // Ensure Driver 0's source and capped scratch exist before entering the loop.
    driver.ensure_open()?;
    let allocator = driver.allocator().clone();
    let mut scratch = driver.take_capped_scratch(&allocator)?;

    driver.set_ended(true);
    let mut offset = 0usize;
    // SAFETY: Driver 0 has exclusive access to `admitted_seen_rows` and `use_find_mode` while
    // `state == STATE_ADMITTING`.
    let mut seen = unsafe { *capped.admitted_seen_rows.get() };
    let mut use_find_mode = unsafe { *capped.use_find_mode.get() };

    let result: KernelResult<Progress> = (|| {
        while offset < input.rows {
            let current_groups = driver.table_group_count();
            if current_groups >= cap {
                // Should freeze immediately below; guard against unexpected re-entry.
                break;
            }
            if use_find_mode {
                let step = BATCH_ROWS.min(input.rows - offset);
                let sub = input.part(offset, step, &mut scratch.admit_cols)?;
                // SAFETY: forwarded to the caller.
                let (failure, miss) = unsafe { driver.probe_existing_admitting(spec, key, &sub) }?;
                if let Some(error) = failure {
                    // SAFETY: error payload lies in `sub`.
                    unsafe { driver.record_failure(error) }?;
                    return Ok(Progress::Failed);
                }
                if miss == step {
                    // All rows matched existing keys in Driver 0's table.
                    // SAFETY: forwarded to the caller.
                    if let Some(error) = unsafe { driver.add_existing_admitting(spec, &sub, step) }?
                    {
                        unsafe { driver.record_failure(error) }?;
                        return Ok(Progress::Failed);
                    }
                    offset += step;
                    seen = seen.saturating_add(step);
                    driver.add_seen_rows(step);
                    if seen >= ADMISSION_SCAN_ROWS {
                        unsafe {
                            *capped.admitted_seen_rows.get() = seen;
                            *capped.use_find_mode.get() = use_find_mode;
                        }
                        capped.state.store(STATE_DISABLED, Ordering::Release);
                        driver.set_ended(false);
                        if offset < input.rows {
                            let tail =
                                input.part(offset, input.rows - offset, &mut scratch.admit_cols)?;
                            return unsafe { driver.push_step_uncapped(grouping, &tail) };
                        }
                        return Ok(Progress::NeedsInput);
                    }
                    continue;
                }
                if miss > 0 {
                    let sub_hit = input.part(offset, miss, &mut scratch.admit_cols)?;
                    // SAFETY: forwarded to the caller; re-reads `inputs` for `0..miss` so filtered
                    // conditions align strictly with `0..miss`.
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

            let remaining = cap - current_groups;
            let step = remaining.min(BATCH_ROWS).min(input.rows - offset);
            let sub = input.part(offset, step, &mut scratch.admit_cols)?;
            // SAFETY: forwarded to the caller.
            if let Some(error) = unsafe { driver.add_batch_admitting(spec, grouping, &sub) }? {
                // SAFETY: error payload lies in `sub`.
                unsafe { driver.record_failure(error) }?;
                return Ok(Progress::Failed);
            }
            offset += step;
            seen = seen.saturating_add(step);
            driver.add_seen_rows(step);

            let new_groups = driver.table_group_count();
            if new_groups >= cap {
                let run = driver.table_run()?;
                // SAFETY: Driver 0 has exclusive access to `capped.frozen` before the Release
                // store of `STATE_FROZEN`, and `run` points into Driver 0's live `Groups`.
                unsafe {
                    (*capped.frozen.get()).build_from(key, run, cap, &allocator)?;
                    *capped.admitted_seen_rows.get() = seen;
                    *capped.use_find_mode.get() = false;
                }
                capped.state.store(STATE_FROZEN, Ordering::Release);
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
                unsafe {
                    *capped.admitted_seen_rows.get() = seen;
                    *capped.use_find_mode.get() = use_find_mode;
                }
                capped.state.store(STATE_DISABLED, Ordering::Release);
                driver.set_ended(false);
                if offset < input.rows {
                    let tail = input.part(offset, input.rows - offset, &mut scratch.admit_cols)?;
                    return unsafe { driver.push_step_uncapped(grouping, &tail) };
                }
                return Ok(Progress::NeedsInput);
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

/// Phase 2: Lock-free SIMD probe-only batch ingestion against an immutable [`FrozenKeySet`].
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
    let allocator = driver.allocator().clone();

    // Fast O(num_cols) check for cell errors on any column the query reads.
    if has_column_errors(spec, key, input)? {
        // SAFETY: forwarded to the caller.
        return unsafe { probe_with_errors(driver, spec, key, frozen, input, sub_cols, work) };
    }

    match &frozen.prefilter {
        Prefilter::None => {
            // SAFETY: forwarded to the caller.
            unsafe { probe_all_via_hash_filter(driver, spec, key, frozen, input, sub_cols, work) }
        }
        Prefilter::ExactU64 { batch_col, ty, is_sole_key, count, vals } => {
            // SAFETY: forwarded to the caller.
            unsafe {
                probe_with_prefilter(
                    driver,
                    spec,
                    key,
                    frozen,
                    input,
                    sub_cols,
                    work,
                    *batch_col,
                    *ty,
                    8,
                    *is_sole_key,
                    PrefilterDispatch::ExactU64 { count: *count, vals },
                    tier,
                    &allocator,
                )
            }
        }
        Prefilter::ExactU32 { batch_col, ty, is_sole_key, count, vals } => {
            // SAFETY: forwarded to the caller.
            unsafe {
                probe_with_prefilter(
                    driver,
                    spec,
                    key,
                    frozen,
                    input,
                    sub_cols,
                    work,
                    *batch_col,
                    *ty,
                    4,
                    *is_sole_key,
                    PrefilterDispatch::ExactU32 { count: *count, vals },
                    tier,
                    &allocator,
                )
            }
        }
        Prefilter::ExactU16 { batch_col, ty, is_sole_key, count, vals } => {
            // SAFETY: forwarded to the caller.
            unsafe {
                probe_with_prefilter(
                    driver,
                    spec,
                    key,
                    frozen,
                    input,
                    sub_cols,
                    work,
                    *batch_col,
                    *ty,
                    2,
                    *is_sole_key,
                    PrefilterDispatch::ExactU16 { count: *count, vals },
                    tier,
                    &allocator,
                )
            }
        }
        Prefilter::ExactU8 { batch_col, ty, is_sole_key, count, vals } => {
            // SAFETY: forwarded to the caller.
            unsafe {
                probe_with_prefilter(
                    driver,
                    spec,
                    key,
                    frozen,
                    input,
                    sub_cols,
                    work,
                    *batch_col,
                    *ty,
                    1,
                    *is_sole_key,
                    PrefilterDispatch::ExactU8 { count: *count, vals },
                    tier,
                    &allocator,
                )
            }
        }
        Prefilter::BitsetU8 { batch_col, ty, table } => {
            // SAFETY: forwarded to the caller.
            unsafe {
                probe_with_prefilter(
                    driver,
                    spec,
                    key,
                    frozen,
                    input,
                    sub_cols,
                    work,
                    *batch_col,
                    *ty,
                    1,
                    false,
                    PrefilterDispatch::BitsetU8 { table },
                    tier,
                    &allocator,
                )
            }
        }
        Prefilter::Bloom { batch_col, ty, width, block_mask, blocks } => {
            // SAFETY: forwarded to the caller.
            unsafe {
                probe_with_prefilter(
                    driver,
                    spec,
                    key,
                    frozen,
                    input,
                    sub_cols,
                    work,
                    *batch_col,
                    *ty,
                    *width,
                    false,
                    PrefilterDispatch::Bloom { width: *width, block_mask: *block_mask, blocks },
                    tier,
                    &allocator,
                )
            }
        }
    }
}

#[derive(Copy, Clone)]
enum PrefilterDispatch<'a> {
    ExactU64 {
        count: usize,
        vals: &'a [u64; MAX_EXACT_VALUES],
    },
    ExactU32 {
        count: usize,
        vals: &'a [u32; MAX_EXACT_VALUES],
    },
    ExactU16 {
        count: usize,
        vals: &'a [u16; MAX_EXACT_VALUES],
    },
    ExactU8 {
        count: usize,
        vals: &'a [u8; MAX_EXACT_VALUES],
    },
    BitsetU8 {
        table: &'a [u64; 16],
    },
    Bloom {
        width: usize,
        block_mask: usize,
        blocks: &'a [u64],
    },
}

impl PrefilterDispatch<'_> {
    /// Scans `bytes` (`rows * width` bytes) into `out` (appending logical row indices offset by
    /// `base_row`) and returns the number of rows appended.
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
        match *self {
            Self::ExactU64 { count, vals } => dispatch(
                tier,
                ScanExactU64 { bytes, rows, base_row, count, vals, out },
            ),
            Self::ExactU32 { count, vals } => dispatch(
                tier,
                ScanExactU32 { bytes, rows, base_row, count, vals, out },
            ),
            Self::ExactU16 { count, vals } => dispatch(
                tier,
                ScanExactU16 { bytes, rows, base_row, count, vals, out },
            ),
            Self::ExactU8 { count, vals } => dispatch(
                tier,
                ScanExactU8 { bytes, rows, base_row, count, vals, out },
            ),
            Self::BitsetU8 { table } => {
                dispatch(tier, ScanBitsetU8 { bytes, rows, base_row, table, out })
            }
            Self::Bloom { width, block_mask, blocks } => dispatch(
                tier,
                ScanBloom {
                    bytes,
                    rows,
                    width,
                    base_row,
                    block_mask,
                    blocks,
                    out,
                },
            ),
        }
    }

    /// Tests a single scalar value (`width` bytes at `bytes[..width]`), returning `(matched, exact_slot)`.
    fn test_scalar(&self, bytes: &[u8], is_sole_key: bool) -> KernelResult<(bool, Option<u32>)> {
        match *self {
            Self::ExactU64 { count, vals } => {
                let v = read_le_u64(bytes)?;
                let pos = vals[..count].iter().position(|&x| x == v);
                Ok((
                    pos.is_some(),
                    if is_sole_key {
                        pos.map(|p| p as u32)
                    } else {
                        None
                    },
                ))
            }
            Self::ExactU32 { count, vals } => {
                let v = read_le_u32(bytes)?;
                let pos = vals[..count].iter().position(|&x| x == v);
                Ok((
                    pos.is_some(),
                    if is_sole_key {
                        pos.map(|p| p as u32)
                    } else {
                        None
                    },
                ))
            }
            Self::ExactU16 { count, vals } => {
                let v = read_le_u16(bytes)?;
                let pos = vals[..count].iter().position(|&x| x == v);
                Ok((
                    pos.is_some(),
                    if is_sole_key {
                        pos.map(|p| p as u32)
                    } else {
                        None
                    },
                ))
            }
            Self::ExactU8 { count, vals } => {
                let v = read_u8(bytes)?;
                let pos = vals[..count].iter().position(|&x| x == v);
                Ok((
                    pos.is_some(),
                    if is_sole_key {
                        pos.map(|p| p as u32)
                    } else {
                        None
                    },
                ))
            }
            Self::BitsetU8 { table } => {
                let v = read_u8(bytes)? as usize;
                Ok((((table[v >> 6] >> (v & 63)) & 1) != 0, None))
            }
            Self::Bloom { width, block_mask, blocks } => {
                let word = match width {
                    8 => read_le_u64(bytes)?,
                    4 => read_le_u32(bytes)? as u64,
                    2 => read_le_u16(bytes)? as u64,
                    _ => read_u8(bytes)? as u64,
                };
                let h = hash_word(word);
                let m = bloom_mask(h);
                Ok(((blocks[bloom_block(h, block_mask)] & m) == m, None))
            }
        }
    }

    /// Directly maps surviving rows `cand_rows` of a sole-key exact pre-filter (reading values from
    /// `bytes` starting at logical row `base_row`) into their exact frozen slot `0..cap`.
    fn map_sole_exact_slots(
        &self,
        bytes: &[u8],
        base_row: usize,
        cand_rows: &[u32],
        matched_rows: &mut AcVec<u32>,
        matched_slots: &mut AcVec<u32>,
    ) -> KernelResult<()> {
        matched_rows.clear();
        matched_slots.clear();
        matched_rows.reserve(cand_rows.len())?;
        matched_slots.reserve(cand_rows.len())?;
        match *self {
            Self::ExactU64 { count, vals } => {
                for &r in cand_rows {
                    let off = (r as usize - base_row) * 8;
                    let slice = bytes
                        .get(off..)
                        .ok_or_else(|| KernelError::invalid("prefilter row out of bounds"))?;
                    let v = read_le_u64(slice)?;
                    if let Some(slot) = vals[..count].iter().position(|&x| x == v) {
                        matched_rows.push(r)?;
                        matched_slots.push(slot as u32)?;
                    }
                }
            }
            Self::ExactU32 { count, vals } => {
                for &r in cand_rows {
                    let off = (r as usize - base_row) * 4;
                    let slice = bytes
                        .get(off..)
                        .ok_or_else(|| KernelError::invalid("prefilter row out of bounds"))?;
                    let v = read_le_u32(slice)?;
                    if let Some(slot) = vals[..count].iter().position(|&x| x == v) {
                        matched_rows.push(r)?;
                        matched_slots.push(slot as u32)?;
                    }
                }
            }
            Self::ExactU16 { count, vals } => {
                for &r in cand_rows {
                    let off = (r as usize - base_row) * 2;
                    let slice = bytes
                        .get(off..)
                        .ok_or_else(|| KernelError::invalid("prefilter row out of bounds"))?;
                    let v = read_le_u16(slice)?;
                    if let Some(slot) = vals[..count].iter().position(|&x| x == v) {
                        matched_rows.push(r)?;
                        matched_slots.push(slot as u32)?;
                    }
                }
            }
            Self::ExactU8 { count, vals } => {
                for &r in cand_rows {
                    let off = r as usize - base_row;
                    let slice = bytes
                        .get(off..)
                        .ok_or_else(|| KernelError::invalid("prefilter row out of bounds"))?;
                    let v = read_u8(slice)?;
                    if let Some(slot) = vals[..count].iter().position(|&x| x == v) {
                        matched_rows.push(r)?;
                        matched_slots.push(slot as u32)?;
                    }
                }
            }
            _ => {
                return Err(KernelError::invalid(
                    "map_sole_exact_slots called on non-exact prefilter",
                ));
            }
        }
        Ok(())
    }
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

#[allow(clippy::too_many_arguments)]
unsafe fn probe_with_prefilter(
    driver: &mut GroupDriver,
    spec: &GroupSpec,
    key: &KeySpec,
    frozen: &FrozenKeySet,
    input: &GroupInput,
    sub_cols: &mut AcVec<ColumnDesc>,
    work: &mut ProbeWork,
    batch_col: u32,
    ty: SqlType,
    width: usize,
    is_sole_key: bool,
    pf: PrefilterDispatch<'_>,
    tier: Tier,
    allocator: &QdbAllocator,
) -> KernelResult<Progress> {
    let desc = input.columns[batch_col as usize];
    if desc.ty != ty.code() {
        // E.g. TIMESTAMP_NANO read as TIMESTAMP_MICRO: fall back to KeyReader hash filter.
        return unsafe {
            probe_all_via_hash_filter(driver, spec, key, frozen, input, sub_cols, work)
        };
    }

    // Fast path A: dense FIXED column (zero-copy direct SIMD scan over mmap/decoded buffer).
    let is_dense = desc.layout == layout::FIXED
        && desc.index == 0
        && desc.identity_step == 1
        && desc.identity_start >= 0
        && desc.data != 0;
    if is_dense {
        if let Some(bytes) = dense_fixed_bytes(&desc, width, input.rows) {
            let mut win_start = 0usize;
            while win_start < input.rows {
                let win_len = SCAN_WINDOW_ROWS.min(input.rows - win_start);
                let win_bytes = &bytes[win_start * width..(win_start + win_len) * width];
                let out = room_for(win_len + WORD, &mut work.cand_rows)?;
                let cand_count = pf.scan_bytes(tier, win_bytes, win_len, win_start, out);
                if cand_count == 0 {
                    win_start += win_len;
                    continue;
                }
                if is_sole_key {
                    // Sole-key exact pre-filter: 0% false positives, skip KeyReader completely!
                    let mut pos = 0usize;
                    while pos < cand_count {
                        let take = BATCH_ROWS.min(cand_count - pos);
                        let cand_slice = &work.cand_rows[pos..pos + take];
                        pf.map_sole_exact_slots(
                            win_bytes,
                            win_start,
                            cand_slice,
                            &mut work.matched_rows,
                            &mut work.matched_slots,
                        )?;
                        if !work.matched_rows.is_empty() {
                            // SAFETY: forwarded to the caller.
                            let progress = unsafe {
                                accumulate_matched_rows(driver, spec, frozen, input, work)
                            }?;
                            if progress == Progress::Failed {
                                return Ok(Progress::Failed);
                            }
                        }
                        pos += take;
                    }
                } else if cand_count > win_len / 2 {
                    // High hit rate (>50%): probe the window directly without index remapping.
                    let mut sub_from = win_start;
                    let win_end = win_start + win_len;
                    while sub_from < win_end {
                        let sub_len = BATCH_ROWS.min(win_end - sub_from);
                        let sub = input.part(sub_from, sub_len, sub_cols)?;
                        // SAFETY: forwarded to the caller.
                        let progress =
                            unsafe { probe_direct_chunk(driver, spec, key, frozen, &sub, work) }?;
                        if progress == Progress::Failed {
                            return Ok(Progress::Failed);
                        }
                        sub_from += sub_len;
                    }
                } else {
                    // Sparse candidates (normal Q17 case: ~0..10 rows per 4096): materialize ONLY
                    // the candidate rows for KeyReader and accumulate only exact matches.
                    let mut pos = 0usize;
                    while pos < cand_count {
                        let take = BATCH_ROWS.min(cand_count - pos);
                        // SAFETY: forwarded to the caller.
                        let progress = unsafe {
                            probe_candidate_slice(driver, spec, key, frozen, input, work, pos, take)
                        }?;
                        if progress == Progress::Failed {
                            return Ok(Progress::Failed);
                        }
                        pos += take;
                    }
                }
                win_start += win_len;
            }
            return Ok(Progress::NeedsInput);
        }
    }

    // Fast path B: scalar constant column (including ABSENT): O(1) test for the whole batch!
    if desc.index == 0 && desc.identity_step == 0 {
        let mut scalar_buf = [0u8; 8];
        {
            let reader =
                ensure_pf_reader(&mut work.pf_reader, &mut work.pf_reader_ty, ty, allocator)?;
            // SAFETY: forwarded to the caller.
            unsafe { reader.load(&desc, batch_col, 1, tier) }?;
            let raw = reader.vector().bytes();
            if raw.len() < width {
                return Err(KernelError::invalid("prefilter scalar vector too short"));
            }
            scalar_buf[..width].copy_from_slice(&raw[..width]);
        }
        let (is_hit, exact_slot) = pf.test_scalar(&scalar_buf[..width], is_sole_key)?;
        if !is_hit {
            return Ok(Progress::NeedsInput);
        }
        if let Some(slot) = exact_slot {
            // Every row in `input` matches the single frozen slot `slot`!
            return unsafe {
                accumulate_all_to_one_slot(driver, spec, frozen, input, slot, sub_cols)
            };
        }
        return unsafe {
            probe_all_via_hash_filter(driver, spec, key, frozen, input, sub_cols, work)
        };
    }

    // Fast path C: non-dense single-column load (filtered index, Parquet DICT, ROW_ID, backward).
    let mut from = 0usize;
    while from < input.rows {
        let len = BATCH_ROWS.min(input.rows - from);
        let col_desc = column_from(&desc, from)?;
        enum NonDenseOutcome {
            Miss,
            ScalarExact(u32),
            ScalarProbe,
            Candidates(usize),
        }
        let outcome = {
            let reader =
                ensure_pf_reader(&mut work.pf_reader, &mut work.pf_reader_ty, ty, allocator)?;
            // SAFETY: forwarded to the caller.
            unsafe { reader.load(&col_desc, batch_col, len, tier) }?;
            let vec = reader.vector();
            if vec.is_scalar() {
                let raw = vec.bytes();
                if raw.len() < width {
                    return Err(KernelError::invalid("prefilter scalar vector too short"));
                }
                let (is_hit, exact_slot) = pf.test_scalar(&raw[..width], is_sole_key)?;
                if !is_hit {
                    NonDenseOutcome::Miss
                } else if let Some(slot) = exact_slot {
                    NonDenseOutcome::ScalarExact(slot)
                } else {
                    NonDenseOutcome::ScalarProbe
                }
            } else {
                let raw = vec.bytes();
                if raw.len() < len * width {
                    return Err(KernelError::invalid("prefilter dense vector too short"));
                }
                let out = room_for(len + WORD, &mut work.cand_rows)?;
                let count = pf.scan_bytes(tier, &raw[..len * width], len, from, out);
                if is_sole_key && count > 0 {
                    pf.map_sole_exact_slots(
                        &raw[..len * width],
                        from,
                        &work.cand_rows[..count],
                        &mut work.matched_rows,
                        &mut work.matched_slots,
                    )?;
                }
                if count == 0 {
                    NonDenseOutcome::Miss
                } else {
                    NonDenseOutcome::Candidates(count)
                }
            }
        };

        match outcome {
            NonDenseOutcome::Miss => {}
            NonDenseOutcome::ScalarExact(slot) => {
                let sub = input.part(from, len, sub_cols)?;
                // `sub.rows <= BATCH_ROWS`, so accumulate directly into `slot`.
                driver.ensure_capped_states(spec, frozen.cap())?;
                if let Some(error) =
                    unsafe { driver.read_and_add_one_capped(spec, &sub, slot as usize) }?
                {
                    unsafe { driver.record_failure(error) }?;
                    return Ok(Progress::Failed);
                }
            }
            NonDenseOutcome::ScalarProbe => {
                let sub = input.part(from, len, sub_cols)?;
                let progress =
                    unsafe { probe_direct_chunk(driver, spec, key, frozen, &sub, work) }?;
                if progress == Progress::Failed {
                    return Ok(Progress::Failed);
                }
            }
            NonDenseOutcome::Candidates(cand_count) => {
                if is_sole_key {
                    if !work.matched_rows.is_empty() {
                        let progress =
                            unsafe { accumulate_matched_rows(driver, spec, frozen, input, work) }?;
                        if progress == Progress::Failed {
                            return Ok(Progress::Failed);
                        }
                    }
                } else if cand_count > len / 2 {
                    let sub = input.part(from, len, sub_cols)?;
                    let progress =
                        unsafe { probe_direct_chunk(driver, spec, key, frozen, &sub, work) }?;
                    if progress == Progress::Failed {
                        return Ok(Progress::Failed);
                    }
                } else {
                    let progress = unsafe {
                        probe_candidate_slice(driver, spec, key, frozen, input, work, 0, cand_count)
                    }?;
                    if progress == Progress::Failed {
                        return Ok(Progress::Failed);
                    }
                }
            }
        }
        from += len;
    }
    Ok(Progress::NeedsInput)
}

/// Safely borrows the contiguous raw byte slice for a dense `layout::FIXED` column if bounds hold.
fn dense_fixed_bytes<'a>(desc: &ColumnDesc, width: usize, rows: usize) -> Option<&'a [u8]> {
    let start_row = usize::try_from(desc.identity_start).ok()?;
    let start_byte = start_row.checked_mul(width)?;
    let total_bytes = rows.checked_mul(width)?;
    let end_byte = start_byte.checked_add(total_bytes)?;
    if (end_byte as u64) > desc.data_size {
        return None;
    }
    let ptr = (desc.data as usize).checked_add(start_byte)? as *const u8;
    // SAFETY: `desc.data` points to `desc.data_size` readable bytes (caller contract of `push`)
    // and `start_byte + total_bytes <= desc.data_size`.
    Some(unsafe { std::slice::from_raw_parts(ptr, total_bytes) })
}

/// Probes all rows of `input` in `BATCH_ROWS` chunks using `KeyReader` + SIMD `HashFilter`
/// (used when all keys are variable-width, e.g. `(VARCHAR, VARCHAR)`).
///
/// # Safety
/// As for [`push_frozen`].
unsafe fn probe_all_via_hash_filter(
    driver: &mut GroupDriver,
    spec: &GroupSpec,
    key: &KeySpec,
    frozen: &FrozenKeySet,
    input: &GroupInput,
    sub_cols: &mut AcVec<ColumnDesc>,
    work: &mut ProbeWork,
) -> KernelResult<Progress> {
    let mut from = 0usize;
    while from < input.rows {
        let len = BATCH_ROWS.min(input.rows - from);
        let sub = if from == 0 && len == input.rows {
            *input
        } else {
            input.part(from, len, sub_cols)?
        };
        // SAFETY: forwarded to the caller.
        let progress = unsafe { probe_direct_chunk(driver, spec, key, frozen, &sub, work) }?;
        if progress == Progress::Failed {
            return Ok(Progress::Failed);
        }
        from += len;
    }
    Ok(Progress::NeedsInput)
}

/// Probes a `<= BATCH_ROWS` slice `sub` directly through `KeyReader` + `HashFilter` + open table,
/// accumulating any matched rows into `driver`'s `cap`-slot state array.
///
/// # Safety
/// As for [`push_frozen`], and `sub.rows <= BATCH_ROWS`.
unsafe fn probe_direct_chunk(
    driver: &mut GroupDriver,
    spec: &GroupSpec,
    key: &KeySpec,
    frozen: &FrozenKeySet,
    sub: &GroupInput,
    work: &mut ProbeWork,
) -> KernelResult<Progress> {
    let tier = driver.tier();
    let rows = sub.rows;
    let failure = {
        let keys = driver.keys_mut()?;
        // SAFETY: forwarded to the caller.
        let failure = unsafe {
            keys.read(
                &key.shape,
                sub.columns,
                &key.columns,
                rows,
                SymbolKeys::Own,
                tier,
            )
        }?;
        if failure.is_none() {
            keys.hash(tier)?;
        }
        failure
    };
    if let Some(error) = failure {
        unsafe { driver.record_failure(error) }?;
        return Ok(Progress::Failed);
    }

    // SIMD filter over the batch's 64-bit key hashes before touching the open table or key bytes.
    let cand_count = {
        let hashes = driver.keys_mut()?.hashes();
        let out = room_for(rows + WORD, &mut work.cand_rows)?;
        match &frozen.hash_filter {
            HashFilter::Exact { count, hashes: vals } => {
                // SAFETY: `&[u64]` reinterprets cleanly to `&[u8]` of length `rows * 8`.
                let bytes =
                    unsafe { std::slice::from_raw_parts(hashes.as_ptr().cast::<u8>(), rows * 8) };
                dispatch(
                    tier,
                    ScanExactU64 { bytes, rows, base_row: 0, count: *count, vals, out },
                )
            }
            HashFilter::Bloom { block_mask, blocks } => dispatch(
                tier,
                ScanHashBloom { hashes, block_mask: *block_mask, blocks, out },
            ),
        }
    };
    if cand_count == 0 {
        return Ok(Progress::NeedsInput);
    }

    // Probe only the hash-filter survivors against the L1 open-addressed table.
    {
        let keys = driver.keys_mut()?;
        // SAFETY: `keys` holds the batch for `sub` and `frozen` is immutable.
        unsafe {
            probe_loaded_keys(
                frozen,
                keys,
                tier,
                Some(&work.cand_rows[..cand_count]),
                None,
                &mut work.matched_rows,
                &mut work.matched_slots,
                &mut work.probe_pending,
                &mut work.verify_at,
                &mut work.verify_rows,
                &mut work.verify_slots,
                &mut work.verify_next,
                &mut work.verify_hashes,
                &mut work.verify_tags,
                &mut work.verify_eq,
            )
        }?;
    }

    if work.matched_rows.is_empty() {
        return Ok(Progress::NeedsInput);
    }
    if work.matched_rows.len() == rows {
        // Every row in `sub` matched: accumulate directly without building indexed columns.
        // SAFETY: forwarded to the caller.
        return unsafe { accumulate_whole_sub(driver, spec, frozen, sub, &work.matched_slots) };
    }
    // SAFETY: forwarded to the caller.
    unsafe { accumulate_matched_rows(driver, spec, frozen, sub, work) }
}

/// Probes `work.cand_rows[pos..pos + take]` (`take <= BATCH_ROWS`) by building indexed key
/// `ColumnDesc`s for just those `take` candidate rows, probing `frozen`, and accumulating matches.
///
/// # Safety
/// As for [`push_frozen`].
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
    let tier = driver.tier();
    // Build indexed `ColumnDesc`s for ONLY the key columns on the `take` candidate rows.
    // SAFETY: `cand_rows[pos..pos+take]` are valid logical row indices `< input.rows`.
    unsafe {
        build_indexed_columns(
            input.columns,
            key.columns.as_slice(),
            &work.cand_rows[pos..pos + take],
            &mut work.cand_cols,
            &mut work.phys_indices,
            &mut work.unique_maps,
            &mut work.col_map_offset,
        )?;
    }

    let failure = {
        let keys = driver.keys_mut()?;
        // SAFETY: `work.cand_cols` points into `work.phys_indices` and `input` columns.
        let failure = unsafe {
            keys.read(
                &key.shape,
                &work.cand_cols,
                &key.columns,
                take,
                SymbolKeys::Own,
                tier,
            )
        }?;
        if failure.is_none() {
            keys.hash(tier)?;
        }
        failure
    };
    if let Some(error) = failure {
        unsafe { driver.record_failure(error) }?;
        return Ok(Progress::Failed);
    }

    {
        let keys = driver.keys_mut()?;
        // SAFETY: `keys` holds the `take` candidate rows and `frozen` is immutable.
        unsafe {
            probe_loaded_keys(
                frozen,
                keys,
                tier,
                None,
                Some(&work.cand_rows[pos..pos + take]),
                &mut work.matched_rows,
                &mut work.matched_slots,
                &mut work.probe_pending,
                &mut work.verify_at,
                &mut work.verify_rows,
                &mut work.verify_slots,
                &mut work.verify_next,
                &mut work.verify_hashes,
                &mut work.verify_tags,
                &mut work.verify_eq,
            )
        }?;
    }

    if work.matched_rows.is_empty() {
        return Ok(Progress::NeedsInput);
    }
    // SAFETY: forwarded to the caller.
    unsafe { accumulate_matched_rows(driver, spec, frozen, input, work) }
}

/// Probes keys currently loaded in `keys` against `frozen`'s open-addressed table, writing matched
/// logical row indices (mapped through `orig_rows` when `Some`) and frozen slot IDs (`0..cap`)
/// into `matched_rows` and `matched_slots`.
///
/// Handles arbitrary 64-bit hash collisions cleanly by continuing linear probing for any
/// hash-matched row that fails full `KeyReader::compare` equality.
///
/// # Safety
/// `keys` holds a live batch matching `frozen.layout` whose hashes are populated, and `frozen` is
/// immutable.
#[allow(clippy::too_many_arguments)]
unsafe fn probe_loaded_keys(
    frozen: &FrozenKeySet,
    keys: &KeyReader,
    tier: Tier,
    subset_rows: Option<&[u32]>,
    orig_rows: Option<&[u32]>,
    matched_rows: &mut AcVec<u32>,
    matched_slots: &mut AcVec<u32>,
    pending: &mut AcVec<(u32, usize, u64, u8)>,
    verify_at: &mut AcVec<u32>,
    verify_rows: &mut AcVec<u64>,
    verify_slots: &mut AcVec<u32>,
    verify_next: &mut AcVec<usize>,
    verify_hashes: &mut AcVec<u64>,
    verify_tags: &mut AcVec<u8>,
    verify_eq: &mut AcVec<bool>,
) -> KernelResult<()> {
    matched_rows.clear();
    matched_slots.clear();

    let words = keys.words();
    let hashes = keys.hashes();
    let unequal = keys.unequal();
    let mask = frozen.table_mask;
    let tags = &frozen.tags;
    let slots = &frozen.slots;
    let row_count = subset_rows.map_or(words.len(), |s| s.len());

    if frozen.form != KeyForm::Hash {
        // Word32 / Word64: the 64-bit sign-extended word IS the entire exact key!
        for i in 0..row_count {
            let local_row = subset_rows.map_or(i as u32, |s| s[i]);
            let r = local_row as usize;
            if unequal.is_some_and(|u| u[r]) {
                continue;
            }
            let word = words[r];
            let h = hashes[r];
            let tag = h2_tag(h);
            let mut idx = (h as usize) & mask;
            loop {
                let entry_tag = tags[idx];
                if entry_tag == 0 {
                    break;
                }
                if entry_tag == tag {
                    let slot = slots[idx] as usize;
                    if frozen.words[slot] == word {
                        let out_row = orig_rows.map_or(local_row, |m| m[r]);
                        matched_rows.push(out_row)?;
                        matched_slots.push(slot as u32)?;
                        break;
                    }
                }
                idx = (idx + 1) & mask;
            }
        }
        return Ok(());
    }

    // KeyForm::Hash: probe tags + 64-bit hash, then verify exact key equality via `keys.compare`.
    pending.clear();
    for i in 0..row_count {
        let local_row = subset_rows.map_or(i as u32, |s| s[i]);
        let r = local_row as usize;
        if unequal.is_some_and(|u| u[r]) {
            continue;
        }
        let h = hashes[r];
        let tag = h2_tag(h);
        let idx = (h as usize) & mask;
        if tags[idx] == 0 {
            continue;
        }
        pending.push((local_row, idx, h, tag))?;
    }

    while !pending.is_empty() {
        verify_at.clear();
        verify_rows.clear();
        verify_slots.clear();
        verify_next.clear();
        verify_hashes.clear();
        verify_tags.clear();

        for i in 0..pending.len() {
            let (local_row, mut idx, h, tag) = pending[i];
            loop {
                let entry_tag = tags[idx];
                if entry_tag == 0 {
                    break;
                }
                if entry_tag == tag {
                    let slot = slots[idx] as usize;
                    if frozen.hashes[slot] == h {
                        verify_at.push(local_row)?;
                        verify_rows.push(frozen.keys.row(slot))?;
                        verify_slots.push(slot as u32)?;
                        verify_next.push((idx + 1) & mask)?;
                        verify_hashes.push(h)?;
                        verify_tags.push(tag)?;
                        break;
                    }
                }
                idx = (idx + 1) & mask;
            }
        }
        pending.clear();
        if verify_at.is_empty() {
            break;
        }

        verify_eq.clear();
        verify_eq.resize(verify_at.len(), true)?;
        // SAFETY: `verify_at` holds rows in `keys` and `verify_rows` points into `frozen.keys`.
        unsafe {
            keys.compare(&frozen.layout, tier, verify_at, verify_rows, verify_eq)?;
        }
        for i in 0..verify_at.len() {
            let local_row = verify_at[i];
            if verify_eq[i] {
                let out_row = orig_rows.map_or(local_row, |m| m[local_row as usize]);
                matched_rows.push(out_row)?;
                matched_slots.push(verify_slots[i])?;
            } else {
                // Rare 64-bit hash collision: resume linear probing from `verify_next[i]`.
                let next_idx = verify_next[i];
                if tags[next_idx] != 0 {
                    pending.push((local_row, next_idx, verify_hashes[i], verify_tags[i]))?;
                }
            }
        }
    }
    Ok(())
}

/// Accumulates `scratch.matched_rows` into `scratch.matched_slots` on `driver`'s `cap`-slot
/// state array, materializing indexed descriptors only for columns that aggregates actually read.
///
/// # Safety
/// As for [`push_frozen`].
unsafe fn accumulate_matched_rows(
    driver: &mut GroupDriver,
    spec: &GroupSpec,
    frozen: &FrozenKeySet,
    input: &GroupInput,
    work: &mut ProbeWork,
) -> KernelResult<Progress> {
    let m = work.matched_rows.len();
    debug_assert!(m > 0 && m <= BATCH_ROWS);
    driver.ensure_capped_states(spec, frozen.cap())?;

    let reads_tokens = spec.aggregations.iter().any(|agg| agg.reads_tokens);
    let tokens = if reads_tokens {
        fill_tokens(&input.tokens, &work.matched_rows, &mut work.matched_tokens)?;
        Tokens::Each(&work.matched_tokens[..m])
    } else {
        Tokens::From(0)
    };

    let needs_cols = !spec.inputs.is_empty() || !spec.conditions.is_empty();
    let matched_input = if needs_cols {
        // SAFETY: `work.matched_rows` are valid logical row indices `< input.rows`.
        unsafe {
            build_indexed_agg_columns(
                spec,
                input.columns,
                &work.matched_rows,
                &mut work.matched_cols,
                &mut work.phys_indices,
                &mut work.unique_maps,
                &mut work.col_map_offset,
            )?;
        }
        GroupInput {
            columns: &work.matched_cols,
            rows: m,
            tokens,
            lasting: &[],
        }
    } else {
        // `COUNT(*)` with no FILTER and no token reads touches zero input columns!
        GroupInput { columns: &[], rows: m, tokens, lasting: &[] }
    };

    // SAFETY: `matched_slots` are all `< frozen.cap() == states.len()`.
    if let Some(error) = unsafe {
        driver.read_and_add_numbered_capped(spec, &matched_input, &work.matched_slots[..m])
    }? {
        unsafe { driver.record_failure(error) }?;
        return Ok(Progress::Failed);
    }
    Ok(Progress::NeedsInput)
}

/// Accumulates all rows of `sub` (`sub.rows <= BATCH_ROWS`) directly without index remapping.
///
/// # Safety
/// As for [`push_frozen`].
unsafe fn accumulate_whole_sub(
    driver: &mut GroupDriver,
    spec: &GroupSpec,
    frozen: &FrozenKeySet,
    sub: &GroupInput,
    slots: &[u32],
) -> KernelResult<Progress> {
    driver.ensure_capped_states(spec, frozen.cap())?;
    // SAFETY: `slots` are all `< frozen.cap() == states.len()`.
    if let Some(error) = unsafe { driver.read_and_add_numbered_capped(spec, sub, slots) }? {
        unsafe { driver.record_failure(error) }?;
        return Ok(Progress::Failed);
    }
    Ok(Progress::NeedsInput)
}

/// Accumulates every row of `input` into a single frozen `slot` (scalar-column exact hit).
///
/// # Safety
/// As for [`push_frozen`].
unsafe fn accumulate_all_to_one_slot(
    driver: &mut GroupDriver,
    spec: &GroupSpec,
    frozen: &FrozenKeySet,
    input: &GroupInput,
    slot: u32,
    sub_cols: &mut AcVec<ColumnDesc>,
) -> KernelResult<Progress> {
    driver.ensure_capped_states(spec, frozen.cap())?;
    let mut from = 0usize;
    while from < input.rows {
        let len = BATCH_ROWS.min(input.rows - from);
        let sub = if from == 0 && len == input.rows {
            *input
        } else {
            input.part(from, len, sub_cols)?
        };
        // SAFETY: `slot < frozen.cap() == states.len()`.
        if let Some(error) = unsafe { driver.read_and_add_one_capped(spec, &sub, slot as usize) }? {
            unsafe { driver.record_failure(error) }?;
            return Ok(Progress::Failed);
        }
        from += len;
    }
    Ok(Progress::NeedsInput)
}

/// Cold path when at least one key, condition, or aggregate input column carries cell errors.
/// Preserves exact `CellError` semantics (including `FILTER`-guarded arguments) while only
/// updating aggregate states for rows whose key is in `frozen`.
///
/// # Safety
/// As for [`push_frozen`].
unsafe fn probe_with_errors(
    driver: &mut GroupDriver,
    spec: &GroupSpec,
    key: &KeySpec,
    frozen: &FrozenKeySet,
    input: &GroupInput,
    sub_cols: &mut AcVec<ColumnDesc>,
    work: &mut ProbeWork,
) -> KernelResult<Progress> {
    let tier = driver.tier();
    let allocator = driver.allocator().clone();
    let mut from = 0usize;
    while from < input.rows {
        let len = BATCH_ROWS.min(input.rows - from);
        let sub = if from == 0 && len == input.rows {
            *input
        } else {
            input.part(from, len, sub_cols)?
        };

        // 1. Check FILTER condition errors first (same order as `GroupDriver::add`).
        if let Some(error) = unsafe { driver.read_inputs_only(spec, &sub) }? {
            unsafe { driver.record_failure(error) }?;
            return Ok(Progress::Failed);
        }

        // 2. Check key column errors across all rows in `sub`.
        let key_failure = {
            let keys = driver.keys_mut()?;
            let failure = unsafe {
                keys.read(
                    &key.shape,
                    sub.columns,
                    &key.columns,
                    len,
                    SymbolKeys::Own,
                    tier,
                )
            }?;
            if failure.is_none() {
                keys.hash(tier)?;
            }
            failure
        };
        if let Some(error) = key_failure {
            unsafe { driver.record_failure(error) }?;
            return Ok(Progress::Failed);
        }

        // 3. Check aggregate input errors on every row that any aggregate would read (honoring
        //    `FILTER` conditions so a guarded error on a filtered-out row never triggers).
        if let Some(error) = unsafe { check_agg_input_errors(spec, &sub, tier, &allocator) }? {
            unsafe { driver.record_failure(error) }?;
            return Ok(Progress::Failed);
        }

        // 4. All rows in `sub` are error-free: probe `frozen` and accumulate matched rows.
        {
            let keys = driver.keys_mut()?;
            unsafe {
                probe_loaded_keys(
                    frozen,
                    keys,
                    tier,
                    None,
                    None,
                    &mut work.matched_rows,
                    &mut work.matched_slots,
                    &mut work.probe_pending,
                    &mut work.verify_at,
                    &mut work.verify_rows,
                    &mut work.verify_slots,
                    &mut work.verify_next,
                    &mut work.verify_hashes,
                    &mut work.verify_tags,
                    &mut work.verify_eq,
                )
            }?;
        }
        if !work.matched_rows.is_empty() {
            if work.matched_rows.len() == len {
                let progress = unsafe {
                    accumulate_whole_sub(driver, spec, frozen, &sub, &work.matched_slots)
                }?;
                if progress == Progress::Failed {
                    return Ok(Progress::Failed);
                }
            } else {
                let progress =
                    unsafe { accumulate_matched_rows(driver, spec, frozen, &sub, work) }?;
                if progress == Progress::Failed {
                    return Ok(Progress::Failed);
                }
            }
        }
        from += len;
    }
    Ok(Progress::NeedsInput)
}

/// Checks aggregate input columns that report `error_count > 0`, returning the first `CellError`
/// on a row actually read by at least one aggregation (respecting `FILTER` conditions).
///
/// # Safety
/// As for [`push_frozen`].
unsafe fn check_agg_input_errors(
    spec: &GroupSpec,
    sub: &GroupInput,
    tier: Tier,
    allocator: &QdbAllocator,
) -> KernelResult<Option<CellError>> {
    let mut first_error: Option<CellError> = None;
    for (input_idx, in_col) in spec.inputs.iter().enumerate() {
        let desc = &sub.columns[in_col.column as usize];
        if desc.error_count == 0 {
            continue;
        }
        let mut reader = in_col.reader(allocator)?;
        // SAFETY: forwarded to the caller.
        unsafe { reader.load(desc, in_col.column, sub.rows, tier) }?;
        let errs = reader.errors();
        if errs.is_empty() {
            continue;
        }
        let input_idx = input_idx as u32;
        let has_unfiltered = spec
            .aggregations
            .iter()
            .any(|agg| agg.condition.is_none() && agg.args.contains(&input_idx));
        if has_unfiltered {
            if let Some(&err) = errs.iter().min_by_key(|e| e.row) {
                if first_error.is_none_or(|prev| err.row < prev.row) {
                    first_error = Some(err);
                }
            }
            continue;
        }
        // Filtered-only input: check whether any failing row satisfies a reading aggregate's FILTER.
        for (cond_idx, &cond_col) in spec.conditions.iter().enumerate() {
            let cond_idx = Some(cond_idx as u32);
            let reads_under_cond = spec
                .aggregations
                .iter()
                .any(|agg| agg.condition == cond_idx && agg.args.contains(&input_idx));
            if !reads_under_cond {
                continue;
            }
            let mut cond_reader = ColumnReader::new(SqlType::BOOLEAN, allocator)?;
            // SAFETY: forwarded to the caller.
            unsafe { cond_reader.load(&sub.columns[cond_col as usize], cond_col, sub.rows, tier) }?;
            let cond_vec = cond_reader.vector();
            let cond_vals: &[u8] = cond_vec.values()?;
            let is_scalar = cond_vec.is_scalar();
            for &err in errs {
                let row = err.row as usize;
                let kept = if is_scalar {
                    cond_vals.first().copied().unwrap_or(0) != 0
                } else {
                    cond_vals.get(row).copied().unwrap_or(0) != 0
                };
                if kept && first_error.is_none_or(|prev| err.row < prev.row) {
                    first_error = Some(err);
                }
            }
        }
    }
    Ok(first_error)
}

/// Populates `out_tokens` with the exact original order token of each logical row in `rows`.
fn fill_tokens(tokens: &Tokens, rows: &[u32], out_tokens: &mut AcVec<u64>) -> KernelResult<()> {
    out_tokens.clear();
    out_tokens.reserve(rows.len())?;
    match *tokens {
        Tokens::From(first) => {
            for &r in rows {
                out_tokens.push(first.wrapping_add(r as u64))?;
            }
        }
        Tokens::Down(first) => {
            for &r in rows {
                out_tokens.push(first.wrapping_sub(r as u64))?;
            }
        }
        Tokens::Each(slice) => {
            for &r in rows {
                let tok = slice
                    .get(r as usize)
                    .copied()
                    .ok_or_else(|| KernelError::invalid("row token out of bounds"))?;
                out_tokens.push(tok)?;
            }
        }
    }
    Ok(())
}

/// Builds indexed `ColumnDesc`s in `out_cols` remapping `needed_cols` to logical rows `rows`.
///
/// Uses a two-pass construction over `phys_indices` so raw `.index` pointers are taken only after
/// all `AcVec` pushes complete (zero risk of reallocation invalidating an earlier pointer).
///
/// # Safety
/// Every `r` in `rows` is a valid logical row index into every `ColumnDesc` in `orig_cols`.
unsafe fn build_indexed_columns(
    orig_cols: &[ColumnDesc],
    needed_cols: &[u32],
    rows: &[u32],
    out_cols: &mut AcVec<ColumnDesc>,
    phys_indices: &mut AcVec<i32>,
    unique_maps: &mut AcVec<(u64, i32, i32, usize)>,
    col_map_offset: &mut AcVec<usize>,
) -> KernelResult<()> {
    out_cols.clear();
    out_cols.extend_from_slice(orig_cols)?;
    phys_indices.clear();
    unique_maps.clear();
    col_map_offset.clear();
    col_map_offset.resize(orig_cols.len(), usize::MAX)?;

    // Pass 1: deduplicate identical `(index, identity_start, identity_step)` mappings.
    for &col in needed_cols {
        let col_idx = col as usize;
        if col_map_offset[col_idx] != usize::MAX {
            continue;
        }
        let desc = &orig_cols[col_idx];
        if desc.layout == layout::ABSENT || (desc.index == 0 && desc.identity_step == 0) {
            // Constant / ABSENT scalar column: unchanged.
            continue;
        }
        let map_key = (desc.index, desc.identity_start, desc.identity_step);
        if let Some(&(_, _, _, existing_off)) = unique_maps
            .iter()
            .find(|&&(idx, start, step, _)| (idx, start, step) == map_key)
        {
            col_map_offset[col_idx] = existing_off;
            continue;
        }
        let off = phys_indices.len();
        phys_indices.reserve(rows.len())?;
        if desc.index != 0 {
            let src_idx = desc.index as *const i32;
            for &r in rows {
                // SAFETY: `r < input.rows`, and `desc.index` has `input.rows` readable `i32`s.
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
    }

    // Pass 2: patch `.index` pointers now that `phys_indices` will not reallocate.
    let base_ptr = phys_indices.as_ptr();
    for &col in needed_cols {
        let col_idx = col as usize;
        let off = col_map_offset[col_idx];
        if off != usize::MAX {
            let d = &mut out_cols[col_idx];
            // SAFETY: `off + rows.len() <= phys_indices.len()`.
            d.index = unsafe { base_ptr.add(off) } as u64;
            d.identity_start = 0;
            d.identity_step = 1;
        }
    }
    Ok(())
}

/// Remaps only aggregate input and FILTER condition columns in `out_cols` to `rows`.
///
/// # Safety
/// As for [`build_indexed_columns`].
unsafe fn build_indexed_agg_columns(
    spec: &GroupSpec,
    orig_cols: &[ColumnDesc],
    rows: &[u32],
    out_cols: &mut AcVec<ColumnDesc>,
    phys_indices: &mut AcVec<i32>,
    unique_maps: &mut AcVec<(u64, i32, i32, usize)>,
    col_map_offset: &mut AcVec<usize>,
) -> KernelResult<()> {
    out_cols.clear();
    out_cols.extend_from_slice(orig_cols)?;
    phys_indices.clear();
    unique_maps.clear();
    col_map_offset.clear();
    col_map_offset.resize(orig_cols.len(), usize::MAX)?;

    let mut register_col = |col_idx: usize| -> KernelResult<()> {
        if col_map_offset[col_idx] != usize::MAX {
            return Ok(());
        }
        let desc = &orig_cols[col_idx];
        if desc.layout == layout::ABSENT || (desc.index == 0 && desc.identity_step == 0) {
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
                // SAFETY: `r < input.rows`, and `desc.index` has `input.rows` readable `i32`s.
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

    for in_col in spec.inputs.iter() {
        register_col(in_col.column as usize)?;
    }
    for &cond_col in spec.conditions.iter() {
        register_col(cond_col as usize)?;
    }

    let base_ptr = phys_indices.as_ptr();
    for in_col in spec.inputs.iter() {
        let col_idx = in_col.column as usize;
        let off = col_map_offset[col_idx];
        if off != usize::MAX {
            let d = &mut out_cols[col_idx];
            // SAFETY: `off + rows.len() <= phys_indices.len()`.
            d.index = unsafe { base_ptr.add(off) } as u64;
            d.identity_start = 0;
            d.identity_step = 1;
        }
    }
    for &cond_col in spec.conditions.iter() {
        let col_idx = cond_col as usize;
        let off = col_map_offset[col_idx];
        if off != usize::MAX {
            let d = &mut out_cols[col_idx];
            // SAFETY: `off + rows.len() <= phys_indices.len()`.
            d.index = unsafe { base_ptr.add(off) } as u64;
            d.identity_start = 0;
            d.identity_step = 1;
        }
    }
    Ok(())
}

/// Phase 3: Combines all workers' `cap`-slot state arrays directly into `sources[0]` slot-by-slot
/// (`O(workers * cap)`), returning the single unpartitioned [`GroupRun`] whose keys live in
/// `frozen` and whose merged states live in `sources[0]`.
pub(super) fn merge_capped_sources(
    spec: &GroupSpec,
    frozen: &FrozenKeySet,
    sources: &mut AcVec<Found>,
) -> KernelResult<GroupRun> {
    let cap = frozen.cap();
    let Some((first, others)) = sources.split_first_mut() else {
        return Ok(GroupRun::EMPTY);
    };
    let first_base = {
        let Some(first_groups) = first.groups_ref() else {
            return Err(KernelError::invalid("capped merge source missing groups"));
        };
        debug_assert_eq!(first_groups.states().len(), cap);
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
            debug_assert_eq!(other_groups.states().len(), cap);
            let other_base = other_groups.states().row(0);
            for start in (0..cap).step_by(CHUNK) {
                let len = CHUNK.min(cap - start);
                for i in 0..len {
                    let off = ((start + i) * state_stride) as u64;
                    into[i] = first_base + off;
                    from[i] = other_base + off;
                }
                // SAFETY: `first` and `other` hold disjoint `cap`-slot state arrays of `spec`,
                // and `other`'s states are never read again.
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
unsafe fn read_u32x16(ptr: *const u8) -> u32x16 {
    // SAFETY: forwarded to the caller (64 readable bytes).
    u32x16::from_array(unsafe { (ptr as *const [u32; 16]).read_unaligned() })
}

#[inline(always)]
unsafe fn read_u16x32(ptr: *const u8) -> u16x32 {
    // SAFETY: forwarded to the caller (64 readable bytes).
    u16x32::from_array(unsafe { (ptr as *const [u16; 32]).read_unaligned() })
}

#[inline(always)]
unsafe fn read_u8x64(ptr: *const u8) -> u8x64 {
    // SAFETY: forwarded to the caller (64 readable bytes).
    u8x64::from_array(unsafe { (ptr as *const [u8; 64]).read_unaligned() })
}

/// Exact SIMD register equality scanner for `1..=16` distinct 64-bit values (e.g. ClickBench Q17
/// `UserID` `LIMIT 10`). Processes 32 rows (4 x `u64x8`) per iteration and skips all bitmask
/// extraction on miss blocks via `has_any`.
struct ScanExactU64<'a> {
    bytes: &'a [u8],
    rows: usize,
    base_row: usize,
    count: usize,
    vals: &'a [u64; MAX_EXACT_VALUES],
    out: &'a mut [u32],
}

impl SimdTask for ScanExactU64<'_> {
    type Output = usize;

    #[inline(always)]
    fn run<S: Simd>(self, simd: S) -> usize {
        let Self { bytes, rows, base_row, count, vals, out } = self;
        let ptr = bytes.as_ptr();
        let mut list = RowList::from_row(base_row as u32, out);
        let full = rows & !31;

        macro_rules! scan_u64_loop {
            ($x:ident => $body:expr) => {{
                let mut i = 0usize;
                while i < full {
                    // SAFETY: `i + 32 <= rows` and `bytes.len() >= rows * 8`.
                    let (m0, m1, m2, m3) = unsafe {
                        let b = ptr.add(i * 8);
                        let $x = read_u64x8(b);
                        let m0 = $body;
                        let $x = read_u64x8(b.add(64));
                        let m1 = $body;
                        let $x = read_u64x8(b.add(128));
                        let m2 = $body;
                        let $x = read_u64x8(b.add(192));
                        let m3 = $body;
                        (m0, m1, m2, m3)
                    };
                    if has_any((m0 | m1) | (m2 | m3)) {
                        let bits = m0.to_bitmask()
                            | (m1.to_bitmask() << 8)
                            | (m2.to_bitmask() << 16)
                            | (m3.to_bitmask() << 24);
                        list.put(simd, bits, i);
                    }
                    i += 32;
                }
            }};
        }

        match count {
            1 => {
                let v0 = u64x8::splat(vals[0]);
                scan_u64_loop!(x => x.simd_eq(v0));
            }
            2..=4 => {
                let v0 = u64x8::splat(vals[0]);
                let v1 = u64x8::splat(vals[1]);
                let v2 = u64x8::splat(vals[2]);
                let v3 = u64x8::splat(vals[3]);
                scan_u64_loop!(x => {
                    (x.simd_eq(v0) | x.simd_eq(v1)) | (x.simd_eq(v2) | x.simd_eq(v3))
                });
            }
            5..=8 => {
                let v0 = u64x8::splat(vals[0]);
                let v1 = u64x8::splat(vals[1]);
                let v2 = u64x8::splat(vals[2]);
                let v3 = u64x8::splat(vals[3]);
                let v4 = u64x8::splat(vals[4]);
                let v5 = u64x8::splat(vals[5]);
                let v6 = u64x8::splat(vals[6]);
                let v7 = u64x8::splat(vals[7]);
                scan_u64_loop!(x => {
                    ((x.simd_eq(v0) | x.simd_eq(v1)) | (x.simd_eq(v2) | x.simd_eq(v3)))
                        | ((x.simd_eq(v4) | x.simd_eq(v5)) | (x.simd_eq(v6) | x.simd_eq(v7)))
                });
            }
            9..=10 => {
                let v0 = u64x8::splat(vals[0]);
                let v1 = u64x8::splat(vals[1]);
                let v2 = u64x8::splat(vals[2]);
                let v3 = u64x8::splat(vals[3]);
                let v4 = u64x8::splat(vals[4]);
                let v5 = u64x8::splat(vals[5]);
                let v6 = u64x8::splat(vals[6]);
                let v7 = u64x8::splat(vals[7]);
                let v8 = u64x8::splat(vals[8]);
                let v9 = u64x8::splat(vals[9]);
                scan_u64_loop!(x => {
                    (((x.simd_eq(v0) | x.simd_eq(v1)) | (x.simd_eq(v2) | x.simd_eq(v3)))
                        | ((x.simd_eq(v4) | x.simd_eq(v5)) | (x.simd_eq(v6) | x.simd_eq(v7))))
                        | (x.simd_eq(v8) | x.simd_eq(v9))
                });
            }
            _ => {
                let v0 = u64x8::splat(vals[0]);
                let v1 = u64x8::splat(vals[1]);
                let v2 = u64x8::splat(vals[2]);
                let v3 = u64x8::splat(vals[3]);
                let v4 = u64x8::splat(vals[4]);
                let v5 = u64x8::splat(vals[5]);
                let v6 = u64x8::splat(vals[6]);
                let v7 = u64x8::splat(vals[7]);
                let mut i = 0usize;
                while i < full {
                    // SAFETY: `i + 32 <= rows` and `bytes.len() >= rows * 8`.
                    let (x0, x1, x2, x3) = unsafe {
                        let b = ptr.add(i * 8);
                        (
                            read_u64x8(b),
                            read_u64x8(b.add(64)),
                            read_u64x8(b.add(128)),
                            read_u64x8(b.add(192)),
                        )
                    };
                    let mut m0 = ((x0.simd_eq(v0) | x0.simd_eq(v1))
                        | (x0.simd_eq(v2) | x0.simd_eq(v3)))
                        | ((x0.simd_eq(v4) | x0.simd_eq(v5)) | (x0.simd_eq(v6) | x0.simd_eq(v7)));
                    let mut m1 = ((x1.simd_eq(v0) | x1.simd_eq(v1))
                        | (x1.simd_eq(v2) | x1.simd_eq(v3)))
                        | ((x1.simd_eq(v4) | x1.simd_eq(v5)) | (x1.simd_eq(v6) | x1.simd_eq(v7)));
                    let mut m2 = ((x2.simd_eq(v0) | x2.simd_eq(v1))
                        | (x2.simd_eq(v2) | x2.simd_eq(v3)))
                        | ((x2.simd_eq(v4) | x2.simd_eq(v5)) | (x2.simd_eq(v6) | x2.simd_eq(v7)));
                    let mut m3 = ((x3.simd_eq(v0) | x3.simd_eq(v1))
                        | (x3.simd_eq(v2) | x3.simd_eq(v3)))
                        | ((x3.simd_eq(v4) | x3.simd_eq(v5)) | (x3.simd_eq(v6) | x3.simd_eq(v7)));
                    let mut k = 8usize;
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
        }

        // Tail (< 32 rows).
        if full < rows {
            let mut tail_bits = 0u64;
            for r in full..rows {
                // SAFETY: `r < rows` and `bytes.len() >= rows * 8`.
                let v = unsafe { (ptr.add(r * 8) as *const u64).read_unaligned() };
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

/// Exact SIMD register equality scanner for `1..=16` distinct 32-bit values (`INT`, `SYMBOL`,
/// `FLOAT`, `IPV4`, `DECIMAL32`). Processes 64 rows (4 x `u32x16`) per iteration.
struct ScanExactU32<'a> {
    bytes: &'a [u8],
    rows: usize,
    base_row: usize,
    count: usize,
    vals: &'a [u32; MAX_EXACT_VALUES],
    out: &'a mut [u32],
}

impl SimdTask for ScanExactU32<'_> {
    type Output = usize;

    #[inline(always)]
    fn run<S: Simd>(self, simd: S) -> usize {
        let Self { bytes, rows, base_row, count, vals, out } = self;
        let ptr = bytes.as_ptr();
        let mut list = RowList::from_row(base_row as u32, out);
        let full = rows & !63;

        macro_rules! scan_u32_loop {
            ($x:ident => $body:expr) => {{
                let mut i = 0usize;
                while i < full {
                    // SAFETY: `i + 64 <= rows` and `bytes.len() >= rows * 4`.
                    let (m0, m1, m2, m3) = unsafe {
                        let b = ptr.add(i * 4);
                        let $x = read_u32x16(b);
                        let m0 = $body;
                        let $x = read_u32x16(b.add(64));
                        let m1 = $body;
                        let $x = read_u32x16(b.add(128));
                        let m2 = $body;
                        let $x = read_u32x16(b.add(192));
                        let m3 = $body;
                        (m0, m1, m2, m3)
                    };
                    if has_any((m0 | m1) | (m2 | m3)) {
                        let bits = m0.to_bitmask()
                            | (m1.to_bitmask() << 16)
                            | (m2.to_bitmask() << 32)
                            | (m3.to_bitmask() << 48);
                        list.put(simd, bits, i);
                    }
                    i += 64;
                }
            }};
        }

        match count {
            1 => {
                let v0 = u32x16::splat(vals[0]);
                scan_u32_loop!(x => x.simd_eq(v0));
            }
            2..=4 => {
                let v0 = u32x16::splat(vals[0]);
                let v1 = u32x16::splat(vals[1]);
                let v2 = u32x16::splat(vals[2]);
                let v3 = u32x16::splat(vals[3]);
                scan_u32_loop!(x => {
                    (x.simd_eq(v0) | x.simd_eq(v1)) | (x.simd_eq(v2) | x.simd_eq(v3))
                });
            }
            5..=8 => {
                let v0 = u32x16::splat(vals[0]);
                let v1 = u32x16::splat(vals[1]);
                let v2 = u32x16::splat(vals[2]);
                let v3 = u32x16::splat(vals[3]);
                let v4 = u32x16::splat(vals[4]);
                let v5 = u32x16::splat(vals[5]);
                let v6 = u32x16::splat(vals[6]);
                let v7 = u32x16::splat(vals[7]);
                scan_u32_loop!(x => {
                    ((x.simd_eq(v0) | x.simd_eq(v1)) | (x.simd_eq(v2) | x.simd_eq(v3)))
                        | ((x.simd_eq(v4) | x.simd_eq(v5)) | (x.simd_eq(v6) | x.simd_eq(v7)))
                });
            }
            9..=10 => {
                let v0 = u32x16::splat(vals[0]);
                let v1 = u32x16::splat(vals[1]);
                let v2 = u32x16::splat(vals[2]);
                let v3 = u32x16::splat(vals[3]);
                let v4 = u32x16::splat(vals[4]);
                let v5 = u32x16::splat(vals[5]);
                let v6 = u32x16::splat(vals[6]);
                let v7 = u32x16::splat(vals[7]);
                let v8 = u32x16::splat(vals[8]);
                let v9 = u32x16::splat(vals[9]);
                scan_u32_loop!(x => {
                    (((x.simd_eq(v0) | x.simd_eq(v1)) | (x.simd_eq(v2) | x.simd_eq(v3)))
                        | ((x.simd_eq(v4) | x.simd_eq(v5)) | (x.simd_eq(v6) | x.simd_eq(v7))))
                        | (x.simd_eq(v8) | x.simd_eq(v9))
                });
            }
            _ => {
                let v0 = u32x16::splat(vals[0]);
                let v1 = u32x16::splat(vals[1]);
                let v2 = u32x16::splat(vals[2]);
                let v3 = u32x16::splat(vals[3]);
                let v4 = u32x16::splat(vals[4]);
                let v5 = u32x16::splat(vals[5]);
                let v6 = u32x16::splat(vals[6]);
                let v7 = u32x16::splat(vals[7]);
                let mut i = 0usize;
                while i < full {
                    // SAFETY: `i + 64 <= rows` and `bytes.len() >= rows * 4`.
                    let (x0, x1, x2, x3) = unsafe {
                        let b = ptr.add(i * 4);
                        (
                            read_u32x16(b),
                            read_u32x16(b.add(64)),
                            read_u32x16(b.add(128)),
                            read_u32x16(b.add(192)),
                        )
                    };
                    let mut m0 = ((x0.simd_eq(v0) | x0.simd_eq(v1))
                        | (x0.simd_eq(v2) | x0.simd_eq(v3)))
                        | ((x0.simd_eq(v4) | x0.simd_eq(v5)) | (x0.simd_eq(v6) | x0.simd_eq(v7)));
                    let mut m1 = ((x1.simd_eq(v0) | x1.simd_eq(v1))
                        | (x1.simd_eq(v2) | x1.simd_eq(v3)))
                        | ((x1.simd_eq(v4) | x1.simd_eq(v5)) | (x1.simd_eq(v6) | x1.simd_eq(v7)));
                    let mut m2 = ((x2.simd_eq(v0) | x2.simd_eq(v1))
                        | (x2.simd_eq(v2) | x2.simd_eq(v3)))
                        | ((x2.simd_eq(v4) | x2.simd_eq(v5)) | (x2.simd_eq(v6) | x2.simd_eq(v7)));
                    let mut m3 = ((x3.simd_eq(v0) | x3.simd_eq(v1))
                        | (x3.simd_eq(v2) | x3.simd_eq(v3)))
                        | ((x3.simd_eq(v4) | x3.simd_eq(v5)) | (x3.simd_eq(v6) | x3.simd_eq(v7)));
                    let mut k = 8usize;
                    while k < count {
                        let vk = u32x16::splat(vals[k]);
                        m0 |= x0.simd_eq(vk);
                        m1 |= x1.simd_eq(vk);
                        m2 |= x2.simd_eq(vk);
                        m3 |= x3.simd_eq(vk);
                        k += 1;
                    }
                    if has_any((m0 | m1) | (m2 | m3)) {
                        let bits = m0.to_bitmask()
                            | (m1.to_bitmask() << 16)
                            | (m2.to_bitmask() << 32)
                            | (m3.to_bitmask() << 48);
                        list.put(simd, bits, i);
                    }
                    i += 64;
                }
            }
        }

        if full < rows {
            let mut tail_bits = 0u64;
            for r in full..rows {
                // SAFETY: `r < rows` and `bytes.len() >= rows * 4`.
                let v = unsafe { (ptr.add(r * 4) as *const u32).read_unaligned() };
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

/// Exact SIMD register equality scanner for `1..=16` distinct 16-bit values (`SHORT`, `CHAR`).
struct ScanExactU16<'a> {
    bytes: &'a [u8],
    rows: usize,
    base_row: usize,
    count: usize,
    vals: &'a [u16; MAX_EXACT_VALUES],
    out: &'a mut [u32],
}

impl SimdTask for ScanExactU16<'_> {
    type Output = usize;

    #[inline(always)]
    fn run<S: Simd>(self, simd: S) -> usize {
        let Self { bytes, rows, base_row, count, vals, out } = self;
        let ptr = bytes.as_ptr();
        let mut list = RowList::from_row(base_row as u32, out);
        let full = rows & !63;

        let mut i = 0usize;
        while i < full {
            // SAFETY: `i + 64 <= rows` and `bytes.len() >= rows * 2`.
            let (x0, x1) = unsafe {
                let b = ptr.add(i * 2);
                (read_u16x32(b), read_u16x32(b.add(64)))
            };
            let v0 = u16x32::splat(vals[0]);
            let mut m0 = x0.simd_eq(v0);
            let mut m1 = x1.simd_eq(v0);
            let mut k = 1usize;
            while k < count {
                let vk = u16x32::splat(vals[k]);
                m0 |= x0.simd_eq(vk);
                m1 |= x1.simd_eq(vk);
                k += 1;
            }
            if has_any(m0 | m1) {
                let bits = m0.to_bitmask() | (m1.to_bitmask() << 32);
                list.put(simd, bits, i);
            }
            i += 64;
        }

        if full < rows {
            let mut tail_bits = 0u64;
            for r in full..rows {
                // SAFETY: `r < rows` and `bytes.len() >= rows * 2`.
                let v = unsafe { (ptr.add(r * 2) as *const u16).read_unaligned() };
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

/// Exact SIMD register equality scanner for `1..=16` distinct 8-bit values (`BYTE`, `GEOBYTE`).
struct ScanExactU8<'a> {
    bytes: &'a [u8],
    rows: usize,
    base_row: usize,
    count: usize,
    vals: &'a [u8; MAX_EXACT_VALUES],
    out: &'a mut [u32],
}

impl SimdTask for ScanExactU8<'_> {
    type Output = usize;

    #[inline(always)]
    fn run<S: Simd>(self, simd: S) -> usize {
        let Self { bytes, rows, base_row, count, vals, out } = self;
        let ptr = bytes.as_ptr();
        let mut list = RowList::from_row(base_row as u32, out);
        let full = rows & !63;

        let mut i = 0usize;
        while i < full {
            // SAFETY: `i + 64 <= rows` and `bytes.len() >= rows`.
            let x = unsafe { read_u8x64(ptr.add(i)) };
            let mut m = x.simd_eq(u8x64::splat(vals[0]));
            let mut k = 1usize;
            while k < count {
                m |= x.simd_eq(u8x64::splat(vals[k]));
                k += 1;
            }
            if has_any(m) {
                list.put(simd, simd.places(m), i);
            }
            i += 64;
        }

        if full < rows {
            let mut tail_bits = 0u64;
            for (offset, &v) in bytes[full..rows].iter().enumerate() {
                let mut hit = false;
                for &target in &vals[..count] {
                    hit |= v == target;
                }
                tail_bits |= (hit as u64) << offset;
            }
            if tail_bits != 0 {
                list.put(simd, tail_bits, full);
            }
        }
        list.count()
    }
}

/// Exact 256-bit SIMD register bitset scanner for 8-bit key columns with `17..=256` distinct
/// frozen values (zero false positives).
struct ScanBitsetU8<'a> {
    bytes: &'a [u8],
    rows: usize,
    base_row: usize,
    table: &'a [u64; 16],
    out: &'a mut [u32],
}

impl SimdTask for ScanBitsetU8<'_> {
    type Output = usize;

    #[inline(always)]
    fn run<S: Simd>(self, simd: S) -> usize {
        let Self { bytes, rows, base_row, table, out } = self;
        let ptr = bytes.as_ptr();
        let mut list = RowList::from_row(base_row as u32, out);
        let full = rows & !63;

        let mut i = 0usize;
        while i < full {
            // SAFETY: `i + 64 <= rows` and `bytes.len() >= rows`.
            let d = unsafe { read_u8x64(ptr.add(i)) };
            let bits = simd.reg_bitset_u8_64(table, 4, d, u64::MAX);
            if bits != 0 {
                list.put(simd, bits, i);
            }
            i += 64;
        }

        if full < rows {
            let rem = rows - full;
            let mut buf = [0u8; 64];
            buf[..rem].copy_from_slice(&bytes[full..rows]);
            let d = u8x64::from_array(buf);
            let bits = simd.reg_bitset_u8_64(table, 4, d, first_rows(rem));
            if bits != 0 {
                list.put(simd, bits, full);
            }
        }
        list.count()
    }
}

/// Vectorized L1 split-block Bloom scanner over fixed-width 2/4/8-byte key columns for
/// `17..=4_096` distinct frozen values. Uses `Simd::hash_words` across all tiers.
struct ScanBloom<'a> {
    bytes: &'a [u8],
    rows: usize,
    width: usize,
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
            rows,
            width,
            base_row,
            block_mask,
            blocks,
            out,
        } = self;
        let ptr = bytes.as_ptr();
        let mut list = RowList::from_row(base_row as u32, out);
        let mut words = Words::new();
        let mut hashes = [0u64; CHUNK];

        let mut offset = 0usize;
        while offset < rows {
            let len = CHUNK.min(rows - offset);
            match width {
                8 => {
                    // SAFETY: `offset + len <= rows` and `bytes.len() >= rows * 8`.
                    unsafe {
                        std::ptr::copy_nonoverlapping(
                            ptr.add(offset * 8),
                            words.0.as_mut_ptr().cast::<u8>(),
                            len * 8,
                        );
                    }
                }
                4 => {
                    for (i, dst) in words.0[..len].iter_mut().enumerate() {
                        // SAFETY: `offset + i < rows` and `bytes.len() >= rows * 4`.
                        *dst = unsafe { (ptr.add((offset + i) * 4) as *const u32).read_unaligned() }
                            as u64;
                    }
                }
                _ => {
                    for (i, dst) in words.0[..len].iter_mut().enumerate() {
                        // SAFETY: `offset + i < rows` and `bytes.len() >= rows * 2`.
                        *dst = unsafe { (ptr.add((offset + i) * 2) as *const u16).read_unaligned() }
                            as u64;
                    }
                }
            }
            words.pad(len);
            simd.hash_words(&words, &mut hashes, len);

            let mut at = 0usize;
            while at < len {
                let block_len = WORD.min(len - at);
                let mut bits = 0u64;
                for lane in 0..block_len {
                    let h = hashes[at + lane];
                    let m = bloom_mask(h);
                    // SAFETY: `bloom_block(h, block_mask) < blocks.len()` because
                    // `blocks.len() == block_mask + 1`.
                    let word = unsafe { *blocks.get_unchecked(bloom_block(h, block_mask)) };
                    bits |= (((word & m) == m) as u64) << lane;
                }
                if bits != 0 {
                    list.put(simd, bits, offset + at);
                }
                at += block_len;
            }
            offset += len;
        }
        list.count()
    }
}

/// L1 split-block Bloom scanner over already-computed 64-bit composite key hashes.
struct ScanHashBloom<'a> {
    hashes: &'a [u64],
    block_mask: usize,
    blocks: &'a [u64],
    out: &'a mut [u32],
}

impl SimdTask for ScanHashBloom<'_> {
    type Output = usize;

    #[inline(always)]
    fn run<S: Simd>(self, simd: S) -> usize {
        let Self { hashes, block_mask, blocks, out } = self;
        let len = hashes.len();
        let mut list = RowList::new(out);
        let mut at = 0usize;
        while at < len {
            let block_len = WORD.min(len - at);
            let mut bits = 0u64;
            for lane in 0..block_len {
                let h = hashes[at + lane];
                let m = bloom_mask(h);
                // SAFETY: `bloom_block(h, block_mask) < blocks.len()`.
                let word = unsafe { *blocks.get_unchecked(bloom_block(h, block_mask)) };
                bits |= (((word & m) == m) as u64) << lane;
            }
            if bits != 0 {
                list.put(simd, bits, at);
            }
            at += block_len;
        }
        list.count()
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::allocator::TestAllocatorState;
    use crate::kernel::simd::Isa;
    use rand::rngs::StdRng;
    use rand::{RngExt, SeedableRng};

    #[test]
    fn simd_exact_scanners_match_oracle_across_all_isas() {
        let mut rng = StdRng::seed_from_u64(0x5E_51D0);
        let tiers: Vec<Tier> = Isa::ALL
            .iter()
            .filter_map(|&isa| Tier::new(isa).ok())
            .collect();
        assert!(!tiers.is_empty());

        let lengths = [
            0usize, 1, 7, 8, 15, 16, 31, 32, 33, 63, 64, 65, 127, 128, 129, 257, 1_024,
        ];

        for &count in &[1usize, 2, 4, 5, 8, 9, 10, 11, 16] {
            // u64
            let mut vals64 = [0u64; MAX_EXACT_VALUES];
            for (i, dst) in vals64.iter_mut().enumerate().take(count) {
                *dst = (i as u64 + 1).wrapping_mul(0x9E37_79B9_7F4A_7C15);
            }
            let first64 = vals64[0];
            vals64[count..].fill(first64);
            // u32
            let mut vals32 = [0u32; MAX_EXACT_VALUES];
            for (i, dst) in vals32.iter_mut().enumerate().take(count) {
                *dst = (i as u32 + 1).wrapping_mul(0x9E37_79B9);
            }
            let first32 = vals32[0];
            vals32[count..].fill(first32);
            // u16
            let mut vals16 = [0u16; MAX_EXACT_VALUES];
            for (i, dst) in vals16.iter_mut().enumerate().take(count) {
                *dst = (i as u16 + 1).wrapping_mul(257);
            }
            let first16 = vals16[0];
            vals16[count..].fill(first16);
            // u8
            let mut vals8 = [0u8; MAX_EXACT_VALUES];
            for (i, dst) in vals8.iter_mut().enumerate().take(count) {
                *dst = (i as u8 * 13).wrapping_add(5);
            }
            let first8 = vals8[0];
            vals8[count..].fill(first8);

            for &len in &lengths {
                let base_row = 17usize;
                let mut data64 = Vec::with_capacity(len * 8);
                let mut exp64 = Vec::new();
                let mut data32 = Vec::with_capacity(len * 4);
                let mut exp32 = Vec::new();
                let mut data16 = Vec::with_capacity(len * 2);
                let mut exp16 = Vec::new();
                let mut data8 = Vec::with_capacity(len);
                let mut exp8 = Vec::new();

                for i in 0..len {
                    let hit = rng.random_range(0..10) == 0;
                    let v64 = if hit {
                        vals64[rng.random_range(0..count)]
                    } else {
                        rng.random::<u64>()
                    };
                    if vals64[..count].contains(&v64) {
                        exp64.push((base_row + i) as u32);
                    }
                    data64.extend_from_slice(&v64.to_le_bytes());

                    let v32 = if hit {
                        vals32[rng.random_range(0..count)]
                    } else {
                        rng.random::<u32>()
                    };
                    if vals32[..count].contains(&v32) {
                        exp32.push((base_row + i) as u32);
                    }
                    data32.extend_from_slice(&v32.to_le_bytes());

                    let v16 = if hit {
                        vals16[rng.random_range(0..count)]
                    } else {
                        rng.random::<u16>()
                    };
                    if vals16[..count].contains(&v16) {
                        exp16.push((base_row + i) as u32);
                    }
                    data16.extend_from_slice(&v16.to_le_bytes());

                    let v8 = if hit {
                        vals8[rng.random_range(0..count)]
                    } else {
                        rng.random::<u8>()
                    };
                    if vals8[..count].contains(&v8) {
                        exp8.push((base_row + i) as u32);
                    }
                    data8.push(v8);
                }

                let mut out = vec![0u32; len + WORD];
                for &tier in &tiers {
                    let n = dispatch(
                        tier,
                        ScanExactU64 {
                            bytes: &data64,
                            rows: len,
                            base_row,
                            count,
                            vals: &vals64,
                            out: &mut out,
                        },
                    );
                    assert_eq!(&out[..n], exp64.as_slice(), "u64 count={count} len={len}");

                    let n = dispatch(
                        tier,
                        ScanExactU32 {
                            bytes: &data32,
                            rows: len,
                            base_row,
                            count,
                            vals: &vals32,
                            out: &mut out,
                        },
                    );
                    assert_eq!(&out[..n], exp32.as_slice(), "u32 count={count} len={len}");

                    let n = dispatch(
                        tier,
                        ScanExactU16 {
                            bytes: &data16,
                            rows: len,
                            base_row,
                            count,
                            vals: &vals16,
                            out: &mut out,
                        },
                    );
                    assert_eq!(&out[..n], exp16.as_slice(), "u16 count={count} len={len}");

                    let n = dispatch(
                        tier,
                        ScanExactU8 {
                            bytes: &data8,
                            rows: len,
                            base_row,
                            count,
                            vals: &vals8,
                            out: &mut out,
                        },
                    );
                    assert_eq!(&out[..n], exp8.as_slice(), "u8 count={count} len={len}");
                }
            }
        }
    }

    #[test]
    fn simd_bitset_and_bloom_scanners_have_zero_false_negatives_across_all_isas() {
        let tas = TestAllocatorState::new();
        let allocator = tas.allocator();
        let mut rng = StdRng::seed_from_u64(0x5E_51D1);
        let tiers: Vec<Tier> = Isa::ALL
            .iter()
            .filter_map(|&isa| Tier::new(isa).ok())
            .collect();

        // BitsetU8: 37 distinct bytes.
        let mut table = [0u64; 16];
        let mut u8_set = [false; 256];
        for i in 0..37usize {
            let v = (i * 7 + 3) & 0xFF;
            u8_set[v] = true;
            table[v >> 6] |= 1u64 << (v & 63);
        }
        let len = 517usize;
        let base_row = 33usize;
        let mut bytes_u8 = vec![0u8; len];
        let mut exp_u8 = Vec::new();
        for (i, b) in bytes_u8.iter_mut().enumerate() {
            *b = rng.random::<u8>();
            if u8_set[*b as usize] {
                exp_u8.push((base_row + i) as u32);
            }
        }
        let mut out = vec![0u32; len + WORD];
        for &tier in &tiers {
            let n = dispatch(
                tier,
                ScanBitsetU8 {
                    bytes: &bytes_u8,
                    rows: len,
                    base_row,
                    table: &table,
                    out: &mut out,
                },
            );
            assert_eq!(&out[..n], exp_u8.as_slice());
        }

        // Bloom (8B, 4B, 2B) + ScanHashBloom: zero false negatives and exact agreement across ISAs.
        for &width in &[8usize, 4, 2] {
            let mut present = Vec::new();
            let mut hashes = Vec::new();
            for i in 0..64u64 {
                let v = (i + 1).wrapping_mul(1_000_003);
                let masked = match width {
                    8 => v,
                    4 => (v as u32) as u64,
                    2 => (v as u16) as u64,
                    _ => unreachable!(),
                };
                present.push(masked);
                hashes.push(hash_word(masked));
            }
            let blocks = build_bloom_blocks(&hashes, &allocator).unwrap();
            let block_mask = blocks.len() - 1;

            let mut data = Vec::with_capacity(len * width);
            let mut must_hit = Vec::new();
            let mut row_hashes = Vec::with_capacity(len);
            for i in 0..len {
                let v = if i % 7 == 0 {
                    present[i % present.len()]
                } else {
                    rng.random::<u64>()
                };
                let masked = match width {
                    8 => {
                        data.extend_from_slice(&v.to_le_bytes());
                        v
                    }
                    4 => {
                        let x = v as u32;
                        data.extend_from_slice(&x.to_le_bytes());
                        x as u64
                    }
                    2 => {
                        let x = v as u16;
                        data.extend_from_slice(&x.to_le_bytes());
                        x as u64
                    }
                    _ => unreachable!(),
                };
                if present.contains(&masked) {
                    must_hit.push((base_row + i) as u32);
                }
                row_hashes.push(hash_word(masked));
            }

            let mut first_result: Option<Vec<u32>> = None;
            for &tier in &tiers {
                let n = dispatch(
                    tier,
                    ScanBloom {
                        bytes: &data,
                        rows: len,
                        width,
                        base_row,
                        block_mask,
                        blocks: &blocks,
                        out: &mut out,
                    },
                );
                let got = out[..n].to_vec();
                for &m in &must_hit {
                    assert!(
                        got.contains(&m),
                        "Bloom false negative for width={width} row={m}"
                    );
                }
                if let Some(ref prev) = first_result {
                    assert_eq!(
                        prev, &got,
                        "Bloom mismatch across ISA tiers for width={width}"
                    );
                } else {
                    first_result = Some(got);
                }

                let nh = dispatch(
                    tier,
                    ScanHashBloom {
                        hashes: &row_hashes,
                        block_mask,
                        blocks: &blocks,
                        out: &mut out,
                    },
                );
                for &m in &must_hit {
                    let rel = m - base_row as u32;
                    assert!(
                        out[..nh].contains(&rel),
                        "ScanHashBloom false negative row={rel}"
                    );
                }
            }
        }
    }
}
