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
//! Rows that go to their partitions without a table: each run of rows with one key gets a group
//! of its own there. Whether another run has the same key shows when the partition merges.

use crate::allocator::{AcVec, QdbAllocator};
use crate::kernel::error::{KernelError, KernelResult};
use crate::kernel::expr::arena::Arena;
use crate::kernel::group::inputs::{GroupInput, Inputs, Runs, Target};
use crate::kernel::group::sample::Sample;
use crate::kernel::group::spec::{ArgRowSpec, GroupSpec};
use crate::kernel::group::swwc::SwwcBuffer;
use crate::kernel::key_columns::{is_pair, KeyForm, KeyReader, Keys, SymbolKeys};
use crate::kernel::key_runs::{RunKeys, Starts, Told};
use crate::kernel::lists::{Excess, Renew};
use crate::kernel::partition::{Partitioning, Spread};
use crate::kernel::row_store::{
    fill_rows, scatter_arg_columns, scatter_compact_pair_16, scatter_compact_pair_24,
    scatter_pair_0, scatter_pair_packed8, scatter_word32_0, scatter_word32_packed4,
    scatter_word64_0, scatter_word64_1x8, scatter_word64_2x8, scatter_word64_packed8, Field,
    PackedArg, MAX_STACK_COLUMNS,
};
use crate::kernel::simd::{Tier, CHUNK};
use std::ops::Range;

/// The runs of a batch, in memory for the next one.
pub(super) struct Apart {
    tier: Tier,
    /// They follow each other and have all rows.
    ranges: AcVec<Range<usize>>,
    /// The row of the group of each in its partition.
    groups: AcVec<u64>,
    /// Reusable L1 staging buffer (`<= CHUNK * 64` bytes) for generic SWWC row scatter.
    stage_buf: AcVec<u8>,
    /// Some of the runs, by their keys.
    pub sample: Sample,
}

impl Renew for Apart {
    fn renew(&mut self, excess: &mut Excess) {
        self.ranges.renew(excess);
        self.groups.renew(excess);
        self.stage_buf.renew(excess);
        self.sample.renew(excess);
    }
}

impl Apart {
    pub fn new(tier: Tier, allocator: &QdbAllocator) -> Self {
        Self {
            tier,
            ranges: AcVec::new_in(allocator.clone()),
            groups: AcVec::new_in(allocator.clone()),
            stage_buf: AcVec::new_in(allocator.clone()),
            sample: Sample::new(allocator),
        }
    }

    /// Adds a group without rows to `partitions` for each run of the `rows` rows of `keys`, and
    /// returns which of them takes which rows. The keys have their columns, and get their words
    /// here. Texts that do not last go to `texts`.
    ///
    /// # Safety
    /// As for [`Keys::store`].
    pub unsafe fn add(
        &mut self,
        spec: &GroupSpec,
        partitioning: Partitioning,
        keys: &mut KeyReader,
        rows: usize,
        partitions: &mut Spread,
        texts: &mut Arena,
    ) -> KernelResult<Target<'_>> {
        keys.fill_words(rows, SymbolKeys::Own, self.tier)?;
        // SAFETY: forwarded to the caller.
        unsafe { self.add_filled(spec, partitioning, keys, rows, partitions, texts) }
    }

    /// Returns whether this batch should be written as compact argument rows rather than
    /// run-collapsed state rows. Peeks chunk 0 (`<= 256` rows) so run-heavy sorted inputs stay
    /// on the run-collapsing state-row path while unique/high-cardinality inputs use arg rows.
    pub fn should_use_arg_rows(
        &self,
        spec: &GroupSpec,
        arg_row: &ArgRowSpec,
        keys: &KeyReader,
        rows: usize,
    ) -> bool {
        if rows == 0 {
            return true;
        }
        let count = CHUNK.min(rows);
        let Some(words) = keys.chunks().first() else {
            return false;
        };
        let mut starts = Starts::new();
        starts.find(self.tier, Told::Words(&words.0), count);
        starts.rows().len().saturating_mul(spec.row_size())
            >= count.saturating_mul(arg_row.row_size)
    }

    /// Returns whether chunk 0 (`<= 256` rows) has too many consecutive equal keys to skip run
    /// collapsing on 0-aggregate (`COUNT(DISTINCT)` / `DISTINCT`) `Pass::Skip` batches.
    pub fn is_run_heavy(&self, keys: &KeyReader, rows: usize) -> bool {
        if rows == 0 {
            return false;
        }
        let count = CHUNK.min(rows);
        let Some(words) = keys.chunks().first() else {
            return true;
        };
        let mut starts = Starts::new();
        starts.find(self.tier, Told::Words(&words.0), count);
        starts.rows().len() * 2 < count
    }

    /// Iterates `0..rows` in [`CHUNK`]-row batches, updates `self.sample`, places target row
    /// addresses in `partitions` (or in `self.stage_buf` when `swwc` is active), invokes `emit`
    /// to write each chunk's rows, and flushes staged rows through `swwc` when active.
    #[allow(clippy::too_many_arguments)]
    #[inline(always)]
    fn scatter_chunks(
        &mut self,
        hash_chunks: &[crate::kernel::simd::Words],
        rows: usize,
        row_size: usize,
        partitioning: Partitioning,
        partitions: &mut Spread,
        swwc: Option<&mut SwwcBuffer>,
        spilled_bytes: &mut usize,
        mut emit: impl FnMut(Tier, usize, usize, usize, &[u64; CHUNK], &[u64]) -> KernelResult<()>,
    ) -> KernelResult<()> {
        let mut targets = [0u64; CHUNK];
        if let Some(swwc) = swwc {
            let need = CHUNK.min(rows).saturating_mul(row_size);
            if self.stage_buf.len() < need {
                self.stage_buf.resize(need, 0)?;
            }
            let stage_ptr = self.stage_buf.as_mut_ptr();
            for first in (0..rows).step_by(CHUNK) {
                let count = CHUNK.min(rows - first);
                let chunk_idx = first / CHUNK;
                let hashes = hash_chunks
                    .get(chunk_idx)
                    .ok_or_else(|| KernelError::invalid("rows without their hashes"))?;
                self.sample.add_dedup_runs(self.tier, &hashes.0, count);
                let dsts = targets.get_mut(..count).unwrap_or_default();
                let mut addr = stage_ptr as u64;
                for dst in dsts.iter_mut() {
                    *dst = addr;
                    addr += row_size as u64;
                }
                emit(self.tier, first, count, chunk_idx, &hashes.0, dsts)?;
                // SAFETY: `stage_ptr` holds `count * row_size` initialized bytes written by `emit`.
                unsafe {
                    swwc.scatter_staged(
                        self.tier,
                        partitioning,
                        &hashes.0,
                        stage_ptr,
                        count,
                        partitions,
                        spilled_bytes,
                    )?;
                }
            }
            return Ok(());
        }
        for first in (0..rows).step_by(CHUNK) {
            let count = CHUNK.min(rows - first);
            let chunk_idx = first / CHUNK;
            let hashes = hash_chunks
                .get(chunk_idx)
                .ok_or_else(|| KernelError::invalid("rows without their hashes"))?;
            self.sample.add_dedup_runs(self.tier, &hashes.0, count);
            let dsts = targets.get_mut(..count).unwrap_or_default();
            partitions.place(partitioning, &hashes.0, row_size, dsts)?;
            emit(self.tier, first, count, chunk_idx, &hashes.0, dsts)?;
            *spilled_bytes = spilled_bytes.saturating_add(count * row_size);
        }
        Ok(())
    }

    /// Iterates `0..rows` in [`CHUNK`]-row batches, updating `self.sample` and passing hashes to
    /// `emit` directly (for fused SWWC scatter tasks that avoid a target-address array).
    #[inline(always)]
    fn scatter_chunks_swwc(
        &mut self,
        hash_chunks: &[crate::kernel::simd::Words],
        rows: usize,
        mut emit: impl FnMut(Tier, usize, usize, usize, &[u64; CHUNK]) -> KernelResult<()>,
    ) -> KernelResult<()> {
        for first in (0..rows).step_by(CHUNK) {
            let count = CHUNK.min(rows - first);
            let chunk_idx = first / CHUNK;
            let hashes = hash_chunks
                .get(chunk_idx)
                .ok_or_else(|| KernelError::invalid("rows without their hashes"))?;
            self.sample.add_dedup_runs(self.tier, &hashes.0, count);
            emit(self.tier, first, count, chunk_idx, &hashes.0)?;
        }
        Ok(())
    }

    /// Fast direct key-only scatter for 0-aggregate `Pass::Skip` batches (such as ClickBench Q05
    /// `COUNT(DISTINCT UserID)`), bypassing per-chunk run detection, range vectors, and `fill_rows`.
    ///
    /// Precondition: [`KeyReader::fill_words`] already ran for `rows`, and `spec.state_size == 0`.
    ///
    /// # Safety
    /// As for [`Keys::store`].
    #[allow(clippy::too_many_arguments)]
    pub unsafe fn add_keys_only(
        &mut self,
        spec: &GroupSpec,
        partitioning: Partitioning,
        keys: &mut KeyReader,
        rows: usize,
        partitions: &mut Spread,
        mut swwc: Option<&mut SwwcBuffer>,
        spilled_bytes: &mut usize,
        texts: &mut Arena,
    ) -> KernelResult<()> {
        debug_assert_eq!(spec.state_size, 0);
        if rows == 0 {
            return Ok(());
        }
        keys.hash(self.tier)?;
        let row_size = spec.row_size();
        let layout = &spec.key()?.layout;

        if keys.form() == KeyForm::Word64 && row_size == 8 {
            let word_chunks = keys.chunks();
            if let Some(swwc) = swwc.as_deref_mut() {
                return self.scatter_chunks_swwc(
                    keys.hash_chunks(),
                    rows,
                    |tier, _, count, chunk_idx, hashes| {
                        let words = word_chunks
                            .get(chunk_idx)
                            .ok_or_else(|| KernelError::invalid("rows without their keys"))?;
                        swwc.scatter_word64_0(
                            tier,
                            partitioning,
                            &hashes[..count],
                            &words.0[..count],
                            partitions,
                            spilled_bytes,
                        )
                    },
                );
            }
            return self.scatter_chunks(
                keys.hash_chunks(),
                rows,
                row_size,
                partitioning,
                partitions,
                None,
                spilled_bytes,
                |tier, _, count, chunk_idx, _, dsts| {
                    let words = word_chunks
                        .get(chunk_idx)
                        .ok_or_else(|| KernelError::invalid("rows without their keys"))?;
                    // SAFETY: `dsts` holds `count` writable 8-byte rows.
                    unsafe { scatter_word64_0(tier, &words.0[..count], dsts) };
                    Ok(())
                },
            );
        }
        if keys.form() == KeyForm::Word32 && row_size >= 8 {
            let word_chunks = keys.chunks();
            if row_size == 8 {
                if let Some(swwc) = swwc.as_deref_mut() {
                    return self.scatter_chunks_swwc(
                        keys.hash_chunks(),
                        rows,
                        |tier, _, count, chunk_idx, hashes| {
                            let words = word_chunks
                                .get(chunk_idx)
                                .ok_or_else(|| KernelError::invalid("rows without their keys"))?;
                            swwc.scatter_word32_0(
                                tier,
                                partitioning,
                                &hashes[..count],
                                &words.0[..count],
                                partitions,
                                spilled_bytes,
                            )
                        },
                    );
                }
            }
            return self.scatter_chunks(
                keys.hash_chunks(),
                rows,
                row_size,
                partitioning,
                partitions,
                swwc,
                spilled_bytes,
                |tier, _, count, chunk_idx, _, dsts| {
                    let words = word_chunks
                        .get(chunk_idx)
                        .ok_or_else(|| KernelError::invalid("rows without their keys"))?;
                    // SAFETY: `dsts` holds `count` writable rows of at least 8 bytes.
                    unsafe { scatter_word32_0(tier, &words.0[..count], dsts) };
                    Ok(())
                },
            );
        }
        if keys.form() == KeyForm::Hash && is_pair(layout) && row_size >= 32 {
            keys.read_pairs(layout, self.tier)?;
            let pairs = keys.pairs();
            if row_size == 32 {
                if let Some(swwc) = swwc.as_deref_mut() {
                    return self.scatter_chunks_swwc(
                        keys.hash_chunks(),
                        rows,
                        |tier, first, count, _, hashes| {
                            // SAFETY: `pairs` has `rows` entries and `args` is empty.
                            unsafe {
                                swwc.scatter_pair_32(
                                    tier,
                                    partitioning,
                                    &hashes[..count],
                                    &pairs[first..first + count],
                                    &[],
                                    partitions,
                                    spilled_bytes,
                                )
                            }
                        },
                    );
                }
            }
            return self.scatter_chunks(
                keys.hash_chunks(),
                rows,
                row_size,
                partitioning,
                partitions,
                swwc,
                spilled_bytes,
                |tier, first, count, _, hashes, dsts| {
                    // SAFETY: `dsts` holds `count` writable rows of at least 32 bytes.
                    unsafe {
                        scatter_pair_0(tier, &hashes[..count], &pairs[first..first + count], dsts);
                    }
                    Ok(())
                },
            );
        }

        self.scatter_chunks(
            keys.hash_chunks(),
            rows,
            row_size,
            partitioning,
            partitions,
            swwc,
            spilled_bytes,
            |_, first, count, _, _, dsts| {
                let at: [u32; CHUNK] = std::array::from_fn(|i| (first + i) as u32);
                // SAFETY: `dsts` holds `count` newly placed rows with room for keys.
                unsafe { keys.store(layout, &at[..count], dsts, Some(texts)) }
            },
        )
    }

    /// Places `rows` compact argument rows into `arg_partitions`, writes keys (preserving inline
    /// 12-byte short texts and arena copies for non-lasting long texts), and scatters deduplicated
    /// fixed-width argument and condition columns directly into each L1-hot 256-row chunk.
    ///
    /// Precondition: [`KeyReader::fill_words`] already ran for `rows`.
    ///
    /// # Safety
    /// As for [`Keys::store`] and [`Inputs::load_all_inputs`].
    #[allow(clippy::too_many_arguments)]
    pub unsafe fn add_arg_rows(
        &mut self,
        spec: &GroupSpec,
        arg_row: &ArgRowSpec,
        partitioning: Partitioning,
        keys: &mut KeyReader,
        inputs: &mut Inputs,
        input: &GroupInput,
        arg_partitions: &mut Spread,
        mut swwc: Option<&mut SwwcBuffer>,
        spilled_bytes: &mut usize,
        texts: &mut Arena,
    ) -> KernelResult<()> {
        let rows = input.rows;
        if rows == 0 {
            return Ok(());
        }
        keys.hash(self.tier)?;
        // SAFETY: forwarded to the caller.
        unsafe { inputs.load_all_inputs(spec, input) }?;
        let fields = &arg_row.fields[..];
        let row_size = arg_row.row_size;
        let layout = &spec.key()?.layout;

        // Fast fused Word32 paths: 0 args (8B) or packed narrow args in bytes `4..8` (8B, G-3).
        if keys.form() == KeyForm::Word32 && row_size == 8 {
            let word_chunks = keys.chunks();
            if fields.is_empty() {
                if let Some(swwc) = swwc.as_deref_mut() {
                    return self.scatter_chunks_swwc(
                        keys.hash_chunks(),
                        rows,
                        |tier, _, count, chunk_idx, hashes| {
                            let words = word_chunks
                                .get(chunk_idx)
                                .ok_or_else(|| KernelError::invalid("rows without their keys"))?;
                            swwc.scatter_word32_0(
                                tier,
                                partitioning,
                                &hashes[..count],
                                &words.0[..count],
                                arg_partitions,
                                spilled_bytes,
                            )
                        },
                    );
                }
                return self.scatter_chunks(
                    keys.hash_chunks(),
                    rows,
                    row_size,
                    partitioning,
                    arg_partitions,
                    None,
                    spilled_bytes,
                    |tier, _, count, chunk_idx, _, dsts| {
                        let words = word_chunks
                            .get(chunk_idx)
                            .ok_or_else(|| KernelError::invalid("rows without their keys"))?;
                        // SAFETY: `dsts` holds `count` writable 8-byte rows.
                        unsafe { scatter_word32_0(tier, &words.0[..count], dsts) };
                        Ok(())
                    },
                );
            }
            if (1..=4).contains(&fields.len()) {
                if let Some((packed, n_packed)) =
                    collect_packed_args(spec, inputs, fields, 4, 4, rows)?
                {
                    if let Some(swwc) = swwc.as_deref_mut() {
                        return self.scatter_chunks_swwc(
                            keys.hash_chunks(),
                            rows,
                            |tier, first, count, chunk_idx, hashes| {
                                let words = word_chunks.get(chunk_idx).ok_or_else(|| {
                                    KernelError::invalid("rows without their keys")
                                })?;
                                let mut chunk_args = packed;
                                for arg in chunk_args[..n_packed].iter_mut() {
                                    // SAFETY: `collect_packed_args` validated `rows * arg.width` bytes.
                                    arg.ptr = unsafe { arg.ptr.add(first * arg.width as usize) };
                                }
                                // SAFETY: `chunk_args` point to `count` readable elements each.
                                unsafe {
                                    swwc.scatter_word32_packed4(
                                        tier,
                                        partitioning,
                                        &hashes[..count],
                                        &words.0[..count],
                                        &chunk_args[..n_packed],
                                        arg_partitions,
                                        spilled_bytes,
                                    )
                                }
                            },
                        );
                    }
                    return self.scatter_chunks(
                        keys.hash_chunks(),
                        rows,
                        row_size,
                        partitioning,
                        arg_partitions,
                        None,
                        spilled_bytes,
                        |tier, first, count, chunk_idx, _, dsts| {
                            let words = word_chunks
                                .get(chunk_idx)
                                .ok_or_else(|| KernelError::invalid("rows without their keys"))?;
                            let mut chunk_args = packed;
                            for arg in chunk_args[..n_packed].iter_mut() {
                                // SAFETY: `collect_packed_args` validated `rows * arg.width` bytes.
                                arg.ptr = unsafe { arg.ptr.add(first * arg.width as usize) };
                            }
                            // SAFETY: `dsts` holds `count` writable 8-byte rows.
                            unsafe {
                                scatter_word32_packed4(
                                    tier,
                                    &words.0[..count],
                                    &chunk_args[..n_packed],
                                    dsts,
                                );
                            }
                            Ok(())
                        },
                    );
                }
            }
        }

        // Fast fused Word64 paths: write key + 0, 1, 2, or packed 8-byte arg columns in one store
        // per row without reloading the target address buffer.
        if keys.form() == KeyForm::Word64 && spec.key_size() == 8 {
            let word_chunks = keys.chunks();
            if fields.is_empty() && row_size == 8 {
                if let Some(swwc) = swwc.as_deref_mut() {
                    return self.scatter_chunks_swwc(
                        keys.hash_chunks(),
                        rows,
                        |tier, _, count, chunk_idx, hashes| {
                            let words = word_chunks
                                .get(chunk_idx)
                                .ok_or_else(|| KernelError::invalid("rows without their keys"))?;
                            swwc.scatter_word64_0(
                                tier,
                                partitioning,
                                &hashes[..count],
                                &words.0[..count],
                                arg_partitions,
                                spilled_bytes,
                            )
                        },
                    );
                }
                return self.scatter_chunks(
                    keys.hash_chunks(),
                    rows,
                    row_size,
                    partitioning,
                    arg_partitions,
                    None,
                    spilled_bytes,
                    |tier, _, count, chunk_idx, _, dsts| {
                        let words = word_chunks
                            .get(chunk_idx)
                            .ok_or_else(|| KernelError::invalid("rows without their keys"))?;
                        // SAFETY: `dsts` holds `count` writable 8-byte rows.
                        unsafe { scatter_word64_0(tier, &words.0[..count], dsts) };
                        Ok(())
                    },
                );
            }
            if fields.len() == 1 && fields[0].offset == 8 && fields[0].width == 8 && row_size == 16
            {
                if let Some(v0) = inputs.arg_vector(spec, 0) {
                    if !v0.is_scalar() && !v0.is_compact() {
                        let vals0: &[u64] = v0.values()?;
                        if vals0.len() >= rows {
                            if let Some(swwc) = swwc.as_deref_mut() {
                                return self.scatter_chunks_swwc(
                                    keys.hash_chunks(),
                                    rows,
                                    |tier, first, count, chunk_idx, hashes| {
                                        let words =
                                            word_chunks.get(chunk_idx).ok_or_else(|| {
                                                KernelError::invalid("rows without their keys")
                                            })?;
                                        swwc.scatter_word64_1x8(
                                            tier,
                                            partitioning,
                                            &hashes[..count],
                                            &words.0[..count],
                                            &vals0[first..first + count],
                                            arg_partitions,
                                            spilled_bytes,
                                        )
                                    },
                                );
                            }
                            return self.scatter_chunks(
                                keys.hash_chunks(),
                                rows,
                                row_size,
                                partitioning,
                                arg_partitions,
                                None,
                                spilled_bytes,
                                |tier, first, count, chunk_idx, _, dsts| {
                                    let words = word_chunks.get(chunk_idx).ok_or_else(|| {
                                        KernelError::invalid("rows without their keys")
                                    })?;
                                    // SAFETY: `dsts` holds `count` writable 16-byte rows.
                                    unsafe {
                                        scatter_word64_1x8(
                                            tier,
                                            &words.0[..count],
                                            &vals0[first..first + count],
                                            dsts,
                                        );
                                    }
                                    Ok(())
                                },
                            );
                        }
                    }
                }
            }
            if row_size == 16 && (1..=4).contains(&fields.len()) {
                if let Some((packed, n_packed)) =
                    collect_packed8_args(spec, inputs, fields, 8, rows)?
                {
                    if let Some(swwc) = swwc.as_deref_mut() {
                        return self.scatter_chunks_swwc(
                            keys.hash_chunks(),
                            rows,
                            |tier, first, count, chunk_idx, hashes| {
                                let words = word_chunks.get(chunk_idx).ok_or_else(|| {
                                    KernelError::invalid("rows without their keys")
                                })?;
                                let mut chunk_args = packed;
                                for arg in chunk_args[..n_packed].iter_mut() {
                                    // SAFETY: `collect_packed8_args` validated `rows * arg.width` bytes.
                                    arg.ptr = unsafe { arg.ptr.add(first * arg.width as usize) };
                                }
                                // SAFETY: `chunk_args` point to `count` readable elements each.
                                unsafe {
                                    swwc.scatter_word64_packed8(
                                        tier,
                                        partitioning,
                                        &hashes[..count],
                                        &words.0[..count],
                                        &chunk_args[..n_packed],
                                        arg_partitions,
                                        spilled_bytes,
                                    )
                                }
                            },
                        );
                    }
                    return self.scatter_chunks(
                        keys.hash_chunks(),
                        rows,
                        row_size,
                        partitioning,
                        arg_partitions,
                        None,
                        spilled_bytes,
                        |tier, first, count, chunk_idx, _, dsts| {
                            let words = word_chunks
                                .get(chunk_idx)
                                .ok_or_else(|| KernelError::invalid("rows without their keys"))?;
                            let mut chunk_args = packed;
                            for arg in chunk_args[..n_packed].iter_mut() {
                                // SAFETY: `collect_packed8_args` validated `rows * arg.width` bytes.
                                arg.ptr = unsafe { arg.ptr.add(first * arg.width as usize) };
                            }
                            // SAFETY: `dsts` holds `count` writable 16-byte rows.
                            unsafe {
                                scatter_word64_packed8(
                                    tier,
                                    &words.0[..count],
                                    &chunk_args[..n_packed],
                                    dsts,
                                );
                            }
                            Ok(())
                        },
                    );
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
                            return self.scatter_chunks(
                                keys.hash_chunks(),
                                rows,
                                row_size,
                                partitioning,
                                arg_partitions,
                                None,
                                spilled_bytes,
                                |tier, first, count, chunk_idx, _, dsts| {
                                    let words = word_chunks.get(chunk_idx).ok_or_else(|| {
                                        KernelError::invalid("rows without their keys")
                                    })?;
                                    // SAFETY: `dsts` holds `count` writable 24-byte rows.
                                    unsafe {
                                        scatter_word64_2x8(
                                            tier,
                                            &words.0[..count],
                                            &vals0[first..first + count],
                                            &vals1[first..first + count],
                                            dsts,
                                        );
                                    }
                                    Ok(())
                                },
                            );
                        }
                    }
                }
            }
        }

        // G-3 hashless compact pair paths (`KeyForm::Hash` with `is_pair(layout)`): omit the 8B
        // stored hash and write `[pair0, pair1 | args]` starting at offset 0 (16B or 24B rows).
        if arg_row.is_hashless_pair {
            keys.read_pairs(layout, self.tier)?;
            let pairs = keys.pairs();
            if row_size == 16 && fields.is_empty() {
                if let Some(swwc) = swwc.as_deref_mut() {
                    return self.scatter_chunks_swwc(
                        keys.hash_chunks(),
                        rows,
                        |tier, first, count, _, hashes| {
                            // SAFETY: `pairs` has `rows` entries and `args` is empty.
                            unsafe {
                                swwc.scatter_compact_pair_16(
                                    tier,
                                    partitioning,
                                    &hashes[..count],
                                    &pairs[first..first + count],
                                    &[],
                                    arg_partitions,
                                    spilled_bytes,
                                )
                            }
                        },
                    );
                }
                return self.scatter_chunks(
                    keys.hash_chunks(),
                    rows,
                    row_size,
                    partitioning,
                    arg_partitions,
                    None,
                    spilled_bytes,
                    |tier, first, count, _, _, dsts| {
                        // SAFETY: `dsts` holds `count` writable 16-byte rows.
                        unsafe {
                            scatter_compact_pair_16(tier, &pairs[first..first + count], &[], dsts);
                        }
                        Ok(())
                    },
                );
            }
            if row_size == 16 && (1..=4).contains(&fields.len()) {
                if let Some((packed, n_packed)) =
                    collect_packed8_args(spec, inputs, fields, 8, rows)?
                {
                    if let Some(swwc) = swwc.as_deref_mut() {
                        return self.scatter_chunks_swwc(
                            keys.hash_chunks(),
                            rows,
                            |tier, first, count, _, hashes| {
                                let mut chunk_args = packed;
                                for arg in chunk_args[..n_packed].iter_mut() {
                                    // SAFETY: `collect_packed8_args` validated `rows * arg.width` bytes.
                                    arg.ptr = unsafe { arg.ptr.add(first * arg.width as usize) };
                                }
                                // SAFETY: `pairs` and `chunk_args` have `count` readable entries.
                                unsafe {
                                    swwc.scatter_compact_pair_16(
                                        tier,
                                        partitioning,
                                        &hashes[..count],
                                        &pairs[first..first + count],
                                        &chunk_args[..n_packed],
                                        arg_partitions,
                                        spilled_bytes,
                                    )
                                }
                            },
                        );
                    }
                    return self.scatter_chunks(
                        keys.hash_chunks(),
                        rows,
                        row_size,
                        partitioning,
                        arg_partitions,
                        None,
                        spilled_bytes,
                        |tier, first, count, _, _, dsts| {
                            let mut chunk_args = packed;
                            for arg in chunk_args[..n_packed].iter_mut() {
                                // SAFETY: `collect_packed8_args` validated `rows * arg.width` bytes.
                                arg.ptr = unsafe { arg.ptr.add(first * arg.width as usize) };
                            }
                            // SAFETY: `dsts` holds `count` writable 16-byte rows.
                            unsafe {
                                scatter_compact_pair_16(
                                    tier,
                                    &pairs[first..first + count],
                                    &chunk_args[..n_packed],
                                    dsts,
                                );
                            }
                            Ok(())
                        },
                    );
                }
            }
            if row_size == 24 && (1..=4).contains(&fields.len()) {
                if let Some((packed, n_packed)) =
                    collect_packed8_args(spec, inputs, fields, 16, rows)?
                {
                    return self.scatter_chunks(
                        keys.hash_chunks(),
                        rows,
                        row_size,
                        partitioning,
                        arg_partitions,
                        None,
                        spilled_bytes,
                        |tier, first, count, _, _, dsts| {
                            let mut chunk_args = packed;
                            for arg in chunk_args[..n_packed].iter_mut() {
                                // SAFETY: `collect_packed8_args` validated `rows * arg.width` bytes.
                                arg.ptr = unsafe { arg.ptr.add(first * arg.width as usize) };
                            }
                            // SAFETY: `dsts` holds `count` writable 24-byte rows.
                            unsafe {
                                scatter_compact_pair_24(
                                    tier,
                                    &pairs[first..first + count],
                                    &chunk_args[..n_packed],
                                    dsts,
                                );
                            }
                            Ok(())
                        },
                    );
                }
            }
            // General fallback for any hashless compact pair arg row (scalar args, wide args,
            // > 4 args, or args spanning both `key_end..16` and `16..row_size`): write the
            // canonical zero-padded 16-byte pair to offset `0..16`, then scatter arg columns.
            return self.scatter_chunks(
                keys.hash_chunks(),
                rows,
                row_size,
                partitioning,
                arg_partitions,
                swwc,
                spilled_bytes,
                |tier, first, count, _, _, dsts| {
                    // SAFETY: `dsts` holds `count` writable rows of at least 16 bytes.
                    unsafe {
                        scatter_compact_pair_16(tier, &pairs[first..first + count], &[], dsts);
                    }
                    scatter_arg_fields(tier, spec, inputs, fields, first, row_size, dsts)
                },
            );
        }

        // Fast fused hashed Pair key paths (kept for any non-hashless pair layout).
        if keys.form() == KeyForm::Hash && is_pair(layout) && row_size >= 32 {
            if fields.is_empty() {
                keys.read_pairs(layout, self.tier)?;
                let pairs = keys.pairs();
                return self.scatter_chunks(
                    keys.hash_chunks(),
                    rows,
                    row_size,
                    partitioning,
                    arg_partitions,
                    swwc,
                    spilled_bytes,
                    |tier, first, count, _, hashes, dsts| {
                        // SAFETY: `dsts` holds `count` writable rows of at least 32 bytes.
                        unsafe {
                            scatter_pair_0(
                                tier,
                                &hashes[..count],
                                &pairs[first..first + count],
                                dsts,
                            );
                        }
                        Ok(())
                    },
                );
            }
            if row_size == 32 && (1..=4).contains(&fields.len()) {
                if let Some((packed, n_packed)) =
                    collect_packed8_args(spec, inputs, fields, 24, rows)?
                {
                    keys.read_pairs(layout, self.tier)?;
                    let pairs = keys.pairs();
                    if let Some(swwc) = swwc.as_deref_mut() {
                        return self.scatter_chunks_swwc(
                            keys.hash_chunks(),
                            rows,
                            |tier, first, count, _, hashes| {
                                let mut chunk_args = packed;
                                for arg in chunk_args[..n_packed].iter_mut() {
                                    // SAFETY: `collect_packed8_args` validated `rows * arg.width` bytes.
                                    arg.ptr = unsafe { arg.ptr.add(first * arg.width as usize) };
                                }
                                // SAFETY: `pairs` and `chunk_args` have `count` readable entries.
                                unsafe {
                                    swwc.scatter_pair_32(
                                        tier,
                                        partitioning,
                                        &hashes[..count],
                                        &pairs[first..first + count],
                                        &chunk_args[..n_packed],
                                        arg_partitions,
                                        spilled_bytes,
                                    )
                                }
                            },
                        );
                    }
                    return self.scatter_chunks(
                        keys.hash_chunks(),
                        rows,
                        row_size,
                        partitioning,
                        arg_partitions,
                        None,
                        spilled_bytes,
                        |tier, first, count, _, hashes, dsts| {
                            let mut chunk_args = packed;
                            for arg in chunk_args[..n_packed].iter_mut() {
                                // SAFETY: `collect_packed8_args` validated `rows * arg.width` bytes.
                                arg.ptr = unsafe { arg.ptr.add(first * arg.width as usize) };
                            }
                            // SAFETY: `dsts` holds `count` writable 32-byte rows.
                            unsafe {
                                scatter_pair_packed8(
                                    tier,
                                    &hashes[..count],
                                    &pairs[first..first + count],
                                    &chunk_args[..n_packed],
                                    dsts,
                                );
                            }
                            Ok(())
                        },
                    );
                }
            }
        }

        self.scatter_chunks(
            keys.hash_chunks(),
            rows,
            row_size,
            partitioning,
            arg_partitions,
            swwc,
            spilled_bytes,
            |tier, first, count, _, _, dsts| {
                let at: [u32; CHUNK] = std::array::from_fn(|i| (first + i) as u32);
                // SAFETY: `dsts` holds `count` newly placed rows with room for keys and args.
                unsafe { keys.store(layout, &at[..count], dsts, Some(texts)) }?;
                scatter_arg_fields(tier, spec, inputs, fields, first, row_size, dsts)
            },
        )
    }

    /// As [`Apart::add`], when [`KeyReader::fill_words`] already ran for `rows`.
    ///
    /// # Safety
    /// As for [`Keys::store`].
    pub unsafe fn add_filled(
        &mut self,
        spec: &GroupSpec,
        partitioning: Partitioning,
        keys: &KeyReader,
        rows: usize,
        partitions: &mut Spread,
        texts: &mut Arena,
    ) -> KernelResult<Target<'_>> {
        self.ranges.clear();
        self.groups.clear();
        let has_hashes = keys.form() == KeyForm::Hash;
        let (mut starts, mut runs) = (Starts::new(), RunKeys::new());
        let mut making = Making {
            tier: self.tier,
            spec,
            partitioning,
            keys,
            partitions,
            texts,
        };
        for first in (0..rows).step_by(CHUNK) {
            let count = CHUNK.min(rows - first);
            let words = keys.chunks().get(first / CHUNK);
            let words = words.ok_or_else(|| KernelError::invalid("rows without their keys"))?;
            starts.find(self.tier, Told::Words(&words.0), count);
            runs.take(self.tier, &words.0, None, !has_hashes, &starts);
            let hashes = if has_hashes {
                runs.words()
            } else {
                runs.hashes()
            };
            self.sample.add(self.tier, hashes, starts.rows().len());
            let mut groups = [0; CHUNK];
            let groups = groups.get_mut(..starts.rows().len()).unwrap_or_default();
            // SAFETY: forwarded to the caller, in the whole loop.
            unsafe { making.groups(first, starts.rows(), hashes, groups) }?;
            let has_repeats = groups.len() < count;
            if has_hashes && has_repeats && !unsafe { making.has_keys(first, &starts, groups) }? {
                // two keys with one hash, which is rare: each row gets a group of its own
                let mut is_start = [false; CHUNK];
                starts
                    .rows()
                    .iter()
                    .for_each(|&row| is_start[row as usize % CHUNK] = true);
                let is_other = |&row: &u32| !is_start[row as usize % CHUNK];
                let (mut others, mut hashes) = ([0; CHUNK], [0; CHUNK]);
                let mut len = 0;
                for row in (0..count as u32).filter(is_other) {
                    (others[len], hashes[len]) = (row, words.0[row as usize % CHUNK]);
                    len += 1;
                }
                let others = others.get(..len).unwrap_or_default();
                let mut own = [0; CHUNK];
                let own = own.get_mut(..len).unwrap_or_default();
                unsafe { making.groups(first, others, &hashes, own) }?;
                let (mut groups, mut own) = (groups.iter(), own.iter());
                let next = |&is_start: &bool| if is_start { groups.next() } else { own.next() };
                let by_row = is_start.iter().take(count).filter_map(next);
                self.groups.extend(by_row.copied())?;
                self.ranges
                    .extend((first..first + count).map(|row| row..row + 1))?;
                continue;
            }
            self.groups.extend_from_slice(groups)?;
            let ranges = starts.ranges();
            self.ranges
                .extend(ranges.map(|(start, end)| first + start..first + end))?;
        }
        let (ranges, groups, offset) = (&self.ranges, &self.groups, spec.key_size());
        Ok(if groups.len() == rows {
            Target::Each { rows: groups, offset }
        } else {
            Target::Runs(Runs { ranges, states: groups, offset })
        })
    }
}

/// Scatters all argument and condition fields of one chunk into `dsts`.
fn scatter_arg_fields(
    tier: Tier,
    spec: &GroupSpec,
    inputs: &Inputs,
    fields: &[Field],
    first: usize,
    row_size: usize,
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
                .ok_or_else(|| KernelError::invalid("missing arg vector for scatter"))?;
            vecs[i].write(vector);
        }
        // SAFETY: `0..f_slice.len()` were initialized above and `dsts` has room for `fields`.
        unsafe {
            let vecs_init = std::slice::from_raw_parts(
                vecs.as_ptr().cast::<&crate::kernel::expr::vector::Vector>(),
                f_slice.len(),
            );
            scatter_arg_columns(tier, f_slice, vecs_init, first, row_size, dsts)?;
        }
    }
    Ok(())
}

/// Collects 1..=4 dense, non-scalar, non-compact fixed-width arg columns that fit strictly within
/// the 8-byte payload word `[base_offset..base_offset + 8)`, ordered widest-first so common pairs
/// like `(2B, 1B)` match specialized zero-branch scatter loops.
pub(super) fn collect_packed8_args(
    spec: &GroupSpec,
    inputs: &Inputs,
    fields: &[Field],
    base_offset: usize,
    rows: usize,
) -> KernelResult<Option<([PackedArg; 4], usize)>> {
    collect_packed_args(spec, inputs, fields, base_offset, 8, rows)
}

/// Collects 1..=4 dense, non-scalar, non-compact fixed-width arg columns that fit strictly within
/// `[base_offset..base_offset + span_bytes)`, ordered widest-first.
pub(super) fn collect_packed_args(
    spec: &GroupSpec,
    inputs: &Inputs,
    fields: &[Field],
    base_offset: usize,
    span_bytes: usize,
    rows: usize,
) -> KernelResult<Option<([PackedArg; 4], usize)>> {
    if fields.is_empty() || fields.len() > 4 {
        return Ok(None);
    }
    let mut out = [PackedArg { ptr: std::ptr::null(), width: 0, shift: 0 }; 4];
    for (slot, field) in fields.iter().enumerate() {
        if !matches!(field.width, 1 | 2 | 4 | 8)
            || field.offset < base_offset
            || field.offset + field.width > base_offset + span_bytes
        {
            return Ok(None);
        }
        let Some(v) = inputs.arg_vector(spec, slot) else {
            return Ok(None);
        };
        if v.is_scalar() || v.is_compact() {
            return Ok(None);
        }
        let (ptr, len) = match field.width {
            1 => {
                let s: &[u8] = v.values()?;
                (s.as_ptr(), s.len())
            }
            2 => {
                let s: &[u16] = v.values()?;
                (s.as_ptr().cast::<u8>(), s.len())
            }
            4 => {
                let s: &[u32] = v.values()?;
                (s.as_ptr().cast::<u8>(), s.len())
            }
            8 => {
                let s: &[u64] = v.values()?;
                (s.as_ptr().cast::<u8>(), s.len())
            }
            _ => return Ok(None),
        };
        if len < rows {
            return Ok(None);
        }
        out[slot] = PackedArg {
            ptr,
            width: field.width as u8,
            shift: ((field.offset - base_offset) * 8) as u8,
        };
    }
    let n = fields.len();
    // Sort widest-first so `(2B, 1B)`, `(4B, 2B)`, etc. hit specialized zero-branch arms.
    out[..n].sort_unstable_by(|a, b| b.width.cmp(&a.width).then(a.shift.cmp(&b.shift)));
    Ok(Some((out, n)))
}

/// What the groups of a batch are made of, and where they go.
struct Making<'a> {
    tier: Tier,
    spec: &'a GroupSpec,
    partitioning: Partitioning,
    keys: &'a KeyReader,
    partitions: &'a mut Spread,
    texts: &'a mut Arena,
}

impl Making<'_> {
    /// Makes a group without rows for each of `rows`, rows of the chunk that begins at `first`
    /// with `hashes`, and writes where it is to `groups`.
    ///
    /// # Safety
    /// As for [`Keys::store`].
    unsafe fn groups(
        &mut self,
        first: usize,
        rows: &[u32],
        hashes: &[u64; CHUNK],
        groups: &mut [u64],
    ) -> KernelResult<()> {
        let Self { spec, partitioning, keys, partitions, texts, .. } = self;
        let layout = &spec.key()?.layout;
        partitions.place(*partitioning, hashes, spec.row_size(), groups)?;
        let mut at = [0; CHUNK];
        for (at, row) in at.iter_mut().zip(rows) {
            *at = first as u32 + row;
        }
        let at = at.get(..rows.len()).unwrap_or_default();
        let (offset, empty) = (spec.key_size() as u64, spec.empty.as_ptr() as u64);
        // SAFETY: the groups are new rows of the partitions, with room for the key and behind it
        // the states. The rest is forwarded to the caller.
        unsafe {
            keys.store(layout, at, groups, Some(texts))?;
            let states = groups.iter().map(|&group| group + offset);
            fill_rows(empty, states, spec.state_size);
        }
        Ok(())
    }

    /// Whether every row of the chunk that begins at `first` has the key that the group of its
    /// run has in `groups`, and not another one with the same hash.
    ///
    /// # Safety
    /// As for [`Keys::compare`].
    unsafe fn has_keys(&self, first: usize, starts: &Starts, groups: &[u64]) -> KernelResult<bool> {
        let layout = &self.spec.key()?.layout;
        let rows: [u32; CHUNK] = std::array::from_fn(|row| (first + row) as u32);
        let (mut own, mut is_equal) = ([0; CHUNK], [true; CHUNK]);
        let count = starts.count();
        let own = own.get_mut(..count).unwrap_or_default();
        starts.spread(groups, own);
        let rows = rows.get(..count).unwrap_or_default();
        let is_equal = is_equal.get_mut(..count).unwrap_or_default();
        // SAFETY: forwarded to the caller.
        unsafe { self.keys.compare(layout, self.tier, rows, own, is_equal) }?;
        Ok(is_equal.iter().all(|&is_equal| is_equal))
    }
}
