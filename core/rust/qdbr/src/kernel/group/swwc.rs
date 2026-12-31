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

//! Software Write-Combining (SWWC) buffer with adaptive non-temporal cache-line flushes
//! for high-cardinality hash GROUP BY partition scatter (Adaptive G-4 Guards 3 & 4).
//!
//! Each partition owns one 64-byte cache line in a contiguous 64-byte-aligned buffer
//! (`part_count * 64` bytes: 64 KiB for 1,024 parts, 128 KiB for 2,048 parts). Rows of
//! power-of-2 stride `{8, 16, 32}` accumulate in their partition's cache line until full
//! (`64 / stride` rows), then flush as a single aligned 64-byte burst into the destination
//! [`Spread`] partition (and `64`-byte rows stream directly without allocating a line buffer):
//!
//! - **Guard 4 (Adaptive NT Store)**: While a driver's total `spilled_bytes < 8 MiB`, full
//!   lines flush with normal cached aligned 64-byte vector stores so medium outputs stay hot
//!   in last-level cache for immediate merge (zero LLC eviction seesaw). Once
//!   `spilled_bytes >= 8 MiB`, platforms with 64-byte cache lines flush full lines with
//!   non-temporal streaming stores (`Simd::stream_line_64`) to bypass cache allocation and avoid
//!   read-for-ownership traffic, followed by a single `Simd::stream_fence()` in
//!   [`SwwcBuffer::flush_all`]. On 128-byte cache-line Apple Silicon (`macos/aarch64`), 64-byte
//!   flushes stay cached so single 64-byte writes never cause half-line RFO thrashing.

use crate::allocator::{AcVec, QdbAllocator};
use crate::kernel::error::{KernelError, KernelResult};
use crate::kernel::partition::{Partitioning, Spread};
use crate::kernel::row_store::{Block, PackedArg};
use crate::kernel::simd::{dispatch, Simd, SimdTask, Tier};
use std::ptr;
use std::simd::u8x64;

/// Per-driver spilled-byte threshold (`8 MiB`) at which SWWC switches from cached 64-byte stores
/// to non-temporal streaming stores on 64-byte-cache-line platforms.
pub(super) const NT_STORE_THRESHOLD_BYTES: usize = 8 << 20;

/// Cache-line width in bytes.
const LINE_BYTES: usize = 64;

/// Whether a single 64-byte write covers a full hardware cache line on this target.
/// Apple Silicon (`macos/aarch64`) has 128-byte cache lines, so 64-byte non-temporal `stnp`
/// flushes would write half lines; keep 64-byte flushes cached there while Linux ARM64 and
/// x86-64 (64-byte lines) emit full-line non-temporal streaming stores.
pub(super) const HAS_FULL_LINE_64_NT: bool =
    !cfg!(all(target_arch = "aarch64", target_os = "macos"));

/// Writes a 64-byte cache line using normal cached vector moves (zero libc `memcpy` call).
///
/// # Safety
/// `src` holds 64 readable bytes and `dst` holds 64 writable bytes disjoint from `src`.
#[inline(always)]
unsafe fn copy_line_64_cached(dst: *mut u8, src: *const u8) {
    // SAFETY: forwarded to the caller.
    unsafe {
        let v = (src as *const u8x64).read_unaligned();
        (dst as *mut u8x64).write_unaligned(v);
    }
}

/// Loads one dense little-endian fixed-width argument (`W in {1, 2, 4, 8}`) zero-extended to `u64`.
///
/// # Safety
/// `ptr` has at least `(i + 1) * W` readable bytes.
#[inline(always)]
unsafe fn load_arg<const W: usize>(ptr: *const u8, i: usize) -> u64 {
    // SAFETY: forwarded to the caller.
    unsafe {
        match W {
            1 => *ptr.add(i) as u64,
            2 => (ptr.cast::<u16>().add(i)).read_unaligned() as u64,
            4 => (ptr.cast::<u32>().add(i)).read_unaligned() as u64,
            _ => (ptr.cast::<u64>().add(i)).read_unaligned(),
        }
    }
}

/// Runtime-width packed argument load, shifted to its destination bit position.
///
/// # Safety
/// `arg.ptr` has at least `(i + 1) * arg.width` readable bytes.
#[inline(always)]
unsafe fn load_arg_any(arg: PackedArg, i: usize) -> u64 {
    // SAFETY: forwarded to the caller.
    let raw = unsafe {
        match arg.width {
            1 => *arg.ptr.add(i) as u64,
            2 => (arg.ptr.cast::<u16>().add(i)).read_unaligned() as u64,
            4 => (arg.ptr.cast::<u32>().add(i)).read_unaligned() as u64,
            _ => (arg.ptr.cast::<u64>().add(i)).read_unaligned(),
        }
    };
    raw << arg.shift
}

/// Contiguous 64-byte-aligned software write-combining buffer for one driver's [`Spread`].
pub(super) struct SwwcBuffer {
    /// `part_count * 64` bytes when `stride < 64`, or empty when `stride == 64`.
    lines: Block,
    /// Per-partition buffered row count in `0..rows_per_line` (`empty` when `stride == 64`).
    counts: AcVec<u8>,
    /// Partition count (`1 << partitioning.bits`).
    part_count: usize,
    /// Row stride in bytes (`8`, `16`, `32`, or `64`).
    stride: usize,
    /// Total rows currently buffered across all partitions (not yet flushed to [`Spread`]).
    pending_rows: usize,
    /// Whether at least one non-temporal streaming store executed since the last fence.
    has_nt_stores: bool,
    /// Whether at least one full-line flush occurred with `spilled_bytes >= NT_STORE_THRESHOLD_BYTES`.
    #[cfg(test)]
    has_crossed_nt_threshold: bool,
}

// SAFETY: `SwwcBuffer` owns `lines` and `counts` exclusively on one driver.
unsafe impl Send for SwwcBuffer {}

impl SwwcBuffer {
    /// Returns whether `stride` is supported by SWWC (`{8, 16, 32, 64}` bytes).
    #[inline(always)]
    pub fn supports_stride(stride: usize) -> bool {
        matches!(stride, 8 | 16 | 32 | 64)
    }

    /// Attempts to allocate an SWWC buffer for `partitioning` and `stride`.
    ///
    /// Returns `Ok(None)` without failing when `stride` is unsupported or when query memory
    /// headroom is too tight for the optional write-combining buffer (gracefully falling back to
    /// direct [`Spread::place`]).
    pub fn try_new(
        partitioning: Partitioning,
        stride: usize,
        allocator: &QdbAllocator,
    ) -> KernelResult<Option<Self>> {
        if !Self::supports_stride(stride) || partitioning.bits == 0 {
            return Ok(None);
        }
        let part_count = partitioning.count();
        if stride == LINE_BYTES {
            return Ok(Some(Self {
                lines: Block::empty(allocator),
                counts: AcVec::new_in(allocator.clone()),
                part_count,
                stride,
                pending_rows: 0,
                has_nt_stores: false,
                #[cfg(test)]
                has_crossed_nt_threshold: false,
            }));
        }
        let line_bytes = part_count.saturating_mul(LINE_BYTES);
        let needed = line_bytes.saturating_add(part_count).saturating_add(4_096);
        if !allocator.has_room(needed) {
            return Ok(None);
        }
        let lines = match Block::new(line_bytes, allocator) {
            Ok(block) => block,
            Err(err) if err.is_out_of_memory() => return Ok(None),
            Err(err) => return Err(err),
        };
        let mut counts = AcVec::new_in(allocator.clone());
        match counts.resize(part_count, 0u8).map_err(KernelError::from) {
            Ok(()) => {}
            Err(err) if err.is_out_of_memory() => return Ok(None),
            Err(err) => return Err(err),
        }
        Ok(Some(Self {
            lines,
            counts,
            part_count,
            stride,
            pending_rows: 0,
            has_nt_stores: false,
            #[cfg(test)]
            has_crossed_nt_threshold: false,
        }))
    }

    #[inline(always)]
    pub fn pending_rows(&self) -> usize {
        self.pending_rows
    }

    #[inline(always)]
    pub fn stride(&self) -> usize {
        self.stride
    }

    #[inline(always)]
    pub fn part_count(&self) -> usize {
        self.part_count
    }

    /// Returns whether any non-temporal stores were issued since the last [`Self::flush_all`].
    #[cfg(test)]
    pub fn has_nt_stores(&self) -> bool {
        self.has_nt_stores
    }

    /// Returns whether any full-line flush crossed [`NT_STORE_THRESHOLD_BYTES`] since the last
    /// [`Self::flush_all`].
    #[cfg(test)]
    pub fn has_crossed_nt_threshold(&self) -> bool {
        self.has_crossed_nt_threshold
    }

    /// Scatters `rows` contiguous pre-packed rows of `self.stride` bytes starting at `src`
    /// through SWWC into `spread`.
    ///
    /// # Safety
    /// `src` holds `rows * self.stride` readable bytes disjoint from `self` and `spread`,
    /// and `hashes.len() >= rows`.
    #[allow(clippy::too_many_arguments)]
    pub unsafe fn scatter_staged(
        &mut self,
        tier: Tier,
        partitioning: Partitioning,
        hashes: &[u64],
        src: *const u8,
        rows: usize,
        spread: &mut Spread,
        spilled_bytes: &mut usize,
    ) -> KernelResult<()> {
        if rows == 0 {
            return Ok(());
        }
        if hashes.len() < rows
            || partitioning.count() != self.part_count
            || spread.part_count() < self.part_count
        {
            return Err(KernelError::invalid("swwc scatter bounds mismatch"));
        }
        let hashes = &hashes[..rows];
        match self.stride {
            8 => self.run_emitter(
                tier,
                partitioning,
                hashes,
                StagedEmitter::<u64, 8> { src: src as *const u64 },
                spread,
                spilled_bytes,
            ),
            16 => self.run_emitter(
                tier,
                partitioning,
                hashes,
                StagedEmitter::<[u64; 2], 4> { src: src as *const [u64; 2] },
                spread,
                spilled_bytes,
            ),
            32 => self.run_emitter(
                tier,
                partitioning,
                hashes,
                StagedEmitter::<[u64; 4], 2> { src: src as *const [u64; 4] },
                spread,
                spilled_bytes,
            ),
            64 => {
                let is_above_threshold = *spilled_bytes >= NT_STORE_THRESHOLD_BYTES;
                let is_nt = HAS_FULL_LINE_64_NT && is_above_threshold;
                if is_nt {
                    dispatch(
                        tier,
                        ScatterStaged64Task::<true> {
                            swwc: self,
                            partitioning,
                            hashes,
                            src,
                            spread,
                            spilled_bytes,
                            is_above_threshold,
                        },
                    )
                } else {
                    dispatch(
                        tier,
                        ScatterStaged64Task::<false> {
                            swwc: self,
                            partitioning,
                            hashes,
                            src,
                            spread,
                            spilled_bytes,
                            is_above_threshold,
                        },
                    )
                }
            }
            _ => Err(KernelError::invalid("unsupported swwc stride")),
        }
    }

    /// Fused scatter for 8-byte `Word64` rows directly into SWWC.
    pub fn scatter_word64_0(
        &mut self,
        tier: Tier,
        partitioning: Partitioning,
        hashes: &[u64],
        words: &[u64],
        spread: &mut Spread,
        spilled_bytes: &mut usize,
    ) -> KernelResult<()> {
        debug_assert_eq!(self.stride, 8);
        let n = hashes.len().min(words.len());
        if n == 0 {
            return Ok(());
        }
        if spread.part_count() < self.part_count {
            return Err(KernelError::invalid("swwc scatter bounds mismatch"));
        }
        self.run_emitter(
            tier,
            partitioning,
            &hashes[..n],
            Word64ZeroEmitter { words: &words[..n] },
            spread,
            spilled_bytes,
        )
    }

    /// Fused scatter for 8-byte `Word32` rows (zero-padded upper 4 bytes) directly into SWWC.
    pub fn scatter_word32_0(
        &mut self,
        tier: Tier,
        partitioning: Partitioning,
        hashes: &[u64],
        words: &[u64],
        spread: &mut Spread,
        spilled_bytes: &mut usize,
    ) -> KernelResult<()> {
        debug_assert_eq!(self.stride, 8);
        let n = hashes.len().min(words.len());
        if n == 0 {
            return Ok(());
        }
        if spread.part_count() < self.part_count {
            return Err(KernelError::invalid("swwc scatter bounds mismatch"));
        }
        self.run_emitter(
            tier,
            partitioning,
            &hashes[..n],
            Word32ZeroEmitter { words: &words[..n] },
            spread,
            spilled_bytes,
        )
    }

    /// Fused scatter for 8-byte `Word32 + packed4` rows directly into SWWC.
    ///
    /// # Safety
    /// Each `args[k].ptr` has at least `hashes.len() * args[k].width` readable bytes disjoint
    /// from `self` and `spread`.
    #[allow(clippy::too_many_arguments)]
    pub unsafe fn scatter_word32_packed4(
        &mut self,
        tier: Tier,
        partitioning: Partitioning,
        hashes: &[u64],
        words: &[u64],
        args: &[PackedArg],
        spread: &mut Spread,
        spilled_bytes: &mut usize,
    ) -> KernelResult<()> {
        debug_assert_eq!(self.stride, 8);
        let n = hashes.len().min(words.len());
        if n == 0 {
            return Ok(());
        }
        if spread.part_count() < self.part_count {
            return Err(KernelError::invalid("swwc scatter bounds mismatch"));
        }
        let hashes = &hashes[..n];
        let words = &words[..n];
        match args {
            [a0] => self.run_emitter(
                tier,
                partitioning,
                hashes,
                Word32Packed4OneEmitter { words, a0: *a0 },
                spread,
                spilled_bytes,
            ),
            [a0, a1] => self.run_emitter(
                tier,
                partitioning,
                hashes,
                Word32Packed4TwoEmitter { words, a0: *a0, a1: *a1 },
                spread,
                spilled_bytes,
            ),
            _ => self.run_emitter(
                tier,
                partitioning,
                hashes,
                Word32Packed4AnyEmitter { words, args },
                spread,
                spilled_bytes,
            ),
        }
    }

    /// Fused scatter for 16-byte `Word64 + 1x8` rows directly into SWWC.
    #[allow(clippy::too_many_arguments)]
    pub fn scatter_word64_1x8(
        &mut self,
        tier: Tier,
        partitioning: Partitioning,
        hashes: &[u64],
        words: &[u64],
        v0: &[u64],
        spread: &mut Spread,
        spilled_bytes: &mut usize,
    ) -> KernelResult<()> {
        debug_assert_eq!(self.stride, 16);
        let n = hashes.len().min(words.len()).min(v0.len());
        if n == 0 {
            return Ok(());
        }
        if spread.part_count() < self.part_count {
            return Err(KernelError::invalid("swwc scatter bounds mismatch"));
        }
        self.run_emitter(
            tier,
            partitioning,
            &hashes[..n],
            Word64OneEmitter { words: &words[..n], v0: &v0[..n] },
            spread,
            spilled_bytes,
        )
    }

    /// Fused scatter for 16-byte `Word64 + packed8` rows directly into SWWC.
    ///
    /// # Safety
    /// Each `args[k].ptr` has at least `hashes.len() * args[k].width` readable bytes disjoint
    /// from `self` and `spread`.
    #[allow(clippy::too_many_arguments)]
    pub unsafe fn scatter_word64_packed8(
        &mut self,
        tier: Tier,
        partitioning: Partitioning,
        hashes: &[u64],
        words: &[u64],
        args: &[PackedArg],
        spread: &mut Spread,
        spilled_bytes: &mut usize,
    ) -> KernelResult<()> {
        debug_assert_eq!(self.stride, 16);
        let n = hashes.len().min(words.len());
        if n == 0 {
            return Ok(());
        }
        if spread.part_count() < self.part_count {
            return Err(KernelError::invalid("swwc scatter bounds mismatch"));
        }
        let hashes = &hashes[..n];
        let words = &words[..n];
        match args {
            [a0] => self.run_emitter(
                tier,
                partitioning,
                hashes,
                Word64Packed8OneEmitter { words, a0: *a0 },
                spread,
                spilled_bytes,
            ),
            [a0, a1] => self.run_emitter(
                tier,
                partitioning,
                hashes,
                Word64Packed8TwoEmitter { words, a0: *a0, a1: *a1 },
                spread,
                spilled_bytes,
            ),
            _ => self.run_emitter(
                tier,
                partitioning,
                hashes,
                Word64Packed8AnyEmitter { words, args },
                spread,
                spilled_bytes,
            ),
        }
    }

    /// Fused scatter for 16-byte hashless compact pair rows (`[pair0, pair1 | packed_tail]`)
    /// directly into SWWC (G-3 + G-4 fused fast path, e.g., `(LONG, INT)` + 2B + 1B -> 16B).
    ///
    /// # Safety
    /// `pairs.len() >= hashes.len()`, and each `args[k].ptr` has at least
    /// `hashes.len() * args[k].width` readable bytes disjoint from `self` and `spread`.
    #[allow(clippy::too_many_arguments)]
    pub unsafe fn scatter_compact_pair_16(
        &mut self,
        tier: Tier,
        partitioning: Partitioning,
        hashes: &[u64],
        pairs: &[[u64; 2]],
        args: &[PackedArg],
        spread: &mut Spread,
        spilled_bytes: &mut usize,
    ) -> KernelResult<()> {
        debug_assert_eq!(self.stride, 16);
        let n = hashes.len().min(pairs.len());
        if n == 0 {
            return Ok(());
        }
        if spread.part_count() < self.part_count {
            return Err(KernelError::invalid("swwc scatter bounds mismatch"));
        }
        let hashes = &hashes[..n];
        let pairs = &pairs[..n];
        match args {
            [] => self.run_emitter(
                tier,
                partitioning,
                hashes,
                CompactPair16ZeroEmitter { pairs },
                spread,
                spilled_bytes,
            ),
            [a0] => self.run_emitter(
                tier,
                partitioning,
                hashes,
                CompactPair16OneEmitter { pairs, a0: *a0 },
                spread,
                spilled_bytes,
            ),
            [a0, a1] => self.run_emitter(
                tier,
                partitioning,
                hashes,
                CompactPair16TwoEmitter { pairs, a0: *a0, a1: *a1 },
                spread,
                spilled_bytes,
            ),
            _ => self.run_emitter(
                tier,
                partitioning,
                hashes,
                CompactPair16AnyEmitter { pairs, args },
                spread,
                spilled_bytes,
            ),
        }
    }

    /// Fused scatter for 32-byte hashed pair rows (`[hash, pair0, pair1, packed_args]`)
    /// directly into SWWC.
    ///
    /// # Safety
    /// `pairs.len() >= hashes.len()`, and each `args[k].ptr` has at least
    /// `hashes.len() * args[k].width` readable bytes disjoint from `self` and `spread`.
    #[allow(clippy::too_many_arguments)]
    pub unsafe fn scatter_pair_32(
        &mut self,
        tier: Tier,
        partitioning: Partitioning,
        hashes: &[u64],
        pairs: &[[u64; 2]],
        args: &[PackedArg],
        spread: &mut Spread,
        spilled_bytes: &mut usize,
    ) -> KernelResult<()> {
        debug_assert_eq!(self.stride, 32);
        let n = hashes.len().min(pairs.len());
        if n == 0 {
            return Ok(());
        }
        if spread.part_count() < self.part_count {
            return Err(KernelError::invalid("swwc scatter bounds mismatch"));
        }
        let hashes = &hashes[..n];
        let pairs = &pairs[..n];
        match args {
            [] => self.run_emitter(
                tier,
                partitioning,
                hashes,
                Pair32ZeroEmitter { hashes, pairs },
                spread,
                spilled_bytes,
            ),
            [a0] => self.run_emitter(
                tier,
                partitioning,
                hashes,
                Pair32OneEmitter { hashes, pairs, a0: *a0 },
                spread,
                spilled_bytes,
            ),
            [a0, a1] => self.run_emitter(
                tier,
                partitioning,
                hashes,
                Pair32TwoEmitter { hashes, pairs, a0: *a0, a1: *a1 },
                spread,
                spilled_bytes,
            ),
            _ => self.run_emitter(
                tier,
                partitioning,
                hashes,
                Pair32AnyEmitter { hashes, pairs, args },
                spread,
                spilled_bytes,
            ),
        }
    }

    /// Validates stride, partition count, spread bounds, and that every row index in `rows` is `< limit`.
    #[inline(always)]
    fn validate_indexed(
        &self,
        partitioning: Partitioning,
        expected_stride: usize,
        rows: &[u32],
        limit: usize,
        spread: &Spread,
    ) -> KernelResult<()> {
        if self.stride != expected_stride
            || partitioning.count() != self.part_count
            || spread.part_count() < self.part_count
        {
            return Err(KernelError::invalid("swwc scatter bounds mismatch"));
        }
        let max_row = rows.iter().copied().max().unwrap_or(0) as usize;
        if max_row >= limit {
            return Err(KernelError::invalid("swwc indexed row out of bounds"));
        }
        Ok(())
    }

    /// Fused indexed scatter for selected `Word64` (8B) rows directly into SWWC.
    #[allow(clippy::too_many_arguments)]
    pub fn scatter_word64_0_indexed(
        &mut self,
        tier: Tier,
        partitioning: Partitioning,
        hashes: &[u64],
        words: &[u64],
        rows: &[u32],
        spread: &mut Spread,
        spilled_bytes: &mut usize,
    ) -> KernelResult<()> {
        if rows.is_empty() {
            return Ok(());
        }
        let n = hashes.len().min(words.len());
        self.validate_indexed(partitioning, 8, rows, n, spread)?;
        self.run_emitter_indexed(
            tier,
            partitioning,
            &hashes[..n],
            rows,
            Word64ZeroEmitter { words: &words[..n] },
            spread,
            spilled_bytes,
        )
    }

    /// Fused indexed scatter for selected `Word32` (8B zero-padded) rows directly into SWWC.
    #[allow(clippy::too_many_arguments)]
    pub fn scatter_word32_0_indexed(
        &mut self,
        tier: Tier,
        partitioning: Partitioning,
        hashes: &[u64],
        words: &[u64],
        rows: &[u32],
        spread: &mut Spread,
        spilled_bytes: &mut usize,
    ) -> KernelResult<()> {
        if rows.is_empty() {
            return Ok(());
        }
        let n = hashes.len().min(words.len());
        self.validate_indexed(partitioning, 8, rows, n, spread)?;
        self.run_emitter_indexed(
            tier,
            partitioning,
            &hashes[..n],
            rows,
            Word32ZeroEmitter { words: &words[..n] },
            spread,
            spilled_bytes,
        )
    }

    /// Fused indexed scatter for selected 8-byte `Word32 + packed4` rows directly into SWWC.
    ///
    /// # Safety
    /// Each `args[k].ptr` has at least `hashes.len() * args[k].width` readable bytes disjoint
    /// from `self` and `spread`.
    #[allow(clippy::too_many_arguments)]
    pub unsafe fn scatter_word32_packed4_indexed(
        &mut self,
        tier: Tier,
        partitioning: Partitioning,
        hashes: &[u64],
        words: &[u64],
        args: &[PackedArg],
        rows: &[u32],
        spread: &mut Spread,
        spilled_bytes: &mut usize,
    ) -> KernelResult<()> {
        if rows.is_empty() {
            return Ok(());
        }
        let n = hashes.len().min(words.len());
        self.validate_indexed(partitioning, 8, rows, n, spread)?;
        let hashes = &hashes[..n];
        let words = &words[..n];
        match args {
            [a0] => self.run_emitter_indexed(
                tier,
                partitioning,
                hashes,
                rows,
                Word32Packed4OneEmitter { words, a0: *a0 },
                spread,
                spilled_bytes,
            ),
            [a0, a1] => self.run_emitter_indexed(
                tier,
                partitioning,
                hashes,
                rows,
                Word32Packed4TwoEmitter { words, a0: *a0, a1: *a1 },
                spread,
                spilled_bytes,
            ),
            _ => self.run_emitter_indexed(
                tier,
                partitioning,
                hashes,
                rows,
                Word32Packed4AnyEmitter { words, args },
                spread,
                spilled_bytes,
            ),
        }
    }

    /// Fused indexed scatter for selected 16-byte `Word64 + 1x8` rows directly into SWWC.
    #[allow(clippy::too_many_arguments)]
    pub fn scatter_word64_1x8_indexed(
        &mut self,
        tier: Tier,
        partitioning: Partitioning,
        hashes: &[u64],
        words: &[u64],
        v0: &[u64],
        rows: &[u32],
        spread: &mut Spread,
        spilled_bytes: &mut usize,
    ) -> KernelResult<()> {
        if rows.is_empty() {
            return Ok(());
        }
        let n = hashes.len().min(words.len()).min(v0.len());
        self.validate_indexed(partitioning, 16, rows, n, spread)?;
        self.run_emitter_indexed(
            tier,
            partitioning,
            &hashes[..n],
            rows,
            Word64OneEmitter { words: &words[..n], v0: &v0[..n] },
            spread,
            spilled_bytes,
        )
    }

    /// Fused indexed scatter for selected 16-byte `Word64 + packed8` rows directly into SWWC.
    ///
    /// # Safety
    /// Each `args[k].ptr` has at least `hashes.len() * args[k].width` readable bytes disjoint
    /// from `self` and `spread`.
    #[allow(clippy::too_many_arguments)]
    pub unsafe fn scatter_word64_packed8_indexed(
        &mut self,
        tier: Tier,
        partitioning: Partitioning,
        hashes: &[u64],
        words: &[u64],
        args: &[PackedArg],
        rows: &[u32],
        spread: &mut Spread,
        spilled_bytes: &mut usize,
    ) -> KernelResult<()> {
        if rows.is_empty() {
            return Ok(());
        }
        let n = hashes.len().min(words.len());
        self.validate_indexed(partitioning, 16, rows, n, spread)?;
        let hashes = &hashes[..n];
        let words = &words[..n];
        match args {
            [a0] => self.run_emitter_indexed(
                tier,
                partitioning,
                hashes,
                rows,
                Word64Packed8OneEmitter { words, a0: *a0 },
                spread,
                spilled_bytes,
            ),
            [a0, a1] => self.run_emitter_indexed(
                tier,
                partitioning,
                hashes,
                rows,
                Word64Packed8TwoEmitter { words, a0: *a0, a1: *a1 },
                spread,
                spilled_bytes,
            ),
            _ => self.run_emitter_indexed(
                tier,
                partitioning,
                hashes,
                rows,
                Word64Packed8AnyEmitter { words, args },
                spread,
                spilled_bytes,
            ),
        }
    }

    /// Fused indexed scatter for selected 16-byte hashless compact pair rows directly into SWWC.
    ///
    /// # Safety
    /// `pairs.len() >= hashes.len()`, and each `args[k].ptr` has at least
    /// `hashes.len() * args[k].width` readable bytes disjoint from `self` and `spread`.
    #[allow(clippy::too_many_arguments)]
    pub unsafe fn scatter_compact_pair_16_indexed(
        &mut self,
        tier: Tier,
        partitioning: Partitioning,
        hashes: &[u64],
        pairs: &[[u64; 2]],
        args: &[PackedArg],
        rows: &[u32],
        spread: &mut Spread,
        spilled_bytes: &mut usize,
    ) -> KernelResult<()> {
        if rows.is_empty() {
            return Ok(());
        }
        let n = hashes.len().min(pairs.len());
        self.validate_indexed(partitioning, 16, rows, n, spread)?;
        let hashes = &hashes[..n];
        let pairs = &pairs[..n];
        match args {
            [] => self.run_emitter_indexed(
                tier,
                partitioning,
                hashes,
                rows,
                CompactPair16ZeroEmitter { pairs },
                spread,
                spilled_bytes,
            ),
            [a0] => self.run_emitter_indexed(
                tier,
                partitioning,
                hashes,
                rows,
                CompactPair16OneEmitter { pairs, a0: *a0 },
                spread,
                spilled_bytes,
            ),
            [a0, a1] => self.run_emitter_indexed(
                tier,
                partitioning,
                hashes,
                rows,
                CompactPair16TwoEmitter { pairs, a0: *a0, a1: *a1 },
                spread,
                spilled_bytes,
            ),
            _ => self.run_emitter_indexed(
                tier,
                partitioning,
                hashes,
                rows,
                CompactPair16AnyEmitter { pairs, args },
                spread,
                spilled_bytes,
            ),
        }
    }

    /// Fused indexed scatter for selected 32-byte hashed pair rows directly into SWWC.
    ///
    /// # Safety
    /// `pairs.len() >= hashes.len()`, and each `args[k].ptr` has at least
    /// `hashes.len() * args[k].width` readable bytes disjoint from `self` and `spread`.
    #[allow(clippy::too_many_arguments)]
    pub unsafe fn scatter_pair_32_indexed(
        &mut self,
        tier: Tier,
        partitioning: Partitioning,
        hashes: &[u64],
        pairs: &[[u64; 2]],
        args: &[PackedArg],
        rows: &[u32],
        spread: &mut Spread,
        spilled_bytes: &mut usize,
    ) -> KernelResult<()> {
        if rows.is_empty() {
            return Ok(());
        }
        let n = hashes.len().min(pairs.len());
        self.validate_indexed(partitioning, 32, rows, n, spread)?;
        let hashes = &hashes[..n];
        let pairs = &pairs[..n];
        match args {
            [] => self.run_emitter_indexed(
                tier,
                partitioning,
                hashes,
                rows,
                Pair32ZeroEmitter { hashes, pairs },
                spread,
                spilled_bytes,
            ),
            [a0] => self.run_emitter_indexed(
                tier,
                partitioning,
                hashes,
                rows,
                Pair32OneEmitter { hashes, pairs, a0: *a0 },
                spread,
                spilled_bytes,
            ),
            [a0, a1] => self.run_emitter_indexed(
                tier,
                partitioning,
                hashes,
                rows,
                Pair32TwoEmitter { hashes, pairs, a0: *a0, a1: *a1 },
                spread,
                spilled_bytes,
            ),
            _ => self.run_emitter_indexed(
                tier,
                partitioning,
                hashes,
                rows,
                Pair32AnyEmitter { hashes, pairs, args },
                spread,
                spilled_bytes,
            ),
        }
    }

    #[allow(clippy::too_many_arguments)]
    #[inline(always)]
    fn run_emitter_indexed<E: SwwcRowEmitter>(
        &mut self,
        tier: Tier,
        partitioning: Partitioning,
        hashes: &[u64],
        rows: &[u32],
        emitter: E,
        spread: &mut Spread,
        spilled_bytes: &mut usize,
    ) -> KernelResult<()> {
        let is_above_threshold = *spilled_bytes >= NT_STORE_THRESHOLD_BYTES;
        let is_nt = HAS_FULL_LINE_64_NT && is_above_threshold;
        if is_nt {
            dispatch(
                tier,
                SwwcScatterIndexedTask::<E, true> {
                    swwc: self,
                    partitioning,
                    hashes,
                    rows,
                    emitter,
                    spread,
                    spilled_bytes,
                    is_above_threshold,
                },
            )
        } else {
            dispatch(
                tier,
                SwwcScatterIndexedTask::<E, false> {
                    swwc: self,
                    partitioning,
                    hashes,
                    rows,
                    emitter,
                    spread,
                    spilled_bytes,
                    is_above_threshold,
                },
            )
        }
    }

    #[inline(always)]
    fn run_emitter<E: SwwcRowEmitter>(
        &mut self,
        tier: Tier,
        partitioning: Partitioning,
        hashes: &[u64],
        emitter: E,
        spread: &mut Spread,
        spilled_bytes: &mut usize,
    ) -> KernelResult<()> {
        if self.stride != size_of::<E::Row>()
            || partitioning.count() != self.part_count
            || spread.part_count() < self.part_count
        {
            return Err(KernelError::invalid("swwc scatter bounds mismatch"));
        }
        let is_above_threshold = *spilled_bytes >= NT_STORE_THRESHOLD_BYTES;
        let is_nt = HAS_FULL_LINE_64_NT && is_above_threshold;
        if is_nt {
            dispatch(
                tier,
                SwwcScatterTask::<E, true> {
                    swwc: self,
                    partitioning,
                    hashes,
                    emitter,
                    spread,
                    spilled_bytes,
                    is_above_threshold,
                },
            )
        } else {
            dispatch(
                tier,
                SwwcScatterTask::<E, false> {
                    swwc: self,
                    partitioning,
                    hashes,
                    emitter,
                    spread,
                    spilled_bytes,
                    is_above_threshold,
                },
            )
        }
    }

    /// Flushes all partial SWWC cache lines into `spread` and emits a single memory fence if any
    /// non-temporal streaming stores were issued.
    pub fn flush_all(
        &mut self,
        tier: Tier,
        spread: &mut Spread,
        spilled_bytes: &mut usize,
    ) -> KernelResult<()> {
        if self.pending_rows > 0 && self.stride < LINE_BYTES {
            for part_idx in 0..self.part_count {
                // SAFETY: `part_idx < self.part_count == self.counts.len()`.
                let cnt = unsafe { *self.counts.get_unchecked(part_idx) } as usize;
                if cnt == 0 {
                    continue;
                }
                let bytes = cnt * self.stride;
                let dst = spread.add_run_part(part_idx, self.stride, cnt)?;
                // SAFETY: `part_idx * 64 + bytes <= part_count * 64`, disjoint from `dst`.
                unsafe {
                    let src = self.lines.ptr().add(part_idx * LINE_BYTES);
                    ptr::copy_nonoverlapping(src, dst, bytes);
                    *self.counts.get_unchecked_mut(part_idx) = 0;
                }
                self.pending_rows -= cnt;
                *spilled_bytes = spilled_bytes.saturating_add(bytes);
            }
            debug_assert_eq!(self.pending_rows, 0);
        }
        if self.has_nt_stores {
            dispatch(tier, FenceTask);
            self.has_nt_stores = false;
        }
        #[cfg(test)]
        {
            self.has_crossed_nt_threshold = false;
        }
        Ok(())
    }
}

/// Commits per-batch SWWC accounting (`pending_rows`, `spread.rows`, `spilled_bytes`,
/// `has_nt_stores`) once at the end of a scatter task instead of mutating fields on every row.
#[inline(always)]
fn commit_swwc_batch<const USE_NT: bool>(
    swwc: &mut SwwcBuffer,
    spread: &mut Spread,
    spilled_bytes: &mut usize,
    rows_per_line: usize,
    pushed: usize,
    flushed_lines: usize,
    #[cfg_attr(not(test), allow(unused_variables))] is_above_threshold: bool,
) {
    let flushed_rows = flushed_lines * rows_per_line;
    swwc.pending_rows = swwc.pending_rows + pushed - flushed_rows;
    if flushed_lines > 0 {
        spread.add_rows(flushed_rows);
        *spilled_bytes = spilled_bytes.saturating_add(flushed_lines * LINE_BYTES);
        if USE_NT {
            swwc.has_nt_stores = true;
        }
        #[cfg(test)]
        if is_above_threshold {
            swwc.has_crossed_nt_threshold = true;
        }
    }
}

/// Appends one typed row `T` (`8`, `16`, or `32` bytes) into `lines_ptr[part_idx]` using
/// hoisted raw pointers, flushing a full 64-byte line when complete.
///
/// # Safety
/// `part_idx < part_count <= spread.part_count()`, `lines_ptr` holds `part_count * 64` bytes,
/// `counts_ptr` holds `part_count` bytes, and `size_of::<T>()` divides `64`.
#[inline(always)]
unsafe fn append_typed_raw<S: Simd, T: Copy, const USE_NT: bool>(
    simd: S,
    lines_ptr: *mut u8,
    counts_ptr: *mut u8,
    spread: &mut Spread,
    part_idx: usize,
    value: T,
    flushed_lines: &mut usize,
) -> KernelResult<()> {
    let rows_per_line = LINE_BYTES / size_of::<T>();
    // SAFETY: forwarded to the caller.
    unsafe {
        let c_ptr = counts_ptr.add(part_idx);
        let cnt = *c_ptr as usize;
        let line_ptr = lines_ptr.add(part_idx * LINE_BYTES);
        (line_ptr as *mut T).add(cnt).write_unaligned(value);
        let next = cnt + 1;
        if next < rows_per_line {
            *c_ptr = next as u8;
            return Ok(());
        }
        let dst = spread.add_line_64_raw_unchecked(part_idx)?;
        if USE_NT && (dst as usize) & (LINE_BYTES - 1) == 0 {
            simd.stream_line_64(dst, line_ptr);
        } else {
            copy_line_64_cached(dst, line_ptr);
        }
        *c_ptr = 0;
        *flushed_lines += 1;
        Ok(())
    }
}

struct FenceTask;

impl SimdTask for FenceTask {
    type Output = ();

    #[inline(always)]
    fn run<S: Simd>(self, simd: S) {
        simd.stream_fence();
    }
}

/// Zero-cost monomorphic row emitter for [`SwwcScatterTask`] (avoids closures inside `SimdTask`).
trait SwwcRowEmitter {
    type Row: Copy;
    const ROWS_PER_LINE: usize;

    /// Produces the packed row at index `i` (`i < hashes.len()`).
    ///
    /// # Safety
    /// Caller guarantees `i` is within bounds validated before dispatch.
    unsafe fn emit(&self, i: usize) -> Self::Row;
}

struct SwwcScatterTask<'a, E: SwwcRowEmitter, const USE_NT: bool> {
    swwc: &'a mut SwwcBuffer,
    partitioning: Partitioning,
    hashes: &'a [u64],
    emitter: E,
    spread: &'a mut Spread,
    spilled_bytes: &'a mut usize,
    is_above_threshold: bool,
}

impl<E: SwwcRowEmitter, const USE_NT: bool> SimdTask for SwwcScatterTask<'_, E, USE_NT> {
    type Output = KernelResult<()>;

    #[inline(always)]
    fn run<S: Simd>(self, simd: S) -> KernelResult<()> {
        let Self {
            swwc,
            partitioning,
            hashes,
            emitter,
            spread,
            spilled_bytes,
            is_above_threshold,
        } = self;
        let shift = u64::BITS - partitioning.prior_bits - partitioning.bits;
        let mask = partitioning.count() - 1;
        let n = hashes.len();
        let lines_ptr = swwc.lines.ptr();
        let counts_ptr = swwc.counts.as_mut_ptr();
        let mut flushed_lines = 0usize;
        for i in 0..n {
            // SAFETY: `i < n` and bounds validated before dispatch.
            let res = unsafe {
                let part_idx = (*hashes.get_unchecked(i)).wrapping_shr(shift) as usize & mask;
                let row = emitter.emit(i);
                append_typed_raw::<S, E::Row, USE_NT>(
                    simd,
                    lines_ptr,
                    counts_ptr,
                    spread,
                    part_idx,
                    row,
                    &mut flushed_lines,
                )
            };
            if let Err(err) = res {
                commit_swwc_batch::<USE_NT>(
                    swwc,
                    spread,
                    spilled_bytes,
                    E::ROWS_PER_LINE,
                    i,
                    flushed_lines,
                    is_above_threshold,
                );
                return Err(err);
            }
        }
        commit_swwc_batch::<USE_NT>(
            swwc,
            spread,
            spilled_bytes,
            E::ROWS_PER_LINE,
            n,
            flushed_lines,
            is_above_threshold,
        );
        Ok(())
    }
}

struct SwwcScatterIndexedTask<'a, E: SwwcRowEmitter, const USE_NT: bool> {
    swwc: &'a mut SwwcBuffer,
    partitioning: Partitioning,
    hashes: &'a [u64],
    rows: &'a [u32],
    emitter: E,
    spread: &'a mut Spread,
    spilled_bytes: &'a mut usize,
    is_above_threshold: bool,
}

impl<E: SwwcRowEmitter, const USE_NT: bool> SimdTask for SwwcScatterIndexedTask<'_, E, USE_NT> {
    type Output = KernelResult<()>;

    #[inline(always)]
    fn run<S: Simd>(self, simd: S) -> KernelResult<()> {
        let Self {
            swwc,
            partitioning,
            hashes,
            rows,
            emitter,
            spread,
            spilled_bytes,
            is_above_threshold,
        } = self;
        let shift = u64::BITS - partitioning.prior_bits - partitioning.bits;
        let mask = partitioning.count() - 1;
        let lines_ptr = swwc.lines.ptr();
        let counts_ptr = swwc.counts.as_mut_ptr();
        let mut flushed_lines = 0usize;
        for (k, &row_u32) in rows.iter().enumerate() {
            let r = row_u32 as usize;
            // SAFETY: `r < hashes.len()` and bounds validated before dispatch.
            let res = unsafe {
                let part_idx = (*hashes.get_unchecked(r)).wrapping_shr(shift) as usize & mask;
                let row = emitter.emit(r);
                append_typed_raw::<S, E::Row, USE_NT>(
                    simd,
                    lines_ptr,
                    counts_ptr,
                    spread,
                    part_idx,
                    row,
                    &mut flushed_lines,
                )
            };
            if let Err(err) = res {
                commit_swwc_batch::<USE_NT>(
                    swwc,
                    spread,
                    spilled_bytes,
                    E::ROWS_PER_LINE,
                    k,
                    flushed_lines,
                    is_above_threshold,
                );
                return Err(err);
            }
        }
        commit_swwc_batch::<USE_NT>(
            swwc,
            spread,
            spilled_bytes,
            E::ROWS_PER_LINE,
            rows.len(),
            flushed_lines,
            is_above_threshold,
        );
        Ok(())
    }
}

struct ScatterStaged64Task<'a, const USE_NT: bool> {
    swwc: &'a mut SwwcBuffer,
    partitioning: Partitioning,
    hashes: &'a [u64],
    src: *const u8,
    spread: &'a mut Spread,
    spilled_bytes: &'a mut usize,
    is_above_threshold: bool,
}

impl<const USE_NT: bool> SimdTask for ScatterStaged64Task<'_, USE_NT> {
    type Output = KernelResult<()>;

    #[inline(always)]
    fn run<S: Simd>(self, simd: S) -> KernelResult<()> {
        let Self {
            swwc,
            partitioning,
            hashes,
            src,
            spread,
            spilled_bytes,
            is_above_threshold,
        } = self;
        let shift = u64::BITS - partitioning.prior_bits - partitioning.bits;
        let mask = partitioning.count() - 1;
        let n = hashes.len();
        let mut flushed_lines = 0usize;
        for i in 0..n {
            // SAFETY: `i < n`, `src` holds `n * 64` readable bytes disjoint from `spread`.
            let res = unsafe {
                let part_idx = (*hashes.get_unchecked(i)).wrapping_shr(shift) as usize & mask;
                let dst = spread.add_line_64_raw_unchecked(part_idx)?;
                let row_src = src.add(i * LINE_BYTES);
                if USE_NT && (dst as usize) & (LINE_BYTES - 1) == 0 {
                    simd.stream_line_64(dst, row_src);
                } else {
                    copy_line_64_cached(dst, row_src);
                }
                flushed_lines += 1;
                Ok(())
            };
            if let Err(err) = res {
                commit_swwc_batch::<USE_NT>(
                    swwc,
                    spread,
                    spilled_bytes,
                    1,
                    flushed_lines,
                    flushed_lines,
                    is_above_threshold,
                );
                return Err(err);
            }
        }
        commit_swwc_batch::<USE_NT>(
            swwc,
            spread,
            spilled_bytes,
            1,
            flushed_lines,
            flushed_lines,
            is_above_threshold,
        );
        Ok(())
    }
}

struct StagedEmitter<T: Copy, const ROWS_PER_LINE: usize> {
    src: *const T,
}

impl<T: Copy, const ROWS_PER_LINE: usize> SwwcRowEmitter for StagedEmitter<T, ROWS_PER_LINE> {
    type Row = T;
    const ROWS_PER_LINE: usize = ROWS_PER_LINE;

    #[inline(always)]
    unsafe fn emit(&self, i: usize) -> T {
        // SAFETY: caller validated `src` holds `hashes.len()` elements of `T`.
        unsafe { self.src.add(i).read_unaligned() }
    }
}

struct Word64ZeroEmitter<'a> {
    words: &'a [u64],
}

impl SwwcRowEmitter for Word64ZeroEmitter<'_> {
    type Row = u64;
    const ROWS_PER_LINE: usize = 8;

    #[inline(always)]
    unsafe fn emit(&self, i: usize) -> u64 {
        // SAFETY: `i < self.words.len()`.
        unsafe { *self.words.get_unchecked(i) }
    }
}

struct Word32ZeroEmitter<'a> {
    words: &'a [u64],
}

impl SwwcRowEmitter for Word32ZeroEmitter<'_> {
    type Row = u64;
    const ROWS_PER_LINE: usize = 8;

    #[inline(always)]
    unsafe fn emit(&self, i: usize) -> u64 {
        // SAFETY: `i < self.words.len()`.
        unsafe { (*self.words.get_unchecked(i)) as u32 as u64 }
    }
}

struct Word32Packed4OneEmitter<'a> {
    words: &'a [u64],
    a0: PackedArg,
}

impl SwwcRowEmitter for Word32Packed4OneEmitter<'_> {
    type Row = u64;
    const ROWS_PER_LINE: usize = 8;

    #[inline(always)]
    unsafe fn emit(&self, i: usize) -> u64 {
        // SAFETY: bounds validated before dispatch.
        unsafe {
            let key32 = (*self.words.get_unchecked(i)) as u32 as u64;
            let v = match self.a0.width {
                1 => load_arg::<1>(self.a0.ptr, i) << self.a0.shift,
                2 => load_arg::<2>(self.a0.ptr, i) << self.a0.shift,
                _ => load_arg::<4>(self.a0.ptr, i) << self.a0.shift,
            };
            key32 | (v << 32)
        }
    }
}

struct Word32Packed4TwoEmitter<'a> {
    words: &'a [u64],
    a0: PackedArg,
    a1: PackedArg,
}

impl SwwcRowEmitter for Word32Packed4TwoEmitter<'_> {
    type Row = u64;
    const ROWS_PER_LINE: usize = 8;

    #[inline(always)]
    unsafe fn emit(&self, i: usize) -> u64 {
        // SAFETY: bounds validated before dispatch.
        unsafe {
            let key32 = (*self.words.get_unchecked(i)) as u32 as u64;
            let v0 = match self.a0.width {
                1 => load_arg::<1>(self.a0.ptr, i) << self.a0.shift,
                2 => load_arg::<2>(self.a0.ptr, i) << self.a0.shift,
                _ => load_arg::<4>(self.a0.ptr, i) << self.a0.shift,
            };
            let v1 = match self.a1.width {
                1 => load_arg::<1>(self.a1.ptr, i) << self.a1.shift,
                2 => load_arg::<2>(self.a1.ptr, i) << self.a1.shift,
                _ => load_arg::<4>(self.a1.ptr, i) << self.a1.shift,
            };
            key32 | ((v0 | v1) << 32)
        }
    }
}

struct Word32Packed4AnyEmitter<'a> {
    words: &'a [u64],
    args: &'a [PackedArg],
}

impl SwwcRowEmitter for Word32Packed4AnyEmitter<'_> {
    type Row = u64;
    const ROWS_PER_LINE: usize = 8;

    #[inline(always)]
    unsafe fn emit(&self, i: usize) -> u64 {
        // SAFETY: bounds validated before dispatch.
        unsafe {
            let key32 = (*self.words.get_unchecked(i)) as u32 as u64;
            let mut v = 0u64;
            for &a in self.args {
                v |= load_arg_any(a, i);
            }
            key32 | (v << 32)
        }
    }
}

struct Word64OneEmitter<'a> {
    words: &'a [u64],
    v0: &'a [u64],
}

impl SwwcRowEmitter for Word64OneEmitter<'_> {
    type Row = [u64; 2];
    const ROWS_PER_LINE: usize = 4;

    #[inline(always)]
    unsafe fn emit(&self, i: usize) -> [u64; 2] {
        // SAFETY: `i < self.words.len().min(self.v0.len())`.
        unsafe { [*self.words.get_unchecked(i), *self.v0.get_unchecked(i)] }
    }
}

struct Word64Packed8OneEmitter<'a> {
    words: &'a [u64],
    a0: PackedArg,
}

impl SwwcRowEmitter for Word64Packed8OneEmitter<'_> {
    type Row = [u64; 2];
    const ROWS_PER_LINE: usize = 4;

    #[inline(always)]
    unsafe fn emit(&self, i: usize) -> [u64; 2] {
        // SAFETY: bounds validated before dispatch.
        unsafe {
            let v = match self.a0.width {
                1 => load_arg::<1>(self.a0.ptr, i) << self.a0.shift,
                2 => load_arg::<2>(self.a0.ptr, i) << self.a0.shift,
                4 => load_arg::<4>(self.a0.ptr, i) << self.a0.shift,
                _ => load_arg::<8>(self.a0.ptr, i) << self.a0.shift,
            };
            [*self.words.get_unchecked(i), v]
        }
    }
}

struct Word64Packed8TwoEmitter<'a> {
    words: &'a [u64],
    a0: PackedArg,
    a1: PackedArg,
}

impl SwwcRowEmitter for Word64Packed8TwoEmitter<'_> {
    type Row = [u64; 2];
    const ROWS_PER_LINE: usize = 4;

    #[inline(always)]
    unsafe fn emit(&self, i: usize) -> [u64; 2] {
        // SAFETY: bounds validated before dispatch.
        unsafe {
            let v0 = match self.a0.width {
                1 => load_arg::<1>(self.a0.ptr, i) << self.a0.shift,
                2 => load_arg::<2>(self.a0.ptr, i) << self.a0.shift,
                4 => load_arg::<4>(self.a0.ptr, i) << self.a0.shift,
                _ => load_arg::<8>(self.a0.ptr, i) << self.a0.shift,
            };
            let v1 = match self.a1.width {
                1 => load_arg::<1>(self.a1.ptr, i) << self.a1.shift,
                2 => load_arg::<2>(self.a1.ptr, i) << self.a1.shift,
                4 => load_arg::<4>(self.a1.ptr, i) << self.a1.shift,
                _ => load_arg::<8>(self.a1.ptr, i) << self.a1.shift,
            };
            [*self.words.get_unchecked(i), v0 | v1]
        }
    }
}

struct Word64Packed8AnyEmitter<'a> {
    words: &'a [u64],
    args: &'a [PackedArg],
}

impl SwwcRowEmitter for Word64Packed8AnyEmitter<'_> {
    type Row = [u64; 2];
    const ROWS_PER_LINE: usize = 4;

    #[inline(always)]
    unsafe fn emit(&self, i: usize) -> [u64; 2] {
        // SAFETY: bounds validated before dispatch.
        unsafe {
            let mut v = 0u64;
            for &a in self.args {
                v |= load_arg_any(a, i);
            }
            [*self.words.get_unchecked(i), v]
        }
    }
}

struct CompactPair16ZeroEmitter<'a> {
    pairs: &'a [[u64; 2]],
}

impl SwwcRowEmitter for CompactPair16ZeroEmitter<'_> {
    type Row = [u64; 2];
    const ROWS_PER_LINE: usize = 4;

    #[inline(always)]
    unsafe fn emit(&self, i: usize) -> [u64; 2] {
        // SAFETY: `i < self.pairs.len()`.
        unsafe { *self.pairs.get_unchecked(i) }
    }
}

struct CompactPair16OneEmitter<'a> {
    pairs: &'a [[u64; 2]],
    a0: PackedArg,
}

impl SwwcRowEmitter for CompactPair16OneEmitter<'_> {
    type Row = [u64; 2];
    const ROWS_PER_LINE: usize = 4;

    #[inline(always)]
    unsafe fn emit(&self, i: usize) -> [u64; 2] {
        // SAFETY: bounds validated before dispatch.
        unsafe {
            let mut pair = *self.pairs.get_unchecked(i);
            let v = match self.a0.width {
                1 => load_arg::<1>(self.a0.ptr, i) << self.a0.shift,
                2 => load_arg::<2>(self.a0.ptr, i) << self.a0.shift,
                4 => load_arg::<4>(self.a0.ptr, i) << self.a0.shift,
                _ => load_arg::<8>(self.a0.ptr, i) << self.a0.shift,
            };
            pair[1] |= v;
            pair
        }
    }
}

struct CompactPair16TwoEmitter<'a> {
    pairs: &'a [[u64; 2]],
    a0: PackedArg,
    a1: PackedArg,
}

impl SwwcRowEmitter for CompactPair16TwoEmitter<'_> {
    type Row = [u64; 2];
    const ROWS_PER_LINE: usize = 4;

    #[inline(always)]
    unsafe fn emit(&self, i: usize) -> [u64; 2] {
        // SAFETY: bounds validated before dispatch.
        unsafe {
            let mut pair = *self.pairs.get_unchecked(i);
            let v0 = match self.a0.width {
                1 => load_arg::<1>(self.a0.ptr, i) << self.a0.shift,
                2 => load_arg::<2>(self.a0.ptr, i) << self.a0.shift,
                4 => load_arg::<4>(self.a0.ptr, i) << self.a0.shift,
                _ => load_arg::<8>(self.a0.ptr, i) << self.a0.shift,
            };
            let v1 = match self.a1.width {
                1 => load_arg::<1>(self.a1.ptr, i) << self.a1.shift,
                2 => load_arg::<2>(self.a1.ptr, i) << self.a1.shift,
                4 => load_arg::<4>(self.a1.ptr, i) << self.a1.shift,
                _ => load_arg::<8>(self.a1.ptr, i) << self.a1.shift,
            };
            pair[1] |= v0 | v1;
            pair
        }
    }
}

struct CompactPair16AnyEmitter<'a> {
    pairs: &'a [[u64; 2]],
    args: &'a [PackedArg],
}

impl SwwcRowEmitter for CompactPair16AnyEmitter<'_> {
    type Row = [u64; 2];
    const ROWS_PER_LINE: usize = 4;

    #[inline(always)]
    unsafe fn emit(&self, i: usize) -> [u64; 2] {
        // SAFETY: bounds validated before dispatch.
        unsafe {
            let mut pair = *self.pairs.get_unchecked(i);
            let mut v = 0u64;
            for &a in self.args {
                v |= load_arg_any(a, i);
            }
            pair[1] |= v;
            pair
        }
    }
}

struct Pair32ZeroEmitter<'a> {
    hashes: &'a [u64],
    pairs: &'a [[u64; 2]],
}

impl SwwcRowEmitter for Pair32ZeroEmitter<'_> {
    type Row = [u64; 4];
    const ROWS_PER_LINE: usize = 2;

    #[inline(always)]
    unsafe fn emit(&self, i: usize) -> [u64; 4] {
        // SAFETY: `i < self.hashes.len().min(self.pairs.len())`.
        unsafe {
            let h = *self.hashes.get_unchecked(i);
            let k = *self.pairs.get_unchecked(i);
            [h, k[0], k[1], 0]
        }
    }
}

struct Pair32OneEmitter<'a> {
    hashes: &'a [u64],
    pairs: &'a [[u64; 2]],
    a0: PackedArg,
}

impl SwwcRowEmitter for Pair32OneEmitter<'_> {
    type Row = [u64; 4];
    const ROWS_PER_LINE: usize = 2;

    #[inline(always)]
    unsafe fn emit(&self, i: usize) -> [u64; 4] {
        // SAFETY: bounds validated before dispatch.
        unsafe {
            let h = *self.hashes.get_unchecked(i);
            let k = *self.pairs.get_unchecked(i);
            let v = match self.a0.width {
                1 => load_arg::<1>(self.a0.ptr, i) << self.a0.shift,
                2 => load_arg::<2>(self.a0.ptr, i) << self.a0.shift,
                4 => load_arg::<4>(self.a0.ptr, i) << self.a0.shift,
                _ => load_arg::<8>(self.a0.ptr, i) << self.a0.shift,
            };
            [h, k[0], k[1], v]
        }
    }
}

struct Pair32TwoEmitter<'a> {
    hashes: &'a [u64],
    pairs: &'a [[u64; 2]],
    a0: PackedArg,
    a1: PackedArg,
}

impl SwwcRowEmitter for Pair32TwoEmitter<'_> {
    type Row = [u64; 4];
    const ROWS_PER_LINE: usize = 2;

    #[inline(always)]
    unsafe fn emit(&self, i: usize) -> [u64; 4] {
        // SAFETY: bounds validated before dispatch.
        unsafe {
            let h = *self.hashes.get_unchecked(i);
            let k = *self.pairs.get_unchecked(i);
            let v0 = match self.a0.width {
                1 => load_arg::<1>(self.a0.ptr, i) << self.a0.shift,
                2 => load_arg::<2>(self.a0.ptr, i) << self.a0.shift,
                4 => load_arg::<4>(self.a0.ptr, i) << self.a0.shift,
                _ => load_arg::<8>(self.a0.ptr, i) << self.a0.shift,
            };
            let v1 = match self.a1.width {
                1 => load_arg::<1>(self.a1.ptr, i) << self.a1.shift,
                2 => load_arg::<2>(self.a1.ptr, i) << self.a1.shift,
                4 => load_arg::<4>(self.a1.ptr, i) << self.a1.shift,
                _ => load_arg::<8>(self.a1.ptr, i) << self.a1.shift,
            };
            [h, k[0], k[1], v0 | v1]
        }
    }
}

struct Pair32AnyEmitter<'a> {
    hashes: &'a [u64],
    pairs: &'a [[u64; 2]],
    args: &'a [PackedArg],
}

impl SwwcRowEmitter for Pair32AnyEmitter<'_> {
    type Row = [u64; 4];
    const ROWS_PER_LINE: usize = 2;

    #[inline(always)]
    unsafe fn emit(&self, i: usize) -> [u64; 4] {
        // SAFETY: bounds validated before dispatch.
        unsafe {
            let h = *self.hashes.get_unchecked(i);
            let k = *self.pairs.get_unchecked(i);
            let mut v = 0u64;
            for &a in self.args {
                v |= load_arg_any(a, i);
            }
            [h, k[0], k[1], v]
        }
    }
}
