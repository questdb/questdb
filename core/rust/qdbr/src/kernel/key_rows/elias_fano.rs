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

//! Single-pass L1-tiled SIMD Elias-Fano decoder for posting indexes.
//!
//! # Binary format
//!
//! An Elias-Fano key blob starts with a 17-byte unaligned little-endian header:
//! - `[0..4]`   `sentinel`: `i32` = `0x8000_0000u32 as i32` (`i32::MIN`)
//! - `[4..8]`   `count (n)`: `i32` (`>= 0`)
//! - `[8..9]`   `bits_l (L)`: `u8` (`0..=63`)
//! - `[9..17]`  `universe (u)`: `u64`
//! - `[17 .. 17 + low_bytes]` `lowBits`: tightly bit-packed `L`-bit little-endian values,
//!   8-byte aligned byte count `(((n * L + 63) >> 6) << 3)`
//! - `[17 + low_bytes .. 17 + low_bytes + num_high_words * 8]` `highBits`: unary-coded upper
//!   bits in `num_high_words = (n + (u >> L) + 63) / 64` little-endian `u64` words.
//! - An optional rank trailer may follow `highBits`; the decoder ignores any trailing bytes.
//!
//! Because the header is 17 bytes, `lowBits` and `highBits` are unaligned; every load from the
//! encoded blob and every store to `dest` uses unaligned memory operations.
//!
//! # Pipeline
//!
//! Rather than unpacking all low bits into `dest` and performing a second DRAM read-modify-write
//! pass to OR in the high bits, the decoder runs in a single L1-tiled pass with zero heap
//! allocation and zero stack zero-initialization (`MaybeUninit` tile buffer):
//! 1. **Direct SIMD High-Bit Expansion (`EF_DELTA8`)**: For each byte of a high word, the `j`-th
//!    set bit has Elias-Fano high value `(base + 8*b - written_in_word) + (bit_pos[j] - j)`.
//!    Precomputing `(bit_pos[j] - j)` in a 2 KiB L1-resident table (`EF_DELTA8`) turns each
//!    non-zero byte into one `u8x8 -> u64x8` widen + vector add + direct store into the L1 tile
//!    (`vpmovzxbq` + `vpaddq` on AVX2/AVX-512, `ushll` + `uaddw.2d` on NEON) with **zero**
//!    intermediate `bit_pos` scratch buffer and **zero** store-to-load forwarding stalls.
//!    All-ones words (`u64::MAX`) broadcast `base` directly; sparse words (`<= 4` set bits) use
//!    tight `tzcnt`/`blsr`. When `L == 0`, high values write directly to `dest`.
//! 2. **Specialized Single-Callsite Tile Flush**: Whenever the L1 tile reaches `>= 192` entries
//!    (or the loop ends), a multiple-of-8 slice is flushed in a single write-only pass to `dest`,
//!    with compile-time precomputed shuffle tables for byte-aligned starts (`phase == 0`):
//!    - `L == 8, 16, 32`: direct SIMD widen (`vpmovzxbq`/`vpmovzxwq`/`vpmovzxdq` or NEON widen)
//!      + compile-time immediate shift-OR (NEON `sli.2d`).
//!    - `L in 1..=25` (with `S::HAS_SHUFFLE`): pure-SIMD byte-shuffle (`vpshufb`/`vqtbl1q_u8`) +
//!      32-bit variable shift (`vpsrlvd`/`ushl.4s`) + widen + shift-OR.
//!    - `L in 26..=57` (with `S::HAS_SHUFFLE && S::HAS_I64_ORDER`): 4-lane `shuffle_lanes` +
//!      64-bit variable shift (`vpsrlvq`/`ushl.2d`) + shift-OR.
//!    - `L in 58..=63` (with `S::HAS_I64_ORDER`): branchless 9-byte SIMD extraction (`u64x8`) +
//!      shift-OR.
//!    - SSE2 / Scalar (`!S::HAS_SHUFFLE`): unrolled scalar shifts so SSE2 never emits variable
//!      SIMD shift helpers.
//!    - Strict end-of-buffer bounds guarantee zero over-reads past `low_bytes`; trailing elements
//!      fall back to safe 64-bit word-pair reads.

use crate::kernel::error::{KernelError, KernelResult};
use crate::kernel::simd::{dispatch, Simd, SimdTask, Tier};
use std::mem::{size_of, transmute, MaybeUninit};
use std::simd::num::SimdUint;
use std::simd::{simd_swizzle, u16x8, u32x8, u64x4, u64x8, u8x16, u8x32, u8x64, u8x8};

/// Leading 4-byte sentinel identifying an Elias-Fano encoded posting list (`0x8000_0000`).
pub const EF_FORMAT_SENTINEL: i32 = i32::MIN;

/// Byte length of the Elias-Fano blob header (`sentinel(4) + count(4) + bits_l(1) + universe(8)`).
pub const EF_HEADER_SIZE: usize = 17;

/// Stack tile capacity in `u64` values (`191 + 64 = 255 < 264`).
const TILE_CAP: usize = 264;

/// Flush once at least 192 values are buffered (`191 + 64 = 255 < TILE_CAP`).
const FLUSH_THRESHOLD: usize = 192;

/// Register file size of AVX-512 (32 × 64-byte ZMM registers).
const AVX512_REGISTER_BYTES: usize = 32 * 64;

#[repr(C, align(64))]
struct HighTile([MaybeUninit<u64>; TILE_CAP]);

/// For each byte value `0..256`, entry `[byte][j]` holds `(bit_pos[j] - j) as u8` (in `0..=7`)
/// for the `j`-th set bit of `byte`, followed by zeros. Enables direct `base + delta` high-value
/// generation without an intermediate `bit_pos` buffer or iota subtraction.
#[repr(C, align(64))]
struct EfDeltaTable([[u8; 8]; 256]);

static EF_DELTA8: EfDeltaTable = build_ef_delta8();

const fn build_ef_delta8() -> EfDeltaTable {
    let mut table = [[0u8; 8]; 256];
    let mut byte = 0usize;
    while byte < 256 {
        let mut found = 0usize;
        let mut bit = 0usize;
        while bit < 8 {
            if (byte >> bit) & 1 != 0 {
                table[byte][found] = (bit - found) as u8;
                found += 1;
            }
            bit += 1;
        }
        byte += 1;
    }
    EfDeltaTable(table)
}

/// Set-bit count for each byte value `0..256` (avoids SWAR popcount on baseline SSE2).
#[cfg(not(target_arch = "aarch64"))]
static POPCOUNT8: [u8; 256] = {
    let mut table = [0u8; 256];
    let mut byte = 0usize;
    while byte < 256 {
        table[byte] = (byte as u8).count_ones() as u8;
        byte += 1;
    }
    table
};

/// Precomputed shuffle parameters for `1 <= bits_l <= 15` at byte-aligned `phase == 0`.
#[derive(Clone, Copy)]
struct Shuffle8x32Const {
    idx_lo: [u8; 16],
    idx_hi: [u8; 16],
    shifts: [u32; 8],
}

static SHUFFLE_LE15_P0: [Shuffle8x32Const; 16] = {
    let mut table = [Shuffle8x32Const {
        idx_lo: [0x80; 16],
        idx_hi: [0x80; 16],
        shifts: [0; 8],
    }; 16];
    let mut l = 1u32;
    while l <= 15 {
        table[l as usize] = build_shuffle_8x32_const(0, l);
        l += 1;
    }
    table
};

/// Precomputed shuffle parameters for `17 <= bits_l <= 25` at byte-aligned `phase == 0`.
#[derive(Clone, Copy)]
struct Shuffle17To25Const {
    idx_lo: [u8; 16],
    idx_hi: [u8; 16],
    shifts: [u32; 8],
    mid_byte: u8,
}

static SHUFFLE_17_25_P0: [Shuffle17To25Const; 9] = {
    let mut table = [Shuffle17To25Const {
        idx_lo: [0x80; 16],
        idx_hi: [0x80; 16],
        shifts: [0; 8],
        mid_byte: 0,
    }; 9];
    let mut l = 17u32;
    while l <= 25 {
        let mid_bit = 4 * (l as u64);
        let mid_byte = (mid_bit >> 3) as u8;
        let phase_hi = mid_bit & 7;
        let (idx_lo, s_lo) = build_shuffle_4x32_const(0, l);
        let (idx_hi, s_hi) = build_shuffle_4x32_const(phase_hi, l);
        table[(l - 17) as usize] = Shuffle17To25Const {
            idx_lo,
            idx_hi,
            shifts: [
                s_lo[0], s_lo[1], s_lo[2], s_lo[3], s_hi[0], s_hi[1], s_hi[2], s_hi[3],
            ],
            mid_byte,
        };
        l += 1;
    }
    table
};

/// Precomputed shuffle parameters for `26 <= bits_l <= 57` at byte-aligned `phase == 0`.
#[derive(Clone, Copy)]
struct Shuffle26To57Const {
    idx: [u8; 64],
    shifts: [u64; 8],
    pair_byte: [u8; 4],
}

static SHUFFLE_26_57_P0: [Shuffle26To57Const; 32] = {
    let mut table = [Shuffle26To57Const { idx: [0x80; 64], shifts: [0; 8], pair_byte: [0; 4] }; 32];
    let mut l = 26u32;
    while l <= 57 {
        table[(l - 26) as usize] = build_shuffle_26_57_const(0, l);
        l += 1;
    }
    table
};

const fn build_shuffle_4x32_const(phase: u64, bits_l: u32) -> ([u8; 16], [u32; 4]) {
    let mut idx = [0x80u8; 16];
    let mut shifts = [0u32; 4];
    let l64 = bits_l as u64;
    let mut k = 0usize;
    while k < 4 {
        let bit_k = phase + (k as u64) * l64;
        let rel_bo = (bit_k >> 3) as usize;
        let bs = (bit_k & 7) as u32;
        shifts[k] = bs;
        let needed = ((bs + bits_l + 7) >> 3) as usize;
        let base = k * 4;
        let mut b = 0usize;
        while b < needed {
            idx[base + b] = (rel_bo + b) as u8;
            b += 1;
        }
        k += 1;
    }
    (idx, shifts)
}

const fn build_shuffle_8x32_const(phase: u64, bits_l: u32) -> Shuffle8x32Const {
    let mut idx_lo = [0x80u8; 16];
    let mut idx_hi = [0x80u8; 16];
    let mut shifts = [0u32; 8];
    let l64 = bits_l as u64;
    let mut k = 0usize;
    while k < 8 {
        let bit_k = phase + (k as u64) * l64;
        let rel_bo = (bit_k >> 3) as usize;
        let bs = (bit_k & 7) as u32;
        shifts[k] = bs;
        let needed = ((bs + bits_l + 7) >> 3) as usize;
        if k < 4 {
            let base = k * 4;
            let mut b = 0usize;
            while b < needed {
                idx_lo[base + b] = (rel_bo + b) as u8;
                b += 1;
            }
        } else {
            let base = (k - 4) * 4;
            let mut b = 0usize;
            while b < needed {
                idx_hi[base + b] = (rel_bo + b) as u8;
                b += 1;
            }
        }
        k += 1;
    }
    Shuffle8x32Const { idx_lo, idx_hi, shifts }
}

const fn build_shuffle_26_57_const(phase: u64, bits_l: u32) -> Shuffle26To57Const {
    let l64 = bits_l as u64;
    let mut idx = [0x80u8; 64];
    let mut shifts = [0u64; 8];
    let mut pair_byte = [0u8; 4];
    let mut m = 0usize;
    while m < 4 {
        let pair_bit = phase + (2 * m as u64) * l64;
        pair_byte[m] = (pair_bit >> 3) as u8;
        let phase_m = pair_bit & 7;

        let bs0 = phase_m as u32;
        shifts[2 * m] = phase_m;
        let needed0 = ((bs0 + bits_l + 7) >> 3) as usize;
        let base0 = m * 16;
        let mut b = 0usize;
        while b < needed0 {
            idx[base0 + b] = b as u8;
            b += 1;
        }

        let bit1 = phase_m + l64;
        let rel_bo1 = (bit1 >> 3) as usize;
        let bs1 = (bit1 & 7) as u32;
        shifts[2 * m + 1] = bs1 as u64;
        let needed1 = ((bs1 + bits_l + 7) >> 3) as usize;
        let base1 = m * 16 + 8;
        let mut b = 0usize;
        while b < needed1 {
            idx[base1 + b] = (rel_bo1 + b) as u8;
            b += 1;
        }
        m += 1;
    }
    Shuffle26To57Const { idx, shifts, pair_byte }
}

/// Computes the 8-byte-aligned byte length of the Elias-Fano low-bits region.
#[inline(always)]
pub fn ef_low_bytes_aligned(count: usize, bits_l: u32) -> KernelResult<usize> {
    let low_bits = (count as u64)
        .checked_mul(bits_l as u64)
        .and_then(|bits| bits.checked_add(63))
        .ok_or_else(|| {
            KernelError::invalid(format!("EF low region too large [n={count}, L={bits_l}]"))
        })?;
    let bytes = (low_bits >> 6) << 3;
    if bytes > i32::MAX as u64 {
        return Err(KernelError::invalid(format!(
            "EF low region too large [n={count}, L={bits_l}]"
        )));
    }
    Ok(bytes as usize)
}

/// Decodes a complete Elias-Fano blob starting at `src` into `dest` (up to `max_values` `u64`s).
///
/// Validates the 17-byte header and buffer bounds before reading payload or writing `dest`.
/// When the header encodes `count == 0`, returns `Ok(0)` without dereferencing `dest`.
/// If a corrupt high-bit vector contains fewer than `count` set bits, stops cleanly at
/// `num_high_words` and returns the actual number of decoded values.
///
/// # Safety
/// - `src` must point to a valid readable Elias-Fano blob covering its header, low-bits region,
///   and high-bits region.
/// - When the encoded `count > 0`, `dest` must point to at least `count` writable `u64` slots
///   disjoint from `src`. Neither `src` nor `dest` requires alignment.
pub unsafe fn decode_all(
    tier: Tier,
    src: *const u8,
    max_values: usize,
    dest: *mut u64,
) -> KernelResult<usize> {
    if src.is_null() {
        return Err(KernelError::invalid("EF source pointer is null"));
    }
    if (src as usize).checked_add(EF_HEADER_SIZE).is_none() {
        return Err(KernelError::invalid("EF source header wraps address space"));
    }

    // SAFETY: `src` is non-null, non-wrapping for 17 bytes, and caller guarantees readable header.
    let (sentinel, count_raw, bits_l, universe) = unsafe {
        let sentinel = i32::from_le_bytes(src.cast::<[u8; 4]>().read_unaligned());
        let count_raw = i32::from_le_bytes(src.add(4).cast::<[u8; 4]>().read_unaligned());
        let bits_l = src.add(8).read() as u32;
        let universe = u64::from_le_bytes(src.add(9).cast::<[u8; 8]>().read_unaligned());
        (sentinel, count_raw, bits_l, universe)
    };

    if sentinel != EF_FORMAT_SENTINEL {
        return Err(KernelError::invalid(format!(
            "corrupt posting index: invalid EF sentinel [sentinel={sentinel}]"
        )));
    }
    if count_raw < 0 || (count_raw as usize) > max_values {
        return Err(KernelError::invalid(format!(
            "corrupt posting index: EF value count out of range [count={count_raw}, capacity={max_values}]"
        )));
    }
    if bits_l > 63 {
        return Err(KernelError::invalid(format!(
            "corrupt posting index: invalid EF bitsL [bitsL={bits_l}]"
        )));
    }

    let count = count_raw as usize;
    let low_bytes = ef_low_bytes_aligned(count, bits_l)?;

    let high_part = universe >> bits_l;
    let total_high_bits = (count as u64)
        .checked_add(high_part)
        .and_then(|v| v.checked_add(63))
        .ok_or_else(|| KernelError::invalid("EF index too large"))?;
    let num_high_words_u64 = total_high_bits >> 6;
    if num_high_words_u64 > i32::MAX as u64 {
        return Err(KernelError::invalid("EF index too large"));
    }
    let num_high_words = num_high_words_u64 as usize;

    let high_bytes = num_high_words
        .checked_mul(size_of::<u64>())
        .ok_or_else(|| KernelError::invalid("EF index too large"))?;
    let src_span = EF_HEADER_SIZE
        .checked_add(low_bytes)
        .and_then(|v| v.checked_add(high_bytes))
        .filter(|&v| v <= isize::MAX as usize)
        .ok_or_else(|| KernelError::invalid("EF index too large"))?;
    if (src as usize).checked_add(src_span).is_none() {
        return Err(KernelError::invalid("EF source buffer wraps address space"));
    }

    if count == 0 {
        return Ok(0);
    }

    check_unaligned_region(dest.cast::<u8>(), count, size_of::<u64>(), "EF dest")?;

    // SAFETY: `EF_HEADER_SIZE + low_bytes + high_bytes` was verified above not to overflow.
    let low = unsafe { src.add(EF_HEADER_SIZE) };
    let high = unsafe { low.add(low_bytes) };

    let (_, decoded) = dispatch(
        tier,
        DecodeChunkTask {
            low,
            low_bytes,
            high,
            num_high_words,
            total_count: count,
            bits_l,
            start_word_idx: 0,
            start_output_idx: 0,
            max_words: num_high_words,
            dest,
            capacity: count,
        },
    )?;
    Ok(decoded)
}

/// Decodes a chunk of high-bit words from an Elias-Fano posting list into `dest`.
///
/// Processes up to `max_words` high-bit words starting at `start_word_idx`, stopping before any
/// non-zero high word whose remaining set-bit count (`min(popcount(word), total_count - output_idx)`)
/// exceeds `capacity - written`.
///
/// Returns `(next_word_idx, decoded_count)`. If `written == 0` and the first non-zero word's
/// `chunk_count` exceeds `capacity`, returns `Err(KernelError::invalid(...))` so callers never
/// spin in an infinite loop.
///
/// Note: when `bits_l == 0`, the SIMD expansion fast path may temporarily write scratch values
/// into slots `decoded_count..min(decoded_count + 64, capacity)` within `dest[0..capacity]`;
/// it never writes past `dest[capacity]`.
///
/// # Safety
/// - `low` must be readable for `low_bytes` bytes whenever `low_bytes > 0`.
/// - `high` must be readable for `num_high_words * 8` bytes whenever `num_high_words > 0`.
/// - `dest` must be writable for `capacity * 8` bytes whenever `capacity > 0`, and disjoint from
///   `low` and `high`. None of `low`, `high`, or `dest` require alignment.
#[allow(clippy::too_many_arguments)]
pub unsafe fn decode_chunk(
    tier: Tier,
    low: *const u8,
    low_bytes: usize,
    high: *const u8,
    num_high_words: usize,
    total_count: usize,
    bits_l: u32,
    start_word_idx: usize,
    start_output_idx: usize,
    max_words: usize,
    dest: *mut u64,
    capacity: usize,
) -> KernelResult<(usize, usize)> {
    if bits_l > 63 {
        return Err(KernelError::invalid(format!(
            "corrupt posting index: invalid EF bitsL [bitsL={bits_l}]"
        )));
    }
    if num_high_words > i32::MAX as usize {
        return Err(KernelError::invalid("EF index too large"));
    }
    if total_count > i32::MAX as usize {
        return Err(KernelError::invalid(format!(
            "EF total count out of range [total_count={total_count}]"
        )));
    }
    if capacity > i32::MAX as usize {
        return Err(KernelError::invalid(format!(
            "EF capacity out of range [capacity={capacity}]"
        )));
    }
    if start_word_idx > num_high_words {
        return Err(KernelError::invalid(format!(
            "EF start word out of range [start_word_idx={start_word_idx}, num_high_words={num_high_words}]"
        )));
    }
    if start_output_idx > total_count {
        return Err(KernelError::invalid(format!(
            "EF start output index out of range [start_output_idx={start_output_idx}, total_count={total_count}]"
        )));
    }

    let required_low_bytes = ef_low_bytes_aligned(total_count, bits_l)?;
    if low_bytes < required_low_bytes {
        return Err(KernelError::invalid(format!(
            "EF low region truncated [low_bytes={low_bytes}, required={required_low_bytes}]"
        )));
    }
    if low_bytes > 0 {
        check_unaligned_region(low, low_bytes, 1, "EF low")?;
    }
    if num_high_words > 0 {
        check_unaligned_region(high, num_high_words, size_of::<u64>(), "EF high")?;
    }
    if capacity > 0 {
        check_unaligned_region(dest.cast::<u8>(), capacity, size_of::<u64>(), "EF dest")?;
    }

    if start_word_idx == num_high_words || start_output_idx == total_count || max_words == 0 {
        return Ok((start_word_idx, 0));
    }

    dispatch(
        tier,
        DecodeChunkTask {
            low,
            low_bytes,
            high,
            num_high_words,
            total_count,
            bits_l,
            start_word_idx,
            start_output_idx,
            max_words,
            dest,
            capacity,
        },
    )
}

#[inline(always)]
fn check_unaligned_region(
    ptr: *const u8,
    len: usize,
    elem_size: usize,
    what: &str,
) -> KernelResult<()> {
    if ptr.is_null() {
        return Err(KernelError::invalid(format!("{what} pointer is null")));
    }
    let bytes = len
        .checked_mul(elem_size)
        .filter(|&b| b <= isize::MAX as usize)
        .ok_or_else(|| KernelError::invalid(format!("{what} length overflows [len={len}]")))?;
    if (ptr as usize).checked_add(bytes).is_none() {
        return Err(KernelError::invalid(format!(
            "{what} buffer wraps address space [address={ptr:p}, len={len}]"
        )));
    }
    Ok(())
}

struct DecodeChunkTask {
    low: *const u8,
    low_bytes: usize,
    high: *const u8,
    num_high_words: usize,
    total_count: usize,
    bits_l: u32,
    start_word_idx: usize,
    start_output_idx: usize,
    max_words: usize,
    dest: *mut u64,
    capacity: usize,
}

impl SimdTask for DecodeChunkTask {
    type Output = KernelResult<(usize, usize)>;

    #[inline(always)]
    fn run<S: Simd>(self, simd: S) -> KernelResult<(usize, usize)> {
        let end_word = self
            .num_high_words
            .min(self.start_word_idx.saturating_add(self.max_words));
        let bits_l = self.bits_l;
        // SAFETY: caller validated all pointers, sizes, and `bits_l <= 63`.
        unsafe {
            match bits_l {
                0 => decode_l0(
                    simd,
                    self.high,
                    end_word,
                    self.total_count,
                    self.start_word_idx,
                    self.start_output_idx,
                    self.dest,
                    self.capacity,
                ),
                8 => decode_tiled_with(simd, &self, end_word, FlushU8),
                16 => decode_tiled_with(simd, &self, end_word, FlushU16),
                32 => decode_tiled_with(simd, &self, end_word, FlushU32),
                1..=7 if S::HAS_SHUFFLE => {
                    let phase = ((self.start_output_idx as u64) * (bits_l as u64)) & 7;
                    let cfg = if phase == 0 {
                        SHUFFLE_LE15_P0[bits_l as usize]
                    } else {
                        build_shuffle_8x32_const(phase, bits_l)
                    };
                    decode_tiled_with(
                        simd,
                        &self,
                        end_word,
                        FlushBitsLe7 {
                            idx_lo: u8x16::from_array(cfg.idx_lo),
                            idx_hi: u8x16::from_array(cfg.idx_hi),
                            shifts: u32x8::from_array(cfg.shifts),
                            mask: (1u32 << bits_l) - 1,
                        },
                    )
                }
                9..=15 if S::HAS_SHUFFLE => {
                    let phase = ((self.start_output_idx as u64) * (bits_l as u64)) & 7;
                    let cfg = if phase == 0 {
                        SHUFFLE_LE15_P0[bits_l as usize]
                    } else {
                        build_shuffle_8x32_const(phase, bits_l)
                    };
                    decode_tiled_with(
                        simd,
                        &self,
                        end_word,
                        FlushBits9To15 {
                            idx_lo: u8x16::from_array(cfg.idx_lo),
                            idx_hi: u8x16::from_array(cfg.idx_hi),
                            shifts: u32x8::from_array(cfg.shifts),
                            mask: (1u32 << bits_l) - 1,
                        },
                    )
                }
                17..=25 if S::HAS_SHUFFLE => {
                    let phase = ((self.start_output_idx as u64) * (bits_l as u64)) & 7;
                    let flusher = if phase == 0 {
                        let cfg = SHUFFLE_17_25_P0[(bits_l - 17) as usize];
                        FlushBits17To25 {
                            idx_lo: u8x16::from_array(cfg.idx_lo),
                            idx_hi: u8x16::from_array(cfg.idx_hi),
                            shifts: u32x8::from_array(cfg.shifts),
                            mask: (1u32 << bits_l) - 1,
                            mid_byte: cfg.mid_byte as usize,
                        }
                    } else {
                        let mid_bit = phase + 4 * (bits_l as u64);
                        let mid_byte = (mid_bit >> 3) as usize;
                        let (idx_lo, s_lo) = build_shuffle_4x32_const(phase, bits_l);
                        let (idx_hi, s_hi) = build_shuffle_4x32_const(mid_bit & 7, bits_l);
                        FlushBits17To25 {
                            idx_lo: u8x16::from_array(idx_lo),
                            idx_hi: u8x16::from_array(idx_hi),
                            shifts: u32x8::from_array([
                                s_lo[0], s_lo[1], s_lo[2], s_lo[3], s_hi[0], s_hi[1], s_hi[2],
                                s_hi[3],
                            ]),
                            mask: (1u32 << bits_l) - 1,
                            mid_byte,
                        }
                    };
                    decode_tiled_with(simd, &self, end_word, flusher)
                }
                26..=57 if S::HAS_SHUFFLE && S::HAS_I64_ORDER => {
                    let phase = ((self.start_output_idx as u64) * (bits_l as u64)) & 7;
                    let cfg = if phase == 0 {
                        SHUFFLE_26_57_P0[(bits_l - 26) as usize]
                    } else {
                        build_shuffle_26_57_const(phase, bits_l)
                    };
                    decode_tiled_with(
                        simd,
                        &self,
                        end_word,
                        FlushBits26To57 {
                            idx: u8x64::from_array(cfg.idx),
                            shifts: u64x8::from_array(cfg.shifts),
                            mask: (1u64 << bits_l) - 1,
                            pair_byte: [
                                cfg.pair_byte[0] as usize,
                                cfg.pair_byte[1] as usize,
                                cfg.pair_byte[2] as usize,
                                cfg.pair_byte[3] as usize,
                            ],
                        },
                    )
                }
                1..=57 => {
                    let phase = ((self.start_output_idx as u64) * (bits_l as u64)) & 7;
                    let l64 = bits_l as u64;
                    let mut rel_byte = [0usize; 8];
                    let mut shifts = [0u32; 8];
                    let mut k = 0usize;
                    while k < 8 {
                        let bit_k = phase + (k as u64) * l64;
                        rel_byte[k] = (bit_k >> 3) as usize;
                        shifts[k] = (bit_k & 7) as u32;
                        k += 1;
                    }
                    decode_tiled_with(
                        simd,
                        &self,
                        end_word,
                        FlushScalar1To57 { rel_byte, shifts, mask: (1u64 << bits_l) - 1 },
                    )
                }
                58..=63 if S::HAS_I64_ORDER => {
                    let phase = ((self.start_output_idx as u64) * (bits_l as u64)) & 7;
                    let l64 = bits_l as u64;
                    let mut rel_byte = [0usize; 8];
                    let mut shifts_arr = [0u64; 8];
                    let mut inv_arr = [0u64; 8];
                    let mut k = 0usize;
                    while k < 8 {
                        let bit_k = phase + (k as u64) * l64;
                        rel_byte[k] = (bit_k >> 3) as usize;
                        let s = bit_k & 7;
                        shifts_arr[k] = s;
                        inv_arr[k] = 63 - s;
                        k += 1;
                    }
                    decode_tiled_with(
                        simd,
                        &self,
                        end_word,
                        FlushBits58To63 {
                            rel_byte,
                            shifts: u64x8::from_array(shifts_arr),
                            inv_shifts: u64x8::from_array(inv_arr),
                            mask: (1u64 << bits_l) - 1,
                        },
                    )
                }
                _ => decode_tiled_with(
                    simd,
                    &self,
                    end_word,
                    FlushScalar58To63 { mask: (1u64 << bits_l) - 1 },
                ),
            }
        }
    }
}

/// Fast path for `bits_l == 0`: no low bits, no shift, write directly to `dest` with zero tile buffer.
#[inline(always)]
#[allow(clippy::too_many_arguments)]
unsafe fn decode_l0<S: Simd>(
    simd: S,
    high: *const u8,
    end_word: usize,
    total_count: usize,
    start_word_idx: usize,
    start_output_idx: usize,
    dest: *mut u64,
    capacity: usize,
) -> KernelResult<(usize, usize)> {
    let mut w = start_word_idx;
    let mut output_idx = start_output_idx;
    let mut written = 0usize;

    while w < end_word && output_idx < total_count && (written < capacity || written == 0) {
        // SAFETY: `w < end_word <= num_high_words`.
        let word = unsafe {
            high.add(w * size_of::<u64>())
                .cast::<u64>()
                .read_unaligned()
        };
        if word == 0 {
            w += 1;
            continue;
        }
        let remaining_total = total_count - output_idx;
        let pop = word.count_ones() as usize;
        let chunk_count = pop.min(remaining_total);
        let remaining_cap = capacity - written;
        if chunk_count > remaining_cap {
            if written == 0 {
                return Err(KernelError::invalid(format!(
                    "EF decode capacity too small for high word [chunk_count={chunk_count}, capacity={capacity}]"
                )));
            }
            break;
        }
        let base = (w as u64).wrapping_mul(64).wrapping_sub(output_idx as u64);

        // SAFETY: when `remaining_cap >= 64 && remaining_total >= 64`, `dest.add(written)` has
        // at least 64 writable slots so the 8-wide byte expansion can write straight to `dest`.
        // Otherwise `expand_high_word_exact` writes strictly within `dest[written..written + chunk_count]`.
        unsafe {
            if remaining_cap >= 64 && remaining_total >= 64 {
                expand_high_word_slack64(simd, word, pop, chunk_count, base, dest.add(written));
            } else {
                expand_high_word_exact(simd, word, pop, chunk_count, base, dest.add(written));
            }
        }
        written += chunk_count;
        output_idx += chunk_count;
        w += 1;
    }

    Ok((w, written))
}

/// Trait implemented by each specialized low-bit flusher, keeping every flush loop compact,
/// zero-dispatch, and free of inactive variant register pressure.
trait LowFlusher {
    /// Fuses `count` unshifted high values in `high_tile[0..count]` with low bits at ordinals
    /// `start_idx..start_idx + count` and writes `(high << bits_l) | low` to `dest[0..count]`.
    ///
    /// # Safety
    /// - `high_tile` is 64-byte aligned and initialized for `count` `u64`s.
    /// - `dest` has room for `count` writable `u64`s (unaligned allowed).
    /// - `low` is readable for `low_bytes` bytes covering all bits of `start_idx..start_idx + count`.
    #[allow(clippy::too_many_arguments)]
    unsafe fn flush<S: Simd>(
        &self,
        simd: S,
        low: *const u8,
        low_bytes: usize,
        bits_l: u32,
        high_tile: *const u64,
        start_idx: usize,
        count: usize,
        dest: *mut u64,
    );
}

/// Single-pass L1-tiled decoder specialized over a `LowFlusher`, with one single flush callsite
/// and zero `_memcpy` carry calls.
#[inline(always)]
unsafe fn decode_tiled_with<S: Simd, F: LowFlusher>(
    simd: S,
    task: &DecodeChunkTask,
    end_word: usize,
    flusher: F,
) -> KernelResult<(usize, usize)> {
    let mut high_tile_buf = MaybeUninit::<HighTile>::uninit();
    let high_tile_ptr = high_tile_buf.as_mut_ptr().cast::<u64>();

    let low = task.low;
    let low_bytes = task.low_bytes;
    let high = task.high;
    let total_count = task.total_count;
    let bits_l = task.bits_l;
    let start_output_idx = task.start_output_idx;
    let dest = task.dest;
    let capacity = task.capacity;

    let mut w = task.start_word_idx;
    let mut output_idx = start_output_idx;
    let mut written = 0usize;
    let mut flushed = 0usize;
    let mut tile_len = 0usize;

    let mut is_done = false;
    loop {
        while w < end_word
            && output_idx < total_count
            && (written < capacity || written == 0)
            && tile_len < FLUSH_THRESHOLD
        {
            // SAFETY: `w < end_word <= num_high_words`.
            let word = unsafe {
                high.add(w * size_of::<u64>())
                    .cast::<u64>()
                    .read_unaligned()
            };
            if word == 0 {
                w += 1;
                continue;
            }
            let pop = word.count_ones() as usize;
            let chunk_count = pop.min(total_count - output_idx);
            if chunk_count > capacity - written {
                if written == 0 {
                    return Err(KernelError::invalid(format!(
                        "EF decode capacity too small for high word [chunk_count={chunk_count}, capacity={capacity}]"
                    )));
                }
                is_done = true;
                break;
            }
            let base = (w as u64).wrapping_mul(64).wrapping_sub(output_idx as u64);
            // SAFETY: `tile_len < FLUSH_THRESHOLD == 192` and `TILE_CAP == 264`, so
            // `high_tile_ptr.add(tile_len)` has at least `264 - 191 = 73 >= 64` writable slots.
            unsafe {
                expand_high_word_slack64(
                    simd,
                    word,
                    pop,
                    chunk_count,
                    base,
                    high_tile_ptr.add(tile_len),
                );
            }
            tile_len += chunk_count;
            output_idx += chunk_count;
            written += chunk_count;
            w += 1;
        }

        if tile_len == 0 {
            break;
        }

        let is_mid_flush = !is_done
            && tile_len >= FLUSH_THRESHOLD
            && w < end_word
            && output_idx < total_count
            && written < capacity;
        let flush_n = if is_mid_flush {
            tile_len & !7
        } else {
            tile_len
        };

        // SAFETY: `high_tile[0..flush_n]` is initialized, `flushed + flush_n <= written <= capacity`,
        // and `flushed` is always a multiple of 8 so bit phase is invariant across flushes.
        unsafe {
            flusher.flush(
                simd,
                low,
                low_bytes,
                bits_l,
                high_tile_ptr,
                start_output_idx + flushed,
                flush_n,
                dest.add(flushed),
            );
        }
        flushed += flush_n;

        if !is_mid_flush {
            break;
        }

        // Copy the 0..=7 carry elements with a statically bounded loop so LLVM never emits a
        // `_memcpy` library call (which would spill all live SIMD registers on every tile flush).
        let carry = tile_len & 7;
        let mut c = 0usize;
        while c < carry {
            // SAFETY: `flush_n + c < tile_len < TILE_CAP` and `c < 8 <= flush_n`.
            unsafe {
                high_tile_ptr
                    .add(c)
                    .write(high_tile_ptr.add(flush_n + c).read());
            }
            c += 1;
        }
        tile_len = carry;
    }

    Ok((w, written))
}

/// Expands all set bits of `word` into unshifted high values `base + bit[j] - j` directly into
/// `dst`, using `EF_DELTA8` with zero intermediate `bit_pos` buffer and zero store-forwarding stall.
///
/// # Safety
/// `dst` must have room for at least **64** writable `u64` elements (no alignment requirement).
/// Only `dst[0..chunk_count]` are guaranteed to hold the desired values; slots `chunk_count..64`
/// may be overwritten as scratch.
#[inline(always)]
unsafe fn expand_high_word_slack64<S: Simd>(
    _simd: S,
    word: u64,
    pop: usize,
    chunk_count: usize,
    base: u64,
    dst: *mut u64,
) {
    // All-ones word (dense cluster / repeated high value): bit[j] == j, so high[j] == base.
    if word == u64::MAX {
        let v = u64x8::splat(base);
        let mut j = 0usize;
        while j + 8 <= chunk_count {
            // SAFETY: `j + 8 <= chunk_count <= 64`.
            unsafe { dst.add(j).cast::<u64x8>().write_unaligned(v) };
            j += 8;
        }
        while j < chunk_count {
            // SAFETY: `j < chunk_count <= 64`.
            unsafe { dst.add(j).write_unaligned(base) };
            j += 1;
        }
        return;
    }

    // Sparse fast path on non-AVX-512 tiers (tzcnt/blsr costs ~2 cycles/bit vs 8 bytes).
    if S::REGISTER_BYTES < AVX512_REGISTER_BYTES && pop <= 4 {
        let mut bits = word;
        let mut b = base;
        let mut j = 0usize;
        while j < chunk_count {
            let trail = bits.trailing_zeros() as u64;
            // SAFETY: `j < chunk_count <= 64`.
            unsafe { dst.add(j).write_unaligned(b.wrapping_add(trail)) };
            b = b.wrapping_sub(1);
            bits &= bits - 1;
            j += 1;
        }
        return;
    }

    // Dense direct SIMD path via `EF_DELTA8`: for each byte, `deltas[j] = bit_pos[j] - j`.
    // Writing 8 lanes at `dst.add(written)` stays within `dst[0..64]` because the first 7 bytes
    // emit at most 56 bits, so byte 7 writes at `<= 56 + 8 = 64`.
    #[cfg(target_arch = "aarch64")]
    let mut byte_counts = {
        use std::arch::aarch64::{vcnt_u8, vcreate_u8, vget_lane_u64, vreinterpret_u64_u8};
        // SAFETY: NEON is baseline on AArch64; register-only `cnt.8b` counts all 8 bytes in 1 op.
        unsafe { vget_lane_u64::<0>(vreinterpret_u64_u8(vcnt_u8(vcreate_u8(word)))) }
    };

    let mut cur_base = base;
    let mut written = 0usize;
    let mut rem = word;
    let mut b = 0usize;
    while b < 8 {
        let byte = (rem & 0xFF) as usize;
        rem >>= 8;
        #[cfg(target_arch = "aarch64")]
        let c = {
            let c = (byte_counts & 0xFF) as usize;
            byte_counts >>= 8;
            c
        };
        #[cfg(not(target_arch = "aarch64"))]
        let c = if S::HAS_SHUFFLE {
            (byte as u8).count_ones() as usize
        } else {
            POPCOUNT8[byte] as usize
        };

        if byte != 0 {
            // SAFETY: `byte < 256` and `written <= 56`, so `written + 8 <= 64`.
            unsafe {
                let deltas = u8x8::from_array(*EF_DELTA8.0.get_unchecked(byte));
                let highs = u64x8::splat(cur_base) + deltas.cast::<u64>();
                dst.add(written).cast::<u64x8>().write_unaligned(highs);
            }
            written += c;
            cur_base = cur_base.wrapping_add((8 - c) as u64);
        } else {
            cur_base = cur_base.wrapping_add(8);
        }
        b += 1;
    }
}

/// Exact-bounds variant for the final `< 64` elements of `L == 0` so no slot past `chunk_count`
/// is ever touched, with zero scratch buffer and zero `_memcpy` calls.
///
/// # Safety
/// `dst` must have room for `chunk_count` writable `u64`s.
#[inline(always)]
unsafe fn expand_high_word_exact<S: Simd>(
    _simd: S,
    word: u64,
    pop: usize,
    chunk_count: usize,
    base: u64,
    dst: *mut u64,
) {
    if word == u64::MAX {
        let v = u64x8::splat(base);
        let mut j = 0usize;
        while j + 8 <= chunk_count {
            // SAFETY: `j + 8 <= chunk_count`.
            unsafe { dst.add(j).cast::<u64x8>().write_unaligned(v) };
            j += 8;
        }
        while j < chunk_count {
            // SAFETY: `j < chunk_count`.
            unsafe { dst.add(j).write_unaligned(base) };
            j += 1;
        }
        return;
    }
    if S::REGISTER_BYTES < AVX512_REGISTER_BYTES && pop <= 4 {
        let mut bits = word;
        let mut b = base;
        let mut j = 0usize;
        while j < chunk_count {
            let trail = bits.trailing_zeros() as u64;
            // SAFETY: `j < chunk_count`.
            unsafe { dst.add(j).write_unaligned(b.wrapping_add(trail)) };
            b = b.wrapping_sub(1);
            bits &= bits - 1;
            j += 1;
        }
        return;
    }

    #[cfg(target_arch = "aarch64")]
    let mut byte_counts = {
        use std::arch::aarch64::{vcnt_u8, vcreate_u8, vget_lane_u64, vreinterpret_u64_u8};
        // SAFETY: NEON is baseline on AArch64; register-only `cnt.8b`.
        unsafe { vget_lane_u64::<0>(vreinterpret_u64_u8(vcnt_u8(vcreate_u8(word)))) }
    };

    let mut cur_base = base;
    let mut written = 0usize;
    let mut rem = word;
    let mut b = 0usize;
    while b < 8 {
        let byte = (rem & 0xFF) as usize;
        rem >>= 8;
        #[cfg(target_arch = "aarch64")]
        let c = {
            let c = (byte_counts & 0xFF) as usize;
            byte_counts >>= 8;
            c
        };
        #[cfg(not(target_arch = "aarch64"))]
        let c = if S::HAS_SHUFFLE {
            (byte as u8).count_ones() as usize
        } else {
            POPCOUNT8[byte] as usize
        };

        if byte != 0 {
            let rem_out = chunk_count - written;
            let take = c.min(rem_out);
            // SAFETY: `byte < 256`, and all writes stay within `dst[0..chunk_count]`.
            unsafe {
                let entry = EF_DELTA8.0.get_unchecked(byte);
                if rem_out >= 8 && take == c {
                    let deltas = u8x8::from_array(*entry);
                    let highs = u64x8::splat(cur_base) + deltas.cast::<u64>();
                    dst.add(written).cast::<u64x8>().write_unaligned(highs);
                } else {
                    let mut k = 0usize;
                    while k < take {
                        let delta = *entry.get_unchecked(k) as u64;
                        dst.add(written + k)
                            .write_unaligned(cur_base.wrapping_add(delta));
                        k += 1;
                    }
                }
            }
            written += take;
            if written >= chunk_count {
                return;
            }
            cur_base = cur_base.wrapping_add((8 - c) as u64);
        } else {
            cur_base = cur_base.wrapping_add(8);
        }
        b += 1;
    }
}

struct FlushU8;

impl LowFlusher for FlushU8 {
    #[inline(always)]
    unsafe fn flush<S: Simd>(
        &self,
        _simd: S,
        low: *const u8,
        _low_bytes: usize,
        _bits_l: u32,
        high_tile: *const u64,
        start_idx: usize,
        count: usize,
        dest: *mut u64,
    ) {
        // SAFETY: `start_idx + count <= total_count <= low_bytes`.
        unsafe {
            let p = low.add(start_idx);
            let mut i = 0usize;
            while i + 16 <= count {
                let bytes16 = p.add(i).cast::<u8x16>().read_unaligned();
                let lo8: u8x8 = simd_swizzle!(bytes16, [0, 1, 2, 3, 4, 5, 6, 7]);
                let hi8: u8x8 = simd_swizzle!(bytes16, [8, 9, 10, 11, 12, 13, 14, 15]);
                let h0 = high_tile.add(i).cast::<u64x8>().read();
                let h1 = high_tile.add(i + 8).cast::<u64x8>().read();
                let out0 = (h0 << u64x8::splat(8)) | lo8.cast::<u64>();
                let out1 = (h1 << u64x8::splat(8)) | hi8.cast::<u64>();
                dest.add(i).cast::<u64x8>().write_unaligned(out0);
                dest.add(i + 8).cast::<u64x8>().write_unaligned(out1);
                i += 16;
            }
            if i + 8 <= count {
                let lo8 = p.add(i).cast::<u8x8>().read_unaligned();
                let h0 = high_tile.add(i).cast::<u64x8>().read();
                let out0 = (h0 << u64x8::splat(8)) | lo8.cast::<u64>();
                dest.add(i).cast::<u64x8>().write_unaligned(out0);
                i += 8;
            }
            while i < count {
                let h = high_tile.add(i).read();
                let l = p.add(i).read() as u64;
                dest.add(i).write_unaligned(h.wrapping_shl(8) | l);
                i += 1;
            }
        }
    }
}

struct FlushU16;

impl LowFlusher for FlushU16 {
    #[inline(always)]
    unsafe fn flush<S: Simd>(
        &self,
        _simd: S,
        low: *const u8,
        _low_bytes: usize,
        _bits_l: u32,
        high_tile: *const u64,
        start_idx: usize,
        count: usize,
        dest: *mut u64,
    ) {
        // SAFETY: `2 * (start_idx + count) <= 2 * total_count <= low_bytes`.
        unsafe {
            let p = low.add(start_idx * 2);
            let mut i = 0usize;
            while i + 8 <= count {
                let lo16 = p.add(i * 2).cast::<u16x8>().read_unaligned();
                let h0 = high_tile.add(i).cast::<u64x8>().read();
                let out0 = (h0 << u64x8::splat(16)) | lo16.cast::<u64>();
                dest.add(i).cast::<u64x8>().write_unaligned(out0);
                i += 8;
            }
            while i < count {
                let h = high_tile.add(i).read();
                let l = p.add(i * 2).cast::<u16>().read_unaligned() as u64;
                dest.add(i).write_unaligned(h.wrapping_shl(16) | l);
                i += 1;
            }
        }
    }
}

struct FlushU32;

impl LowFlusher for FlushU32 {
    #[inline(always)]
    unsafe fn flush<S: Simd>(
        &self,
        _simd: S,
        low: *const u8,
        _low_bytes: usize,
        _bits_l: u32,
        high_tile: *const u64,
        start_idx: usize,
        count: usize,
        dest: *mut u64,
    ) {
        // SAFETY: `4 * (start_idx + count) <= 4 * total_count <= low_bytes`.
        unsafe {
            let p = low.add(start_idx * 4);
            let mut i = 0usize;
            while i + 8 <= count {
                let lo32 = p.add(i * 4).cast::<u32x8>().read_unaligned();
                let h0 = high_tile.add(i).cast::<u64x8>().read();
                let out0 = (h0 << u64x8::splat(32)) | lo32.cast::<u64>();
                dest.add(i).cast::<u64x8>().write_unaligned(out0);
                i += 8;
            }
            while i < count {
                let h = high_tile.add(i).read();
                let l = p.add(i * 4).cast::<u32>().read_unaligned() as u64;
                dest.add(i).write_unaligned(h.wrapping_shl(32) | l);
                i += 1;
            }
        }
    }
}

struct FlushBitsLe7 {
    idx_lo: u8x16,
    idx_hi: u8x16,
    shifts: u32x8,
    mask: u32,
}

impl LowFlusher for FlushBitsLe7 {
    #[inline(always)]
    unsafe fn flush<S: Simd>(
        &self,
        simd: S,
        low: *const u8,
        low_bytes: usize,
        bits_l: u32,
        high_tile: *const u64,
        start_idx: usize,
        count: usize,
        dest: *mut u64,
    ) {
        let l_usize = bits_l.max(1) as usize;
        let b0 = (start_idx as u64) * (bits_l as u64);
        let base_byte = (b0 >> 3) as usize;
        let total_groups = count / 8;
        let safe_groups = if low_bytes >= base_byte + 8 {
            ((low_bytes - base_byte - 8) / l_usize + 1).min(total_groups)
        } else {
            0
        };
        let shift_l = u64x8::splat(bits_l as u64);
        let mask32 = u32x8::splat(self.mask);
        let idx32: u8x32 = simd_swizzle!(
            self.idx_lo,
            self.idx_hi,
            [
                0, 1, 2, 3, 4, 5, 6, 7, 8, 9, 10, 11, 12, 13, 14, 15, 16, 17, 18, 19, 20, 21, 22,
                23, 24, 25, 26, 27, 28, 29, 30, 31,
            ]
        );
        let mut i = 0usize;
        // SAFETY: for `g < safe_groups`, `base_byte + g * L + 8 <= low_bytes`.
        unsafe {
            let mut p = low.add(base_byte);
            for _ in 0..safe_groups {
                let word = p.cast::<u64>().read_unaligned();
                let tables: u8x32 = transmute(u64x4::from_array([word, 0, word, 0]));
                let raw32: u32x8 = transmute(simd.shuffle_256(tables, idx32));
                let low32 = (raw32 >> self.shifts) & mask32;
                let highs = high_tile.add(i).cast::<u64x8>().read();
                let merged = (highs << shift_l) | low32.cast::<u64>();
                dest.add(i).cast::<u64x8>().write_unaligned(merged);
                p = p.add(l_usize);
                i += 8;
            }
            flush_tail_word_pair(
                low,
                bits_l,
                self.mask as u64,
                high_tile,
                start_idx,
                i,
                count,
                dest,
            );
        }
    }
}

struct FlushBits9To15 {
    idx_lo: u8x16,
    idx_hi: u8x16,
    shifts: u32x8,
    mask: u32,
}

impl LowFlusher for FlushBits9To15 {
    #[inline(always)]
    unsafe fn flush<S: Simd>(
        &self,
        simd: S,
        low: *const u8,
        low_bytes: usize,
        bits_l: u32,
        high_tile: *const u64,
        start_idx: usize,
        count: usize,
        dest: *mut u64,
    ) {
        let l_usize = bits_l.max(1) as usize;
        let b0 = (start_idx as u64) * (bits_l as u64);
        let base_byte = (b0 >> 3) as usize;
        let total_groups = count / 8;
        let safe_groups = if low_bytes >= base_byte + 16 {
            ((low_bytes - base_byte - 16) / l_usize + 1).min(total_groups)
        } else {
            0
        };
        let shift_l = u64x8::splat(bits_l as u64);
        let mask32 = u32x8::splat(self.mask);
        let idx32: u8x32 = simd_swizzle!(
            self.idx_lo,
            self.idx_hi,
            [
                0, 1, 2, 3, 4, 5, 6, 7, 8, 9, 10, 11, 12, 13, 14, 15, 16, 17, 18, 19, 20, 21, 22,
                23, 24, 25, 26, 27, 28, 29, 30, 31,
            ]
        );
        let mut i = 0usize;
        // SAFETY: for `g < safe_groups`, `base_byte + g * L + 16 <= low_bytes`.
        unsafe {
            let mut p = low.add(base_byte);
            for _ in 0..safe_groups {
                let bytes = p.cast::<u8x16>().read_unaligned();
                let tables: u8x32 = simd_swizzle!(
                    bytes,
                    bytes,
                    [
                        0, 1, 2, 3, 4, 5, 6, 7, 8, 9, 10, 11, 12, 13, 14, 15, 16, 17, 18, 19, 20,
                        21, 22, 23, 24, 25, 26, 27, 28, 29, 30, 31,
                    ]
                );
                let raw32: u32x8 = transmute(simd.shuffle_256(tables, idx32));
                let low32 = (raw32 >> self.shifts) & mask32;
                let highs = high_tile.add(i).cast::<u64x8>().read();
                let merged = (highs << shift_l) | low32.cast::<u64>();
                dest.add(i).cast::<u64x8>().write_unaligned(merged);
                p = p.add(l_usize);
                i += 8;
            }
            flush_tail_word_pair(
                low,
                bits_l,
                self.mask as u64,
                high_tile,
                start_idx,
                i,
                count,
                dest,
            );
        }
    }
}

struct FlushBits17To25 {
    idx_lo: u8x16,
    idx_hi: u8x16,
    shifts: u32x8,
    mask: u32,
    mid_byte: usize,
}

impl LowFlusher for FlushBits17To25 {
    #[inline(always)]
    unsafe fn flush<S: Simd>(
        &self,
        simd: S,
        low: *const u8,
        low_bytes: usize,
        bits_l: u32,
        high_tile: *const u64,
        start_idx: usize,
        count: usize,
        dest: *mut u64,
    ) {
        let l_usize = bits_l.max(1) as usize;
        let b0 = (start_idx as u64) * (bits_l as u64);
        let base_byte = (b0 >> 3) as usize;
        let total_groups = count / 8;
        let span = self.mid_byte + 16;
        let safe_groups = if low_bytes >= base_byte + span {
            ((low_bytes - base_byte - span) / l_usize + 1).min(total_groups)
        } else {
            0
        };
        let shift_l = u64x8::splat(bits_l as u64);
        let mask32 = u32x8::splat(self.mask);
        let idx32: u8x32 = simd_swizzle!(
            self.idx_lo,
            self.idx_hi,
            [
                0, 1, 2, 3, 4, 5, 6, 7, 8, 9, 10, 11, 12, 13, 14, 15, 16, 17, 18, 19, 20, 21, 22,
                23, 24, 25, 26, 27, 28, 29, 30, 31,
            ]
        );
        let mid_byte = self.mid_byte;
        let mut i = 0usize;
        // SAFETY: for `g < safe_groups`, `base_byte + g * L + mid_byte + 16 <= low_bytes`.
        unsafe {
            let mut p = low.add(base_byte);
            for _ in 0..safe_groups {
                let bytes_lo = p.cast::<u8x16>().read_unaligned();
                let bytes_hi = p.add(mid_byte).cast::<u8x16>().read_unaligned();
                let tables: u8x32 = simd_swizzle!(
                    bytes_lo,
                    bytes_hi,
                    [
                        0, 1, 2, 3, 4, 5, 6, 7, 8, 9, 10, 11, 12, 13, 14, 15, 16, 17, 18, 19, 20,
                        21, 22, 23, 24, 25, 26, 27, 28, 29, 30, 31,
                    ]
                );
                let raw32: u32x8 = transmute(simd.shuffle_256(tables, idx32));
                let low32 = (raw32 >> self.shifts) & mask32;
                let highs = high_tile.add(i).cast::<u64x8>().read();
                let merged = (highs << shift_l) | low32.cast::<u64>();
                dest.add(i).cast::<u64x8>().write_unaligned(merged);
                p = p.add(l_usize);
                i += 8;
            }
            flush_tail_word_pair(
                low,
                bits_l,
                self.mask as u64,
                high_tile,
                start_idx,
                i,
                count,
                dest,
            );
        }
    }
}

struct FlushBits26To57 {
    idx: u8x64,
    shifts: u64x8,
    mask: u64,
    pair_byte: [usize; 4],
}

impl LowFlusher for FlushBits26To57 {
    #[inline(always)]
    unsafe fn flush<S: Simd>(
        &self,
        simd: S,
        low: *const u8,
        low_bytes: usize,
        bits_l: u32,
        high_tile: *const u64,
        start_idx: usize,
        count: usize,
        dest: *mut u64,
    ) {
        let l_usize = bits_l.max(1) as usize;
        let b0 = (start_idx as u64) * (bits_l as u64);
        let base_byte = (b0 >> 3) as usize;
        let total_groups = count / 8;
        let [pb0, pb1, pb2, pb3] = self.pair_byte;
        let span = pb3 + 16;
        let safe_groups = if low_bytes >= base_byte + span {
            ((low_bytes - base_byte - span) / l_usize + 1).min(total_groups)
        } else {
            0
        };
        let shift_l = u64x8::splat(bits_l as u64);
        let mask64 = u64x8::splat(self.mask);
        let mut i = 0usize;
        // SAFETY: `pb0 <= pb1 <= pb2 <= pb3` and for `g < safe_groups`,
        // `base_byte + g * L + pb3 + 16 <= low_bytes`.
        unsafe {
            let mut p = low.add(base_byte);
            for _ in 0..safe_groups {
                let b0 = p.add(pb0).cast::<u8x16>().read_unaligned();
                let b1 = p.add(pb1).cast::<u8x16>().read_unaligned();
                let b2 = p.add(pb2).cast::<u8x16>().read_unaligned();
                let b3 = p.add(pb3).cast::<u8x16>().read_unaligned();
                let packed: u8x64 = transmute([b0, b1, b2, b3]);
                let shuffled = simd.shuffle_lanes(packed, self.idx);
                let raw64: u64x8 = transmute(shuffled);
                let lows = (raw64 >> self.shifts) & mask64;
                let highs = high_tile.add(i).cast::<u64x8>().read();
                let merged = (highs << shift_l) | lows;
                dest.add(i).cast::<u64x8>().write_unaligned(merged);
                p = p.add(l_usize);
                i += 8;
            }
            flush_tail_word_pair(low, bits_l, self.mask, high_tile, start_idx, i, count, dest);
        }
    }
}

struct FlushBits58To63 {
    rel_byte: [usize; 8],
    shifts: u64x8,
    inv_shifts: u64x8,
    mask: u64,
}

impl LowFlusher for FlushBits58To63 {
    #[inline(always)]
    unsafe fn flush<S: Simd>(
        &self,
        _simd: S,
        low: *const u8,
        low_bytes: usize,
        bits_l: u32,
        high_tile: *const u64,
        start_idx: usize,
        count: usize,
        dest: *mut u64,
    ) {
        let l_usize = bits_l.max(1) as usize;
        let b0 = (start_idx as u64) * (bits_l as u64);
        let base_byte = (b0 >> 3) as usize;
        let total_groups = count / 8;
        let [o0, o1, o2, o3, o4, o5, o6, o7] = self.rel_byte;
        let span = o7 + 9;
        let safe_groups = if low_bytes >= base_byte + span {
            ((low_bytes - base_byte - span) / l_usize + 1).min(total_groups)
        } else {
            0
        };
        let shift_l = u64x8::splat(bits_l as u64);
        let mask64 = u64x8::splat(self.mask);
        let one = u64x8::splat(1);
        let mut i = 0usize;
        // SAFETY: `o0 <= ... <= o7` and for `g < safe_groups`,
        // `base_byte + g * L + o7 + 9 <= low_bytes`.
        unsafe {
            let mut p = low.add(base_byte);
            for _ in 0..safe_groups {
                let lo = u64x8::from_array([
                    p.add(o0).cast::<u64>().read_unaligned(),
                    p.add(o1).cast::<u64>().read_unaligned(),
                    p.add(o2).cast::<u64>().read_unaligned(),
                    p.add(o3).cast::<u64>().read_unaligned(),
                    p.add(o4).cast::<u64>().read_unaligned(),
                    p.add(o5).cast::<u64>().read_unaligned(),
                    p.add(o6).cast::<u64>().read_unaligned(),
                    p.add(o7).cast::<u64>().read_unaligned(),
                ]);
                let hi = u8x8::from_array([
                    p.add(o0 + 8).read(),
                    p.add(o1 + 8).read(),
                    p.add(o2 + 8).read(),
                    p.add(o3 + 8).read(),
                    p.add(o4 + 8).read(),
                    p.add(o5 + 8).read(),
                    p.add(o6 + 8).read(),
                    p.add(o7 + 8).read(),
                ])
                .cast::<u64>();
                let lows = ((lo >> self.shifts) | ((hi << one) << self.inv_shifts)) & mask64;
                let highs = high_tile.add(i).cast::<u64x8>().read();
                let merged = (highs << shift_l) | lows;
                dest.add(i).cast::<u64x8>().write_unaligned(merged);
                p = p.add(l_usize);
                i += 8;
            }
            flush_tail_word_pair(low, bits_l, self.mask, high_tile, start_idx, i, count, dest);
        }
    }
}

struct FlushScalar1To57 {
    rel_byte: [usize; 8],
    shifts: [u32; 8],
    mask: u64,
}

impl LowFlusher for FlushScalar1To57 {
    #[inline(always)]
    unsafe fn flush<S: Simd>(
        &self,
        _simd: S,
        low: *const u8,
        low_bytes: usize,
        bits_l: u32,
        high_tile: *const u64,
        start_idx: usize,
        count: usize,
        dest: *mut u64,
    ) {
        let l_usize = bits_l.max(1) as usize;
        let b0 = (start_idx as u64) * (bits_l as u64);
        let base_byte = (b0 >> 3) as usize;
        let total_groups = count / 8;
        let span = self.rel_byte[7] + 8;
        let safe_groups = if low_bytes >= base_byte + span {
            ((low_bytes - base_byte - span) / l_usize + 1).min(total_groups)
        } else {
            0
        };
        let mut i = 0usize;
        // SAFETY: for `g < safe_groups`, `base_byte + g * L + rel_byte[7] + 8 <= low_bytes`.
        unsafe {
            let mut p = low.add(base_byte);
            for _ in 0..safe_groups {
                let mut k = 0usize;
                while k < 8 {
                    let raw = p.add(self.rel_byte[k]).cast::<u64>().read_unaligned();
                    let lo = (raw >> self.shifts[k]) & self.mask;
                    let h = high_tile.add(i + k).read();
                    dest.add(i + k).write_unaligned(h.wrapping_shl(bits_l) | lo);
                    k += 1;
                }
                p = p.add(l_usize);
                i += 8;
            }
            flush_tail_word_pair(low, bits_l, self.mask, high_tile, start_idx, i, count, dest);
        }
    }
}

struct FlushScalar58To63 {
    mask: u64,
}

impl LowFlusher for FlushScalar58To63 {
    #[inline(always)]
    unsafe fn flush<S: Simd>(
        &self,
        _simd: S,
        low: *const u8,
        _low_bytes: usize,
        bits_l: u32,
        high_tile: *const u64,
        start_idx: usize,
        count: usize,
        dest: *mut u64,
    ) {
        // SAFETY: caller validated `low_bytes` covers all `total_count` values.
        unsafe {
            flush_tail_word_pair(low, bits_l, self.mask, high_tile, start_idx, 0, count, dest);
        }
    }
}

/// Safe word-pair extraction tail for elements near the end of `low` or `count % 8 != 0`.
///
/// Never reads past `(((total_count * bits_l + 63) >> 6) << 3) <= low_bytes`.
#[inline(always)]
#[allow(clippy::too_many_arguments)]
unsafe fn flush_tail_word_pair(
    low: *const u8,
    bits_l: u32,
    mask: u64,
    high_tile: *const u64,
    start_idx: usize,
    from: usize,
    count: usize,
    dest: *mut u64,
) {
    let mut i = from;
    while i < count {
        let bit_pos = ((start_idx + i) as u64) * (bits_l as u64);
        // SAFETY: `start_idx + i < total_count`, so word(s) lie within `low[0..low_bytes]`.
        unsafe {
            let h = high_tile.add(i).read();
            let lo = read_low_word_pair(low, bit_pos, bits_l, mask);
            dest.add(i).write_unaligned(h.wrapping_shl(bits_l) | lo);
        }
        i += 1;
    }
}

/// Reads `bits_l` (`1 <= bits_l <= 63`) bits at `bit_pos` using 8-byte-aligned word offsets from
/// `low`. Only reads the second word when `(bit_pos & 63) + bits_l > 64`.
#[inline(always)]
unsafe fn read_low_word_pair(low: *const u8, bit_pos: u64, bits_l: u32, mask: u64) -> u64 {
    let word_byte = ((bit_pos >> 6) << 3) as usize;
    let bit_off = (bit_pos & 63) as u32;
    // SAFETY: caller guarantees `bit_pos + bits_l <= total_count * bits_l`, so `word_byte + 8 <= low_bytes`,
    // and when `bit_off + bits_l > 64`, `word_byte + 16 <= low_bytes`.
    unsafe {
        let w0 = low.add(word_byte).cast::<u64>().read_unaligned();
        let mut val = w0 >> bit_off;
        if bit_off + bits_l > 64 {
            let w1 = low
                .add(word_byte + size_of::<u64>())
                .cast::<u64>()
                .read_unaligned();
            val |= w1 << (64 - bit_off);
        }
        val & mask
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::kernel::simd::Isa;
    use rand::rngs::StdRng;
    use rand::{RngExt, SeedableRng};
    use std::ptr;

    /// Pure-scalar reference encoder matching `PostingIndexUtils.encodeKeyEF` (with explicit `L`
    /// override so tests can cover every `L in 0..=63`, not just `floor(log2(u/n))`).
    fn encode_ef_with_l(values: &[u64], bits_l: u32) -> (Vec<u8>, usize, usize) {
        assert!(bits_l <= 63);
        let n = values.len();
        let u = values.last().map_or(0u64, |&v| v.saturating_add(1));
        let low_bytes = ef_low_bytes_aligned(n, bits_l).unwrap();
        let high_part = u >> bits_l;
        let num_high_words = (((n as u64) + high_part + 63) >> 6) as usize;

        // Exact-sized allocation: zero trailing slack bytes!
        let mut blob = vec![0u8; EF_HEADER_SIZE + low_bytes + num_high_words * 8];
        blob[0..4].copy_from_slice(&EF_FORMAT_SENTINEL.to_le_bytes());
        blob[4..8].copy_from_slice(&(n as i32).to_le_bytes());
        blob[8] = bits_l as u8;
        blob[9..17].copy_from_slice(&u.to_le_bytes());

        // Pack low bits tightly in little-endian bit order.
        if bits_l > 0 {
            let low_mask = (1u64 << bits_l) - 1;
            let low_slice = &mut blob[EF_HEADER_SIZE..EF_HEADER_SIZE + low_bytes];
            for (i, &val) in values.iter().enumerate() {
                let lo = val & low_mask;
                let bit_pos = (i as u64) * (bits_l as u64);
                let word_idx = (bit_pos >> 6) as usize;
                let bit_off = (bit_pos & 63) as u32;
                let off0 = word_idx * 8;
                let mut w0 = u64::from_le_bytes(low_slice[off0..off0 + 8].try_into().unwrap());
                w0 |= lo << bit_off;
                low_slice[off0..off0 + 8].copy_from_slice(&w0.to_le_bytes());
                if bit_off + bits_l > 64 {
                    let off1 = (word_idx + 1) * 8;
                    let mut w1 = u64::from_le_bytes(low_slice[off1..off1 + 8].try_into().unwrap());
                    w1 |= lo >> (64 - bit_off);
                    low_slice[off1..off1 + 8].copy_from_slice(&w1.to_le_bytes());
                }
            }
        }

        // Pack unary high bits.
        let high_start = EF_HEADER_SIZE + low_bytes;
        let high_slice = &mut blob[high_start..high_start + num_high_words * 8];
        let mut bit_pos = 0u64;
        let mut prev_high = 0u64;
        for &val in values {
            let high = val >> bits_l;
            assert!(high >= prev_high, "values must be non-decreasing");
            bit_pos += high - prev_high;
            let word_idx = (bit_pos >> 6) as usize;
            let off = word_idx * 8;
            let mut w = u64::from_le_bytes(high_slice[off..off + 8].try_into().unwrap());
            w |= 1u64 << (bit_pos & 63);
            high_slice[off..off + 8].copy_from_slice(&w.to_le_bytes());
            bit_pos += 1;
            prev_high = high;
        }

        (blob, low_bytes, num_high_words)
    }

    /// Encodes with standard QuestDB `L = max(0, 63 - leading_zeros(u / n))`.
    fn encode_ef_standard(values: &[u64]) -> (Vec<u8>, u32, usize, usize) {
        let n = values.len();
        let bits_l = if n == 0 {
            0
        } else {
            let u = values[n - 1].saturating_add(1);
            let q = u / (n as u64);
            if q == 0 {
                0
            } else {
                63 - q.leading_zeros()
            }
        };
        let (blob, low_bytes, num_high_words) = encode_ef_with_l(values, bits_l);
        (blob, bits_l, low_bytes, num_high_words)
    }

    /// Independent scalar oracle matching `PostingIndexUtils.decodeKeyEF`.
    fn decode_oracle(blob: &[u8]) -> Vec<u64> {
        let sentinel = i32::from_le_bytes(blob[0..4].try_into().unwrap());
        assert_eq!(sentinel, EF_FORMAT_SENTINEL);
        let n = i32::from_le_bytes(blob[4..8].try_into().unwrap()) as usize;
        let bits_l = blob[8] as u32;
        let u = u64::from_le_bytes(blob[9..17].try_into().unwrap());
        let low_bytes = ef_low_bytes_aligned(n, bits_l).unwrap();
        let num_high_words = (((n as u64) + (u >> bits_l) + 63) >> 6) as usize;
        let low_mask = (1u64 << bits_l) - 1;
        let low = &blob[EF_HEADER_SIZE..EF_HEADER_SIZE + low_bytes];
        let high =
            &blob[EF_HEADER_SIZE + low_bytes..EF_HEADER_SIZE + low_bytes + num_high_words * 8];

        let mut out = Vec::with_capacity(n);
        let mut output_idx = 0usize;
        for w in 0..num_high_words {
            if output_idx >= n {
                break;
            }
            let mut word = u64::from_le_bytes(high[w * 8..w * 8 + 8].try_into().unwrap());
            if word == 0 {
                continue;
            }
            let mut base = (w as u64) * 64 - (output_idx as u64);
            while word != 0 && output_idx < n {
                let trail = word.trailing_zeros() as u64;
                let lo = if bits_l == 0 {
                    0
                } else {
                    let bit_pos = (output_idx as u64) * (bits_l as u64);
                    let word_idx = (bit_pos >> 6) as usize;
                    let bit_off = (bit_pos & 63) as u32;
                    let w0 =
                        u64::from_le_bytes(low[word_idx * 8..word_idx * 8 + 8].try_into().unwrap());
                    let mut v = w0 >> bit_off;
                    if bit_off + bits_l > 64 {
                        let w1 = u64::from_le_bytes(
                            low[(word_idx + 1) * 8..(word_idx + 1) * 8 + 8]
                                .try_into()
                                .unwrap(),
                        );
                        v |= w1 << (64 - bit_off);
                    }
                    v & low_mask
                };
                out.push((base.wrapping_add(trail).wrapping_shl(bits_l)) | lo);
                output_idx += 1;
                base = base.wrapping_sub(1);
                word &= word - 1;
            }
        }
        out
    }

    fn all_supported_tiers() -> Vec<Tier> {
        Isa::ALL
            .iter()
            .filter_map(|&isa| Tier::new(isa).ok())
            .collect()
    }

    fn assert_decode_all_matches_every_tier(values: &[u64], bits_l: u32) {
        let (blob, low_bytes, num_high_words) = encode_ef_with_l(values, bits_l);
        let oracle = decode_oracle(&blob);
        assert_eq!(
            oracle,
            values,
            "oracle mismatch for L={bits_l} n={}",
            values.len()
        );

        for tier in all_supported_tiers() {
            let mut dest = vec![0xDEAD_BEEF_CAFE_BABEu64; values.len()];
            // SAFETY: `blob` and `dest` are valid and disjoint.
            let decoded =
                unsafe { decode_all(tier, blob.as_ptr(), values.len(), dest.as_mut_ptr()) }
                    .unwrap_or_else(|e| {
                        panic!("tier={tier:?} L={bits_l} n={} failed: {e}", values.len())
                    });
            assert_eq!(decoded, values.len(), "tier={tier:?} L={bits_l}");
            assert_eq!(dest, values, "tier={tier:?} L={bits_l} n={}", values.len());

            // Also verify chunked decoding (FwdReader mode: max_words = usize::MAX, cap = 64).
            if !values.is_empty() {
                let mut streamed = Vec::with_capacity(values.len());
                let mut chunk_buf = vec![0u64; 64];
                let mut word_idx = 0usize;
                let mut out_idx = 0usize;
                while word_idx < num_high_words && out_idx < values.len() {
                    // SAFETY: pointers lie inside `blob` and `chunk_buf`.
                    let (next_w, got) = unsafe {
                        decode_chunk(
                            tier,
                            blob.as_ptr().add(EF_HEADER_SIZE),
                            low_bytes,
                            blob.as_ptr().add(EF_HEADER_SIZE + low_bytes),
                            num_high_words,
                            values.len(),
                            bits_l,
                            word_idx,
                            out_idx,
                            usize::MAX,
                            chunk_buf.as_mut_ptr(),
                            chunk_buf.len(),
                        )
                    }
                    .unwrap();
                    assert!(next_w > word_idx || got > 0, "no progress");
                    streamed.extend_from_slice(&chunk_buf[..got]);
                    word_idx = next_w;
                    out_idx += got;
                }
                assert_eq!(
                    streamed,
                    values,
                    "chunked tier={tier:?} L={bits_l} n={}",
                    values.len()
                );
            }
        }
    }

    #[test]
    fn ef_delta8_table_matches_exact_bit_minus_rank() {
        for byte in 0u8..=255 {
            let entry = EF_DELTA8.0[byte as usize];
            let mut rank = 0usize;
            for bit in 0..8usize {
                if (byte >> bit) & 1 != 0 {
                    assert_eq!(entry[rank], (bit - rank) as u8, "byte={byte:#x} bit={bit}");
                    rank += 1;
                }
            }
            for &pad in &entry[rank..] {
                assert_eq!(pad, 0);
            }
        }
    }

    #[test]
    fn exhaustive_bit_widths_and_sizes() {
        let widths: &[u32] = &[
            0, 1, 2, 3, 4, 5, 7, 8, 9, 15, 16, 17, 23, 24, 25, 26, 31, 32, 33, 47, 48, 56, 57, 58,
            59, 62, 63,
        ];
        let sizes: &[usize] = &[
            0, 1, 2, 3, 4, 7, 8, 9, 15, 16, 63, 64, 65, 191, 192, 193, 255, 256, 257, 1000,
        ];

        let mut rng = StdRng::seed_from_u64(0x517C_C1B7_2722_0A95);
        for &bits_l in widths {
            for &n in sizes {
                let mut values = Vec::with_capacity(n);
                let mut acc = 0u64;
                let step_max: u64 = if bits_l == 0 {
                    3
                } else if bits_l <= 55 {
                    (1u64 << bits_l).saturating_mul(2)
                } else {
                    1u64 << bits_l
                };
                for _ in 0..n {
                    let step = if step_max <= 1 {
                        rng.random_range(0..=1)
                    } else {
                        rng.random_range(0..=step_max.min(1u64 << 56))
                    };
                    acc = acc.saturating_add(step).min((i64::MAX - 1) as u64);
                    values.push(acc);
                }
                assert_decode_all_matches_every_tier(&values, bits_l);
            }
        }
    }

    #[test]
    fn large_10k_all_widths_and_distributions() {
        let mut rng = StdRng::seed_from_u64(0xCAFE_BABE_1234_5678);

        // 1. Consecutive (0, 1, 2, ..., 9999) -> L = 0
        let consecutive: Vec<u64> = (0..10_000).collect();
        let (_, std_l, _, _) = encode_ef_standard(&consecutive);
        assert_decode_all_matches_every_tier(&consecutive, std_l);
        assert_decode_all_matches_every_tier(&consecutive, 0);

        // 2. Constant values (all-ones high words u64::MAX!)
        let constant = vec![123_456_789u64; 10_000];
        assert_decode_all_matches_every_tier(&constant, 10);
        assert_decode_all_matches_every_tier(&constant, 32);

        // 3. Dense clusters separated by huge gaps (both u64::MAX words and many 0 high words)
        let mut clustered = Vec::with_capacity(10_000);
        for cluster in 0..100u64 {
            let base = cluster * 500_000;
            for j in 0..100u64 {
                clustered.push(base + j);
            }
        }
        assert_decode_all_matches_every_tier(&clustered, 5);
        assert_decode_all_matches_every_tier(&clustered, 8);
        assert_decode_all_matches_every_tier(&clustered, 13);
        assert_decode_all_matches_every_tier(&clustered, 16);
        assert_decode_all_matches_every_tier(&clustered, 21);

        // 4. Random 10_000 values with standard EF L across multiple gap scales
        for shift in [0u32, 3, 7, 8, 12, 16, 20, 28, 32, 42] {
            let mut vals = Vec::with_capacity(10_000);
            let mut acc = 0u64;
            let mask = (1u64 << shift.min(44)) - 1;
            for _ in 0..10_000 {
                let delta = 1 + (rng.random::<u64>() & mask);
                acc = acc.saturating_add(delta).min((i64::MAX - 1) as u64);
                vals.push(acc);
            }
            let (_, std_l, _, _) = encode_ef_standard(&vals);
            assert_decode_all_matches_every_tier(&vals, std_l);
        }

        // 5. Huge 60+ bit values and single value near i64::MAX - 1
        let huge = vec![
            0u64,
            1u64 << 58,
            (1u64 << 59) + 12345,
            (1u64 << 61) + 0xABCD_EF01,
            (i64::MAX - 1) as u64,
        ];
        assert_decode_all_matches_every_tier(&huge, 58);
        assert_decode_all_matches_every_tier(&huge, 60);
        assert_decode_all_matches_every_tier(&huge, 62);
        assert_decode_all_matches_every_tier(&huge, 63);
        assert_decode_all_matches_every_tier(&[(i64::MAX - 1) as u64], 62);
        assert_decode_all_matches_every_tier(&[(i64::MAX - 1) as u64], 63);
    }

    #[test]
    fn unaligned_src_and_dest_every_offset() {
        let mut rng = StdRng::seed_from_u64(0x0102_0304_0506_0708);
        let mut values = Vec::with_capacity(517);
        let mut acc = 0u64;
        for _ in 0..517 {
            acc += 1 + (rng.random::<u64>() & 0x3FFF);
            values.push(acc);
        }

        for bits_l in [0u32, 5, 8, 13, 16, 21, 32, 45, 60, 63] {
            let (blob, _, _) = encode_ef_with_l(&values, bits_l);
            for tier in all_supported_tiers() {
                for src_misalign in 0..8usize {
                    for dst_misalign in [0usize, 1, 3, 5, 7] {
                        let mut src_buf = vec![0xAAu8; src_misalign + blob.len()];
                        src_buf[src_misalign..].copy_from_slice(&blob);
                        let mut dst_buf = vec![0x55u8; dst_misalign + values.len() * 8];
                        // SAFETY: buffers are valid and disjoint; unaligned pointers are explicitly supported.
                        let decoded = unsafe {
                            decode_all(
                                tier,
                                src_buf.as_ptr().add(src_misalign),
                                values.len(),
                                dst_buf.as_mut_ptr().add(dst_misalign).cast::<u64>(),
                            )
                        }
                        .unwrap();
                        assert_eq!(decoded, values.len());
                        for (i, &expected) in values.iter().enumerate() {
                            let off = dst_misalign + i * 8;
                            let actual =
                                u64::from_le_bytes(dst_buf[off..off + 8].try_into().unwrap());
                            assert_eq!(
                                actual, expected,
                                "tier={tier:?} L={bits_l} src_off={src_misalign} dst_off={dst_misalign} idx={i}"
                            );
                        }
                    }
                }
            }
        }
    }

    #[test]
    fn decode_chunk_streaming_fwd_and_bwd_modes() {
        let mut rng = StdRng::seed_from_u64(0x9E37_79B9_7F4A_7C15);
        let mut values = Vec::with_capacity(1537);
        let mut acc = 0u64;
        for _ in 0..1537 {
            acc += 1 + (rng.random::<u64>() & 0x7FF);
            values.push(acc);
        }

        for bits_l in [0u32, 3, 8, 11, 16, 21, 32, 41, 60] {
            let (blob, low_bytes, num_high_words) = encode_ef_with_l(&values, bits_l);
            let low = &blob[EF_HEADER_SIZE..EF_HEADER_SIZE + low_bytes];
            let high = &blob[EF_HEADER_SIZE + low_bytes..];

            for tier in all_supported_tiers() {
                for cap in [64usize, 65, 128, 256, 2048] {
                    let mut out = Vec::with_capacity(values.len());
                    let mut buf = vec![0u64; cap];
                    let mut word_idx = 0usize;
                    let mut out_idx = 0usize;
                    while word_idx < num_high_words && out_idx < values.len() {
                        // SAFETY: slices are valid and disjoint.
                        let (next_w, got) = unsafe {
                            decode_chunk(
                                tier,
                                low.as_ptr(),
                                low_bytes,
                                high.as_ptr(),
                                num_high_words,
                                values.len(),
                                bits_l,
                                word_idx,
                                out_idx,
                                usize::MAX,
                                buf.as_mut_ptr(),
                                cap,
                            )
                        }
                        .unwrap();
                        assert!(next_w > word_idx);
                        assert!(got <= cap);
                        out.extend_from_slice(&buf[..got]);
                        word_idx = next_w;
                        out_idx += got;
                    }
                    assert_eq!(out, values, "fwd tier={tier:?} L={bits_l} cap={cap}");
                }

                // BwdReader mode: decode 1 high word at a time (max_words = 1) in reverse word order!
                let mut rank_before = vec![0usize; num_high_words];
                let mut rank = 0usize;
                for w in 0..num_high_words {
                    rank_before[w] = rank;
                    let word = u64::from_le_bytes(high[w * 8..w * 8 + 8].try_into().unwrap());
                    rank += word.count_ones() as usize;
                }
                let mut rev_out = Vec::with_capacity(values.len());
                let mut buf = vec![0u64; 64];
                for w in (0..num_high_words).rev() {
                    // SAFETY: slices are valid and disjoint.
                    let (next_w, got) = unsafe {
                        decode_chunk(
                            tier,
                            low.as_ptr(),
                            low_bytes,
                            high.as_ptr(),
                            num_high_words,
                            values.len(),
                            bits_l,
                            w,
                            rank_before[w],
                            1,
                            buf.as_mut_ptr(),
                            buf.len(),
                        )
                    }
                    .unwrap();
                    assert_eq!(next_w, w + 1);
                    for &v in buf[..got].iter().rev() {
                        rev_out.push(v);
                    }
                }
                rev_out.reverse();
                assert_eq!(rev_out, values, "bwd tier={tier:?} L={bits_l}");
            }
        }
    }

    #[test]
    fn empty_and_corrupt_inputs_are_rejected_or_bounded() {
        for tier in all_supported_tiers() {
            // 1. Null source pointer
            assert!(unsafe { decode_all(tier, ptr::null(), 10, ptr::null_mut()) }.is_err());

            // 2. Valid n == 0 succeeds even with null dest pointer!
            let (empty_blob, _, _) = encode_ef_with_l(&[], 0);
            assert_eq!(
                unsafe { decode_all(tier, empty_blob.as_ptr(), 0, ptr::null_mut()) }.unwrap(),
                0
            );

            // 3. Wrong sentinel
            let (mut bad_sentinel, _, _) = encode_ef_with_l(&[1, 2, 3], 1);
            bad_sentinel[0] = 1;
            let mut dest = [0u64; 3];
            assert!(
                unsafe { decode_all(tier, bad_sentinel.as_ptr(), 3, dest.as_mut_ptr()) }.is_err()
            );

            // 4. Negative count
            let (mut neg_n, _, _) = encode_ef_with_l(&[1, 2, 3], 1);
            neg_n[4..8].copy_from_slice(&(-1i32).to_le_bytes());
            let err =
                unsafe { decode_all(tier, neg_n.as_ptr(), 10, dest.as_mut_ptr()) }.unwrap_err();
            assert!(err.message().contains("EF value count out of range"));

            // 5. count > max_values
            let (valid_blob, low_bytes, num_high_words) = encode_ef_with_l(&[10, 20, 30, 40], 4);
            let err =
                unsafe { decode_all(tier, valid_blob.as_ptr(), 3, dest.as_mut_ptr()) }.unwrap_err();
            assert!(err.message().contains("EF value count out of range"));

            // 6. L > 63 (64, 65, 255)
            for bad_l in [64u8, 65u8, 255u8] {
                let mut bad_l_blob = valid_blob.clone();
                bad_l_blob[8] = bad_l;
                assert!(
                    unsafe { decode_all(tier, bad_l_blob.as_ptr(), 4, dest.as_mut_ptr()) }.is_err(),
                    "bad_l={bad_l}"
                );
            }

            // 7. Overflow low_bytes (n = 500_000_000, L = 63 -> > 2 GiB)
            let mut huge_low = [0u8; EF_HEADER_SIZE];
            huge_low[0..4].copy_from_slice(&EF_FORMAT_SENTINEL.to_le_bytes());
            huge_low[4..8].copy_from_slice(&(500_000_000i32).to_le_bytes());
            huge_low[8] = 63;
            huge_low[9..17].copy_from_slice(&1u64.to_le_bytes());
            let err =
                unsafe { decode_all(tier, huge_low.as_ptr(), 500_000_000, dest.as_mut_ptr()) }
                    .unwrap_err();
            assert!(err.message().contains("EF low region too large"));

            // 8. Overflow num_high_words (L = 0, u = u64::MAX)
            let mut huge_high = [0u8; EF_HEADER_SIZE];
            huge_high[0..4].copy_from_slice(&EF_FORMAT_SENTINEL.to_le_bytes());
            huge_high[4..8].copy_from_slice(&1i32.to_le_bytes());
            huge_high[8] = 0;
            huge_high[9..17].copy_from_slice(&u64::MAX.to_le_bytes());
            let err =
                unsafe { decode_all(tier, huge_high.as_ptr(), 1, dest.as_mut_ptr()) }.unwrap_err();
            assert!(err.message().contains("EF index too large"));

            // 9. Null dest when n > 0
            assert!(unsafe { decode_all(tier, valid_blob.as_ptr(), 4, ptr::null_mut()) }.is_err());

            // 10. Truncated high-bit vector (fewer than n set bits) -> stops cleanly, no OOB!
            let mut sparse_high = valid_blob.clone();
            let high_off = EF_HEADER_SIZE + low_bytes;
            for b in &mut sparse_high[high_off..] {
                *b = 0;
            }
            sparse_high[high_off] = 0b0000_0001;
            let mut out4 = [0x9999u64; 4];
            let got =
                unsafe { decode_all(tier, sparse_high.as_ptr(), 4, out4.as_mut_ptr()) }.unwrap();
            assert_eq!(got, 1);
            assert_eq!(out4[1], 0x9999u64);

            // 11. decode_chunk: capacity < chunk_count on first non-zero word -> error
            // Test both bits_l > 0 and bits_l == 0, plus capacity == 0 (with null and non-null dest).
            let low_ptr = unsafe { valid_blob.as_ptr().add(EF_HEADER_SIZE) };
            let high_ptr = unsafe { valid_blob.as_ptr().add(EF_HEADER_SIZE + low_bytes) };
            let mut tiny = [0u64; 2];
            let err = unsafe {
                decode_chunk(
                    tier,
                    low_ptr,
                    low_bytes,
                    high_ptr,
                    num_high_words,
                    4,
                    4,
                    0,
                    0,
                    usize::MAX,
                    tiny.as_mut_ptr(),
                    2,
                )
            }
            .unwrap_err();
            assert!(err.message().contains("capacity too small"));

            let (l0_blob, l0_low_bytes, l0_num_high_words) = encode_ef_with_l(&[1, 2, 3, 4], 0);
            let l0_low_ptr = unsafe { l0_blob.as_ptr().add(EF_HEADER_SIZE) };
            let l0_high_ptr = unsafe { l0_blob.as_ptr().add(EF_HEADER_SIZE + l0_low_bytes) };
            let err = unsafe {
                decode_chunk(
                    tier,
                    l0_low_ptr,
                    l0_low_bytes,
                    l0_high_ptr,
                    l0_num_high_words,
                    4,
                    0,
                    0,
                    0,
                    usize::MAX,
                    tiny.as_mut_ptr(),
                    2,
                )
            }
            .unwrap_err();
            assert!(err.message().contains("capacity too small"));

            // capacity == 0 on non-zero high word -> Err (never returns no-progress Ok((w, 0)))
            for (lp, lb, hp, nhw, bl, dst) in [
                (
                    low_ptr,
                    low_bytes,
                    high_ptr,
                    num_high_words,
                    4u32,
                    tiny.as_mut_ptr(),
                ),
                (
                    low_ptr,
                    low_bytes,
                    high_ptr,
                    num_high_words,
                    4u32,
                    ptr::null_mut(),
                ),
                (
                    l0_low_ptr,
                    l0_low_bytes,
                    l0_high_ptr,
                    l0_num_high_words,
                    0u32,
                    tiny.as_mut_ptr(),
                ),
                (
                    l0_low_ptr,
                    l0_low_bytes,
                    l0_high_ptr,
                    l0_num_high_words,
                    0u32,
                    ptr::null_mut(),
                ),
            ] {
                let err =
                    unsafe { decode_chunk(tier, lp, lb, hp, nhw, 4, bl, 0, 0, usize::MAX, dst, 0) }
                        .unwrap_err();
                assert!(err.message().contains("capacity too small"));
            }

            // capacity == 0 on all-zero high words -> advances w cleanly to end_word with 0 decoded
            let zero_high = [0u64; 5];
            let zero_high_ptr = zero_high.as_ptr().cast::<u8>();
            for (lp, lb, bl) in [(low_ptr, low_bytes, 4u32), (l0_low_ptr, l0_low_bytes, 0u32)] {
                let (next_w, got) = unsafe {
                    decode_chunk(
                        tier,
                        lp,
                        lb,
                        zero_high_ptr,
                        zero_high.len(),
                        4,
                        bl,
                        0,
                        0,
                        usize::MAX,
                        ptr::null_mut(),
                        0,
                    )
                }
                .unwrap();
                assert_eq!((next_w, got), (zero_high.len(), 0));

                let (next_w2, got2) = unsafe {
                    decode_chunk(
                        tier,
                        lp,
                        lb,
                        zero_high_ptr,
                        zero_high.len(),
                        4,
                        bl,
                        1,
                        0,
                        2,
                        ptr::null_mut(),
                        0,
                    )
                }
                .unwrap();
                assert_eq!((next_w2, got2), (3, 0));
            }

            // No-op boundary calls: max_words == 0, start_word_idx == num_high_words, start_output_idx == total_count
            assert_eq!(
                unsafe {
                    decode_chunk(
                        tier,
                        low_ptr,
                        low_bytes,
                        high_ptr,
                        num_high_words,
                        4,
                        4,
                        0,
                        0,
                        0,
                        ptr::null_mut(),
                        0,
                    )
                }
                .unwrap(),
                (0, 0)
            );
            assert_eq!(
                unsafe {
                    decode_chunk(
                        tier,
                        low_ptr,
                        low_bytes,
                        high_ptr,
                        num_high_words,
                        4,
                        4,
                        num_high_words,
                        0,
                        usize::MAX,
                        ptr::null_mut(),
                        0,
                    )
                }
                .unwrap(),
                (num_high_words, 0)
            );
            assert_eq!(
                unsafe {
                    decode_chunk(
                        tier,
                        low_ptr,
                        low_bytes,
                        high_ptr,
                        num_high_words,
                        4,
                        4,
                        0,
                        4,
                        usize::MAX,
                        ptr::null_mut(),
                        0,
                    )
                }
                .unwrap(),
                (0, 0)
            );

            // 12. decode_chunk invalid params
            assert!(unsafe {
                decode_chunk(
                    tier,
                    ptr::null(),
                    low_bytes,
                    high_ptr,
                    num_high_words,
                    4,
                    4,
                    0,
                    0,
                    usize::MAX,
                    tiny.as_mut_ptr(),
                    2,
                )
            }
            .is_err());
            assert!(unsafe {
                decode_chunk(
                    tier,
                    low_ptr,
                    low_bytes,
                    ptr::null(),
                    num_high_words,
                    4,
                    4,
                    0,
                    0,
                    usize::MAX,
                    tiny.as_mut_ptr(),
                    2,
                )
            }
            .is_err());
            assert!(unsafe {
                decode_chunk(
                    tier,
                    low_ptr,
                    low_bytes,
                    high_ptr,
                    num_high_words,
                    4,
                    64,
                    0,
                    0,
                    usize::MAX,
                    tiny.as_mut_ptr(),
                    2,
                )
            }
            .is_err());
            assert!(unsafe {
                decode_chunk(
                    tier,
                    low_ptr,
                    low_bytes - 1,
                    high_ptr,
                    num_high_words,
                    4,
                    4,
                    0,
                    0,
                    usize::MAX,
                    tiny.as_mut_ptr(),
                    2,
                )
            }
            .is_err());
            assert!(unsafe {
                decode_chunk(
                    tier,
                    low_ptr,
                    low_bytes,
                    high_ptr,
                    num_high_words,
                    4,
                    4,
                    num_high_words + 1,
                    0,
                    usize::MAX,
                    tiny.as_mut_ptr(),
                    2,
                )
            }
            .is_err());
        }
    }

    #[test]
    fn optional_rank_trailer_after_high_bits_is_ignored() {
        let values: Vec<u64> = (0..500).map(|i| i * 37 + (i & 7)).collect();
        let (mut blob, _, _) = encode_ef_with_l(&values, 5);
        blob.extend_from_slice(&[0x45, 0x52, 0x46, 0x32, 0xFF, 0xEE, 0xDD, 0xCC, 0x11, 0x22]);
        for tier in all_supported_tiers() {
            let mut dest = vec![0u64; values.len()];
            let got = unsafe { decode_all(tier, blob.as_ptr(), values.len(), dest.as_mut_ptr()) }
                .unwrap();
            assert_eq!(got, values.len());
            assert_eq!(dest, values);
        }
    }

    #[cfg(feature = "jni-exports")]
    #[test]
    fn ffi_entry_points_roundtrip_and_reject_invalid() {
        use crate::kernel::boundary::FAILED;
        use crate::kernel::key_rows::ffi::{qdb_ef_decode_all, qdb_ef_decode_chunk};

        let values: Vec<u64> = (0..1025).map(|i| i * 257 + (i % 19)).collect();
        let (blob, low_bytes, num_high_words) = encode_ef_with_l(&values, 9);
        let mut dest = vec![0u64; values.len()];
        let got = qdb_ef_decode_all(blob.as_ptr(), values.len() as i64, dest.as_mut_ptr());
        assert_eq!(got, values.len() as i64);
        assert_eq!(dest, values);

        assert_eq!(
            qdb_ef_decode_all(blob.as_ptr(), -1, dest.as_mut_ptr()),
            FAILED
        );
        assert_eq!(
            qdb_ef_decode_all(blob.as_ptr(), (values.len() - 1) as i64, dest.as_mut_ptr()),
            FAILED
        );

        let low_ptr = unsafe { blob.as_ptr().add(EF_HEADER_SIZE) };
        let high_ptr = unsafe { blob.as_ptr().add(EF_HEADER_SIZE + low_bytes) };
        let mut out = Vec::with_capacity(values.len());
        let mut chunk = vec![0u64; 128];
        let mut word_idx = 0i64;
        let mut out_idx = 0i64;
        while (word_idx as usize) < num_high_words && (out_idx as usize) < values.len() {
            let packed = qdb_ef_decode_chunk(
                low_ptr,
                low_bytes as i64,
                high_ptr,
                num_high_words as i64,
                values.len() as i64,
                9,
                word_idx,
                out_idx,
                i32::MAX as i64,
                chunk.as_mut_ptr(),
                chunk.len() as i64,
            );
            assert_ne!(packed, FAILED);
            let next_w = packed >> 32;
            let count = (packed & 0xFFFF_FFFF) as usize;
            out.extend_from_slice(&chunk[..count]);
            word_idx = next_w;
            out_idx += count as i64;
        }
        assert_eq!(out, values);

        assert_eq!(
            qdb_ef_decode_chunk(
                low_ptr,
                low_bytes as i64,
                high_ptr,
                num_high_words as i64,
                values.len() as i64,
                64,
                0,
                0,
                1,
                chunk.as_mut_ptr(),
                64,
            ),
            FAILED
        );
        assert_eq!(
            qdb_ef_decode_chunk(
                low_ptr,
                -1,
                high_ptr,
                num_high_words as i64,
                values.len() as i64,
                9,
                0,
                0,
                1,
                chunk.as_mut_ptr(),
                64,
            ),
            FAILED
        );
    }

    #[test]
    fn shuffle_256_flushers_match_oracle_for_all_widths_1_to_25_across_tiers() {
        for bits_l in 1u32..=25 {
            let mask = (1u64 << bits_l) - 1;
            let mut cur = 0u64;
            let mut values = Vec::with_capacity(531);
            for i in 0u64..531 {
                let delta = ((i.wrapping_mul(2_654_435_761) >> 7) & mask).max(1);
                cur = cur.saturating_add(delta);
                values.push(cur);
            }
            assert_decode_all_matches_every_tier(&values, bits_l);
        }
    }
}
