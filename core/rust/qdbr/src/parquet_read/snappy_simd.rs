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

//! SIMD-accelerated raw Snappy block decompressor with partial-prefix support.
//!
//! Dispatches through [`crate::kernel::simd`] using eager next-tag preloading with
//! constant-stride input advancement (so out-of-order CPUs speculate past tag loads),
//! 16-byte / 32-byte SIMD wild-copies for literals and back-references, and single-instruction
//! SIMD byte shuffles (`vqtbl1q_u8` on AArch64 NEON, `vpshufb` on x86-64 AVX2/AVX-512) for
//! overlapping RLE copies (`1 <= offset < 16`) reading strictly initialized bytes
//! `[op - 16 .. op)` with zero uninitialized reads and zero out-of-bounds accesses.
//!
//! Also supports partial-prefix decompression (`is_partial == true`), halting as soon as
//! `target_len` bytes are written so aux-only `DELTA_LENGTH_BYTE_ARRAY` scans skip
//! decompressing trailing UTF-8 string payloads.

use crate::kernel::simd::{dispatch, Simd, SimdTask, Tier};
use std::ptr;
use std::simd::{u8x16, u8x32};

/// Input slop margin required to run the fast wild-copy loop without per-read EOF checks:
/// 1 tag byte + 64-byte SIMD literal load (for `len <= 60`) = 65 <= 72 bytes, and after
/// advancing `ip` by at most 61 bytes, the next 4-byte `preload` reads `[ip .. ip + 4)`
/// within `61 + 4 = 65 <= 72` bytes.
const SRC_SLOP: usize = 72;

/// Output slop margin required to run the fast wild-copy loop without per-write bounds checks:
/// max copy length is 64; overlapping RLE store loop writes 16 bytes at offsets up to 63,
/// reaching `op + 63 + 16 = op + 79 < op + 80`.
const DST_SLOP: usize = 80;

/// Little-endian bit masks for 0..=4 extra tag bytes (long literal length).
static WORD_MASK: [u32; 5] = [0, 0x0000_00FF, 0x0000_FFFF, 0x00FF_FFFF, 0xFFFF_FFFF];

/// Compact 512-byte copy-tag decode table used by the exact-bounds tail loop.
///
/// Bit layout per `u16` entry:
/// - `bits 0..=7`: copy length (`1..=64`).
/// - `bits 8..=10`: Copy-1 high offset bits `((tag & 0xE0) << 3)` (`0x000..=0x700`).
/// - `bits 11..=13`: extra offset bytes (`1` Copy-1, `2` Copy-2, `4` Copy-4).
static CHAR_TABLE: [u16; 256] = build_char_table();

/// Shuffle index vectors for overlapping RLE copies (`offset in 1..=15`) applied to the
/// 16 strictly-initialized bytes `[op - 16 .. op)`.
///
/// `RLE_SHUFFLE_FROM_END[offset][i] = (16 - offset) + (i % offset)`, so all indices lie in
/// `1..=15` and produce identical output on NEON `vqtbl1q_u8` and x86 `vpshufb`.
static RLE_SHUFFLE_FROM_END: [[u8; 16]; 16] = build_rle_shuffle_from_end();

/// Stride in bytes (`(16 / offset) * offset`, always in `9..=16`) by which the shuffled 16-byte
/// RLE pattern repeats cleanly for `offset in 1..=15`.
static PATTERN_STEP: [u8; 16] = build_pattern_step();

const fn build_char_table() -> [u16; 256] {
    let mut table = [0u16; 256];
    let mut tag = 0usize;
    while tag < 256 {
        table[tag] = match tag & 0x03 {
            0 => 0,
            1 => {
                // Copy with 1-byte offset: len = ((tag >> 2) & 7) + 4 (4..=11).
                let len = (((tag >> 2) & 0x07) + 4) as u16;
                let offset_hi = ((tag & 0xE0) << 3) as u16;
                (1u16 << 11) | offset_hi | len
            }
            2 => {
                // Copy with 2-byte offset: len = (tag >> 2) + 1 (1..=64).
                let len = ((tag >> 2) + 1) as u16;
                (2u16 << 11) | len
            }
            _ => {
                // Copy with 4-byte offset: len = (tag >> 2) + 1 (1..=64).
                let len = ((tag >> 2) + 1) as u16;
                (4u16 << 11) | len
            }
        };
        tag += 1;
    }
    table
}

const fn build_rle_shuffle_from_end() -> [[u8; 16]; 16] {
    let mut table = [[0u8; 16]; 16];
    let mut offset = 1usize;
    while offset < 16 {
        let base = 16 - offset;
        let mut i = 0usize;
        while i < 16 {
            table[offset][i] = (base + (i % offset)) as u8;
            i += 1;
        }
        offset += 1;
    }
    table
}

const fn build_pattern_step() -> [u8; 16] {
    let mut table = [16u8; 16];
    let mut offset = 1usize;
    while offset < 16 {
        table[offset] = ((16 / offset) * offset) as u8;
        offset += 1;
    }
    table
}

/// Compact error codes returned from the `#[target_feature]` Snappy kernel so no string
/// formatting, allocation, or closures exist inside SIMD-monomorphized loops.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(crate) enum SnappyError {
    EmptyInput,
    InvalidVarint,
    DeclaredLengthMismatch { declared: usize, expected: usize },
    Truncated,
    TrailingInput,
    InvalidOffset,
    OutputOverflow,
}

/// Parses the leading Snappy uncompressed-length varint32, returning `(declared_len, header_len)`.
#[inline(always)]
pub(crate) fn read_uncompressed_len(src: &[u8]) -> Result<(usize, usize), SnappyError> {
    if src.is_empty() {
        return Err(SnappyError::EmptyInput);
    }
    let mut result = 0u32;
    let mut shift = 0u32;
    let limit = src.len().min(5);
    let mut i = 0usize;
    while i < limit {
        let b = src[i];
        if shift == 28 && b > 0x0F {
            return Err(SnappyError::InvalidVarint);
        }
        result |= ((b & 0x7F) as u32) << shift;
        i += 1;
        if (b & 0x80) == 0 {
            return Ok((result as usize, i));
        }
        shift += 7;
    }
    Err(SnappyError::InvalidVarint)
}

/// Decompresses raw Snappy block `src` directly into uninitialized destination `dst`.
///
/// When `is_partial` is `false`, validates that the declared uncompressed length equals
/// `expected_len`, decompresses all `expected_len` bytes, and verifies that no trailing
/// compressed bytes remain.
///
/// When `is_partial` is `true`, validates that the declared uncompressed length equals
/// `expected_len` and halts as soon as `target_len.min(expected_len)` bytes have been written.
///
/// # Safety
/// `dst` must be valid for writes of `target_len.min(expected_len)` bytes (or `expected_len`
/// bytes when `!is_partial`), and must not overlap `src`.
pub(crate) unsafe fn snappy_decompress_uninit(
    tier: Tier,
    src: &[u8],
    dst: *mut u8,
    expected_len: usize,
    target_len: usize,
    is_partial: bool,
) -> Result<usize, SnappyError> {
    if src.is_empty() && expected_len == 0 {
        return Ok(0);
    }
    let (declared_len, header_len) = read_uncompressed_len(src)?;
    if declared_len != expected_len {
        return Err(SnappyError::DeclaredLengthMismatch {
            declared: declared_len,
            expected: expected_len,
        });
    }
    let effective_target = if is_partial {
        target_len.min(declared_len)
    } else {
        declared_len
    };
    let body = &src[header_len..];
    if effective_target == 0 {
        if !is_partial && !body.is_empty() {
            return Err(SnappyError::TrailingInput);
        }
        return Ok(0);
    }
    dispatch(
        tier,
        SnappyDecompressTask {
            body,
            dst,
            declared_len,
            target_len: effective_target,
            is_partial,
        },
    )
}

/// Safe slice wrapper for partial prefix decompression using the best detected CPU SIMD tier.
#[cfg(test)]
pub(crate) fn snappy_decompress_prefix(
    src: &[u8],
    dst: &mut [u8],
    expected_len: usize,
) -> Result<usize, SnappyError> {
    snappy_decompress_with_tier(Tier::detect(), src, dst, expected_len, true)
}

/// Safe slice wrapper parameterized by [`Tier`] (used to verify every SIMD tier and Scalar).
#[cfg(test)]
pub(crate) fn snappy_decompress_with_tier(
    tier: Tier,
    src: &[u8],
    dst: &mut [u8],
    expected_len: usize,
    is_partial: bool,
) -> Result<usize, SnappyError> {
    let target_len = if is_partial {
        dst.len().min(expected_len)
    } else {
        if dst.len() < expected_len {
            return Err(SnappyError::OutputOverflow);
        }
        expected_len
    };
    // SAFETY: `dst` has at least `target_len` writable bytes and does not alias `src`.
    unsafe {
        snappy_decompress_uninit(
            tier,
            src,
            dst.as_mut_ptr(),
            expected_len,
            target_len,
            is_partial,
        )
    }
}

/// Reads `extra` (`1..=4`) little-endian bytes from `ptr` without over-reading past `ptr + extra`.
#[inline(always)]
unsafe fn read_le_exact(ptr: *const u8, extra: usize) -> u32 {
    let mut val = 0u32;
    let mut i = 0usize;
    while i < extra {
        // SAFETY: caller verified `extra` readable bytes at `ptr`.
        val |= (unsafe { *ptr.add(i) } as u32) << (i * 8);
        i += 1;
    }
    val
}

/// Loads 16 unaligned bytes as a SIMD vector register (`ldr q` on NEON, `vmovdqu` on AVX2/AVX-512).
#[inline(always)]
unsafe fn load_u8x16(ptr: *const u8) -> u8x16 {
    // SAFETY: caller verified 16 readable bytes at `ptr`.
    unsafe { ptr.cast::<u8x16>().read_unaligned() }
}

/// Stores 16 unaligned bytes from a SIMD vector register (`str q` on NEON, `vmovdqu` on AVX2/AVX-512).
#[inline(always)]
unsafe fn store_u8x16(ptr: *mut u8, val: u8x16) {
    // SAFETY: caller verified 16 writable bytes at `ptr`.
    unsafe { ptr.cast::<u8x16>().write_unaligned(val) };
}

/// Loads 32 unaligned bytes (`ldp q` on NEON, `vmovdqu ymm` on AVX2/AVX-512).
#[inline(always)]
unsafe fn load_u8x32(ptr: *const u8) -> u8x32 {
    // SAFETY: caller verified 32 readable bytes at `ptr`.
    unsafe { ptr.cast::<u8x32>().read_unaligned() }
}

/// Stores 32 unaligned bytes (`stp q` on NEON, `vmovdqu ymm` on AVX2/AVX-512).
#[inline(always)]
unsafe fn store_u8x32(ptr: *mut u8, val: u8x32) {
    // SAFETY: caller verified 32 writable bytes at `ptr`.
    unsafe { ptr.cast::<u8x32>().write_unaligned(val) };
}

struct SnappyDecompressTask<'a> {
    body: &'a [u8],
    dst: *mut u8,
    declared_len: usize,
    target_len: usize,
    is_partial: bool,
}

impl SimdTask for SnappyDecompressTask<'_> {
    type Output = Result<usize, SnappyError>;

    #[inline(always)]
    fn run<S: Simd>(self, simd: S) -> Result<usize, SnappyError> {
        let body = self.body;
        let dst_base = self.dst;
        let declared_len = self.declared_len;
        let target_len = self.target_len;
        let is_partial = self.is_partial;

        let src_base = body.as_ptr();
        // SAFETY: `src_end` is one-past-end of `body`; `dst_end` is one-past-end of `dst[..target_len]`.
        let src_end = unsafe { src_base.add(body.len()) };
        let dst_end = unsafe { dst_base.add(target_len) };

        let mut ip = src_base;
        let mut op = dst_base;

        // Fast SIMD loop: requires `SRC_SLOP` readable input bytes and `DST_SLOP` writable
        // output bytes ahead of `ip` / `op` so short literals and all copies execute without
        // per-chunk tail checks. Guarding on `len > SLOP` guarantees `sub(SLOP)` stays strictly
        // in-bounds.
        if body.len() > SRC_SLOP && target_len > DST_SLOP {
            // SAFETY: `body.len() > SRC_SLOP` and `target_len > DST_SLOP`.
            let fast_src_end = unsafe { src_end.sub(SRC_SLOP) };
            let fast_dst_end = unsafe { dst_end.sub(DST_SLOP) };
            // SAFETY: `ip <= fast_src_end` guarantees >= 72 readable bytes at `ip`.
            let mut preload = unsafe { ip.cast::<u32>().read_unaligned() }.to_le();

            while ip <= fast_src_end && op <= fast_dst_end {
                let tag = (preload & 0xFF) as usize;
                let tag_type = tag & 0x03;

                if tag_type == 0 {
                    // Literal token.
                    if tag < 60 * 4 {
                        let len = (tag >> 2) + 1;
                        // SAFETY: `ip <= fast_src_end` guarantees >= 72 readable bytes (`lit_src`
                        // has >= 71, so 64-byte SIMD load stays in-bounds), and `ip + len + 1 <=
                        // src_end - 11` leaves >= 4 readable bytes for `preload`. `op` has >= 80
                        // writable bytes.
                        unsafe {
                            let lit_src = ip.add(1);
                            ip = ip.add(len + 1);
                            preload = ip.cast::<u32>().read_unaligned().to_le();
                            if len <= 16 {
                                store_u8x16(op, load_u8x16(lit_src));
                            } else {
                                store_u8x32(op, load_u8x32(lit_src));
                                store_u8x32(op.add(32), load_u8x32(lit_src.add(32)));
                            }
                            op = op.add(len);
                        }
                    } else {
                        // Long literal (> 60 bytes): 1..=4 little-endian length bytes at `ip + 1`.
                        let extra = (tag >> 2) - 59;
                        // SAFETY: `ip <= fast_src_end` guarantees >= 5 readable bytes.
                        let raw_len = unsafe { ip.add(1).cast::<u32>().read_unaligned() }.to_le();
                        let long_len = (raw_len & WORD_MASK[extra])
                            .checked_add(1)
                            .ok_or(SnappyError::OutputOverflow)?
                            as usize;
                        // SAFETY: `1 + extra <= 5 <= SRC_SLOP`.
                        ip = unsafe { ip.add(1 + extra) };
                        // SAFETY: `ip <= src_end`, `dst_base <= op <= dst_end`.
                        let rem_src = unsafe { src_end.offset_from(ip) } as usize;
                        let written = unsafe { op.offset_from(dst_base) } as usize;
                        let rem_declared = declared_len - written;
                        if long_len > rem_declared {
                            return Err(SnappyError::OutputOverflow);
                        }
                        if long_len > rem_src {
                            return Err(SnappyError::Truncated);
                        }
                        let rem_dst = target_len - written;
                        if is_partial && long_len >= rem_dst {
                            // SAFETY: `rem_dst <= long_len <= rem_src`, buffers do not overlap.
                            unsafe { ptr::copy_nonoverlapping(ip, op, rem_dst) };
                            return Ok(target_len);
                        }
                        if long_len > rem_dst {
                            return Err(SnappyError::OutputOverflow);
                        }
                        // SAFETY: `long_len <= rem_src` and `long_len <= rem_dst`, non-overlapping.
                        unsafe {
                            ptr::copy_nonoverlapping(ip, op, long_len);
                            ip = ip.add(long_len);
                            op = op.add(long_len);
                        }
                        if ip <= fast_src_end && op <= fast_dst_end {
                            // SAFETY: `ip <= fast_src_end` guarantees >= 72 readable bytes.
                            preload = unsafe { ip.cast::<u32>().read_unaligned() }.to_le();
                        } else {
                            break;
                        }
                    }
                } else if tag_type == 1 {
                    // Copy-1: `len` is always in `4..=11` (`<= 16`), `ip` advances by constant 2.
                    let len = ((tag >> 2) & 0x07) + 4;
                    let offset = ((tag & 0xE0) << 3) | (((preload >> 8) & 0xFF) as usize);
                    // SAFETY: `ip <= fast_src_end` guarantees >= 72 readable bytes; `ip + 2` has >= 70.
                    unsafe {
                        ip = ip.add(2);
                        preload = ip.cast::<u32>().read_unaligned().to_le();
                    }
                    // SAFETY: `dst_base <= op`.
                    let written = unsafe { op.offset_from(dst_base) } as usize;
                    if offset.wrapping_sub(1) >= written {
                        return Err(SnappyError::InvalidOffset);
                    }
                    // SAFETY: `1 <= offset <= written`, `op` has >= 80 writable bytes.
                    unsafe {
                        let copy_src = op.sub(offset);
                        if offset >= 16 {
                            store_u8x16(op, load_u8x16(copy_src));
                        } else if offset >= 8 {
                            let w0 = copy_src.cast::<u64>().read_unaligned();
                            op.cast::<u64>().write_unaligned(w0);
                            let w1 = copy_src.add(8).cast::<u64>().read_unaligned();
                            op.add(8).cast::<u64>().write_unaligned(w1);
                        } else if S::HAS_SHUFFLE && written >= 16 {
                            let recent = load_u8x16(op.sub(16));
                            let idx = u8x16::from_array(RLE_SHUFFLE_FROM_END[offset]);
                            store_u8x16(op, simd.shuffle(recent, idx));
                        } else {
                            let mut i = 0usize;
                            while i < len {
                                *op.add(i) = *copy_src.add(i);
                                i += 1;
                            }
                        }
                        op = op.add(len);
                    }
                } else {
                    // Copy-2 (`ip += 3`) or Copy-4 (`ip += 5`): `len` in `1..=64`.
                    let len = (tag >> 2) + 1;
                    // SAFETY: `ip <= fast_src_end` guarantees >= 72 readable bytes.
                    let offset = unsafe {
                        let off = if tag_type == 2 {
                            ip = ip.add(3);
                            ((preload >> 8) & 0xFFFF) as usize
                        } else {
                            let v = ip.add(1).cast::<u32>().read_unaligned().to_le() as usize;
                            ip = ip.add(5);
                            v
                        };
                        preload = ip.cast::<u32>().read_unaligned().to_le();
                        off
                    };
                    // SAFETY: `dst_base <= op`.
                    let written = unsafe { op.offset_from(dst_base) } as usize;
                    if offset.wrapping_sub(1) >= written {
                        return Err(SnappyError::InvalidOffset);
                    }
                    // SAFETY: `1 <= offset <= written`, `op` has >= 80 writable bytes.
                    unsafe {
                        let copy_src = op.sub(offset);
                        if offset >= 32 {
                            store_u8x32(op, load_u8x32(copy_src));
                            if len > 32 {
                                store_u8x32(op.add(32), load_u8x32(copy_src.add(32)));
                            }
                        } else if offset >= 16 {
                            store_u8x16(op, load_u8x16(copy_src));
                            if len > 16 {
                                store_u8x16(op.add(16), load_u8x16(copy_src.add(16)));
                                store_u8x16(op.add(32), load_u8x16(copy_src.add(32)));
                                store_u8x16(op.add(48), load_u8x16(copy_src.add(48)));
                            }
                        } else if offset >= 8 && len <= 16 {
                            let w0 = copy_src.cast::<u64>().read_unaligned();
                            op.cast::<u64>().write_unaligned(w0);
                            let w1 = copy_src.add(8).cast::<u64>().read_unaligned();
                            op.add(8).cast::<u64>().write_unaligned(w1);
                        } else if S::HAS_SHUFFLE && written >= 16 {
                            let recent = load_u8x16(op.sub(16));
                            let idx = u8x16::from_array(RLE_SHUFFLE_FROM_END[offset]);
                            let pattern = simd.shuffle(recent, idx);
                            store_u8x16(op, pattern);
                            if len > 16 {
                                let step = PATTERN_STEP[offset] as usize;
                                let mut off = step;
                                while off < len {
                                    store_u8x16(op.add(off), pattern);
                                    off += step;
                                }
                            }
                        } else {
                            let mut i = 0usize;
                            while i < len {
                                *op.add(i) = *copy_src.add(i);
                                i += 1;
                            }
                        }
                        op = op.add(len);
                    }
                }
            }
        }

        // Exact-bounds tail loop: handles the last <= 80 output bytes (or small blocks) with
        // zero over-reads and zero over-writes past `dst_end`.
        while op < dst_end {
            if ip >= src_end {
                return Err(SnappyError::Truncated);
            }
            // SAFETY: `ip < src_end`.
            let tag = unsafe { *ip };
            ip = unsafe { ip.add(1) };

            if (tag & 0x03) == 0 {
                let len = if tag < 60 * 4 {
                    ((tag >> 2) as usize) + 1
                } else {
                    let extra = ((tag >> 2) as usize) - 59;
                    // SAFETY: `ip <= src_end`.
                    let rem_src = unsafe { src_end.offset_from(ip) } as usize;
                    if rem_src < extra {
                        return Err(SnappyError::Truncated);
                    }
                    // SAFETY: `extra <= rem_src`.
                    let val = unsafe { read_le_exact(ip, extra) };
                    ip = unsafe { ip.add(extra) };
                    val.checked_add(1).ok_or(SnappyError::OutputOverflow)? as usize
                };
                // SAFETY: `ip <= src_end`, `dst_base <= op < dst_end`.
                let rem_src = unsafe { src_end.offset_from(ip) } as usize;
                let written = unsafe { op.offset_from(dst_base) } as usize;
                let rem_declared = declared_len - written;
                if len > rem_declared {
                    return Err(SnappyError::OutputOverflow);
                }
                if len > rem_src {
                    return Err(SnappyError::Truncated);
                }
                let rem_dst = target_len - written;
                if is_partial && len >= rem_dst {
                    // SAFETY: `rem_dst <= len <= rem_src`, buffers do not overlap.
                    unsafe { ptr::copy_nonoverlapping(ip, op, rem_dst) };
                    return Ok(target_len);
                }
                if len > rem_dst {
                    return Err(SnappyError::OutputOverflow);
                }
                // SAFETY: `len <= rem_src` and `len <= rem_dst`, buffers do not overlap.
                unsafe {
                    ptr::copy_nonoverlapping(ip, op, len);
                    ip = ip.add(len);
                    op = op.add(len);
                }
            } else {
                let entry = CHAR_TABLE[tag as usize] as usize;
                let len = entry & 0xFF;
                let extra = (entry >> 11) & 0x07;
                let offset_hi = entry & 0x0700;
                // SAFETY: `ip <= src_end`.
                let rem_src = unsafe { src_end.offset_from(ip) } as usize;
                if rem_src < extra {
                    return Err(SnappyError::Truncated);
                }
                // SAFETY: `extra <= rem_src`.
                let val = unsafe { read_le_exact(ip, extra) };
                ip = unsafe { ip.add(extra) };
                let offset = offset_hi + (val as usize);
                // SAFETY: `dst_base <= op < dst_end`.
                let written = unsafe { op.offset_from(dst_base) } as usize;
                if offset.wrapping_sub(1) >= written {
                    return Err(SnappyError::InvalidOffset);
                }
                let rem_declared = declared_len - written;
                if len > rem_declared {
                    return Err(SnappyError::OutputOverflow);
                }
                let rem_dst = target_len - written;
                let to_write = if is_partial {
                    len.min(rem_dst)
                } else {
                    if len > rem_dst {
                        return Err(SnappyError::OutputOverflow);
                    }
                    len
                };
                // SAFETY: `1 <= offset <= written` and `to_write <= rem_dst`.
                let src_ptr = unsafe { op.sub(offset) };
                if offset >= to_write {
                    // SAFETY: `[src_ptr..src_ptr+to_write)` lies strictly before `op`.
                    unsafe { ptr::copy_nonoverlapping(src_ptr, op, to_write) };
                } else {
                    // SAFETY: overlapping copy; each read `< op + i` is already initialized.
                    unsafe {
                        let mut i = 0usize;
                        while i < to_write {
                            *op.add(i) = *src_ptr.add(i);
                            i += 1;
                        }
                    }
                }
                // SAFETY: `op + to_write <= dst_end`.
                op = unsafe { op.add(to_write) };
            }
        }

        if !is_partial && ip != src_end {
            return Err(SnappyError::TrailingInput);
        }
        // SAFETY: `dst_base <= op <= dst_end`.
        Ok(unsafe { op.offset_from(dst_base) } as usize)
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::kernel::simd::Isa;
    use parquet2::compression::{compress, decompress, Compression, CompressionOptions};
    use rand::rngs::StdRng;
    use rand::{RngExt, SeedableRng};

    fn snappy_compress(input: &[u8]) -> Vec<u8> {
        let mut out = Vec::new();
        compress(CompressionOptions::Snappy, input, &mut out).unwrap();
        out
    }

    fn snap_reference_decompress(compressed: &[u8], expected_len: usize) -> Result<Vec<u8>, ()> {
        let mut out = vec![0u8; expected_len];
        decompress(Compression::Snappy, compressed, &mut out)
            .map(|()| out)
            .map_err(|_| ())
    }

    fn encode_varint(mut n: u32, out: &mut Vec<u8>) {
        loop {
            let mut b = (n & 0x7F) as u8;
            n >>= 7;
            if n != 0 {
                b |= 0x80;
            }
            out.push(b);
            if n == 0 {
                break;
            }
        }
    }

    fn supported_tiers() -> Vec<Tier> {
        Isa::ALL
            .iter()
            .copied()
            .filter(|isa| isa.is_supported())
            .map(|isa| Tier::new(isa).unwrap())
            .collect()
    }

    #[test]
    fn snappy_simd_all_tiers_empty_literals_and_lengths() {
        let tiers = supported_tiers();
        assert!(!tiers.is_empty());

        let lengths: [usize; 22] = [
            0, 1, 2, 3, 7, 15, 16, 17, 31, 32, 33, 59, 60, 61, 63, 64, 65, 79, 80, 81, 256, 70_000,
        ];
        for &len in &lengths {
            // Incompressible pseudo-random payload (exercises short & long literals).
            let mut rng = StdRng::seed_from_u64(0x5A5A_0000 + len as u64);
            let data: Vec<u8> = (0..len).map(|_| rng.random::<u8>()).collect();
            let comp = snappy_compress(&data);
            let reference = snap_reference_decompress(&comp, len).unwrap();
            assert_eq!(reference, data);

            for &tier in &tiers {
                let mut out = vec![0xEEu8; len];
                let n = snappy_decompress_with_tier(tier, &comp, &mut out, len, false).unwrap();
                assert_eq!(n, len);
                assert_eq!(out, data, "tier={:?} len={len}", tier.isa());
            }
        }
    }

    #[test]
    fn snappy_simd_rle_overlapping_offsets_1_to_32_all_lengths() {
        let tiers = supported_tiers();
        // Hand-craft raw Snappy streams testing EVERY copy tag (Copy-1, Copy-2, Copy-4),
        // EVERY offset 1..=32 (both written < 16 and written >= 16), and copy lengths 1..=64.
        for prefix_pad in [0usize, 16, 32] {
            for offset in 1usize..=32 {
                for copy_len in [1usize, 4, 7, 11, 15, 16, 17, 31, 32, 48, 63, 64] {
                    // Build initial literal of length max(prefix_pad, offset) so offset is valid.
                    let lit_len = prefix_pad.max(offset);
                    let mut expected = Vec::with_capacity(lit_len + copy_len + 96);
                    for i in 0..lit_len {
                        expected.push(((i * 37 + offset * 13 + 1) & 0xFF) as u8);
                    }
                    for _ in 0..copy_len {
                        let b = expected[expected.len() - offset];
                        expected.push(b);
                    }
                    // Add 96-byte trailing literal so the copy executes inside the fast SIMD loop
                    // as well as testing without trailing literal (tail loop).
                    for trailing in [0usize, 96] {
                        let mut full_expected = expected.clone();
                        for i in 0..trailing {
                            full_expected.push(((i * 11 + 7) & 0xFF) as u8);
                        }

                        // Test with Copy-1 (when valid), Copy-2, and Copy-4.
                        let mut tags_to_test: Vec<u8> = vec![2, 3];
                        if (4..=11).contains(&copy_len) && offset < 2048 {
                            tags_to_test.push(1);
                        }
                        for copy_kind in tags_to_test {
                            let mut stream = Vec::new();
                            encode_varint(full_expected.len() as u32, &mut stream);
                            // Literal (lit_len <= 32 < 60)
                            stream.push(((lit_len - 1) as u8) << 2);
                            stream.extend_from_slice(&full_expected[..lit_len]);
                            // Copy element
                            match copy_kind {
                                1 => {
                                    let tag = 1u8
                                        | (((copy_len - 4) as u8) << 2)
                                        | (((offset >> 8) as u8) << 5);
                                    stream.push(tag);
                                    stream.push((offset & 0xFF) as u8);
                                }
                                2 => {
                                    let tag = 2u8 | (((copy_len - 1) as u8) << 2);
                                    stream.push(tag);
                                    stream.extend_from_slice(&(offset as u16).to_le_bytes());
                                }
                                3 => {
                                    let tag = 3u8 | (((copy_len - 1) as u8) << 2);
                                    stream.push(tag);
                                    stream.extend_from_slice(&(offset as u32).to_le_bytes());
                                }
                                _ => unreachable!(),
                            }
                            if trailing > 0 {
                                // Long literal (96 bytes: extra=1 byte encoding len-1=95)
                                stream.push(60 << 2);
                                stream.push((trailing - 1) as u8);
                                stream.extend_from_slice(&full_expected[lit_len + copy_len..]);
                            }

                            let reference =
                                snap_reference_decompress(&stream, full_expected.len()).unwrap();
                            assert_eq!(reference, full_expected);

                            for &tier in &tiers {
                                let mut out = vec![0xCCu8; full_expected.len()];
                                let n = snappy_decompress_with_tier(
                                    tier,
                                    &stream,
                                    &mut out,
                                    full_expected.len(),
                                    false,
                                )
                                .unwrap();
                                assert_eq!(n, full_expected.len());
                                assert_eq!(
                                    out, full_expected,
                                    "tier={:?} pad={prefix_pad} off={offset} len={copy_len} kind={copy_kind} trailing={trailing}",
                                    tier.isa()
                                );
                            }
                        }
                    }
                }
            }
        }
    }

    #[test]
    fn snappy_simd_partial_prefix_every_boundary() {
        let tiers = supported_tiers();
        // Mix of realistic URL-like wide strings, RLE runs, and long literals (~16 KiB).
        let mut payload = Vec::new();
        for i in 0..250usize {
            let url = format!(
                "https://www.example-analytics.com/search?q=questdb_parquet_{}&utm_source=google&ref={}\n",
                i % 19,
                i
            );
            payload.extend_from_slice(url.as_bytes());
            if i % 10 == 0 {
                payload.extend(std::iter::repeat_n(b'A', 45));
            }
        }
        let comp = snappy_compress(&payload);
        assert_eq!(
            snap_reference_decompress(&comp, payload.len()).unwrap(),
            payload
        );

        // Test every byte prefix 0..=300 and key boundaries up to payload.len(),
        // verifying zero out-of-bounds writes via sentinel bytes right after `target`.
        let mut targets: Vec<usize> = (0..=300).collect();
        for extra in [
            512,
            1_024,
            4_095,
            4_096,
            4_097,
            payload.len() - 81,
            payload.len() - 80,
            payload.len() - 79,
            payload.len() - 1,
            payload.len(),
        ] {
            if extra <= payload.len() {
                targets.push(extra);
            }
        }

        for &tier in &tiers {
            for &target in &targets {
                let mut guarded = vec![0xA5u8; target + 32];
                let n = snappy_decompress_with_tier(
                    tier,
                    &comp,
                    &mut guarded[..target],
                    payload.len(),
                    true,
                )
                .unwrap();
                assert_eq!(n, target);
                assert_eq!(
                    &guarded[..target],
                    &payload[..target],
                    "tier={:?} target={target}",
                    tier.isa()
                );
                assert!(
                    guarded[target..].iter().all(|&b| b == 0xA5),
                    "overwrote sentinel past target={target}"
                );
            }
        }
    }

    #[test]
    fn snappy_simd_rejects_all_corrupt_and_hostile_streams() {
        let tiers = supported_tiers();
        let valid_payload = b"https://www.google.com/search?q=questdb_snappy_simd_validation_test_0123456789_repeated_repeated_repeated";
        let valid_comp = snappy_compress(valid_payload);

        // Craft hostile cases:
        // 1. Empty input with non-zero expected length
        // 2. Unterminated varint (5 continuation bytes, 6 bytes, overflow > u32::MAX)
        // 3. Declared length mismatch (too small / too large)
        // 4. Copy with offset = 0 (Copy-1, Copy-2, Copy-4)
        // 5. Copy with offset > written (Copy-1, Copy-2, Copy-4)
        // 6. Copy overflowing declared_len
        // 7. Literal overflowing declared_len (short literal and 4-byte u32::MAX literal)
        // 8. Truncated literal / truncated copy offset
        // 9. Trailing garbage bytes after exact declared_len
        let mut cases: Vec<(&str, Vec<u8>, usize)> = vec![
            ("empty_nonzero", vec![], 16),
            (
                "unterminated_varint",
                vec![0x80, 0x80, 0x80, 0x80, 0x80],
                16,
            ),
            (
                "overflow_varint_5th_byte",
                vec![0x80, 0x80, 0x80, 0x80, 0x10],
                16,
            ),
            ("short_varint_eof", vec![0x80], 16),
            (
                "declared_mismatch_small",
                valid_comp.clone(),
                valid_payload.len() + 1,
            ),
            (
                "declared_mismatch_large",
                valid_comp.clone(),
                valid_payload.len() - 1,
            ),
            ("copy1_offset_zero", vec![10, 0x00, b'a', 0x01, 0x00], 10),
            (
                "copy2_offset_zero",
                vec![10, 0x00, b'a', 0x02, 0x00, 0x00],
                10,
            ),
            (
                "copy4_offset_zero",
                vec![10, 0x00, b'a', 0x03, 0x00, 0x00, 0x00, 0x00],
                10,
            ),
            (
                "copy1_offset_gt_written",
                vec![10, 0x00, b'a', 0x01, 0x02],
                10,
            ),
            (
                "copy2_offset_gt_written",
                vec![10, 0x00, b'a', 0x02, 0x05, 0x00],
                10,
            ),
            (
                "copy4_offset_gt_written",
                vec![10, 0x00, b'a', 0x03, 0xFF, 0xFF, 0x00, 0x00],
                10,
            ),
            ("copy1_at_start_zero_written", vec![4, 0x01, 0x01], 4),
            (
                "copy_overflows_declared",
                vec![4, 0x00, b'a', 0x01, 0x01],
                4,
            ),
            (
                "short_lit_overflows_declared",
                vec![2, 5 << 2, 1, 2, 3, 4, 5, 6],
                2,
            ),
            (
                "u32_max_lit_len",
                vec![10, 63 << 2, 0xFF, 0xFF, 0xFF, 0xFF, 0x00],
                10,
            ),
            ("truncated_short_lit", vec![10, 9 << 2, 1, 2, 3], 10),
            ("truncated_long_lit_hdr", vec![100, 62 << 2, 0x01], 100),
            ("truncated_copy2_off", vec![10, 0x00, b'a', 0x02, 0x01], 10),
            (
                "truncated_copy4_off",
                vec![10, 0x00, b'a', 0x03, 0x01, 0x00],
                10,
            ),
            ("trailing_byte_after_zero", vec![0x00, 0x00], 0),
        ];
        // Truncate valid compressed stream at every single byte index.
        for cut in 1..valid_comp.len() {
            cases.push((
                "truncated_valid",
                valid_comp[..cut].to_vec(),
                valid_payload.len(),
            ));
        }
        // Append trailing garbage to valid compressed stream.
        let mut with_trailing = valid_comp.clone();
        with_trailing.push(0x00);
        cases.push(("trailing_garbage", with_trailing, valid_payload.len()));

        // Large stream (> SRC_SLOP & > DST_SLOP) with hostile cases strictly inside the fast loop:
        // (a) Copy-2 invalid offset, (b) Copy-1 invalid offset, (c) Copy-4 invalid offset,
        // (d) long literal > rem_declared, (e) long literal > rem_src, (f) u32::MAX long literal.
        let mut fast_bad_copy2 = Vec::new();
        encode_varint(256, &mut fast_bad_copy2);
        fast_bad_copy2.push(15 << 2);
        fast_bad_copy2.extend_from_slice(&[b'x'; 16]);
        fast_bad_copy2.push(0x02 | (7 << 2)); // Copy-2 len=8
        fast_bad_copy2.extend_from_slice(&17u16.to_le_bytes()); // offset 17 > written 16
        fast_bad_copy2.extend_from_slice(&[0u8; 100]); // ensure src > SRC_SLOP
        cases.push(("fast_loop_bad_copy2_offset", fast_bad_copy2, 256));

        let mut fast_bad_copy1 = Vec::new();
        encode_varint(256, &mut fast_bad_copy1);
        fast_bad_copy1.push(15 << 2);
        fast_bad_copy1.extend_from_slice(&[b'x'; 16]);
        fast_bad_copy1.push(0x01); // Copy-1 len=4, offset=17 > written=16
        fast_bad_copy1.push(17);
        fast_bad_copy1.extend_from_slice(&[0u8; 100]);
        cases.push(("fast_loop_bad_copy1_offset", fast_bad_copy1, 256));

        let mut fast_bad_copy4 = Vec::new();
        encode_varint(256, &mut fast_bad_copy4);
        fast_bad_copy4.push(15 << 2);
        fast_bad_copy4.extend_from_slice(&[b'x'; 16]);
        fast_bad_copy4.push(0x03 | (3 << 2)); // Copy-4 len=4, offset=17 > written=16
        fast_bad_copy4.extend_from_slice(&17u32.to_le_bytes());
        fast_bad_copy4.extend_from_slice(&[0u8; 100]);
        cases.push(("fast_loop_bad_copy4_offset", fast_bad_copy4, 256));

        let mut fast_long_lit_overflow = Vec::new();
        encode_varint(200, &mut fast_long_lit_overflow);
        fast_long_lit_overflow.push(60 << 2); // 1-byte long literal
        fast_long_lit_overflow.push(250); // len = 251 > rem_declared = 200
        fast_long_lit_overflow.extend_from_slice(&[b'a'; 260]); // > SRC_SLOP & >= len
        cases.push(("fast_loop_long_lit_overflow", fast_long_lit_overflow, 200));

        let mut fast_long_lit_trunc = Vec::new();
        encode_varint(400, &mut fast_long_lit_trunc);
        fast_long_lit_trunc.push(61 << 2); // 2-byte long literal
        fast_long_lit_trunc.extend_from_slice(&299u16.to_le_bytes()); // len = 300 <= rem_declared, > rem_src
        fast_long_lit_trunc.extend_from_slice(&[b'b'; 120]); // > SRC_SLOP, < 300
        cases.push(("fast_loop_long_lit_trunc", fast_long_lit_trunc, 400));

        let mut fast_long_lit_u32_max = Vec::new();
        encode_varint(256, &mut fast_long_lit_u32_max);
        fast_long_lit_u32_max.push(63 << 2); // 4-byte long literal
        fast_long_lit_u32_max.extend_from_slice(&u32::MAX.to_le_bytes());
        fast_long_lit_u32_max.extend_from_slice(&[b'c'; 100]);
        cases.push(("fast_loop_long_lit_u32_max", fast_long_lit_u32_max, 256));

        for &tier in &tiers {
            for (name, ref input, expected_len) in &cases {
                let mut out = vec![0x55u8; *expected_len];
                let res = snappy_decompress_with_tier(tier, input, &mut out, *expected_len, false);
                assert!(
                    res.is_err(),
                    "expected error for case={name} tier={:?}, got Ok({res:?})",
                    tier.isa()
                );
            }

            // Partial-prefix (`is_partial == true`) adversarial cases:
            // 1. Truncated long literal straddling `target_len` MUST return `Err(Truncated)`.
            let mut partial_trunc_lit = Vec::new();
            encode_varint(400, &mut partial_trunc_lit);
            partial_trunc_lit.push(61 << 2); // 2-byte long literal len = 250
            partial_trunc_lit.extend_from_slice(&249u16.to_le_bytes());
            partial_trunc_lit.extend_from_slice(&[b'k'; 120]); // > SRC_SLOP, < 250
            let mut pbuf = vec![0x33u8; 160];
            assert_eq!(
                snappy_decompress_with_tier(tier, &partial_trunc_lit, &mut pbuf, 400, true),
                Err(SnappyError::Truncated)
            );

            // 2. Invalid offset before `target_len` MUST return `Err(InvalidOffset)`.
            let mut partial_bad_off = Vec::new();
            encode_varint(400, &mut partial_bad_off);
            partial_bad_off.push(15 << 2);
            partial_bad_off.extend_from_slice(&[b'm'; 16]);
            partial_bad_off.push(0x01); // Copy-1 offset 20 > written 16
            partial_bad_off.push(20);
            partial_bad_off.extend_from_slice(&[0u8; 120]);
            let mut pbuf2 = vec![0x33u8; 200];
            assert_eq!(
                snappy_decompress_with_tier(tier, &partial_bad_off, &mut pbuf2, 400, true),
                Err(SnappyError::InvalidOffset)
            );

            // 3. Corrupt trailing bytes strictly AFTER `target_len` MUST succeed with exact prefix.
            let mut partial_corrupt_tail = Vec::new();
            encode_varint(512, &mut partial_corrupt_tail);
            // First 160 bytes are a valid long literal ('P' * 160).
            partial_corrupt_tail.push(60 << 2);
            partial_corrupt_tail.push(159);
            partial_corrupt_tail.extend_from_slice(&[b'P'; 160]);
            // Immediately after byte 160, inject a hostile Copy-4 with invalid offset 0x7FFF_FFFF.
            partial_corrupt_tail.push(0x03 | (7 << 2));
            partial_corrupt_tail.extend_from_slice(&0x7FFF_FFFFu32.to_le_bytes());
            let mut pbuf3 = vec![0x33u8; 160];
            assert_eq!(
                snappy_decompress_with_tier(tier, &partial_corrupt_tail, &mut pbuf3, 512, true),
                Ok(160)
            );
            assert_eq!(pbuf3, vec![b'P'; 160]);
        }

        // Random fuzzing of arbitrary byte sequences: must NEVER panic or write out of bounds,
        // and must agree with `snap` on Ok/Err + exact output bytes!
        let mut rng = StdRng::seed_from_u64(0xDEAD_BEEF_1234_5678);
        for _ in 0..500 {
            let src_len = rng.random_range(0..=128);
            let mut raw = vec![0u8; src_len];
            rng.fill(&mut raw[..]);
            let expected_len = rng.random_range(0..=256);
            let ref_res = snap_reference_decompress(&raw, expected_len);
            for &tier in &tiers {
                let mut out = vec![0x77u8; expected_len];
                let got = snappy_decompress_with_tier(tier, &raw, &mut out, expected_len, false);
                match (&ref_res, &got) {
                    (Ok(ref_bytes), Ok(n)) => {
                        assert_eq!(*n, expected_len);
                        assert_eq!(&out, ref_bytes);
                    }
                    (Err(()), Err(_)) => {}
                    (r, g) => panic!(
                        "parity mismatch on random input: tier={:?} ref={r:?} got={g:?} raw={raw:?} expected={expected_len}",
                        tier.isa()
                    ),
                }
            }
        }
    }

    #[test]
    fn snappy_simd_large_realistic_parity_and_long_copy4_offsets() {
        let tiers = supported_tiers();
        // > 128 KiB payload to force Copy-4 (> 64 KiB back-reference) if compressor emits it,
        // plus an explicit Copy-4 block with offset 70_000.
        let mut explicit = Vec::new();
        let base_len = 70_000usize;
        let copy_len = 64usize;
        let total_len = base_len + copy_len + 128;
        let mut expected = Vec::with_capacity(total_len);
        let mut rng = StdRng::seed_from_u64(42);
        for _ in 0..base_len {
            expected.push(rng.random::<u8>());
        }
        for i in 0..copy_len {
            let b = expected[i]; // offset = 70_000
            expected.push(b);
        }
        for i in 0..128 {
            expected.push((i * 3) as u8);
        }
        encode_varint(total_len as u32, &mut explicit);
        // Long literal of 70_000 bytes (3-byte length: tag = 62 << 2, val = 69_999)
        explicit.push(62 << 2);
        let lit_minus_1 = (base_len - 1) as u32;
        explicit.push((lit_minus_1 & 0xFF) as u8);
        explicit.push(((lit_minus_1 >> 8) & 0xFF) as u8);
        explicit.push(((lit_minus_1 >> 16) & 0xFF) as u8);
        explicit.extend_from_slice(&expected[..base_len]);
        // Copy-4 of 64 bytes at offset 70_000
        explicit.push(3u8 | (((copy_len - 1) as u8) << 2));
        explicit.extend_from_slice(&(base_len as u32).to_le_bytes());
        // Trailing 128-byte literal
        explicit.push(60 << 2);
        explicit.push(127);
        explicit.extend_from_slice(&expected[base_len + copy_len..]);

        assert_eq!(
            snap_reference_decompress(&explicit, total_len).unwrap(),
            expected
        );
        for &tier in &tiers {
            let mut out = vec![0u8; total_len];
            let n =
                snappy_decompress_with_tier(tier, &explicit, &mut out, total_len, false).unwrap();
            assert_eq!(n, total_len);
            assert_eq!(out, expected);
        }
        // Also test prefix helper directly on this stream.
        let mut prefix = vec![0u8; 4096];
        assert_eq!(
            snappy_decompress_prefix(&explicit, &mut prefix, total_len).unwrap(),
            4096
        );
        assert_eq!(prefix, &expected[..4096]);
    }

    #[test]
    #[ignore]
    fn bench_snappy_simd_vs_snap_reference() {
        use std::hint::black_box;
        use std::time::Instant;

        // 1. Wide-VARCHAR realistic URL/SearchPhrase page (~1 MiB uncompressed, like hits.parquet).
        let mut wide_varchar = Vec::with_capacity(1_048_576);
        let mut i = 0usize;
        while wide_varchar.len() < 1_048_576 {
            let line = format!(
                "https://www.google.com/search?q=questdb+parquet+clickbench+query_{}&hl=en&ref=https://news.example.org/item/{}&utm_medium=organic\n",
                i % 257,
                i
            );
            wide_varchar.extend_from_slice(line.as_bytes());
            i += 1;
        }
        wide_varchar.truncate(1_048_576);

        // 2. Integer / structured delta-like page (~1 MiB uncompressed).
        let mut int_page = Vec::with_capacity(1_048_576);
        for v in 0..(1_048_576 / 8) {
            let ts = 1_700_000_000_000_000i64 + (v as i64) * 1000 + ((v * 17) % 13) as i64;
            int_page.extend_from_slice(&ts.to_le_bytes());
        }

        // 3. RLE-heavy / repetitive page (~1 MiB uncompressed).
        let mut rle_page = Vec::with_capacity(1_048_576);
        for block in 0..16_384usize {
            let pat = (block % 251) as u8;
            rle_page.extend(std::iter::repeat_n(pat, 56));
            rle_page.extend_from_slice(&(block as u64).to_le_bytes());
        }

        // 4. Realistic ClickBench-like varied URLs (~3x compression, mixed short literals & copies).
        let domains = [
            "www.google.com",
            "news.ycombinator.com",
            "en.wikipedia.org",
            "github.com",
            "stackoverflow.com",
            "docs.questdb.io",
            "yandex.ru",
            "mail.example.org",
        ];
        let paths = [
            "/search?q=",
            "/wiki/Time_series_",
            "/questions/",
            "/issues/",
            "/article/2026/",
            "/watch?v=",
            "/product/sku-",
            "/blog/perf-",
        ];
        let mut hits_urls = Vec::with_capacity(1_048_576);
        let mut rng = StdRng::seed_from_u64(0xC11C_B300);
        while hits_urls.len() < 1_048_576 {
            let d = domains[rng.random_range(0..domains.len())];
            let p = paths[rng.random_range(0..paths.len())];
            let slug: u32 = rng.random();
            let q: u16 = rng.random();
            let line = format!("https://{d}{p}{slug:08x}&ref={q:04x}&hl=en\n");
            hits_urls.extend_from_slice(line.as_bytes());
        }
        hits_urls.truncate(1_048_576);

        let tier = Tier::detect();
        for (name, payload) in [
            ("wide_varchar_1MiB", &wide_varchar),
            ("hits_varied_urls_1MiB", &hits_urls),
            ("int64_ts_1MiB", &int_page),
            ("rle_heavy_1MiB", &rle_page),
        ] {
            let comp = snappy_compress(payload);
            let mut dst = vec![0u8; payload.len()];
            // Verify parity before timing.
            let n =
                snappy_decompress_with_tier(tier, &comp, &mut dst, payload.len(), false).unwrap();
            assert_eq!(n, payload.len());
            assert_eq!(&dst, payload);

            let iters = 300u32;
            // Warmup
            for _ in 0..20 {
                decompress(Compression::Snappy, black_box(&comp), black_box(&mut dst)).unwrap();
                snappy_decompress_with_tier(
                    tier,
                    black_box(&comp),
                    black_box(&mut dst),
                    payload.len(),
                    false,
                )
                .unwrap();
            }

            let t0 = Instant::now();
            for _ in 0..iters {
                decompress(Compression::Snappy, black_box(&comp), black_box(&mut dst)).unwrap();
            }
            let snap_secs = t0.elapsed().as_secs_f64();

            let t1 = Instant::now();
            for _ in 0..iters {
                let written = snappy_decompress_with_tier(
                    tier,
                    black_box(&comp),
                    black_box(&mut dst),
                    payload.len(),
                    false,
                )
                .unwrap();
                black_box(written);
            }
            let simd_secs = t1.elapsed().as_secs_f64();

            // Partial prefix (32 KiB = 3.1% of 1 MiB page, typical aux-only DELTA_LENGTH_BYTE_ARRAY).
            let prefix_len = 32_768usize;
            let mut prefix_dst = vec![0u8; prefix_len];
            let t2 = Instant::now();
            for _ in 0..iters {
                let written = snappy_decompress_with_tier(
                    tier,
                    black_box(&comp),
                    black_box(&mut prefix_dst),
                    payload.len(),
                    true,
                )
                .unwrap();
                black_box(written);
            }
            let partial_secs = t2.elapsed().as_secs_f64();

            let total_gb = (payload.len() as f64 * iters as f64) / 1e9;
            let snap_gbs = total_gb / snap_secs;
            let simd_gbs = total_gb / simd_secs;
            println!(
                "{name} ({} -> {} B, tier={:?}): snap={snap_gbs:.2} GB/s, snappy_simd={simd_gbs:.2} GB/s ({:.2}x), partial_32KiB={:.2}x faster than full snap",
                comp.len(),
                payload.len(),
                tier.isa(),
                snap_secs / simd_secs,
                snap_secs / partial_secs,
            );
        }
    }
}
