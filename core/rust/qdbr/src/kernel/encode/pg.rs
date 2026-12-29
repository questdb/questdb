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

//! PostgreSQL Wire Protocol `DataRow` batch encoder (text, binary, and mixed column formats).

use crate::kernel::encode::datetime::{
    write_pg_date, write_pg_timestamp_micro, write_pg_timestamp_nano, MAX_DATETIME_LEN,
};
use crate::kernel::encode::escape::{write_char_utf8, write_utf16_raw};
use crate::kernel::encode::values::{
    read_decimal_magnitude, write_decimal_pg_binary, write_decimal_text, write_f32_finite,
    write_f64_finite, write_geohash, write_i32, write_i64, write_ipv4, write_long256, write_symbol,
    write_uuid, BufWriter, PreparedColumn, RowMap, SymCache, MAX_INLINE_SYM_CACHES,
};
use crate::kernel::encode::{EncodeOutcome, EncodeStatus};
use crate::kernel::error::KernelResult;
use crate::kernel::expr::input::layout;
use crate::kernel::expr::types::{nulls, tag};
use crate::kernel::simd::Simd as Isa;
use std::simd::cmp::SimdPartialEq;
use std::simd::num::{SimdInt, SimdUint};
use std::simd::{
    i8x16, i8x32, i8x8, u16x16, u16x32, u16x8, u32x16, u32x4, u32x8, u64x2, u64x4, u64x8, u8x16,
    u8x32, u8x64, Select, Simd,
};

/// Microseconds between Unix epoch (1970-01-01) and PostgreSQL epoch (2000-01-01).
const PG_EPOCH_OFFSET_USEC: i64 = 946_684_800_000_000;

/// PGWire NULL column marker (`-1` big-endian).
const PG_NULL: u32 = (-1i32) as u32;

/// Pre-swapped big-endian length prefixes written directly via unaligned stores.
const PG_LEN_1_BE: u32 = 1u32.to_be();
const PG_LEN_2_BE: u32 = 2u32.to_be();
const PG_LEN_4_BE: u32 = 4u32.to_be();
const PG_LEN_8_BE: u32 = 8u32.to_be();

/// Rows pre-swapped per SIMD block on the stack.
const BIN_BLOCK: usize = 64;
/// Maximum columns eligible for the L1-resident SIMD binary block path.
const MAX_FAST_BIN_COLS: usize = 16;

/// Encodes `[start_row, start_row + max_rows)` into `out` as complete PGWire `DataRow` messages.
///
/// Stops cleanly on a complete row boundary when `out` cannot hold the next row.
///
/// # Safety
/// Every [`PreparedColumn`] must reference live batch memory for the duration of this call.
#[inline(always)]
pub unsafe fn encode<I: Isa>(
    simd: I,
    cols: &mut [PreparedColumn],
    start_row: usize,
    max_rows: usize,
    out: &mut BufWriter,
) -> KernelResult<EncodeOutcome> {
    let col_count = cols.len();
    if col_count > i16::MAX as usize {
        return Ok(EncodeOutcome {
            rows_written: 0,
            bytes_written: 0,
            status: EncodeStatus::Fallback,
        });
    }
    let is_all_binary = cols.iter().all(|c| c.is_binary);
    let mut sym_caches = [SymCache::new(); MAX_INLINE_SYM_CACHES];

    if is_all_binary {
        if col_count > 0 && col_count <= MAX_FAST_BIN_COLS && has_simd_binary_col(cols) {
            // SAFETY: forwarded to caller.
            return unsafe {
                encode_binary_simd_blocks(simd, cols, start_row, max_rows, &mut sym_caches, out)
            };
        }
        // SAFETY: forwarded to caller.
        unsafe {
            encode_loop::<I, true>(
                simd,
                cols,
                col_count,
                start_row,
                max_rows,
                &mut sym_caches,
                out,
            )
        }
    } else {
        // SAFETY: forwarded to caller.
        unsafe {
            encode_loop::<I, false>(
                simd,
                cols,
                col_count,
                start_row,
                max_rows,
                &mut sym_caches,
                out,
            )
        }
    }
}

#[derive(Copy, Clone, PartialEq, Eq)]
enum BinColPlan {
    TsMicro(usize), // physical start offset in dense LAYOUT_FIXED buffer
    Long(usize),
    Double(usize),
    Date(usize),
    Int(usize),
    Float(usize),
    Short(usize),
    Byte(usize),
    Bool(usize),
    Dynamic,
}

impl BinColPlan {
    #[inline(always)]
    fn classify(col: &PreparedColumn) -> Self {
        if col.layout != layout::FIXED {
            return Self::Dynamic;
        }
        let RowMap::Forward(phys_start) = col.map else {
            return Self::Dynamic;
        };
        match col.tag {
            tag::TIMESTAMP if !col.ty.is_timestamp_nano() => Self::TsMicro(phys_start),
            tag::LONG => Self::Long(phys_start),
            tag::DOUBLE => Self::Double(phys_start),
            tag::DATE => Self::Date(phys_start),
            tag::INT => Self::Int(phys_start),
            tag::FLOAT => Self::Float(phys_start),
            tag::SHORT => Self::Short(phys_start),
            tag::BYTE => Self::Byte(phys_start),
            tag::BOOLEAN => Self::Bool(phys_start),
            _ => Self::Dynamic,
        }
    }

    #[inline(always)]
    const fn fixed_wire_len(self) -> Option<usize> {
        match self {
            Self::TsMicro(_) | Self::Long(_) | Self::Double(_) | Self::Date(_) => Some(12),
            Self::Int(_) | Self::Float(_) => Some(8),
            Self::Short(_) | Self::Byte(_) => Some(6),
            Self::Bool(_) => Some(5),
            Self::Dynamic => None,
        }
    }
}

#[inline(always)]
fn has_simd_binary_col(cols: &[PreparedColumn]) -> bool {
    cols.iter()
        .any(|c| !matches!(BinColPlan::classify(c), BinColPlan::Dynamic))
}

#[repr(align(64))]
#[derive(Copy, Clone)]
struct BinScratch {
    u64s: [u64; BIN_BLOCK],
    null_mask: u64,
}

impl BinScratch {
    #[inline(always)]
    const fn new() -> Self {
        Self { u64s: [0; BIN_BLOCK], null_mask: 0 }
    }

    #[inline(always)]
    fn as_u32_mut(&mut self) -> &mut [u32; BIN_BLOCK] {
        // SAFETY: `[u64; 64]` is 512 bytes aligned to 64; prefix `[u32; 64]` is 256 bytes.
        unsafe { &mut *(self.u64s.as_mut_ptr() as *mut [u32; BIN_BLOCK]) }
    }

    #[inline(always)]
    fn as_u32(&self) -> &[u32; BIN_BLOCK] {
        // SAFETY: see `as_u32_mut`.
        unsafe { &*(self.u64s.as_ptr() as *const [u32; BIN_BLOCK]) }
    }

    #[inline(always)]
    fn as_u16_mut(&mut self) -> &mut [u16; BIN_BLOCK] {
        // SAFETY: `[u64; 64]` is 512 bytes aligned to 64; prefix `[u16; 64]` is 128 bytes.
        unsafe { &mut *(self.u64s.as_mut_ptr() as *mut [u16; BIN_BLOCK]) }
    }

    #[inline(always)]
    fn as_u16(&self) -> &[u16; BIN_BLOCK] {
        // SAFETY: see `as_u16_mut`.
        unsafe { &*(self.u64s.as_ptr() as *const [u16; BIN_BLOCK]) }
    }

    #[inline(always)]
    fn as_u8_mut(&mut self) -> &mut [u8; BIN_BLOCK] {
        // SAFETY: `[u64; 64]` is 512 bytes aligned to 64; prefix `[u8; 64]` is 64 bytes.
        unsafe { &mut *(self.u64s.as_mut_ptr() as *mut [u8; BIN_BLOCK]) }
    }

    #[inline(always)]
    fn as_u8(&self) -> &[u8; BIN_BLOCK] {
        // SAFETY: see `as_u8_mut`.
        unsafe { &*(self.u64s.as_ptr() as *const [u8; BIN_BLOCK]) }
    }
}

/// SIMD 64-bit lane byte-swap + null detection (+ optional PG epoch adjust).
/// `MODE`: `0 = LONG`, `1 = TIMESTAMP_MICRO`, `2 = DOUBLE`, `3 = DATE`.
#[inline(always)]
unsafe fn simd_prep_u64_lanes<const N: usize, const MODE: u8>(
    src: *const u64,
    count: usize,
    dst: &mut [u64; BIN_BLOCK],
) -> u64 {
    let mut i = 0usize;
    let mut null_mask = 0u64;
    let long_null = Simd::<u64, N>::splat(nulls::LONG as u64);
    let epoch = Simd::<u64, N>::splat(PG_EPOCH_OFFSET_USEC as u64);
    let exp_mask = Simd::<u64, N>::splat(0x7FF0_0000_0000_0000u64);
    let thousand = Simd::<u64, N>::splat(1_000u64);

    while i + N <= count {
        // SAFETY: caller guarantees `count` readable `u64`s at `src` and `count <= BIN_BLOCK`.
        let v = unsafe { (src.add(i) as *const Simd<u64, N>).read_unaligned() };
        let nulls = if MODE == 2 {
            (v & exp_mask).simd_eq(exp_mask)
        } else {
            v.simd_eq(long_null)
        };
        let adj = match MODE {
            1 => v - epoch,
            3 => v * thousand - epoch,
            _ => v,
        };
        let swapped = adj.swap_bytes();
        // SAFETY: `i + N <= count <= BIN_BLOCK`.
        unsafe {
            (dst.as_mut_ptr().add(i) as *mut Simd<u64, N>).write_unaligned(swapped);
        }
        null_mask |= nulls.to_bitmask() << i;
        i += N;
    }
    while i < count {
        // SAFETY: `i < count`.
        let raw = unsafe { src.add(i).read_unaligned() };
        let is_null = if MODE == 2 {
            (raw & 0x7FF0_0000_0000_0000u64) == 0x7FF0_0000_0000_0000u64
        } else {
            raw == nulls::LONG as u64
        };
        if is_null {
            null_mask |= 1u64 << i;
        } else {
            let adj = match MODE {
                1 => raw.wrapping_sub(PG_EPOCH_OFFSET_USEC as u64),
                3 => raw
                    .wrapping_mul(1_000)
                    .wrapping_sub(PG_EPOCH_OFFSET_USEC as u64),
                _ => raw,
            };
            dst[i] = adj.swap_bytes();
        }
        i += 1;
    }
    null_mask
}

#[inline(always)]
unsafe fn prep_u64<I: Isa, const MODE: u8>(
    _simd: I,
    src: *const u64,
    count: usize,
    dst: &mut [u64; BIN_BLOCK],
) -> u64 {
    let _ = (u64x2::LEN, u64x4::LEN, u64x8::LEN);
    if I::HAS_WIDE_BYTES {
        // SAFETY: forwarded to caller.
        unsafe { simd_prep_u64_lanes::<8, MODE>(src, count, dst) }
    } else if cfg!(target_arch = "x86_64") && I::HAS_SHUFFLE {
        // SAFETY: forwarded to caller.
        unsafe { simd_prep_u64_lanes::<4, MODE>(src, count, dst) }
    } else {
        // SAFETY: forwarded to caller.
        unsafe { simd_prep_u64_lanes::<2, MODE>(src, count, dst) }
    }
}

/// SIMD 32-bit lane byte-swap + null detection (`IS_FLOAT = false` for INT, `true` for FLOAT).
#[inline(always)]
unsafe fn simd_prep_u32_lanes<const N: usize, const IS_FLOAT: bool>(
    src: *const u32,
    count: usize,
    dst: &mut [u32; BIN_BLOCK],
) -> u64 {
    let mut i = 0usize;
    let mut null_mask = 0u64;
    let int_null = Simd::<u32, N>::splat(nulls::INT as u32);
    let exp_mask = Simd::<u32, N>::splat(0x7F80_0000u32);

    while i + N <= count {
        // SAFETY: caller guarantees `count` readable `u32`s at `src` and `count <= BIN_BLOCK`.
        let v = unsafe { (src.add(i) as *const Simd<u32, N>).read_unaligned() };
        let nulls = if IS_FLOAT {
            (v & exp_mask).simd_eq(exp_mask)
        } else {
            v.simd_eq(int_null)
        };
        let swapped = v.swap_bytes();
        // SAFETY: `i + N <= count <= BIN_BLOCK`.
        unsafe {
            (dst.as_mut_ptr().add(i) as *mut Simd<u32, N>).write_unaligned(swapped);
        }
        null_mask |= nulls.to_bitmask() << i;
        i += N;
    }
    while i < count {
        // SAFETY: `i < count`.
        let raw = unsafe { src.add(i).read_unaligned() };
        let is_null = if IS_FLOAT {
            (raw & 0x7F80_0000u32) == 0x7F80_0000u32
        } else {
            raw == nulls::INT as u32
        };
        if is_null {
            null_mask |= 1u64 << i;
        } else {
            dst[i] = raw.swap_bytes();
        }
        i += 1;
    }
    null_mask
}

#[inline(always)]
unsafe fn prep_u32<I: Isa, const IS_FLOAT: bool>(
    _simd: I,
    src: *const u32,
    count: usize,
    dst: &mut [u32; BIN_BLOCK],
) -> u64 {
    let _ = (u32x4::LEN, u32x8::LEN, u32x16::LEN);
    if I::HAS_WIDE_BYTES {
        // SAFETY: forwarded to caller.
        unsafe { simd_prep_u32_lanes::<16, IS_FLOAT>(src, count, dst) }
    } else if cfg!(target_arch = "x86_64") && I::HAS_SHUFFLE {
        // SAFETY: forwarded to caller.
        unsafe { simd_prep_u32_lanes::<8, IS_FLOAT>(src, count, dst) }
    } else {
        // SAFETY: forwarded to caller.
        unsafe { simd_prep_u32_lanes::<4, IS_FLOAT>(src, count, dst) }
    }
}

/// SIMD 16-bit lane byte-swap (`SHORT`).
#[inline(always)]
unsafe fn simd_prep_u16_lanes<const N: usize>(
    src: *const u16,
    count: usize,
    dst: &mut [u16; BIN_BLOCK],
) {
    let mut i = 0usize;
    while i + N <= count {
        // SAFETY: caller guarantees `count` readable `u16`s at `src` and `count <= BIN_BLOCK`.
        let v = unsafe { (src.add(i) as *const Simd<u16, N>).read_unaligned() };
        // SAFETY: `i + N <= count <= BIN_BLOCK`.
        unsafe {
            (dst.as_mut_ptr().add(i) as *mut Simd<u16, N>).write_unaligned(v.swap_bytes());
        }
        i += N;
    }
    while i < count {
        // SAFETY: `i < count`.
        dst[i] = unsafe { src.add(i).read_unaligned() }.swap_bytes();
        i += 1;
    }
}

#[inline(always)]
unsafe fn prep_u16<I: Isa>(_simd: I, src: *const u16, count: usize, dst: &mut [u16; BIN_BLOCK]) {
    let _ = (u16x8::LEN, u16x16::LEN, u16x32::LEN);
    if I::HAS_WIDE_BYTES {
        unsafe { simd_prep_u16_lanes::<32>(src, count, dst) }
    } else if cfg!(target_arch = "x86_64") && I::HAS_SHUFFLE {
        unsafe { simd_prep_u16_lanes::<16>(src, count, dst) }
    } else {
        unsafe { simd_prep_u16_lanes::<8>(src, count, dst) }
    }
}

/// SIMD signed `i8` -> big-endian `i16` widening + byte-swap (`BYTE` in PG binary).
#[inline(always)]
unsafe fn simd_prep_i8_be16_lanes<const N: usize>(
    src: *const i8,
    count: usize,
    dst: &mut [u16; BIN_BLOCK],
) {
    let mut i = 0usize;
    while i + N <= count {
        // SAFETY: caller guarantees `count` readable `i8`s at `src` and `count <= BIN_BLOCK`.
        let v = unsafe { (src.add(i) as *const Simd<i8, N>).read_unaligned() };
        let widened: Simd<u16, N> = v.cast::<i16>().cast::<u16>().swap_bytes();
        // SAFETY: `i + N <= count <= BIN_BLOCK`.
        unsafe {
            (dst.as_mut_ptr().add(i) as *mut Simd<u16, N>).write_unaligned(widened);
        }
        i += N;
    }
    while i < count {
        // SAFETY: `i < count`.
        let b = unsafe { *src.add(i) };
        dst[i] = (b as i16 as u16).swap_bytes();
        i += 1;
    }
}

#[inline(always)]
unsafe fn prep_i8_be16<I: Isa>(_simd: I, src: *const i8, count: usize, dst: &mut [u16; BIN_BLOCK]) {
    let _ = (i8x8::LEN, i8x16::LEN, i8x32::LEN);
    if I::HAS_WIDE_BYTES {
        unsafe { simd_prep_i8_be16_lanes::<32>(src, count, dst) }
    } else if cfg!(target_arch = "x86_64") && I::HAS_SHUFFLE {
        unsafe { simd_prep_i8_be16_lanes::<16>(src, count, dst) }
    } else {
        unsafe { simd_prep_i8_be16_lanes::<8>(src, count, dst) }
    }
}

/// SIMD boolean normalization (`!= 0 -> 1`, `== 0 -> 0`).
#[inline(always)]
unsafe fn simd_prep_bool_lanes<const N: usize>(
    src: *const u8,
    count: usize,
    dst: &mut [u8; BIN_BLOCK],
) {
    let mut i = 0usize;
    let zero = Simd::<u8, N>::splat(0);
    let one = Simd::<u8, N>::splat(1);
    while i + N <= count {
        // SAFETY: caller guarantees `count` readable `u8`s at `src` and `count <= BIN_BLOCK`.
        let v = unsafe { (src.add(i) as *const Simd<u8, N>).read_unaligned() };
        let norm = v.simd_ne(zero).select(one, zero);
        // SAFETY: `i + N <= count <= BIN_BLOCK`.
        unsafe {
            (dst.as_mut_ptr().add(i) as *mut Simd<u8, N>).write_unaligned(norm);
        }
        i += N;
    }
    while i < count {
        // SAFETY: `i < count`.
        dst[i] = u8::from(unsafe { *src.add(i) } != 0);
        i += 1;
    }
}

#[inline(always)]
unsafe fn prep_bool<I: Isa>(_simd: I, src: *const u8, count: usize, dst: &mut [u8; BIN_BLOCK]) {
    let _ = (u8x16::LEN, u8x32::LEN, u8x64::LEN);
    if I::HAS_WIDE_BYTES {
        unsafe { simd_prep_bool_lanes::<64>(src, count, dst) }
    } else if cfg!(target_arch = "x86_64") && I::HAS_SHUFFLE {
        unsafe { simd_prep_bool_lanes::<32>(src, count, dst) }
    } else {
        unsafe { simd_prep_bool_lanes::<16>(src, count, dst) }
    }
}

/// Full-width SIMD block encoder for all-binary PGWire result sets.
///
/// Pre-swaps 64 rows at a time for every dense fixed-width binary column into L1 stack scratch
/// using full-width NEON/AVX2/AVX-512 instructions (`rev64`/`rev32`/`vpshufb`, SIMD epoch subtract,
/// SIMD null mask). All-fixed non-null blocks emit straight to raw pointers with zero per-row
/// bounds checks or length patching.
#[inline(always)]
unsafe fn encode_binary_simd_blocks<I: Isa>(
    simd: I,
    cols: &mut [PreparedColumn],
    start_row: usize,
    max_rows: usize,
    sym_caches: &mut [SymCache; MAX_INLINE_SYM_CACHES],
    out: &mut BufWriter,
) -> KernelResult<EncodeOutcome> {
    let col_count = cols.len();
    let col_count_u16 = col_count as u16;
    let col_count_be = col_count_u16.to_be();

    let mut plans = [BinColPlan::Dynamic; MAX_FAST_BIN_COLS];
    let mut is_all_fixed = true;
    let mut fixed_row_len = 7usize; // 'D'(1) + len(4) + col_count(2)
    for (c, col) in cols.iter().enumerate() {
        let p = BinColPlan::classify(col);
        plans[c] = p;
        if let Some(w) = p.fixed_wire_len() {
            fixed_row_len += w;
        } else {
            is_all_fixed = false;
        }
    }

    let mut scratch = [BinScratch::new(); MAX_FAST_BIN_COLS];
    let mut rows_written = 0usize;
    let mut offset = 0usize;

    while offset < max_rows {
        let chunk = (max_rows - offset).min(BIN_BLOCK);
        let block_start = start_row + offset;
        let mut combined_nulls = 0u64;

        // Stage 1: Full-width SIMD pre-swap + null detection + epoch adjust for all fixed columns.
        for c in 0..col_count {
            match plans[c] {
                BinColPlan::TsMicro(phys_start) => {
                    let src = unsafe { (cols[c].data as *const u64).add(phys_start + block_start) };
                    let nm = unsafe { prep_u64::<I, 1>(simd, src, chunk, &mut scratch[c].u64s) };
                    scratch[c].null_mask = nm;
                    combined_nulls |= nm;
                }
                BinColPlan::Long(phys_start) => {
                    let src = unsafe { (cols[c].data as *const u64).add(phys_start + block_start) };
                    let nm = unsafe { prep_u64::<I, 0>(simd, src, chunk, &mut scratch[c].u64s) };
                    scratch[c].null_mask = nm;
                    combined_nulls |= nm;
                }
                BinColPlan::Double(phys_start) => {
                    let src = unsafe { (cols[c].data as *const u64).add(phys_start + block_start) };
                    let nm = unsafe { prep_u64::<I, 2>(simd, src, chunk, &mut scratch[c].u64s) };
                    scratch[c].null_mask = nm;
                    combined_nulls |= nm;
                }
                BinColPlan::Date(phys_start) => {
                    let src = unsafe { (cols[c].data as *const u64).add(phys_start + block_start) };
                    let nm = unsafe { prep_u64::<I, 3>(simd, src, chunk, &mut scratch[c].u64s) };
                    scratch[c].null_mask = nm;
                    combined_nulls |= nm;
                }
                BinColPlan::Int(phys_start) => {
                    let src = unsafe { (cols[c].data as *const u32).add(phys_start + block_start) };
                    let nm =
                        unsafe { prep_u32::<I, false>(simd, src, chunk, scratch[c].as_u32_mut()) };
                    scratch[c].null_mask = nm;
                    combined_nulls |= nm;
                }
                BinColPlan::Float(phys_start) => {
                    let src = unsafe { (cols[c].data as *const u32).add(phys_start + block_start) };
                    let nm =
                        unsafe { prep_u32::<I, true>(simd, src, chunk, scratch[c].as_u32_mut()) };
                    scratch[c].null_mask = nm;
                    combined_nulls |= nm;
                }
                BinColPlan::Short(phys_start) => {
                    let src = unsafe { (cols[c].data as *const u16).add(phys_start + block_start) };
                    unsafe { prep_u16(simd, src, chunk, scratch[c].as_u16_mut()) };
                    scratch[c].null_mask = 0;
                }
                BinColPlan::Byte(phys_start) => {
                    let src = unsafe { (cols[c].data as *const i8).add(phys_start + block_start) };
                    unsafe { prep_i8_be16(simd, src, chunk, scratch[c].as_u16_mut()) };
                    scratch[c].null_mask = 0;
                }
                BinColPlan::Bool(phys_start) => {
                    let src = unsafe { cols[c].data.add(phys_start + block_start) };
                    unsafe { prep_bool(simd, src, chunk, scratch[c].as_u8_mut()) };
                    scratch[c].null_mask = 0;
                }
                BinColPlan::Dynamic => {}
            }
        }

        // Stage 2A: All-fixed non-null fast emit (single buffer check for all rows in block!).
        if is_all_fixed && combined_nulls == 0 {
            let fit_rows = (out.remaining() / fixed_row_len).min(chunk);
            if fit_rows > 0 {
                let total_bytes = fit_rows * fixed_row_len;
                let msg_len_be = ((fixed_row_len - 1) as u32).to_be();
                if let Some(mut dst) = out.reserve(total_bytes) {
                    for r in 0..fit_rows {
                        // SAFETY: each row writes exactly `fixed_row_len` bytes within `total_bytes`.
                        unsafe {
                            *dst = b'D';
                            (dst.add(1) as *mut u32).write_unaligned(msg_len_be);
                            (dst.add(5) as *mut u16).write_unaligned(col_count_be);
                            dst = dst.add(7);
                            for c in 0..col_count {
                                match plans[c] {
                                    BinColPlan::TsMicro(_)
                                    | BinColPlan::Long(_)
                                    | BinColPlan::Double(_)
                                    | BinColPlan::Date(_) => {
                                        (dst as *mut u32).write_unaligned(PG_LEN_8_BE);
                                        (dst.add(4) as *mut u64)
                                            .write_unaligned(scratch[c].u64s[r]);
                                        dst = dst.add(12);
                                    }
                                    BinColPlan::Int(_) | BinColPlan::Float(_) => {
                                        (dst as *mut u32).write_unaligned(PG_LEN_4_BE);
                                        (dst.add(4) as *mut u32)
                                            .write_unaligned(scratch[c].as_u32()[r]);
                                        dst = dst.add(8);
                                    }
                                    BinColPlan::Short(_) | BinColPlan::Byte(_) => {
                                        (dst as *mut u32).write_unaligned(PG_LEN_2_BE);
                                        (dst.add(4) as *mut u16)
                                            .write_unaligned(scratch[c].as_u16()[r]);
                                        dst = dst.add(6);
                                    }
                                    BinColPlan::Bool(_) => {
                                        (dst as *mut u32).write_unaligned(PG_LEN_1_BE);
                                        *dst.add(4) = scratch[c].as_u8()[r];
                                        dst = dst.add(5);
                                    }
                                    BinColPlan::Dynamic => {}
                                }
                            }
                        }
                    }
                    let block_out_start = out.pos();
                    out.advance(total_bytes);
                    // SAFETY: `rows_written + fit_rows <= max_rows`.
                    unsafe {
                        out.record_fixed_row_ends(
                            simd,
                            rows_written,
                            fit_rows,
                            block_out_start,
                            fixed_row_len,
                        );
                    }
                    rows_written += fit_rows;
                }
            }
            if fit_rows < chunk {
                return Ok(EncodeOutcome {
                    rows_written,
                    bytes_written: out.pos(),
                    status: EncodeStatus::BufferFull,
                });
            }
            offset += chunk;
            continue;
        }

        // Stage 2B: Mixed fixed (SIMD pre-swapped in L1) + dynamic/nullable emit loop.
        for r in 0..chunk {
            let logical_row = block_start + r;
            let row_start = out.pos();
            if out.remaining() < 7 {
                out.set_pos(row_start);
                return Ok(EncodeOutcome {
                    rows_written,
                    bytes_written: row_start,
                    status: EncodeStatus::BufferFull,
                });
            }
            let _ = out.push_byte(b'D');
            let _ = out.push_raw_u32(0);
            let _ = out.push_raw_u16(col_count_be);

            let mut is_row_fit = true;
            for c in 0..col_count {
                let ok = match plans[c] {
                    BinColPlan::TsMicro(_)
                    | BinColPlan::Long(_)
                    | BinColPlan::Double(_)
                    | BinColPlan::Date(_) => {
                        if ((scratch[c].null_mask >> r) & 1) != 0 {
                            out.push_raw_u32(PG_NULL)
                        } else if out.remaining() >= 12 {
                            let _ = out.push_raw_u32(PG_LEN_8_BE);
                            let _ = out.push_raw_u64(scratch[c].u64s[r]);
                            true
                        } else {
                            false
                        }
                    }
                    BinColPlan::Int(_) | BinColPlan::Float(_) => {
                        if ((scratch[c].null_mask >> r) & 1) != 0 {
                            out.push_raw_u32(PG_NULL)
                        } else if out.remaining() >= 8 {
                            let _ = out.push_raw_u32(PG_LEN_4_BE);
                            let _ = out.push_raw_u32(scratch[c].as_u32()[r]);
                            true
                        } else {
                            false
                        }
                    }
                    BinColPlan::Short(_) | BinColPlan::Byte(_) => {
                        if out.remaining() >= 6 {
                            let _ = out.push_raw_u32(PG_LEN_2_BE);
                            let _ = out.push_raw_u16(scratch[c].as_u16()[r]);
                            true
                        } else {
                            false
                        }
                    }
                    BinColPlan::Bool(_) => {
                        if out.remaining() >= 5 {
                            let _ = out.push_raw_u32(PG_LEN_1_BE);
                            let _ = out.push_byte(scratch[c].as_u8()[r]);
                            true
                        } else {
                            false
                        }
                    }
                    BinColPlan::Dynamic => unsafe {
                        encode_col_binary(simd, &mut cols[c], logical_row, sym_caches, out)?
                    },
                };
                if !ok {
                    is_row_fit = false;
                    break;
                }
            }

            if !is_row_fit {
                out.set_pos(row_start);
                return Ok(EncodeOutcome {
                    rows_written,
                    bytes_written: row_start,
                    status: EncodeStatus::BufferFull,
                });
            }

            let msg_len = out.pos() - row_start - 1;
            if msg_len > i32::MAX as usize {
                out.set_pos(row_start);
                return Ok(EncodeOutcome {
                    rows_written,
                    bytes_written: row_start,
                    status: if rows_written > 0 {
                        EncodeStatus::BufferFull
                    } else {
                        EncodeStatus::Fallback
                    },
                });
            }
            out.patch_be32_at(row_start + 1, msg_len as u32);
            // SAFETY: `rows_written < max_rows`.
            unsafe { out.record_row_end(rows_written) };
            rows_written += 1;
        }
        offset += chunk;
    }

    Ok(EncodeOutcome {
        rows_written,
        bytes_written: out.pos(),
        status: EncodeStatus::Ok,
    })
}

#[inline(always)]
unsafe fn encode_loop<I: Isa, const ALL_BINARY: bool>(
    simd: I,
    cols: &mut [PreparedColumn],
    col_count: usize,
    start_row: usize,
    max_rows: usize,
    sym_caches: &mut [SymCache; MAX_INLINE_SYM_CACHES],
    out: &mut BufWriter,
) -> KernelResult<EncodeOutcome> {
    let col_count_u16 = col_count as u16;
    let mut rows_written = 0usize;

    for i in 0..max_rows {
        let logical_row = start_row + i;
        let row_start = out.pos();

        // DataRow header: 'D' (1) + msg_len (4) + col_count (2) = 7 bytes.
        if out.remaining() < 7 {
            out.set_pos(row_start);
            return Ok(EncodeOutcome {
                rows_written,
                bytes_written: row_start,
                status: EncodeStatus::BufferFull,
            });
        }
        let _ = out.push_byte(b'D');
        let _ = out.push_be32(0);
        let _ = out.push_be16(col_count_u16);

        let mut is_row_fit = true;
        for col in cols.iter_mut() {
            // SAFETY: forwarded to caller.
            let is_binary = ALL_BINARY || col.is_binary;
            let ok = if is_binary {
                unsafe { encode_col_binary(simd, col, logical_row, sym_caches, out)? }
            } else {
                unsafe { encode_col_text(simd, col, logical_row, sym_caches, out)? }
            };
            if !ok {
                is_row_fit = false;
                break;
            }
        }

        if !is_row_fit {
            out.set_pos(row_start);
            return Ok(EncodeOutcome {
                rows_written,
                bytes_written: row_start,
                status: EncodeStatus::BufferFull,
            });
        }

        let msg_len = out.pos() - row_start - 1;
        if msg_len > i32::MAX as usize {
            out.set_pos(row_start);
            return Ok(EncodeOutcome {
                rows_written,
                bytes_written: row_start,
                status: if rows_written > 0 {
                    EncodeStatus::BufferFull
                } else {
                    EncodeStatus::Fallback
                },
            });
        }
        out.patch_be32_at(row_start + 1, msg_len as u32);
        // SAFETY: `rows_written < max_rows`.
        unsafe { out.record_row_end(rows_written) };
        rows_written += 1;
    }

    Ok(EncodeOutcome {
        rows_written,
        bytes_written: out.pos(),
        status: EncodeStatus::Ok,
    })
}

/// Encodes one column value in PGWire binary format (including 4-byte length prefix).
///
/// Types advertised as `PG_VARCHAR` (`VARCHAR`, `STRING`, `SYMBOL`, `CHAR`, `IPV4`,
/// `LONG256`, `GEOHASH`, `NULL`) emit identical bytes in text and binary formats.
#[inline(always)]
unsafe fn encode_col_binary<I: Isa>(
    simd: I,
    col: &mut PreparedColumn,
    logical_row: usize,
    sym_caches: &mut [SymCache; MAX_INLINE_SYM_CACHES],
    out: &mut BufWriter,
) -> KernelResult<bool> {
    match col.tag {
        tag::TIMESTAMP => {
            // SAFETY: forwarded to caller.
            let Some(v) = (unsafe { col.read_fixed::<i64>(logical_row)? }) else {
                return Ok(out.push_be32(PG_NULL));
            };
            if v == nulls::LONG {
                return Ok(out.push_be32(PG_NULL));
            }
            let us = if col.ty.is_timestamp_nano() {
                v / 1_000
            } else {
                v
            };
            let pg_us = us.wrapping_sub(PG_EPOCH_OFFSET_USEC);
            if out.remaining() < 12 {
                return Ok(false);
            }
            let _ = out.push_be32(8);
            let _ = out.push_be64(pg_us as u64);
            Ok(true)
        }
        tag::INT => {
            let Some(v) = (unsafe { col.read_fixed::<i32>(logical_row)? }) else {
                return Ok(out.push_be32(PG_NULL));
            };
            if v == nulls::INT {
                return Ok(out.push_be32(PG_NULL));
            }
            if out.remaining() < 8 {
                return Ok(false);
            }
            let _ = out.push_be32(4);
            let _ = out.push_be32(v as u32);
            Ok(true)
        }
        tag::LONG => {
            let Some(v) = (unsafe { col.read_fixed::<i64>(logical_row)? }) else {
                return Ok(out.push_be32(PG_NULL));
            };
            if v == nulls::LONG {
                return Ok(out.push_be32(PG_NULL));
            }
            if out.remaining() < 12 {
                return Ok(false);
            }
            let _ = out.push_be32(8);
            let _ = out.push_be64(v as u64);
            Ok(true)
        }
        tag::DOUBLE => {
            let Some(v) = (unsafe { col.read_fixed::<f64>(logical_row)? }) else {
                return Ok(out.push_be32(PG_NULL));
            };
            if !v.is_finite() {
                return Ok(out.push_be32(PG_NULL));
            }
            if out.remaining() < 12 {
                return Ok(false);
            }
            let _ = out.push_be32(8);
            let _ = out.push_be64(v.to_bits());
            Ok(true)
        }
        tag::FLOAT => {
            let Some(v) = (unsafe { col.read_fixed::<f32>(logical_row)? }) else {
                return Ok(out.push_be32(PG_NULL));
            };
            if !v.is_finite() {
                return Ok(out.push_be32(PG_NULL));
            }
            if out.remaining() < 8 {
                return Ok(false);
            }
            let _ = out.push_be32(4);
            let _ = out.push_be32(v.to_bits());
            Ok(true)
        }
        tag::BOOLEAN => {
            let v = unsafe { col.read_fixed::<u8>(logical_row)? }.unwrap_or(0);
            if out.remaining() < 5 {
                return Ok(false);
            }
            let _ = out.push_be32(1);
            let _ = out.push_byte(u8::from(v != 0));
            Ok(true)
        }
        tag::BYTE => {
            // PGWire sends BYTE as a 2-byte big-endian signed short (INT2).
            let v = unsafe { col.read_fixed::<i8>(logical_row)? }.unwrap_or(0) as i16;
            if out.remaining() < 6 {
                return Ok(false);
            }
            let _ = out.push_be32(2);
            let _ = out.push_be16(v as u16);
            Ok(true)
        }
        tag::SHORT => {
            let v = unsafe { col.read_fixed::<i16>(logical_row)? }.unwrap_or(0);
            if out.remaining() < 6 {
                return Ok(false);
            }
            let _ = out.push_be32(2);
            let _ = out.push_be16(v as u16);
            Ok(true)
        }
        tag::DATE => {
            let Some(v) = (unsafe { col.read_fixed::<i64>(logical_row)? }) else {
                return Ok(out.push_be32(PG_NULL));
            };
            if v == nulls::LONG {
                return Ok(out.push_be32(PG_NULL));
            }
            let pg_us = v.wrapping_mul(1_000).wrapping_sub(PG_EPOCH_OFFSET_USEC);
            if out.remaining() < 12 {
                return Ok(false);
            }
            let _ = out.push_be32(8);
            let _ = out.push_be64(pg_us as u64);
            Ok(true)
        }
        tag::UUID => {
            let Some([lo, hi]) = (unsafe { col.read_fixed::<[u64; 2]>(logical_row)? }) else {
                return Ok(out.push_be32(PG_NULL));
            };
            if lo == nulls::LONG as u64 && hi == nulls::LONG as u64 {
                return Ok(out.push_be32(PG_NULL));
            }
            if out.remaining() < 20 {
                return Ok(false);
            }
            let _ = out.push_be32(16);
            let _ = out.push_be64(hi);
            let _ = out.push_be64(lo);
            Ok(true)
        }
        tag::DECIMAL8
        | tag::DECIMAL16
        | tag::DECIMAL32
        | tag::DECIMAL64
        | tag::DECIMAL128
        | tag::DECIMAL256 => {
            let Some((is_neg, mag)) = (unsafe { read_decimal_magnitude(col, logical_row)? }) else {
                return Ok(out.push_be32(PG_NULL));
            };
            Ok(write_decimal_pg_binary(
                is_neg,
                mag,
                col.decimal_scale as usize,
                out,
            ))
        }
        // Remaining types use the exact same wire representation in text and binary formats.
        _ => unsafe { encode_col_text(simd, col, logical_row, sym_caches, out) },
    }
}

/// Encodes one column value in PGWire text format (including 4-byte length prefix).
#[inline(always)]
unsafe fn encode_col_text<I: Isa>(
    simd: I,
    col: &mut PreparedColumn,
    logical_row: usize,
    sym_caches: &mut [SymCache; MAX_INLINE_SYM_CACHES],
    out: &mut BufWriter,
) -> KernelResult<bool> {
    match col.tag {
        tag::TIMESTAMP => {
            let Some(v) = (unsafe { col.read_fixed::<i64>(logical_row)? }) else {
                return Ok(out.push_be32(PG_NULL));
            };
            if v == nulls::LONG {
                return Ok(out.push_be32(PG_NULL));
            }
            if out.remaining() >= 4 + MAX_DATETIME_LEN {
                let len_pos = out.pos();
                out.advance(4);
                // SAFETY: checked `remaining() >= 4 + MAX_DATETIME_LEN`.
                let Some(dst) = out.reserve(MAX_DATETIME_LEN) else {
                    return Ok(false);
                };
                let n = if col.ty.is_timestamp_nano() {
                    unsafe { write_pg_timestamp_nano(v, &mut col.day_cache, dst) }
                } else {
                    unsafe { write_pg_timestamp_micro(v, &mut col.day_cache, dst) }
                };
                out.advance(n);
                out.patch_be32_at(len_pos, n as u32);
                return Ok(true);
            }
            let mut tmp = [0u8; MAX_DATETIME_LEN];
            let n = if col.ty.is_timestamp_nano() {
                unsafe { write_pg_timestamp_nano(v, &mut col.day_cache, tmp.as_mut_ptr()) }
            } else {
                unsafe { write_pg_timestamp_micro(v, &mut col.day_cache, tmp.as_mut_ptr()) }
            };
            if out.remaining() < 4 + n {
                return Ok(false);
            }
            let _ = out.push_be32(n as u32);
            let _ = out.push_bytes(&tmp[..n]);
            Ok(true)
        }
        tag::INT => {
            let Some(v) = (unsafe { col.read_fixed::<i32>(logical_row)? }) else {
                return Ok(out.push_be32(PG_NULL));
            };
            if v == nulls::INT {
                return Ok(out.push_be32(PG_NULL));
            }
            if out.remaining() < 4 {
                return Ok(false);
            }
            let len_pos = out.pos();
            out.advance(4);
            if !write_i32(v, out) {
                return Ok(false);
            }
            out.patch_be32_at(len_pos, (out.pos() - len_pos - 4) as u32);
            Ok(true)
        }
        tag::LONG => {
            let Some(v) = (unsafe { col.read_fixed::<i64>(logical_row)? }) else {
                return Ok(out.push_be32(PG_NULL));
            };
            if v == nulls::LONG {
                return Ok(out.push_be32(PG_NULL));
            }
            if out.remaining() < 4 {
                return Ok(false);
            }
            let len_pos = out.pos();
            out.advance(4);
            if !write_i64(v, out) {
                return Ok(false);
            }
            out.patch_be32_at(len_pos, (out.pos() - len_pos - 4) as u32);
            Ok(true)
        }
        tag::DOUBLE => {
            let Some(v) = (unsafe { col.read_fixed::<f64>(logical_row)? }) else {
                return Ok(out.push_be32(PG_NULL));
            };
            if !v.is_finite() {
                return Ok(out.push_be32(PG_NULL));
            }
            if out.remaining() < 4 {
                return Ok(false);
            }
            let len_pos = out.pos();
            out.advance(4);
            if !write_f64_finite(v, out) {
                return Ok(false);
            }
            out.patch_be32_at(len_pos, (out.pos() - len_pos - 4) as u32);
            Ok(true)
        }
        tag::FLOAT => {
            let Some(v) = (unsafe { col.read_fixed::<f32>(logical_row)? }) else {
                return Ok(out.push_be32(PG_NULL));
            };
            if !v.is_finite() {
                return Ok(out.push_be32(PG_NULL));
            }
            if out.remaining() < 4 {
                return Ok(false);
            }
            let len_pos = out.pos();
            out.advance(4);
            if !write_f32_finite(v, out) {
                return Ok(false);
            }
            out.patch_be32_at(len_pos, (out.pos() - len_pos - 4) as u32);
            Ok(true)
        }
        tag::VARCHAR => {
            let Some(bytes) = (unsafe { col.read_varchar(logical_row)? }) else {
                return Ok(out.push_be32(PG_NULL));
            };
            if out.remaining() < 4 + bytes.len() {
                return Ok(false);
            }
            let _ = out.push_be32(bytes.len() as u32);
            let _ = out.push_bytes(bytes);
            Ok(true)
        }
        tag::SYMBOL => {
            if out.remaining() < 4 {
                return Ok(false);
            }
            let len_pos = out.pos();
            out.advance(4);
            match unsafe { write_symbol::<I, 0>(simd, col, logical_row, sym_caches, out)? } {
                None => {
                    out.patch_be32_at(len_pos, PG_NULL);
                    Ok(true)
                }
                Some(true) => {
                    out.patch_be32_at(len_pos, (out.pos() - len_pos - 4) as u32);
                    Ok(true)
                }
                Some(false) => Ok(false),
            }
        }
        tag::STRING | tag::ARRAY_STRING => {
            let Some(units) = (unsafe { col.read_string(logical_row)? }) else {
                return Ok(out.push_be32(PG_NULL));
            };
            if out.remaining() < 4 {
                return Ok(false);
            }
            let len_pos = out.pos();
            out.advance(4);
            if !write_utf16_raw(simd, units, out) {
                return Ok(false);
            }
            out.patch_be32_at(len_pos, (out.pos() - len_pos - 4) as u32);
            Ok(true)
        }
        tag::BOOLEAN => {
            let v = unsafe { col.read_fixed::<u8>(logical_row)? }.unwrap_or(0);
            if out.remaining() < 5 {
                return Ok(false);
            }
            let _ = out.push_be32(1);
            let _ = out.push_byte(if v != 0 { b't' } else { b'f' });
            Ok(true)
        }
        tag::BYTE => {
            let v = unsafe { col.read_fixed::<i8>(logical_row)? }.unwrap_or(0);
            if out.remaining() < 4 {
                return Ok(false);
            }
            let len_pos = out.pos();
            out.advance(4);
            if !write_i32(v as i32, out) {
                return Ok(false);
            }
            out.patch_be32_at(len_pos, (out.pos() - len_pos - 4) as u32);
            Ok(true)
        }
        tag::SHORT => {
            let v = unsafe { col.read_fixed::<i16>(logical_row)? }.unwrap_or(0);
            if out.remaining() < 4 {
                return Ok(false);
            }
            let len_pos = out.pos();
            out.advance(4);
            if !write_i32(v as i32, out) {
                return Ok(false);
            }
            out.patch_be32_at(len_pos, (out.pos() - len_pos - 4) as u32);
            Ok(true)
        }
        tag::CHAR => {
            let c = unsafe { col.read_fixed::<u16>(logical_row)? }.unwrap_or(0);
            if c == 0 {
                return Ok(out.push_be32(PG_NULL));
            }
            if out.remaining() < 4 {
                return Ok(false);
            }
            let len_pos = out.pos();
            out.advance(4);
            if !write_char_utf8(c, out) {
                return Ok(false);
            }
            out.patch_be32_at(len_pos, (out.pos() - len_pos - 4) as u32);
            Ok(true)
        }
        tag::DATE => {
            let Some(v) = (unsafe { col.read_fixed::<i64>(logical_row)? }) else {
                return Ok(out.push_be32(PG_NULL));
            };
            if v == nulls::LONG {
                return Ok(out.push_be32(PG_NULL));
            }
            if out.remaining() >= 4 + MAX_DATETIME_LEN {
                let len_pos = out.pos();
                out.advance(4);
                let Some(dst) = out.reserve(MAX_DATETIME_LEN) else {
                    return Ok(false);
                };
                let n = unsafe { write_pg_date(v, &mut col.day_cache, dst) };
                out.advance(n);
                out.patch_be32_at(len_pos, n as u32);
                return Ok(true);
            }
            let mut tmp = [0u8; MAX_DATETIME_LEN];
            let n = unsafe { write_pg_date(v, &mut col.day_cache, tmp.as_mut_ptr()) };
            if out.remaining() < 4 + n {
                return Ok(false);
            }
            let _ = out.push_be32(n as u32);
            let _ = out.push_bytes(&tmp[..n]);
            Ok(true)
        }
        tag::UUID => {
            let Some([lo, hi]) = (unsafe { col.read_fixed::<[u64; 2]>(logical_row)? }) else {
                return Ok(out.push_be32(PG_NULL));
            };
            if lo == nulls::LONG as u64 && hi == nulls::LONG as u64 {
                return Ok(out.push_be32(PG_NULL));
            }
            if out.remaining() < 40 {
                return Ok(false);
            }
            let _ = out.push_be32(36);
            Ok(write_uuid(simd, lo, hi, out))
        }
        tag::IPV4 => {
            let Some(v) = (unsafe { col.read_fixed::<u32>(logical_row)? }) else {
                return Ok(out.push_be32(PG_NULL));
            };
            if v == 0 {
                return Ok(out.push_be32(PG_NULL));
            }
            if out.remaining() < 4 {
                return Ok(false);
            }
            let len_pos = out.pos();
            out.advance(4);
            if !write_ipv4(v, out) {
                return Ok(false);
            }
            out.patch_be32_at(len_pos, (out.pos() - len_pos - 4) as u32);
            Ok(true)
        }
        tag::LONG256 => {
            let Some(words) = (unsafe { col.read_fixed::<[u64; 4]>(logical_row)? }) else {
                return Ok(out.push_be32(PG_NULL));
            };
            if words == [nulls::LONG as u64; 4] {
                return Ok(out.push_be32(PG_NULL));
            }
            if out.remaining() < 4 {
                return Ok(false);
            }
            let len_pos = out.pos();
            out.advance(4);
            if !write_long256(words, out) {
                return Ok(false);
            }
            out.patch_be32_at(len_pos, (out.pos() - len_pos - 4) as u32);
            Ok(true)
        }
        tag::GEOBYTE | tag::GEOSHORT | tag::GEOINT | tag::GEOLONG => {
            let v: i64 = match col.tag {
                tag::GEOBYTE => unsafe { col.read_fixed::<i8>(logical_row)? }
                    .map(i64::from)
                    .unwrap_or(-1),
                tag::GEOSHORT => unsafe { col.read_fixed::<i16>(logical_row)? }
                    .map(i64::from)
                    .unwrap_or(-1),
                tag::GEOINT => unsafe { col.read_fixed::<i32>(logical_row)? }
                    .map(i64::from)
                    .unwrap_or(-1),
                _ => unsafe { col.read_fixed::<i64>(logical_row)? }.unwrap_or(-1),
            };
            if v == -1 {
                return Ok(out.push_be32(PG_NULL));
            }
            if out.remaining() < 4 {
                return Ok(false);
            }
            let len_pos = out.pos();
            out.advance(4);
            if !write_geohash(v, col.geohash_bits, out) {
                return Ok(false);
            }
            out.patch_be32_at(len_pos, (out.pos() - len_pos - 4) as u32);
            Ok(true)
        }
        tag::DECIMAL8
        | tag::DECIMAL16
        | tag::DECIMAL32
        | tag::DECIMAL64
        | tag::DECIMAL128
        | tag::DECIMAL256 => {
            let Some((is_neg, mag)) = (unsafe { read_decimal_magnitude(col, logical_row)? }) else {
                return Ok(out.push_be32(PG_NULL));
            };
            if out.remaining() < 4 {
                return Ok(false);
            }
            let len_pos = out.pos();
            out.advance(4);
            if !write_decimal_text(is_neg, mag, col.decimal_scale as usize, out) {
                return Ok(false);
            }
            out.patch_be32_at(len_pos, (out.pos() - len_pos - 4) as u32);
            Ok(true)
        }
        tag::NULL => Ok(out.push_be32(PG_NULL)),
        _ => Ok(false),
    }
}
