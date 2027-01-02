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
    read_decimal_value, write_decimal_pg_binary, write_decimal_text, write_f32_finite,
    write_f64_finite, write_geohash, write_i32, write_i64, write_ipv4, write_long256, write_symbol,
    write_uuid, BufWriter, ColWrite, PreparedColumn, RowMap, SymCachePool,
};
use crate::kernel::encode::{EncodeOutcome, EncodeStatus};
use crate::kernel::error::KernelResult;
use crate::kernel::expr::input::layout;
use crate::kernel::expr::types::{nulls, tag};
use crate::kernel::simd::Simd as Isa;
use std::mem::MaybeUninit;
use std::simd::cmp::{SimdPartialEq, SimdPartialOrd};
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
const PG_LEN_16_BE: u32 = 16u32.to_be();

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
    let mut sym_caches = SymCachePool::for_cols(cols);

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
    TsNano(usize),
    Long(usize),
    Double(usize),
    Date(usize),
    Uuid(usize),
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
            tag::TIMESTAMP => {
                if col.ty.is_timestamp_nano() {
                    Self::TsNano(phys_start)
                } else {
                    Self::TsMicro(phys_start)
                }
            }
            tag::LONG => Self::Long(phys_start),
            tag::DOUBLE => Self::Double(phys_start),
            tag::DATE => Self::Date(phys_start),
            tag::UUID => Self::Uuid(phys_start),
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
            Self::TsMicro(_)
            | Self::TsNano(_)
            | Self::Long(_)
            | Self::Double(_)
            | Self::Date(_) => Some(12),
            Self::Uuid(_) => Some(20),
            Self::Int(_) | Self::Float(_) => Some(8),
            Self::Short(_) | Self::Byte(_) => Some(6),
            Self::Bool(_) => Some(5),
            Self::Dynamic => None,
        }
    }

    /// Smallest possible wire size of this column in a row (4 bytes when nullable/dynamic).
    #[inline(always)]
    const fn min_wire_len(self) -> usize {
        match self {
            Self::Short(_) | Self::Byte(_) => 6,
            Self::Bool(_) => 5,
            _ => 4,
        }
    }
}

#[inline(always)]
fn has_simd_binary_col(cols: &[PreparedColumn]) -> bool {
    cols.iter()
        .any(|c| !matches!(BinColPlan::classify(c), BinColPlan::Dynamic))
}

#[repr(align(64))]
struct BinScratch {
    _u64s: [u64; BIN_BLOCK],
}

/// Exact SIMD signed division by 1_000 (truncating toward zero) for all `i64 != i64::MIN`,
/// matching `NanosTimestampDriver.toMicros`.
///
/// Uses `abs(x) / 1000 == (abs(x) >> 3) / 125 == mulhi_u64(abs(x) >> 3, M)` where
/// `M = ceil(2^64 / 125) = 0x020c_49ba_5e35_3f7d`, proven exact for all `0 <= a < 2^60`.
/// Each 32x32->64 product has upper 32 bits zero so x86-64 AVX2/AVX-512 lowers to `vpmuludq`.
#[inline(always)]
fn simd_div1000_i64<const N: usize>(v: Simd<u64, N>) -> Simd<u64, N> {
    let sign: Simd<u64, N> = v
        .cast::<i64>()
        .simd_lt(Simd::splat(0i64))
        .to_simd()
        .cast::<u64>();
    let abs_v = (v ^ sign) - sign;
    let a = abs_v >> Simd::splat(3u64);
    let mask32 = Simd::splat(0xFFFF_FFFFu64);
    let m_hi = Simd::splat(0x020c_49bau64);
    let m_lo = Simd::splat(0x5e35_3f7du64);
    let a_hi = a >> Simd::splat(32u64);
    let a_lo = a & mask32;
    let lo_lo = (a_lo * m_lo) >> Simd::splat(32u64);
    let mid1 = a_lo * m_hi;
    let mid2 = a_hi * m_lo;
    let hi_hi = a_hi * m_hi;
    let carry = (lo_lo + (mid1 & mask32) + (mid2 & mask32)) >> Simd::splat(32u64);
    let q = hi_hi + (mid1 >> Simd::splat(32u64)) + (mid2 >> Simd::splat(32u64)) + carry;
    (q ^ sign) - sign
}

/// SIMD 64-bit lane byte-swap + null detection (+ optional PG epoch adjust / ns->us division).
/// `MODE`: `0 = LONG`, `1 = TIMESTAMP_MICRO`, `2 = DOUBLE`, `3 = DATE`, `4 = TIMESTAMP_NANO`.
#[inline(always)]
unsafe fn simd_prep_u64_lanes<const N: usize, const MODE: u8>(
    src: *const u64,
    count: usize,
    dst: *mut u64,
) -> u64 {
    let mut i = 0usize;
    let mut null_mask = 0u64;
    let long_null = Simd::<u64, N>::splat(nulls::LONG as u64);
    let epoch = Simd::<u64, N>::splat(PG_EPOCH_OFFSET_USEC as u64);
    let exp_mask = Simd::<u64, N>::splat(0x7FF0_0000_0000_0000u64);
    let thousand = Simd::<u64, N>::splat(1_000u64);

    // On 128-bit tiers (N == 2: NEON / SSE2), native scalar `smulh`/`imul` for `/ 1_000`
    // beats 2-lane emulated 64x64->128 mulhi; on AVX2 (N == 4) and AVX-512 (N == 8),
    // full-width `vpmuludq` processes 4 or 8 lanes per step.
    if !(MODE == 4 && N == 2) {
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
                4 => simd_div1000_i64(v) - epoch,
                _ => v,
            };
            let swapped = adj.swap_bytes();
            // SAFETY: `i + N <= count <= BIN_BLOCK`.
            unsafe {
                (dst.add(i) as *mut Simd<u64, N>).write_unaligned(swapped);
            }
            null_mask |= nulls.to_bitmask() << i;
            i += N;
        }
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
                4 => ((raw as i64) / 1_000).wrapping_sub(PG_EPOCH_OFFSET_USEC) as u64,
                _ => raw,
            };
            // SAFETY: `i < count <= BIN_BLOCK`.
            unsafe { dst.add(i).write(adj.swap_bytes()) };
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
    dst: *mut u64,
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

/// SIMD null-mask detection for 16-byte `[lo, hi]` UUID columns (`lo == LONG_NULL && hi == LONG_NULL`).
#[inline(always)]
unsafe fn simd_prep_uuid_nulls<const N: usize>(src: *const u64, count: usize) -> u64 {
    let mut i = 0usize;
    let mut null_mask = 0u64;
    let long_null = Simd::<u64, N>::splat(nulls::LONG as u64);
    let step = N / 2;
    while i + step <= count {
        // SAFETY: `2 * (i + step) <= 2 * count` readable `u64`s at `src`.
        let v = unsafe { (src.add(i * 2) as *const Simd<u64, N>).read_unaligned() };
        let eq = v.simd_eq(long_null).to_bitmask();
        let pair = eq & (eq >> 1);
        let compact = match N {
            8 => (pair & 1) | ((pair >> 1) & 2) | ((pair >> 2) & 4) | ((pair >> 3) & 8),
            4 => (pair & 1) | ((pair >> 1) & 2),
            _ => pair & 1,
        };
        null_mask |= compact << i;
        i += step;
    }
    while i < count {
        // SAFETY: `2 * i + 1 < 2 * count`.
        let lo = unsafe { src.add(i * 2).read_unaligned() };
        let hi = unsafe { src.add(i * 2 + 1).read_unaligned() };
        if lo == nulls::LONG as u64 && hi == nulls::LONG as u64 {
            null_mask |= 1u64 << i;
        }
        i += 1;
    }
    null_mask
}

#[inline(always)]
unsafe fn prep_uuid_nulls<I: Isa>(_simd: I, src: *const u64, count: usize) -> u64 {
    if I::HAS_WIDE_BYTES {
        // SAFETY: forwarded to caller.
        unsafe { simd_prep_uuid_nulls::<8>(src, count) }
    } else if cfg!(target_arch = "x86_64") && I::HAS_SHUFFLE {
        // SAFETY: forwarded to caller.
        unsafe { simd_prep_uuid_nulls::<4>(src, count) }
    } else {
        // SAFETY: forwarded to caller.
        unsafe { simd_prep_uuid_nulls::<2>(src, count) }
    }
}

/// SIMD 32-bit lane byte-swap + null detection (`IS_FLOAT = false` for INT, `true` for FLOAT).
#[inline(always)]
unsafe fn simd_prep_u32_lanes<const N: usize, const IS_FLOAT: bool>(
    src: *const u32,
    count: usize,
    dst: *mut u32,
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
            (dst.add(i) as *mut Simd<u32, N>).write_unaligned(swapped);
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
            // SAFETY: `i < count <= BIN_BLOCK`.
            unsafe { dst.add(i).write(raw.swap_bytes()) };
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
    dst: *mut u32,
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
unsafe fn simd_prep_u16_lanes<const N: usize>(src: *const u16, count: usize, dst: *mut u16) {
    let mut i = 0usize;
    while i + N <= count {
        // SAFETY: caller guarantees `count` readable `u16`s at `src` and `count <= BIN_BLOCK`.
        let v = unsafe { (src.add(i) as *const Simd<u16, N>).read_unaligned() };
        // SAFETY: `i + N <= count <= BIN_BLOCK`.
        unsafe {
            (dst.add(i) as *mut Simd<u16, N>).write_unaligned(v.swap_bytes());
        }
        i += N;
    }
    while i < count {
        // SAFETY: `i < count`.
        unsafe { dst.add(i).write(src.add(i).read_unaligned().swap_bytes()) };
        i += 1;
    }
}

#[inline(always)]
unsafe fn prep_u16<I: Isa>(_simd: I, src: *const u16, count: usize, dst: *mut u16) {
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
unsafe fn simd_prep_i8_be16_lanes<const N: usize>(src: *const i8, count: usize, dst: *mut u16) {
    let mut i = 0usize;
    while i + N <= count {
        // SAFETY: caller guarantees `count` readable `i8`s at `src` and `count <= BIN_BLOCK`.
        let v = unsafe { (src.add(i) as *const Simd<i8, N>).read_unaligned() };
        let widened: Simd<u16, N> = v.cast::<i16>().cast::<u16>().swap_bytes();
        // SAFETY: `i + N <= count <= BIN_BLOCK`.
        unsafe {
            (dst.add(i) as *mut Simd<u16, N>).write_unaligned(widened);
        }
        i += N;
    }
    while i < count {
        // SAFETY: `i < count`.
        let b = unsafe { *src.add(i) };
        unsafe { dst.add(i).write((b as i16 as u16).swap_bytes()) };
        i += 1;
    }
}

#[inline(always)]
unsafe fn prep_i8_be16<I: Isa>(_simd: I, src: *const i8, count: usize, dst: *mut u16) {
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
unsafe fn simd_prep_bool_lanes<const N: usize>(src: *const u8, count: usize, dst: *mut u8) {
    let mut i = 0usize;
    let zero = Simd::<u8, N>::splat(0);
    let one = Simd::<u8, N>::splat(1);
    while i + N <= count {
        // SAFETY: caller guarantees `count` readable `u8`s at `src` and `count <= BIN_BLOCK`.
        let v = unsafe { (src.add(i) as *const Simd<u8, N>).read_unaligned() };
        let norm = v.simd_ne(zero).select(one, zero);
        // SAFETY: `i + N <= count <= BIN_BLOCK`.
        unsafe {
            (dst.add(i) as *mut Simd<u8, N>).write_unaligned(norm);
        }
        i += N;
    }
    while i < count {
        // SAFETY: `i < count`.
        unsafe { dst.add(i).write(u8::from(*src.add(i) != 0)) };
        i += 1;
    }
}

#[inline(always)]
unsafe fn prep_bool<I: Isa>(_simd: I, src: *const u8, count: usize, dst: *mut u8) {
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
/// Pre-swaps up to 64 rows at a time for every dense fixed-width binary column into uninitialized
/// L1 stack scratch using full-width NEON/AVX2/AVX-512 instructions (`rev64`/`rev32`/`vpshufb`,
/// SIMD epoch subtract, SIMD null mask). All-fixed non-null blocks emit straight to raw pointers
/// with zero per-row bounds checks or length patching.
#[inline(always)]
unsafe fn encode_binary_simd_blocks<I: Isa>(
    simd: I,
    cols: &mut [PreparedColumn],
    start_row: usize,
    max_rows: usize,
    sym_caches: &mut SymCachePool,
    out: &mut BufWriter,
) -> KernelResult<EncodeOutcome> {
    let col_count = cols.len();
    let col_count_u16 = col_count as u16;
    let col_count_be = col_count_u16.to_be();

    let mut plans = [BinColPlan::Dynamic; MAX_FAST_BIN_COLS];
    let mut is_all_fixed = true;
    let mut fixed_row_len = 7usize; // 'D'(1) + len(4) + col_count(2)
    let mut min_row_len = 7usize;
    for (c, col) in cols.iter().enumerate() {
        let p = BinColPlan::classify(col);
        plans[c] = p;
        min_row_len += p.min_wire_len();
        if let Some(w) = p.fixed_wire_len() {
            fixed_row_len += w;
        } else {
            is_all_fixed = false;
        }
    }

    let mut scratch: [MaybeUninit<BinScratch>; MAX_FAST_BIN_COLS] =
        [const { MaybeUninit::uninit() }; MAX_FAST_BIN_COLS];
    let mut null_masks = [0u64; MAX_FAST_BIN_COLS];
    let mut rows_written = 0usize;
    let mut offset = 0usize;

    while offset < max_rows {
        let rem_bytes = out.remaining();
        if rem_bytes < min_row_len {
            return Ok(EncodeOutcome {
                rows_written,
                bytes_written: out.pos(),
                status: EncodeStatus::BufferFull,
            });
        }
        let chunk = if is_all_fixed {
            (max_rows - offset)
                .min(BIN_BLOCK)
                .min((rem_bytes / fixed_row_len).max(1))
        } else {
            (max_rows - offset).min(BIN_BLOCK)
        };
        let block_start = start_row + offset;
        let mut combined_nulls = 0u64;

        // Stage 1: Full-width SIMD pre-swap + null detection + epoch adjust for all fixed columns.
        for c in 0..col_count {
            match plans[c] {
                BinColPlan::TsMicro(phys_start) => {
                    let src = unsafe { (cols[c].data as *const u64).add(phys_start + block_start) };
                    let dst = scratch[c].as_mut_ptr() as *mut u64;
                    let nm = unsafe { prep_u64::<I, 1>(simd, src, chunk, dst) };
                    null_masks[c] = nm;
                    combined_nulls |= nm;
                }
                BinColPlan::TsNano(phys_start) => {
                    let src = unsafe { (cols[c].data as *const u64).add(phys_start + block_start) };
                    let dst = scratch[c].as_mut_ptr() as *mut u64;
                    let nm = unsafe { prep_u64::<I, 4>(simd, src, chunk, dst) };
                    null_masks[c] = nm;
                    combined_nulls |= nm;
                }
                BinColPlan::Long(phys_start) => {
                    let src = unsafe { (cols[c].data as *const u64).add(phys_start + block_start) };
                    let dst = scratch[c].as_mut_ptr() as *mut u64;
                    let nm = unsafe { prep_u64::<I, 0>(simd, src, chunk, dst) };
                    null_masks[c] = nm;
                    combined_nulls |= nm;
                }
                BinColPlan::Double(phys_start) => {
                    let src = unsafe { (cols[c].data as *const u64).add(phys_start + block_start) };
                    let dst = scratch[c].as_mut_ptr() as *mut u64;
                    let nm = unsafe { prep_u64::<I, 2>(simd, src, chunk, dst) };
                    null_masks[c] = nm;
                    combined_nulls |= nm;
                }
                BinColPlan::Date(phys_start) => {
                    let src = unsafe { (cols[c].data as *const u64).add(phys_start + block_start) };
                    let dst = scratch[c].as_mut_ptr() as *mut u64;
                    let nm = unsafe { prep_u64::<I, 3>(simd, src, chunk, dst) };
                    null_masks[c] = nm;
                    combined_nulls |= nm;
                }
                BinColPlan::Uuid(phys_start) => {
                    let src =
                        unsafe { (cols[c].data as *const u64).add((phys_start + block_start) * 2) };
                    let nm = unsafe { prep_uuid_nulls(simd, src, chunk) };
                    null_masks[c] = nm;
                    combined_nulls |= nm;
                }
                BinColPlan::Int(phys_start) => {
                    let src = unsafe { (cols[c].data as *const u32).add(phys_start + block_start) };
                    let dst = scratch[c].as_mut_ptr() as *mut u32;
                    let nm = unsafe { prep_u32::<I, false>(simd, src, chunk, dst) };
                    null_masks[c] = nm;
                    combined_nulls |= nm;
                }
                BinColPlan::Float(phys_start) => {
                    let src = unsafe { (cols[c].data as *const u32).add(phys_start + block_start) };
                    let dst = scratch[c].as_mut_ptr() as *mut u32;
                    let nm = unsafe { prep_u32::<I, true>(simd, src, chunk, dst) };
                    null_masks[c] = nm;
                    combined_nulls |= nm;
                }
                BinColPlan::Short(phys_start) => {
                    let src = unsafe { (cols[c].data as *const u16).add(phys_start + block_start) };
                    let dst = scratch[c].as_mut_ptr() as *mut u16;
                    unsafe { prep_u16(simd, src, chunk, dst) };
                    null_masks[c] = 0;
                }
                BinColPlan::Byte(phys_start) => {
                    let src = unsafe { (cols[c].data as *const i8).add(phys_start + block_start) };
                    let dst = scratch[c].as_mut_ptr() as *mut u16;
                    unsafe { prep_i8_be16(simd, src, chunk, dst) };
                    null_masks[c] = 0;
                }
                BinColPlan::Bool(phys_start) => {
                    let src = unsafe { cols[c].data.add(phys_start + block_start) };
                    let dst = scratch[c].as_mut_ptr() as *mut u8;
                    unsafe { prep_bool(simd, src, chunk, dst) };
                    null_masks[c] = 0;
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
                        // SAFETY: each row writes exactly `fixed_row_len` bytes within `total_bytes`,
                        // and Stage 1 initialized `0..chunk` (`fit_rows <= chunk`) for every active column.
                        unsafe {
                            *dst = b'D';
                            (dst.add(1) as *mut u32).write_unaligned(msg_len_be);
                            (dst.add(5) as *mut u16).write_unaligned(col_count_be);
                            dst = dst.add(7);
                            for c in 0..col_count {
                                match plans[c] {
                                    BinColPlan::TsMicro(_)
                                    | BinColPlan::TsNano(_)
                                    | BinColPlan::Long(_)
                                    | BinColPlan::Double(_)
                                    | BinColPlan::Date(_) => {
                                        let v = (scratch[c].as_ptr() as *const u64).add(r).read();
                                        (dst as *mut u32).write_unaligned(PG_LEN_8_BE);
                                        (dst.add(4) as *mut u64).write_unaligned(v);
                                        dst = dst.add(12);
                                    }
                                    BinColPlan::Uuid(phys_start) => {
                                        let src = (cols[c].data as *const u128)
                                            .add(phys_start + block_start + r);
                                        (dst as *mut u32).write_unaligned(PG_LEN_16_BE);
                                        (dst.add(4) as *mut u128)
                                            .write_unaligned(src.read_unaligned().to_be());
                                        dst = dst.add(20);
                                    }
                                    BinColPlan::Int(_) | BinColPlan::Float(_) => {
                                        let v = (scratch[c].as_ptr() as *const u32).add(r).read();
                                        (dst as *mut u32).write_unaligned(PG_LEN_4_BE);
                                        (dst.add(4) as *mut u32).write_unaligned(v);
                                        dst = dst.add(8);
                                    }
                                    BinColPlan::Short(_) | BinColPlan::Byte(_) => {
                                        let v = (scratch[c].as_ptr() as *const u16).add(r).read();
                                        (dst as *mut u32).write_unaligned(PG_LEN_2_BE);
                                        (dst.add(4) as *mut u16).write_unaligned(v);
                                        dst = dst.add(6);
                                    }
                                    BinColPlan::Bool(_) => {
                                        let v = (scratch[c].as_ptr() as *const u8).add(r).read();
                                        (dst as *mut u32).write_unaligned(PG_LEN_1_BE);
                                        *dst.add(4) = v;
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
                let res = match plans[c] {
                    BinColPlan::TsMicro(_)
                    | BinColPlan::TsNano(_)
                    | BinColPlan::Long(_)
                    | BinColPlan::Double(_)
                    | BinColPlan::Date(_) => {
                        if ((null_masks[c] >> r) & 1) != 0 {
                            ColWrite::from_fit(out.push_raw_u32(PG_NULL))
                        } else if out.remaining() >= 12 {
                            // SAFETY: non-null lane `r < chunk` was initialized in Stage 1.
                            let v = unsafe { (scratch[c].as_ptr() as *const u64).add(r).read() };
                            let _ = out.push_raw_u32(PG_LEN_8_BE);
                            let _ = out.push_raw_u64(v);
                            ColWrite::Written
                        } else {
                            ColWrite::BufferFull
                        }
                    }
                    BinColPlan::Uuid(phys_start) => {
                        if ((null_masks[c] >> r) & 1) != 0 {
                            ColWrite::from_fit(out.push_raw_u32(PG_NULL))
                        } else if let Some(dst) = out.reserve(20) {
                            // SAFETY: `phys_start + block_start + r` was bounds-checked in `prepare_column`.
                            unsafe {
                                let src =
                                    (cols[c].data as *const u128).add(phys_start + block_start + r);
                                (dst as *mut u32).write_unaligned(PG_LEN_16_BE);
                                (dst.add(4) as *mut u128)
                                    .write_unaligned(src.read_unaligned().to_be());
                            }
                            out.advance(20);
                            ColWrite::Written
                        } else {
                            ColWrite::BufferFull
                        }
                    }
                    BinColPlan::Int(_) | BinColPlan::Float(_) => {
                        if ((null_masks[c] >> r) & 1) != 0 {
                            ColWrite::from_fit(out.push_raw_u32(PG_NULL))
                        } else if out.remaining() >= 8 {
                            // SAFETY: non-null lane `r < chunk` was initialized in Stage 1.
                            let v = unsafe { (scratch[c].as_ptr() as *const u32).add(r).read() };
                            let _ = out.push_raw_u32(PG_LEN_4_BE);
                            let _ = out.push_raw_u32(v);
                            ColWrite::Written
                        } else {
                            ColWrite::BufferFull
                        }
                    }
                    BinColPlan::Short(_) | BinColPlan::Byte(_) => {
                        if out.remaining() >= 6 {
                            // SAFETY: lane `r < chunk` was initialized in Stage 1.
                            let v = unsafe { (scratch[c].as_ptr() as *const u16).add(r).read() };
                            let _ = out.push_raw_u32(PG_LEN_2_BE);
                            let _ = out.push_raw_u16(v);
                            ColWrite::Written
                        } else {
                            ColWrite::BufferFull
                        }
                    }
                    BinColPlan::Bool(_) => {
                        if out.remaining() >= 5 {
                            // SAFETY: lane `r < chunk` was initialized in Stage 1.
                            let v = unsafe { (scratch[c].as_ptr() as *const u8).add(r).read() };
                            let _ = out.push_raw_u32(PG_LEN_1_BE);
                            let _ = out.push_byte(v);
                            ColWrite::Written
                        } else {
                            ColWrite::BufferFull
                        }
                    }
                    BinColPlan::Dynamic => unsafe {
                        encode_col_binary(simd, &mut cols[c], logical_row, sym_caches, out)?
                    },
                };
                match res {
                    ColWrite::Written => {}
                    ColWrite::BufferFull => {
                        is_row_fit = false;
                        break;
                    }
                    ColWrite::Fallback => {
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
    sym_caches: &mut SymCachePool,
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
            let res = if is_binary {
                unsafe { encode_col_binary(simd, col, logical_row, sym_caches, out)? }
            } else {
                unsafe { encode_col_text(simd, col, logical_row, sym_caches, out)? }
            };
            match res {
                ColWrite::Written => {}
                ColWrite::BufferFull => {
                    is_row_fit = false;
                    break;
                }
                ColWrite::Fallback => {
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
    sym_caches: &mut SymCachePool,
    out: &mut BufWriter,
) -> KernelResult<ColWrite> {
    match col.tag {
        tag::TIMESTAMP => {
            // SAFETY: forwarded to caller.
            let Some(v) = (unsafe { col.read_fixed::<i64>(logical_row)? }) else {
                return Ok(ColWrite::from_fit(out.push_be32(PG_NULL)));
            };
            if v == nulls::LONG {
                return Ok(ColWrite::from_fit(out.push_be32(PG_NULL)));
            }
            let us = if col.ty.is_timestamp_nano() {
                v / 1_000
            } else {
                v
            };
            let pg_us = us.wrapping_sub(PG_EPOCH_OFFSET_USEC);
            if out.remaining() < 12 {
                return Ok(ColWrite::BufferFull);
            }
            let _ = out.push_be32(8);
            let _ = out.push_be64(pg_us as u64);
            Ok(ColWrite::Written)
        }
        tag::INT => {
            let Some(v) = (unsafe { col.read_fixed::<i32>(logical_row)? }) else {
                return Ok(ColWrite::from_fit(out.push_be32(PG_NULL)));
            };
            if v == nulls::INT {
                return Ok(ColWrite::from_fit(out.push_be32(PG_NULL)));
            }
            if out.remaining() < 8 {
                return Ok(ColWrite::BufferFull);
            }
            let _ = out.push_be32(4);
            let _ = out.push_be32(v as u32);
            Ok(ColWrite::Written)
        }
        tag::LONG => {
            let Some(v) = (unsafe { col.read_fixed::<i64>(logical_row)? }) else {
                return Ok(ColWrite::from_fit(out.push_be32(PG_NULL)));
            };
            if v == nulls::LONG {
                return Ok(ColWrite::from_fit(out.push_be32(PG_NULL)));
            }
            if out.remaining() < 12 {
                return Ok(ColWrite::BufferFull);
            }
            let _ = out.push_be32(8);
            let _ = out.push_be64(v as u64);
            Ok(ColWrite::Written)
        }
        tag::DOUBLE => {
            let Some(v) = (unsafe { col.read_fixed::<f64>(logical_row)? }) else {
                return Ok(ColWrite::from_fit(out.push_be32(PG_NULL)));
            };
            if !v.is_finite() {
                return Ok(ColWrite::from_fit(out.push_be32(PG_NULL)));
            }
            if out.remaining() < 12 {
                return Ok(ColWrite::BufferFull);
            }
            let _ = out.push_be32(8);
            let _ = out.push_be64(v.to_bits());
            Ok(ColWrite::Written)
        }
        tag::FLOAT => {
            let Some(v) = (unsafe { col.read_fixed::<f32>(logical_row)? }) else {
                return Ok(ColWrite::from_fit(out.push_be32(PG_NULL)));
            };
            if !v.is_finite() {
                return Ok(ColWrite::from_fit(out.push_be32(PG_NULL)));
            }
            if out.remaining() < 8 {
                return Ok(ColWrite::BufferFull);
            }
            let _ = out.push_be32(4);
            let _ = out.push_be32(v.to_bits());
            Ok(ColWrite::Written)
        }
        tag::BOOLEAN => {
            let v = unsafe { col.read_fixed::<u8>(logical_row)? }.unwrap_or(0);
            if out.remaining() < 5 {
                return Ok(ColWrite::BufferFull);
            }
            let _ = out.push_be32(1);
            let _ = out.push_byte(u8::from(v != 0));
            Ok(ColWrite::Written)
        }
        tag::BYTE => {
            // PGWire sends BYTE as a 2-byte big-endian signed short (INT2).
            let v = unsafe { col.read_fixed::<i8>(logical_row)? }.unwrap_or(0) as i16;
            if out.remaining() < 6 {
                return Ok(ColWrite::BufferFull);
            }
            let _ = out.push_be32(2);
            let _ = out.push_be16(v as u16);
            Ok(ColWrite::Written)
        }
        tag::SHORT => {
            let v = unsafe { col.read_fixed::<i16>(logical_row)? }.unwrap_or(0);
            if out.remaining() < 6 {
                return Ok(ColWrite::BufferFull);
            }
            let _ = out.push_be32(2);
            let _ = out.push_be16(v as u16);
            Ok(ColWrite::Written)
        }
        tag::DATE => {
            let Some(v) = (unsafe { col.read_fixed::<i64>(logical_row)? }) else {
                return Ok(ColWrite::from_fit(out.push_be32(PG_NULL)));
            };
            if v == nulls::LONG {
                return Ok(ColWrite::from_fit(out.push_be32(PG_NULL)));
            }
            let pg_us = v.wrapping_mul(1_000).wrapping_sub(PG_EPOCH_OFFSET_USEC);
            if out.remaining() < 12 {
                return Ok(ColWrite::BufferFull);
            }
            let _ = out.push_be32(8);
            let _ = out.push_be64(pg_us as u64);
            Ok(ColWrite::Written)
        }
        tag::UUID => {
            let Some([lo, hi]) = (unsafe { col.read_fixed::<[u64; 2]>(logical_row)? }) else {
                return Ok(ColWrite::from_fit(out.push_be32(PG_NULL)));
            };
            if lo == nulls::LONG as u64 && hi == nulls::LONG as u64 {
                return Ok(ColWrite::from_fit(out.push_be32(PG_NULL)));
            }
            if out.remaining() < 20 {
                return Ok(ColWrite::BufferFull);
            }
            let _ = out.push_be32(16);
            let _ = out.push_be64(hi);
            let _ = out.push_be64(lo);
            Ok(ColWrite::Written)
        }
        tag::DECIMAL8
        | tag::DECIMAL16
        | tag::DECIMAL32
        | tag::DECIMAL64
        | tag::DECIMAL128
        | tag::DECIMAL256 => {
            let Some(val) = (unsafe { read_decimal_value(col, logical_row)? }) else {
                return Ok(ColWrite::from_fit(out.push_be32(PG_NULL)));
            };
            Ok(ColWrite::from_fit(write_decimal_pg_binary(
                val,
                col.decimal_scale as usize,
                out,
            )))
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
    sym_caches: &mut SymCachePool,
    out: &mut BufWriter,
) -> KernelResult<ColWrite> {
    match col.tag {
        tag::TIMESTAMP => {
            let Some(v) = (unsafe { col.read_fixed::<i64>(logical_row)? }) else {
                return Ok(ColWrite::from_fit(out.push_be32(PG_NULL)));
            };
            if v == nulls::LONG {
                return Ok(ColWrite::from_fit(out.push_be32(PG_NULL)));
            }
            if out.remaining() >= 4 + MAX_DATETIME_LEN {
                let len_pos = out.pos();
                out.advance(4);
                // SAFETY: checked `remaining() >= 4 + MAX_DATETIME_LEN`.
                let Some(dst) = out.reserve(MAX_DATETIME_LEN) else {
                    return Ok(ColWrite::BufferFull);
                };
                let n = if col.ty.is_timestamp_nano() {
                    unsafe { write_pg_timestamp_nano(v, &mut col.day_cache, dst) }
                } else {
                    unsafe { write_pg_timestamp_micro(v, &mut col.day_cache, dst) }
                };
                out.advance(n);
                out.patch_be32_at(len_pos, n as u32);
                return Ok(ColWrite::Written);
            }
            let mut tmp = [0u8; MAX_DATETIME_LEN];
            let n = if col.ty.is_timestamp_nano() {
                unsafe { write_pg_timestamp_nano(v, &mut col.day_cache, tmp.as_mut_ptr()) }
            } else {
                unsafe { write_pg_timestamp_micro(v, &mut col.day_cache, tmp.as_mut_ptr()) }
            };
            if out.remaining() < 4 + n {
                return Ok(ColWrite::BufferFull);
            }
            let _ = out.push_be32(n as u32);
            let _ = out.push_bytes(&tmp[..n]);
            Ok(ColWrite::Written)
        }
        tag::INT => {
            let Some(v) = (unsafe { col.read_fixed::<i32>(logical_row)? }) else {
                return Ok(ColWrite::from_fit(out.push_be32(PG_NULL)));
            };
            if v == nulls::INT {
                return Ok(ColWrite::from_fit(out.push_be32(PG_NULL)));
            }
            if out.remaining() < 4 {
                return Ok(ColWrite::BufferFull);
            }
            let len_pos = out.pos();
            out.advance(4);
            if !write_i32(v, out) {
                return Ok(ColWrite::BufferFull);
            }
            out.patch_be32_at(len_pos, (out.pos() - len_pos - 4) as u32);
            Ok(ColWrite::Written)
        }
        tag::LONG => {
            let Some(v) = (unsafe { col.read_fixed::<i64>(logical_row)? }) else {
                return Ok(ColWrite::from_fit(out.push_be32(PG_NULL)));
            };
            if v == nulls::LONG {
                return Ok(ColWrite::from_fit(out.push_be32(PG_NULL)));
            }
            if out.remaining() < 4 {
                return Ok(ColWrite::BufferFull);
            }
            let len_pos = out.pos();
            out.advance(4);
            if !write_i64(v, out) {
                return Ok(ColWrite::BufferFull);
            }
            out.patch_be32_at(len_pos, (out.pos() - len_pos - 4) as u32);
            Ok(ColWrite::Written)
        }
        tag::DOUBLE => {
            let Some(v) = (unsafe { col.read_fixed::<f64>(logical_row)? }) else {
                return Ok(ColWrite::from_fit(out.push_be32(PG_NULL)));
            };
            if !v.is_finite() {
                return Ok(ColWrite::from_fit(out.push_be32(PG_NULL)));
            }
            if out.remaining() < 4 {
                return Ok(ColWrite::BufferFull);
            }
            let len_pos = out.pos();
            out.advance(4);
            if !write_f64_finite(v, out) {
                return Ok(ColWrite::BufferFull);
            }
            out.patch_be32_at(len_pos, (out.pos() - len_pos - 4) as u32);
            Ok(ColWrite::Written)
        }
        tag::FLOAT => {
            let Some(v) = (unsafe { col.read_fixed::<f32>(logical_row)? }) else {
                return Ok(ColWrite::from_fit(out.push_be32(PG_NULL)));
            };
            if !v.is_finite() {
                return Ok(ColWrite::from_fit(out.push_be32(PG_NULL)));
            }
            if out.remaining() < 4 {
                return Ok(ColWrite::BufferFull);
            }
            let len_pos = out.pos();
            out.advance(4);
            if !write_f32_finite(v, out) {
                return Ok(ColWrite::BufferFull);
            }
            out.patch_be32_at(len_pos, (out.pos() - len_pos - 4) as u32);
            Ok(ColWrite::Written)
        }
        tag::VARCHAR => {
            let Some(bytes) = (unsafe { col.read_varchar(logical_row)? }) else {
                return Ok(ColWrite::from_fit(out.push_be32(PG_NULL)));
            };
            if out.remaining() < 4 + bytes.len() {
                return Ok(ColWrite::BufferFull);
            }
            let _ = out.push_be32(bytes.len() as u32);
            let _ = out.push_bytes(bytes);
            Ok(ColWrite::Written)
        }
        tag::SYMBOL => {
            if out.remaining() < 4 {
                return Ok(ColWrite::BufferFull);
            }
            let len_pos = out.pos();
            out.advance(4);
            match unsafe { write_symbol::<I, 0>(simd, col, logical_row, sym_caches, out)? } {
                None => {
                    out.patch_be32_at(len_pos, PG_NULL);
                    Ok(ColWrite::Written)
                }
                Some(true) => {
                    out.patch_be32_at(len_pos, (out.pos() - len_pos - 4) as u32);
                    Ok(ColWrite::Written)
                }
                Some(false) => Ok(ColWrite::BufferFull),
            }
        }
        tag::STRING | tag::ARRAY_STRING => {
            let Some(units) = (unsafe { col.read_string(logical_row)? }) else {
                return Ok(ColWrite::from_fit(out.push_be32(PG_NULL)));
            };
            if out.remaining() < 4 {
                return Ok(ColWrite::BufferFull);
            }
            let len_pos = out.pos();
            out.advance(4);
            if !write_utf16_raw(simd, units, out) {
                return Ok(ColWrite::BufferFull);
            }
            out.patch_be32_at(len_pos, (out.pos() - len_pos - 4) as u32);
            Ok(ColWrite::Written)
        }
        tag::BOOLEAN => {
            let v = unsafe { col.read_fixed::<u8>(logical_row)? }.unwrap_or(0);
            if out.remaining() < 5 {
                return Ok(ColWrite::BufferFull);
            }
            let _ = out.push_be32(1);
            let _ = out.push_byte(if v != 0 { b't' } else { b'f' });
            Ok(ColWrite::Written)
        }
        tag::BYTE => {
            let v = unsafe { col.read_fixed::<i8>(logical_row)? }.unwrap_or(0);
            if out.remaining() < 4 {
                return Ok(ColWrite::BufferFull);
            }
            let len_pos = out.pos();
            out.advance(4);
            if !write_i32(v as i32, out) {
                return Ok(ColWrite::BufferFull);
            }
            out.patch_be32_at(len_pos, (out.pos() - len_pos - 4) as u32);
            Ok(ColWrite::Written)
        }
        tag::SHORT => {
            let v = unsafe { col.read_fixed::<i16>(logical_row)? }.unwrap_or(0);
            if out.remaining() < 4 {
                return Ok(ColWrite::BufferFull);
            }
            let len_pos = out.pos();
            out.advance(4);
            if !write_i32(v as i32, out) {
                return Ok(ColWrite::BufferFull);
            }
            out.patch_be32_at(len_pos, (out.pos() - len_pos - 4) as u32);
            Ok(ColWrite::Written)
        }
        tag::CHAR => {
            let c = unsafe { col.read_fixed::<u16>(logical_row)? }.unwrap_or(0);
            if c == 0 {
                return Ok(ColWrite::from_fit(out.push_be32(PG_NULL)));
            }
            if out.remaining() < 4 {
                return Ok(ColWrite::BufferFull);
            }
            let len_pos = out.pos();
            out.advance(4);
            if !write_char_utf8(c, out) {
                return Ok(ColWrite::BufferFull);
            }
            out.patch_be32_at(len_pos, (out.pos() - len_pos - 4) as u32);
            Ok(ColWrite::Written)
        }
        tag::DATE => {
            let Some(v) = (unsafe { col.read_fixed::<i64>(logical_row)? }) else {
                return Ok(ColWrite::from_fit(out.push_be32(PG_NULL)));
            };
            if v == nulls::LONG {
                return Ok(ColWrite::from_fit(out.push_be32(PG_NULL)));
            }
            if out.remaining() >= 4 + MAX_DATETIME_LEN {
                let len_pos = out.pos();
                out.advance(4);
                let Some(dst) = out.reserve(MAX_DATETIME_LEN) else {
                    return Ok(ColWrite::BufferFull);
                };
                let n = unsafe { write_pg_date(v, &mut col.day_cache, dst) };
                out.advance(n);
                out.patch_be32_at(len_pos, n as u32);
                return Ok(ColWrite::Written);
            }
            let mut tmp = [0u8; MAX_DATETIME_LEN];
            let n = unsafe { write_pg_date(v, &mut col.day_cache, tmp.as_mut_ptr()) };
            if out.remaining() < 4 + n {
                return Ok(ColWrite::BufferFull);
            }
            let _ = out.push_be32(n as u32);
            let _ = out.push_bytes(&tmp[..n]);
            Ok(ColWrite::Written)
        }
        tag::UUID => {
            let Some([lo, hi]) = (unsafe { col.read_fixed::<[u64; 2]>(logical_row)? }) else {
                return Ok(ColWrite::from_fit(out.push_be32(PG_NULL)));
            };
            if lo == nulls::LONG as u64 && hi == nulls::LONG as u64 {
                return Ok(ColWrite::from_fit(out.push_be32(PG_NULL)));
            }
            if out.remaining() < 40 {
                return Ok(ColWrite::BufferFull);
            }
            let _ = out.push_be32(36);
            Ok(ColWrite::from_fit(write_uuid(simd, lo, hi, out)))
        }
        tag::IPV4 => {
            let Some(v) = (unsafe { col.read_fixed::<u32>(logical_row)? }) else {
                return Ok(ColWrite::from_fit(out.push_be32(PG_NULL)));
            };
            if v == 0 {
                return Ok(ColWrite::from_fit(out.push_be32(PG_NULL)));
            }
            if out.remaining() < 4 {
                return Ok(ColWrite::BufferFull);
            }
            let len_pos = out.pos();
            out.advance(4);
            if !write_ipv4(v, out) {
                return Ok(ColWrite::BufferFull);
            }
            out.patch_be32_at(len_pos, (out.pos() - len_pos - 4) as u32);
            Ok(ColWrite::Written)
        }
        tag::LONG256 => {
            let Some(words) = (unsafe { col.read_fixed::<[u64; 4]>(logical_row)? }) else {
                return Ok(ColWrite::from_fit(out.push_be32(PG_NULL)));
            };
            if words == [nulls::LONG as u64; 4] {
                return Ok(ColWrite::from_fit(out.push_be32(PG_NULL)));
            }
            if out.remaining() < 4 {
                return Ok(ColWrite::BufferFull);
            }
            let len_pos = out.pos();
            out.advance(4);
            if !write_long256(simd, words, out) {
                return Ok(ColWrite::BufferFull);
            }
            out.patch_be32_at(len_pos, (out.pos() - len_pos - 4) as u32);
            Ok(ColWrite::Written)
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
                return Ok(ColWrite::from_fit(out.push_be32(PG_NULL)));
            }
            if out.remaining() < 4 {
                return Ok(ColWrite::BufferFull);
            }
            let len_pos = out.pos();
            out.advance(4);
            if !write_geohash(v, col.geohash_bits, out) {
                return Ok(ColWrite::BufferFull);
            }
            out.patch_be32_at(len_pos, (out.pos() - len_pos - 4) as u32);
            Ok(ColWrite::Written)
        }
        tag::DECIMAL8
        | tag::DECIMAL16
        | tag::DECIMAL32
        | tag::DECIMAL64
        | tag::DECIMAL128
        | tag::DECIMAL256 => {
            let Some(val) = (unsafe { read_decimal_value(col, logical_row)? }) else {
                return Ok(ColWrite::from_fit(out.push_be32(PG_NULL)));
            };
            if out.remaining() < 4 {
                return Ok(ColWrite::BufferFull);
            }
            let len_pos = out.pos();
            out.advance(4);
            if !write_decimal_text(val, col.decimal_scale as usize, out) {
                return Ok(ColWrite::BufferFull);
            }
            out.patch_be32_at(len_pos, (out.pos() - len_pos - 4) as u32);
            Ok(ColWrite::Written)
        }
        tag::NULL => Ok(ColWrite::from_fit(out.push_be32(PG_NULL))),
        _ => Ok(ColWrite::Fallback),
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::kernel::encode::datetime::DayCache;
    use crate::kernel::expr::types::SqlType;
    use crate::kernel::simd::{dispatch, Isa as SimdIsa, SimdTask, Tier};

    struct PgTask<'a> {
        cols: &'a mut [PreparedColumn],
        start_row: usize,
        max_rows: usize,
        buf: &'a mut [u8],
    }

    impl SimdTask for PgTask<'_> {
        type Output = KernelResult<EncodeOutcome>;

        #[inline(always)]
        fn run<S: Isa>(self, simd: S) -> KernelResult<EncodeOutcome> {
            // SAFETY: `self.buf` is live for the duration of `writer`.
            let mut writer = unsafe {
                BufWriter::new(
                    self.buf.as_mut_ptr(),
                    self.buf.len(),
                    std::ptr::null_mut(),
                    0,
                )
            };
            // SAFETY: caller guarantees live column buffers.
            unsafe { encode(simd, self.cols, self.start_row, self.max_rows, &mut writer) }
        }
    }

    fn make_prepared_fixed<T>(ty: SqlType, data: &[T], is_binary: bool) -> PreparedColumn {
        PreparedColumn {
            ty,
            tag: ty.tag(),
            layout: layout::FIXED,
            is_binary,
            map: RowMap::Forward(0),
            data: data.as_ptr() as *const u8,
            data_size: std::mem::size_of_val(data),
            aux: std::ptr::null(),
            aux_size: 0,
            symbols: None,
            day_cache: DayCache::new(),
            sym_cache_slot: u8::MAX,
            geohash_bits: 0,
            decimal_scale: 0,
        }
    }

    fn parse_rows(mut bytes: &[u8]) -> Vec<Vec<Option<Vec<u8>>>> {
        let mut rows = Vec::new();
        while !bytes.is_empty() {
            assert_eq!(bytes[0], b'D');
            let msg_len = u32::from_be_bytes(bytes[1..5].try_into().unwrap()) as usize;
            let payload = &bytes[5..1 + msg_len];
            bytes = &bytes[1 + msg_len..];
            let col_count = u16::from_be_bytes(payload[0..2].try_into().unwrap()) as usize;
            let mut p = 2usize;
            let mut row = Vec::with_capacity(col_count);
            for _ in 0..col_count {
                let col_len = i32::from_be_bytes(payload[p..p + 4].try_into().unwrap());
                p += 4;
                if col_len < 0 {
                    assert_eq!(col_len, -1);
                    row.push(None);
                } else {
                    let len = col_len as usize;
                    row.push(Some(payload[p..p + len].to_vec()));
                    p += len;
                }
            }
            assert_eq!(p, payload.len());
            rows.push(row);
        }
        rows
    }

    #[test]
    fn unrecognized_tag_returns_fallback_not_buffer_full() {
        let ints = [1i32, 2];
        let tier = Tier::detect();
        for is_binary in [false, true] {
            let mut bad_col = PreparedColumn {
                ty: SqlType::of(tag::INTERVAL as i32),
                tag: 255,
                layout: layout::ABSENT,
                is_binary,
                map: RowMap::Constant(0),
                data: std::ptr::null(),
                data_size: 0,
                aux: std::ptr::null(),
                aux_size: 0,
                symbols: None,
                day_cache: DayCache::new(),
                sym_cache_slot: u8::MAX,
                geohash_bits: 0,
                decimal_scale: 0,
            };
            let mut buf = [0u8; 256];
            let res = dispatch(
                tier,
                PgTask {
                    cols: std::slice::from_mut(&mut bad_col),
                    start_row: 0,
                    max_rows: 2,
                    buf: &mut buf,
                },
            )
            .unwrap();
            assert_eq!(res.status, EncodeStatus::Fallback);
            assert_eq!(res.rows_written, 0);
            assert_eq!(res.bytes_written, 0);

            // Also verify Stage 2B mixed SIMD block + unrecognized Dynamic column returns Fallback.
            let mut mixed = [make_prepared_fixed(SqlType::INT, &ints, is_binary), bad_col];
            let res_mixed = dispatch(
                tier,
                PgTask {
                    cols: &mut mixed,
                    start_row: 0,
                    max_rows: 2,
                    buf: &mut buf,
                },
            )
            .unwrap();
            assert_eq!(res_mixed.status, EncodeStatus::Fallback);
            assert_eq!(res_mixed.rows_written, 0);
            assert_eq!(res_mixed.bytes_written, 0);
        }
    }

    #[test]
    fn pg_binary_simd_ts_nano_and_uuid_match_oracle_across_tiers() {
        const N: usize = 73;
        let mut ts_ns = Vec::with_capacity(N);
        let mut uuids = Vec::with_capacity(N);
        let special_ns: &[i64] = &[
            0,
            1,
            -1,
            500,
            -500,
            999,
            -999,
            1_000,
            -1_000,
            1_001,
            -1_001,
            i64::MAX,
            i64::MIN + 1,
            1_704_067_200_123_456_789,
            -1_704_067_200_123_456_789,
        ];
        for i in 0..N {
            ts_ns.push(if i < special_ns.len() {
                special_ns[i]
            } else {
                1_704_067_200_000_000_000i64 - (i as i64) * 1_000_000_333
            });
            // Include partial LONG_NULL halves (must NOT be treated as UUID NULL).
            let pair = match i {
                0 => [nulls::LONG as u64, 0u64],
                1 => [0u64, nulls::LONG as u64],
                2 => [0xbb6d_6bb9_bd38_0a11u64, 0x00ee_bc99_9c0b_4ef8u64],
                _ => [
                    (i as u64).wrapping_mul(0x9E37_79B9_7F4A_7C15),
                    (i as u64).wrapping_mul(0xBF58_476D_1CE4_E5B9),
                ],
            };
            uuids.push(pair);
        }

        for &isa in SimdIsa::ALL {
            let Ok(tier) = Tier::new(isa) else { continue };

            // 1) All-fixed non-null Stage 2A + partial buffer resume (row_len = 7 + 12 + 20 = 39).
            let mut cols = [
                make_prepared_fixed(SqlType::TIMESTAMP_NANO, &ts_ns, true),
                make_prepared_fixed(SqlType::UUID, &uuids, true),
            ];
            let mut full_buf = vec![0u8; N * 39 + 64];
            let res = dispatch(
                tier,
                PgTask {
                    cols: &mut cols,
                    start_row: 0,
                    max_rows: N,
                    buf: &mut full_buf,
                },
            )
            .unwrap();
            assert_eq!(res.status, EncodeStatus::Ok, "isa={}", isa.name());
            assert_eq!(res.rows_written, N);
            assert_eq!(res.bytes_written, N * 39);
            let parsed = parse_rows(&full_buf[..res.bytes_written]);
            assert_eq!(parsed.len(), N);
            for i in 0..N {
                let exp_us = (ts_ns[i] / 1_000).wrapping_sub(PG_EPOCH_OFFSET_USEC);
                assert_eq!(
                    parsed[i][0].as_deref(),
                    Some(&exp_us.to_be_bytes()[..]),
                    "isa={} ts_ns[{i}]={}",
                    isa.name(),
                    ts_ns[i]
                );
                let mut exp_uuid = [0u8; 16];
                exp_uuid[..8].copy_from_slice(&uuids[i][1].to_be_bytes());
                exp_uuid[8..].copy_from_slice(&uuids[i][0].to_be_bytes());
                assert_eq!(
                    parsed[i][1].as_deref(),
                    Some(&exp_uuid[..]),
                    "isa={} uuid[{i}]",
                    isa.name()
                );
            }

            // Mid-block tight buffer resume (holds 3 rows = 117 bytes -> cap 120 exercises chunk bounding).
            let mut resumed = Vec::new();
            let mut start = 0usize;
            while start < N {
                let mut buf = [0u8; 120];
                let r = dispatch(
                    tier,
                    PgTask {
                        cols: &mut cols,
                        start_row: start,
                        max_rows: N - start,
                        buf: &mut buf,
                    },
                )
                .unwrap();
                assert!(r.rows_written > 0, "isa={}", isa.name());
                resumed.extend_from_slice(&buf[..r.bytes_written]);
                start += r.rows_written;
            }
            assert_eq!(
                resumed,
                &full_buf[..res.bytes_written],
                "isa={}",
                isa.name()
            );

            // 2) Nullable Stage 2B with scattered NULLs and tight buffer smaller than `fixed_row_len`
            //    but >= `min_row_len` (proving NULL row still fits and never stalls).
            let mut ts_null = ts_ns.clone();
            let mut uuids_null = uuids.clone();
            ts_null[0] = nulls::LONG;
            uuids_null[0] = [nulls::LONG as u64; 2];
            ts_null[63] = nulls::LONG;
            uuids_null[64] = [nulls::LONG as u64; 2];
            uuids_null[72] = [nulls::LONG as u64; 2];
            let mut cols_null = [
                make_prepared_fixed(SqlType::TIMESTAMP_NANO, &ts_null, true),
                make_prepared_fixed(SqlType::UUID, &uuids_null, true),
            ];
            // Row 0 is all-NULL -> 7 + 4 + 4 = 15 bytes (< fixed_row_len 39).
            let mut tiny = [0u8; 15];
            let r_tiny = dispatch(
                tier,
                PgTask {
                    cols: &mut cols_null,
                    start_row: 0,
                    max_rows: 1,
                    buf: &mut tiny,
                },
            )
            .unwrap();
            assert_eq!(r_tiny.status, EncodeStatus::Ok, "isa={}", isa.name());
            assert_eq!(r_tiny.rows_written, 1);
            assert_eq!(r_tiny.bytes_written, 15);
            let parsed_tiny = parse_rows(&tiny);
            assert_eq!(parsed_tiny, vec![vec![None, None]]);

            let mut null_buf = vec![0u8; N * 39 + 64];
            let r_all = dispatch(
                tier,
                PgTask {
                    cols: &mut cols_null,
                    start_row: 0,
                    max_rows: N,
                    buf: &mut null_buf,
                },
            )
            .unwrap();
            assert_eq!(r_all.status, EncodeStatus::Ok, "isa={}", isa.name());
            let parsed_null = parse_rows(&null_buf[..r_all.bytes_written]);
            assert_eq!(parsed_null[0], vec![None, None]);
            assert_eq!(parsed_null[63][0], None);
            assert!(parsed_null[63][1].is_some());
            assert!(parsed_null[64][0].is_some());
            assert_eq!(parsed_null[64][1], None);
            assert_eq!(parsed_null[72][1], None);
            // Adjacent partial-null UUIDs at index 1/2 must NOT be misclassified as NULL.
            assert!(parsed_null[1][1].is_some());
            assert!(parsed_null[2][1].is_some());
        }
    }
}
