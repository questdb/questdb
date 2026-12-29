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

//! Direct-to-Parquet parallel partition sink for bulk ingestion into `FORMAT PARQUET` tables.
//!
//! Accumulates columnar `BatchView` batches directly into per-partition native buffers tracked by
//! [`QdbAllocator`], classifies rows into time partitions via SIMD floor division, skips sorting
//! on already-sorted partitions (SIMD `is_non_decreasing_i64`), LSD-radix-sorts out-of-order
//! partitions, and encodes partitions in parallel straight to `data.parquet` + `_pm` via
//! [`ParquetWriter`] without any intermediate WAL double-write.

use std::alloc::AllocError;
use std::collections::{HashMap, HashSet};
use std::fs::File;
use std::io::Write;
use std::mem::ManuallyDrop;
use std::path::Path;
use std::ptr;
use std::simd::cmp::{SimdOrd, SimdPartialOrd};
use std::simd::num::SimdInt;
use std::simd::{i64x8, u64x8, Select};
use std::slice;
use std::sync::atomic::{AtomicBool, Ordering};

use parquet2::metadata::SortingColumn;
use qdb_core::col_type::{nulls, ColumnType, ColumnTypeTag};
use qdb_parquet_meta::SeqTxn;
use rayon::prelude::*;

use crate::allocator::{AcVec, QdbAllocator};
use crate::kernel::simd::{dispatch, Simd, SimdTask, Tier};
use crate::parquet::error::{fmt_err, ParquetError, ParquetErrorExt, ParquetResult};
use crate::parquet::io::FromRawFdI32Ext;
use crate::parquet_write::file::{compression_from_i64, version_from_i32, ParquetWriter};
use crate::parquet_write::schema::{
    build_column_infos_from_partition, to_compressions, to_encodings, to_parquet_schema, Column,
    ParquetEncodingConfig, Partition,
};
use crate::parquet_write::varchar::{
    HEADER_FLAGS_WIDTH, HEADER_FLAG_ASCII, HEADER_FLAG_INLINED, HEADER_FLAG_NULL,
    LENGTH_LIMIT_BYTES, VARCHAR_MAX_BYTES_FULLY_INLINED, VARCHAR_MAX_COLUMN_SIZE,
};
use crate::POOL;

// PartitionBy constants (mirrored from io.questdb.cairo.PartitionBy).
pub const PARTITION_BY_DAY: i32 = 0;
pub const PARTITION_BY_MONTH: i32 = 1;
pub const PARTITION_BY_YEAR: i32 = 2;
pub const PARTITION_BY_NONE: i32 = 3;
pub const PARTITION_BY_HOUR: i32 = 4;
pub const PARTITION_BY_WEEK: i32 = 5;
pub const PARTITION_BY_MINUTE_5: i32 = 7;
pub const PARTITION_BY_MINUTE_10: i32 = 8;
pub const PARTITION_BY_MINUTE_15: i32 = 9;
pub const PARTITION_BY_MINUTE_20: i32 = 10;
pub const PARTITION_BY_MINUTE_30: i32 = 11;

// ColumnView layout constants (mirrored from io.questdb.griffin.batch.ColumnView).
pub const LAYOUT_ABSENT: i32 = 0;
pub const LAYOUT_BINARY: i32 = 2;
pub const LAYOUT_FIXED: i32 = 3;
pub const LAYOUT_STRING: i32 = 4;
pub const LAYOUT_VARCHAR: i32 = 5;
pub const LAYOUT_VARCHAR_SLICE: i32 = 6;
pub const LAYOUT_DICT: i32 = 9;

// Timestamp unit scaling modes when source timestamp precision differs from target.
pub const TS_SCALE_IDENTITY: i32 = 0;
pub const TS_SCALE_MICRO_TO_NANO: i32 = 1;
pub const TS_SCALE_NANO_TO_MICRO: i32 = 2;

// Return codes for append_batch.
pub const APPEND_OK: i32 = 0;
pub const APPEND_OVERLAP: i32 = 1;
pub const APPEND_INVALID_TS: i32 = 2;
pub const APPEND_UNSUPPORTED_LAYOUT: i32 = 3;

const MINUTE_MICROS: u64 = 60_000_000;
const HOUR_MICROS: u64 = 3_600_000_000;
const DAY_MICROS: u64 = 86_400_000_000;
const WEEK_MICROS: u64 = 7 * DAY_MICROS;
const WEEK_OFFSET_MICROS: u64 = 3 * DAY_MICROS;

const MINUTE_NANOS: u64 = 60_000_000_000;
const HOUR_NANOS: u64 = 3_600_000_000_000;
const DAY_NANOS: u64 = 86_400_000_000_000;
const WEEK_NANOS: u64 = 7 * DAY_NANOS;
const WEEK_OFFSET_NANOS: u64 = 3 * DAY_NANOS;

/// Micros.YEAR_10000 - 1 (inclusive upper bound for valid designated microsecond timestamps).
pub const MAX_VALID_TS_MICROS: i64 = 253_402_300_799_999_999;
/// CommonUtils.MAX_TIMESTAMP (inclusive upper bound for valid designated nanosecond timestamps).
pub const MAX_VALID_TS_NANOS: i64 = i64::MAX;

const VARCHAR_AUX_ENTRY_BYTES: usize = 16;
const VARCHAR_INLINED_PREFIX_BYTES: usize = 6;
const RADIX_SMALL_THRESHOLD: usize = 128;

// Exact 96-byte descriptor written by Java `ColumnView.describe(address, type)`.
#[repr(C)]
#[derive(Clone, Copy, Debug)]
pub struct ColumnDesc {
    pub layout: i32,
    pub col_type: i32,
    pub data_ptr: u64,
    pub data_size: u64,
    pub aux_ptr: u64,
    pub aux_size: u64,
    pub index_ptr: u64,
    pub identity_start: i32,
    pub identity_step: i32,
    pub errors_ptr: u64,
    pub error_count: i64,
    pub symbols_or_dict: u64,
    pub slice_pages: u64,
    pub slice_pages_count: u64,
}

const _: () = assert!(std::mem::size_of::<ColumnDesc>() == 96);
const _: () = assert!(
    std::mem::size_of::<ColumnDesc>()
        == std::mem::size_of::<crate::kernel::expr::input::ColumnDesc>()
);

/// Column schema entry for `DirectParquetSink`.
#[derive(Clone, Debug)]
pub struct ColSpec {
    pub name: String,
    pub col_id: i32,
    pub col_type: ColumnType,
    pub parquet_encoding_config: i32,
    pub is_bloom_filter: bool,
    pub is_designated_timestamp: bool,
    pub fixed_size: usize,
}

/// Fixed-grid floor division parameters for SIMD bucketing.
#[derive(Clone, Copy, Debug)]
struct FixedGridDiv {
    unit: u64,
    offset: u64,
    tz: u32,
    magic_lo: u64,
    magic_hi: u64,
    post_shift: u32,
}

impl FixedGridDiv {
    fn for_partition_by(partition_by: i32, is_nano: bool) -> Option<Self> {
        let (unit, offset) = if is_nano {
            match partition_by {
                PARTITION_BY_MINUTE_5 => (5 * MINUTE_NANOS, 0),
                PARTITION_BY_MINUTE_10 => (10 * MINUTE_NANOS, 0),
                PARTITION_BY_MINUTE_15 => (15 * MINUTE_NANOS, 0),
                PARTITION_BY_MINUTE_20 => (20 * MINUTE_NANOS, 0),
                PARTITION_BY_MINUTE_30 => (30 * MINUTE_NANOS, 0),
                PARTITION_BY_HOUR => (HOUR_NANOS, 0),
                PARTITION_BY_DAY => (DAY_NANOS, 0),
                PARTITION_BY_WEEK => (WEEK_NANOS, WEEK_OFFSET_NANOS),
                _ => return None,
            }
        } else {
            match partition_by {
                PARTITION_BY_MINUTE_5 => (5 * MINUTE_MICROS, 0),
                PARTITION_BY_MINUTE_10 => (10 * MINUTE_MICROS, 0),
                PARTITION_BY_MINUTE_15 => (15 * MINUTE_MICROS, 0),
                PARTITION_BY_MINUTE_20 => (20 * MINUTE_MICROS, 0),
                PARTITION_BY_MINUTE_30 => (30 * MINUTE_MICROS, 0),
                PARTITION_BY_HOUR => (HOUR_MICROS, 0),
                PARTITION_BY_DAY => (DAY_MICROS, 0),
                PARTITION_BY_WEEK => (WEEK_MICROS, WEEK_OFFSET_MICROS),
                _ => return None,
            }
        };
        let tz = unit.trailing_zeros();
        let d_odd = unit >> tz;
        debug_assert!(d_odd >= 3 && !d_odd.is_power_of_two());
        let post_shift = d_odd.ilog2();
        let magic = ((1u128 << (64 + post_shift)) / (d_odd as u128)) + 1;
        debug_assert!(magic < (1u128 << 64));
        let magic_u64 = magic as u64;
        Some(Self {
            unit,
            offset,
            tz,
            magic_lo: magic_u64 & 0xFFFF_FFFF,
            magic_hi: magic_u64 >> 32,
            post_shift,
        })
    }

    #[inline(always)]
    fn floor_scalar(self, ts: i64) -> i64 {
        let shifted = ((ts as u64).wrapping_add(self.offset)) >> self.tz;
        let d_odd = self.unit >> self.tz;
        let q = shifted / d_odd;
        (q.wrapping_mul(self.unit)).wrapping_sub(self.offset) as i64
    }
}

/// Howard Hinnant's branchless Gregorian calendar conversion: civil `(year, month, day)` -> days since 1970-01-01.
#[inline(always)]
fn days_from_civil(year: i64, month: i64, day: i64) -> i64 {
    let y = if month <= 2 { year - 1 } else { year };
    let era = y.div_euclid(400);
    let yoe = y - era * 400;
    let mp = if month > 2 { month - 3 } else { month + 9 };
    let doy = (153 * mp + 2) / 5 + day - 1;
    let doe = yoe * 365 + yoe / 4 - yoe / 100 + doy;
    era * 146_097 + doe - 719_468
}

/// Branchless civil `(year, month)` from non-negative days since 1970-01-01.
#[inline(always)]
fn civil_ym_from_days(days: i64) -> (i64, i64) {
    let z = days + 719_468;
    let era = z.div_euclid(146_097);
    let doe = z - era * 146_097;
    let yoe = (doe - doe / 1460 + doe / 36_524 - doe / 146_096) / 365;
    let y = yoe + era * 400;
    let doy = doe - (365 * yoe + yoe / 4 - yoe / 100);
    let mp = (5 * doy + 2) / 153;
    let m = if mp < 10 { mp + 3 } else { mp - 9 };
    let year = y + i64::from(m <= 2);
    (year, m)
}

/// Returns `(partition_lo, partition_hi_exclusive)` for `MONTH` or `YEAR` partitioning.
#[inline(always)]
fn calendar_partition_bounds(ts: i64, partition_by: i32, is_nano: bool) -> (i64, i64) {
    debug_assert!(ts >= 0, "calendar_partition_bounds requires ts >= 0");
    let day_units = if is_nano {
        DAY_NANOS as i64
    } else {
        DAY_MICROS as i64
    };
    let days = ts / day_units;
    let (year, month) = civil_ym_from_days(days);
    if partition_by == PARTITION_BY_MONTH {
        let lo_days = days_from_civil(year, month, 1);
        let (next_y, next_m) = if month == 12 {
            (year + 1, 1)
        } else {
            (year, month + 1)
        };
        let hi_days = days_from_civil(next_y, next_m, 1);
        let lo = lo_days.saturating_mul(day_units);
        let hi = hi_days.checked_mul(day_units).unwrap_or(i64::MAX);
        (lo, hi)
    } else {
        let lo_days = days_from_civil(year, 1, 1);
        let hi_days = days_from_civil(year + 1, 1, 1);
        let lo = lo_days.saturating_mul(day_units);
        let hi = hi_days.checked_mul(day_units).unwrap_or(i64::MAX);
        (lo, hi)
    }
}

/// Computes the QuestDB partition floor timestamp for a valid designated timestamp (`ts >= 0`).
#[inline(always)]
pub(crate) fn partition_floor_scalar(ts: i64, partition_by: i32, is_nano: bool) -> i64 {
    debug_assert!(ts >= 0, "partition_floor_scalar requires ts >= 0");
    if partition_by == PARTITION_BY_NONE {
        return 0;
    }
    if let Some(grid) = FixedGridDiv::for_partition_by(partition_by, is_nano) {
        return grid.floor_scalar(ts);
    }
    calendar_partition_bounds(ts, partition_by, is_nano).0
}

// ---------------------------------------------------------------------------
// SIMD Tasks (dispatched via crate::kernel::simd for AVX-512 / AVX2 / NEON)
// ---------------------------------------------------------------------------

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct TsScanResult {
    pub min: i64,
    pub max: i64,
    pub is_non_decreasing: bool,
    pub is_valid: bool,
}

struct ScanTimestampsTask<'a> {
    values: &'a [i64],
    max_valid_ts: i64,
}

impl SimdTask for ScanTimestampsTask<'_> {
    type Output = TsScanResult;

    #[inline(always)]
    fn run<S: Simd>(self, _simd: S) -> TsScanResult {
        let values = self.values;
        let max_valid_ts = self.max_valid_ts;
        if values.is_empty() {
            return TsScanResult {
                min: i64::MAX,
                max: i64::MIN,
                is_non_decreasing: true,
                is_valid: true,
            };
        }

        let first = values[0];
        let mut min_v = i64x8::splat(first);
        let mut max_v = i64x8::splat(first);
        let zero_v = i64x8::splat(0);
        let max_valid_v = i64x8::splat(max_valid_ts);
        let mut any_invalid = false;
        let mut any_decreasing = false;

        let mut prev_tail = first;
        let mut i = 0usize;
        let n = values.len();
        while i + 8 <= n {
            // SAFETY: i + 8 <= n.
            let chunk: [i64; 8] =
                unsafe { ptr::read_unaligned(values.as_ptr().add(i) as *const [i64; 8]) };
            let cur = i64x8::from_array(chunk);
            let prev = i64x8::from_array([
                prev_tail, chunk[0], chunk[1], chunk[2], chunk[3], chunk[4], chunk[5], chunk[6],
            ]);
            min_v = min_v.simd_min(cur);
            max_v = max_v.simd_max(cur);
            let bad = cur.simd_lt(zero_v) | cur.simd_gt(max_valid_v);
            any_invalid |= bad.any();
            let dec = cur.simd_lt(prev);
            any_decreasing |= dec.any();
            prev_tail = chunk[7];
            i += 8;
        }

        let mut min_val = min_v.reduce_min();
        let mut max_val = max_v.reduce_max();
        while i < n {
            let v = values[i];
            if v < 0 || v > max_valid_ts {
                any_invalid = true;
            }
            if v < prev_tail {
                any_decreasing = true;
            }
            if v < min_val {
                min_val = v;
            }
            if v > max_val {
                max_val = v;
            }
            prev_tail = v;
            i += 1;
        }

        TsScanResult {
            min: min_val,
            max: max_val,
            is_non_decreasing: !any_decreasing,
            is_valid: !any_invalid,
        }
    }
}

/// Validates timestamps and computes `(min, max, is_non_decreasing, is_valid)` in one SIMD pass.
pub fn scan_timestamps_simd(values: &[i64], max_valid_ts: i64) -> TsScanResult {
    dispatch(Tier::detect(), ScanTimestampsTask { values, max_valid_ts })
}

struct CheckNonDecreasingTask<'a> {
    values: &'a [i64],
}

impl SimdTask for CheckNonDecreasingTask<'_> {
    type Output = bool;

    #[inline(always)]
    fn run<S: Simd>(self, simd: S) -> bool {
        let mut prev = None;
        let mut has_seen_sentinel = false;
        simd.is_non_decreasing_i64(self.values, i64::MIN, &mut prev, &mut has_seen_sentinel)
    }
}

/// Checks whether a slice of designated timestamps is non-decreasing using `kernel::simd::Simd`.
pub fn is_non_decreasing_ts_simd(values: &[i64]) -> bool {
    dispatch(Tier::detect(), CheckNonDecreasingTask { values })
}

#[inline(always)]
fn mul_hi_u64x8(a: u64x8, b_lo: u64x8, b_hi: u64x8) -> u64x8 {
    let mask32 = u64x8::splat(0xFFFF_FFFF);
    let shift32 = u64x8::splat(32);
    let a_lo = a & mask32;
    let a_hi = a >> shift32;
    let ll = a_lo * b_lo;
    let lh = a_lo * b_hi;
    let hl = a_hi * b_lo;
    let hh = a_hi * b_hi;
    let mid = (ll >> shift32) + (lh & mask32) + (hl & mask32);
    hh + (lh >> shift32) + (hl >> shift32) + (mid >> shift32)
}

struct BucketFixedGridTask<'a> {
    timestamps: &'a [i64],
    out: &'a mut [i64],
    grid: FixedGridDiv,
}

impl SimdTask for BucketFixedGridTask<'_> {
    type Output = ();

    #[inline(always)]
    fn run<S: Simd>(self, _simd: S) {
        let ts = self.timestamps;
        let out = self.out;
        let n = ts.len().min(out.len());
        let g = self.grid;

        let offset_v = u64x8::splat(g.offset);
        let tz_v = u64x8::splat(g.tz as u64);
        let m_lo = u64x8::splat(g.magic_lo);
        let m_hi = u64x8::splat(g.magic_hi);
        let post_shift_v = u64x8::splat(g.post_shift as u64);
        let unit_v = u64x8::splat(g.unit);

        let mut i = 0usize;
        while i + 8 <= n {
            // SAFETY: i + 8 <= n for both slices.
            let raw: [u64; 8] =
                unsafe { ptr::read_unaligned(ts.as_ptr().add(i) as *const [u64; 8]) };
            let x = (u64x8::from_array(raw) + offset_v) >> tz_v;
            let q = mul_hi_u64x8(x, m_lo, m_hi) >> post_shift_v;
            let floored = (q * unit_v) - offset_v;
            // SAFETY: i + 8 <= n.
            unsafe {
                ptr::write_unaligned(out.as_mut_ptr().add(i) as *mut [u64; 8], floored.to_array());
            }
            i += 8;
        }
        while i < n {
            let x = ((ts[i] as u64).wrapping_add(g.offset)) >> g.tz;
            let q = (((x as u128) * (((g.magic_hi << 32) | g.magic_lo) as u128))
                >> (64 + g.post_shift)) as u64;
            out[i] = (q.wrapping_mul(g.unit)).wrapping_sub(g.offset) as i64;
            i += 1;
        }
    }
}

/// Vectorized fixed-grid floor division for DAY/HOUR/WEEK/MINUTE_* partition bucketing.
fn bucket_timestamps_simd(timestamps: &[i64], out: &mut [i64], partition_by: i32, is_nano: bool) {
    if partition_by == PARTITION_BY_NONE {
        out.fill(0);
        return;
    }
    if let Some(grid) = FixedGridDiv::for_partition_by(partition_by, is_nano) {
        dispatch(
            Tier::detect(),
            BucketFixedGridTask { timestamps, out, grid },
        );
        return;
    }
    // Calendar partitions (MONTH / YEAR): cache current [lo, hi) interval so consecutive rows
    // within the same month/year execute only 2 integer comparisons.
    let mut cached_lo = i64::MAX;
    let mut cached_hi = i64::MIN;
    for (dst, &ts) in out.iter_mut().zip(timestamps.iter()) {
        if ts >= cached_lo && ts < cached_hi {
            *dst = cached_lo;
        } else {
            let (lo, hi) = calendar_partition_bounds(ts, partition_by, is_nano);
            cached_lo = lo;
            cached_hi = hi;
            *dst = lo;
        }
    }
}

struct ShiftVarcharAuxTask<'a> {
    src: &'a [u8],
    dst: &'a mut [u8],
    shift_shifted16: u64,
}

impl SimdTask for ShiftVarcharAuxTask<'_> {
    type Output = ();

    #[inline(always)]
    fn run<S: Simd>(self, _simd: S) {
        let count = self.src.len().min(self.dst.len()) / VARCHAR_AUX_ENTRY_BYTES;
        let delta_v = u64x8::splat(self.shift_shifted16);
        let src_ptr = self.src.as_ptr();
        let dst_ptr = self.dst.as_mut_ptr();

        let mut i = 0usize;
        while i + 8 <= count {
            let mut hi = [0u64; 8];
            for (k, hi_slot) in hi.iter_mut().enumerate() {
                let off = (i + k) * 16;
                // SAFETY: (i + k + 1) * 16 <= count * 16 <= src.len(), dst.len().
                unsafe {
                    let lo = ptr::read_unaligned(src_ptr.add(off) as *const u64);
                    ptr::write_unaligned(dst_ptr.add(off) as *mut u64, lo);
                    *hi_slot = ptr::read_unaligned(src_ptr.add(off + 8) as *const u64);
                }
            }
            let shifted = (u64x8::from_array(hi) + delta_v).to_array();
            for (k, &shifted_val) in shifted.iter().enumerate() {
                let off = (i + k) * 16 + 8;
                // SAFETY: off + 8 <= dst.len().
                unsafe {
                    ptr::write_unaligned(dst_ptr.add(off) as *mut u64, shifted_val);
                }
            }
            i += 8;
        }
        while i < count {
            let off = i * 16;
            // SAFETY: off + 16 <= src.len(), dst.len().
            unsafe {
                let lo = ptr::read_unaligned(src_ptr.add(off) as *const u64);
                let hi = ptr::read_unaligned(src_ptr.add(off + 8) as *const u64);
                ptr::write_unaligned(dst_ptr.add(off) as *mut u64, lo);
                ptr::write_unaligned(
                    dst_ptr.add(off + 8) as *mut u64,
                    hi.wrapping_add(self.shift_shifted16),
                );
            }
            i += 1;
        }
    }
}

fn shift_copy_varchar_aux(src: &[u8], dst: &mut [u8], delta: i64) {
    if delta == 0 {
        dst.copy_from_slice(src);
        return;
    }
    let shift_shifted16 = (delta as u64) << 16;
    dispatch(
        Tier::detect(),
        ShiftVarcharAuxTask { src, dst, shift_shifted16 },
    );
}

struct ShiftI64AuxTask<'a> {
    src: &'a [i64],
    dst: &'a mut [i64],
    delta: i64,
}

impl SimdTask for ShiftI64AuxTask<'_> {
    type Output = ();

    #[inline(always)]
    fn run<S: Simd>(self, _simd: S) {
        let n = self.src.len().min(self.dst.len());
        let delta_v = i64x8::splat(self.delta);
        let mut i = 0usize;
        while i + 8 <= n {
            // SAFETY: i + 8 <= n.
            let chunk: [i64; 8] =
                unsafe { ptr::read_unaligned(self.src.as_ptr().add(i) as *const [i64; 8]) };
            let out = (i64x8::from_array(chunk) + delta_v).to_array();
            // SAFETY: i + 8 <= n.
            unsafe {
                ptr::write_unaligned(self.dst.as_mut_ptr().add(i) as *mut [i64; 8], out);
            }
            i += 8;
        }
        while i < n {
            self.dst[i] = self.src[i].wrapping_add(self.delta);
            i += 1;
        }
    }
}

fn shift_copy_i64_aux(src: &[i64], dst: &mut [i64], delta: i64) {
    if delta == 0 {
        dst.copy_from_slice(src);
        return;
    }
    dispatch(Tier::detect(), ShiftI64AuxTask { src, dst, delta });
}

struct ScaleTsMicroToNanoTask<'a> {
    src: &'a [i64],
    dst: &'a mut [i64],
}

impl SimdTask for ScaleTsMicroToNanoTask<'_> {
    type Output = ();

    #[inline(always)]
    fn run<S: Simd>(self, _simd: S) {
        let n = self.src.len().min(self.dst.len());
        let scale = i64x8::splat(1_000);
        let max_safe = i64x8::splat(i64::MAX / 1_000);
        let zero = i64x8::splat(0);
        let invalid = i64x8::splat(-1);
        let mut i = 0usize;
        while i + 8 <= n {
            // SAFETY: i + 8 <= n.
            let chunk: [i64; 8] =
                unsafe { ptr::read_unaligned(self.src.as_ptr().add(i) as *const [i64; 8]) };
            let v = i64x8::from_array(chunk);
            let bad = v.simd_lt(zero) | v.simd_gt(max_safe);
            let scaled = bad.select(invalid, v * scale);
            // SAFETY: i + 8 <= n.
            unsafe {
                ptr::write_unaligned(
                    self.dst.as_mut_ptr().add(i) as *mut [i64; 8],
                    scaled.to_array(),
                );
            }
            i += 8;
        }
        while i < n {
            let v = self.src[i];
            self.dst[i] = if !(0..=i64::MAX / 1_000).contains(&v) {
                -1
            } else {
                v * 1_000
            };
            i += 1;
        }
    }
}

struct ScaleTsNanoToMicroTask<'a> {
    src: &'a [i64],
    dst: &'a mut [i64],
}

impl SimdTask for ScaleTsNanoToMicroTask<'_> {
    type Output = ();

    #[inline(always)]
    fn run<S: Simd>(self, _simd: S) {
        // Exact unsigned division by 1000 = 8 * 125 for non-negative timestamps.
        // 125 = 2^6 + 61 -> s = 6, m = floor(2^70 / 125) + 1 = 9_444_732_965_739_290_428.
        const MAGIC: u64 = 9_444_732_965_739_290_428;
        let n = self.src.len().min(self.dst.len());
        let zero = i64x8::splat(0);
        let invalid = i64x8::splat(-1);
        let m_lo = u64x8::splat(MAGIC & 0xFFFF_FFFF);
        let m_hi = u64x8::splat(MAGIC >> 32);
        let shift3 = u64x8::splat(3);
        let shift6 = u64x8::splat(6);
        let mut i = 0usize;
        while i + 8 <= n {
            // SAFETY: i + 8 <= n.
            let chunk: [i64; 8] =
                unsafe { ptr::read_unaligned(self.src.as_ptr().add(i) as *const [i64; 8]) };
            let v = i64x8::from_array(chunk);
            let bad = v.simd_lt(zero);
            let u: [u64; 8] = [
                chunk[0] as u64,
                chunk[1] as u64,
                chunk[2] as u64,
                chunk[3] as u64,
                chunk[4] as u64,
                chunk[5] as u64,
                chunk[6] as u64,
                chunk[7] as u64,
            ];
            let q = mul_hi_u64x8(u64x8::from_array(u) >> shift3, m_lo, m_hi) >> shift6;
            let qa = q.to_array();
            let q_i64 = i64x8::from_array([
                qa[0] as i64,
                qa[1] as i64,
                qa[2] as i64,
                qa[3] as i64,
                qa[4] as i64,
                qa[5] as i64,
                qa[6] as i64,
                qa[7] as i64,
            ]);
            let res = bad.select(invalid, q_i64);
            // SAFETY: i + 8 <= n.
            unsafe {
                ptr::write_unaligned(
                    self.dst.as_mut_ptr().add(i) as *mut [i64; 8],
                    res.to_array(),
                );
            }
            i += 8;
        }
        while i < n {
            let v = self.src[i];
            self.dst[i] = if v < 0 { -1 } else { v / 1_000 };
            i += 1;
        }
    }
}

// ---------------------------------------------------------------------------
// AcVec checked allocation helpers
// ---------------------------------------------------------------------------

#[inline]
fn oom_err() -> ParquetError {
    ParquetError::from(AllocError)
}

#[inline]
fn vec_reserve<T>(vec: &mut AcVec<T>, additional: usize) -> ParquetResult<()> {
    vec.reserve(additional).map_err(|_| oom_err())
}

#[inline]
fn vec_extend_slice<T: Copy + alloc_checked::claim::Claim>(
    vec: &mut AcVec<T>,
    src: &[T],
) -> ParquetResult<()> {
    vec.reserve(src.len()).map_err(|_| oom_err())?;
    vec.extend_from_slice(src).map_err(|_| oom_err())
}

#[inline]
fn vec_push<T>(vec: &mut AcVec<T>, val: T) -> ParquetResult<()> {
    vec.push(val).map_err(|_| oom_err())
}

// ---------------------------------------------------------------------------
// Column buffers & null patterns
// ---------------------------------------------------------------------------

/// Writes QuestDB's canonical null sentinel bytes for a fixed-size column type.
fn fill_fixed_null_bytes(col_type: ColumnType, elem_size: usize, out: &mut [u8; 32]) {
    out.fill(0);
    match col_type.tag() {
        ColumnTypeTag::Boolean
        | ColumnTypeTag::Byte
        | ColumnTypeTag::Short
        | ColumnTypeTag::Char => {}
        ColumnTypeTag::Int => out[0..4].copy_from_slice(&nulls::INT.to_le_bytes()),
        ColumnTypeTag::Long | ColumnTypeTag::Date | ColumnTypeTag::Timestamp => {
            out[0..8].copy_from_slice(&nulls::LONG.to_le_bytes());
        }
        ColumnTypeTag::Float => out[0..4].copy_from_slice(&f32::NAN.to_bits().to_le_bytes()),
        ColumnTypeTag::Double => out[0..8].copy_from_slice(&f64::NAN.to_bits().to_le_bytes()),
        ColumnTypeTag::Symbol => out[0..4].copy_from_slice(&nulls::SYMBOL.to_le_bytes()),
        ColumnTypeTag::IPv4 => {} // IPv4 NULL is 0
        ColumnTypeTag::GeoByte => out[0] = (-1i8) as u8,
        ColumnTypeTag::GeoShort => out[0..2].copy_from_slice(&(-1i16).to_le_bytes()),
        ColumnTypeTag::GeoInt => out[0..4].copy_from_slice(&(-1i32).to_le_bytes()),
        ColumnTypeTag::GeoLong => out[0..8].copy_from_slice(&(-1i64).to_le_bytes()),
        ColumnTypeTag::Uuid | ColumnTypeTag::Long128 => {
            out[0..8].copy_from_slice(&i64::MIN.to_le_bytes());
            out[8..16].copy_from_slice(&i64::MIN.to_le_bytes());
        }
        ColumnTypeTag::Long256 => {
            for k in 0..4 {
                out[k * 8..(k + 1) * 8].copy_from_slice(&i64::MIN.to_le_bytes());
            }
        }
        ColumnTypeTag::Decimal8 => out[0] = nulls::DECIMAL8 as u8,
        ColumnTypeTag::Decimal16 => out[0..2].copy_from_slice(&nulls::DECIMAL16.to_le_bytes()),
        ColumnTypeTag::Decimal32 => out[0..4].copy_from_slice(&nulls::DECIMAL32.to_le_bytes()),
        ColumnTypeTag::Decimal64 => out[0..8].copy_from_slice(&nulls::DECIMAL64.to_le_bytes()),
        ColumnTypeTag::Decimal128 => out[0..16].copy_from_slice(&nulls::DECIMAL128.to_le_bytes()),
        ColumnTypeTag::Decimal256 => {
            out[0..16].copy_from_slice(&nulls::DECIMAL256[0].to_le_bytes());
            out[16..32].copy_from_slice(&nulls::DECIMAL256[1].to_le_bytes());
        }
        _ => {
            debug_assert!(elem_size <= 32);
        }
    }
}

enum ColBuffer {
    Timestamps(AcVec<i64>),
    Fixed {
        data: AcVec<u8>,
        elem_size: usize,
        null_bytes: [u8; 32],
    },
    Varchar {
        aux: AcVec<u8>,
        data: AcVec<u8>,
    },
    String {
        /// `(row_count + 1)` little-endian i64 offsets into `data`, starting with 0.
        aux: AcVec<i64>,
        data: AcVec<u8>,
    },
    Binary {
        /// `(row_count + 1)` little-endian i64 offsets into `data`, starting with 0.
        aux: AcVec<i64>,
        data: AcVec<u8>,
    },
}

impl ColBuffer {
    fn new(spec: &ColSpec, allocator: &QdbAllocator) -> ParquetResult<Self> {
        if spec.is_designated_timestamp {
            return Ok(ColBuffer::Timestamps(AcVec::new_in(allocator.clone())));
        }
        match spec.col_type.tag() {
            ColumnTypeTag::Varchar => Ok(ColBuffer::Varchar {
                aux: AcVec::new_in(allocator.clone()),
                data: AcVec::new_in(allocator.clone()),
            }),
            ColumnTypeTag::String => {
                let mut aux = AcVec::new_in(allocator.clone());
                vec_push(&mut aux, 0i64)?;
                Ok(ColBuffer::String { aux, data: AcVec::new_in(allocator.clone()) })
            }
            ColumnTypeTag::Binary => {
                let mut aux = AcVec::new_in(allocator.clone());
                vec_push(&mut aux, 0i64)?;
                Ok(ColBuffer::Binary { aux, data: AcVec::new_in(allocator.clone()) })
            }
            _ => {
                let mut null_bytes = [0u8; 32];
                fill_fixed_null_bytes(spec.col_type, spec.fixed_size, &mut null_bytes);
                Ok(ColBuffer::Fixed {
                    data: AcVec::new_in(allocator.clone()),
                    elem_size: spec.fixed_size,
                    null_bytes,
                })
            }
        }
    }

    fn append_nulls(&mut self, count: usize) -> ParquetResult<()> {
        match self {
            ColBuffer::Timestamps(_) => Err(fmt_err!(
                InvalidLayout,
                "designated timestamp column cannot be NULL"
            )),
            ColBuffer::Fixed { data, elem_size, null_bytes } => {
                let total = count * *elem_size;
                vec_reserve(data, total)?;
                let pat = &null_bytes[..*elem_size];
                if pat.iter().all(|&b| b == 0) {
                    let old_len = data.len();
                    data.resize(old_len + total, 0).map_err(|_| oom_err())?;
                } else {
                    for _ in 0..count {
                        data.extend_from_slice(pat).map_err(|_| oom_err())?;
                    }
                }
                Ok(())
            }
            ColBuffer::Varchar { aux, data } => {
                let data_off = data.len() as u64;
                let mut entry = [0u8; 16];
                entry[0] = HEADER_FLAG_NULL;
                entry[10..16].copy_from_slice(&data_off.to_le_bytes()[0..6]);
                vec_reserve(aux, count * 16)?;
                for _ in 0..count {
                    aux.extend_from_slice(&entry).map_err(|_| oom_err())?;
                }
                Ok(())
            }
            ColBuffer::String { aux, data } => {
                vec_reserve(aux, count)?;
                vec_reserve(data, count * 4)?;
                let null_len = (-1i32).to_le_bytes();
                for _ in 0..count {
                    data.extend_from_slice(&null_len).map_err(|_| oom_err())?;
                    aux.push(data.len() as i64).map_err(|_| oom_err())?;
                }
                Ok(())
            }
            ColBuffer::Binary { aux, data } => {
                vec_reserve(aux, count)?;
                vec_reserve(data, count * 8)?;
                let null_len = (-1i64).to_le_bytes();
                for _ in 0..count {
                    data.extend_from_slice(&null_len).map_err(|_| oom_err())?;
                    aux.push(data.len() as i64).map_err(|_| oom_err())?;
                }
                Ok(())
            }
        }
    }
}

/// Appends one UTF-8 value (or NULL) into native QuestDB VARCHAR `aux` + `data` buffers.
#[inline(always)]
fn append_varchar_value(
    aux: &mut AcVec<u8>,
    data: &mut AcVec<u8>,
    bytes: Option<&[u8]>,
    is_ascii: bool,
) -> ParquetResult<()> {
    let mut entry = [0u8; 16];
    let offset = data.len() as u64;
    match bytes {
        None => {
            entry[0] = HEADER_FLAG_NULL;
            entry[10..16].copy_from_slice(&offset.to_le_bytes()[0..6]);
        }
        Some(slice) => {
            let len = slice.len();
            if len <= VARCHAR_MAX_BYTES_FULLY_INLINED {
                let mut flags = HEADER_FLAG_INLINED;
                if is_ascii || len == 0 {
                    flags |= HEADER_FLAG_ASCII;
                }
                entry[0] = ((len as u8) << HEADER_FLAGS_WIDTH) | flags;
                entry[1..1 + len].copy_from_slice(slice);
                entry[10..16].copy_from_slice(&offset.to_le_bytes()[0..6]);
            } else {
                if len >= LENGTH_LIMIT_BYTES {
                    return Err(fmt_err!(
                        InvalidLayout,
                        "varchar value exceeds maximum length: {} >= {}",
                        len,
                        LENGTH_LIMIT_BYTES
                    ));
                }
                if (offset as usize) + len >= VARCHAR_MAX_COLUMN_SIZE {
                    return Err(fmt_err!(
                        InvalidLayout,
                        "varchar column data size exceeds 48-bit limit"
                    ));
                }
                vec_extend_slice(data, slice)?;
                let mut flags = 0u32;
                if is_ascii {
                    flags |= HEADER_FLAG_ASCII as u32;
                }
                let header = ((len as u32) << HEADER_FLAGS_WIDTH) | flags;
                entry[0..4].copy_from_slice(&header.to_le_bytes());
                entry[4..4 + VARCHAR_INLINED_PREFIX_BYTES]
                    .copy_from_slice(&slice[..VARCHAR_INLINED_PREFIX_BYTES]);
                entry[10..16].copy_from_slice(&offset.to_le_bytes()[0..6]);
            }
        }
    }
    vec_extend_slice(aux, &entry)
}

/// Reads a single row's physical index from a `ColumnDesc`.
#[inline(always)]
unsafe fn mapped_row(desc: &ColumnDesc, row: usize) -> usize {
    if desc.index_ptr == 0 {
        (desc.identity_start as isize + (desc.identity_step as isize) * (row as isize)) as usize
    } else {
        *(desc.index_ptr as *const i32).add(row) as usize
    }
}

/// Reads a single VARCHAR value from `LAYOUT_VARCHAR`, `LAYOUT_VARCHAR_SLICE`, or `LAYOUT_DICT`.
#[inline(always)]
unsafe fn read_varchar_cell(
    desc: &ColumnDesc,
    phys_row: usize,
) -> ParquetResult<(Option<&'static [u8]>, bool)> {
    match desc.layout {
        LAYOUT_VARCHAR => {
            if desc.aux_ptr == 0 {
                return Err(fmt_err!(
                    InvalidLayout,
                    "null aux pointer for LAYOUT_VARCHAR"
                ));
            }
            let entry_ptr = (desc.aux_ptr as *const u8).add(phys_row * 16);
            let raw = ptr::read_unaligned(entry_ptr as *const u32);
            if (raw & (HEADER_FLAG_NULL as u32)) != 0 {
                return Ok((None, true));
            }
            let is_ascii = (raw & (HEADER_FLAG_ASCII as u32)) != 0;
            if (raw & (HEADER_FLAG_INLINED as u32)) != 0 {
                let len = ((raw >> HEADER_FLAGS_WIDTH) & 0x0F) as usize;
                let bytes = slice::from_raw_parts(entry_ptr.add(1), len);
                Ok((Some(bytes), is_ascii))
            } else {
                if desc.data_ptr == 0 {
                    return Err(fmt_err!(
                        InvalidLayout,
                        "null data pointer for non-inlined LAYOUT_VARCHAR cell"
                    ));
                }
                let len = ((raw >> HEADER_FLAGS_WIDTH) & 0x0FFF_FFFF) as usize;
                let hi = ptr::read_unaligned(entry_ptr.add(8) as *const u64);
                let data_off = (hi >> 16) as usize;
                let bytes = slice::from_raw_parts((desc.data_ptr as *const u8).add(data_off), len);
                Ok((Some(bytes), is_ascii))
            }
        }
        LAYOUT_VARCHAR_SLICE => {
            if desc.aux_ptr == 0 {
                return Err(fmt_err!(
                    InvalidLayout,
                    "null aux pointer for LAYOUT_VARCHAR_SLICE"
                ));
            }
            let entry_ptr = (desc.aux_ptr as *const u8).add(phys_row * 16);
            let header = ptr::read_unaligned(entry_ptr as *const u32);
            if (header & (HEADER_FLAG_NULL as u32)) != 0 {
                return Ok((None, true));
            }
            let len = (header >> HEADER_FLAGS_WIDTH) as usize;
            let is_ascii = (header & (HEADER_FLAG_ASCII as u32)) != 0;
            if len == 0 {
                return Ok((Some(&[]), true));
            }
            let ptr_val = ptr::read_unaligned(entry_ptr.add(8) as *const u64);
            if ptr_val == 0 {
                return Err(fmt_err!(
                    InvalidLayout,
                    "null slice pointer for non-empty LAYOUT_VARCHAR_SLICE"
                ));
            }
            Ok((
                Some(slice::from_raw_parts(ptr_val as *const u8, len)),
                is_ascii,
            ))
        }
        LAYOUT_DICT => {
            if desc.data_ptr == 0 || desc.aux_ptr == 0 {
                return Err(fmt_err!(
                    InvalidLayout,
                    "null data or aux pointer for LAYOUT_DICT"
                ));
            }
            let code = *(desc.data_ptr as *const i32).add(phys_row);
            if code < 0 {
                return Ok((None, true));
            }
            let entry_ptr = (desc.aux_ptr as *const u8).add((code as usize) * 16);
            let header = ptr::read_unaligned(entry_ptr as *const u32);
            if (header & (HEADER_FLAG_NULL as u32)) != 0 {
                return Ok((None, true));
            }
            let len = (header >> HEADER_FLAGS_WIDTH) as usize;
            let is_ascii = (header & (HEADER_FLAG_ASCII as u32)) != 0;
            if len == 0 {
                return Ok((Some(&[]), true));
            }
            let ptr_val = ptr::read_unaligned(entry_ptr.add(8) as *const u64);
            if ptr_val == 0 {
                return Err(fmt_err!(
                    InvalidLayout,
                    "null slice pointer for non-empty LAYOUT_DICT entry"
                ));
            }
            Ok((
                Some(slice::from_raw_parts(ptr_val as *const u8, len)),
                is_ascii,
            ))
        }
        other => Err(fmt_err!(
            InvalidLayout,
            "unsupported varchar layout {}",
            other
        )),
    }
}

/// Appends rows `[lo..hi)` of `desc` into `buf` (contiguous range fast path!).
fn append_col_range(
    buf: &mut ColBuffer,
    desc: &ColumnDesc,
    lo: usize,
    hi: usize,
) -> ParquetResult<()> {
    let count = hi - lo;
    if count == 0 {
        return Ok(());
    }
    if desc.layout == LAYOUT_ABSENT {
        return buf.append_nulls(count);
    }

    let is_identity_fwd = desc.index_ptr == 0 && desc.identity_step == 1;
    let is_constant = desc.index_ptr == 0 && desc.identity_step == 0;

    match buf {
        ColBuffer::Timestamps(_) => {
            unreachable!("designated timestamp column is appended via timestamp fast path")
        }
        ColBuffer::Fixed { data, elem_size, .. } => {
            let es = *elem_size;
            let total_bytes = count * es;
            vec_reserve(data, total_bytes)?;
            if is_identity_fwd {
                let start_row = (desc.identity_start as usize) + lo;
                // SAFETY: caller guarantees valid data_ptr for mapped rows.
                let src = unsafe {
                    slice::from_raw_parts(
                        (desc.data_ptr as *const u8).add(start_row * es),
                        total_bytes,
                    )
                };
                data.extend_from_slice(src).map_err(|_| oom_err())?;
                return Ok(());
            }
            if is_constant {
                let phys = desc.identity_start as usize;
                // SAFETY: caller guarantees valid data_ptr for constant row.
                let elem = unsafe {
                    slice::from_raw_parts((desc.data_ptr as *const u8).add(phys * es), es)
                };
                for _ in 0..count {
                    data.extend_from_slice(elem).map_err(|_| oom_err())?;
                }
                return Ok(());
            }
            // Reverse or indexed gather
            let old_len = data.len();
            let dst_start = data.as_mut_ptr();
            // SAFETY: reserved total_bytes above.
            unsafe {
                let mut dst = dst_start.add(old_len);
                let src_base = desc.data_ptr as *const u8;
                match es {
                    1 => {
                        for r in lo..hi {
                            *dst = *src_base.add(mapped_row(desc, r));
                            dst = dst.add(1);
                        }
                    }
                    2 => {
                        for r in lo..hi {
                            ptr::copy_nonoverlapping(src_base.add(mapped_row(desc, r) * 2), dst, 2);
                            dst = dst.add(2);
                        }
                    }
                    4 => {
                        for r in lo..hi {
                            let v = ptr::read_unaligned(
                                src_base.add(mapped_row(desc, r) * 4) as *const u32
                            );
                            ptr::write_unaligned(dst as *mut u32, v);
                            dst = dst.add(4);
                        }
                    }
                    8 => {
                        for r in lo..hi {
                            let v = ptr::read_unaligned(
                                src_base.add(mapped_row(desc, r) * 8) as *const u64
                            );
                            ptr::write_unaligned(dst as *mut u64, v);
                            dst = dst.add(8);
                        }
                    }
                    16 => {
                        for r in lo..hi {
                            ptr::copy_nonoverlapping(
                                src_base.add(mapped_row(desc, r) * 16),
                                dst,
                                16,
                            );
                            dst = dst.add(16);
                        }
                    }
                    32 => {
                        for r in lo..hi {
                            ptr::copy_nonoverlapping(
                                src_base.add(mapped_row(desc, r) * 32),
                                dst,
                                32,
                            );
                            dst = dst.add(32);
                        }
                    }
                    _ => unreachable!(),
                }
                data.set_len(old_len + total_bytes);
            }
            Ok(())
        }
        ColBuffer::Varchar { aux, data } => {
            // Ultra-fast bulk copy + SIMD aux shift when incoming layout is contiguous native VARCHAR.
            if desc.layout == LAYOUT_VARCHAR && is_identity_fwd && desc.aux_ptr != 0 {
                let src_row_lo = (desc.identity_start as usize) + lo;
                let src_row_hi = src_row_lo + count - 1;
                if ((src_row_hi + 1) * 16) as u64 <= desc.aux_size {
                    // SAFETY: bounds checked above.
                    let (src_data_start, src_data_end) = unsafe {
                        let first_entry = (desc.aux_ptr as *const u8).add(src_row_lo * 16);
                        let start =
                            (ptr::read_unaligned(first_entry.add(8) as *const u64) >> 16) as usize;
                        let last_entry = (desc.aux_ptr as *const u8).add(src_row_hi * 16);
                        let last_raw = ptr::read_unaligned(last_entry as *const u32);
                        let last_off =
                            (ptr::read_unaligned(last_entry.add(8) as *const u64) >> 16) as usize;
                        let end = if (last_raw & 5) != 0 {
                            last_off
                        } else {
                            last_off + (((last_raw >> 4) & 0x0FFF_FFFF) as usize)
                        };
                        (start, end)
                    };
                    if src_data_end >= src_data_start
                        && (src_data_end as u64) <= desc.data_size
                        && (src_data_end == src_data_start || desc.data_ptr != 0)
                    {
                        let src_data_bytes = src_data_end - src_data_start;
                        let dst_data_base = data.len();
                        if dst_data_base + src_data_bytes < VARCHAR_MAX_COLUMN_SIZE {
                            if src_data_bytes > 0 {
                                // SAFETY: bounds checked above.
                                let src_data_slice = unsafe {
                                    slice::from_raw_parts(
                                        (desc.data_ptr as *const u8).add(src_data_start),
                                        src_data_bytes,
                                    )
                                };
                                vec_extend_slice(data, src_data_slice)?;
                            }
                            let aux_bytes = count * 16;
                            let old_aux_len = aux.len();
                            vec_reserve(aux, aux_bytes)?;
                            // SAFETY: reserved aux_bytes above; src slice within aux_size.
                            unsafe {
                                aux.set_len(old_aux_len + aux_bytes);
                                let src_aux_slice = slice::from_raw_parts(
                                    (desc.aux_ptr as *const u8).add(src_row_lo * 16),
                                    aux_bytes,
                                );
                                let dst_aux_slice = &mut aux[old_aux_len..old_aux_len + aux_bytes];
                                let delta = (dst_data_base as i64) - (src_data_start as i64);
                                shift_copy_varchar_aux(src_aux_slice, dst_aux_slice, delta);
                            }
                            return Ok(());
                        }
                    }
                }
            }

            // General VARCHAR / VARCHAR_SLICE / LAYOUT_DICT path (zero Java overhead!).
            vec_reserve(aux, count * 16)?;
            for r in lo..hi {
                // SAFETY: caller guarantees valid descriptors for rows in [lo..hi).
                let (bytes, is_ascii) = unsafe {
                    let phys = mapped_row(desc, r);
                    read_varchar_cell(desc, phys)?
                };
                append_varchar_value(aux, data, bytes, is_ascii)?;
            }
            Ok(())
        }
        ColBuffer::String { aux, data } => {
            // Fast bulk copy when contiguous LAYOUT_STRING with valid end sentinel.
            if desc.layout == LAYOUT_STRING && is_identity_fwd && desc.aux_ptr != 0 {
                let src_row_lo = (desc.identity_start as usize) + lo;
                let src_row_hi = src_row_lo + count - 1;
                if ((src_row_hi + 2) * 8) as u64 <= desc.aux_size {
                    // SAFETY: bounds checked above.
                    let (src_start, src_end) = unsafe {
                        let aux_p = desc.aux_ptr as *const i64;
                        (*aux_p.add(src_row_lo), *aux_p.add(src_row_hi + 1))
                    };
                    if src_start >= 0
                        && src_end >= src_start
                        && (src_end as u64) <= desc.data_size
                        && (src_end == src_start || desc.data_ptr != 0)
                    {
                        let byte_len = (src_end - src_start) as usize;
                        let dst_base = data.len() as i64;
                        if byte_len > 0 {
                            // SAFETY: bounds checked above.
                            let s = unsafe {
                                slice::from_raw_parts(
                                    (desc.data_ptr as *const u8).add(src_start as usize),
                                    byte_len,
                                )
                            };
                            vec_extend_slice(data, s)?;
                        }
                        let old_aux_len = aux.len();
                        vec_reserve(aux, count)?;
                        // SAFETY: reserved count entries; src_row_hi + 1 within aux_size.
                        unsafe {
                            aux.set_len(old_aux_len + count);
                            let src_aux = slice::from_raw_parts(
                                (desc.aux_ptr as *const i64).add(src_row_lo + 1),
                                count,
                            );
                            let dst_aux = &mut aux[old_aux_len..old_aux_len + count];
                            shift_copy_i64_aux(src_aux, dst_aux, dst_base - src_start);
                        }
                        return Ok(());
                    }
                }
            }
            vec_reserve(aux, count)?;
            for r in lo..hi {
                // SAFETY: caller guarantees valid string data/aux pointers.
                unsafe {
                    let phys = mapped_row(desc, r);
                    let off = *(desc.aux_ptr as *const i64).add(phys) as usize;
                    let cell_ptr = (desc.data_ptr as *const u8).add(off);
                    let char_len = ptr::read_unaligned(cell_ptr as *const i32);
                    let byte_len = if char_len < 0 {
                        4
                    } else {
                        4 + (char_len as usize) * 2
                    };
                    vec_extend_slice(data, slice::from_raw_parts(cell_ptr, byte_len))?;
                    vec_push(aux, data.len() as i64)?;
                }
            }
            Ok(())
        }
        ColBuffer::Binary { aux, data } => {
            if desc.layout == LAYOUT_BINARY && is_identity_fwd && desc.aux_ptr != 0 {
                let src_row_lo = (desc.identity_start as usize) + lo;
                let src_row_hi = src_row_lo + count - 1;
                if ((src_row_hi + 2) * 8) as u64 <= desc.aux_size {
                    // SAFETY: bounds checked above.
                    let (src_start, src_end) = unsafe {
                        let aux_p = desc.aux_ptr as *const i64;
                        (*aux_p.add(src_row_lo), *aux_p.add(src_row_hi + 1))
                    };
                    if src_start >= 0
                        && src_end >= src_start
                        && (src_end as u64) <= desc.data_size
                        && (src_end == src_start || desc.data_ptr != 0)
                    {
                        let byte_len = (src_end - src_start) as usize;
                        let dst_base = data.len() as i64;
                        if byte_len > 0 {
                            // SAFETY: bounds checked above.
                            let s = unsafe {
                                slice::from_raw_parts(
                                    (desc.data_ptr as *const u8).add(src_start as usize),
                                    byte_len,
                                )
                            };
                            vec_extend_slice(data, s)?;
                        }
                        let old_aux_len = aux.len();
                        vec_reserve(aux, count)?;
                        // SAFETY: reserved count entries.
                        unsafe {
                            aux.set_len(old_aux_len + count);
                            let src_aux = slice::from_raw_parts(
                                (desc.aux_ptr as *const i64).add(src_row_lo + 1),
                                count,
                            );
                            let dst_aux = &mut aux[old_aux_len..old_aux_len + count];
                            shift_copy_i64_aux(src_aux, dst_aux, dst_base - src_start);
                        }
                        return Ok(());
                    }
                }
            }
            vec_reserve(aux, count)?;
            for r in lo..hi {
                // SAFETY: caller guarantees valid binary data/aux pointers.
                unsafe {
                    let phys = mapped_row(desc, r);
                    let off = *(desc.aux_ptr as *const i64).add(phys) as usize;
                    let cell_ptr = (desc.data_ptr as *const u8).add(off);
                    let bin_len = ptr::read_unaligned(cell_ptr as *const i64);
                    let byte_len = if bin_len < 0 {
                        8
                    } else {
                        8 + (bin_len as usize)
                    };
                    vec_extend_slice(data, slice::from_raw_parts(cell_ptr, byte_len))?;
                    vec_push(aux, data.len() as i64)?;
                }
            }
            Ok(())
        }
    }
}

/// Appends rows selected by `rows: &[u32]` from `desc` into `buf` (scattered multi-partition gather).
fn append_col_indexed(buf: &mut ColBuffer, desc: &ColumnDesc, rows: &[u32]) -> ParquetResult<()> {
    let count = rows.len();
    if count == 0 {
        return Ok(());
    }
    if desc.layout == LAYOUT_ABSENT {
        return buf.append_nulls(count);
    }

    match buf {
        ColBuffer::Timestamps(_) => {
            unreachable!("designated timestamp column is appended via timestamp gather path")
        }
        ColBuffer::Fixed { data, elem_size, .. } => {
            let es = *elem_size;
            let total_bytes = count * es;
            vec_reserve(data, total_bytes)?;
            let old_len = data.len();
            // SAFETY: reserved total_bytes above; rows are valid batch row indices.
            unsafe {
                let mut dst = data.as_mut_ptr().add(old_len);
                let src_base = desc.data_ptr as *const u8;
                match es {
                    1 => {
                        for &r in rows {
                            *dst = *src_base.add(mapped_row(desc, r as usize));
                            dst = dst.add(1);
                        }
                    }
                    2 => {
                        for &r in rows {
                            ptr::copy_nonoverlapping(
                                src_base.add(mapped_row(desc, r as usize) * 2),
                                dst,
                                2,
                            );
                            dst = dst.add(2);
                        }
                    }
                    4 => {
                        for &r in rows {
                            let v = ptr::read_unaligned(
                                src_base.add(mapped_row(desc, r as usize) * 4) as *const u32,
                            );
                            ptr::write_unaligned(dst as *mut u32, v);
                            dst = dst.add(4);
                        }
                    }
                    8 => {
                        for &r in rows {
                            let v = ptr::read_unaligned(
                                src_base.add(mapped_row(desc, r as usize) * 8) as *const u64,
                            );
                            ptr::write_unaligned(dst as *mut u64, v);
                            dst = dst.add(8);
                        }
                    }
                    16 => {
                        for &r in rows {
                            ptr::copy_nonoverlapping(
                                src_base.add(mapped_row(desc, r as usize) * 16),
                                dst,
                                16,
                            );
                            dst = dst.add(16);
                        }
                    }
                    32 => {
                        for &r in rows {
                            ptr::copy_nonoverlapping(
                                src_base.add(mapped_row(desc, r as usize) * 32),
                                dst,
                                32,
                            );
                            dst = dst.add(32);
                        }
                    }
                    _ => unreachable!(),
                }
                data.set_len(old_len + total_bytes);
            }
            Ok(())
        }
        ColBuffer::Varchar { aux, data } => {
            vec_reserve(aux, count * 16)?;
            for &r in rows {
                // SAFETY: r is a valid row index in the batch.
                let (bytes, is_ascii) = unsafe {
                    let phys = mapped_row(desc, r as usize);
                    read_varchar_cell(desc, phys)?
                };
                append_varchar_value(aux, data, bytes, is_ascii)?;
            }
            Ok(())
        }
        ColBuffer::String { aux, data } => {
            vec_reserve(aux, count)?;
            for &r in rows {
                // SAFETY: r is a valid row index in the batch.
                unsafe {
                    let phys = mapped_row(desc, r as usize);
                    let off = *(desc.aux_ptr as *const i64).add(phys) as usize;
                    let cell_ptr = (desc.data_ptr as *const u8).add(off);
                    let char_len = ptr::read_unaligned(cell_ptr as *const i32);
                    let byte_len = if char_len < 0 {
                        4
                    } else {
                        4 + (char_len as usize) * 2
                    };
                    vec_extend_slice(data, slice::from_raw_parts(cell_ptr, byte_len))?;
                    vec_push(aux, data.len() as i64)?;
                }
            }
            Ok(())
        }
        ColBuffer::Binary { aux, data } => {
            vec_reserve(aux, count)?;
            for &r in rows {
                // SAFETY: r is a valid row index in the batch.
                unsafe {
                    let phys = mapped_row(desc, r as usize);
                    let off = *(desc.aux_ptr as *const i64).add(phys) as usize;
                    let cell_ptr = (desc.data_ptr as *const u8).add(off);
                    let bin_len = ptr::read_unaligned(cell_ptr as *const i64);
                    let byte_len = if bin_len < 0 {
                        8
                    } else {
                        8 + (bin_len as usize)
                    };
                    vec_extend_slice(data, slice::from_raw_parts(cell_ptr, byte_len))?;
                    vec_push(aux, data.len() as i64)?;
                }
            }
            Ok(())
        }
    }
}

// ---------------------------------------------------------------------------
// Ultra-Fast 8-bit LSD Radix Sort (skipping constant bytes!) + Column Gather
// ---------------------------------------------------------------------------

#[repr(C)]
#[derive(Clone, Copy)]
struct RadixEntry {
    key: u64,
    idx: u32,
}

/// Computes the stable permutation order that sorts signed `i64` timestamps `ts` ascending,
/// also writing the sorted timestamps into `sorted_ts_out`.
pub(crate) fn lsd_radix_sort_timestamps(
    ts: &[i64],
    allocator: &QdbAllocator,
) -> ParquetResult<(AcVec<i64>, AcVec<u32>)> {
    const SIGN_FLIP: u64 = 1u64 << 63;

    let n = ts.len();
    let mut sorted_ts = AcVec::new_in(allocator.clone());
    let mut order = AcVec::new_in(allocator.clone());
    vec_reserve(&mut sorted_ts, n)?;
    vec_reserve(&mut order, n)?;

    if n == 0 {
        return Ok((sorted_ts, order));
    }
    if n > u32::MAX as usize {
        return Err(fmt_err!(
            Unsupported,
            "partition row count {} exceeds u32::MAX",
            n
        ));
    }

    if n <= RADIX_SMALL_THRESHOLD {
        let mut entries = AcVec::new_in(allocator.clone());
        vec_reserve(&mut entries, n)?;
        for (i, &v) in ts.iter().enumerate() {
            entries
                .push(RadixEntry { key: (v as u64) ^ SIGN_FLIP, idx: i as u32 })
                .map_err(|_| oom_err())?;
        }
        // Insertion sort: stable, zero extra allocations, blazingly fast for n <= 128.
        for i in 1..n {
            let cur = entries[i];
            let mut j = i;
            while j > 0 && entries[j - 1].key > cur.key {
                entries[j] = entries[j - 1];
                j -= 1;
            }
            entries[j] = cur;
        }
        for e in entries.iter() {
            sorted_ts
                .push((e.key ^ SIGN_FLIP) as i64)
                .map_err(|_| oom_err())?;
            order.push(e.idx).map_err(|_| oom_err())?;
        }
        return Ok((sorted_ts, order));
    }

    // Single-pass 8-byte histograms (8 KiB on stack -> stays in L1 cache!).
    let mut hists = [[0u32; 256]; 8];
    for &v in ts {
        let k = (v as u64) ^ SIGN_FLIP;
        hists[0][(k & 0xFF) as usize] += 1;
        hists[1][((k >> 8) & 0xFF) as usize] += 1;
        hists[2][((k >> 16) & 0xFF) as usize] += 1;
        hists[3][((k >> 24) & 0xFF) as usize] += 1;
        hists[4][((k >> 32) & 0xFF) as usize] += 1;
        hists[5][((k >> 40) & 0xFF) as usize] += 1;
        hists[6][((k >> 48) & 0xFF) as usize] += 1;
        hists[7][((k >> 56) & 0xFF) as usize] += 1;
    }

    // Identify only non-constant byte positions.
    let first_k = (ts[0] as u64) ^ SIGN_FLIP;
    let mut active_passes = [0usize; 8];
    let mut active_count = 0usize;
    let n_u32 = n as u32;
    for (pass, hist) in hists.iter().enumerate() {
        let first_byte = ((first_k >> (pass * 8)) & 0xFF) as usize;
        if hist[first_byte] != n_u32 {
            active_passes[active_count] = pass;
            active_count += 1;
        }
    }

    if active_count == 0 {
        // All timestamps are identical!
        sorted_ts.extend_from_slice(ts).map_err(|_| oom_err())?;
        for i in 0..n_u32 {
            order.push(i).map_err(|_| oom_err())?;
        }
        return Ok((sorted_ts, order));
    }

    let mut src: AcVec<RadixEntry> = AcVec::new_in(allocator.clone());
    let mut dst: AcVec<RadixEntry> = AcVec::new_in(allocator.clone());
    vec_reserve(&mut src, n)?;
    vec_reserve(&mut dst, n)?;
    for (i, &v) in ts.iter().enumerate() {
        src.push(RadixEntry { key: (v as u64) ^ SIGN_FLIP, idx: i as u32 })
            .map_err(|_| oom_err())?;
    }
    // SAFETY: `dst` has capacity >= n, `RadixEntry` is Copy/POD, and every slot in `0..n`
    // is written before `dst` is swapped into `src` and read.
    unsafe {
        dst.set_len(n);
    }

    for &pass in &active_passes[..active_count] {
        let shift = pass * 8;
        let mut offsets = [0u32; 256];
        let mut sum = 0u32;
        for b in 0..256 {
            offsets[b] = sum;
            sum += hists[pass][b];
        }
        let dst_ptr = dst.as_mut_ptr();
        for &entry in src.iter() {
            let bucket = ((entry.key >> shift) & 0xFF) as usize;
            let pos = offsets[bucket] as usize;
            offsets[bucket] += 1;
            // SAFETY: sum of counts == n == dst.len(), so pos < n.
            unsafe {
                ptr::write(dst_ptr.add(pos), entry);
            }
        }
        std::mem::swap(&mut src, &mut dst);
    }

    drop(dst);
    for e in src.iter() {
        sorted_ts
            .push((e.key ^ SIGN_FLIP) as i64)
            .map_err(|_| oom_err())?;
        order.push(e.idx).map_err(|_| oom_err())?;
    }
    Ok((sorted_ts, order))
}

/// Permutes a column buffer in place according to `order`, immediately releasing old memory.
fn permute_col_buffer(
    buf: &mut ColBuffer,
    order: &[u32],
    allocator: &QdbAllocator,
) -> ParquetResult<()> {
    let n = order.len();
    match buf {
        ColBuffer::Timestamps(_) => {
            unreachable!("designated timestamp column is replaced directly by radix sort")
        }
        ColBuffer::Fixed { data, elem_size, .. } => {
            let es = *elem_size;
            let total = n * es;
            let mut new_data = AcVec::new_in(allocator.clone());
            vec_reserve(&mut new_data, total)?;
            // SAFETY: total bytes reserved; all order[i] < n.
            unsafe {
                let src_base = data.as_ptr();
                let mut dst = new_data.as_mut_ptr();
                match es {
                    1 => {
                        for &idx in order {
                            *dst = *src_base.add(idx as usize);
                            dst = dst.add(1);
                        }
                    }
                    2 => {
                        for &idx in order {
                            ptr::copy_nonoverlapping(src_base.add((idx as usize) * 2), dst, 2);
                            dst = dst.add(2);
                        }
                    }
                    4 => {
                        for &idx in order {
                            let v =
                                ptr::read_unaligned(src_base.add((idx as usize) * 4) as *const u32);
                            ptr::write_unaligned(dst as *mut u32, v);
                            dst = dst.add(4);
                        }
                    }
                    8 => {
                        for &idx in order {
                            let v =
                                ptr::read_unaligned(src_base.add((idx as usize) * 8) as *const u64);
                            ptr::write_unaligned(dst as *mut u64, v);
                            dst = dst.add(8);
                        }
                    }
                    16 => {
                        for &idx in order {
                            ptr::copy_nonoverlapping(src_base.add((idx as usize) * 16), dst, 16);
                            dst = dst.add(16);
                        }
                    }
                    32 => {
                        for &idx in order {
                            ptr::copy_nonoverlapping(src_base.add((idx as usize) * 32), dst, 32);
                            dst = dst.add(32);
                        }
                    }
                    _ => unreachable!(),
                }
                new_data.set_len(total);
            }
            *data = new_data;
            Ok(())
        }
        ColBuffer::Varchar { aux, data } => {
            let mut new_aux = AcVec::new_in(allocator.clone());
            let mut new_data = AcVec::new_in(allocator.clone());
            vec_reserve(&mut new_aux, n * 16)?;
            vec_reserve(&mut new_data, data.len())?;
            let old_aux_ptr = aux.as_ptr();
            let old_data_ptr = data.as_ptr();
            for &idx in order {
                // SAFETY: idx < n so idx * 16 + 16 <= aux.len().
                unsafe {
                    let entry_ptr = old_aux_ptr.add((idx as usize) * 16);
                    let mut entry = [0u8; 16];
                    ptr::copy_nonoverlapping(entry_ptr, entry.as_mut_ptr(), 16);
                    let raw = u32::from_le_bytes([entry[0], entry[1], entry[2], entry[3]]);
                    let new_off = new_data.len() as u64;
                    if (raw & 5) == 0 {
                        // Non-inlined, non-null: copy payload sequentially into new_data!
                        let len = ((raw >> HEADER_FLAGS_WIDTH) & 0x0FFF_FFFF) as usize;
                        let old_off = (u64::from_le_bytes([
                            entry[8], entry[9], entry[10], entry[11], entry[12], entry[13],
                            entry[14], entry[15],
                        ]) >> 16) as usize;
                        new_data
                            .extend_from_slice(slice::from_raw_parts(
                                old_data_ptr.add(old_off),
                                len,
                            ))
                            .map_err(|_| oom_err())?;
                    }
                    entry[10..16].copy_from_slice(&new_off.to_le_bytes()[0..6]);
                    new_aux.extend_from_slice(&entry).map_err(|_| oom_err())?;
                }
            }
            *aux = new_aux;
            *data = new_data;
            Ok(())
        }
        ColBuffer::String { aux, data } => {
            let mut new_aux = AcVec::new_in(allocator.clone());
            let mut new_data = AcVec::new_in(allocator.clone());
            vec_reserve(&mut new_aux, n + 1)?;
            vec_reserve(&mut new_data, data.len())?;
            new_aux.push(0i64).map_err(|_| oom_err())?;
            let old_data_ptr = data.as_ptr();
            for &idx in order {
                let off = aux[idx as usize] as usize;
                let end = aux[idx as usize + 1] as usize;
                // SAFETY: [off..end) is within data.len().
                let cell = unsafe { slice::from_raw_parts(old_data_ptr.add(off), end - off) };
                new_data.extend_from_slice(cell).map_err(|_| oom_err())?;
                new_aux.push(new_data.len() as i64).map_err(|_| oom_err())?;
            }
            *aux = new_aux;
            *data = new_data;
            Ok(())
        }
        ColBuffer::Binary { aux, data } => {
            let mut new_aux = AcVec::new_in(allocator.clone());
            let mut new_data = AcVec::new_in(allocator.clone());
            vec_reserve(&mut new_aux, n + 1)?;
            vec_reserve(&mut new_data, data.len())?;
            new_aux.push(0i64).map_err(|_| oom_err())?;
            let old_data_ptr = data.as_ptr();
            for &idx in order {
                let off = aux[idx as usize] as usize;
                let end = aux[idx as usize + 1] as usize;
                // SAFETY: [off..end) is within data.len().
                let cell = unsafe { slice::from_raw_parts(old_data_ptr.add(off), end - off) };
                new_data.extend_from_slice(cell).map_err(|_| oom_err())?;
                new_aux.push(new_data.len() as i64).map_err(|_| oom_err())?;
            }
            *aux = new_aux;
            *data = new_data;
            Ok(())
        }
    }
}

// ---------------------------------------------------------------------------
// PartitionBuffer & DirectParquetSink
// ---------------------------------------------------------------------------

struct PartitionBuffer {
    partition_ts: i64,
    row_count: usize,
    min_ts: i64,
    max_ts: i64,
    last_ts: i64,
    is_sorted: bool,
    cols: Vec<ColBuffer>,
}

impl PartitionBuffer {
    fn new(partition_ts: i64, specs: &[ColSpec], allocator: &QdbAllocator) -> ParquetResult<Self> {
        let mut cols = Vec::with_capacity(specs.len());
        for spec in specs {
            cols.push(ColBuffer::new(spec, allocator)?);
        }
        Ok(Self {
            partition_ts,
            row_count: 0,
            min_ts: i64::MAX,
            max_ts: i64::MIN,
            last_ts: i64::MIN,
            is_sorted: true,
            cols,
        })
    }

    fn timestamp_slice(&self, ts_col_idx: usize) -> &[i64] {
        match &self.cols[ts_col_idx] {
            ColBuffer::Timestamps(data) => data.as_slice(),
            _ => unreachable!("designated timestamp column must be ColBuffer::Timestamps"),
        }
    }

    fn sort_if_needed(&mut self, ts_col_idx: usize, allocator: &QdbAllocator) -> ParquetResult<()> {
        if self.row_count <= 1 || self.is_sorted {
            return Ok(());
        }
        // Double-check with SIMD is_non_decreasing_i64 in case batches were in-order despite conservative flag.
        if is_non_decreasing_ts_simd(self.timestamp_slice(ts_col_idx)) {
            self.is_sorted = true;
            return Ok(());
        }
        let (sorted_ts, order) =
            lsd_radix_sort_timestamps(self.timestamp_slice(ts_col_idx), allocator)?;
        // Move sorted AcVec<i64> directly into the timestamp column with zero copy!
        if let ColBuffer::Timestamps(data) = &mut self.cols[ts_col_idx] {
            *data = sorted_ts;
        }
        for (col_idx, col_buf) in self.cols.iter_mut().enumerate() {
            if col_idx == ts_col_idx {
                continue;
            }
            permute_col_buffer(col_buf, &order, allocator)?;
        }
        self.is_sorted = true;
        Ok(())
    }
}

/// Symbol dictionary and optional local->global key remap provided at encode time.
#[repr(C)]
#[derive(Clone, Copy, Debug)]
pub struct SymbolEncodeDesc {
    pub col_idx: i32,
    pub not_null_hint: i32,
    pub values_ptr: u64,
    pub values_size: u64,
    pub offsets_ptr: u64,
    pub symbol_count: u64,
    pub remap_ptr: u64,
    pub remap_len: u64,
}

/// Per-partition output target provided by Java for parallel Parquet emission.
#[repr(C)]
#[derive(Clone, Copy, Debug)]
pub struct PartitionEncodeTarget {
    pub partition_idx: i32,
    pub parquet_meta_fd: i32,
    pub dest_path_ptr: u64,
    pub dest_path_len: i32,
    pub _pad: i32,
}

/// Per-partition result written back after parallel Parquet encoding.
#[repr(C)]
#[derive(Clone, Copy, Debug, Default)]
pub struct PartitionEncodeResult {
    pub partition_ts: i64,
    pub row_count: i64,
    pub min_ts: i64,
    pub max_ts: i64,
    pub parquet_file_size: i64,
}

/// Parquet encoding options matching QuestDB `CairoConfiguration`.
#[derive(Clone, Copy, Debug)]
pub struct DirectEncodeOptions {
    pub compression_codec: i64,
    pub statistics_enabled: bool,
    pub raw_array_encoding: bool,
    pub row_group_size: Option<usize>,
    pub data_page_size: Option<usize>,
    pub version: i32,
    pub bloom_filter_fpp: f64,
    pub min_compression_ratio: f64,
    pub seq_txn: i64,
}

/// Native direct-to-Parquet partition sink owned by Java `ParquetPartitionSink`.
pub struct DirectParquetSink {
    allocator: QdbAllocator,
    table_name: String,
    specs: Vec<ColSpec>,
    ts_col_idx: usize,
    partition_by: i32,
    is_nano_ts: bool,
    max_valid_ts: i64,
    ts_scale_mode: i32,
    existing_partitions: HashSet<i64>,
    partition_map: HashMap<i64, usize>,
    partitions: Vec<PartitionBuffer>,
    last_part_ts: i64,
    last_part_idx: usize,
    total_rows: usize,
    // Reusable batch-level scratch buffers tracked by QdbAllocator.
    scratch_ts: AcVec<i64>,
    scratch_part_ts: AcVec<i64>,
    scratch_indices: AcVec<u32>,
    scratch_counts: AcVec<u32>,
    scratch_offsets: AcVec<u32>,
    scratch_cursors: AcVec<u32>,
    scratch_part_ids: AcVec<u32>,
}

impl DirectParquetSink {
    #[allow(clippy::too_many_arguments)]
    pub fn new(
        allocator: QdbAllocator,
        table_name: String,
        specs: Vec<ColSpec>,
        ts_col_idx: usize,
        partition_by: i32,
        is_nano_ts: bool,
        ts_scale_mode: i32,
        existing_partitions: HashSet<i64>,
    ) -> ParquetResult<Self> {
        if ts_col_idx >= specs.len() {
            return Err(fmt_err!(
                InvalidLayout,
                "timestamp column index {} out of bounds ({})",
                ts_col_idx,
                specs.len()
            ));
        }
        match partition_by {
            PARTITION_BY_NONE
            | PARTITION_BY_MINUTE_5
            | PARTITION_BY_MINUTE_10
            | PARTITION_BY_MINUTE_15
            | PARTITION_BY_MINUTE_20
            | PARTITION_BY_MINUTE_30
            | PARTITION_BY_HOUR
            | PARTITION_BY_DAY
            | PARTITION_BY_WEEK
            | PARTITION_BY_MONTH
            | PARTITION_BY_YEAR => {}
            other => {
                return Err(fmt_err!(
                    InvalidLayout,
                    "unsupported partition_by value: {}",
                    other
                ));
            }
        }
        match ts_scale_mode {
            TS_SCALE_IDENTITY | TS_SCALE_MICRO_TO_NANO | TS_SCALE_NANO_TO_MICRO => {}
            other => {
                return Err(fmt_err!(
                    InvalidLayout,
                    "unsupported ts_scale_mode value: {}",
                    other
                ));
            }
        }
        let max_valid_ts = if is_nano_ts {
            MAX_VALID_TS_NANOS
        } else {
            MAX_VALID_TS_MICROS
        };
        Ok(Self {
            scratch_ts: AcVec::new_in(allocator.clone()),
            scratch_part_ts: AcVec::new_in(allocator.clone()),
            scratch_indices: AcVec::new_in(allocator.clone()),
            scratch_counts: AcVec::new_in(allocator.clone()),
            scratch_offsets: AcVec::new_in(allocator.clone()),
            scratch_cursors: AcVec::new_in(allocator.clone()),
            scratch_part_ids: AcVec::new_in(allocator.clone()),
            allocator,
            table_name,
            specs,
            ts_col_idx,
            partition_by,
            is_nano_ts,
            max_valid_ts,
            ts_scale_mode,
            existing_partitions,
            partition_map: HashMap::new(),
            partitions: Vec::new(),
            last_part_ts: i64::MIN,
            last_part_idx: usize::MAX,
            total_rows: 0,
        })
    }

    pub fn total_rows(&self) -> usize {
        self.total_rows
    }

    pub fn partition_count(&self) -> usize {
        self.partitions.len()
    }

    pub fn partition_summary(&self, idx: usize) -> Option<(i64, usize, i64, i64)> {
        self.partitions
            .get(idx)
            .map(|p| (p.partition_ts, p.row_count, p.min_ts, p.max_ts))
    }

    /// Returns raw buffer pointers for fallback draining to `WalWriter` if a later batch overlaps.
    /// Layout written into `out` (4 longs): `[data_ptr, data_len, aux_ptr, aux_len]`.
    pub fn column_buffer_ptrs(&self, part_idx: usize, col_idx: usize) -> Option<[u64; 4]> {
        let part = self.partitions.get(part_idx)?;
        let col = part.cols.get(col_idx)?;
        Some(match col {
            ColBuffer::Timestamps(data) => [
                data.as_ptr() as u64,
                (data.len() * std::mem::size_of::<i64>()) as u64,
                0,
                0,
            ],
            ColBuffer::Fixed { data, .. } => [data.as_ptr() as u64, data.len() as u64, 0, 0],
            ColBuffer::Varchar { aux, data } => [
                data.as_ptr() as u64,
                data.len() as u64,
                aux.as_ptr() as u64,
                aux.len() as u64,
            ],
            ColBuffer::String { aux, data } | ColBuffer::Binary { aux, data } => [
                data.as_ptr() as u64,
                data.len() as u64,
                aux.as_ptr() as u64,
                (aux.len() * std::mem::size_of::<i64>()) as u64,
            ],
        })
    }

    fn get_or_create_partition(&mut self, part_ts: i64) -> ParquetResult<usize> {
        if part_ts == self.last_part_ts && self.last_part_idx < self.partitions.len() {
            return Ok(self.last_part_idx);
        }
        let idx = if let Some(&existing) = self.partition_map.get(&part_ts) {
            existing
        } else {
            let idx = self.partitions.len();
            let buf = PartitionBuffer::new(part_ts, &self.specs, &self.allocator)?;
            self.partitions.push(buf);
            self.partition_map.insert(part_ts, idx);
            idx
        };
        self.last_part_ts = part_ts;
        self.last_part_idx = idx;
        Ok(idx)
    }

    /// Appends one columnar batch atomically. On overlap, invalid timestamp, or unsupported layout,
    /// returns the corresponding status code without mutating any partition buffer!
    pub fn append_batch(&mut self, descs: &[ColumnDesc], row_count: usize) -> ParquetResult<i32> {
        if row_count == 0 {
            return Ok(APPEND_OK);
        }
        if descs.len() != self.specs.len() {
            return Err(fmt_err!(
                InvalidLayout,
                "descriptor count {} does not match schema count {}",
                descs.len(),
                self.specs.len()
            ));
        }

        // Validate layouts up front before touching any state.
        let ts_desc = &descs[self.ts_col_idx];
        if ts_desc.layout != LAYOUT_FIXED || ts_desc.data_ptr == 0 || ts_desc.error_count != 0 {
            return Ok(APPEND_UNSUPPORTED_LAYOUT);
        }
        for (i, (desc, spec)) in descs.iter().zip(self.specs.iter()).enumerate() {
            if desc.error_count != 0 {
                return Ok(APPEND_UNSUPPORTED_LAYOUT);
            }
            if desc.layout == LAYOUT_ABSENT {
                if i == self.ts_col_idx {
                    return Ok(APPEND_INVALID_TS);
                }
                continue;
            }
            if desc.index_ptr == 0 {
                if desc.identity_start < 0 {
                    return Ok(APPEND_UNSUPPORTED_LAYOUT);
                }
                let last_row = (desc.identity_start as i64).checked_add(
                    (desc.identity_step as i64).saturating_mul((row_count - 1) as i64),
                );
                if last_row.is_none_or(|v| v < 0) {
                    return Ok(APPEND_UNSUPPORTED_LAYOUT);
                }
            }
            let ok = match spec.col_type.tag() {
                ColumnTypeTag::Varchar => match desc.layout {
                    LAYOUT_VARCHAR | LAYOUT_VARCHAR_SLICE => desc.aux_ptr != 0,
                    LAYOUT_DICT => desc.data_ptr != 0 && desc.aux_ptr != 0,
                    _ => false,
                },
                ColumnTypeTag::String => {
                    desc.layout == LAYOUT_STRING && desc.aux_ptr != 0 && desc.data_ptr != 0
                }
                ColumnTypeTag::Binary => {
                    desc.layout == LAYOUT_BINARY && desc.aux_ptr != 0 && desc.data_ptr != 0
                }
                _ => desc.layout == LAYOUT_FIXED && desc.data_ptr != 0,
            };
            if !ok {
                return Ok(APPEND_UNSUPPORTED_LAYOUT);
            }
        }

        // Obtain contiguous target-unit timestamp slice (zero-copy when identity & unscaled).
        let is_ts_direct = ts_desc.index_ptr == 0
            && ts_desc.identity_step == 1
            && self.ts_scale_mode == TS_SCALE_IDENTITY;

        let ts_ptr: *const i64 = if is_ts_direct {
            // SAFETY: caller guarantees valid data_ptr for [identity_start .. identity_start + row_count).
            unsafe { (ts_desc.data_ptr as *const i64).add(ts_desc.identity_start as usize) }
        } else {
            self.scratch_ts.clear();
            vec_reserve(&mut self.scratch_ts, row_count)?;
            if ts_desc.index_ptr == 0 && ts_desc.identity_step == 1 {
                // Contiguous source needing unit scaling (SIMD!).
                // SAFETY: caller guarantees valid data_ptr for row_count i64s.
                let src = unsafe {
                    slice::from_raw_parts(
                        (ts_desc.data_ptr as *const i64).add(ts_desc.identity_start as usize),
                        row_count,
                    )
                };
                self.scratch_ts
                    .resize(row_count, 0)
                    .map_err(|_| oom_err())?;
                if self.ts_scale_mode == TS_SCALE_MICRO_TO_NANO {
                    dispatch(
                        Tier::detect(),
                        ScaleTsMicroToNanoTask { src, dst: &mut self.scratch_ts },
                    );
                } else {
                    dispatch(
                        Tier::detect(),
                        ScaleTsNanoToMicroTask { src, dst: &mut self.scratch_ts },
                    );
                }
            } else {
                for r in 0..row_count {
                    // SAFETY: r < row_count.
                    let raw = unsafe {
                        let phys = mapped_row(ts_desc, r);
                        *(ts_desc.data_ptr as *const i64).add(phys)
                    };
                    let converted = match self.ts_scale_mode {
                        TS_SCALE_MICRO_TO_NANO => {
                            if !(0..=i64::MAX / 1_000).contains(&raw) {
                                -1
                            } else {
                                raw * 1_000
                            }
                        }
                        TS_SCALE_NANO_TO_MICRO => {
                            if raw < 0 {
                                -1
                            } else {
                                raw / 1_000
                            }
                        }
                        _ => raw,
                    };
                    self.scratch_ts.push(converted).map_err(|_| oom_err())?;
                }
            }
            self.scratch_ts.as_ptr()
        };

        // SAFETY: ts_ptr points to row_count valid i64s for the duration of this call.
        let ts_slice: &[i64] = unsafe { slice::from_raw_parts(ts_ptr, row_count) };
        let scan = scan_timestamps_simd(ts_slice, self.max_valid_ts);
        if !scan.is_valid {
            return Ok(APPEND_INVALID_TS);
        }

        let p_lo = partition_floor_scalar(scan.min, self.partition_by, self.is_nano_ts);
        let p_hi = partition_floor_scalar(scan.max, self.partition_by, self.is_nano_ts);

        // Fast path: 100% of rows in this batch fall into ONE partition!
        if p_lo == p_hi {
            if self.existing_partitions.contains(&p_lo) {
                return Ok(APPEND_OVERLAP);
            }
            let part_idx = self.get_or_create_partition(p_lo)?;
            let first_ts = ts_slice[0];
            let last_ts = ts_slice[row_count - 1];
            let part = &mut self.partitions[part_idx];
            // Write timestamp column (use scaled ts_slice directly!)
            if let ColBuffer::Timestamps(data) = &mut part.cols[self.ts_col_idx] {
                vec_extend_slice(data, ts_slice)?;
            }
            for (c, desc) in descs.iter().enumerate() {
                if c == self.ts_col_idx {
                    continue;
                }
                append_col_range(&mut part.cols[c], desc, 0, row_count)?;
            }
            if part.row_count > 0 && first_ts < part.last_ts {
                part.is_sorted = false;
            }
            part.is_sorted &= scan.is_non_decreasing;
            part.row_count += row_count;
            if scan.min < part.min_ts {
                part.min_ts = scan.min;
            }
            if scan.max > part.max_ts {
                part.max_ts = scan.max;
            }
            part.last_ts = last_ts;
            self.total_rows += row_count;
            return Ok(APPEND_OK);
        }

        // Multi-partition batch: SIMD bucket all rows first!
        self.scratch_part_ts.clear();
        vec_reserve(&mut self.scratch_part_ts, row_count)?;
        self.scratch_part_ts
            .resize(row_count, 0)
            .map_err(|_| oom_err())?;
        bucket_timestamps_simd(
            ts_slice,
            &mut self.scratch_part_ts,
            self.partition_by,
            self.is_nano_ts,
        );

        // Pre-validate overlap against existing_partitions AND count contiguous runs before mutating.
        let mut run_count = 1usize;
        let mut prev_p = self.scratch_part_ts[0];
        if !self.existing_partitions.is_empty() && self.existing_partitions.contains(&prev_p) {
            return Ok(APPEND_OVERLAP);
        }
        for i in 1..row_count {
            let p = self.scratch_part_ts[i];
            if p != prev_p {
                run_count += 1;
                prev_p = p;
                if !self.existing_partitions.is_empty() && self.existing_partitions.contains(&p) {
                    return Ok(APPEND_OVERLAP);
                }
            }
        }

        // If batch consists of contiguous runs (avg run >= 8, e.g. sorted batch crossing day boundary),
        // append each run via bulk memcpy fast path!
        if run_count * 8 <= row_count {
            let mut run_lo = 0usize;
            while run_lo < row_count {
                let p = self.scratch_part_ts[run_lo];
                let mut run_hi = run_lo + 1;
                while run_hi < row_count && self.scratch_part_ts[run_hi] == p {
                    run_hi += 1;
                }
                let run_len = run_hi - run_lo;
                let part_idx = self.get_or_create_partition(p)?;
                let run_ts = &ts_slice[run_lo..run_hi];
                let run_scan = scan_timestamps_simd(run_ts, self.max_valid_ts);
                let part = &mut self.partitions[part_idx];
                if let ColBuffer::Timestamps(data) = &mut part.cols[self.ts_col_idx] {
                    vec_extend_slice(data, run_ts)?;
                }
                for (c, desc) in descs.iter().enumerate() {
                    if c == self.ts_col_idx {
                        continue;
                    }
                    append_col_range(&mut part.cols[c], desc, run_lo, run_hi)?;
                }
                if part.row_count > 0 && run_ts[0] < part.last_ts {
                    part.is_sorted = false;
                }
                part.is_sorted &= run_scan.is_non_decreasing;
                part.row_count += run_len;
                if run_scan.min < part.min_ts {
                    part.min_ts = run_scan.min;
                }
                if run_scan.max > part.max_ts {
                    part.max_ts = run_scan.max;
                }
                part.last_ts = run_ts[run_len - 1];
                run_lo = run_hi;
            }
            self.total_rows += row_count;
            return Ok(APPEND_OK);
        }

        // Interleaved multi-partition scatter: group row indices by partition_idx in 2 linear passes!
        // First ensure all target partitions exist and record per-row partition id.
        if row_count > u32::MAX as usize {
            return Err(fmt_err!(
                Unsupported,
                "batch row count {} exceeds u32::MAX",
                row_count
            ));
        }
        self.scratch_part_ids.clear();
        vec_reserve(&mut self.scratch_part_ids, row_count)?;
        for i in 0..row_count {
            let p = self.scratch_part_ts[i];
            let pid = self.get_or_create_partition(p)?;
            self.scratch_part_ids
                .push(pid as u32)
                .map_err(|_| oom_err())?;
        }

        let num_parts = self.partitions.len();
        self.scratch_counts.clear();
        vec_reserve(&mut self.scratch_counts, num_parts)?;
        self.scratch_counts
            .resize(num_parts, 0)
            .map_err(|_| oom_err())?;
        for &pid in self.scratch_part_ids.iter() {
            self.scratch_counts[pid as usize] += 1;
        }
        self.scratch_offsets.clear();
        vec_reserve(&mut self.scratch_offsets, num_parts)?;
        self.scratch_offsets
            .resize(num_parts, 0)
            .map_err(|_| oom_err())?;
        self.scratch_cursors.clear();
        vec_reserve(&mut self.scratch_cursors, num_parts)?;
        self.scratch_cursors
            .resize(num_parts, 0)
            .map_err(|_| oom_err())?;
        let mut running = 0u32;
        for pid in 0..num_parts {
            self.scratch_offsets[pid] = running;
            self.scratch_cursors[pid] = running;
            running += self.scratch_counts[pid];
        }

        self.scratch_indices.clear();
        vec_reserve(&mut self.scratch_indices, row_count)?;
        self.scratch_indices
            .resize(row_count, 0)
            .map_err(|_| oom_err())?;
        for (row_idx, &pid) in self.scratch_part_ids.iter().enumerate() {
            let p = pid as usize;
            let pos = self.scratch_cursors[p] as usize;
            self.scratch_cursors[p] = (pos + 1) as u32;
            self.scratch_indices[pos] = row_idx as u32;
        }

        for pid in 0..num_parts {
            let cnt = self.scratch_counts[pid] as usize;
            if cnt == 0 {
                continue;
            }
            let off = self.scratch_offsets[pid] as usize;
            let rows = &self.scratch_indices[off..off + cnt];
            let part = &mut self.partitions[pid];

            // Gather timestamps for this partition and track min/max/sorted.
            let mut p_min = i64::MAX;
            let mut p_max = i64::MIN;
            let mut p_sorted = true;
            let mut prev_t = if part.row_count > 0 {
                part.last_ts
            } else {
                i64::MIN
            };
            if let ColBuffer::Timestamps(data) = &mut part.cols[self.ts_col_idx] {
                vec_reserve(data, cnt)?;
                for &r in rows {
                    let t = ts_slice[r as usize];
                    if t < prev_t {
                        p_sorted = false;
                    }
                    if t < p_min {
                        p_min = t;
                    }
                    if t > p_max {
                        p_max = t;
                    }
                    prev_t = t;
                    data.push(t).map_err(|_| oom_err())?;
                }
            }
            for (c, desc) in descs.iter().enumerate() {
                if c == self.ts_col_idx {
                    continue;
                }
                append_col_indexed(&mut part.cols[c], desc, rows)?;
            }
            part.is_sorted &= p_sorted;
            part.row_count += cnt;
            if p_min < part.min_ts {
                part.min_ts = p_min;
            }
            if p_max > part.max_ts {
                part.max_ts = p_max;
            }
            part.last_ts = prev_t;
        }

        self.total_rows += row_count;
        Ok(APPEND_OK)
    }

    /// Sorts (when out-of-order) and encodes all buffered partitions in parallel to `data.parquet` + `_pm`.
    /// Preserves `self.partitions` and original local SYMBOL keys intact so callers can safely fall back
    /// to row-by-row WAL draining if the atomic commit declines after encoding.
    pub fn encode_all_partitions(
        &mut self,
        targets: &[PartitionEncodeTarget],
        symbol_descs: &[SymbolEncodeDesc],
        opts: DirectEncodeOptions,
        cancel_flag: Option<&AtomicBool>,
    ) -> ParquetResult<Vec<PartitionEncodeResult>> {
        if targets.len() != self.partitions.len() {
            return Err(fmt_err!(
                InvalidLayout,
                "target count {} does not match partition count {}",
                targets.len(),
                self.partitions.len()
            ));
        }

        // Release batch scratch buffers before parallel encoding to keep peak RSS minimal.
        self.scratch_ts = AcVec::new_in(self.allocator.clone());
        self.scratch_part_ts = AcVec::new_in(self.allocator.clone());
        self.scratch_indices = AcVec::new_in(self.allocator.clone());
        self.scratch_counts = AcVec::new_in(self.allocator.clone());
        self.scratch_offsets = AcVec::new_in(self.allocator.clone());
        self.scratch_cursors = AcVec::new_in(self.allocator.clone());
        self.scratch_part_ids = AcVec::new_in(self.allocator.clone());

        let compression = compression_from_i64(opts.compression_codec)
            .with_context(|_| "CompressionCodec".to_string())?;
        let version = version_from_i32(opts.version)?;

        let mut bloom_filter_cols = HashSet::new();
        for (i, spec) in self.specs.iter().enumerate() {
            if spec.is_bloom_filter {
                bloom_filter_cols.insert(i);
            }
        }

        // Validate and map col_idx -> SymbolEncodeDesc.
        let mut sym_by_col: Vec<Option<SymbolEncodeDesc>> = vec![None; self.specs.len()];
        for &sd in symbol_descs {
            if sd.col_idx < 0 || (sd.col_idx as usize) >= self.specs.len() {
                return Err(fmt_err!(
                    InvalidLayout,
                    "symbol desc col_idx {} out of range",
                    sd.col_idx
                ));
            }
            if sd.values_size > 0 && sd.values_ptr == 0 {
                return Err(fmt_err!(
                    InvalidLayout,
                    "null symbol values_ptr with non-zero values_size {}",
                    sd.values_size
                ));
            }
            if sd.symbol_count > 0 && sd.offsets_ptr == 0 {
                return Err(fmt_err!(
                    InvalidLayout,
                    "null symbol offsets_ptr with non-zero symbol_count {}",
                    sd.symbol_count
                ));
            }
            if sd.remap_len > 0 && sd.remap_ptr == 0 {
                return Err(fmt_err!(
                    InvalidLayout,
                    "null symbol remap_ptr with non-zero remap_len {}",
                    sd.remap_len
                ));
            }
            sym_by_col[sd.col_idx as usize] = Some(sd);
        }

        // Validate all targets before touching any partitions or files.
        let mut seen = vec![false; self.partitions.len()];
        let mut validated_targets: Vec<(usize, String, i32)> = Vec::with_capacity(targets.len());
        for t in targets {
            if t.partition_idx < 0 || (t.partition_idx as usize) >= self.partitions.len() {
                return Err(fmt_err!(
                    InvalidLayout,
                    "partition_idx {} out of range",
                    t.partition_idx
                ));
            }
            let idx = t.partition_idx as usize;
            if seen[idx] {
                return Err(fmt_err!(InvalidLayout, "duplicate partition_idx {}", idx));
            }
            seen[idx] = true;
            if t.dest_path_ptr == 0 || t.dest_path_len <= 0 {
                return Err(fmt_err!(
                    InvalidLayout,
                    "invalid destination path for partition {}",
                    idx
                ));
            }
            if t.parquet_meta_fd < -1 {
                return Err(fmt_err!(
                    InvalidLayout,
                    "invalid parquet_meta_fd {} for partition {}",
                    t.parquet_meta_fd,
                    idx
                ));
            }
            // SAFETY: Java passes valid UTF-8 path bytes for the duration of the JNI call.
            let path_bytes = unsafe {
                slice::from_raw_parts(t.dest_path_ptr as *const u8, t.dest_path_len as usize)
            };
            let dest_path = std::str::from_utf8(path_bytes)
                .map_err(|e| fmt_err!(InvalidLayout, "invalid utf8 dest path: {}", e))?
                .to_string();
            validated_targets.push((idx, dest_path, t.parquet_meta_fd));
        }

        let num_parts = validated_targets.len();
        let ts_col_idx = self.ts_col_idx;
        let allocator = &self.allocator;

        // Step 1: Sort any out-of-order partitions in place (lossless; local symbol keys stay intact).
        let sort_one = |part: &mut PartitionBuffer| -> ParquetResult<()> {
            if let Some(flag) = cancel_flag {
                if flag.load(Ordering::Relaxed) {
                    return Err(fmt_err!(Unsupported, "direct parquet encode cancelled"));
                }
            }
            part.sort_if_needed(ts_col_idx, allocator)
        };
        if num_parts >= 2 {
            POOL.install(|| self.partitions.par_iter_mut().try_for_each(sort_one))?;
        } else {
            self.partitions.iter_mut().try_for_each(sort_one)?;
        }

        // Step 2: Borrow `self.partitions` read-only during parallel Parquet encoding.
        let num_threads = POOL.current_num_threads().max(1);
        let inner_parallel = num_parts < num_threads;
        let specs = &self.specs;
        let table_name = &self.table_name;
        let partitions = &self.partitions;

        let encode_one = |(part_idx, dest_path, meta_fd): &(usize, String, i32)| -> ParquetResult<PartitionEncodeResult> {
            if let Some(flag) = cancel_flag {
                if flag.load(Ordering::Relaxed) {
                    return Err(fmt_err!(Unsupported, "direct parquet encode cancelled"));
                }
            }
            let part = &partitions[*part_idx];

            // Remap SYMBOL columns into per-partition temporary buffers so `part.cols[c]`
            // retains its original local symbol IDs in case fallback draining runs after encode.
            let mut remapped_syms: Vec<Option<AcVec<i32>>> = Vec::with_capacity(specs.len());
            for (c, sd_opt) in sym_by_col.iter().enumerate() {
                if let Some(sd) = sd_opt {
                    if sd.remap_ptr != 0 && sd.remap_len > 0 {
                        // SAFETY: Java keeps remap array alive across the JNI call.
                        let remap = unsafe {
                            slice::from_raw_parts(sd.remap_ptr as *const i32, sd.remap_len as usize)
                        };
                        let mut mapped = AcVec::new_in(allocator.clone());
                        if let ColBuffer::Fixed { data, .. } = &part.cols[c] {
                            vec_reserve(&mut mapped, part.row_count)?;
                            let base_ptr = data.as_ptr();
                            for r in 0..part.row_count {
                                // SAFETY: symbol column stores row_count 4-byte i32 keys.
                                let k = unsafe {
                                    ptr::read_unaligned(base_ptr.add(r * 4) as *const i32)
                                };
                                let global_k = if k >= 0 {
                                    let ku = k as usize;
                                    if ku >= remap.len() {
                                        return Err(fmt_err!(
                                            InvalidLayout,
                                            "symbol local key {} out of remap bounds {}",
                                            ku,
                                            remap.len()
                                        ));
                                    }
                                    remap[ku]
                                } else {
                                    k
                                };
                                mapped.push(global_k).map_err(|_| oom_err())?;
                            }
                        }
                        remapped_syms.push(Some(mapped));
                        continue;
                    }
                }
                remapped_syms.push(None);
            }

            if let Some(flag) = cancel_flag {
                if flag.load(Ordering::Relaxed) {
                    return Err(fmt_err!(Unsupported, "direct parquet encode cancelled"));
                }
            }

            let parquet_file_size = write_sorted_partition_parquet(
                part,
                table_name,
                specs,
                ts_col_idx,
                &sym_by_col,
                &remapped_syms,
                Path::new(dest_path),
                *meta_fd,
                compression,
                version,
                &bloom_filter_cols,
                opts,
                inner_parallel,
                cancel_flag,
            )?;

            Ok(PartitionEncodeResult {
                partition_ts: part.partition_ts,
                row_count: part.row_count as i64,
                min_ts: part.min_ts,
                max_ts: part.max_ts,
                parquet_file_size: parquet_file_size as i64,
            })
        };

        if num_parts >= 2 {
            POOL.install(|| validated_targets.par_iter().map(encode_one).collect())
        } else {
            validated_targets.iter().map(encode_one).collect()
        }
    }

    /// Merges multiple per-worker `DirectParquetSink` instances (produced by parallel CSV chunks)
    /// into a single `DirectParquetSink` with partitions sorted ascending by `partition_ts`.
    ///
    /// For each worker `w` and column `c`, if `worker_sym_remaps[w][c]` is `Some(remap)`,
    /// every non-negative local symbol key is remapped to its final global key during copy
    /// (or in-place when only one worker contributed to a partition).
    pub(crate) fn merge_worker_sinks(
        mut workers: Vec<DirectParquetSink>,
        worker_sym_remaps: &[Vec<Option<Vec<i32>>>],
    ) -> ParquetResult<DirectParquetSink> {
        if workers.is_empty() {
            return Err(fmt_err!(InvalidLayout, "cannot merge zero worker sinks"));
        }

        // Release batch scratch buffers on all workers before merging.
        for w in &mut workers {
            w.scratch_ts = AcVec::new_in(w.allocator.clone());
            w.scratch_part_ts = AcVec::new_in(w.allocator.clone());
            w.scratch_indices = AcVec::new_in(w.allocator.clone());
            w.scratch_counts = AcVec::new_in(w.allocator.clone());
            w.scratch_offsets = AcVec::new_in(w.allocator.clone());
            w.scratch_cursors = AcVec::new_in(w.allocator.clone());
            w.scratch_part_ids = AcVec::new_in(w.allocator.clone());
        }

        let allocator = workers[0].allocator.clone();
        let table_name = workers[0].table_name.clone();
        let specs = workers[0].specs.clone();
        let ts_col_idx = workers[0].ts_col_idx;
        let partition_by = workers[0].partition_by;
        let is_nano_ts = workers[0].is_nano_ts;
        let max_valid_ts = workers[0].max_valid_ts;
        let ts_scale_mode = workers[0].ts_scale_mode;

        // Collect all distinct partition timestamps and group worker PartitionBuffers in worker order.
        let mut by_ts: HashMap<i64, Vec<(usize, PartitionBuffer)>> = HashMap::new();
        for (w_idx, mut sink) in workers.into_iter().enumerate() {
            for part in sink.partitions.drain(..) {
                if part.row_count > 0 {
                    by_ts
                        .entry(part.partition_ts)
                        .or_default()
                        .push((w_idx, part));
                }
            }
        }

        let mut part_groups: Vec<(i64, Vec<(usize, PartitionBuffer)>)> =
            by_ts.into_iter().collect();
        part_groups.sort_unstable_by_key(|(ts, _)| *ts);

        let merge_one = |(part_ts, mut contributors): (i64, Vec<(usize, PartitionBuffer)>)|
            -> ParquetResult<PartitionBuffer> {
            if contributors.len() == 1 {
                let (w_idx, mut part) = contributors.pop().unwrap();
                remap_partition_symbols_in_place(&mut part, &worker_sym_remaps[w_idx])?;
                return Ok(part);
            }

            let total_rows: usize = contributors.iter().map(|(_, p)| p.row_count).sum();
            let mut merged = PartitionBuffer::new(part_ts, &specs, &allocator)?;

            // Pre-reserve exact capacity per column across all contributing workers.
            for c in 0..specs.len() {
                match &mut merged.cols[c] {
                    ColBuffer::Timestamps(dst) => {
                        vec_reserve(dst, total_rows)?;
                    }
                    ColBuffer::Fixed { data, elem_size, .. } => {
                        vec_reserve(data, total_rows * *elem_size)?;
                    }
                    ColBuffer::Varchar { aux, data } => {
                        let total_data: usize = contributors
                            .iter()
                            .map(|(_, p)| match &p.cols[c] {
                                ColBuffer::Varchar { data: d, .. } => d.len(),
                                _ => 0,
                            })
                            .sum();
                        if total_data >= VARCHAR_MAX_COLUMN_SIZE {
                            return Err(fmt_err!(
                                InvalidLayout,
                                "varchar column data size exceeds 48-bit limit"
                            ));
                        }
                        vec_reserve(aux, total_rows * VARCHAR_AUX_ENTRY_BYTES)?;
                        vec_reserve(data, total_data)?;
                    }
                    ColBuffer::String { aux, data } | ColBuffer::Binary { aux, data } => {
                        let total_data: usize = contributors
                            .iter()
                            .map(|(_, p)| match &p.cols[c] {
                                ColBuffer::String { data: d, .. }
                                | ColBuffer::Binary { data: d, .. } => d.len(),
                                _ => 0,
                            })
                            .sum();
                        vec_reserve(aux, total_rows)?;
                        vec_reserve(data, total_data)?;
                    }
                }
            }

            for (w_idx, part) in contributors {
                let first_ts = match &part.cols[ts_col_idx] {
                    ColBuffer::Timestamps(ts) => ts[0],
                    _ => part.min_ts,
                };
                if merged.row_count > 0 && first_ts < merged.last_ts {
                    merged.is_sorted = false;
                }
                merged.is_sorted &= part.is_sorted;
                if part.min_ts < merged.min_ts {
                    merged.min_ts = part.min_ts;
                }
                if part.max_ts > merged.max_ts {
                    merged.max_ts = part.max_ts;
                }
                merged.last_ts = part.last_ts;
                merged.row_count += part.row_count;

                let sym_remaps = &worker_sym_remaps[w_idx];
                for (c, src_col) in part.cols.into_iter().enumerate() {
                    match (&mut merged.cols[c], src_col) {
                        (ColBuffer::Timestamps(dst), ColBuffer::Timestamps(src)) => {
                            vec_extend_slice(dst, &src)?;
                        }
                        (
                            ColBuffer::Fixed { data: dst, .. },
                            ColBuffer::Fixed { data: src, .. },
                        ) => {
                            if let Some(Some(remap)) = sym_remaps.get(c) {
                                let count = src.len() / 4;
                                let old_len = dst.len();
                                vec_reserve(dst, src.len())?;
                                // SAFETY: reserved `src.len()` bytes; `src` has `count` i32 keys.
                                unsafe {
                                    let sp = src.as_ptr();
                                    let dp = dst.as_mut_ptr().add(old_len);
                                    for r in 0..count {
                                        let k = ptr::read_unaligned(sp.add(r * 4) as *const i32);
                                        let out_k = if k >= 0 {
                                            let ku = k as usize;
                                            if ku >= remap.len() {
                                                return Err(fmt_err!(
                                                    InvalidLayout,
                                                    "symbol local key {} out of remap bounds {}",
                                                    ku,
                                                    remap.len()
                                                ));
                                            }
                                            remap[ku]
                                        } else {
                                            k
                                        };
                                        ptr::write_unaligned(dp.add(r * 4) as *mut i32, out_k);
                                    }
                                    dst.set_len(old_len + src.len());
                                }
                            } else {
                                vec_extend_slice(dst, &src)?;
                            }
                        }
                        (
                            ColBuffer::Varchar { aux: dst_aux, data: dst_data },
                            ColBuffer::Varchar { aux: src_aux, data: src_data },
                        ) => {
                            let dst_data_base = dst_data.len() as i64;
                            if !src_data.is_empty() {
                                vec_extend_slice(dst_data, &src_data)?;
                            }
                            let aux_bytes = src_aux.len();
                            let old_aux_len = dst_aux.len();
                            vec_reserve(dst_aux, aux_bytes)?;
                            // SAFETY: reserved `aux_bytes`.
                            unsafe {
                                dst_aux.set_len(old_aux_len + aux_bytes);
                                shift_copy_varchar_aux(
                                    &src_aux,
                                    &mut dst_aux[old_aux_len..old_aux_len + aux_bytes],
                                    dst_data_base,
                                );
                            }
                        }
                        (
                            ColBuffer::String { aux: dst_aux, data: dst_data },
                            ColBuffer::String { aux: src_aux, data: src_data },
                        )
                        | (
                            ColBuffer::Binary { aux: dst_aux, data: dst_data },
                            ColBuffer::Binary { aux: src_aux, data: src_data },
                        ) => {
                            let dst_data_base = dst_data.len() as i64;
                            if !src_data.is_empty() {
                                vec_extend_slice(dst_data, &src_data)?;
                            }
                            let row_n = src_aux.len().saturating_sub(1);
                            let old_aux_len = dst_aux.len();
                            vec_reserve(dst_aux, row_n)?;
                            // SAFETY: reserved `row_n` entries; `src_aux.len() == row_n + 1`.
                            unsafe {
                                dst_aux.set_len(old_aux_len + row_n);
                                shift_copy_i64_aux(
                                    &src_aux[1..],
                                    &mut dst_aux[old_aux_len..old_aux_len + row_n],
                                    dst_data_base,
                                );
                            }
                        }
                        _ => {
                            return Err(fmt_err!(
                                InvalidLayout,
                                "mismatched column buffer variants during worker merge"
                            ));
                        }
                    }
                }
            }

            Ok(merged)
        };

        let merged_parts: Vec<PartitionBuffer> = if part_groups.len() >= 2 {
            POOL.install(|| {
                part_groups
                    .into_par_iter()
                    .map(merge_one)
                    .collect::<ParquetResult<Vec<_>>>()
            })?
        } else {
            part_groups
                .into_iter()
                .map(merge_one)
                .collect::<ParquetResult<Vec<_>>>()?
        };

        let mut partition_map = HashMap::with_capacity(merged_parts.len());
        let mut total_rows = 0usize;
        for (idx, p) in merged_parts.iter().enumerate() {
            partition_map.insert(p.partition_ts, idx);
            total_rows += p.row_count;
        }

        Ok(DirectParquetSink {
            allocator: allocator.clone(),
            table_name,
            specs,
            ts_col_idx,
            partition_by,
            is_nano_ts,
            max_valid_ts,
            ts_scale_mode,
            existing_partitions: HashSet::new(),
            partition_map,
            partitions: merged_parts,
            last_part_ts: i64::MIN,
            last_part_idx: usize::MAX,
            total_rows,
            scratch_ts: AcVec::new_in(allocator.clone()),
            scratch_part_ts: AcVec::new_in(allocator.clone()),
            scratch_indices: AcVec::new_in(allocator.clone()),
            scratch_counts: AcVec::new_in(allocator.clone()),
            scratch_offsets: AcVec::new_in(allocator.clone()),
            scratch_cursors: AcVec::new_in(allocator.clone()),
            scratch_part_ids: AcVec::new_in(allocator),
        })
    }

    /// Sorts (when out-of-order) and writes all buffered partitions in parallel directly into
    /// QuestDB native `.attachable` partition directories (`<colName>.d` and `.i` files).
    /// Consumes the internal partition buffers progressively so memory is released per partition.
    pub(crate) fn write_all_native_partitions(
        &mut self,
        targets: &[NativePartitionTarget],
        cancel_flag: Option<&AtomicBool>,
    ) -> ParquetResult<Vec<PartitionEncodeResult>> {
        if targets.len() != self.partitions.len() {
            return Err(fmt_err!(
                InvalidLayout,
                "native target count {} does not match partition count {}",
                targets.len(),
                self.partitions.len()
            ));
        }

        self.scratch_ts = AcVec::new_in(self.allocator.clone());
        self.scratch_part_ts = AcVec::new_in(self.allocator.clone());
        self.scratch_indices = AcVec::new_in(self.allocator.clone());
        self.scratch_counts = AcVec::new_in(self.allocator.clone());
        self.scratch_offsets = AcVec::new_in(self.allocator.clone());
        self.scratch_cursors = AcVec::new_in(self.allocator.clone());
        self.scratch_part_ids = AcVec::new_in(self.allocator.clone());

        let mut owned_parts: Vec<Option<PartitionBuffer>> = std::mem::take(&mut self.partitions)
            .into_iter()
            .map(Some)
            .collect();
        self.partition_map.clear();
        self.last_part_idx = usize::MAX;

        let mut work_items: Vec<(PartitionBuffer, std::path::PathBuf)> =
            Vec::with_capacity(targets.len());
        for t in targets {
            let part = owned_parts
                .get_mut(t.partition_idx)
                .and_then(Option::take)
                .ok_or_else(|| {
                    fmt_err!(
                        InvalidLayout,
                        "invalid or duplicate native partition_idx {}",
                        t.partition_idx
                    )
                })?;
            work_items.push((part, t.dest_dir.clone()));
        }

        let specs = &self.specs;
        let ts_col_idx = self.ts_col_idx;
        let allocator = &self.allocator;
        let num_parts = work_items.len();

        let write_one = |(mut part, dest_dir): (PartitionBuffer, std::path::PathBuf)|
            -> ParquetResult<PartitionEncodeResult> {
            if let Some(flag) = cancel_flag {
                if flag.load(Ordering::Relaxed) {
                    return Err(fmt_err!(Unsupported, "native partition write cancelled"));
                }
            }

            part.sort_if_needed(ts_col_idx, allocator)?;

            if let Some(flag) = cancel_flag {
                if flag.load(Ordering::Relaxed) {
                    return Err(fmt_err!(Unsupported, "native partition write cancelled"));
                }
            }

            std::fs::create_dir_all(&dest_dir)
                .map_err(ParquetError::from)
                .with_context(|_| {
                    format!(
                        "could not create attachable partition directory '{}'",
                        dest_dir.display()
                    )
                })?;

            for (spec, col_buf) in specs.iter().zip(part.cols.iter()) {
                let d_path = dest_dir.join(format!("{}.d", spec.name));
                match col_buf {
                    ColBuffer::Timestamps(ts) => {
                        // SAFETY: `[i64]` has contiguous little-endian representation.
                        let bytes = unsafe {
                            slice::from_raw_parts(
                                ts.as_ptr() as *const u8,
                                ts.len() * std::mem::size_of::<i64>(),
                            )
                        };
                        write_file_all(&d_path, bytes)?;
                    }
                    ColBuffer::Fixed { data, .. } => {
                        write_file_all(&d_path, data)?;
                    }
                    ColBuffer::Varchar { aux, data } => {
                        let i_path = dest_dir.join(format!("{}.i", spec.name));
                        write_file_all(&d_path, data)?;
                        write_file_all(&i_path, aux)?;
                    }
                    ColBuffer::String { aux, data } | ColBuffer::Binary { aux, data } => {
                        let i_path = dest_dir.join(format!("{}.i", spec.name));
                        write_file_all(&d_path, data)?;
                        // SAFETY: `[i64]` has contiguous little-endian representation.
                        let aux_bytes = unsafe {
                            slice::from_raw_parts(
                                aux.as_ptr() as *const u8,
                                aux.len() * std::mem::size_of::<i64>(),
                            )
                        };
                        write_file_all(&i_path, aux_bytes)?;
                    }
                }
            }

            let result = PartitionEncodeResult {
                partition_ts: part.partition_ts,
                row_count: part.row_count as i64,
                min_ts: part.min_ts,
                max_ts: part.max_ts,
                parquet_file_size: 0,
            };
            drop(part);
            Ok(result)
        };

        if num_parts >= 2 {
            POOL.install(|| work_items.into_par_iter().map(write_one).collect())
        } else {
            work_items.into_iter().map(write_one).collect()
        }
    }
}

/// Target directory descriptor for writing one native `.attachable` partition directly from Rust.
#[derive(Clone, Debug)]
pub struct NativePartitionTarget {
    pub partition_idx: usize,
    pub dest_dir: std::path::PathBuf,
}

fn remap_partition_symbols_in_place(
    part: &mut PartitionBuffer,
    sym_remaps: &[Option<Vec<i32>>],
) -> ParquetResult<()> {
    for (c, remap_opt) in sym_remaps.iter().enumerate() {
        let Some(remap) = remap_opt else {
            continue;
        };
        if let ColBuffer::Fixed { data, .. } = &mut part.cols[c] {
            let base_ptr = data.as_mut_ptr();
            for r in 0..part.row_count {
                // SAFETY: symbol column stores `row_count` 4-byte i32 keys.
                let cell_ptr = unsafe { base_ptr.add(r * 4) as *mut i32 };
                let k = unsafe { ptr::read_unaligned(cell_ptr) };
                if k >= 0 {
                    let ku = k as usize;
                    if ku >= remap.len() {
                        return Err(fmt_err!(
                            InvalidLayout,
                            "symbol local key {} out of remap bounds {}",
                            ku,
                            remap.len()
                        ));
                    }
                    unsafe { ptr::write_unaligned(cell_ptr, remap[ku]) };
                }
            }
        }
    }
    Ok(())
}

fn write_file_all(path: &Path, bytes: &[u8]) -> ParquetResult<()> {
    let mut file = File::create(path)
        .map_err(ParquetError::from)
        .with_context(|_| format!("could not create native column file '{}'", path.display()))?;
    if !bytes.is_empty() {
        file.write_all(bytes)
            .map_err(ParquetError::from)
            .with_context(|_| format!("could not write native column file '{}'", path.display()))?;
    }
    Ok(())
}

#[allow(clippy::too_many_arguments)]
fn write_sorted_partition_parquet(
    part: &PartitionBuffer,
    table_name: &str,
    specs: &[ColSpec],
    ts_col_idx: usize,
    sym_by_col: &[Option<SymbolEncodeDesc>],
    remapped_syms: &[Option<AcVec<i32>>],
    dest_path: &Path,
    parquet_meta_fd: i32,
    compression: parquet2::compression::CompressionOptions,
    version: parquet2::write::Version,
    bloom_filter_cols: &HashSet<usize>,
    opts: DirectEncodeOptions,
    parallel: bool,
    cancel_flag: Option<&AtomicBool>,
) -> ParquetResult<u64> {
    let mut columns = Vec::with_capacity(specs.len());
    for (i, (spec, buf)) in specs.iter().zip(part.cols.iter()).enumerate() {
        // SAFETY: `specs`, `part`, and `remapped_syms` outlive the `Partition` struct created and consumed within this function.
        let name_static: &'static str =
            unsafe { std::mem::transmute::<&str, &'static str>(spec.name.as_str()) };
        let (primary_data, secondary_data, symbol_offsets, not_null_hint): (
            &'static [u8],
            &'static [u8],
            &'static [u64],
            bool,
        ) = match buf {
            ColBuffer::Timestamps(data) => {
                let prim = if data.is_empty() {
                    &[]
                } else {
                    unsafe { slice::from_raw_parts(data.as_ptr() as *const u8, data.len() * 8) }
                };
                (prim, &[], &[], true)
            }
            ColBuffer::Fixed { data, .. } => {
                let prim = if let Some(ref remapped) = remapped_syms[i] {
                    if remapped.is_empty() {
                        &[]
                    } else {
                        unsafe {
                            slice::from_raw_parts(
                                remapped.as_ptr() as *const u8,
                                remapped.len() * 4,
                            )
                        }
                    }
                } else if data.is_empty() {
                    &[]
                } else {
                    unsafe { slice::from_raw_parts(data.as_ptr(), data.len()) }
                };
                if spec.col_type.tag() == ColumnTypeTag::Symbol {
                    let sd = sym_by_col[i].ok_or_else(|| {
                        fmt_err!(
                            InvalidLayout,
                            "missing SymbolEncodeDesc for column {}",
                            spec.name
                        )
                    })?;
                    let sym_vals = if sd.values_ptr == 0 || sd.values_size == 0 {
                        &[]
                    } else {
                        unsafe {
                            slice::from_raw_parts(
                                sd.values_ptr as *const u8,
                                sd.values_size as usize,
                            )
                        }
                    };
                    let sym_offs = if sd.offsets_ptr == 0 || sd.symbol_count == 0 {
                        &[]
                    } else {
                        unsafe {
                            slice::from_raw_parts(
                                sd.offsets_ptr as *const u64,
                                sd.symbol_count as usize,
                            )
                        }
                    };
                    (prim, sym_vals, sym_offs, sd.not_null_hint != 0)
                } else {
                    (prim, &[], &[], spec.is_designated_timestamp)
                }
            }
            ColBuffer::Varchar { aux, data } => {
                let prim = if data.is_empty() {
                    &[]
                } else {
                    unsafe { slice::from_raw_parts(data.as_ptr(), data.len()) }
                };
                let sec = unsafe { slice::from_raw_parts(aux.as_ptr(), aux.len()) };
                (prim, sec, &[], false)
            }
            ColBuffer::String { aux, data } | ColBuffer::Binary { aux, data } => {
                let prim = if data.is_empty() {
                    &[]
                } else {
                    unsafe { slice::from_raw_parts(data.as_ptr(), data.len()) }
                };
                // Pass exactly row_count 8-byte start offsets (the N+1 sentinel is unused by encoder).
                let sec =
                    unsafe { slice::from_raw_parts(aux.as_ptr() as *const u8, part.row_count * 8) };
                (prim, sec, &[], false)
            }
        };

        columns.push(Column {
            id: spec.col_id,
            name: name_static,
            data_type: spec.col_type,
            row_count: part.row_count,
            column_top: 0,
            primary_data,
            secondary_data,
            symbol_offsets,
            designated_timestamp: i == ts_col_idx,
            not_null_hint,
            strided_timestamp_16: false,
            designated_timestamp_ascending: true,
            parquet_encoding_config: ParquetEncodingConfig::from_raw(spec.parquet_encoding_config),
            dense_symbol_dictionary: false,
        });
    }

    let partition = Partition { table: table_name.to_string(), columns };
    let mut file = File::create(dest_path)
        .map_err(ParquetError::from)
        .with_context(|_| format!("could not create parquet file {}", dest_path.display()))?;

    let sorting_columns = Some(vec![SortingColumn::new(ts_col_idx as i32, false, false)]);
    let seq_txn = SeqTxn::new(opts.seq_txn);

    let writer = ParquetWriter::new(&mut file)
        .with_version(version)
        .with_compression(compression)
        .with_statistics(opts.statistics_enabled)
        .with_raw_array_encoding(opts.raw_array_encoding)
        .with_row_group_size(opts.row_group_size)
        .with_data_page_size(opts.data_page_size)
        .with_sorting_columns(sorting_columns.clone())
        .with_parallel(parallel)
        .with_bloom_filter_columns(bloom_filter_cols.clone())
        .with_bloom_filter_fpp(opts.bloom_filter_fpp)
        .with_min_compression_ratio(opts.min_compression_ratio)
        .with_squash_tracker(-1)
        .with_seq_txn(seq_txn);

    let (schema, additional_meta) =
        to_parquet_schema(&partition, opts.raw_array_encoding, -1, seq_txn)?;
    let encodings = to_encodings(&partition);
    let compressions = to_compressions(&partition);
    let mut chunked = writer.chunked_with_compressions(schema, encodings, compressions)?;
    if parquet_meta_fd >= 0 {
        chunked.track_chunk_ascii();
    }
    chunked.write_chunk_cancellable(&partition, cancel_flag)?;
    let parquet_file_size = chunked
        .finish(additional_meta)
        .with_context(|_| "ParquetWriter::finish failed".to_string())?;

    if let Some(flag) = cancel_flag {
        if flag.load(Ordering::Relaxed) {
            return Err(fmt_err!(Unsupported, "direct parquet encode cancelled"));
        }
    }

    if parquet_meta_fd >= 0 {
        let footer_offset = chunked.parquet_footer_offset();
        let footer_length = parquet_file_size
            .checked_sub(footer_offset)
            .and_then(|v| v.checked_sub(8))
            .ok_or_else(|| {
                fmt_err!(
                    InvalidLayout,
                    "parquet footer offset {} exceeds file size {}",
                    footer_offset,
                    parquet_file_size
                )
            })? as u32;
        let col_infos = build_column_infos_from_partition(
            &partition,
            chunked.schema().columns(),
            sorting_columns.as_deref(),
        );
        let sorting_col_indices = [ts_col_idx as u32];
        let (parquet_meta_bytes, _meta_footer_off) =
            crate::parquet_metadata::convert::generate_parquet_metadata_with_dedup_sorts(
                &col_infos,
                chunked.row_groups(),
                ts_col_idx as i32,
                &sorting_col_indices,
                footer_offset,
                footer_length,
                chunked.bloom_bitsets(),
                None,
                0,
                -1,
                seq_txn,
                true,
                &[],
                chunked.chunk_ascii(),
            )
            .with_context(|_| "generate_parquet_metadata failed".to_string())?;

        // ManuallyDrop ensures Rust never closes the fd — Java owns it.
        let mut meta_file: ManuallyDrop<File> =
            ManuallyDrop::new(unsafe { File::from_raw_fd_i32(parquet_meta_fd) });
        meta_file
            .write_all(&parquet_meta_bytes)
            .map_err(ParquetError::from)
            .with_context(|_| "could not write _pm file".to_string())?;
    }

    Ok(parquet_file_size)
}

// ---------------------------------------------------------------------------
// JNI Entry Points (io.questdb.griffin.batch.ParquetPartitionSink)
// ---------------------------------------------------------------------------

#[cfg(feature = "jni-exports")]
mod jni_bridge {
    use super::*;
    use jni::objects::{JClass, JObject};
    use jni::sys::{jboolean, jdouble, jint, jlong, JNI_FALSE, JNI_TRUE};
    use jni::JNIEnv;
    use std::panic::{catch_unwind, AssertUnwindSafe};
    use std::sync::{Arc, Condvar, Mutex};
    use std::time::Duration;

    #[no_mangle]
    pub extern "system" fn Java_io_questdb_griffin_batch_ParquetPartitionSink_nativeCreate(
        mut env: JNIEnv,
        _class: JClass,
        allocator_ptr: *const QdbAllocator,
        table_name_ptr: *const u8,
        table_name_len: jint,
        col_count: jint,
        col_names_ptr: *const u8,
        col_names_len: jint,
        col_meta_ptr: *const i64,
        ts_col_idx: jint,
        partition_by: jint,
        is_nano_ts: jboolean,
        ts_scale_mode: jint,
        existing_partitions_ptr: *const i64,
        existing_partitions_count: jint,
    ) -> *mut DirectParquetSink {
        let env = &mut env;
        let create = || -> ParquetResult<DirectParquetSink> {
            if allocator_ptr.is_null() {
                return Err(fmt_err!(InvalidLayout, "allocator pointer is null"));
            }
            if col_count <= 0 {
                return Err(fmt_err!(InvalidLayout, "col_count must be positive"));
            }
            if ts_col_idx < 0 || ts_col_idx >= col_count {
                return Err(fmt_err!(
                    InvalidLayout,
                    "ts_col_idx {} out of range [0..{})",
                    ts_col_idx,
                    col_count
                ));
            }
            if table_name_len < 0 || (table_name_len > 0 && table_name_ptr.is_null()) {
                return Err(fmt_err!(InvalidLayout, "invalid table_name pointer/length"));
            }
            if col_names_len < 0 || (col_names_len > 0 && col_names_ptr.is_null()) {
                return Err(fmt_err!(InvalidLayout, "invalid col_names pointer/length"));
            }
            if col_meta_ptr.is_null() {
                return Err(fmt_err!(InvalidLayout, "col_meta_ptr is null"));
            }
            if existing_partitions_count < 0
                || (existing_partitions_count > 0 && existing_partitions_ptr.is_null())
            {
                return Err(fmt_err!(
                    InvalidLayout,
                    "invalid existing_partitions pointer/count"
                ));
            }

            // SAFETY: Java passes valid pointers for the duration of the JNI call.
            let allocator = unsafe { &*allocator_ptr }.clone();
            let table_name_bytes = if table_name_len == 0 {
                &[]
            } else {
                unsafe { slice::from_raw_parts(table_name_ptr, table_name_len as usize) }
            };
            let table_name = std::str::from_utf8(table_name_bytes)
                .map_err(|e| fmt_err!(InvalidLayout, "invalid table name utf8: {}", e))?
                .to_string();

            let col_names_bytes = if col_names_len == 0 {
                &[]
            } else {
                unsafe { slice::from_raw_parts(col_names_ptr, col_names_len as usize) }
            };
            // Per column, 4 i64s in col_meta_ptr: [name_byte_len, col_id, col_type, encoding_and_flags]
            // where encoding_and_flags low 32 bits = parquetEncodingConfig, bit 32 = isBloomFilter.
            let col_meta = unsafe { slice::from_raw_parts(col_meta_ptr, (col_count as usize) * 4) };
            let mut specs = Vec::with_capacity(col_count as usize);
            let mut name_pos = 0usize;
            for i in 0..col_count as usize {
                let raw_name_len = col_meta[i * 4];
                if raw_name_len < 0 {
                    return Err(fmt_err!(
                        InvalidLayout,
                        "negative column name length {}",
                        raw_name_len
                    ));
                }
                let name_len = raw_name_len as usize;
                let col_id = col_meta[i * 4 + 1] as i32;
                let col_type_code = col_meta[i * 4 + 2] as i32;
                let enc_and_flags = col_meta[i * 4 + 3] as u64;
                let parquet_encoding_config = enc_and_flags as i32;
                let is_bloom_filter = ((enc_and_flags >> 32) & 1) != 0;

                let name_end = name_pos
                    .checked_add(name_len)
                    .ok_or_else(|| fmt_err!(InvalidLayout, "column name slice overflow"))?;
                if name_end > col_names_bytes.len() {
                    return Err(fmt_err!(InvalidLayout, "column name slice out of bounds"));
                }
                let name = std::str::from_utf8(&col_names_bytes[name_pos..name_end])
                    .map_err(|e| fmt_err!(InvalidLayout, "invalid column name utf8: {}", e))?
                    .to_string();
                name_pos = name_end;

                let col_type: ColumnType = (col_type_code
                    & crate::parquet_write::schema::COLUMN_TYPE_ID_MASK)
                    .try_into()?;
                let fixed_size = col_type.tag().fixed_size().unwrap_or(0);
                specs.push(ColSpec {
                    name,
                    col_id,
                    col_type,
                    parquet_encoding_config,
                    is_bloom_filter,
                    is_designated_timestamp: i == ts_col_idx as usize,
                    fixed_size,
                });
            }

            let mut existing = HashSet::with_capacity(existing_partitions_count as usize);
            if existing_partitions_count > 0 {
                // SAFETY: caller guarantees existing_partitions_count i64s at pointer.
                let slice = unsafe {
                    slice::from_raw_parts(
                        existing_partitions_ptr,
                        existing_partitions_count as usize,
                    )
                };
                for &p in slice {
                    existing.insert(p);
                }
            }

            DirectParquetSink::new(
                allocator,
                table_name,
                specs,
                ts_col_idx as usize,
                partition_by,
                is_nano_ts != 0,
                ts_scale_mode,
                existing,
            )
        };

        match create() {
            Ok(sink) => Box::into_raw(Box::new(sink)),
            Err(mut err) => {
                err.add_context("error in ParquetPartitionSink.nativeCreate");
                err.into_cairo_exception().throw(env)
            }
        }
    }

    #[no_mangle]
    pub extern "system" fn Java_io_questdb_griffin_batch_ParquetPartitionSink_nativeDestroy(
        _env: JNIEnv,
        _class: JClass,
        sink_ptr: *mut DirectParquetSink,
    ) {
        if !sink_ptr.is_null() {
            // SAFETY: created by Box::into_raw in nativeCreate and destroyed once.
            let _ = unsafe { Box::from_raw(sink_ptr) };
        }
    }

    #[no_mangle]
    pub extern "system" fn Java_io_questdb_griffin_batch_ParquetPartitionSink_nativeAppendBatch(
        mut env: JNIEnv,
        _class: JClass,
        sink_ptr: *mut DirectParquetSink,
        descs_ptr: *const ColumnDesc,
        col_count: jint,
        row_count: jint,
    ) -> jint {
        let env = &mut env;
        if sink_ptr.is_null() || descs_ptr.is_null() || col_count <= 0 || row_count < 0 {
            let err = fmt_err!(InvalidLayout, "invalid arguments to nativeAppendBatch");
            return err.into_cairo_exception().throw(env);
        }
        // SAFETY: Java passes valid pointers for the duration of the JNI call.
        let sink = unsafe { &mut *sink_ptr };
        let descs = unsafe { slice::from_raw_parts(descs_ptr, col_count as usize) };
        match sink.append_batch(descs, row_count as usize) {
            Ok(status) => status,
            Err(mut err) => {
                err.add_context("error in ParquetPartitionSink.nativeAppendBatch");
                err.into_cairo_exception().throw(env)
            }
        }
    }

    #[no_mangle]
    pub extern "system" fn Java_io_questdb_griffin_batch_ParquetPartitionSink_nativeGetPartitionCount(
        _env: JNIEnv,
        _class: JClass,
        sink_ptr: *const DirectParquetSink,
    ) -> jint {
        if sink_ptr.is_null() {
            return 0;
        }
        // SAFETY: valid sink pointer.
        unsafe { (*sink_ptr).partition_count() as jint }
    }

    #[no_mangle]
    pub extern "system" fn Java_io_questdb_griffin_batch_ParquetPartitionSink_nativeGetTotalRows(
        _env: JNIEnv,
        _class: JClass,
        sink_ptr: *const DirectParquetSink,
    ) -> jlong {
        if sink_ptr.is_null() {
            return 0;
        }
        // SAFETY: valid sink pointer.
        unsafe { (*sink_ptr).total_rows() as jlong }
    }

    /// Writes `4 * partition_count` longs into `out_ptr`: `[partition_ts, row_count, min_ts, max_ts]` per partition.
    #[no_mangle]
    pub extern "system" fn Java_io_questdb_griffin_batch_ParquetPartitionSink_nativeGetPartitionSummaries(
        mut env: JNIEnv,
        _class: JClass,
        sink_ptr: *const DirectParquetSink,
        out_ptr: *mut i64,
        capacity: jint,
    ) -> jint {
        let env = &mut env;
        if sink_ptr.is_null() || out_ptr.is_null() || capacity < 0 {
            let err = fmt_err!(
                InvalidLayout,
                "invalid arguments to nativeGetPartitionSummaries"
            );
            return err.into_cairo_exception().throw(env);
        }
        // SAFETY: caller provides out_ptr with capacity * 4 i64s.
        let sink = unsafe { &*sink_ptr };
        let count = sink.partition_count().min(capacity as usize);
        let out = unsafe { slice::from_raw_parts_mut(out_ptr, count * 4) };
        for i in 0..count {
            if let Some((pts, rows, min_ts, max_ts)) = sink.partition_summary(i) {
                out[i * 4] = pts;
                out[i * 4 + 1] = rows as i64;
                out[i * 4 + 2] = min_ts;
                out[i * 4 + 3] = max_ts;
            }
        }
        count as jint
    }

    /// Writes 4 longs into `out_ptr`: `[data_ptr, data_len, aux_ptr, aux_len]` for fallback drain.
    #[no_mangle]
    pub extern "system" fn Java_io_questdb_griffin_batch_ParquetPartitionSink_nativeGetColumnBuffers(
        mut env: JNIEnv,
        _class: JClass,
        sink_ptr: *const DirectParquetSink,
        part_idx: jint,
        col_idx: jint,
        out_ptr: *mut i64,
    ) {
        let env = &mut env;
        if sink_ptr.is_null() || out_ptr.is_null() || part_idx < 0 || col_idx < 0 {
            let err = fmt_err!(InvalidLayout, "invalid arguments to nativeGetColumnBuffers");
            err.into_cairo_exception().throw::<()>(env);
            return;
        }
        // SAFETY: valid sink and 4-long output buffer.
        let sink = unsafe { &*sink_ptr };
        match sink.column_buffer_ptrs(part_idx as usize, col_idx as usize) {
            Some(ptrs) => unsafe {
                let out = slice::from_raw_parts_mut(out_ptr, 4);
                out[0] = ptrs[0] as i64;
                out[1] = ptrs[1] as i64;
                out[2] = ptrs[2] as i64;
                out[3] = ptrs[3] as i64;
            },
            None => {
                let err = fmt_err!(
                    InvalidLayout,
                    "partition {} or column {} out of bounds",
                    part_idx,
                    col_idx
                );
                err.into_cairo_exception().throw::<()>(env);
            }
        }
    }

    #[no_mangle]
    pub extern "system" fn Java_io_questdb_griffin_batch_ParquetPartitionSink_nativeEncodeAll(
        mut env: JNIEnv,
        _class: JClass,
        sink_ptr: *mut DirectParquetSink,
        targets_ptr: *const PartitionEncodeTarget,
        target_count: jint,
        symbol_descs_ptr: *const SymbolEncodeDesc,
        symbol_desc_count: jint,
        compression_codec: jlong,
        statistics_enabled: jboolean,
        raw_array_encoding: jboolean,
        row_group_size: jlong,
        data_page_size: jlong,
        version: jint,
        bloom_filter_fpp: jdouble,
        min_compression_ratio: jdouble,
        seq_txn: jlong,
        circuit_breaker: JObject,
        results_out_ptr: *mut PartitionEncodeResult,
    ) -> jboolean {
        let env = &mut env;
        if sink_ptr.is_null()
            || target_count < 0
            || symbol_desc_count < 0
            || (target_count > 0 && (targets_ptr.is_null() || results_out_ptr.is_null()))
            || (symbol_desc_count > 0 && symbol_descs_ptr.is_null())
        {
            let mut err = fmt_err!(InvalidLayout, "invalid arguments to nativeEncodeAll");
            err.add_context("error in ParquetPartitionSink.nativeEncodeAll");
            err.into_cairo_exception().throw::<()>(env);
            return JNI_FALSE;
        }
        if target_count == 0 {
            return JNI_TRUE;
        }

        let opts = DirectEncodeOptions {
            compression_codec,
            statistics_enabled: statistics_enabled != 0,
            raw_array_encoding: raw_array_encoding != 0,
            row_group_size: if row_group_size > 0 {
                Some(row_group_size as usize)
            } else {
                None
            },
            data_page_size: if data_page_size > 0 {
                Some(data_page_size as usize)
            } else {
                None
            },
            version,
            bloom_filter_fpp,
            min_compression_ratio,
            seq_txn,
        };

        let result: ParquetResult<Vec<PartitionEncodeResult>> = if circuit_breaker.is_null() {
            // SAFETY: Java passes valid pointers for the duration of the JNI call.
            let sink = unsafe { &mut *sink_ptr };
            let targets = unsafe { slice::from_raw_parts(targets_ptr, target_count as usize) };
            let sym_descs = if symbol_desc_count == 0 {
                &[]
            } else {
                unsafe { slice::from_raw_parts(symbol_descs_ptr, symbol_desc_count as usize) }
            };
            sink.encode_all_partitions(targets, sym_descs, opts, None)
        } else {
            // Check circuit breaker upfront before launching parallel workers.
            let pre_tripped = match env.call_method(&circuit_breaker, "checkIfTripped", "()Z", &[])
            {
                Ok(val) => val.z().unwrap_or(false),
                Err(_) => return JNI_FALSE,
            };
            if pre_tripped {
                return JNI_FALSE;
            }

            type EncodeDoneState = Arc<(
                Mutex<Option<ParquetResult<Vec<PartitionEncodeResult>>>>,
                Condvar,
            )>;

            let cancel_flag = Arc::new(AtomicBool::new(false));
            let done: EncodeDoneState = Arc::new((Mutex::new(None), Condvar::new()));

            let sink_addr = sink_ptr as usize;
            let targets_addr = targets_ptr as usize;
            let t_count = target_count as usize;
            let sym_addr = symbol_descs_ptr as usize;
            let s_count = symbol_desc_count as usize;
            let flag_worker = Arc::clone(&cancel_flag);
            let done_worker = Arc::clone(&done);

            // Spawn encode onto rayon POOL while the JNI thread polls `circuit_breaker.checkIfTripped()`.
            // This function unconditionally waits until `done` is populated before returning, so all
            // raw pointers remain valid and exclusively borrowed for the worker's entire lifetime.
            POOL.spawn(move || {
                let res = catch_unwind(AssertUnwindSafe(|| {
                    let sink = unsafe { &mut *(sink_addr as *mut DirectParquetSink) };
                    let targets = unsafe {
                        slice::from_raw_parts(targets_addr as *const PartitionEncodeTarget, t_count)
                    };
                    let sym_descs = if s_count == 0 {
                        &[]
                    } else {
                        unsafe {
                            slice::from_raw_parts(sym_addr as *const SymbolEncodeDesc, s_count)
                        }
                    };
                    sink.encode_all_partitions(targets, sym_descs, opts, Some(&flag_worker))
                }))
                .unwrap_or_else(|_| {
                    Err(fmt_err!(
                        InvalidLayout,
                        "panic inside direct parquet encode worker"
                    ))
                });
                let (lock, cvar) = &*done_worker;
                let mut guard = lock.lock().unwrap_or_else(|e| e.into_inner());
                *guard = Some(res);
                cvar.notify_one();
            });

            let (lock, cvar) = &*done;
            let mut has_java_exception = false;
            let mut guard = lock.lock().unwrap_or_else(|e| e.into_inner());
            while guard.is_none() {
                let (g, _) = cvar
                    .wait_timeout(guard, Duration::from_millis(5))
                    .unwrap_or_else(|e| e.into_inner());
                guard = g;
                if guard.is_none() && !has_java_exception && !cancel_flag.load(Ordering::Relaxed) {
                    drop(guard);
                    match env.call_method(&circuit_breaker, "checkIfTripped", "()Z", &[]) {
                        Ok(val) => {
                            if val.z().unwrap_or(false) {
                                cancel_flag.store(true, Ordering::Release);
                            }
                        }
                        Err(_) => {
                            has_java_exception = true;
                            cancel_flag.store(true, Ordering::Release);
                        }
                    }
                    guard = lock.lock().unwrap_or_else(|e| e.into_inner());
                }
            }
            let worker_res = guard.take().unwrap();
            drop(guard);

            if has_java_exception || env.exception_check().unwrap_or(false) {
                return JNI_FALSE;
            }
            if cancel_flag.load(Ordering::Acquire) {
                return JNI_FALSE;
            }
            worker_res
        };

        match result {
            Ok(results) => {
                // SAFETY: Java allocates target_count PartitionEncodeResult entries at results_out_ptr.
                let out = unsafe { slice::from_raw_parts_mut(results_out_ptr, results.len()) };
                out.copy_from_slice(&results);
                JNI_TRUE
            }
            Err(mut err) => {
                err.add_context("error in ParquetPartitionSink.nativeEncodeAll");
                err.into_cairo_exception().throw::<()>(env);
                JNI_FALSE
            }
        }
    }
}

// ---------------------------------------------------------------------------
// Comprehensive Unit Tests
// ---------------------------------------------------------------------------

#[cfg(test)]
mod tests {
    use super::*;
    use crate::allocator::TestAllocatorState;
    use qdb_core::col_type::QDB_TIMESTAMP_NS_COLUMN_TYPE_FLAG;

    fn make_ts_micro_type() -> ColumnType {
        ColumnType::new(ColumnTypeTag::Timestamp, 0)
    }

    fn make_ts_nano_type() -> ColumnType {
        ColumnType::new(ColumnTypeTag::Timestamp, QDB_TIMESTAMP_NS_COLUMN_TYPE_FLAG)
    }

    fn fixed_desc(col_type: ColumnType, ptr: *const u8, len: usize) -> ColumnDesc {
        ColumnDesc {
            layout: LAYOUT_FIXED,
            col_type: col_type.code(),
            data_ptr: ptr as u64,
            data_size: len as u64,
            aux_ptr: 0,
            aux_size: 0,
            index_ptr: 0,
            identity_start: 0,
            identity_step: 1,
            errors_ptr: 0,
            error_count: 0,
            symbols_or_dict: 0,
            slice_pages: 0,
            slice_pages_count: 0,
        }
    }

    #[test]
    fn test_simd_fixed_grid_division_exactness_micro_and_nano() {
        let test_units_micro = [
            (PARTITION_BY_MINUTE_5, 5 * MINUTE_MICROS, 0u64),
            (PARTITION_BY_MINUTE_10, 10 * MINUTE_MICROS, 0u64),
            (PARTITION_BY_MINUTE_15, 15 * MINUTE_MICROS, 0u64),
            (PARTITION_BY_MINUTE_20, 20 * MINUTE_MICROS, 0u64),
            (PARTITION_BY_MINUTE_30, 30 * MINUTE_MICROS, 0u64),
            (PARTITION_BY_HOUR, HOUR_MICROS, 0u64),
            (PARTITION_BY_DAY, DAY_MICROS, 0u64),
            (PARTITION_BY_WEEK, WEEK_MICROS, WEEK_OFFSET_MICROS),
        ];

        for (pb, unit, offset) in test_units_micro {
            let mut ts = Vec::new();
            for &base in &[
                0i64,
                1,
                unit as i64 - 1,
                unit as i64,
                unit as i64 + 1,
                DAY_MICROS as i64 * 3,
                DAY_MICROS as i64 * 4,
                DAY_MICROS as i64 * 19_723, // 2024-01-01
                DAY_MICROS as i64 * 47_482, // 2100-01-01
                MAX_VALID_TS_MICROS - unit as i64,
                MAX_VALID_TS_MICROS - 1,
                MAX_VALID_TS_MICROS,
            ] {
                if base >= 0 {
                    ts.push(base);
                    if base > 0 {
                        ts.push(base - 1);
                    }
                    if base < MAX_VALID_TS_MICROS {
                        ts.push(base + 1);
                    }
                }
            }
            let mut out = vec![0i64; ts.len()];
            bucket_timestamps_simd(&ts, &mut out, pb, false);
            for (i, &t) in ts.iter().enumerate() {
                let expected = ((((t as u64 + offset) / unit) * unit).wrapping_sub(offset)) as i64;
                assert_eq!(out[i], expected, "micro mismatch for pb={pb}, ts={t}");
            }
        }

        let test_units_nano = [
            (PARTITION_BY_MINUTE_5, 5 * MINUTE_NANOS, 0u64),
            (PARTITION_BY_HOUR, HOUR_NANOS, 0u64),
            (PARTITION_BY_DAY, DAY_NANOS, 0u64),
            (PARTITION_BY_WEEK, WEEK_NANOS, WEEK_OFFSET_NANOS),
        ];

        for (pb, unit, offset) in test_units_nano {
            let ts = vec![
                0i64,
                1,
                unit as i64 - 1,
                unit as i64,
                unit as i64 + 1,
                DAY_NANOS as i64 * 4,
                DAY_NANOS as i64 * 19_723,
                MAX_VALID_TS_NANOS - unit as i64,
                MAX_VALID_TS_NANOS - 1,
                MAX_VALID_TS_NANOS,
                123_456_789_012_345_678,
            ];
            let mut out = vec![0i64; ts.len()];
            bucket_timestamps_simd(&ts, &mut out, pb, true);
            for (i, &t) in ts.iter().enumerate() {
                let expected = ((((t as u64 + offset) / unit) * unit).wrapping_sub(offset)) as i64;
                assert_eq!(out[i], expected, "nano mismatch for pb={pb}, ts={t}");
            }
        }
    }

    #[test]
    fn test_calendar_month_and_year_floor_leap_years() {
        let cases = [
            // (year, month, day, expected_month_start_y_m, expected_year_start_y)
            (1970, 1, 1, (1970, 1), 1970),
            (1970, 1, 31, (1970, 1), 1970),
            (1970, 2, 1, (1970, 2), 1970),
            (2000, 2, 29, (2000, 2), 2000),
            (2000, 3, 1, (2000, 3), 2000),
            (2024, 2, 29, (2024, 2), 2024),
            (2024, 12, 31, (2024, 12), 2024),
            (2100, 2, 28, (2100, 2), 2100),
            (2100, 3, 1, (2100, 3), 2100),
            (9999, 12, 31, (9999, 12), 9999),
        ];
        for (y, m, d, (em_y, em_m), ey) in cases {
            let ts = days_from_civil(y, m, d) * DAY_MICROS as i64 + 123_456;
            let got_m = partition_floor_scalar(ts, PARTITION_BY_MONTH, false);
            let exp_m = days_from_civil(em_y, em_m, 1) * DAY_MICROS as i64;
            assert_eq!(got_m, exp_m, "month mismatch for {y}-{m:02}-{d:02}");

            let got_y = partition_floor_scalar(ts, PARTITION_BY_YEAR, false);
            let exp_y = days_from_civil(ey, 1, 1) * DAY_MICROS as i64;
            assert_eq!(got_y, exp_y, "year mismatch for {y}-{m:02}-{d:02}");
        }
    }

    #[test]
    fn test_scan_timestamps_simd_sorted_unsorted_and_invalid() {
        let sorted: Vec<i64> = (0..103).map(|i| i * 1_000_000).collect();
        let res = scan_timestamps_simd(&sorted, MAX_VALID_TS_MICROS);
        assert!(res.is_valid);
        assert!(res.is_non_decreasing);
        assert_eq!(res.min, 0);
        assert_eq!(res.max, 102_000_000);
        assert!(is_non_decreasing_ts_simd(&sorted));

        let mut unsorted = sorted.clone();
        unsorted[55] = 10_000_000;
        let res2 = scan_timestamps_simd(&unsorted, MAX_VALID_TS_MICROS);
        assert!(res2.is_valid);
        assert!(!res2.is_non_decreasing);
        assert!(!is_non_decreasing_ts_simd(&unsorted));

        let mut neg = sorted.clone();
        neg[101] = -1;
        assert!(!scan_timestamps_simd(&neg, MAX_VALID_TS_MICROS).is_valid);

        let mut too_big = sorted.clone();
        too_big[3] = MAX_VALID_TS_MICROS + 1;
        assert!(!scan_timestamps_simd(&too_big, MAX_VALID_TS_MICROS).is_valid);
    }

    #[test]
    fn test_lsd_radix_sort_stability_and_correctness() {
        let state = TestAllocatorState::new();
        let alloc = state.allocator();

        // Small (<= 128) and large (> 128) out-of-order with duplicate timestamps
        for n in [1usize, 7, 128, 129, 4_099] {
            let base = 1_704_067_200_000_000i64; // 2024-01-01
            let mut ts = Vec::with_capacity(n);
            let mut x = 0x1234_5678_9ABC_DEF0u64;
            for i in 0..n {
                x ^= x << 13;
                x ^= x >> 7;
                x ^= x << 17;
                // Introduce duplicates via modulo
                let offset = if i % 5 == 0 {
                    (x % 17) as i64 * 1_000_000
                } else {
                    (x % DAY_MICROS) as i64
                };
                ts.push(base + offset);
            }

            let (sorted_ts, order) = lsd_radix_sort_timestamps(&ts, &alloc).unwrap();
            assert_eq!(sorted_ts.len(), n);
            assert_eq!(order.len(), n);

            let mut expected: Vec<(i64, u32)> =
                ts.iter().enumerate().map(|(i, &t)| (t, i as u32)).collect();
            expected.sort_by_key(|&(t, _)| t);

            for i in 0..n {
                assert_eq!(sorted_ts[i], expected[i].0, "ts mismatch at i={i}, n={n}");
                assert_eq!(
                    order[i], expected[i].1,
                    "stability/order mismatch at i={i}, n={n}"
                );
            }
        }
        assert_eq!(state.rss_mem_used(), 0);
    }

    #[test]
    fn test_direct_sink_end_to_end_multi_partition_unsorted_and_memory_limit() {
        let state = TestAllocatorState::new();
        let alloc = state.allocator();

        let ts_type = make_ts_micro_type();
        let long_type = ColumnType::new(ColumnTypeTag::Long, 0);
        let varchar_type = ColumnType::new(ColumnTypeTag::Varchar, 0);

        let specs = vec![
            ColSpec {
                name: "ts".into(),
                col_id: 0,
                col_type: ts_type,
                parquet_encoding_config: 0,
                is_bloom_filter: false,
                is_designated_timestamp: true,
                fixed_size: 8,
            },
            ColSpec {
                name: "val".into(),
                col_id: 1,
                col_type: long_type,
                parquet_encoding_config: 0,
                is_bloom_filter: false,
                is_designated_timestamp: false,
                fixed_size: 8,
            },
            ColSpec {
                name: "txt".into(),
                col_id: 2,
                col_type: varchar_type,
                parquet_encoding_config: 0,
                is_bloom_filter: false,
                is_designated_timestamp: false,
                fixed_size: 0,
            },
        ];

        let day0 = 19_723 * DAY_MICROS as i64; // 2024-01-01
        let day1 = day0 + DAY_MICROS as i64;
        let day2 = day0 + 2 * DAY_MICROS as i64;
        let mut existing = HashSet::new();
        existing.insert(day2);

        let mut sink = DirectParquetSink::new(
            alloc.clone(),
            "test_tbl".into(),
            specs,
            0,
            PARTITION_BY_DAY,
            false,
            TS_SCALE_IDENTITY,
            existing,
        )
        .unwrap();

        // Batch 1: 300 rows interleaved across day0 and day1, out of order, with VARCHAR_SLICE
        let n = 300usize;
        let mut ts_vals = Vec::with_capacity(n);
        let mut l_vals = Vec::with_capacity(n);
        let mut strings: Vec<String> = Vec::with_capacity(n);
        let mut slice_aux: Vec<[u8; 16]> = Vec::with_capacity(n);
        for i in 0..n {
            let day = if i % 2 == 0 { day1 } else { day0 };
            ts_vals.push(day + ((n - i) as i64) * 1_000_000);
            l_vals.push(i as i64);
            let s = if i % 10 == 0 {
                String::new()
            } else if i % 3 == 0 {
                format!("short_{i}")
            } else {
                format!("longer_varchar_payload_value_{i}_utf8_é")
            };
            strings.push(s);
        }
        for (i, s) in strings.iter().enumerate() {
            let mut entry = [0u8; 16];
            if i % 7 == 0 {
                entry[0] = HEADER_FLAG_NULL;
            } else {
                let is_ascii = s.is_ascii();
                let flags = if is_ascii {
                    HEADER_FLAG_ASCII as u32
                } else {
                    0
                };
                let hdr = ((s.len() as u32) << HEADER_FLAGS_WIDTH) | flags;
                entry[0..4].copy_from_slice(&hdr.to_le_bytes());
                entry[8..16].copy_from_slice(&(s.as_ptr() as u64).to_le_bytes());
            }
            slice_aux.push(entry);
        }

        let descs = [
            fixed_desc(ts_type, ts_vals.as_ptr() as *const u8, n * 8),
            fixed_desc(long_type, l_vals.as_ptr() as *const u8, n * 8),
            ColumnDesc {
                layout: LAYOUT_VARCHAR_SLICE,
                col_type: varchar_type.code(),
                data_ptr: 0,
                data_size: 0,
                aux_ptr: slice_aux.as_ptr() as u64,
                aux_size: (n * 16) as u64,
                index_ptr: 0,
                identity_start: 0,
                identity_step: 1,
                errors_ptr: 0,
                error_count: 0,
                symbols_or_dict: 0,
                slice_pages: 0,
                slice_pages_count: 0,
            },
        ];

        assert_eq!(sink.append_batch(&descs, n).unwrap(), APPEND_OK);
        assert_eq!(sink.partition_count(), 2);
        assert_eq!(sink.total_rows(), n);

        // Batch 2 overlapping existing day2 must return APPEND_OVERLAP without changing state!
        let ov_ts = [day2 + 1000];
        let ov_l = [999i64];
        let ov_descs = [
            fixed_desc(ts_type, ov_ts.as_ptr() as *const u8, 8),
            fixed_desc(long_type, ov_l.as_ptr() as *const u8, 8),
            ColumnDesc {
                layout: LAYOUT_ABSENT,
                col_type: varchar_type.code(),
                data_ptr: 0,
                data_size: 0,
                aux_ptr: 0,
                aux_size: 0,
                index_ptr: 0,
                identity_start: 0,
                identity_step: 1,
                errors_ptr: 0,
                error_count: 0,
                symbols_or_dict: 0,
                slice_pages: 0,
                slice_pages_count: 0,
            },
        ];
        assert_eq!(sink.append_batch(&ov_descs, 1).unwrap(), APPEND_OVERLAP);
        assert_eq!(sink.total_rows(), n);

        // Encode both partitions in parallel to temp dir and verify valid Parquet + _pm files!
        let tmp = tempfile::tempdir().unwrap();
        let mut paths = Vec::new();
        let mut targets = Vec::new();
        for p in 0..sink.partition_count() {
            let p_path = tmp
                .path()
                .join(format!("p{p}.parquet"))
                .to_string_lossy()
                .into_owned();
            paths.push(p_path);
        }
        for (p, path_str) in paths.iter().enumerate() {
            targets.push(PartitionEncodeTarget {
                partition_idx: p as i32,
                parquet_meta_fd: -1,
                dest_path_ptr: path_str.as_ptr() as u64,
                dest_path_len: path_str.len() as i32,
                _pad: 0,
            });
        }
        let opts = DirectEncodeOptions {
            compression_codec: 7, // LZ4_RAW
            statistics_enabled: true,
            raw_array_encoding: false,
            row_group_size: Some(100),
            data_page_size: None,
            version: 1,
            bloom_filter_fpp: 0.01,
            min_compression_ratio: 0.0,
            seq_txn: 0,
        };
        let results = sink
            .encode_all_partitions(&targets, &[], opts, None)
            .unwrap();
        assert_eq!(results.len(), 2);
        let mut total_encoded_rows = 0;
        for (r, path_str) in results.iter().zip(paths.iter()) {
            assert!(r.parquet_file_size > 0);
            assert_eq!(r.row_count, 150);
            assert!(r.min_ts < r.max_ts);
            assert!(Path::new(path_str).exists());
            total_encoded_rows += r.row_count;
        }
        assert_eq!(total_encoded_rows, n as i64);

        drop(sink);
        assert_eq!(
            state.rss_mem_used(),
            0,
            "all tracked native memory must be freed"
        );
    }

    #[test]
    fn test_direct_sink_oom_clean_rollback_no_leak() {
        let state = TestAllocatorState::new();
        // Set a very tight RSS limit (4 KiB) so appending a batch fails cleanly with OOM.
        state.set_mem_rss_limit(4_096);
        let alloc = state.allocator();
        let ts_type = make_ts_nano_type();
        let specs = vec![ColSpec {
            name: "ts".into(),
            col_id: 0,
            col_type: ts_type,
            parquet_encoding_config: 0,
            is_bloom_filter: false,
            is_designated_timestamp: true,
            fixed_size: 8,
        }];
        let mut sink = DirectParquetSink::new(
            alloc,
            "oom_tbl".into(),
            specs,
            0,
            PARTITION_BY_DAY,
            true,
            TS_SCALE_IDENTITY,
            HashSet::new(),
        )
        .unwrap();

        let ts_vals: Vec<i64> = (0..4_096).map(|i| i * 1_000_000).collect();
        let descs = [fixed_desc(
            ts_type,
            ts_vals.as_ptr() as *const u8,
            ts_vals.len() * 8,
        )];
        let res = sink.append_batch(&descs, ts_vals.len());
        assert!(res.is_err(), "expected OOM error under 4 KiB RSS limit");
        drop(sink);
        assert_eq!(state.rss_mem_used(), 0, "OOM must leave 0 leaked bytes");
    }

    fn file_to_raw_fd_i32(file: &File) -> i32 {
        #[cfg(unix)]
        {
            use std::os::unix::io::AsRawFd;
            file.as_raw_fd()
        }
        #[cfg(windows)]
        {
            use std::os::windows::io::AsRawHandle;
            file.as_raw_handle() as isize as i32
        }
    }

    #[test]
    fn test_direct_sink_all_types_symbol_remap_and_pm_roundtrip() {
        let state = TestAllocatorState::new();
        let alloc = state.allocator();

        let ts_type = make_ts_micro_type();
        let sym_type = ColumnType::new(ColumnTypeTag::Symbol, 0);
        let vc_type = ColumnType::new(ColumnTypeTag::Varchar, 0);
        let str_type = ColumnType::new(ColumnTypeTag::String, 0);
        let bin_type = ColumnType::new(ColumnTypeTag::Binary, 0);
        let bool_type = ColumnType::new(ColumnTypeTag::Boolean, 0);
        let dec_type = ColumnType::new_decimal(10, 2).unwrap();

        let specs = vec![
            ColSpec {
                name: "ts".into(),
                col_id: 0,
                col_type: ts_type,
                parquet_encoding_config: 0,
                is_bloom_filter: false,
                is_designated_timestamp: true,
                fixed_size: 8,
            },
            ColSpec {
                name: "sym".into(),
                col_id: 1,
                col_type: sym_type,
                parquet_encoding_config: 0,
                is_bloom_filter: true,
                is_designated_timestamp: false,
                fixed_size: 4,
            },
            ColSpec {
                name: "vc".into(),
                col_id: 2,
                col_type: vc_type,
                parquet_encoding_config: 0,
                is_bloom_filter: false,
                is_designated_timestamp: false,
                fixed_size: 0,
            },
            ColSpec {
                name: "str_col".into(),
                col_id: 3,
                col_type: str_type,
                parquet_encoding_config: 0,
                is_bloom_filter: false,
                is_designated_timestamp: false,
                fixed_size: 0,
            },
            ColSpec {
                name: "bin_col".into(),
                col_id: 4,
                col_type: bin_type,
                parquet_encoding_config: 0,
                is_bloom_filter: false,
                is_designated_timestamp: false,
                fixed_size: 0,
            },
            ColSpec {
                name: "flag".into(),
                col_id: 5,
                col_type: bool_type,
                parquet_encoding_config: 0,
                is_bloom_filter: false,
                is_designated_timestamp: false,
                fixed_size: 1,
            },
            ColSpec {
                name: "dec".into(),
                col_id: 6,
                col_type: dec_type,
                parquet_encoding_config: 0,
                is_bloom_filter: false,
                is_designated_timestamp: false,
                fixed_size: 8,
            },
        ];

        let mut sink = DirectParquetSink::new(
            alloc,
            "all_types".into(),
            specs,
            0,
            PARTITION_BY_DAY,
            false,
            TS_SCALE_IDENTITY,
            HashSet::new(),
        )
        .unwrap();

        let day0 = DAY_MICROS as i64 * 19_723;
        // Out-of-order timestamps within day0
        let ts_vals = [day0 + 300, day0 + 100, day0 + 200, day0 + 400];
        // Local symbol IDs: 0 -> global 1 ("beta"), 1 -> global 0 ("alpha"), -1 -> NULL
        let sym_local = [0i32, 1, -1, 0];
        let remap = [1i32, 0];

        // Build QuestDB symbol map values (UTF-16LE with i32 char-len prefix) and offsets for ["alpha", "beta"]
        let mut sym_vals_bytes = Vec::<u8>::new();
        let mut sym_offsets = Vec::<u64>::new();
        for s in ["alpha", "beta"] {
            sym_offsets.push(sym_vals_bytes.len() as u64);
            let utf16: Vec<u16> = s.encode_utf16().collect();
            sym_vals_bytes.extend_from_slice(&(utf16.len() as i32).to_le_bytes());
            for ch in utf16 {
                sym_vals_bytes.extend_from_slice(&ch.to_le_bytes());
            }
        }

        // Build LAYOUT_VARCHAR_SLICE (16 bytes per row: u32 header at +0, u64 ptr at +8)
        let s_inline = b"hi";
        let s_long = "hello_world_long_utf8_🚀".as_bytes();
        let s_empty = b"";
        let mut vc_slices = [0u64; 8];
        vc_slices[0] = ((s_inline.len() as u64) << 4) | 2;
        vc_slices[1] = s_inline.as_ptr() as u64;
        vc_slices[2] = 4; // NULL
        vc_slices[3] = 0;
        vc_slices[4] = (s_long.len() as u64) << 4;
        vc_slices[5] = s_long.as_ptr() as u64;
        vc_slices[6] = 2; // empty ascii
        vc_slices[7] = s_empty.as_ptr() as u64;

        // Build LAYOUT_STRING (UTF-16LE data + N+1 i64 offsets)
        let mut str_data = Vec::<u8>::new();
        let mut str_aux = vec![0i64];
        for opt in [Some("s0"), None, Some("s2_long"), Some("")] {
            match opt {
                None => str_data.extend_from_slice(&(-1i32).to_le_bytes()),
                Some(s) => {
                    let utf16: Vec<u16> = s.encode_utf16().collect();
                    str_data.extend_from_slice(&(utf16.len() as i32).to_le_bytes());
                    for ch in utf16 {
                        str_data.extend_from_slice(&ch.to_le_bytes());
                    }
                }
            }
            str_aux.push(str_data.len() as i64);
        }

        // Build LAYOUT_BINARY (i64 len prefix + bytes + N+1 i64 offsets)
        let mut bin_data = Vec::<u8>::new();
        let mut bin_aux = vec![0i64];
        for opt in [
            Some(&[1u8, 2, 3][..]),
            None,
            Some(&[][..]),
            Some(&[9u8][..]),
        ] {
            match opt {
                None => bin_data.extend_from_slice(&(-1i64).to_le_bytes()),
                Some(b) => {
                    bin_data.extend_from_slice(&(b.len() as i64).to_le_bytes());
                    bin_data.extend_from_slice(b);
                }
            }
            bin_aux.push(bin_data.len() as i64);
        }

        let flags = [1u8, 0, 1, 0];
        let dec_absent = ColumnDesc {
            layout: LAYOUT_ABSENT,
            col_type: dec_type.code(),
            data_ptr: 0,
            data_size: 0,
            aux_ptr: 0,
            aux_size: 0,
            index_ptr: 0,
            identity_start: 0,
            identity_step: 1,
            errors_ptr: 0,
            error_count: 0,
            symbols_or_dict: 0,
            slice_pages: 0,
            slice_pages_count: 0,
        };

        let descs = [
            fixed_desc(ts_type, ts_vals.as_ptr() as *const u8, ts_vals.len() * 8),
            fixed_desc(
                sym_type,
                sym_local.as_ptr() as *const u8,
                sym_local.len() * 4,
            ),
            ColumnDesc {
                layout: LAYOUT_VARCHAR_SLICE,
                col_type: vc_type.code(),
                data_ptr: 0,
                data_size: 0,
                aux_ptr: vc_slices.as_ptr() as u64,
                aux_size: (vc_slices.len() * 8) as u64,
                index_ptr: 0,
                identity_start: 0,
                identity_step: 1,
                errors_ptr: 0,
                error_count: 0,
                symbols_or_dict: 0,
                slice_pages: 0,
                slice_pages_count: 0,
            },
            ColumnDesc {
                layout: LAYOUT_STRING,
                col_type: str_type.code(),
                data_ptr: str_data.as_ptr() as u64,
                data_size: str_data.len() as u64,
                aux_ptr: str_aux.as_ptr() as u64,
                aux_size: (str_aux.len() * 8) as u64,
                index_ptr: 0,
                identity_start: 0,
                identity_step: 1,
                errors_ptr: 0,
                error_count: 0,
                symbols_or_dict: 0,
                slice_pages: 0,
                slice_pages_count: 0,
            },
            ColumnDesc {
                layout: LAYOUT_BINARY,
                col_type: bin_type.code(),
                data_ptr: bin_data.as_ptr() as u64,
                data_size: bin_data.len() as u64,
                aux_ptr: bin_aux.as_ptr() as u64,
                aux_size: (bin_aux.len() * 8) as u64,
                index_ptr: 0,
                identity_start: 0,
                identity_step: 1,
                errors_ptr: 0,
                error_count: 0,
                symbols_or_dict: 0,
                slice_pages: 0,
                slice_pages_count: 0,
            },
            fixed_desc(bool_type, flags.as_ptr(), flags.len()),
            dec_absent,
        ];

        assert_eq!(sink.append_batch(&descs, 4).unwrap(), APPEND_OK);
        assert_eq!(sink.partition_count(), 1);

        let tmp = tempfile::tempdir().unwrap();
        let pq_path = tmp.path().join("data.parquet");
        let pm_path = tmp.path().join("_pm");
        let pm_file = File::create(&pm_path).unwrap();
        let pq_path_str = pq_path.to_string_lossy().into_owned();

        let target = PartitionEncodeTarget {
            partition_idx: 0,
            parquet_meta_fd: file_to_raw_fd_i32(&pm_file),
            dest_path_ptr: pq_path_str.as_ptr() as u64,
            dest_path_len: pq_path_str.len() as i32,
            _pad: 0,
        };
        let sym_desc = SymbolEncodeDesc {
            col_idx: 1,
            not_null_hint: 0,
            values_ptr: sym_vals_bytes.as_ptr() as u64,
            values_size: sym_vals_bytes.len() as u64,
            offsets_ptr: sym_offsets.as_ptr() as u64,
            symbol_count: sym_offsets.len() as u64,
            remap_ptr: remap.as_ptr() as u64,
            remap_len: remap.len() as u64,
        };
        let opts = DirectEncodeOptions {
            compression_codec: 7, // LZ4_RAW
            statistics_enabled: true,
            raw_array_encoding: false,
            row_group_size: None,
            data_page_size: None,
            version: 1,
            bloom_filter_fpp: 0.01,
            min_compression_ratio: 0.0,
            seq_txn: 42,
        };

        let results = sink
            .encode_all_partitions(&[target], &[sym_desc], opts, None)
            .unwrap();
        drop(pm_file);
        assert_eq!(results.len(), 1);
        assert_eq!(results[0].row_count, 4);
        assert_eq!(results[0].min_ts, day0 + 100);
        assert_eq!(results[0].max_ts, day0 + 400);
        assert!(std::fs::metadata(&pm_path).unwrap().len() > 0);

        // Verify Parquet footer + bloom filter via parquet2 reader.
        let mut reader = File::open(&pq_path).unwrap();
        let meta = parquet2::read::read_metadata(&mut reader).unwrap();
        assert_eq!(meta.num_rows, 4);
        assert_eq!(meta.row_groups.len(), 1);
        assert_eq!(meta.schema_descr.columns().len(), 7);
        assert!(meta.row_groups[0].columns()[1]
            .column_chunk()
            .meta_data
            .as_ref()
            .unwrap()
            .bloom_filter_offset
            .is_some());

        // Verify _pm sidecar checksum, schema, designated timestamp, and LocalKeyIsGlobal flag.
        let pm_bytes = std::fs::read(&pm_path).unwrap();
        let pm_reader =
            qdb_parquet_meta::ParquetMetaReader::from_file_size(&pm_bytes, pm_bytes.len() as u64)
                .unwrap();
        pm_reader.verify_checksum().unwrap();
        assert_eq!(pm_reader.column_count(), 7);
        assert_eq!(pm_reader.row_group_count(), 1);
        assert_eq!(pm_reader.designated_timestamp(), Some(0));
        assert!(pm_reader
            .column_descriptor(1)
            .unwrap()
            .flags()
            .is_local_key_global());

        drop(sink);
        assert_eq!(state.rss_mem_used(), 0);
    }

    #[test]
    fn test_direct_sink_ts_scaling_sorted_fast_path_and_cancellation() {
        let state = TestAllocatorState::new();
        let alloc = state.allocator();
        let ts_nano = make_ts_nano_type();
        let specs = vec![ColSpec {
            name: "ts".into(),
            col_id: 0,
            col_type: ts_nano,
            parquet_encoding_config: 0,
            is_bloom_filter: false,
            is_designated_timestamp: true,
            fixed_size: 8,
        }];
        let mut sink = DirectParquetSink::new(
            alloc,
            "scaled_tbl".into(),
            specs,
            0,
            PARTITION_BY_DAY,
            true,
            TS_SCALE_MICRO_TO_NANO,
            HashSet::new(),
        )
        .unwrap();

        let day0_micro = DAY_MICROS as i64 * 19_723;
        let ts_micros = [
            day0_micro,
            day0_micro + 10,
            day0_micro + 20,
            day0_micro + 30,
        ];
        let descs = [fixed_desc(
            make_ts_micro_type(),
            ts_micros.as_ptr() as *const u8,
            ts_micros.len() * 8,
        )];
        assert_eq!(sink.append_batch(&descs, 4).unwrap(), APPEND_OK);
        assert_eq!(
            sink.partition_summary(0),
            Some((
                DAY_NANOS as i64 * 19_723,
                4,
                day0_micro * 1_000,
                (day0_micro + 30) * 1_000,
            ))
        );
        assert!(sink.partitions[0].is_sorted);

        let tmp = tempfile::tempdir().unwrap();
        let p_path = tmp
            .path()
            .join("cancelled.parquet")
            .to_string_lossy()
            .into_owned();
        let target = PartitionEncodeTarget {
            partition_idx: 0,
            parquet_meta_fd: -1,
            dest_path_ptr: p_path.as_ptr() as u64,
            dest_path_len: p_path.len() as i32,
            _pad: 0,
        };
        let opts = DirectEncodeOptions {
            compression_codec: 7,
            statistics_enabled: true,
            raw_array_encoding: false,
            row_group_size: None,
            data_page_size: None,
            version: 1,
            bloom_filter_fpp: 0.01,
            min_compression_ratio: 0.0,
            seq_txn: 0,
        };
        let cancel = AtomicBool::new(true);
        let res = sink.encode_all_partitions(&[target], &[], opts, Some(&cancel));
        assert!(res.is_err(), "expected cancellation error");
        assert!(
            !Path::new(&p_path).exists(),
            "cancelled encode must not create file"
        );

        drop(sink);
        assert_eq!(state.rss_mem_used(), 0, "cancellation must leak 0 bytes");
    }

    #[test]
    fn test_encode_all_preserves_buffers_and_local_symbols_for_fallback() {
        let state = TestAllocatorState::new();
        let alloc = state.allocator();

        let ts_type = make_ts_micro_type();
        let sym_type = ColumnType::new(ColumnTypeTag::Symbol, 0);
        let int_type = ColumnType::new(ColumnTypeTag::Int, 0);
        let specs = vec![
            ColSpec {
                name: "ts".into(),
                col_id: 0,
                col_type: ts_type,
                parquet_encoding_config: 0,
                is_bloom_filter: false,
                is_designated_timestamp: true,
                fixed_size: 8,
            },
            ColSpec {
                name: "sym".into(),
                col_id: 1,
                col_type: sym_type,
                parquet_encoding_config: 0,
                is_bloom_filter: false,
                is_designated_timestamp: false,
                fixed_size: 4,
            },
            ColSpec {
                name: "val".into(),
                col_id: 2,
                col_type: int_type,
                parquet_encoding_config: 0,
                is_bloom_filter: false,
                is_designated_timestamp: false,
                fixed_size: 4,
            },
        ];

        let mut sink = DirectParquetSink::new(
            alloc,
            "fallback_preserve".into(),
            specs,
            0,
            PARTITION_BY_DAY,
            false,
            TS_SCALE_IDENTITY,
            HashSet::new(),
        )
        .unwrap();

        let day0 = DAY_MICROS as i64 * 19_723;
        // Out-of-order timestamps; local symbol keys 0 -> global 2 ("gamma"), 1 -> global 0 ("alpha"), -1 -> NULL.
        let ts_vals = [day0 + 300, day0 + 100, day0 + 200, day0 + 400];
        let sym_local = [0i32, 1, -1, 0];
        let int_vals = [30i32, 10, 20, 40];
        let remap = [2i32, 0];

        let mut sym_vals_bytes = Vec::<u8>::new();
        let mut sym_offsets = Vec::<u64>::new();
        for s in ["alpha", "beta", "gamma"] {
            sym_offsets.push(sym_vals_bytes.len() as u64);
            let utf16: Vec<u16> = s.encode_utf16().collect();
            sym_vals_bytes.extend_from_slice(&(utf16.len() as i32).to_le_bytes());
            for ch in utf16 {
                sym_vals_bytes.extend_from_slice(&ch.to_le_bytes());
            }
        }

        let descs = [
            fixed_desc(ts_type, ts_vals.as_ptr() as *const u8, ts_vals.len() * 8),
            fixed_desc(
                sym_type,
                sym_local.as_ptr() as *const u8,
                sym_local.len() * 4,
            ),
            fixed_desc(int_type, int_vals.as_ptr() as *const u8, int_vals.len() * 4),
        ];
        assert_eq!(sink.append_batch(&descs, 4).unwrap(), APPEND_OK);

        let tmp = tempfile::tempdir().unwrap();
        let pq_path = tmp.path().join("data.parquet");
        let pm_path = tmp.path().join("_pm");
        let pm_file = File::create(&pm_path).unwrap();
        let pq_path_str = pq_path.to_string_lossy().into_owned();
        let target = PartitionEncodeTarget {
            partition_idx: 0,
            parquet_meta_fd: file_to_raw_fd_i32(&pm_file),
            dest_path_ptr: pq_path_str.as_ptr() as u64,
            dest_path_len: pq_path_str.len() as i32,
            _pad: 0,
        };
        let sym_desc = SymbolEncodeDesc {
            col_idx: 1,
            not_null_hint: 0,
            values_ptr: sym_vals_bytes.as_ptr() as u64,
            values_size: sym_vals_bytes.len() as u64,
            offsets_ptr: sym_offsets.as_ptr() as u64,
            symbol_count: sym_offsets.len() as u64,
            remap_ptr: remap.as_ptr() as u64,
            remap_len: remap.len() as u64,
        };
        let opts = DirectEncodeOptions {
            compression_codec: 7,
            statistics_enabled: true,
            raw_array_encoding: false,
            row_group_size: None,
            data_page_size: None,
            version: 1,
            bloom_filter_fpp: 0.01,
            min_compression_ratio: 0.0,
            seq_txn: 0,
        };

        let results = sink
            .encode_all_partitions(&[target], &[sym_desc], opts, None)
            .unwrap();
        drop(pm_file);
        assert_eq!(results.len(), 1);
        assert_eq!(results[0].row_count, 4);

        // CRITICAL-1: partitions and un-remapped local symbol IDs MUST remain intact after encode!
        assert_eq!(sink.partition_count(), 1);
        assert_eq!(sink.total_rows(), 4);
        assert_eq!(
            sink.partition_summary(0),
            Some((day0, 4, day0 + 100, day0 + 400))
        );
        let ts_ptrs = sink.column_buffer_ptrs(0, 0).unwrap();
        let sym_ptrs = sink.column_buffer_ptrs(0, 1).unwrap();
        let val_ptrs = sink.column_buffer_ptrs(0, 2).unwrap();
        let ts_after = unsafe { slice::from_raw_parts(ts_ptrs[0] as *const i64, 4) };
        let sym_after = unsafe { slice::from_raw_parts(sym_ptrs[0] as *const i32, 4) };
        let val_after = unsafe { slice::from_raw_parts(val_ptrs[0] as *const i32, 4) };
        assert_eq!(ts_after, &[day0 + 100, day0 + 200, day0 + 300, day0 + 400]);
        // Sorted order corresponds to original indices [1, 2, 0, 3] -> local symbol IDs [1, -1, 0, 0] (NOT remapped to [0, -1, 2, 2]!).
        assert_eq!(sym_after, &[1, -1, 0, 0]);
        assert_eq!(val_after, &[10, 20, 30, 40]);

        drop(sink);
        assert_eq!(state.rss_mem_used(), 0);
    }

    #[test]
    fn test_direct_sink_rejects_unknown_partition_by_and_invalid_descs() {
        let state = TestAllocatorState::new();
        let alloc = state.allocator();
        let ts_type = make_ts_micro_type();
        let vc_type = ColumnType::new(ColumnTypeTag::Varchar, 0);
        let str_type = ColumnType::new(ColumnTypeTag::String, 0);
        let specs = vec![
            ColSpec {
                name: "ts".into(),
                col_id: 0,
                col_type: ts_type,
                parquet_encoding_config: 0,
                is_bloom_filter: false,
                is_designated_timestamp: true,
                fixed_size: 8,
            },
            ColSpec {
                name: "vc".into(),
                col_id: 1,
                col_type: vc_type,
                parquet_encoding_config: 0,
                is_bloom_filter: false,
                is_designated_timestamp: false,
                fixed_size: 0,
            },
            ColSpec {
                name: "s".into(),
                col_id: 2,
                col_type: str_type,
                parquet_encoding_config: 0,
                is_bloom_filter: false,
                is_designated_timestamp: false,
                fixed_size: 0,
            },
        ];

        // Unknown partition_by must fail explicitly instead of silently falling through to YEAR.
        assert!(DirectParquetSink::new(
            alloc.clone(),
            "bad_pb".into(),
            specs.clone(),
            0,
            999,
            false,
            TS_SCALE_IDENTITY,
            HashSet::new(),
        )
        .is_err());

        // Unknown ts_scale_mode must fail explicitly.
        assert!(DirectParquetSink::new(
            alloc.clone(),
            "bad_scale".into(),
            specs.clone(),
            0,
            PARTITION_BY_DAY,
            false,
            77,
            HashSet::new(),
        )
        .is_err());

        let mut sink = DirectParquetSink::new(
            alloc,
            "desc_validation".into(),
            specs,
            0,
            PARTITION_BY_DAY,
            false,
            TS_SCALE_IDENTITY,
            HashSet::new(),
        )
        .unwrap();

        let ts_vals = [DAY_MICROS as i64 * 19_723];
        let ts_d = fixed_desc(ts_type, ts_vals.as_ptr() as *const u8, 8);
        let null_vc = ColumnDesc {
            layout: LAYOUT_VARCHAR,
            col_type: vc_type.code(),
            data_ptr: 0,
            data_size: 0,
            aux_ptr: 0,
            aux_size: 0,
            index_ptr: 0,
            identity_start: 0,
            identity_step: 1,
            errors_ptr: 0,
            error_count: 0,
            symbols_or_dict: 0,
            slice_pages: 0,
            slice_pages_count: 0,
        };
        let null_str = ColumnDesc {
            layout: LAYOUT_STRING,
            col_type: str_type.code(),
            data_ptr: 0,
            data_size: 0,
            aux_ptr: 0,
            aux_size: 0,
            index_ptr: 0,
            identity_start: 0,
            identity_step: 1,
            errors_ptr: 0,
            error_count: 0,
            symbols_or_dict: 0,
            slice_pages: 0,
            slice_pages_count: 0,
        };
        assert_eq!(
            sink.append_batch(&[ts_d, null_vc, null_str], 1).unwrap(),
            APPEND_UNSUPPORTED_LAYOUT
        );

        // Non-inlined LAYOUT_VARCHAR with aux_ptr != 0 and data_ptr == 0 (aux-only) must error cleanly.
        let mut fake_non_inlined_aux = [0u8; 16];
        let header = (20u32 << HEADER_FLAGS_WIDTH) | (HEADER_FLAG_ASCII as u32);
        fake_non_inlined_aux[0..4].copy_from_slice(&header.to_le_bytes());
        let aux_only_vc = ColumnDesc {
            layout: LAYOUT_VARCHAR,
            col_type: vc_type.code(),
            data_ptr: 0,
            data_size: 0,
            aux_ptr: fake_non_inlined_aux.as_ptr() as u64,
            aux_size: 16,
            index_ptr: 0,
            identity_start: 0,
            identity_step: 1,
            errors_ptr: 0,
            error_count: 0,
            symbols_or_dict: 0,
            slice_pages: 0,
            slice_pages_count: 0,
        };
        let absent_str = ColumnDesc {
            layout: LAYOUT_ABSENT,
            col_type: str_type.code(),
            data_ptr: 0,
            data_size: 0,
            aux_ptr: 0,
            aux_size: 0,
            index_ptr: 0,
            identity_start: 0,
            identity_step: 1,
            errors_ptr: 0,
            error_count: 0,
            symbols_or_dict: 0,
            slice_pages: 0,
            slice_pages_count: 0,
        };
        assert!(sink
            .append_batch(&[ts_d, aux_only_vc, absent_str], 1)
            .is_err());

        drop(sink);
        assert_eq!(state.rss_mem_used(), 0);
    }

    #[test]
    fn test_lsd_radix_sort_signed_negative_and_extremes() {
        let state = TestAllocatorState::new();
        let alloc = state.allocator();

        // Both small (insertion sort <= 128) and large (radix sort > 128) inputs with negatives & extremes.
        for &n in &[16usize, 512usize] {
            let mut ts = Vec::with_capacity(n);
            ts.push(i64::MAX);
            ts.push(i64::MIN);
            ts.push(0);
            ts.push(-1);
            ts.push(1);
            ts.push(i64::MIN + 1);
            ts.push(i64::MAX - 1);
            let mut rng = 0x9E37_79B9_7F4A_7C15u64;
            while ts.len() < n {
                rng ^= rng << 13;
                rng ^= rng >> 7;
                rng ^= rng << 17;
                ts.push(rng as i64);
            }
            let (sorted, order) = lsd_radix_sort_timestamps(&ts, &alloc).unwrap();
            let mut expected: Vec<(i64, u32)> =
                ts.iter().enumerate().map(|(i, &v)| (v, i as u32)).collect();
            expected.sort_by_key(|&(v, _)| v);
            for i in 0..n {
                assert_eq!(sorted[i], expected[i].0);
                assert_eq!(order[i], expected[i].1);
            }
        }
        assert_eq!(state.rss_mem_used(), 0);
    }

    #[test]
    fn test_direct_sink_interleaved_scatter_oom_zero_leaks() {
        let state = TestAllocatorState::new();
        state.set_mem_rss_limit(8 * 1024);
        let alloc = state.allocator();
        let ts_type = make_ts_micro_type();
        let specs = vec![ColSpec {
            name: "ts".into(),
            col_id: 0,
            col_type: ts_type,
            parquet_encoding_config: 0,
            is_bloom_filter: false,
            is_designated_timestamp: true,
            fixed_size: 8,
        }];
        let mut sink = DirectParquetSink::new(
            alloc,
            "scatter_oom".into(),
            specs,
            0,
            PARTITION_BY_DAY,
            false,
            TS_SCALE_IDENTITY,
            HashSet::new(),
        )
        .unwrap();

        // Interleave across 4 days every single row so run_count == row_count -> triggers scatter path.
        let mut ts_vals = Vec::with_capacity(2_048);
        for i in 0..2_048i64 {
            let day = (19_723 + (i % 4)) * (DAY_MICROS as i64);
            ts_vals.push(day + i);
        }
        let descs = [fixed_desc(
            ts_type,
            ts_vals.as_ptr() as *const u8,
            ts_vals.len() * 8,
        )];
        let res = sink.append_batch(&descs, ts_vals.len());
        assert!(
            res.is_err(),
            "expected OOM on interleaved scatter under 8 KiB RSS limit"
        );
        drop(sink);
        assert_eq!(
            state.rss_mem_used(),
            0,
            "interleaved scatter OOM must leak 0 bytes"
        );
    }
}
