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
//! Accumulates columnar `BatchView` batches into per-partition native buffers tracked by
//! [`QdbAllocator`], classifies rows into time partitions via `kernel::expr::ops::time::buckets`,
//! skips sorting on already-sorted partitions (SIMD `is_non_decreasing_i64`), sorts out-of-order
//! partitions via `kernel::sort::run`, streams completed partitions / row groups as input advances,
//! and encodes partitions straight to `data.parquet` + `_pm` via [`ParquetWriter`] without any
//! intermediate WAL double-write.

use std::alloc::AllocError;
use std::cell::UnsafeCell;
use std::collections::{BTreeMap, HashMap, HashSet};
use std::fs::{File, OpenOptions};
use std::io::{BufWriter, Write};
use std::mem::ManuallyDrop;
use std::path::{Path, PathBuf};
use std::ptr;
use std::simd::cmp::{SimdOrd, SimdPartialOrd};
use std::simd::num::SimdInt;
use std::simd::{i64x8, u64x8, Select};
use std::slice;
use std::sync::atomic::{AtomicBool, AtomicUsize, Ordering};
use std::sync::Arc;

use parquet2::metadata::{KeyValue, SortingColumn};
use qdb_core::col_type::{nulls, ColumnType, ColumnTypeTag};
use qdb_parquet_meta::SeqTxn;

use crate::allocator::{AcVec, QdbAllocator};
use crate::kernel::expr::ops::division::Divisor;
use crate::kernel::expr::ops::kernels::{LANES, V};
use crate::kernel::expr::ops::time::buckets::{Buckets, Clock, GridSpec};
use crate::kernel::simd::{dispatch, Simd, SimdTask, Tier};
use crate::kernel::sort::entry::Fixed;
use crate::kernel::sort::run::{sort_run, KeyOrder, Scratch};
use crate::parquet::error::{fmt_err, ParquetError, ParquetErrorExt, ParquetResult};
use crate::parquet::io::FromRawFdI32Ext;
use crate::parquet_write::file::{
    compute_row_group_ranges, encode_single_column_chunk, version_from_i32,
    writer_compression_from_i64, ChunkedWriter, ColumnEncodeConfig, EncodedColumnChunk,
    ParquetWriter, WriterCompression,
};
use crate::parquet_write::schema::{
    build_column_infos_from_partition, to_compressions, to_encodings, to_parquet_schema, Column,
    ParquetEncodingConfig, Partition,
};
use crate::parquet_write::sizing::{compute_spill_chunk_rows, normalize_max_bytes};
use crate::parquet_write::varchar::{
    HEADER_FLAGS_WIDTH, HEADER_FLAG_ASCII, HEADER_FLAG_INLINED, HEADER_FLAG_NULL,
    LENGTH_LIMIT_BYTES, VARCHAR_MAX_BYTES_FULLY_INLINED, VARCHAR_MAX_COLUMN_SIZE,
};
use crate::spill::{
    ActiveBlockSlice, GroupedPicks, I64AscKey, MergeColScratch, RowPick, SpillColKind,
    SpillColSlice, SpillError, SpillFileHandle, SpillMergeCursor, SpillRunMeta, SpillWriter,
    SPILL_MAX_BLOCK_RAW_BYTES,
};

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
pub const APPEND_STREAM_OOO: i32 = 4;

/// Sentinel for `PartitionEncodeTarget::parquet_meta_fd`: Rust creates, writes, and closes
/// `_pm` beside `dest_path` inside each encoding thread so Java holds zero open `_pm` FDs.
pub const META_FD_CREATE_BESIDE_DATA: i32 = -2;

// Stream state flags packed into `PartitionStreamState::flags`.
pub const STREAM_FLAG_FINALIZED: i64 = 1;
pub const STREAM_FLAG_SORTED: i64 = 2;
pub const STREAM_FLAG_OPEN_STREAM: i64 = 4;
pub const STREAM_FLAG_SPILLED: i64 = 8;
pub const STREAM_FLAG_CROSS_PART_OOO: i64 = 16;

/// Micros.YEAR_10000 - 1 (inclusive upper bound for valid designated microsecond timestamps).
pub const MAX_VALID_TS_MICROS: i64 = 253_402_300_799_999_999;
/// CommonUtils.MAX_TIMESTAMP (inclusive upper bound for valid designated nanosecond timestamps).
pub const MAX_VALID_TS_NANOS: i64 = i64::MAX;

const VARCHAR_AUX_ENTRY_BYTES: usize = 16;
const VARCHAR_INLINED_PREFIX_BYTES: usize = 6;
const SORT_SCRATCH_CAP_BYTES: usize = 8 * 1024 * 1024;
const STAGE2_CHUNK_COL_RETAIN_CAP_BYTES: usize = 16 * 1024 * 1024;

/// Exact 5-long (40-byte) column buffer descriptor matching Java
/// `io.questdb.cairo.idx.PartitionIndexStreamBuilder`:
/// `[data_addr, aux_addr, data_size, aux_size, col_top]`.
#[repr(C)]
#[derive(Clone, Copy, Debug, Default, PartialEq, Eq)]
pub struct ColBufDesc {
    pub data_addr: i64,
    pub aux_addr: i64,
    pub data_size: i64,
    pub aux_size: i64,
    pub col_top: i64,
}

const _: () = assert!(std::mem::size_of::<ColBufDesc>() == 40);

/// Per-worker, per-column symbol key remap descriptor (`worker_idx`, `col_idx`, `remap_ptr`, `remap_len`).
#[repr(C)]
#[derive(Clone, Copy, Debug)]
pub struct WorkerSymbolRemap {
    pub worker_idx: i32,
    pub col_idx: i32,
    pub remap_ptr: u64,
    pub remap_len: u64,
}

const _: () = assert!(std::mem::size_of::<WorkerSymbolRemap>() == 24);

/// Interprets a Java-owned native byte address (`0` = no breaker) as `&AtomicBool`.
///
/// # Safety
/// When non-zero, `addr` must point to a live byte initialized to `0` or `1` that stays valid
/// for the duration of the synchronous FFI call.
#[inline]
pub(crate) unsafe fn cancel_flag_from_addr<'a>(addr: usize) -> Option<&'a AtomicBool> {
    if addr == 0 {
        None
    } else {
        Some(unsafe { &*(addr as *const AtomicBool) })
    }
}

#[inline]
fn check_cancelled(cancel_flag: Option<&AtomicBool>, msg: &'static str) -> ParquetResult<()> {
    if let Some(flag) = cancel_flag {
        if flag.load(Ordering::Relaxed) {
            return Err(fmt_err!(Unsupported, "{}", msg));
        }
    }
    Ok(())
}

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

#[inline]
fn partition_by_unit_stride(partition_by: i32) -> Option<(u8, i64)> {
    match partition_by {
        PARTITION_BY_MINUTE_5 => Some((b'm', 5)),
        PARTITION_BY_MINUTE_10 => Some((b'm', 10)),
        PARTITION_BY_MINUTE_15 => Some((b'm', 15)),
        PARTITION_BY_MINUTE_20 => Some((b'm', 20)),
        PARTITION_BY_MINUTE_30 => Some((b'm', 30)),
        PARTITION_BY_HOUR => Some((b'h', 1)),
        PARTITION_BY_DAY => Some((b'd', 1)),
        PARTITION_BY_WEEK => Some((b'w', 1)),
        PARTITION_BY_MONTH => Some((b'M', 1)),
        PARTITION_BY_YEAR => Some((b'y', 1)),
        _ => None,
    }
}

fn partition_buckets(partition_by: i32, is_nano: bool) -> Option<Buckets> {
    let (unit, stride) = partition_by_unit_stride(partition_by)?;
    let spec = GridSpec {
        is_nano,
        unit,
        stride,
        clock: Clock::Ahead(0),
        origin: nulls::LONG,
        first: nulls::LONG,
        end: nulls::LONG,
    };
    Buckets::new(&spec).ok()
}

/// Computes the QuestDB partition floor timestamp for a valid designated timestamp (`ts >= 0`).
#[cfg(test)]
#[inline]
pub(crate) fn partition_floor_scalar(ts: i64, partition_by: i32, is_nano: bool) -> i64 {
    debug_assert!(ts >= 0, "partition_floor_scalar requires ts >= 0");
    let Some(buckets) = partition_buckets(partition_by, is_nano) else {
        return 0;
    };
    let mut buf = [ts];
    buckets.floor(Tier::detect(), &mut buf);
    buf[0]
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

/// Vectorized partition bucketing via `kernel::expr::ops::time::buckets::Buckets`.
fn bucket_timestamps_simd(timestamps: &[i64], out: &mut [i64], buckets: Option<&Buckets>) {
    let n = timestamps.len().min(out.len());
    match buckets {
        None => out[..n].fill(0),
        Some(b) => {
            out[..n].copy_from_slice(&timestamps[..n]);
            b.floor(Tier::detect(), &mut out[..n]);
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
        const DIV_1000: Divisor = Divisor::of(1_000);
        let n = self.src.len().min(self.dst.len());
        let zero = V::<i64>::splat(0);
        let invalid = V::<i64>::splat(-1);
        let mut i = 0usize;
        while i + LANES <= n {
            // SAFETY: i + LANES <= n.
            let chunk: [i64; LANES] =
                unsafe { ptr::read_unaligned(self.src.as_ptr().add(i) as *const [i64; LANES]) };
            let v = V::<i64>::from_array(chunk);
            let bad = v.simd_lt(zero);
            let res = bad.select(invalid, DIV_1000.floor_div(v));
            // SAFETY: i + LANES <= n.
            unsafe {
                ptr::write_unaligned(
                    self.dst.as_mut_ptr().add(i) as *mut [i64; LANES],
                    res.to_array(),
                );
            }
            i += LANES;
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

    fn buffered_bytes(&self) -> usize {
        match self {
            ColBuffer::Timestamps(data) => data.len() * std::mem::size_of::<i64>(),
            ColBuffer::Fixed { data, .. } => data.len(),
            ColBuffer::Varchar { aux, data } => aux.len() + data.len(),
            ColBuffer::String { aux, data } | ColBuffer::Binary { aux, data } => {
                aux.len() * std::mem::size_of::<i64>() + data.len()
            }
        }
    }

    fn capacity_bytes(&self) -> usize {
        match self {
            ColBuffer::Timestamps(data) => data.capacity() * std::mem::size_of::<i64>(),
            ColBuffer::Fixed { data, .. } => data.capacity(),
            ColBuffer::Varchar { aux, data } => aux.capacity() + data.capacity(),
            ColBuffer::String { aux, data } | ColBuffer::Binary { aux, data } => {
                aux.capacity() * std::mem::size_of::<i64>() + data.capacity()
            }
        }
    }

    fn reset_for_reuse_capped(
        &mut self,
        allocator: &QdbAllocator,
        max_retain_bytes: usize,
    ) -> ParquetResult<()> {
        match self {
            ColBuffer::Timestamps(data) => {
                data.clear();
                if max_retain_bytes == 0
                    || data.capacity() * std::mem::size_of::<i64>() > max_retain_bytes
                {
                    *data = AcVec::new_in(allocator.clone());
                }
            }
            ColBuffer::Fixed { data, .. } => {
                data.clear();
                if max_retain_bytes == 0 || data.capacity() > max_retain_bytes {
                    *data = AcVec::new_in(allocator.clone());
                }
            }
            ColBuffer::Varchar { aux, data } => {
                aux.clear();
                if max_retain_bytes == 0 || aux.capacity() > max_retain_bytes {
                    *aux = AcVec::new_in(allocator.clone());
                }
                data.clear();
                if max_retain_bytes == 0 || data.capacity() > max_retain_bytes {
                    *data = AcVec::new_in(allocator.clone());
                }
            }
            ColBuffer::String { aux, data } | ColBuffer::Binary { aux, data } => {
                aux.clear();
                if max_retain_bytes == 0
                    || aux.capacity() * std::mem::size_of::<i64>() > max_retain_bytes
                {
                    *aux = AcVec::new_in(allocator.clone());
                }
                data.clear();
                if max_retain_bytes == 0 || data.capacity() > max_retain_bytes {
                    *data = AcVec::new_in(allocator.clone());
                }
                vec_push(aux, 0i64)?;
            }
        }
        Ok(())
    }

    fn truncate_to_rows(&mut self, rows: usize) {
        match self {
            ColBuffer::Timestamps(data) => data.truncate(rows),
            ColBuffer::Fixed { data, elem_size, .. } => data.truncate(rows * *elem_size),
            ColBuffer::Varchar { aux, data } => {
                aux.truncate(rows * 16);
                if rows == 0 {
                    data.truncate(0);
                } else {
                    let base = (rows - 1) * 16;
                    let off_bytes = [
                        aux[base + 10],
                        aux[base + 11],
                        aux[base + 12],
                        aux[base + 13],
                        aux[base + 14],
                        aux[base + 15],
                        0,
                        0,
                    ];
                    let mut prev_data_len = u64::from_le_bytes(off_bytes) as usize;
                    let flags = aux[base];
                    if (flags & (HEADER_FLAG_INLINED | HEADER_FLAG_NULL)) == 0 {
                        let header = u32::from_le_bytes([
                            aux[base],
                            aux[base + 1],
                            aux[base + 2],
                            aux[base + 3],
                        ]);
                        prev_data_len += (header >> HEADER_FLAGS_WIDTH) as usize;
                    }
                    data.truncate(prev_data_len);
                }
            }
            ColBuffer::String { aux, data } | ColBuffer::Binary { aux, data } => {
                aux.truncate(rows + 1);
                let prev_data_len = aux[rows] as usize;
                data.truncate(prev_data_len);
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
            if desc.layout == LAYOUT_VARCHAR_SLICE && desc.aux_ptr != 0 {
                let mut out_of_line_bytes = 0usize;
                let aux_base = desc.aux_ptr as *const u8;
                for r in lo..hi {
                    // SAFETY: caller guarantees valid descriptors for rows in [lo..hi).
                    let header = unsafe {
                        let phys = mapped_row(desc, r);
                        ptr::read_unaligned(aux_base.add(phys * 16) as *const u32)
                    };
                    if (header & (HEADER_FLAG_NULL as u32)) == 0 {
                        let len = (header >> HEADER_FLAGS_WIDTH) as usize;
                        if len > VARCHAR_MAX_BYTES_FULLY_INLINED && len < LENGTH_LIMIT_BYTES {
                            out_of_line_bytes = out_of_line_bytes.saturating_add(len);
                        }
                    }
                }
                if out_of_line_bytes > 0 {
                    vec_reserve(data, out_of_line_bytes)?;
                }
            } else if desc.layout == LAYOUT_VARCHAR && desc.aux_ptr != 0 {
                let mut out_of_line_bytes = 0usize;
                let aux_base = desc.aux_ptr as *const u8;
                for r in lo..hi {
                    // SAFETY: caller guarantees valid descriptors for rows in [lo..hi).
                    let raw = unsafe {
                        let phys = mapped_row(desc, r);
                        ptr::read_unaligned(aux_base.add(phys * 16) as *const u32)
                    };
                    if (raw & ((HEADER_FLAG_NULL | HEADER_FLAG_INLINED) as u32)) == 0 {
                        let len = ((raw >> HEADER_FLAGS_WIDTH) & 0x0FFF_FFFF) as usize;
                        if len > VARCHAR_MAX_BYTES_FULLY_INLINED && len < LENGTH_LIMIT_BYTES {
                            out_of_line_bytes = out_of_line_bytes.saturating_add(len);
                        }
                    }
                }
                if out_of_line_bytes > 0 {
                    vec_reserve(data, out_of_line_bytes)?;
                }
            }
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
            let mut total_data_bytes = 0usize;
            for r in lo..hi {
                // SAFETY: caller guarantees valid string data/aux pointers.
                let byte_len = unsafe {
                    let phys = mapped_row(desc, r);
                    let off = *(desc.aux_ptr as *const i64).add(phys) as usize;
                    let cell_ptr = (desc.data_ptr as *const u8).add(off);
                    let char_len = ptr::read_unaligned(cell_ptr as *const i32);
                    if char_len < 0 {
                        4
                    } else {
                        4 + (char_len as usize) * 2
                    }
                };
                total_data_bytes = total_data_bytes.saturating_add(byte_len);
            }
            vec_reserve(data, total_data_bytes)?;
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
            let mut total_data_bytes = 0usize;
            for r in lo..hi {
                // SAFETY: caller guarantees valid binary data/aux pointers.
                let byte_len = unsafe {
                    let phys = mapped_row(desc, r);
                    let off = *(desc.aux_ptr as *const i64).add(phys) as usize;
                    let cell_ptr = (desc.data_ptr as *const u8).add(off);
                    let bin_len = ptr::read_unaligned(cell_ptr as *const i64);
                    if bin_len < 0 {
                        8
                    } else {
                        8 + (bin_len as usize)
                    }
                };
                total_data_bytes = total_data_bytes.saturating_add(byte_len);
            }
            vec_reserve(data, total_data_bytes)?;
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
            if desc.layout == LAYOUT_VARCHAR_SLICE && desc.aux_ptr != 0 {
                let mut out_of_line_bytes = 0usize;
                let aux_base = desc.aux_ptr as *const u8;
                for &r in rows {
                    // SAFETY: r is a valid row index in the batch.
                    let header = unsafe {
                        let phys = mapped_row(desc, r as usize);
                        ptr::read_unaligned(aux_base.add(phys * 16) as *const u32)
                    };
                    if (header & (HEADER_FLAG_NULL as u32)) == 0 {
                        let len = (header >> HEADER_FLAGS_WIDTH) as usize;
                        if len > VARCHAR_MAX_BYTES_FULLY_INLINED && len < LENGTH_LIMIT_BYTES {
                            out_of_line_bytes = out_of_line_bytes.saturating_add(len);
                        }
                    }
                }
                if out_of_line_bytes > 0 {
                    vec_reserve(data, out_of_line_bytes)?;
                }
            } else if desc.layout == LAYOUT_VARCHAR && desc.aux_ptr != 0 {
                let mut out_of_line_bytes = 0usize;
                let aux_base = desc.aux_ptr as *const u8;
                for &r in rows {
                    // SAFETY: r is a valid row index in the batch.
                    let raw = unsafe {
                        let phys = mapped_row(desc, r as usize);
                        ptr::read_unaligned(aux_base.add(phys * 16) as *const u32)
                    };
                    if (raw & ((HEADER_FLAG_NULL | HEADER_FLAG_INLINED) as u32)) == 0 {
                        let len = ((raw >> HEADER_FLAGS_WIDTH) & 0x0FFF_FFFF) as usize;
                        if len > VARCHAR_MAX_BYTES_FULLY_INLINED && len < LENGTH_LIMIT_BYTES {
                            out_of_line_bytes = out_of_line_bytes.saturating_add(len);
                        }
                    }
                }
                if out_of_line_bytes > 0 {
                    vec_reserve(data, out_of_line_bytes)?;
                }
            }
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
            let mut total_data_bytes = 0usize;
            for &r in rows {
                // SAFETY: r is a valid row index in the batch.
                let byte_len = unsafe {
                    let phys = mapped_row(desc, r as usize);
                    let off = *(desc.aux_ptr as *const i64).add(phys) as usize;
                    let cell_ptr = (desc.data_ptr as *const u8).add(off);
                    let char_len = ptr::read_unaligned(cell_ptr as *const i32);
                    if char_len < 0 {
                        4
                    } else {
                        4 + (char_len as usize) * 2
                    }
                };
                total_data_bytes = total_data_bytes.saturating_add(byte_len);
            }
            vec_reserve(data, total_data_bytes)?;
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
            let mut total_data_bytes = 0usize;
            for &r in rows {
                // SAFETY: r is a valid row index in the batch.
                let byte_len = unsafe {
                    let phys = mapped_row(desc, r as usize);
                    let off = *(desc.aux_ptr as *const i64).add(phys) as usize;
                    let cell_ptr = (desc.data_ptr as *const u8).add(off);
                    let bin_len = ptr::read_unaligned(cell_ptr as *const i64);
                    if bin_len < 0 {
                        8
                    } else {
                        8 + (bin_len as usize)
                    }
                };
                total_data_bytes = total_data_bytes.saturating_add(byte_len);
            }
            vec_reserve(data, total_data_bytes)?;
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
// Stable Timestamp Sort (via crate::kernel::sort::run) + Column Gather
// ---------------------------------------------------------------------------

/// Computes the stable permutation order that sorts signed `i64` timestamps `ts` ascending,
/// also writing the sorted timestamps into `sorted_ts_out`.
pub(crate) fn sort_timestamps(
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

    let mut entries: AcVec<Fixed<1>> = AcVec::new_in(allocator.clone());
    vec_reserve(&mut entries, n)?;
    for (i, &v) in ts.iter().enumerate() {
        entries
            .push(Fixed { words: [(v as u64) ^ SIGN_FLIP], row: i as u64 })
            .map_err(|_| oom_err())?;
    }
    let mut scratch = Scratch::<Fixed<1>>::new(allocator.clone(), Tier::detect());
    sort_run(&mut entries, &mut scratch, true, KeyOrder::Unknown);
    drop(scratch);

    for e in entries.iter() {
        sorted_ts
            .push((e.words[0] ^ SIGN_FLIP) as i64)
            .map_err(|_| oom_err())?;
        order.push(e.row as u32).map_err(|_| oom_err())?;
    }
    Ok((sorted_ts, order))
}

/// Computes ONLY the stable sort permutation `order` for signed `i64` timestamps `ts` ascending,
/// reusing caller-owned scratch buffers to avoid allocating `sorted_ts` and repeated sort buffers.
fn sort_timestamps_order_only(
    ts: &[i64],
    allocator: &QdbAllocator,
    entries: &mut AcVec<Fixed<1>>,
    order: &mut AcVec<u32>,
    scratch: &mut Option<Scratch<Fixed<1>>>,
) -> ParquetResult<()> {
    const SIGN_FLIP: u64 = 1u64 << 63;

    entries.clear();
    order.clear();
    let n = ts.len();
    if n == 0 {
        return Ok(());
    }
    if n > u32::MAX as usize {
        return Err(fmt_err!(
            Unsupported,
            "partition row count {} exceeds u32::MAX",
            n
        ));
    }

    vec_reserve(entries, n)?;
    for (i, &v) in ts.iter().enumerate() {
        entries
            .push(Fixed { words: [(v as u64) ^ SIGN_FLIP], row: i as u64 })
            .map_err(|_| oom_err())?;
    }
    let sc =
        scratch.get_or_insert_with(|| Scratch::<Fixed<1>>::new(allocator.clone(), Tier::detect()));
    sort_run(entries, sc, true, KeyOrder::Unknown);

    vec_reserve(order, n)?;
    for e in entries.iter() {
        order.push(e.row as u32).map_err(|_| oom_err())?;
    }
    Ok(())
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

/// Writeback cadence (`32 MiB`) for non-blocking `sync_file_range(SYNC_FILE_RANGE_WRITE)`
/// on Linux during Stage-2 Parquet/Native partition emission.
#[cfg(target_os = "linux")]
const SYNC_FILE_RANGE_CHUNK_BYTES: u64 = 32 * 1024 * 1024;

/// Best-effort non-blocking Linux writeback hint for an already-written range on `file`.
#[inline]
fn advise_async_writeback(file: &File, offset: u64, len: u64) {
    #[cfg(target_os = "linux")]
    {
        use std::os::unix::io::AsRawFd;
        if len > 0 {
            // SAFETY: `file.as_raw_fd()` is a live open FD; `SYNC_FILE_RANGE_WRITE` is non-blocking.
            unsafe {
                let _ = libc::sync_file_range(
                    file.as_raw_fd(),
                    offset as libc::off64_t,
                    len as libc::off64_t,
                    libc::SYNC_FILE_RANGE_WRITE,
                );
            }
        }
    }
    #[cfg(not(target_os = "linux"))]
    {
        let _ = (file, offset, len);
    }
}

/// Buffered `Write` wrapper around `File` that coalesces small page/header writes
/// via a 64 KiB `BufWriter` and triggers non-blocking Linux background writeback
/// every `32 MiB` so multi-GB partition writes overlap disk flushing with CPU encoding.
struct SyncRangeWriter {
    writer: BufWriter<File>,
    #[cfg(target_os = "linux")]
    written_bytes: u64,
    #[cfg(target_os = "linux")]
    synced_bytes: u64,
}

impl SyncRangeWriter {
    #[inline]
    fn new(file: File) -> Self {
        Self {
            writer: BufWriter::with_capacity(64 * 1024, file),
            #[cfg(target_os = "linux")]
            written_bytes: 0,
            #[cfg(target_os = "linux")]
            synced_bytes: 0,
        }
    }
}

impl Write for SyncRangeWriter {
    #[inline]
    fn write(&mut self, buf: &[u8]) -> std::io::Result<usize> {
        let n = self.writer.write(buf)?;
        #[cfg(target_os = "linux")]
        {
            self.written_bytes = self.written_bytes.saturating_add(n as u64);
            if self.written_bytes.saturating_sub(self.synced_bytes) >= SYNC_FILE_RANGE_CHUNK_BYTES {
                self.writer.flush()?;
                let flush_end = self.written_bytes & !4095u64;
                let len = flush_end.saturating_sub(self.synced_bytes);
                if len > 0 {
                    advise_async_writeback(self.writer.get_ref(), self.synced_bytes, len);
                    self.synced_bytes = flush_end;
                }
            }
        }
        Ok(n)
    }

    #[inline]
    fn flush(&mut self) -> std::io::Result<()> {
        self.writer.flush()?;
        #[cfg(target_os = "linux")]
        {
            if self.synced_bytes > 0 {
                let tail = self.written_bytes.saturating_sub(self.synced_bytes);
                if tail > 0 {
                    advise_async_writeback(self.writer.get_ref(), self.synced_bytes, tail);
                    self.synced_bytes = self.written_bytes;
                }
            }
        }
        Ok(())
    }
}

struct StreamedPartitionWriter {
    chunked: ChunkedWriter<SyncRangeWriter>,
    additional_meta: Vec<KeyValue>,
    sorting_columns: Option<Vec<SortingColumn>>,
    dest_path: String,
    parquet_meta_fd: i32,
    seq_txn: SeqTxn,
    col_not_null_hints: Vec<bool>,
}

/// Disjoint per-column slot inside [`PartitionBuffer`] allowing lock-free parallel
/// column permutation or materialization across distinct column indices when orchestrated
/// by an external scheduler (QuestDB Java `WorkerPool`).
struct ColSlot(UnsafeCell<ColBuffer>);

// SAFETY: Concurrent access through `&ColSlot` is restricted to distinct column indices
// scheduled by the caller with a happens-before barrier before any shared read or `&mut`.
unsafe impl Sync for ColSlot {}

impl ColSlot {
    #[inline]
    fn new(buf: ColBuffer) -> Self {
        Self(UnsafeCell::new(buf))
    }

    #[inline]
    fn get_mut(&mut self) -> &mut ColBuffer {
        self.0.get_mut()
    }

    #[inline]
    fn into_inner(self) -> ColBuffer {
        self.0.into_inner()
    }

    /// # Safety
    /// Caller must ensure no concurrent mutable reference exists to this column slot.
    #[inline]
    unsafe fn as_ref_unchecked(&self) -> &ColBuffer {
        unsafe { &*self.0.get() }
    }

    /// # Safety
    /// Caller must ensure exclusive access to this column slot.
    #[inline]
    #[allow(clippy::mut_from_ref)]
    unsafe fn as_mut_unchecked(&self) -> &mut ColBuffer {
        unsafe { &mut *self.0.get() }
    }
}

/// Disjoint per-partition slot inside [`DirectParquetSink`] allowing lock-free parallel
/// per-partition sort, symbol remap, and encode across distinct partition indices.
struct PartitionSlot(UnsafeCell<PartitionBuffer>);

// SAFETY: Concurrent access through `&PartitionSlot` is restricted to distinct partition
// indices (or distinct column slots within one partition) scheduled by the caller.
unsafe impl Sync for PartitionSlot {}

impl PartitionSlot {
    #[inline]
    fn new(part: PartitionBuffer) -> Self {
        Self(UnsafeCell::new(part))
    }

    #[inline]
    fn get_mut(&mut self) -> &mut PartitionBuffer {
        self.0.get_mut()
    }

    #[inline]
    fn into_inner(self) -> PartitionBuffer {
        self.0.into_inner()
    }

    /// # Safety
    /// Caller must ensure no concurrent mutable reference exists to this partition slot.
    #[inline]
    unsafe fn as_ref_unchecked(&self) -> &PartitionBuffer {
        unsafe { &*self.0.get() }
    }

    /// # Safety
    /// Caller must ensure exclusive access to this partition slot.
    #[inline]
    #[allow(clippy::mut_from_ref)]
    unsafe fn as_mut_unchecked(&self) -> &mut PartitionBuffer {
        unsafe { &mut *self.0.get() }
    }
}

/// Populates `ColBufDesc` entries (`[data_addr, aux_addr, data_size, aux_size, col_top]`)
/// pointing directly at column buffers without copying bytes.
///
/// # Safety
/// Caller must ensure no concurrent writer mutates `cols` or `remapped_syms`.
unsafe fn fill_col_buf_descs_from_slots(
    cols: &[ColSlot],
    remapped_syms: &[UnsafeCell<Option<AcVec<i32>>>],
    row_count: usize,
    row_offset: i64,
    out: &mut [ColBufDesc],
) {
    for (c, dst) in out.iter_mut().enumerate() {
        if row_count == 0 || c >= cols.len() {
            *dst = ColBufDesc {
                data_addr: 0,
                aux_addr: 0,
                data_size: 0,
                aux_size: 0,
                col_top: i64::MAX,
            };
            continue;
        }
        let col = unsafe { cols[c].as_ref_unchecked() };
        *dst = match col {
            ColBuffer::Timestamps(ts) => {
                if ts.is_empty() {
                    ColBufDesc {
                        data_addr: 0,
                        aux_addr: 0,
                        data_size: 0,
                        aux_size: 0,
                        col_top: i64::MAX,
                    }
                } else {
                    ColBufDesc {
                        data_addr: ts.as_ptr() as i64,
                        aux_addr: 0,
                        data_size: (ts.len() * std::mem::size_of::<i64>()) as i64,
                        aux_size: 0,
                        col_top: row_offset,
                    }
                }
            }
            ColBuffer::Fixed { data, .. } => {
                let remapped = remapped_syms
                    .get(c)
                    .and_then(|cell| unsafe { (&*cell.get()).as_ref() });
                if let Some(rm) = remapped {
                    if rm.is_empty() {
                        ColBufDesc {
                            data_addr: 0,
                            aux_addr: 0,
                            data_size: 0,
                            aux_size: 0,
                            col_top: i64::MAX,
                        }
                    } else {
                        ColBufDesc {
                            data_addr: rm.as_ptr() as i64,
                            aux_addr: 0,
                            data_size: (rm.len() * std::mem::size_of::<i32>()) as i64,
                            aux_size: 0,
                            col_top: row_offset,
                        }
                    }
                } else if data.is_empty() {
                    ColBufDesc {
                        data_addr: 0,
                        aux_addr: 0,
                        data_size: 0,
                        aux_size: 0,
                        col_top: i64::MAX,
                    }
                } else {
                    ColBufDesc {
                        data_addr: data.as_ptr() as i64,
                        aux_addr: 0,
                        data_size: data.len() as i64,
                        aux_size: 0,
                        col_top: row_offset,
                    }
                }
            }
            ColBuffer::Varchar { aux, data } => {
                if aux.is_empty() {
                    ColBufDesc {
                        data_addr: 0,
                        aux_addr: 0,
                        data_size: 0,
                        aux_size: 0,
                        col_top: i64::MAX,
                    }
                } else {
                    ColBufDesc {
                        data_addr: if data.is_empty() {
                            0
                        } else {
                            data.as_ptr() as i64
                        },
                        aux_addr: aux.as_ptr() as i64,
                        data_size: data.len() as i64,
                        aux_size: aux.len() as i64,
                        col_top: row_offset,
                    }
                }
            }
            ColBuffer::String { aux, data } | ColBuffer::Binary { aux, data } => {
                if aux.len() <= 1 {
                    ColBufDesc {
                        data_addr: 0,
                        aux_addr: 0,
                        data_size: 0,
                        aux_size: 0,
                        col_top: i64::MAX,
                    }
                } else {
                    ColBufDesc {
                        data_addr: if data.is_empty() {
                            0
                        } else {
                            data.as_ptr() as i64
                        },
                        aux_addr: aux.as_ptr() as i64,
                        data_size: data.len() as i64,
                        aux_size: (aux.len() * std::mem::size_of::<i64>()) as i64,
                        col_top: row_offset,
                    }
                }
            }
        };
    }
}

struct PartitionBuffer {
    partition_ts: i64,
    row_count: usize,
    flushed_rows: usize,
    spilled_rows: usize,
    buffered_rows: usize,
    min_ts: i64,
    max_ts: i64,
    last_ts: i64,
    flushed_max_ts: i64,
    is_sorted: bool,
    cols: Vec<ColSlot>,
    /// Retained capacity bytes while `buffered_rows == 0 && !cols.is_empty()` between spills.
    idle_retained_cap_bytes: usize,
    /// Temporary sort permutation computed by `prepare_sort` and consumed by parallel
    /// `permute_column_disjoint` calls before being released in `finish_sort`.
    sort_order: Option<AcVec<u32>>,
    /// Disjoint per-column globally-remapped SYMBOL buffers (keeping `cols[c]` intact with
    /// local symbol IDs so fallback WAL draining remains safe if atomic commit declines).
    remapped_syms: Vec<UnsafeCell<Option<AcVec<i32>>>>,
    stream_writer: Option<StreamedPartitionWriter>,
    is_finalized: bool,
    is_stream_corrupted: bool,
    finalized_file_size: u64,
}

// SAFETY: `cols` (`ColSlot`) and `remapped_syms` (`UnsafeCell`) are only accessed concurrently
// at disjoint column indices under the caller's barrier protocol.
unsafe impl Sync for PartitionBuffer {}

impl PartitionBuffer {
    fn new(partition_ts: i64, specs: &[ColSpec], allocator: &QdbAllocator) -> ParquetResult<Self> {
        let mut cols = Vec::with_capacity(specs.len());
        let mut remapped_syms = Vec::with_capacity(specs.len());
        for spec in specs {
            cols.push(ColSlot::new(ColBuffer::new(spec, allocator)?));
            remapped_syms.push(UnsafeCell::new(None));
        }
        Ok(Self {
            partition_ts,
            row_count: 0,
            flushed_rows: 0,
            spilled_rows: 0,
            buffered_rows: 0,
            min_ts: i64::MAX,
            max_ts: i64::MIN,
            last_ts: i64::MIN,
            flushed_max_ts: i64::MIN,
            is_sorted: true,
            cols,
            idle_retained_cap_bytes: 0,
            sort_order: None,
            remapped_syms,
            stream_writer: None,
            is_finalized: false,
            is_stream_corrupted: false,
            finalized_file_size: 0,
        })
    }

    fn ensure_cols_initialized(
        &mut self,
        specs: &[ColSpec],
        allocator: &QdbAllocator,
    ) -> ParquetResult<()> {
        if self.cols.is_empty() {
            let mut cols = Vec::with_capacity(specs.len());
            for spec in specs {
                cols.push(ColSlot::new(ColBuffer::new(spec, allocator)?));
            }
            self.cols = cols;
        }
        if self.remapped_syms.len() != specs.len() {
            self.remapped_syms = (0..specs.len()).map(|_| UnsafeCell::new(None)).collect();
        }
        Ok(())
    }

    fn clear_remapped_syms(&mut self) {
        for slot in &mut self.remapped_syms {
            *slot.get_mut() = None;
        }
    }

    fn buffered_bytes(&self) -> usize {
        self.cols
            .iter()
            .map(|c| {
                // SAFETY: called under shared read with no concurrent column writer.
                unsafe { c.as_ref_unchecked() }.buffered_bytes()
            })
            .sum()
    }

    fn capacity_bytes(&self) -> usize {
        self.cols
            .iter()
            .map(|c| {
                // SAFETY: called under shared read with no concurrent column writer.
                unsafe { c.as_ref_unchecked() }.capacity_bytes()
            })
            .sum()
    }

    fn clear_cols_for_reuse(&mut self, allocator: &QdbAllocator) -> ParquetResult<()> {
        self.clear_cols_for_reuse_capped(allocator, 0)
    }

    fn truncate_cols_to_rows(&mut self, rows: usize) {
        for col in &mut self.cols {
            col.get_mut().truncate_to_rows(rows);
        }
    }

    fn clear_cols_for_reuse_capped(
        &mut self,
        allocator: &QdbAllocator,
        max_retain_bytes: usize,
    ) -> ParquetResult<()> {
        for col in &mut self.cols {
            col.get_mut()
                .reset_for_reuse_capped(allocator, max_retain_bytes)?;
        }
        self.clear_remapped_syms();
        Ok(())
    }

    fn stream_flags(&self) -> i64 {
        let mut flags = 0i64;
        if self.is_finalized {
            flags |= STREAM_FLAG_FINALIZED;
        }
        if self.is_sorted {
            flags |= STREAM_FLAG_SORTED;
        }
        if self.stream_writer.is_some() {
            flags |= STREAM_FLAG_OPEN_STREAM;
        }
        if self.spilled_rows > 0 {
            flags |= STREAM_FLAG_SPILLED;
        }
        flags
    }

    fn timestamp_slice(&self, ts_col_idx: usize) -> &[i64] {
        // SAFETY: no concurrent writer to the timestamp column during reads.
        match unsafe { self.cols[ts_col_idx].as_ref_unchecked() } {
            ColBuffer::Timestamps(data) => data.as_slice(),
            _ => unreachable!("designated timestamp column must be ColBuffer::Timestamps"),
        }
    }

    /// Computes the timestamp sort permutation if the buffered rows are out of order,
    /// replacing the timestamp column immediately and storing `sort_order` for subsequent
    /// parallel `permute_column_disjoint` calls. Returns `Ok(true)` if non-timestamp columns
    /// must be permuted, or `Ok(false)` if already sorted.
    fn prepare_sort(
        &mut self,
        ts_col_idx: usize,
        allocator: &QdbAllocator,
        cancel_flag: Option<&AtomicBool>,
    ) -> ParquetResult<bool> {
        check_cancelled(cancel_flag, "direct parquet sort cancelled")?;
        if self.buffered_rows <= 1 || self.is_sorted {
            self.sort_order = None;
            return Ok(false);
        }
        if is_non_decreasing_ts_simd(self.timestamp_slice(ts_col_idx)) {
            self.is_sorted = true;
            self.sort_order = None;
            return Ok(false);
        }
        let (sorted_ts, order) = sort_timestamps(self.timestamp_slice(ts_col_idx), allocator)?;
        if let ColBuffer::Timestamps(data) = self.cols[ts_col_idx].get_mut() {
            *data = sorted_ts;
        }
        self.sort_order = Some(order);
        Ok(true)
    }

    /// Permutes a single non-timestamp column `col_idx` according to `self.sort_order`.
    ///
    /// # Safety
    /// Caller must ensure `col_idx` is not accessed concurrently by any other thread and that
    /// `self.sort_order` is immutable for the duration of the call.
    unsafe fn permute_column_disjoint(
        &self,
        col_idx: usize,
        ts_col_idx: usize,
        allocator: &QdbAllocator,
        cancel_flag: Option<&AtomicBool>,
    ) -> ParquetResult<()> {
        check_cancelled(cancel_flag, "direct parquet sort cancelled")?;
        if col_idx == ts_col_idx || col_idx >= self.cols.len() {
            return Ok(());
        }
        let Some(order) = self.sort_order.as_deref() else {
            return Ok(());
        };
        let col_buf = unsafe { self.cols[col_idx].as_mut_unchecked() };
        permute_col_buffer(col_buf, order, allocator)
    }

    fn finish_sort(&mut self) {
        self.sort_order = None;
        self.is_sorted = true;
    }

    /// Remaps local symbol keys in `cols[col_idx]` into disjoint `remapped_syms[col_idx]`,
    /// preserving original local keys in `cols[col_idx]` for fallback WAL draining.
    ///
    /// # Safety
    /// Caller must ensure `col_idx` is not remapped concurrently by another thread and that
    /// `self.cols[col_idx]` is immutable for the duration of the call.
    unsafe fn remap_symbol_column_disjoint(
        &self,
        col_idx: usize,
        remap: &[i32],
        allocator: &QdbAllocator,
        cancel_flag: Option<&AtomicBool>,
    ) -> ParquetResult<()> {
        check_cancelled(cancel_flag, "direct parquet symbol remap cancelled")?;
        if col_idx >= self.cols.len() || col_idx >= self.remapped_syms.len() {
            return Err(fmt_err!(
                InvalidLayout,
                "remap column index {} out of bounds ({})",
                col_idx,
                self.cols.len()
            ));
        }
        if remap.is_empty() || self.buffered_rows == 0 {
            unsafe {
                *self.remapped_syms[col_idx].get() = None;
            }
            return Ok(());
        }
        let col = unsafe { self.cols[col_idx].as_ref_unchecked() };
        let mut mapped = AcVec::new_in(allocator.clone());
        match col {
            ColBuffer::Fixed { data, elem_size, .. } => {
                if *elem_size != 4 {
                    return Err(fmt_err!(
                        InvalidLayout,
                        "symbol column {} has unexpected fixed elem_size {} (expected 4)",
                        col_idx,
                        *elem_size
                    ));
                }
                let expected_bytes = self.buffered_rows.checked_mul(4).ok_or_else(oom_err)?;
                if data.len() != expected_bytes {
                    return Err(fmt_err!(
                        InvalidLayout,
                        "symbol column {} byte length {} does not match buffered_rows {} * 4",
                        col_idx,
                        data.len(),
                        self.buffered_rows
                    ));
                }
                vec_reserve(&mut mapped, self.buffered_rows)?;
                let base_ptr = data.as_ptr();
                for r in 0..self.buffered_rows {
                    // SAFETY: verified `data.len() == self.buffered_rows * 4`.
                    let k = unsafe { ptr::read_unaligned(base_ptr.add(r * 4) as *const i32) };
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
            _ => {
                return Err(fmt_err!(
                    InvalidLayout,
                    "column {} is not a fixed-width SYMBOL buffer",
                    col_idx
                ));
            }
        }
        unsafe {
            *self.remapped_syms[col_idx].get() = Some(mapped);
        }
        Ok(())
    }

    fn sort_if_needed(&mut self, ts_col_idx: usize, allocator: &QdbAllocator) -> ParquetResult<()> {
        if !self.prepare_sort(ts_col_idx, allocator, None)? {
            return Ok(());
        }
        let num_cols = self.cols.len();
        for c in 0..num_cols {
            if c == ts_col_idx {
                continue;
            }
            // SAFETY: exclusive `&mut self` access.
            unsafe { self.permute_column_disjoint(c, ts_col_idx, allocator, None)? };
        }
        self.finish_sort();
        Ok(())
    }

    fn column_buffer_ptrs(&self, col_idx: usize) -> Option<[u64; 4]> {
        let slot = self.cols.get(col_idx)?;
        // SAFETY: read-only access under caller synchronization.
        let col = unsafe { slot.as_ref_unchecked() };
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

/// Per-partition output target used by test helpers.
#[cfg(test)]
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
    pub row_group_max_bytes: Option<usize>,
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
    buckets: Option<Buckets>,
    max_valid_ts: i64,
    ts_scale_mode: i32,
    existing_partitions: HashSet<i64>,
    partition_map: HashMap<i64, usize>,
    partitions: Vec<PartitionSlot>,
    last_part_ts: i64,
    last_part_idx: usize,
    max_seen_part_ts: i64,
    has_cross_partition_ooo: bool,
    total_rows: usize,
    has_any_streamed: bool,
    // Bounded-memory LZ4 columnar sorted-run spill state (Mode 3, shared across COPY/CTAS/INSERT).
    spill_dir: Option<PathBuf>,
    spill_threshold_bytes: usize,
    spill_ram_budget: Option<Arc<AtomicUsize>>,
    spill_worker_id: u32,
    spill_writer: Option<SpillWriter>,
    has_spilled: bool,
    retained_idle_cap_bytes: usize,
    // Reusable batch-level scratch buffers tracked by QdbAllocator.
    scratch_ts: AcVec<i64>,
    scratch_part_ts: AcVec<i64>,
    scratch_indices: AcVec<u32>,
    scratch_counts: AcVec<u32>,
    scratch_offsets: AcVec<u32>,
    scratch_cursors: AcVec<u32>,
    scratch_part_ids: AcVec<u32>,
    // Reusable spill-sort scratch buffers capped at SORT_SCRATCH_CAP_BYTES.
    sort_entries_scratch: AcVec<Fixed<1>>,
    sort_order_scratch: AcVec<u32>,
    sort_scratch: Option<Scratch<Fixed<1>>>,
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
        let buckets = partition_buckets(partition_by, is_nano_ts);
        Ok(Self {
            scratch_ts: AcVec::new_in(allocator.clone()),
            scratch_part_ts: AcVec::new_in(allocator.clone()),
            scratch_indices: AcVec::new_in(allocator.clone()),
            scratch_counts: AcVec::new_in(allocator.clone()),
            scratch_offsets: AcVec::new_in(allocator.clone()),
            scratch_cursors: AcVec::new_in(allocator.clone()),
            scratch_part_ids: AcVec::new_in(allocator.clone()),
            sort_entries_scratch: AcVec::new_in(allocator.clone()),
            sort_order_scratch: AcVec::new_in(allocator.clone()),
            sort_scratch: None,
            allocator,
            table_name,
            specs,
            ts_col_idx,
            buckets,
            max_valid_ts,
            ts_scale_mode,
            existing_partitions,
            partition_map: HashMap::new(),
            partitions: Vec::new(),
            last_part_ts: i64::MIN,
            last_part_idx: usize::MAX,
            max_seen_part_ts: i64::MIN,
            has_cross_partition_ooo: false,
            total_rows: 0,
            has_any_streamed: false,
            spill_dir: None,
            spill_threshold_bytes: 0,
            spill_ram_budget: None,
            spill_worker_id: 0,
            spill_writer: None,
            has_spilled: false,
            retained_idle_cap_bytes: 0,
        })
    }

    /// Configures bounded-memory LZ4 columnar run spilling with an optional shared
    /// RAM-first compressed run pool budget (`ram_budget`).
    pub fn configure_spill_with_ram_budget(
        &mut self,
        dir: PathBuf,
        threshold_bytes: usize,
        ram_budget: Option<Arc<AtomicUsize>>,
        worker_id: u32,
    ) {
        self.spill_dir = Some(dir);
        self.spill_threshold_bytes = threshold_bytes;
        self.spill_ram_budget = ram_budget;
        self.spill_worker_id = worker_id;
    }

    #[inline]
    pub fn has_spilled(&self) -> bool {
        self.has_spilled
    }

    #[inline]
    pub fn has_any_streamed(&self) -> bool {
        self.has_any_streamed
    }

    fn evict_idle_retained_partitions(&mut self) {
        for slot in &mut self.partitions {
            let part = slot.get_mut();
            if part.buffered_rows == 0 && !part.cols.is_empty() {
                part.cols = Vec::new();
                part.clear_remapped_syms();
                part.idle_retained_cap_bytes = 0;
            }
        }
        self.retained_idle_cap_bytes = 0;
    }

    fn trim_sort_scratch(&mut self, release: bool) {
        if release {
            self.sort_entries_scratch = AcVec::new_in(self.allocator.clone());
            self.sort_order_scratch = AcVec::new_in(self.allocator.clone());
            self.sort_scratch = None;
            return;
        }
        self.sort_entries_scratch.clear();
        if self.sort_entries_scratch.capacity() * std::mem::size_of::<Fixed<1>>()
            > SORT_SCRATCH_CAP_BYTES
        {
            self.sort_entries_scratch = AcVec::new_in(self.allocator.clone());
        }
        self.sort_order_scratch.clear();
        if self.sort_order_scratch.capacity() * std::mem::size_of::<u32>() > SORT_SCRATCH_CAP_BYTES
        {
            self.sort_order_scratch = AcVec::new_in(self.allocator.clone());
        }
        if self
            .sort_scratch
            .as_ref()
            .is_some_and(|s| s.allocated() > SORT_SCRATCH_CAP_BYTES)
        {
            self.sort_scratch = None;
        }
    }

    /// Spills all currently buffered partitions to this sink's LZ4 sorted-run file if
    /// `total_buffered_bytes() >= spill_threshold_bytes`. First evicts cold idle partitions
    /// whose retained column capacities push `buffered + retained_idle_cap_bytes` over threshold.
    /// Returns `Ok(true)` if a spill ran.
    pub fn maybe_spill(&mut self, cancel_flag: Option<&AtomicBool>) -> ParquetResult<bool> {
        if self.spill_dir.is_none() || self.spill_threshold_bytes == 0 || self.has_any_streamed {
            return Ok(false);
        }
        let buffered = self.total_buffered_bytes();
        if buffered.saturating_add(self.retained_idle_cap_bytes) < self.spill_threshold_bytes {
            return Ok(false);
        }
        if self.retained_idle_cap_bytes > 0 {
            self.evict_idle_retained_partitions();
        }
        if buffered < self.spill_threshold_bytes {
            return Ok(false);
        }
        let release_buffers = self.spill_threshold_bytes < 4 * 1024 * 1024;
        self.spill_all_buffered_partitions_inner(cancel_flag, release_buffers)?;
        Ok(true)
    }

    /// Sorts every partition with `buffered_rows > 0`, writes LZ4-compressed columnar blocks
    /// to this sink's single append-only spill file, and releases all buffered `AcVec`s,
    /// idle retained capacities, sort scratch, and writer staging buffers back to `QdbAllocator`.
    pub fn spill_all_buffered_partitions(
        &mut self,
        cancel_flag: Option<&AtomicBool>,
    ) -> ParquetResult<()> {
        self.spill_all_buffered_partitions_inner(cancel_flag, true)
    }

    fn spill_all_buffered_partitions_inner(
        &mut self,
        cancel_flag: Option<&AtomicBool>,
        release_buffers: bool,
    ) -> ParquetResult<()> {
        if self.has_any_streamed {
            return Err(fmt_err!(
                InvalidLayout,
                "cannot spill partitions after ordered ChunkedWriter streaming has started"
            ));
        }
        let Some(ref dir) = self.spill_dir else {
            return Err(fmt_err!(
                InvalidLayout,
                "spill_all_buffered_partitions called without configured spill_dir"
            ));
        };
        let any_buffered = self
            .partitions
            .iter_mut()
            .any(|p| p.get_mut().buffered_rows > 0);
        if !any_buffered {
            if release_buffers {
                self.evict_idle_retained_partitions();
                self.trim_sort_scratch(true);
                if let Some(w) = self.spill_writer.as_mut() {
                    w.release_staging_buffers();
                }
            }
            return Ok(());
        }
        if self.spill_writer.is_none() {
            let max_block_raw = if self.spill_threshold_bytes > 0 {
                self.spill_threshold_bytes / 4
            } else {
                SPILL_MAX_BLOCK_RAW_BYTES
            };
            self.spill_writer = Some(SpillWriter::create_with_ram_budget(
                dir,
                self.spill_worker_id,
                max_block_raw,
                self.spill_ram_budget.clone(),
                self.allocator.clone(),
            )?);
        }
        let writer = self.spill_writer.as_mut().unwrap();
        let ts_col_idx = self.ts_col_idx;
        let allocator = &self.allocator;
        let specs_len = self.specs.len();
        let has_spilled = &mut self.has_spilled;
        let retained_idle_cap_bytes = &mut self.retained_idle_cap_bytes;
        let sort_entries_scratch = &mut self.sort_entries_scratch;
        let sort_order_scratch = &mut self.sort_order_scratch;
        let sort_scratch = &mut self.sort_scratch;
        let col_retain_cap = (self.spill_threshold_bytes / 16).clamp(64 * 1024, 4 * 1024 * 1024);

        for slot in &mut self.partitions {
            let part = slot.get_mut();
            if part.buffered_rows == 0 {
                continue;
            }
            if let Some(flag) = cancel_flag {
                if flag.load(Ordering::Relaxed) {
                    return Err(fmt_err!(Unsupported, "direct sink spill cancelled"));
                }
            }
            // Compute ONLY the timestamp sort permutation (4 B/row) reusing scratch buffers,
            // without duplicating whole column buffers via `permute_col_buffer`.
            let use_order = if part.buffered_rows > 1 && !part.is_sorted {
                if is_non_decreasing_ts_simd(part.timestamp_slice(ts_col_idx)) {
                    part.is_sorted = true;
                    false
                } else {
                    sort_timestamps_order_only(
                        part.timestamp_slice(ts_col_idx),
                        allocator,
                        sort_entries_scratch,
                        sort_order_scratch,
                        sort_scratch,
                    )?;
                    true
                }
            } else {
                false
            };
            let order_opt = if use_order {
                Some(sort_order_scratch.as_slice())
            } else {
                None
            };
            {
                let mut col_slices: Vec<SpillColSlice<'_>> = Vec::with_capacity(specs_len);
                for col_slot in &part.cols {
                    // SAFETY: exclusive `&mut self` access to `part`.
                    let col = unsafe { col_slot.as_ref_unchecked() };
                    let slice = match col {
                        ColBuffer::Timestamps(ts) => SpillColSlice::from_i64(ts.as_slice()),
                        ColBuffer::Fixed { data, elem_size, .. } => {
                            SpillColSlice::Fixed { data: data.as_slice(), elem_size: *elem_size }
                        }
                        ColBuffer::Varchar { aux, data } => {
                            SpillColSlice::Varchar { aux: aux.as_slice(), data: data.as_slice() }
                        }
                        ColBuffer::String { aux, data } => {
                            SpillColSlice::String { aux: aux.as_slice(), data: data.as_slice() }
                        }
                        ColBuffer::Binary { aux, data } => {
                            SpillColSlice::Binary { aux: aux.as_slice(), data: data.as_slice() }
                        }
                    };
                    col_slices.push(slice);
                }
                writer.spill_run(
                    part.partition_ts,
                    part.buffered_rows,
                    &col_slices,
                    order_opt,
                    cancel_flag,
                )?;
            }
            // Mark spilled immediately so any later partition failure never loses this run.
            *has_spilled = true;
            part.spilled_rows += part.buffered_rows;
            part.buffered_rows = 0;
            part.is_sorted = true;
            part.last_ts = i64::MIN;
            part.sort_order = None;
            part.clear_remapped_syms();
            if release_buffers {
                // Release all column AcVec allocations immediately back to QdbAllocator.
                part.cols = Vec::new();
                part.idle_retained_cap_bytes = 0;
            } else if part
                .clear_cols_for_reuse_capped(allocator, col_retain_cap)
                .is_ok()
            {
                let cap = part.capacity_bytes();
                part.idle_retained_cap_bytes = cap;
                *retained_idle_cap_bytes = retained_idle_cap_bytes.saturating_add(cap);
            } else {
                // Retention is strictly best-effort: if re-seeding String/Binary aux sentinel
                // hits OOM under tight RSS, release all column buffers and keep the spill valid.
                let _ = crate::allocator::take_last_alloc_error();
                part.cols = Vec::new();
                part.idle_retained_cap_bytes = 0;
            }
        }
        if release_buffers {
            self.evict_idle_retained_partitions();
            self.trim_sort_scratch(true);
            if let Some(w) = self.spill_writer.as_mut() {
                w.release_staging_buffers();
            }
        } else {
            self.trim_sort_scratch(false);
        }
        Ok(())
    }

    pub(crate) fn clear_batch_scratch(&mut self) {
        self.scratch_ts = AcVec::new_in(self.allocator.clone());
        self.scratch_part_ts = AcVec::new_in(self.allocator.clone());
        self.scratch_indices = AcVec::new_in(self.allocator.clone());
        self.scratch_counts = AcVec::new_in(self.allocator.clone());
        self.scratch_offsets = AcVec::new_in(self.allocator.clone());
        self.scratch_cursors = AcVec::new_in(self.allocator.clone());
        self.scratch_part_ids = AcVec::new_in(self.allocator.clone());
        self.trim_sort_scratch(true);
    }

    pub(crate) fn finish_spill_writer(
        &mut self,
    ) -> ParquetResult<Option<(SpillFileHandle, Vec<SpillRunMeta>)>> {
        match self.spill_writer.take() {
            Some(writer) => Ok(Some(writer.finish()?)),
            None => Ok(None),
        }
    }

    pub fn total_rows(&self) -> usize {
        self.total_rows
    }

    pub fn total_buffered_bytes(&self) -> usize {
        self.partitions
            .iter()
            .map(|p| {
                // SAFETY: called outside concurrent partition mutations.
                unsafe { p.as_ref_unchecked() }.buffered_bytes()
            })
            .sum()
    }

    pub fn total_allocated_bytes(&self) -> usize {
        self.partitions
            .iter()
            .map(|p| {
                // SAFETY: called outside concurrent partition mutations.
                let part = unsafe { p.as_ref_unchecked() };
                part.capacity_bytes().max(part.buffered_bytes())
            })
            .sum()
    }

    pub fn partition_count(&self) -> usize {
        self.partitions.len()
    }

    pub fn partition_summary(&self, idx: usize) -> Option<(i64, usize, i64, i64)> {
        self.partitions.get(idx).map(|slot| {
            // SAFETY: called outside concurrent mutations of partition `idx`.
            let p = unsafe { slot.as_ref_unchecked() };
            (p.partition_ts, p.row_count, p.min_ts, p.max_ts)
        })
    }

    pub fn partition_stream_state(&self, idx: usize) -> Option<(usize, usize, usize, i64)> {
        let extra = if self.has_cross_partition_ooo {
            STREAM_FLAG_CROSS_PART_OOO
        } else {
            0
        };
        self.partitions.get(idx).map(|slot| {
            // SAFETY: called outside concurrent mutations of partition `idx`.
            let p = unsafe { slot.as_ref_unchecked() };
            (
                p.flushed_rows,
                p.buffered_rows,
                p.buffered_bytes(),
                p.stream_flags() | extra,
            )
        })
    }

    /// Returns raw buffer pointers for fallback draining to `WalWriter` if a later batch overlaps.
    /// Layout written into `out` (4 longs): `[data_ptr, data_len, aux_ptr, aux_len]`.
    pub fn column_buffer_ptrs(&self, part_idx: usize, col_idx: usize) -> Option<[u64; 4]> {
        let slot = self.partitions.get(part_idx)?;
        // SAFETY: called outside concurrent mutations of `(part_idx, col_idx)`.
        unsafe { slot.as_ref_unchecked() }.column_buffer_ptrs(col_idx)
    }

    fn get_or_create_partition(&mut self, part_ts: i64) -> ParquetResult<usize> {
        if part_ts == self.last_part_ts && self.last_part_idx < self.partitions.len() {
            let idx = self.last_part_idx;
            let part = self.partitions[idx].get_mut();
            if part.cols.is_empty() {
                part.ensure_cols_initialized(&self.specs, &self.allocator)?;
            }
            if part.idle_retained_cap_bytes > 0 {
                self.retained_idle_cap_bytes = self
                    .retained_idle_cap_bytes
                    .saturating_sub(part.idle_retained_cap_bytes);
                part.idle_retained_cap_bytes = 0;
            }
            return Ok(idx);
        }
        let idx = if let Some(&existing) = self.partition_map.get(&part_ts) {
            let part = self.partitions[existing].get_mut();
            if part.cols.is_empty() {
                part.ensure_cols_initialized(&self.specs, &self.allocator)?;
            }
            if part.idle_retained_cap_bytes > 0 {
                self.retained_idle_cap_bytes = self
                    .retained_idle_cap_bytes
                    .saturating_sub(part.idle_retained_cap_bytes);
                part.idle_retained_cap_bytes = 0;
            }
            existing
        } else {
            let idx = self.partitions.len();
            let buf = PartitionBuffer::new(part_ts, &self.specs, &self.allocator)?;
            self.partitions.push(PartitionSlot::new(buf));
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

        let (p_lo, p_hi) = match self.buckets.as_ref() {
            None => (0, 0),
            Some(buckets) => {
                let mut bounds = [scan.min, scan.max];
                buckets.floor(Tier::detect(), &mut bounds);
                (bounds[0], bounds[1])
            }
        };

        // Fast path: 100% of rows in this batch fall into ONE partition!
        if p_lo == p_hi {
            if self.existing_partitions.contains(&p_lo) {
                return Ok(APPEND_OVERLAP);
            }
            if self.has_any_streamed {
                if let Some(&existing_idx) = self.partition_map.get(&p_lo) {
                    let existing = self.partitions[existing_idx].get_mut();
                    if existing.is_finalized
                        || (existing.flushed_rows > 0 && scan.min < existing.flushed_max_ts)
                    {
                        return Ok(APPEND_STREAM_OOO);
                    }
                }
            }
            let part_idx = self.get_or_create_partition(p_lo)?;
            if p_lo < self.max_seen_part_ts {
                self.has_cross_partition_ooo = true;
            } else if p_lo > self.max_seen_part_ts {
                self.max_seen_part_ts = p_lo;
            }
            let first_ts = ts_slice[0];
            let last_ts = ts_slice[row_count - 1];
            let part = self.partitions[part_idx].get_mut();
            let prev_rows = part.buffered_rows;
            // Write timestamp column (use scaled ts_slice directly!)
            if let ColBuffer::Timestamps(data) = part.cols[self.ts_col_idx].get_mut() {
                if let Err(err) = vec_extend_slice(data, ts_slice) {
                    part.truncate_cols_to_rows(prev_rows);
                    return Err(err);
                }
            }
            for (c, desc) in descs.iter().enumerate() {
                if c == self.ts_col_idx {
                    continue;
                }
                if let Err(err) = append_col_range(part.cols[c].get_mut(), desc, 0, row_count) {
                    part.truncate_cols_to_rows(prev_rows);
                    return Err(err);
                }
            }
            if part.buffered_rows > 0 && first_ts < part.last_ts {
                part.is_sorted = false;
            }
            part.is_sorted &= scan.is_non_decreasing;
            part.row_count += row_count;
            part.buffered_rows += row_count;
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
        bucket_timestamps_simd(ts_slice, &mut self.scratch_part_ts, self.buckets.as_ref());

        // Pre-validate overlap against existing_partitions and streaming monotonicity
        // AND count contiguous runs before mutating any partition buffer.
        let mut run_count = 1usize;
        let mut prev_p = self.scratch_part_ts[0];
        if !self.existing_partitions.is_empty() && self.existing_partitions.contains(&prev_p) {
            return Ok(APPEND_OVERLAP);
        }
        if self.has_any_streamed {
            for i in 0..row_count {
                let p = self.scratch_part_ts[i];
                if let Some(&existing_idx) = self.partition_map.get(&p) {
                    let existing = self.partitions[existing_idx].get_mut();
                    if existing.is_finalized
                        || (existing.flushed_rows > 0 && ts_slice[i] < existing.flushed_max_ts)
                    {
                        return Ok(APPEND_STREAM_OOO);
                    }
                }
            }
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
                if p < self.max_seen_part_ts {
                    self.has_cross_partition_ooo = true;
                } else if p > self.max_seen_part_ts {
                    self.max_seen_part_ts = p;
                }
                let run_ts = &ts_slice[run_lo..run_hi];
                let run_scan = scan_timestamps_simd(run_ts, self.max_valid_ts);
                let part = self.partitions[part_idx].get_mut();
                let prev_rows = part.buffered_rows;
                if let ColBuffer::Timestamps(data) = part.cols[self.ts_col_idx].get_mut() {
                    if let Err(err) = vec_extend_slice(data, run_ts) {
                        part.truncate_cols_to_rows(prev_rows);
                        return Err(err);
                    }
                }
                for (c, desc) in descs.iter().enumerate() {
                    if c == self.ts_col_idx {
                        continue;
                    }
                    if let Err(err) = append_col_range(part.cols[c].get_mut(), desc, run_lo, run_hi)
                    {
                        part.truncate_cols_to_rows(prev_rows);
                        return Err(err);
                    }
                }
                if part.buffered_rows > 0 && run_ts[0] < part.last_ts {
                    part.is_sorted = false;
                }
                part.is_sorted &= run_scan.is_non_decreasing;
                part.row_count += run_len;
                part.buffered_rows += run_len;
                if run_scan.min < part.min_ts {
                    part.min_ts = run_scan.min;
                }
                if run_scan.max > part.max_ts {
                    part.max_ts = run_scan.max;
                }
                part.last_ts = run_ts[run_len - 1];
                self.total_rows += run_len;
                run_lo = run_hi;
            }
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
            if p < self.max_seen_part_ts {
                self.has_cross_partition_ooo = true;
            } else if p > self.max_seen_part_ts {
                self.max_seen_part_ts = p;
            }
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
            let part = self.partitions[pid].get_mut();
            let prev_rows = part.buffered_rows;

            // Gather timestamps for this partition and track min/max/sorted.
            let mut p_min = i64::MAX;
            let mut p_max = i64::MIN;
            let mut p_sorted = true;
            let mut prev_t = if part.buffered_rows > 0 {
                part.last_ts
            } else {
                i64::MIN
            };
            if let ColBuffer::Timestamps(data) = part.cols[self.ts_col_idx].get_mut() {
                if let Err(err) = vec_reserve(data, cnt) {
                    part.truncate_cols_to_rows(prev_rows);
                    return Err(err);
                }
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
                    if data.push(t).is_err() {
                        part.truncate_cols_to_rows(prev_rows);
                        return Err(oom_err());
                    }
                }
            }
            for (c, desc) in descs.iter().enumerate() {
                if c == self.ts_col_idx {
                    continue;
                }
                if let Err(err) = append_col_indexed(part.cols[c].get_mut(), desc, rows) {
                    part.truncate_cols_to_rows(prev_rows);
                    return Err(err);
                }
            }
            part.is_sorted &= p_sorted;
            part.row_count += cnt;
            part.buffered_rows += cnt;
            if p_min < part.min_ts {
                part.min_ts = p_min;
            }
            if p_max > part.max_ts {
                part.max_ts = p_max;
            }
            part.last_ts = prev_t;
            self.total_rows += cnt;
        }

        Ok(APPEND_OK)
    }

    // -----------------------------------------------------------------------
    // Mode 1 (In-RAM Single-Sink) Single-Threaded Kernels (ZERO Rayon)
    // -----------------------------------------------------------------------

    /// Checks whether partition `part_idx` is already sorted; if unsorted, radix-sorts its
    /// timestamp column in place and stores `sort_order` for subsequent per-column
    /// [`Self::permute_column`] calls. Returns `Ok(true)` if non-timestamp columns must be
    /// permuted, or `Ok(false)` if already sorted.
    ///
    /// Thread-safe across distinct `part_idx` values once batch ingestion has completed.
    pub fn prepare_sort(
        &self,
        part_idx: usize,
        cancel_flag: Option<&AtomicBool>,
    ) -> ParquetResult<bool> {
        let slot = self
            .partitions
            .get(part_idx)
            .ok_or_else(|| fmt_err!(InvalidLayout, "partition_idx {} out of range", part_idx))?;
        // SAFETY: caller schedules at most one thread on `part_idx` during `prepare_sort`.
        let part = unsafe { slot.as_mut_unchecked() };
        part.prepare_sort(self.ts_col_idx, &self.allocator, cancel_flag)
    }

    /// Permutes column `col_idx` of partition `part_idx` using `part.sort_order`.
    /// No-op when `col_idx == ts_col_idx` or `sort_order` is `None`.
    ///
    /// Thread-safe across distinct `(part_idx, col_idx)` pairs.
    pub fn permute_column(
        &self,
        part_idx: usize,
        col_idx: usize,
        cancel_flag: Option<&AtomicBool>,
    ) -> ParquetResult<()> {
        let slot = self
            .partitions
            .get(part_idx)
            .ok_or_else(|| fmt_err!(InvalidLayout, "partition_idx {} out of range", part_idx))?;
        // SAFETY: caller schedules distinct `(part_idx, col_idx)` pairs after `prepare_sort`.
        let part = unsafe { slot.as_ref_unchecked() };
        unsafe {
            part.permute_column_disjoint(col_idx, self.ts_col_idx, &self.allocator, cancel_flag)
        }
    }

    /// Releases `sort_order` and marks partition `part_idx` sorted.
    ///
    /// Thread-safe across distinct `part_idx` values after all `permute_column` calls finish.
    pub fn finish_sort(&self, part_idx: usize) -> ParquetResult<()> {
        let slot = self
            .partitions
            .get(part_idx)
            .ok_or_else(|| fmt_err!(InvalidLayout, "partition_idx {} out of range", part_idx))?;
        // SAFETY: caller runs `finish_sort` after the `permute_column` barrier for `part_idx`.
        let part = unsafe { slot.as_mut_unchecked() };
        part.finish_sort();
        Ok(())
    }

    /// Remaps local symbol keys in `cols[col_idx]` of partition `part_idx` into disjoint
    /// `remapped_syms[col_idx]` using `remap`, preserving original local keys in `cols[col_idx]`
    /// so fallback WAL draining remains safe if atomic commit declines.
    ///
    /// Thread-safe across distinct `(part_idx, col_idx)` pairs.
    pub fn remap_symbol_column(
        &self,
        part_idx: usize,
        col_idx: usize,
        remap: &[i32],
        cancel_flag: Option<&AtomicBool>,
    ) -> ParquetResult<()> {
        let spec = self.specs.get(col_idx).ok_or_else(|| {
            fmt_err!(
                InvalidLayout,
                "remap column index {} out of range ({})",
                col_idx,
                self.specs.len()
            )
        })?;
        if spec.col_type.tag() != ColumnTypeTag::Symbol {
            return Err(fmt_err!(
                InvalidLayout,
                "remap column index {} ('{}') is not a SYMBOL column",
                col_idx,
                spec.name
            ));
        }
        let slot = self
            .partitions
            .get(part_idx)
            .ok_or_else(|| fmt_err!(InvalidLayout, "partition_idx {} out of range", part_idx))?;
        // SAFETY: caller schedules distinct `(part_idx, col_idx)` pairs over immutable `cols[col_idx]`.
        let part = unsafe { slot.as_ref_unchecked() };
        unsafe { part.remap_symbol_column_disjoint(col_idx, remap, &self.allocator, cancel_flag) }
    }

    /// Releases temporary globally-remapped symbol buffers for `part_idx` once Parquet encoding
    /// and index building for that partition have completed.
    ///
    /// Thread-safe across distinct `part_idx` values outside active encode/index readers.
    pub fn release_remapped_symbols(&self, part_idx: usize) {
        if let Some(slot) = self.partitions.get(part_idx) {
            // SAFETY: caller ensures no active reader borrows `part_idx`'s remapped symbols.
            unsafe { slot.as_mut_unchecked() }.clear_remapped_syms();
        }
    }

    /// Populates `ColBufDesc` entries (5 longs / 40 bytes each) pointing directly at partition
    /// `part_idx`'s sorted, globally-remapped buffers (zero copy, `col_top = 0`).
    pub fn fill_col_descs(&self, part_idx: usize, out: &mut [ColBufDesc]) -> ParquetResult<()> {
        let slot = self
            .partitions
            .get(part_idx)
            .ok_or_else(|| fmt_err!(InvalidLayout, "partition_idx {} out of range", part_idx))?;
        // SAFETY: caller ensures sort & symbol remap completed for `part_idx`.
        let part = unsafe { slot.as_ref_unchecked() };
        unsafe {
            fill_col_buf_descs_from_slots(
                &part.cols,
                &part.remapped_syms,
                part.buffered_rows,
                0,
                out,
            );
        }
        Ok(())
    }

    /// Opens a single-threaded, bounded-window [`PartitionEncodeSession`] for Mode 1 partition
    /// `part_idx`. Thread-safe across distinct `part_idx` values.
    #[allow(clippy::too_many_arguments)]
    pub fn open_encode_session(
        &self,
        part_idx: usize,
        dest_path: &str,
        parquet_meta_fd: i32,
        symbol_descs: &[SymbolEncodeDesc],
        opts: DirectEncodeOptions,
        window_rgs: usize,
        byte_stream_split_enabled: bool,
    ) -> ParquetResult<Box<PartitionEncodeSession>> {
        if self.has_spilled {
            return Err(fmt_err!(
                InvalidLayout,
                "cannot open in-RAM encode session after spill mode has started"
            ));
        }
        let slot = self
            .partitions
            .get(part_idx)
            .ok_or_else(|| fmt_err!(InvalidLayout, "partition_idx {} out of range", part_idx))?;
        // SAFETY: caller invokes `open_encode_session` once per `part_idx` after sort/remap.
        let part = unsafe { slot.as_mut_unchecked() };
        if part.is_finalized || part.stream_writer.is_some() || part.is_stream_corrupted {
            return Err(fmt_err!(
                InvalidLayout,
                "partition {} is already streamed, corrupted, or finalized; use stream flush API",
                part_idx
            ));
        }
        PartitionEncodeSession::open_for_part(
            part,
            &self.table_name,
            &self.specs,
            self.ts_col_idx,
            &self.allocator,
            dest_path,
            parquet_meta_fd,
            symbol_descs,
            opts,
            window_rgs,
            byte_stream_split_enabled,
        )
    }

    // -----------------------------------------------------------------------
    // Mode 2 (Ordered Streaming) Single-Threaded Kernels (ZERO Rayon)
    // -----------------------------------------------------------------------

    /// Prepares ONE Mode-2 streaming chunk flush for `part_idx`: sorts buffered rows if needed,
    /// verifies monotonic timestamp order, remaps buffered symbol columns (preserving `part.cols`
    /// intact until commit), opens the streaming `ChunkedWriter` on first flush, computes exact
    /// row-group ranges, and returns a [`StreamFlushContext`] ready for parallel column-chunk
    /// encoding and concurrent `PartitionIndexStreamBuilder.pushBatch`.
    #[allow(clippy::too_many_arguments)]
    pub fn prepare_stream_flush(
        &mut self,
        part_idx: usize,
        dest_path: &str,
        parquet_meta_fd: i32,
        symbol_descs: &[SymbolEncodeDesc],
        opts: DirectEncodeOptions,
        window_rgs: usize,
        cancel_flag: Option<&AtomicBool>,
        byte_stream_split_enabled: bool,
    ) -> ParquetResult<Box<StreamFlushContext>> {
        if part_idx >= self.partitions.len() {
            return Err(fmt_err!(
                InvalidLayout,
                "partition_idx {} out of range",
                part_idx
            ));
        }
        if parquet_meta_fd < META_FD_CREATE_BESIDE_DATA {
            return Err(fmt_err!(
                InvalidLayout,
                "invalid parquet_meta_fd {} for partition {}",
                parquet_meta_fd,
                part_idx
            ));
        }
        check_cancelled(cancel_flag, "direct parquet stream flush cancelled")?;
        if self.has_spilled {
            return Err(fmt_err!(
                InvalidLayout,
                "cannot stream chunked flush after unsorted spill mode has started"
            ));
        }

        let num_cols = self.specs.len();
        {
            let part = self.partitions[part_idx].get_mut();
            if part.is_stream_corrupted {
                return Err(fmt_err!(
                    InvalidLayout,
                    "partition {} streaming state was corrupted by a previous aborted partial flush",
                    part_idx
                ));
            }
            if part.is_finalized {
                let prev_flushed_rows = part.row_count;
                let chunk_last_ts = part.flushed_max_ts;
                let sink_ptr: *mut DirectParquetSink = self;
                return Ok(Box::new(StreamFlushContext {
                    partition: None,
                    sink_ptr,
                    part_idx,
                    prev_flushed_rows,
                    chunk_rows: 0,
                    chunk_last_ts,
                    is_already_finalized: true,
                    committed: false,
                    stream_writer: None,
                    rgs_written: 0,
                    remapped_syms: Vec::new(),
                    col_cfg: None,
                    rg_ranges: Vec::new(),
                    slots: Vec::new(),
                    num_cols,
                    window_rgs: 0,
                }));
            }
        }

        let compression = writer_compression_from_i64(opts.compression_codec)
            .with_context(|_| "CompressionCodec".to_string())?;
        let version = version_from_i32(opts.version)?;
        let bloom_filter_cols = collect_bloom_filter_cols(&self.specs);
        let sym_by_col = validate_symbol_descs(&self.specs, symbol_descs)?;

        let ts_col_idx = self.ts_col_idx;
        let allocator = self.allocator.clone();

        let (prev_flushed_rows, chunk_rows, chunk_last_ts, existing_sw, remapped_syms) = {
            let part = self.partitions[part_idx].get_mut();
            let prev_flushed_rows = part.flushed_rows;
            let chunk_rows = part.buffered_rows;
            if chunk_rows == 0 {
                let existing_sw = part.stream_writer.take();
                let chunk_last_ts = part.flushed_max_ts;
                (prev_flushed_rows, 0, chunk_last_ts, existing_sw, Vec::new())
            } else {
                part.sort_if_needed(ts_col_idx, &allocator)?;
                let first_ts = part.timestamp_slice(ts_col_idx)[0];
                let last_ts = *part.timestamp_slice(ts_col_idx).last().unwrap();
                if part.flushed_rows > 0 && first_ts < part.flushed_max_ts {
                    return Err(fmt_err!(
                        InvalidLayout,
                        "streaming flush out of order: first_ts {} < flushed_max_ts {}",
                        first_ts,
                        part.flushed_max_ts
                    ));
                }
                let remapped_syms = build_remapped_symbol_cells(part, &sym_by_col, &allocator)?;
                let existing_sw = part.stream_writer.take();
                (
                    prev_flushed_rows,
                    chunk_rows,
                    last_ts,
                    existing_sw,
                    remapped_syms,
                )
            }
        };

        // Create `sink_ptr` AFTER all `&mut self` accesses finish so it stays valid under
        // Stacked Borrows; `StreamFlushContext` never creates `&mut *sink_ptr` while `partition`
        // is alive.
        let sink_ptr: *mut DirectParquetSink = self;

        if chunk_rows == 0 {
            return Ok(Box::new(StreamFlushContext {
                partition: None,
                sink_ptr,
                part_idx,
                prev_flushed_rows,
                chunk_rows: 0,
                chunk_last_ts,
                is_already_finalized: false,
                committed: false,
                stream_writer: existing_sw,
                rgs_written: 0,
                remapped_syms: Vec::new(),
                col_cfg: None,
                rg_ranges: Vec::new(),
                slots: Vec::new(),
                num_cols,
                window_rgs: 0,
            }));
        }

        // House `remapped_syms` and `existing_sw` inside `Box<StreamFlushContext>` BEFORE building
        // `partition`, so on any error below `Drop` restores `existing_sw` back to `part`.
        let mut ctx = Box::new(StreamFlushContext {
            partition: None,
            sink_ptr,
            part_idx,
            prev_flushed_rows,
            chunk_rows,
            chunk_last_ts,
            is_already_finalized: false,
            committed: false,
            stream_writer: existing_sw,
            rgs_written: 0,
            remapped_syms,
            col_cfg: None,
            rg_ranges: Vec::new(),
            slots: Vec::new(),
            num_cols,
            window_rgs: 0,
        });

        // SAFETY: `DirectParquetSink::{table_name, specs}` and `part.cols` are immutable until
        // `commit` or `Drop` (after `ctx.partition` is dropped). Only shared `&` reads occur here.
        let partition = unsafe {
            let sink_ref = &*sink_ptr;
            let part_ref = sink_ref.partitions[part_idx].as_ref_unchecked();
            build_partition_view_from_slots(
                &sink_ref.table_name,
                &sink_ref.specs,
                &part_ref.cols,
                &ctx.remapped_syms,
                chunk_rows,
                ts_col_idx,
                &sym_by_col,
                true,
            )?
        };

        if ctx.stream_writer.is_none() {
            let sw = open_streamed_partition_writer(
                &partition,
                dest_path,
                parquet_meta_fd,
                ts_col_idx,
                compression,
                version,
                &bloom_filter_cols,
                opts,
                byte_stream_split_enabled,
            )?;
            ctx.stream_writer = Some(sw);
        }

        let col_cfg = ctx
            .stream_writer
            .as_ref()
            .unwrap()
            .chunked
            .column_encode_config();
        let rg_ranges =
            compute_row_group_ranges(&partition, opts.row_group_size, opts.row_group_max_bytes);
        let win = if window_rgs == 0 {
            rg_ranges.len().max(1)
        } else {
            window_rgs.min(rg_ranges.len().max(1))
        };
        let slot_count = win.checked_mul(num_cols).ok_or_else(oom_err)?;
        let slots: Vec<UnsafeCell<Option<EncodedColumnChunk>>> =
            (0..slot_count).map(|_| UnsafeCell::new(None)).collect();

        ctx.partition = Some(partition);
        ctx.col_cfg = Some(col_cfg);
        ctx.rg_ranges = rg_ranges;
        ctx.slots = slots;
        ctx.window_rgs = win;
        Ok(ctx)
    }

    /// Closes any open streaming `ChunkedWriter<File>` handles into valid, readable Parquet files
    /// (writing their footers and `_pm`) while keeping un-flushed `part.cols` intact in RAM so
    /// Java can drain both already-streamed files and remaining buffered rows into `WalWriter`.
    pub fn abort_streaming_to_readable_parquet(&mut self) -> ParquetResult<()> {
        let ts_col_idx = self.ts_col_idx;
        let table_name = &self.table_name;
        let specs = &self.specs;
        let mut had_corrupted = false;
        for slot in &mut self.partitions {
            let part = slot.get_mut();
            if part.is_stream_corrupted {
                had_corrupted = true;
                part.stream_writer = None;
                continue;
            }
            if let Some(sw) = part.stream_writer.take() {
                let size = finish_streamed_writer(
                    sw,
                    table_name,
                    specs,
                    ts_col_idx,
                    part.flushed_rows,
                    None,
                )?;
                part.is_finalized = true;
                part.finalized_file_size = size;
            }
        }
        if had_corrupted {
            return Err(fmt_err!(
                InvalidLayout,
                "cannot finalize streaming parquet after aborted partial chunk write"
            ));
        }
        Ok(())
    }

    /// Single-threaded test driver over [`PartitionEncodeSession`] / [`StreamFlushContext`] /
    /// [`SpilledParquetPartitionMerger`].
    #[cfg(test)]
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

        self.clear_batch_scratch();

        let num_parts = self.partitions.len();
        let target_specs = validate_encode_targets(targets, num_parts)?;

        if self.has_spilled {
            let part_ts_order: Vec<i64> = self
                .partitions
                .iter_mut()
                .map(|p| p.get_mut().partition_ts)
                .collect();
            let run_set = SpillRunSet::from_workers(slice::from_mut(self), None, cancel_flag)?;
            let mut results = vec![PartitionEncodeResult::default(); num_parts];
            for (p_idx, target_opt) in target_specs.into_iter().enumerate() {
                let (out_pos, dest_path, meta_fd) = target_opt.unwrap();
                let res = run_spilled_parquet_partition_serial(
                    &run_set,
                    part_ts_order[p_idx],
                    &dest_path,
                    meta_fd,
                    symbol_descs,
                    opts,
                    cancel_flag,
                )?;
                let part = self.partitions[p_idx].get_mut();
                part.is_finalized = true;
                part.flushed_rows = part.row_count;
                part.buffered_rows = 0;
                part.spilled_rows = 0;
                part.cols = Vec::new();
                part.finalized_file_size = res.parquet_file_size.max(0) as u64;
                results[out_pos] = res;
            }
            self.has_any_streamed = true;
            return Ok(results);
        }

        // Validate compression, version, and symbol descriptors upfront before writing files.
        let _ = writer_compression_from_i64(opts.compression_codec)
            .with_context(|_| "CompressionCodec".to_string())?;
        let _ = version_from_i32(opts.version)?;
        let _ = validate_symbol_descs(&self.specs, symbol_descs)?;

        let num_cols = self.specs.len();
        let mut results = vec![PartitionEncodeResult::default(); num_parts];

        for (p_idx, target_opt) in target_specs.into_iter().enumerate() {
            let (out_pos, dest_path, meta_fd) = target_opt.unwrap();
            check_cancelled(cancel_flag, "direct parquet encode cancelled")?;
            let (is_finalized, has_stream, cached_res) = {
                let p = self.partitions[p_idx].get_mut();
                (
                    p.is_finalized,
                    p.stream_writer.is_some(),
                    PartitionEncodeResult {
                        partition_ts: p.partition_ts,
                        row_count: p.row_count as i64,
                        min_ts: p.min_ts,
                        max_ts: p.max_ts,
                        parquet_file_size: p.finalized_file_size as i64,
                    },
                )
            };
            if is_finalized {
                results[out_pos] = cached_res;
                continue;
            }
            if has_stream {
                let mut ctx = self.prepare_stream_flush(
                    p_idx,
                    &dest_path,
                    meta_fd,
                    symbol_descs,
                    opts,
                    1,
                    cancel_flag,
                    false,
                )?;
                let rg_count = ctx.info()[0] as usize;
                for rg_idx in 0..rg_count {
                    for col_idx in 0..num_cols {
                        ctx.encode_column_chunk(rg_idx, col_idx, col_idx, cancel_flag)?;
                    }
                    ctx.write_window(1, cancel_flag)?;
                }
                results[out_pos] = ctx.commit(true, cancel_flag)?;
                continue;
            }

            if self.prepare_sort(p_idx, cancel_flag)? {
                for c in 0..num_cols {
                    self.permute_column(p_idx, c, cancel_flag)?;
                }
                self.finish_sort(p_idx)?;
            }

            let mut session =
                self.open_encode_session(p_idx, &dest_path, meta_fd, symbol_descs, opts, 1, false)?;
            let rg_count = session.rg_count();
            for rg_idx in 0..rg_count {
                for col_idx in 0..num_cols {
                    session.encode_column_chunk(rg_idx, col_idx, col_idx, cancel_flag)?;
                }
                session.write_encoded_window(1, cancel_flag)?;
            }
            let res = session.finish(cancel_flag)?;
            self.release_remapped_symbols(p_idx);
            results[out_pos] = res;
        }

        Ok(results)
    }

    /// Single-threaded multi-worker merge helper (used by Rust tests; delegates to [`PartitionMergePlan`]).
    #[cfg(test)]
    pub(crate) fn merge_worker_sinks(
        mut workers: Vec<DirectParquetSink>,
        worker_sym_remaps: &[Vec<Option<AcVec<i32>>>],
        cancel_flag: Option<&AtomicBool>,
    ) -> ParquetResult<DirectParquetSink> {
        if workers.is_empty() {
            return Err(fmt_err!(InvalidLayout, "cannot merge zero worker sinks"));
        }
        let buckets = workers[0].buckets.take();
        let max_valid_ts = workers[0].max_valid_ts;
        let ts_scale_mode = workers[0].ts_scale_mode;
        let cloned_remaps = clone_worker_sym_remaps(worker_sym_remaps)?;
        let plan = PartitionMergePlan::from_workers(workers, cloned_remaps)?;
        for p in 0..plan.partition_count() {
            plan.merge_partition(p, false, cancel_flag)?;
        }
        plan.into_direct_sink(buckets, max_valid_ts, ts_scale_mode)
    }

    /// Single-threaded partition sort helper (used by Rust tests).
    #[cfg(test)]
    pub(crate) fn sort_all_partitions(
        &mut self,
        cancel_flag: Option<&AtomicBool>,
    ) -> ParquetResult<()> {
        self.clear_batch_scratch();
        let num_cols = self.specs.len();
        for p in 0..self.partitions.len() {
            if self.prepare_sort(p, cancel_flag)? {
                for c in 0..num_cols {
                    self.permute_column(p, c, cancel_flag)?;
                }
                self.finish_sort(p)?;
            }
        }
        Ok(())
    }

    /// Releases all column buffers for `part_idx` back to `QdbAllocator` once written.
    #[cfg(test)]
    pub(crate) fn release_partition_buffers(&mut self, part_idx: usize) {
        if let Some(slot) = self.partitions.get_mut(part_idx) {
            let part = slot.get_mut();
            part.cols = Vec::new();
            part.clear_remapped_syms();
        }
    }

    /// Single-threaded spilled Parquet merge helper (used by Rust tests; delegates to
    /// [`SpillRunSet`] + [`SpilledParquetPartitionMerger`]).
    #[cfg(test)]
    #[allow(clippy::too_many_arguments)]
    pub(crate) fn encode_merged_spilled_parquet(
        mut workers: Vec<DirectParquetSink>,
        worker_sym_remaps: &[Vec<Option<AcVec<i32>>>],
        part_ts_order: &[i64],
        targets: &[PartitionEncodeTarget],
        symbol_descs: &[SymbolEncodeDesc],
        opts: DirectEncodeOptions,
        cancel_flag: Option<&AtomicBool>,
    ) -> ParquetResult<Vec<PartitionEncodeResult>> {
        if workers.is_empty() {
            return Ok(Vec::new());
        }
        let target_specs = validate_encode_targets(targets, part_ts_order.len())?;
        let run_set =
            SpillRunSet::from_workers(&mut workers, Some(worker_sym_remaps), cancel_flag)?;
        drop(workers);
        let mut results = vec![PartitionEncodeResult::default(); part_ts_order.len()];
        for (p_idx, target_opt) in target_specs.into_iter().enumerate() {
            let (out_pos, dest_path, meta_fd) = target_opt.unwrap();
            results[out_pos] = run_spilled_parquet_partition_serial(
                &run_set,
                part_ts_order[p_idx],
                &dest_path,
                meta_fd,
                symbol_descs,
                opts,
                cancel_flag,
            )?;
        }
        Ok(results)
    }

    /// Single-threaded spilled Native merge helper (used by Rust tests; delegates to
    /// [`SpillRunSet`] + [`SpilledNativePartitionMerger`]).
    #[cfg(test)]
    pub(crate) fn write_merged_spilled_native(
        mut workers: Vec<DirectParquetSink>,
        worker_sym_remaps: &[Vec<Option<AcVec<i32>>>],
        part_ts_order: &[i64],
        part_dest_dirs: &[PathBuf],
        cancel_flag: Option<&AtomicBool>,
    ) -> ParquetResult<()> {
        if workers.is_empty() || part_ts_order.is_empty() {
            return Ok(());
        }
        if part_ts_order.len() != part_dest_dirs.len() {
            return Err(fmt_err!(
                InvalidLayout,
                "partition dir count {} != partition count {}",
                part_dest_dirs.len(),
                part_ts_order.len()
            ));
        }
        let run_set =
            SpillRunSet::from_workers(&mut workers, Some(worker_sym_remaps), cancel_flag)?;
        drop(workers);
        for (&part_ts, dest_dir) in part_ts_order.iter().zip(part_dest_dirs.iter()) {
            let mut merger = SpilledNativePartitionMerger::open(
                &run_set,
                part_ts,
                dest_dir.clone(),
                cancel_flag,
            )?;
            let num_cols = run_set.specs.len();
            while merger.next_chunk(cancel_flag)? > 0 {
                for c in 0..num_cols {
                    merger.materialize_and_write_column(c, cancel_flag)?;
                }
                merger.commit_chunk()?;
            }
            merger.finish()?;
        }
        Ok(())
    }
}

// ---------------------------------------------------------------------------
// PartitionEncodeSession (Mode 1 & PartitionMergePlan Bounded-Window Encoder)
// ---------------------------------------------------------------------------

/// Single-threaded, lock-free bounded-window Parquet encoding session for ONE sorted partition.
///
/// External schedulers (QuestDB Java `WorkerPool`) invoke [`Self::encode_column_chunk`] concurrently
/// across distinct `slot_idx` values in `[0, window_rgs * num_cols)` while reading immutable
/// `&self.partition` and `&self.col_cfg`, then call [`Self::write_encoded_window`] sequentially
/// after each window barrier, freeing compressed page buffers immediately.
pub struct PartitionEncodeSession {
    partition_ts: i64,
    row_count: usize,
    min_ts: i64,
    max_ts: i64,
    /// Borrowed `Partition` view pointing at immutable parent `PartitionBuffer`, `remapped_syms`,
    /// `self._specs`, and Java `SymbolEncodeDesc` dictionaries.
    /// Declared BEFORE `_specs` so Rust's declaration-order Drop drops `partition` first.
    partition: Partition,
    _specs: Vec<ColSpec>,
    ts_col_idx: usize,
    col_cfg: ColumnEncodeConfig,
    rg_ranges: Vec<(usize, usize)>,
    rgs_written: usize,
    writer: ChunkedWriter<SyncRangeWriter>,
    additional_meta: Vec<KeyValue>,
    sorting_columns: Option<Vec<SortingColumn>>,
    dest_path: PathBuf,
    parquet_meta_fd: i32,
    seq_txn: SeqTxn,
    /// Disjoint pre-allocated slots (`window_rgs * num_cols`).
    slots: Vec<UnsafeCell<Option<EncodedColumnChunk>>>,
    num_cols: usize,
    window_rgs: usize,
}

// SAFETY: `encode_column_chunk(&self, rg_idx, col_idx, slot_idx, ...)` reads immutable
// `&self.partition`, `&self.col_cfg`, `&self.rg_ranges` and writes ONLY to disjoint
// `self.slots[slot_idx]`. Java's `BulkParallelRunner` enforces unique `slot_idx` ownership
// and a happens-before barrier before `&mut self` methods (`write_encoded_window`, `finish`).
unsafe impl Send for PartitionEncodeSession {}
unsafe impl Sync for PartitionEncodeSession {}

const _: () = {
    fn assert_send_sync<T: Send + Sync>() {}
    let _ = assert_send_sync::<PartitionEncodeSession>;
};

impl PartitionEncodeSession {
    #[allow(clippy::too_many_arguments)]
    fn open_for_part(
        part: &mut PartitionBuffer,
        table_name: &str,
        specs: &[ColSpec],
        ts_col_idx: usize,
        allocator: &QdbAllocator,
        dest_path: &str,
        parquet_meta_fd: i32,
        symbol_descs: &[SymbolEncodeDesc],
        opts: DirectEncodeOptions,
        window_rgs: usize,
        byte_stream_split_enabled: bool,
    ) -> ParquetResult<Box<Self>> {
        if parquet_meta_fd < META_FD_CREATE_BESIDE_DATA {
            return Err(fmt_err!(
                InvalidLayout,
                "invalid parquet_meta_fd {}",
                parquet_meta_fd
            ));
        }
        if part.cols.len() != specs.len() {
            return Err(fmt_err!(
                InvalidLayout,
                "partition column buffer count {} does not match schema {}",
                part.cols.len(),
                specs.len()
            ));
        }
        let compression = writer_compression_from_i64(opts.compression_codec)
            .with_context(|_| "CompressionCodec".to_string())?;
        let version = version_from_i32(opts.version)?;
        let bloom_filter_cols = collect_bloom_filter_cols(specs);
        let sym_by_col = validate_symbol_descs(specs, symbol_descs)?;

        // Ensure any symbol column with an explicit remap in `symbol_descs` has been remapped
        // into `part.remapped_syms[c]` (no-op if caller already ran `remap_symbol_column`).
        for (c, sd_opt) in sym_by_col.iter().enumerate() {
            if let Some(sd) = sd_opt {
                if sd.remap_ptr != 0
                    && sd.remap_len > 0
                    && part
                        .remapped_syms
                        .get(c)
                        .is_some_and(|cell| unsafe { (&*cell.get()).is_none() })
                {
                    // SAFETY: Java keeps remap slice valid for this call.
                    let remap = unsafe {
                        slice::from_raw_parts(sd.remap_ptr as *const i32, sd.remap_len as usize)
                    };
                    unsafe { part.remap_symbol_column_disjoint(c, remap, allocator, None)? };
                }
            }
        }

        let owned_specs = specs.to_vec();
        let partition = unsafe {
            build_partition_view_from_slots(
                table_name,
                &owned_specs,
                &part.cols,
                &part.remapped_syms,
                part.buffered_rows,
                ts_col_idx,
                &sym_by_col,
                false,
            )?
        };

        let path = PathBuf::from(dest_path);
        let file = File::create(&path)
            .map_err(ParquetError::from)
            .with_context(|_| format!("could not create parquet file {}", path.display()))?;
        let sorting_columns = Some(vec![SortingColumn::new(ts_col_idx as i32, false, false)]);
        let seq_txn = SeqTxn::new(opts.seq_txn);

        let writer_builder = ParquetWriter::new(SyncRangeWriter::new(file))
            .with_version(version)
            .with_compression(compression)
            .with_statistics(opts.statistics_enabled)
            .with_raw_array_encoding(opts.raw_array_encoding)
            .with_row_group_size(opts.row_group_size)
            .with_row_group_max_bytes(opts.row_group_max_bytes)
            .with_data_page_size(opts.data_page_size)
            .with_sorting_columns(sorting_columns.clone())
            .with_parallel(false)
            .with_bloom_filter_columns(bloom_filter_cols)
            .with_bloom_filter_fpp(opts.bloom_filter_fpp)
            .with_min_compression_ratio(opts.min_compression_ratio)
            .with_squash_tracker(-1)
            .with_seq_txn(seq_txn)
            .with_adaptive_byte_stream_split(byte_stream_split_enabled);

        let (schema, additional_meta) =
            to_parquet_schema(&partition, opts.raw_array_encoding, -1, seq_txn)?;
        let encodings = to_encodings(&partition);
        let compressions = to_compressions(&partition);
        let mut chunked =
            writer_builder.chunked_with_compressions(schema, encodings, compressions)?;
        if parquet_meta_fd >= 0 || parquet_meta_fd == META_FD_CREATE_BESIDE_DATA {
            chunked.track_chunk_ascii();
        }
        let col_cfg = chunked.column_encode_config();
        let rg_ranges =
            compute_row_group_ranges(&partition, opts.row_group_size, opts.row_group_max_bytes);
        let num_cols = owned_specs.len();
        let win = window_rgs.max(1).min(rg_ranges.len().max(1));
        let slot_count = win.checked_mul(num_cols).ok_or_else(oom_err)?;
        let slots: Vec<UnsafeCell<Option<EncodedColumnChunk>>> =
            (0..slot_count).map(|_| UnsafeCell::new(None)).collect();

        Ok(Box::new(Self {
            partition_ts: part.partition_ts,
            row_count: part.row_count,
            min_ts: part.min_ts,
            max_ts: part.max_ts,
            partition,
            _specs: owned_specs,
            ts_col_idx,
            col_cfg,
            rg_ranges,
            rgs_written: 0,
            writer: chunked,
            additional_meta,
            sorting_columns,
            dest_path: path,
            parquet_meta_fd,
            seq_txn,
            slots,
            num_cols,
            window_rgs: win,
        }))
    }

    #[inline]
    pub fn rg_count(&self) -> usize {
        self.rg_ranges.len()
    }

    #[inline]
    pub fn window_rgs(&self) -> usize {
        self.window_rgs
    }

    /// Pure single-threaded kernel: encodes, compresses, and materializes the Bloom filter for
    /// `(rg_idx, col_idx)` into disjoint `self.slots[slot_idx]`.
    pub fn encode_column_chunk(
        &self,
        rg_idx: usize,
        col_idx: usize,
        slot_idx: usize,
        cancel_flag: Option<&AtomicBool>,
    ) -> ParquetResult<()> {
        check_cancelled(cancel_flag, "direct parquet encode cancelled")?;
        if rg_idx >= self.rg_ranges.len() {
            return Err(fmt_err!(
                InvalidLayout,
                "encode_column_chunk: rg_idx {} out of bounds ({})",
                rg_idx,
                self.rg_ranges.len()
            ));
        }
        if col_idx >= self.num_cols {
            return Err(fmt_err!(
                InvalidLayout,
                "encode_column_chunk: col_idx {} out of bounds ({})",
                col_idx,
                self.num_cols
            ));
        }
        if slot_idx >= self.slots.len() {
            return Err(fmt_err!(
                InvalidLayout,
                "encode_column_chunk: slot_idx {} out of bounds ({})",
                slot_idx,
                self.slots.len()
            ));
        }
        let (row_lo, row_hi) = self.rg_ranges[rg_idx];
        let chunk =
            encode_single_column_chunk(&self.partition, col_idx, row_lo, row_hi, &self.col_cfg)?;
        check_cancelled(cancel_flag, "direct parquet encode cancelled")?;
        // SAFETY: caller guarantees unique `slot_idx` ownership across concurrent workers.
        unsafe {
            *self.slots[slot_idx].get() = Some(chunk);
        }
        Ok(())
    }

    /// Sequentially writes `rg_count_in_window` pre-encoded row groups from `self.slots` to disk,
    /// immediately freeing compressed page buffers.
    pub fn write_encoded_window(
        &mut self,
        rg_count_in_window: usize,
        cancel_flag: Option<&AtomicBool>,
    ) -> ParquetResult<()> {
        if rg_count_in_window > self.window_rgs {
            return Err(fmt_err!(
                InvalidLayout,
                "write_encoded_window: rg_count {} > window_rgs {}",
                rg_count_in_window,
                self.window_rgs
            ));
        }
        let next_written = self
            .rgs_written
            .checked_add(rg_count_in_window)
            .ok_or_else(|| fmt_err!(InvalidLayout, "write_encoded_window row-group overflow"))?;
        if next_written > self.rg_ranges.len() {
            return Err(fmt_err!(
                InvalidLayout,
                "write_encoded_window: writing {} RGs past total {} (already written {})",
                rg_count_in_window,
                self.rg_ranges.len(),
                self.rgs_written
            ));
        }
        for rg_off in 0..rg_count_in_window {
            check_cancelled(cancel_flag, "direct parquet encode cancelled")?;
            let mut row_group = Vec::with_capacity(self.num_cols);
            let base = rg_off * self.num_cols;
            for c in 0..self.num_cols {
                let chunk = self.slots[base + c].get_mut().take().ok_or_else(|| {
                    fmt_err!(
                        InvalidLayout,
                        "write_encoded_window: missing encoded chunk at rg_off={}, col={}",
                        rg_off,
                        c
                    )
                })?;
                row_group.push(chunk);
            }
            self.writer.write_encoded_row_group(row_group)?;
            self.rgs_written += 1;
        }
        Ok(())
    }

    /// Finishes the Parquet footer + `_pm` metadata file and consumes the session.
    pub fn finish(
        mut self: Box<Self>,
        cancel_flag: Option<&AtomicBool>,
    ) -> ParquetResult<PartitionEncodeResult> {
        if self.rgs_written != self.rg_ranges.len() {
            return Err(fmt_err!(
                InvalidLayout,
                "encode session finished early: wrote {} of {} row groups",
                self.rgs_written,
                self.rg_ranges.len()
            ));
        }
        let parquet_file_size = self
            .writer
            .finish(self.additional_meta)
            .with_context(|_| "ParquetWriter::finish failed".to_string())?;
        check_cancelled(cancel_flag, "direct parquet encode cancelled")?;

        if self.parquet_meta_fd >= 0 || self.parquet_meta_fd == META_FD_CREATE_BESIDE_DATA {
            write_parquet_metadata_file(
                self.parquet_meta_fd,
                &self.dest_path,
                &self.partition,
                &self.writer,
                self.sorting_columns.as_deref(),
                self.ts_col_idx,
                self.seq_txn,
                parquet_file_size,
            )?;
        }

        Ok(PartitionEncodeResult {
            partition_ts: self.partition_ts,
            row_count: self.row_count as i64,
            min_ts: self.min_ts,
            max_ts: self.max_ts,
            parquet_file_size: parquet_file_size as i64,
        })
    }
}

// ---------------------------------------------------------------------------
// StreamFlushContext (Mode 2 Ordered Streaming Bounded-Window Encoder)
// ---------------------------------------------------------------------------

/// Holds state for ONE Mode-2 streaming chunk flush of `DirectParquetSink::partitions[part_idx]`.
///
/// While alive, `part.cols` and `self.remapped_syms` are immutable so Java can concurrently run
/// `encode_column_chunk` AND `PartitionIndexStreamBuilder.pushBatchForColumn` over the exact same
/// RAM buffers with zero Parquet decode and zero byte copies.
///
/// Owns `stream_writer` directly while active so `write_window` never dereferences `sink_ptr`
/// (zero aliasing with `self.partition`). On `commit` or `Drop`, `self.partition` is dropped
/// before `sink_ptr` is ever accessed mutably.
pub struct StreamFlushContext {
    /// Declared FIRST so `partition` always drops before `remapped_syms` and `Drop` touches `sink_ptr`!
    partition: Option<Partition>,
    sink_ptr: *mut DirectParquetSink,
    part_idx: usize,
    prev_flushed_rows: usize,
    chunk_rows: usize,
    chunk_last_ts: i64,
    is_already_finalized: bool,
    committed: bool,
    stream_writer: Option<StreamedPartitionWriter>,
    rgs_written: usize,
    remapped_syms: Vec<UnsafeCell<Option<AcVec<i32>>>>,
    col_cfg: Option<ColumnEncodeConfig>,
    rg_ranges: Vec<(usize, usize)>,
    slots: Vec<UnsafeCell<Option<EncodedColumnChunk>>>,
    num_cols: usize,
    window_rgs: usize,
}

// SAFETY: `encode_column_chunk(&self, ...)` reads immutable `&self.partition`/`&self.col_cfg` and
// writes ONLY to disjoint `self.slots[slot_idx]`; caller enforces unique slot ownership and
// happens-before barrier before `write_window`/`commit`/`drop`.
unsafe impl Send for StreamFlushContext {}
unsafe impl Sync for StreamFlushContext {}

const _: () = {
    fn assert_send_sync<T: Send + Sync>() {}
    let _ = assert_send_sync::<StreamFlushContext>;
};

impl Drop for StreamFlushContext {
    fn drop(&mut self) {
        // Drop borrowed `Partition` view BEFORE mutably touching `self.sink_ptr`!
        self.partition = None;
        self.remapped_syms.clear();
        self.slots.clear();
        if self.committed || self.sink_ptr.is_null() {
            return;
        }
        // SAFETY: `self.partition` is dropped above, so no borrows into `sink_ptr` exist.
        let sink = unsafe { &mut *self.sink_ptr };
        if let Some(slot) = sink.partitions.get_mut(self.part_idx) {
            let part = slot.get_mut();
            if self.rgs_written == 0 {
                if let Some(sw) = self.stream_writer.take() {
                    part.stream_writer = Some(sw);
                }
            } else {
                // Partial chunk was written before abort without commit: drop the torn writer and
                // poison this partition so `abort_streaming_to_readable_parquet` and future flushes
                // fail loudly rather than writing a corrupt `_pm`.
                self.stream_writer = None;
                part.is_stream_corrupted = true;
            }
        }
    }
}

impl StreamFlushContext {
    /// Returns `[rg_count, window_rgs, chunk_rows, prev_flushed_rows]`.
    #[inline]
    pub fn info(&self) -> [i64; 4] {
        [
            self.rg_ranges.len() as i64,
            self.window_rgs as i64,
            self.chunk_rows as i64,
            self.prev_flushed_rows as i64,
        ]
    }

    /// Populates `ColBufDesc` entries with `col_top = prev_flushed_rows` pointing directly at the
    /// sorted, globally-remapped chunk buffers for `PartitionIndexStreamBuilder.pushBatch`.
    pub fn fill_col_descs(&self, out: &mut [ColBufDesc]) {
        if self.chunk_rows == 0 || self.is_already_finalized {
            for dst in out.iter_mut() {
                *dst = ColBufDesc {
                    data_addr: 0,
                    aux_addr: 0,
                    data_size: 0,
                    aux_size: 0,
                    col_top: i64::MAX,
                };
            }
            return;
        }
        // SAFETY: `sink_ptr` is exclusively owned by `StreamFlushContext`, no `&mut *sink_ptr`
        // exists while `partition` is alive, and `part.cols` + `self.remapped_syms` are immutable.
        unsafe {
            let sink = &*self.sink_ptr;
            let part = sink.partitions[self.part_idx].as_ref_unchecked();
            fill_col_buf_descs_from_slots(
                &part.cols,
                &self.remapped_syms,
                self.chunk_rows,
                self.prev_flushed_rows as i64,
                out,
            );
        }
    }

    /// Encodes `(rg_idx, col_idx)` of the current streaming chunk into disjoint `slots[slot_idx]`.
    pub fn encode_column_chunk(
        &self,
        rg_idx: usize,
        col_idx: usize,
        slot_idx: usize,
        cancel_flag: Option<&AtomicBool>,
    ) -> ParquetResult<()> {
        check_cancelled(cancel_flag, "direct parquet stream flush cancelled")?;
        let Some(partition) = self.partition.as_ref() else {
            return Err(fmt_err!(
                InvalidLayout,
                "encode_column_chunk called on empty stream flush"
            ));
        };
        let col_cfg = self.col_cfg.as_ref().unwrap();
        if rg_idx >= self.rg_ranges.len()
            || col_idx >= self.num_cols
            || slot_idx >= self.slots.len()
        {
            return Err(fmt_err!(
                InvalidLayout,
                "stream encode indices out of bounds (rg={}, col={}, slot={})",
                rg_idx,
                col_idx,
                slot_idx
            ));
        }
        let (row_lo, row_hi) = self.rg_ranges[rg_idx];
        let chunk = encode_single_column_chunk(partition, col_idx, row_lo, row_hi, col_cfg)?;
        check_cancelled(cancel_flag, "direct parquet stream flush cancelled")?;
        // SAFETY: caller guarantees unique `slot_idx` ownership across concurrent workers.
        unsafe {
            *self.slots[slot_idx].get() = Some(chunk);
        }
        Ok(())
    }

    /// Sequentially writes `rg_count_in_window` pre-encoded row groups to `self.stream_writer`,
    /// freeing compressed page buffers immediately (never touches `self.sink_ptr`).
    pub fn write_window(
        &mut self,
        rg_count_in_window: usize,
        cancel_flag: Option<&AtomicBool>,
    ) -> ParquetResult<()> {
        if rg_count_in_window == 0 {
            return Ok(());
        }
        if rg_count_in_window > self.window_rgs {
            return Err(fmt_err!(
                InvalidLayout,
                "stream write_window: rg_count {} > window_rgs {}",
                rg_count_in_window,
                self.window_rgs
            ));
        }
        let next_written = self
            .rgs_written
            .checked_add(rg_count_in_window)
            .ok_or_else(|| fmt_err!(InvalidLayout, "stream write_window row-group overflow"))?;
        if next_written > self.rg_ranges.len() {
            return Err(fmt_err!(
                InvalidLayout,
                "stream write_window: writing {} RGs past total {} (already written {})",
                rg_count_in_window,
                self.rg_ranges.len(),
                self.rgs_written
            ));
        }
        let sw = self
            .stream_writer
            .as_mut()
            .ok_or_else(|| fmt_err!(InvalidLayout, "stream_writer not open during write_window"))?;
        for rg_off in 0..rg_count_in_window {
            check_cancelled(cancel_flag, "direct parquet stream flush cancelled")?;
            let mut row_group = Vec::with_capacity(self.num_cols);
            let base = rg_off * self.num_cols;
            for c in 0..self.num_cols {
                let chunk = self.slots[base + c].get_mut().take().ok_or_else(|| {
                    fmt_err!(
                        InvalidLayout,
                        "stream write_window: missing encoded chunk at rg_off={}, col={}",
                        rg_off,
                        c
                    )
                })?;
                row_group.push(chunk);
            }
            sw.chunked.write_encoded_row_group(row_group)?;
            self.rgs_written += 1;
        }
        Ok(())
    }

    /// Commits this chunk flush: verifies all row groups were written, updates flushed counters,
    /// clears `part.cols` buffers (reclaiming RAM immediately), and either restores `stream_writer`
    /// or finishes the Parquet footer + `_pm` when `finalize == true`.
    pub fn commit(
        mut self: Box<Self>,
        finalize: bool,
        cancel_flag: Option<&AtomicBool>,
    ) -> ParquetResult<PartitionEncodeResult> {
        if !self.is_already_finalized && self.rgs_written != self.rg_ranges.len() {
            return Err(fmt_err!(
                InvalidLayout,
                "stream flush committed early: wrote {} of {} row groups",
                self.rgs_written,
                self.rg_ranges.len()
            ));
        }

        // Drop `Partition` view and remapped symbols BEFORE touching `self.sink_ptr`!
        self.partition = None;
        self.remapped_syms.clear();
        self.slots.clear();
        self.committed = true;
        let mut sw_opt = self.stream_writer.take();

        // SAFETY: `self.partition` is dropped above; no borrows into `sink_ptr` remain.
        let sink = unsafe { &mut *self.sink_ptr };
        let ts_col_idx = sink.ts_col_idx;
        let allocator = sink.allocator.clone();
        let table_name = &sink.table_name;
        let specs = &sink.specs;
        let part = sink.partitions[self.part_idx].get_mut();

        if self.is_already_finalized {
            return Ok(PartitionEncodeResult {
                partition_ts: part.partition_ts,
                row_count: part.row_count as i64,
                min_ts: part.min_ts,
                max_ts: part.max_ts,
                parquet_file_size: part.finalized_file_size as i64,
            });
        }

        // Restore `stream_writer` before any fallible allocation (e.g. `clear_cols_for_reuse`)
        // so an OOM error cannot drop an unfinalized Parquet writer while leaving
        // `part.is_stream_corrupted == false`.
        if !finalize {
            if let Some(sw) = sw_opt.take() {
                part.stream_writer = Some(sw);
            }
        }

        if self.chunk_rows > 0 {
            part.flushed_max_ts = self.chunk_last_ts;
            part.flushed_rows += self.chunk_rows;
            part.buffered_rows = 0;
            part.is_sorted = true;
            part.last_ts = i64::MIN;
            part.sort_order = None;
            sink.has_any_streamed = true;
            if finalize {
                part.cols = Vec::new();
                part.idle_retained_cap_bytes = 0;
                part.clear_remapped_syms();
            } else if part.clear_cols_for_reuse(&allocator).is_err() {
                // Retention is best-effort: if re-seeding String/Binary aux sentinel hits OOM
                // under tight RSS, release all column buffers cleanly so the partition can
                // re-initialize on the next append and the committed stream stays valid.
                let _ = crate::allocator::take_last_alloc_error();
                part.cols = Vec::new();
                part.idle_retained_cap_bytes = 0;
                part.clear_remapped_syms();
            }
        }

        let mut file_size = part.finalized_file_size;
        if finalize {
            if let Some(sw) = sw_opt {
                match finish_streamed_writer(
                    sw,
                    table_name,
                    specs,
                    ts_col_idx,
                    part.row_count,
                    cancel_flag,
                ) {
                    Ok(sz) => {
                        file_size = sz;
                        part.is_finalized = true;
                        part.finalized_file_size = file_size;
                        part.cols = Vec::new();
                        part.clear_remapped_syms();
                    }
                    Err(e) => {
                        part.is_stream_corrupted = true;
                        return Err(e);
                    }
                }
            }
        }

        Ok(PartitionEncodeResult {
            partition_ts: part.partition_ts,
            row_count: part.row_count as i64,
            min_ts: part.min_ts,
            max_ts: part.max_ts,
            parquet_file_size: file_size as i64,
        })
    }
}

// ---------------------------------------------------------------------------
// PartitionMergePlan (Lock-Free Multi-Worker In-RAM Merge, Shared by CTAS & COPY)
// ---------------------------------------------------------------------------

/// Lock-free multi-worker in-RAM partition merge plan.
///
/// Upfront extraction moves every worker's `PartitionBuffer` into disjoint `by_part[p]` slots
/// sorted ascending by `partition_ts`. Java `WorkerPool` threads then call [`Self::merge_partition`],
/// sort/permute kernels, [`Self::fill_col_descs`], [`Self::column_buffer_ptrs`],
/// [`Self::open_encode_session`], and [`Self::release_partition`] on distinct `part_idx` slots
/// completely lock-free.
pub struct PartitionMergePlan {
    allocator: QdbAllocator,
    table_name: String,
    specs: Vec<ColSpec>,
    ts_col_idx: usize,
    partition_timestamps: Vec<i64>,
    part_raw_bytes: Vec<u64>,
    worker_remaps: Vec<Vec<Option<AcVec<i32>>>>,
    by_part: Vec<UnsafeCell<Vec<(usize, PartitionBuffer)>>>,
    merged: Vec<UnsafeCell<Option<PartitionBuffer>>>,
}

// SAFETY: `by_part[p]` and `merged[p]` are disjoint per-partition slots accessed under caller
// synchronization (unique `part_idx`, or unique `(part_idx, col_idx)` during column permutation).
unsafe impl Send for PartitionMergePlan {}
unsafe impl Sync for PartitionMergePlan {}

const _: () = {
    fn assert_send_sync<T: Send + Sync>() {}
    let _ = assert_send_sync::<PartitionMergePlan>;
};

fn validate_worker_schemas_match(workers: &[&mut DirectParquetSink]) -> ParquetResult<()> {
    let base = &workers[0];
    for (idx, w) in workers.iter().enumerate().skip(1) {
        if w.ts_col_idx != base.ts_col_idx || w.specs.len() != base.specs.len() {
            return Err(fmt_err!(
                InvalidLayout,
                "worker {} schema mismatch (ts_col_idx={} vs {}, cols={} vs {})",
                idx,
                w.ts_col_idx,
                base.ts_col_idx,
                w.specs.len(),
                base.specs.len()
            ));
        }
        for (c, (a, b)) in base.specs.iter().zip(w.specs.iter()).enumerate() {
            if a.col_type != b.col_type
                || a.fixed_size != b.fixed_size
                || a.is_designated_timestamp != b.is_designated_timestamp
                || a.col_id != b.col_id
                || a.name != b.name
            {
                return Err(fmt_err!(
                    InvalidLayout,
                    "worker {} column {} schema mismatch ('{}' {:?} vs '{}' {:?})",
                    idx,
                    c,
                    b.name,
                    b.col_type,
                    a.name,
                    a.col_type
                ));
            }
        }
    }
    Ok(())
}

impl PartitionMergePlan {
    pub(crate) fn from_workers(
        mut workers: Vec<DirectParquetSink>,
        worker_remaps: Vec<Vec<Option<AcVec<i32>>>>,
    ) -> ParquetResult<Self> {
        let mut refs: Vec<&mut DirectParquetSink> = workers.iter_mut().collect();
        Self::from_sink_slices(&mut refs, worker_remaps)
    }

    pub(crate) fn from_sink_slices(
        workers: &mut [&mut DirectParquetSink],
        worker_remaps: Vec<Vec<Option<AcVec<i32>>>>,
    ) -> ParquetResult<Self> {
        if workers.is_empty() {
            return Err(fmt_err!(InvalidLayout, "cannot merge zero worker sinks"));
        }
        validate_worker_schemas_match(workers)?;
        for w in workers.iter_mut() {
            w.clear_batch_scratch();
        }
        let allocator = workers[0].allocator.clone();
        let table_name = workers[0].table_name.clone();
        let specs = workers[0].specs.clone();
        let ts_col_idx = workers[0].ts_col_idx;

        let mut by_ts: HashMap<i64, Vec<(usize, PartitionBuffer)>> = HashMap::new();
        for (w_idx, sink) in workers.iter_mut().enumerate() {
            sink.partition_map.clear();
            sink.last_part_ts = i64::MIN;
            sink.last_part_idx = usize::MAX;
            for slot in sink.partitions.drain(..) {
                let part = slot.into_inner();
                if part.row_count > 0 {
                    by_ts
                        .entry(part.partition_ts)
                        .or_default()
                        .push((w_idx, part));
                }
            }
        }

        let mut groups: Vec<(i64, Vec<(usize, PartitionBuffer)>)> = by_ts.into_iter().collect();
        groups.sort_unstable_by_key(|(ts, _)| *ts);

        let mut partition_timestamps = Vec::with_capacity(groups.len());
        let mut part_raw_bytes = Vec::with_capacity(groups.len());
        let mut by_part = Vec::with_capacity(groups.len());
        let mut merged = Vec::with_capacity(groups.len());
        for (part_ts, contributors) in groups {
            let mut total_raw_bytes = 0u64;
            for (_, p) in &contributors {
                total_raw_bytes = total_raw_bytes.saturating_add(p.buffered_bytes() as u64);
            }
            partition_timestamps.push(part_ts);
            part_raw_bytes.push(total_raw_bytes);
            by_part.push(UnsafeCell::new(contributors));
            merged.push(UnsafeCell::new(None));
        }

        Ok(Self {
            allocator,
            table_name,
            specs,
            ts_col_idx,
            partition_timestamps,
            part_raw_bytes,
            worker_remaps,
            by_part,
            merged,
        })
    }

    #[inline]
    pub fn partition_count(&self) -> usize {
        self.partition_timestamps.len()
    }

    #[inline]
    pub fn partition_raw_bytes(&self) -> &[u64] {
        &self.part_raw_bytes
    }

    /// Merges all worker contributors for `part_idx` (remapping per-worker local symbol keys to
    /// global symbol IDs) and optionally sorts in place (`sort_now == true`).
    /// Frees contributor buffers immediately back to `QdbAllocator`.
    ///
    /// Thread-safe across distinct `part_idx` values.
    pub fn merge_partition(
        &self,
        part_idx: usize,
        sort_now: bool,
        cancel_flag: Option<&AtomicBool>,
    ) -> ParquetResult<()> {
        if part_idx >= self.by_part.len() {
            return Err(fmt_err!(
                InvalidLayout,
                "merge_partition: part_idx {} out of range ({})",
                part_idx,
                self.by_part.len()
            ));
        }
        check_cancelled(cancel_flag, "worker sink merge cancelled")?;
        // SAFETY: caller schedules at most one thread on `part_idx`.
        let mut contributors = unsafe { std::mem::take(&mut *self.by_part[part_idx].get()) };
        if contributors.is_empty() {
            return Ok(());
        }
        let part_ts = self.partition_timestamps[part_idx];
        let mut part = if contributors.len() == 1 {
            let (w_idx, mut single) = contributors.pop().unwrap();
            if let Some(remaps) = self.worker_remaps.get(w_idx) {
                remap_partition_symbols_in_place(&mut single, &self.specs, remaps)?;
            }
            single
        } else {
            merge_contributors_into_partition(
                part_ts,
                contributors,
                &self.specs,
                self.ts_col_idx,
                &self.worker_remaps,
                &self.allocator,
                cancel_flag,
            )?
        };
        if sort_now {
            check_cancelled(cancel_flag, "worker sink sort cancelled")?;
            part.sort_if_needed(self.ts_col_idx, &self.allocator)?;
        }
        // SAFETY: exclusive ownership of `merged[part_idx]`.
        unsafe {
            *self.merged[part_idx].get() = Some(part);
        }
        Ok(())
    }

    pub fn prepare_sort(
        &self,
        part_idx: usize,
        cancel_flag: Option<&AtomicBool>,
    ) -> ParquetResult<bool> {
        let cell = self.merged.get(part_idx).ok_or_else(|| {
            fmt_err!(
                InvalidLayout,
                "merge plan part_idx {} out of range",
                part_idx
            )
        })?;
        // SAFETY: caller schedules exclusive access to `merged[part_idx]`.
        let part = unsafe { (&mut *cell.get()).as_mut() }
            .ok_or_else(|| fmt_err!(InvalidLayout, "partition {} not merged yet", part_idx))?;
        part.prepare_sort(self.ts_col_idx, &self.allocator, cancel_flag)
    }

    pub fn permute_column(
        &self,
        part_idx: usize,
        col_idx: usize,
        cancel_flag: Option<&AtomicBool>,
    ) -> ParquetResult<()> {
        let cell = self.merged.get(part_idx).ok_or_else(|| {
            fmt_err!(
                InvalidLayout,
                "merge plan part_idx {} out of range",
                part_idx
            )
        })?;
        // SAFETY: caller schedules distinct `(part_idx, col_idx)` after `prepare_sort`.
        let part = unsafe { (&*cell.get()).as_ref() }
            .ok_or_else(|| fmt_err!(InvalidLayout, "partition {} not merged yet", part_idx))?;
        unsafe {
            part.permute_column_disjoint(col_idx, self.ts_col_idx, &self.allocator, cancel_flag)
        }
    }

    pub fn finish_sort(&self, part_idx: usize) -> ParquetResult<()> {
        let cell = self.merged.get(part_idx).ok_or_else(|| {
            fmt_err!(
                InvalidLayout,
                "merge plan part_idx {} out of range",
                part_idx
            )
        })?;
        // SAFETY: caller runs `finish_sort` after the `permute_column` barrier.
        let part = unsafe { (&mut *cell.get()).as_mut() }
            .ok_or_else(|| fmt_err!(InvalidLayout, "partition {} not merged yet", part_idx))?;
        part.finish_sort();
        Ok(())
    }

    pub fn fill_col_descs(&self, part_idx: usize, out: &mut [ColBufDesc]) -> ParquetResult<()> {
        let cell = self.merged.get(part_idx).ok_or_else(|| {
            fmt_err!(
                InvalidLayout,
                "merge plan part_idx {} out of range",
                part_idx
            )
        })?;
        // SAFETY: caller ensures `merged[part_idx]` is immutable during read.
        let part = unsafe { (&*cell.get()).as_ref() }.ok_or_else(|| {
            fmt_err!(
                InvalidLayout,
                "partition {} not merged or already released",
                part_idx
            )
        })?;
        unsafe {
            fill_col_buf_descs_from_slots(
                &part.cols,
                &part.remapped_syms,
                part.buffered_rows,
                0,
                out,
            );
        }
        Ok(())
    }

    pub fn column_buffer_ptrs(&self, part_idx: usize, col_idx: usize) -> Option<[u64; 4]> {
        let cell = self.merged.get(part_idx)?;
        // SAFETY: caller ensures `merged[part_idx]` is immutable during read.
        let part = unsafe { (&*cell.get()).as_ref() }?;
        part.column_buffer_ptrs(col_idx)
    }

    #[cfg(test)]
    #[allow(clippy::too_many_arguments)]
    pub fn open_encode_session(
        &self,
        part_idx: usize,
        dest_path: &str,
        parquet_meta_fd: i32,
        symbol_descs: &[SymbolEncodeDesc],
        opts: DirectEncodeOptions,
        window_rgs: usize,
    ) -> ParquetResult<Box<PartitionEncodeSession>> {
        self.open_encode_session_with_bss(
            part_idx,
            dest_path,
            parquet_meta_fd,
            symbol_descs,
            opts,
            window_rgs,
            false,
        )
    }

    #[allow(clippy::too_many_arguments)]
    pub fn open_encode_session_with_bss(
        &self,
        part_idx: usize,
        dest_path: &str,
        parquet_meta_fd: i32,
        symbol_descs: &[SymbolEncodeDesc],
        opts: DirectEncodeOptions,
        window_rgs: usize,
        byte_stream_split_enabled: bool,
    ) -> ParquetResult<Box<PartitionEncodeSession>> {
        let cell = self.merged.get(part_idx).ok_or_else(|| {
            fmt_err!(
                InvalidLayout,
                "merge plan part_idx {} out of range",
                part_idx
            )
        })?;
        // SAFETY: caller invokes `open_encode_session` once per `part_idx` after merge+sort.
        let part = unsafe { (&mut *cell.get()).as_mut() }.ok_or_else(|| {
            fmt_err!(
                InvalidLayout,
                "partition {} not merged or already released",
                part_idx
            )
        })?;
        PartitionEncodeSession::open_for_part(
            part,
            &self.table_name,
            &self.specs,
            self.ts_col_idx,
            &self.allocator,
            dest_path,
            parquet_meta_fd,
            symbol_descs,
            opts,
            window_rgs,
            byte_stream_split_enabled,
        )
    }

    /// Releases `merged[part_idx]` back to `QdbAllocator` immediately after writing.
    /// Thread-safe across distinct `part_idx` values.
    pub fn release_partition(&self, part_idx: usize) {
        if let Some(cell) = self.merged.get(part_idx) {
            // SAFETY: caller ensures all readers/sessions for `part_idx` have finished.
            unsafe {
                *cell.get() = None;
            }
        }
    }

    #[cfg(test)]
    fn into_direct_sink(
        self,
        buckets: Option<Buckets>,
        max_valid_ts: i64,
        ts_scale_mode: i32,
    ) -> ParquetResult<DirectParquetSink> {
        let mut merged_parts = Vec::with_capacity(self.merged.len());
        let mut partition_map = HashMap::with_capacity(self.merged.len());
        let mut total_rows = 0usize;
        for cell in self.merged {
            if let Some(p) = cell.into_inner() {
                let idx = merged_parts.len();
                partition_map.insert(p.partition_ts, idx);
                total_rows += p.row_count;
                merged_parts.push(PartitionSlot::new(p));
            }
        }
        Ok(DirectParquetSink {
            allocator: self.allocator.clone(),
            table_name: self.table_name,
            specs: self.specs,
            ts_col_idx: self.ts_col_idx,
            buckets,
            max_valid_ts,
            ts_scale_mode,
            existing_partitions: HashSet::new(),
            partition_map,
            partitions: merged_parts,
            last_part_ts: i64::MIN,
            last_part_idx: usize::MAX,
            max_seen_part_ts: i64::MIN,
            has_cross_partition_ooo: false,
            total_rows,
            has_any_streamed: false,
            spill_dir: None,
            spill_threshold_bytes: 0,
            spill_ram_budget: None,
            spill_worker_id: 0,
            spill_writer: None,
            has_spilled: false,
            retained_idle_cap_bytes: 0,
            scratch_ts: AcVec::new_in(self.allocator.clone()),
            scratch_part_ts: AcVec::new_in(self.allocator.clone()),
            scratch_indices: AcVec::new_in(self.allocator.clone()),
            scratch_counts: AcVec::new_in(self.allocator.clone()),
            scratch_offsets: AcVec::new_in(self.allocator.clone()),
            scratch_cursors: AcVec::new_in(self.allocator.clone()),
            scratch_part_ids: AcVec::new_in(self.allocator.clone()),
            sort_entries_scratch: AcVec::new_in(self.allocator.clone()),
            sort_order_scratch: AcVec::new_in(self.allocator),
            sort_scratch: None,
        })
    }
}

fn merge_contributors_into_partition(
    part_ts: i64,
    contributors: Vec<(usize, PartitionBuffer)>,
    specs: &[ColSpec],
    ts_col_idx: usize,
    worker_sym_remaps: &[Vec<Option<AcVec<i32>>>],
    allocator: &QdbAllocator,
    cancel_flag: Option<&AtomicBool>,
) -> ParquetResult<PartitionBuffer> {
    let total_rows: usize = contributors.iter().map(|(_, p)| p.row_count).sum();
    let mut merged = PartitionBuffer::new(part_ts, specs, allocator)?;

    // Pre-reserve exact capacity per column across all contributing workers.
    for c in 0..specs.len() {
        match merged.cols[c].get_mut() {
            ColBuffer::Timestamps(dst) => {
                vec_reserve(dst, total_rows)?;
            }
            ColBuffer::Fixed { data, elem_size, .. } => {
                vec_reserve(data, total_rows * *elem_size)?;
            }
            ColBuffer::Varchar { aux, data } => {
                let total_data: usize = contributors
                    .iter()
                    .map(|(_, p)| match unsafe { p.cols[c].as_ref_unchecked() } {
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
                    .map(|(_, p)| match unsafe { p.cols[c].as_ref_unchecked() } {
                        ColBuffer::String { data: d, .. } | ColBuffer::Binary { data: d, .. } => {
                            d.len()
                        }
                        _ => 0,
                    })
                    .sum();
                vec_reserve(aux, total_rows)?;
                vec_reserve(data, total_data)?;
            }
        }
    }

    for (w_idx, part) in contributors {
        check_cancelled(cancel_flag, "worker sink merge cancelled")?;
        let first_ts = match unsafe { part.cols[ts_col_idx].as_ref_unchecked() } {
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
        merged.buffered_rows += part.row_count;

        let sym_remaps = worker_sym_remaps.get(w_idx);
        for (c, src_slot) in part.cols.into_iter().enumerate() {
            let src_col = src_slot.into_inner();
            match (merged.cols[c].get_mut(), src_col) {
                (ColBuffer::Timestamps(dst), ColBuffer::Timestamps(src)) => {
                    vec_extend_slice(dst, &src)?;
                }
                (
                    ColBuffer::Fixed { data: dst, elem_size: dst_elem_size, .. },
                    ColBuffer::Fixed { data: src, elem_size: src_elem_size, .. },
                ) => {
                    if let Some(remap) = sym_remaps.and_then(|r| r.get(c)).and_then(|o| o.as_ref())
                    {
                        if specs[c].col_type.tag() != ColumnTypeTag::Symbol
                            || *dst_elem_size != 4
                            || src_elem_size != 4
                        {
                            return Err(fmt_err!(
                                InvalidLayout,
                                "symbol remap supplied for non-SYMBOL column {} (elem_sizes={}, {})",
                                c,
                                *dst_elem_size,
                                src_elem_size
                            ));
                        }
                        let expected_bytes =
                            part.buffered_rows.checked_mul(4).ok_or_else(oom_err)?;
                        if src.len() != expected_bytes || src.len() % 4 != 0 {
                            return Err(fmt_err!(
                                InvalidLayout,
                                "symbol column {} source byte length {} does not match buffered_rows {} * 4",
                                c,
                                src.len(),
                                part.buffered_rows
                            ));
                        }
                        let count = src.len() / 4;
                        let old_len = dst.len();
                        vec_reserve(dst, src.len())?;
                        // SAFETY: reserved `src.len() == count * 4` bytes; `src` has `count` i32 keys.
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
}

// ---------------------------------------------------------------------------
// Mode 3: SpillRunSet, SpilledParquetPartitionMerger & SpilledNativePartitionMerger
// ---------------------------------------------------------------------------

type ColRemaps = Vec<Option<Vec<Option<AcVec<i32>>>>>;
type SpillRunsByPartition = BTreeMap<i64, (AtomicBool, Vec<(usize, SpillRunMeta)>)>;

/// Immutable, `Send + Sync` catalog of finalized spill files & run metadata across `1..=D` sinks.
///
/// Created once on the coordinator thread after all worker sinks finish spilling, then shared
/// across Java `WorkerPool` threads opening [`SpilledParquetPartitionMerger`] or
/// [`SpilledNativePartitionMerger`] instances concurrently for distinct partitions. Each
/// partition may be claimed at most once so in-RAM spill blocks can be consumed and released
/// monotonically during merge.
pub struct SpillRunSet {
    pub(crate) allocator: QdbAllocator,
    pub(crate) table_name: String,
    pub(crate) specs: Vec<ColSpec>,
    pub(crate) ts_col_idx: usize,
    handles: Arc<Vec<SpillFileHandle>>,
    by_part_ts: SpillRunsByPartition,
    part_summaries: Vec<(i64, usize)>,
    part_raw_bytes: Vec<u64>,
    col_remaps: Option<Arc<ColRemaps>>,
}

const _: () = {
    fn assert_send_sync<T: Send + Sync>() {}
    let _ = assert_send_sync::<SpillRunSet>;
};

impl SpillRunSet {
    pub(crate) fn from_workers(
        workers: &mut [DirectParquetSink],
        worker_sym_remaps: Option<&[Vec<Option<AcVec<i32>>>]>,
        cancel_flag: Option<&AtomicBool>,
    ) -> ParquetResult<Self> {
        let mut refs: Vec<&mut DirectParquetSink> = workers.iter_mut().collect();
        Self::from_sink_slices(&mut refs, worker_sym_remaps, cancel_flag)
    }

    pub(crate) fn from_sink_slices(
        workers: &mut [&mut DirectParquetSink],
        worker_sym_remaps: Option<&[Vec<Option<AcVec<i32>>>]>,
        cancel_flag: Option<&AtomicBool>,
    ) -> ParquetResult<Self> {
        if workers.is_empty() {
            return Err(fmt_err!(
                InvalidLayout,
                "cannot create SpillRunSet from zero sinks"
            ));
        }
        validate_worker_schemas_match(workers)?;
        if let Some(remaps) = worker_sym_remaps {
            if remaps.len() != workers.len() {
                return Err(fmt_err!(
                    InvalidLayout,
                    "worker_sym_remaps count {} does not match worker count {}",
                    remaps.len(),
                    workers.len()
                ));
            }
        }
        let allocator = workers[0].allocator.clone();
        let table_name = workers[0].table_name.clone();
        let specs = workers[0].specs.clone();
        let ts_col_idx = workers[0].ts_col_idx;

        // Flush any remaining buffered rows (no-op if caller already flushed workers in parallel).
        for w in workers.iter_mut() {
            check_cancelled(cancel_flag, "direct sink spill cancelled")?;
            w.clear_batch_scratch();
            w.spill_all_buffered_partitions(cancel_flag)?;
        }

        let mut handles = Vec::with_capacity(workers.len());
        let mut raw_by_part_ts: BTreeMap<i64, Vec<(usize, SpillRunMeta)>> = BTreeMap::new();
        for (w_idx, w) in workers.iter_mut().enumerate() {
            let normalized_worker_id = u32::try_from(w_idx)
                .map_err(|_| fmt_err!(InvalidLayout, "worker index {} exceeds u32::MAX", w_idx))?;
            if let Some((handle, runs)) = w.finish_spill_writer()? {
                let file_idx = handles.len();
                handles.push(handle);
                for mut run in runs {
                    // Normalize `run.worker_id` to `workers` slice index `w_idx` so it unconditionally
                    // aligns with `worker_sym_remaps[w_idx]` regardless of each sink's `spill_worker_id`.
                    run.worker_id = normalized_worker_id;
                    raw_by_part_ts
                        .entry(run.group_key)
                        .or_default()
                        .push((file_idx, run));
                }
            }
            for slot in &mut w.partitions {
                let p = slot.get_mut();
                p.buffered_rows = 0;
                p.spilled_rows = 0;
                p.idle_retained_cap_bytes = 0;
                p.cols = Vec::new();
                p.clear_remapped_syms();
            }
            w.retained_idle_cap_bytes = 0;
            w.has_any_streamed = true;
        }

        let mut part_summaries = Vec::with_capacity(raw_by_part_ts.len());
        let mut part_raw_bytes = Vec::with_capacity(raw_by_part_ts.len());
        let mut by_part_ts: SpillRunsByPartition = BTreeMap::new();
        for (pts, runs) in raw_by_part_ts {
            let total_rows: usize = runs.iter().map(|(_, r)| r.total_rows).sum();
            let raw_bytes: u64 = runs
                .iter()
                .fold(0u64, |acc, (_, r)| acc.saturating_add(r.raw_bytes));
            part_summaries.push((pts, total_rows));
            part_raw_bytes.push(raw_bytes);
            by_part_ts.insert(pts, (AtomicBool::new(false), runs));
        }

        let col_remaps = match worker_sym_remaps {
            Some(w) => Some(Arc::new(transpose_worker_sym_remaps(w, specs.len())?)),
            None => None,
        };

        Ok(Self {
            allocator,
            table_name,
            specs,
            ts_col_idx,
            handles: Arc::new(handles),
            by_part_ts,
            part_summaries,
            part_raw_bytes,
            col_remaps,
        })
    }

    #[inline]
    pub fn partition_count(&self) -> usize {
        self.part_summaries.len()
    }

    #[inline]
    pub fn partition_summaries(&self) -> &[(i64, usize)] {
        &self.part_summaries
    }

    #[inline]
    pub fn partition_raw_bytes(&self) -> &[u64] {
        &self.part_raw_bytes
    }

    pub(crate) fn claim_runs(&self, part_ts: i64) -> ParquetResult<Vec<(usize, SpillRunMeta)>> {
        let Some((claimed, runs)) = self.by_part_ts.get(&part_ts) else {
            return Ok(Vec::new());
        };
        if claimed.swap(true, Ordering::AcqRel) {
            return Err(fmt_err!(
                InvalidLayout,
                "spilled partition {} was already opened",
                part_ts
            ));
        }
        Ok(runs.clone())
    }
}

struct ParquetMergeColScratch {
    scratch: MergeColScratch,
    dummy_aux: AcVec<u8>,
    dummy_aux_i64: AcVec<i64>,
}

impl ParquetMergeColScratch {
    fn new(allocator: &QdbAllocator) -> Self {
        Self {
            scratch: MergeColScratch::new(allocator.clone()),
            dummy_aux: AcVec::new_in(allocator.clone()),
            dummy_aux_i64: AcVec::new_in(allocator.clone()),
        }
    }
}

/// Single-threaded, lock-free K-way pull merger for ONE spilled partition -> Parquet + Symbol Index.
///
/// Pull cycle driven by Java `WorkerPool`:
/// 1. `next_chunk(cancel_flag) -> chunk_rows` (`0` at EOF): runs L1 loser-tree timestamp merge +
///    `GroupedPicks::build`.
/// 2. `materialize_column(col_idx, cancel_flag)` (parallelizable across `0..C` on 1-partition
///    tables!): decompresses LZ4 spill blocks, scatters into disjoint `chunk_part.cols[col_idx]`,
///    and remaps symbol columns to global IDs.
/// 3. `prepare_chunk_encode() -> rg_count`: opens `ChunkedWriter` on chunk 0 and computes `rg_ranges`.
/// 4. `fill_col_descs(out)`: exposes `chunk_part.cols` directly with `col_top = total_rows_written`
///    for `PartitionIndexStreamBuilder.pushBatch`.
/// 5. `encode_column(rg_idx, col_idx, slot_idx, cancel_flag)` (parallelizable across `(rg, col)` AND
///    concurrent with `PartitionIndexStreamBuilder.pushBatchForColumn`!).
/// 6. `write_chunk(cancel_flag)`: sequentially writes all encoded row groups and clears `chunk_part`.
/// 7. `finish(cancel_flag) -> PartitionEncodeResult`: writes Parquet footer + `_pm` and frees merger.
pub struct SpilledParquetPartitionMerger {
    /// Borrowed `Partition` view into `self.specs` and `self.chunk_part`.
    /// Declared FIRST so Rust's declaration-order Drop drops `chunk_partition` before `specs` and `chunk_part`!
    chunk_partition: Option<Partition>,
    allocator: QdbAllocator,
    table_name: String,
    specs: Vec<ColSpec>,
    ts_col_idx: usize,
    part_ts: i64,
    dest_path: String,
    parquet_meta_fd: i32,
    opts: DirectEncodeOptions,
    byte_stream_split_enabled: bool,
    compression: WriterCompression,
    version: parquet2::write::Version,
    bloom_filter_cols: HashSet<usize>,
    sym_by_col: Vec<Option<SymbolEncodeDesc>>,
    col_kinds: Vec<SpillColKind>,
    worker_col_remaps: Option<Arc<ColRemaps>>,
    /// Single-sink symbol remap copied from `SymbolEncodeDesc` when `worker_col_remaps` is `None`.
    single_sink_remaps: Vec<Option<AcVec<i32>>>,
    cursor: Option<SpillMergeCursor<I64AscKey>>,
    total_rows_expected: usize,
    remaining: usize,
    part_chunk_rows: usize,
    picks: Vec<RowPick>,
    active_slices: Vec<ActiveBlockSlice>,
    grouped_picks: GroupedPicks,
    chunk_part: PartitionBuffer,
    col_scratches: Vec<UnsafeCell<ParquetMergeColScratch>>,
    sw_opt: Option<StreamedPartitionWriter>,
    col_cfg: Option<ColumnEncodeConfig>,
    rg_ranges: Vec<(usize, usize)>,
    slots: Vec<UnsafeCell<Option<EncodedColumnChunk>>>,
    current_chunk_rows: usize,
    total_rows_written: usize,
    min_ts: i64,
    max_ts: i64,
}

// SAFETY: `materialize_column` and `encode_column` write ONLY to disjoint per-column/per-slot
// `UnsafeCell`s while reading immutable `cursor`/`grouped_picks`/`active_slices`/`chunk_partition`.
// Java enforces unique indices and a happens-before barrier before `&mut self` methods.
unsafe impl Send for SpilledParquetPartitionMerger {}
unsafe impl Sync for SpilledParquetPartitionMerger {}

const _: () = {
    fn assert_send_sync<T: Send + Sync>() {}
    let _ = assert_send_sync::<SpilledParquetPartitionMerger>;
};

impl SpilledParquetPartitionMerger {
    #[cfg(test)]
    #[allow(clippy::too_many_arguments)]
    pub fn open(
        run_set: &SpillRunSet,
        part_ts: i64,
        dest_path: &str,
        parquet_meta_fd: i32,
        symbol_descs: &[SymbolEncodeDesc],
        opts: DirectEncodeOptions,
        cancel_flag: Option<&AtomicBool>,
    ) -> ParquetResult<Box<Self>> {
        Self::open_with_bss(
            run_set,
            part_ts,
            dest_path,
            parquet_meta_fd,
            symbol_descs,
            opts,
            cancel_flag,
            false,
        )
    }

    #[allow(clippy::too_many_arguments)]
    pub fn open_with_bss(
        run_set: &SpillRunSet,
        part_ts: i64,
        dest_path: &str,
        parquet_meta_fd: i32,
        symbol_descs: &[SymbolEncodeDesc],
        opts: DirectEncodeOptions,
        cancel_flag: Option<&AtomicBool>,
        byte_stream_split_enabled: bool,
    ) -> ParquetResult<Box<Self>> {
        check_cancelled(cancel_flag, "direct parquet spill encode cancelled")?;
        if parquet_meta_fd < META_FD_CREATE_BESIDE_DATA {
            return Err(fmt_err!(
                InvalidLayout,
                "invalid parquet_meta_fd {}",
                parquet_meta_fd
            ));
        }
        let compression = writer_compression_from_i64(opts.compression_codec)
            .with_context(|_| "CompressionCodec".to_string())?;
        let version = version_from_i32(opts.version)?;
        let bloom_filter_cols = collect_bloom_filter_cols(&run_set.specs);
        let sym_by_col = validate_symbol_descs(&run_set.specs, symbol_descs)?;
        let num_cols = run_set.specs.len();
        let col_kinds: Vec<SpillColKind> = run_set.specs.iter().map(spill_col_kind_of).collect();

        // For 1-sink Mode 3 (no multi-worker remaps), copy any explicit remap from `symbol_descs`
        // so `materialize_column` applies global symbol IDs directly into `chunk_part.cols[c]`.
        let mut single_sink_remaps: Vec<Option<AcVec<i32>>> = (0..num_cols).map(|_| None).collect();
        if run_set.col_remaps.is_none() {
            for (c, sd_opt) in sym_by_col.iter().enumerate() {
                if let Some(sd) = sd_opt {
                    if sd.remap_ptr != 0 && sd.remap_len > 0 {
                        // SAFETY: caller keeps remap slice alive for `open`.
                        let src = unsafe {
                            slice::from_raw_parts(sd.remap_ptr as *const i32, sd.remap_len as usize)
                        };
                        let mut copy = AcVec::new_in(run_set.allocator.clone());
                        vec_extend_slice(&mut copy, src)?;
                        single_sink_remaps[c] = Some(copy);
                    }
                }
            }
        }

        let runs = run_set.claim_runs(part_ts)?;
        let total_rows: usize = runs.iter().map(|(_, r)| r.total_rows).sum();
        let total_raw_bytes: u64 = runs
            .iter()
            .fold(0u64, |acc, (_, r)| acc.saturating_add(r.raw_bytes));

        let max_rg_rows = opts
            .row_group_size
            .unwrap_or(crate::parquet_write::DEFAULT_ROW_GROUP_SIZE)
            .max(1);
        let max_rg_bytes = normalize_max_bytes(opts.row_group_max_bytes);
        let part_chunk_rows = if total_rows == 0 {
            0
        } else {
            total_rows.min(compute_spill_chunk_rows(
                total_rows,
                total_raw_bytes,
                max_rg_rows,
                max_rg_bytes,
            ))
        };

        let cursor = if total_rows > 0 {
            Some(SpillMergeCursor::new_consuming(
                Arc::clone(&run_set.handles),
                num_cols,
                I64AscKey { col_idx: run_set.ts_col_idx },
                runs,
                run_set.allocator.clone(),
            )?)
        } else {
            None
        };

        let chunk_part = PartitionBuffer::new(part_ts, &run_set.specs, &run_set.allocator)?;
        let col_scratches: Vec<UnsafeCell<ParquetMergeColScratch>> = (0..num_cols)
            .map(|_| UnsafeCell::new(ParquetMergeColScratch::new(&run_set.allocator)))
            .collect();

        Ok(Box::new(Self {
            allocator: run_set.allocator.clone(),
            table_name: run_set.table_name.clone(),
            specs: run_set.specs.clone(),
            ts_col_idx: run_set.ts_col_idx,
            part_ts,
            dest_path: dest_path.to_string(),
            parquet_meta_fd,
            opts,
            byte_stream_split_enabled,
            compression,
            version,
            bloom_filter_cols,
            sym_by_col,
            col_kinds,
            worker_col_remaps: run_set.col_remaps.clone(),
            single_sink_remaps,
            cursor,
            total_rows_expected: total_rows,
            remaining: total_rows,
            part_chunk_rows,
            picks: Vec::new(),
            active_slices: Vec::new(),
            grouped_picks: GroupedPicks::new(),
            chunk_partition: None,
            chunk_part,
            col_scratches,
            sw_opt: None,
            col_cfg: None,
            rg_ranges: Vec::new(),
            slots: Vec::new(),
            current_chunk_rows: 0,
            total_rows_written: 0,
            min_ts: i64::MAX,
            max_ts: i64::MIN,
        }))
    }

    /// Pulls the next sorted timestamp chunk from the K-way tournament tree and builds
    /// `grouped_picks`. Returns `0` at EOF.
    pub fn next_chunk(&mut self, cancel_flag: Option<&AtomicBool>) -> ParquetResult<usize> {
        check_cancelled(cancel_flag, "direct parquet spill encode cancelled")?;
        self.chunk_partition = None;
        let Some(cursor) = self.cursor.as_mut() else {
            self.current_chunk_rows = 0;
            return Ok(0);
        };
        if self.remaining == 0 {
            self.current_chunk_rows = 0;
            return Ok(0);
        }
        let req = self.remaining.min(self.part_chunk_rows);
        let mut out_ts = match self.chunk_part.cols[self.ts_col_idx].get_mut() {
            ColBuffer::Timestamps(v) => std::mem::replace(v, AcVec::new_in(self.allocator.clone())),
            _ => unreachable!("designated timestamp column must be ColBuffer::Timestamps"),
        };
        out_ts.clear();
        out_ts.reserve(req).map_err(|_| oom_err())?;
        let got = cursor.next_chunk_with(
            req,
            &mut self.picks,
            &mut self.active_slices,
            cancel_flag,
            |ts_block, row| {
                out_ts
                    .push(ts_block[row])
                    .map_err(|_| SpillError::out_of_memory())
            },
        )?;
        if got > 0 {
            if self.min_ts == i64::MAX {
                self.min_ts = out_ts[0];
            }
            self.max_ts = *out_ts.last().unwrap();
        }
        if let ColBuffer::Timestamps(v) = self.chunk_part.cols[self.ts_col_idx].get_mut() {
            *v = out_ts;
        }
        self.current_chunk_rows = got;
        if got == 0 {
            return Ok(0);
        }
        self.remaining = self.remaining.saturating_sub(got);
        self.grouped_picks.build(&self.picks, &self.active_slices)?;
        self.chunk_part.row_count = got;
        self.chunk_part.buffered_rows = got;
        self.chunk_part.is_sorted = true;
        Ok(got)
    }

    /// Materializes column `col_idx` for the current chunk (including global symbol remapping)
    /// into disjoint `chunk_part.cols[col_idx]`. No-op for `col_idx == ts_col_idx`.
    ///
    /// Thread-safe across distinct `col_idx` values!
    pub fn materialize_column(
        &self,
        col_idx: usize,
        cancel_flag: Option<&AtomicBool>,
    ) -> ParquetResult<()> {
        check_cancelled(cancel_flag, "direct parquet spill encode cancelled")?;
        if col_idx >= self.specs.len() {
            return Err(fmt_err!(
                InvalidLayout,
                "materialize_column: col_idx {} out of bounds ({})",
                col_idx,
                self.specs.len()
            ));
        }
        if col_idx == self.ts_col_idx || self.current_chunk_rows == 0 {
            return Ok(());
        }
        let cursor = self.cursor.as_ref().unwrap();
        let remaps_for_col = self
            .worker_col_remaps
            .as_ref()
            .and_then(|cr| cr[col_idx].as_deref());
        // SAFETY: caller schedules distinct `col_idx` values across concurrent workers.
        let col_buf = unsafe { self.chunk_part.cols[col_idx].as_mut_unchecked() };
        let ws = unsafe { &mut *self.col_scratches[col_idx].get() };
        match col_buf {
            ColBuffer::Fixed { data, .. } => {
                cursor.materialize_column(
                    col_idx,
                    self.col_kinds[col_idx],
                    &self.grouped_picks,
                    &self.active_slices,
                    remaps_for_col,
                    data,
                    &mut ws.dummy_aux,
                    &mut ws.dummy_aux_i64,
                    &mut ws.scratch,
                    cancel_flag,
                )?;
                if let Some(remap) = self.single_sink_remaps[col_idx].as_deref() {
                    remap_fixed_i32_in_place(data, self.current_chunk_rows, remap)?;
                }
            }
            ColBuffer::Varchar { aux, data } => {
                cursor.materialize_column(
                    col_idx,
                    self.col_kinds[col_idx],
                    &self.grouped_picks,
                    &self.active_slices,
                    None,
                    data,
                    aux,
                    &mut ws.dummy_aux_i64,
                    &mut ws.scratch,
                    cancel_flag,
                )?;
            }
            ColBuffer::String { aux, data } | ColBuffer::Binary { aux, data } => {
                cursor.materialize_column(
                    col_idx,
                    self.col_kinds[col_idx],
                    &self.grouped_picks,
                    &self.active_slices,
                    None,
                    data,
                    &mut ws.dummy_aux,
                    aux,
                    &mut ws.scratch,
                    cancel_flag,
                )?;
            }
            ColBuffer::Timestamps(_) => unreachable!(),
        }
        Ok(())
    }

    /// Prepares the materialized chunk for Parquet encoding (opens the Parquet writer on chunk 0,
    /// computes `rg_ranges`, and resizes `slots`). Returns `rg_count` (typically 1).
    pub fn prepare_chunk_encode(&mut self) -> ParquetResult<usize> {
        // Release checked-out RAM spill blocks referenced only by this chunk BEFORE Parquet
        // encoding allocates compressed page buffers.
        self.active_slices.clear();
        if self.current_chunk_rows == 0 {
            self.rg_ranges.clear();
            return Ok(0);
        }
        let partition = unsafe {
            build_partition_view_from_slots(
                &self.table_name,
                &self.specs,
                &self.chunk_part.cols,
                &self.chunk_part.remapped_syms,
                self.current_chunk_rows,
                self.ts_col_idx,
                &self.sym_by_col,
                true,
            )?
        };
        if self.sw_opt.is_none() {
            let sw = open_streamed_partition_writer(
                &partition,
                &self.dest_path,
                self.parquet_meta_fd,
                self.ts_col_idx,
                self.compression,
                self.version,
                &self.bloom_filter_cols,
                self.opts,
                self.byte_stream_split_enabled,
            )?;
            self.col_cfg = Some(sw.chunked.column_encode_config());
            self.sw_opt = Some(sw);
        }
        let rg_ranges = compute_row_group_ranges(
            &partition,
            self.opts.row_group_size,
            self.opts.row_group_max_bytes,
        );
        let needed_slots = rg_ranges
            .len()
            .checked_mul(self.specs.len())
            .ok_or_else(oom_err)?;
        if self.slots.len() < needed_slots {
            self.slots
                .resize_with(needed_slots, || UnsafeCell::new(None));
        }
        self.rg_ranges = rg_ranges;
        self.chunk_partition = Some(partition);
        Ok(self.rg_ranges.len())
    }

    /// Populates `ColBufDesc` entries with `col_top = total_rows_written` pointing directly at the
    /// materialized, globally-remapped chunk buffers for `PartitionIndexStreamBuilder.pushBatch`.
    pub fn fill_col_descs(&self, out: &mut [ColBufDesc]) {
        unsafe {
            fill_col_buf_descs_from_slots(
                &self.chunk_part.cols,
                &self.chunk_part.remapped_syms,
                self.current_chunk_rows,
                self.total_rows_written as i64,
                out,
            );
        }
    }

    /// Encodes `(rg_idx, col_idx)` of the current materialized chunk into disjoint `slots[slot_idx]`.
    pub fn encode_column(
        &self,
        rg_idx: usize,
        col_idx: usize,
        slot_idx: usize,
        cancel_flag: Option<&AtomicBool>,
    ) -> ParquetResult<()> {
        check_cancelled(cancel_flag, "direct parquet spill encode cancelled")?;
        let Some(partition) = self.chunk_partition.as_ref() else {
            return Err(fmt_err!(
                InvalidLayout,
                "encode_column called before prepare_chunk_encode"
            ));
        };
        let col_cfg = self.col_cfg.as_ref().unwrap();
        if rg_idx >= self.rg_ranges.len()
            || col_idx >= self.specs.len()
            || slot_idx >= self.slots.len()
        {
            return Err(fmt_err!(
                InvalidLayout,
                "spilled encode indices out of bounds (rg={}, col={}, slot={})",
                rg_idx,
                col_idx,
                slot_idx
            ));
        }
        let (row_lo, row_hi) = self.rg_ranges[rg_idx];
        let chunk = encode_single_column_chunk(partition, col_idx, row_lo, row_hi, col_cfg)?;
        check_cancelled(cancel_flag, "direct parquet spill encode cancelled")?;
        // SAFETY: caller guarantees unique `slot_idx` ownership across concurrent workers.
        unsafe {
            *self.slots[slot_idx].get() = Some(chunk);
        }
        Ok(())
    }

    /// Sequentially writes all encoded row groups of the current chunk to the Parquet writer,
    /// releases chunk buffers for reuse, and advances `total_rows_written`.
    pub fn write_chunk(&mut self, cancel_flag: Option<&AtomicBool>) -> ParquetResult<()> {
        let num_cols = self.specs.len();
        let rg_count = self.rg_ranges.len();
        if rg_count > 0 {
            let sw = self.sw_opt.as_mut().ok_or_else(|| {
                fmt_err!(InvalidLayout, "write_chunk called before writer opened")
            })?;
            for rg_off in 0..rg_count {
                check_cancelled(cancel_flag, "direct parquet spill encode cancelled")?;
                let mut row_group = Vec::with_capacity(num_cols);
                let base = rg_off * num_cols;
                for c in 0..num_cols {
                    let chunk = self.slots[base + c].get_mut().take().ok_or_else(|| {
                        fmt_err!(
                            InvalidLayout,
                            "spilled write_chunk: missing encoded chunk at rg_off={}, col={}",
                            rg_off,
                            c
                        )
                    })?;
                    row_group.push(chunk);
                }
                sw.chunked.write_encoded_row_group(row_group)?;
            }
        }
        self.chunk_partition = None;
        self.rg_ranges.clear();
        self.chunk_part
            .clear_cols_for_reuse_capped(&self.allocator, STAGE2_CHUNK_COL_RETAIN_CAP_BYTES)?;
        self.total_rows_written += self.current_chunk_rows;
        self.current_chunk_rows = 0;
        Ok(())
    }

    /// Finishes the Parquet footer + `_pm` metadata file and consumes the merger.
    pub fn finish(
        mut self: Box<Self>,
        cancel_flag: Option<&AtomicBool>,
    ) -> ParquetResult<PartitionEncodeResult> {
        self.chunk_partition = None;
        if self.total_rows_written != self.total_rows_expected {
            return Err(fmt_err!(
                InvalidLayout,
                "spilled parquet merger finished early: wrote {} of {} expected rows",
                self.total_rows_written,
                self.total_rows_expected
            ));
        }
        let total_rows = self.total_rows_written;
        let parquet_file_size = if let Some(sw) = self.sw_opt.take() {
            finish_streamed_writer(
                sw,
                &self.table_name,
                &self.specs,
                self.ts_col_idx,
                total_rows,
                cancel_flag,
            )?
        } else {
            0
        };
        Ok(PartitionEncodeResult {
            partition_ts: self.part_ts,
            row_count: total_rows as i64,
            min_ts: self.min_ts,
            max_ts: self.max_ts,
            parquet_file_size: parquet_file_size as i64,
        })
    }
}

#[cfg(test)]
fn run_spilled_parquet_partition_serial(
    run_set: &SpillRunSet,
    part_ts: i64,
    dest_path: &str,
    meta_fd: i32,
    symbol_descs: &[SymbolEncodeDesc],
    opts: DirectEncodeOptions,
    cancel_flag: Option<&AtomicBool>,
) -> ParquetResult<PartitionEncodeResult> {
    let num_cols = run_set.specs.len();
    let mut merger = SpilledParquetPartitionMerger::open(
        run_set,
        part_ts,
        dest_path,
        meta_fd,
        symbol_descs,
        opts,
        cancel_flag,
    )?;
    while merger.next_chunk(cancel_flag)? > 0 {
        for c in 0..num_cols {
            merger.materialize_column(c, cancel_flag)?;
        }
        let rg_count = merger.prepare_chunk_encode()?;
        for rg in 0..rg_count {
            for c in 0..num_cols {
                merger.encode_column(rg, c, rg * num_cols + c, cancel_flag)?;
            }
        }
        merger.write_chunk(cancel_flag)?;
    }
    merger.finish(cancel_flag)
}

struct NativeMergeColScratch {
    scratch: MergeColScratch,
    dummy_aux: AcVec<u8>,
    dummy_aux_i64: AcVec<i64>,
    shifted_aux_buf: AcVec<u8>,
    shifted_i64_buf: AcVec<u8>,
}

impl NativeMergeColScratch {
    fn new(allocator: &QdbAllocator) -> Self {
        Self {
            scratch: MergeColScratch::new(allocator.clone()),
            dummy_aux: AcVec::new_in(allocator.clone()),
            dummy_aux_i64: AcVec::new_in(allocator.clone()),
            shifted_aux_buf: AcVec::new_in(allocator.clone()),
            shifted_i64_buf: AcVec::new_in(allocator.clone()),
        }
    }

    fn trim_after_chunk(&mut self, allocator: &QdbAllocator) {
        self.shifted_aux_buf.clear();
        if self.shifted_aux_buf.capacity() > SPILL_MAX_BLOCK_RAW_BYTES {
            self.shifted_aux_buf = AcVec::new_in(allocator.clone());
        }
        self.shifted_i64_buf.clear();
        if self.shifted_i64_buf.capacity() > SPILL_MAX_BLOCK_RAW_BYTES {
            self.shifted_i64_buf = AcVec::new_in(allocator.clone());
        }
        self.dummy_aux.clear();
        if self.dummy_aux.capacity() > SPILL_MAX_BLOCK_RAW_BYTES {
            self.dummy_aux = AcVec::new_in(allocator.clone());
        }
        self.dummy_aux_i64.clear();
        if self.dummy_aux_i64.capacity() * std::mem::size_of::<i64>() > SPILL_MAX_BLOCK_RAW_BYTES {
            self.dummy_aux_i64 = AcVec::new_in(allocator.clone());
        }
    }
}

/// Single-threaded, lock-free K-way pull merger for ONE spilled partition -> Native `.d`/`.i`
/// column files + Symbol Index (ZERO disk readback!).
///
/// Each chunk keeps 0-based column buffers inside `chunk_part` while writing cumulative-shifted
/// `.i` files to disk via per-column scratch, so `fill_col_descs` feeds `PartitionIndexStreamBuilder`
/// directly from RAM with `col_top = total_rows_written`!
pub struct SpilledNativePartitionMerger {
    allocator: QdbAllocator,
    specs: Vec<ColSpec>,
    ts_col_idx: usize,
    col_kinds: Vec<SpillColKind>,
    worker_col_remaps: Option<Arc<ColRemaps>>,
    col_d_paths: Vec<PathBuf>,
    col_i_paths: Vec<Option<PathBuf>>,
    cursor: Option<SpillMergeCursor<I64AscKey>>,
    remaining: usize,
    part_chunk_rows: usize,
    picks: Vec<RowPick>,
    active_slices: Vec<ActiveBlockSlice>,
    grouped_picks: GroupedPicks,
    chunk_part: PartitionBuffer,
    col_scratches: Vec<UnsafeCell<NativeMergeColScratch>>,
    cum_data_offsets: Vec<UnsafeCell<u64>>,
    chunk_idx: usize,
    current_chunk_rows: usize,
    total_rows_written: usize,
}

// SAFETY: `materialize_and_write_column(col_idx)` writes ONLY to disjoint `chunk_part.cols[col_idx]`,
// `col_scratches[col_idx]`, `cum_data_offsets[col_idx]`, and `<col_idx>.d/.i` files.
unsafe impl Send for SpilledNativePartitionMerger {}
unsafe impl Sync for SpilledNativePartitionMerger {}

const _: () = {
    fn assert_send_sync<T: Send + Sync>() {}
    let _ = assert_send_sync::<SpilledNativePartitionMerger>;
};

impl SpilledNativePartitionMerger {
    pub fn open(
        run_set: &SpillRunSet,
        part_ts: i64,
        dest_dir: PathBuf,
        cancel_flag: Option<&AtomicBool>,
    ) -> ParquetResult<Box<Self>> {
        check_cancelled(cancel_flag, "native spill write cancelled")?;
        const NATIVE_STREAM_CHUNK_ROWS: usize = 65_536;
        let num_cols = run_set.specs.len();
        let col_kinds: Vec<SpillColKind> = run_set.specs.iter().map(spill_col_kind_of).collect();
        let runs = run_set.claim_runs(part_ts)?;
        let total_rows: usize = runs.iter().map(|(_, r)| r.total_rows).sum();
        let part_chunk_rows = total_rows.min(NATIVE_STREAM_CHUNK_ROWS);

        let cursor = if total_rows > 0 {
            Some(SpillMergeCursor::new_consuming(
                Arc::clone(&run_set.handles),
                num_cols,
                I64AscKey { col_idx: run_set.ts_col_idx },
                runs,
                run_set.allocator.clone(),
            )?)
        } else {
            None
        };

        let col_d_paths: Vec<PathBuf> = run_set
            .specs
            .iter()
            .map(|s| dest_dir.join(format!("{}.d", s.name)))
            .collect();
        let col_i_paths: Vec<Option<PathBuf>> = run_set
            .specs
            .iter()
            .zip(col_kinds.iter())
            .map(|(s, kind)| match kind {
                SpillColKind::Varchar | SpillColKind::String | SpillColKind::Binary => {
                    Some(dest_dir.join(format!("{}.i", s.name)))
                }
                SpillColKind::Fixed { .. } => None,
            })
            .collect();

        let chunk_part = PartitionBuffer::new(part_ts, &run_set.specs, &run_set.allocator)?;
        let col_scratches: Vec<UnsafeCell<NativeMergeColScratch>> = (0..num_cols)
            .map(|_| UnsafeCell::new(NativeMergeColScratch::new(&run_set.allocator)))
            .collect();
        let cum_data_offsets: Vec<UnsafeCell<u64>> =
            (0..num_cols).map(|_| UnsafeCell::new(0u64)).collect();

        Ok(Box::new(Self {
            allocator: run_set.allocator.clone(),
            specs: run_set.specs.clone(),
            ts_col_idx: run_set.ts_col_idx,
            col_kinds,
            worker_col_remaps: run_set.col_remaps.clone(),
            col_d_paths,
            col_i_paths,
            cursor,
            remaining: total_rows,
            part_chunk_rows,
            picks: Vec::new(),
            active_slices: Vec::new(),
            grouped_picks: GroupedPicks::new(),
            chunk_part,
            col_scratches,
            cum_data_offsets,
            chunk_idx: 0,
            current_chunk_rows: 0,
            total_rows_written: 0,
        }))
    }

    /// Pulls the next sorted timestamp chunk (`<= 65_536` rows) and builds `grouped_picks`.
    /// Returns `0` at EOF.
    pub fn next_chunk(&mut self, cancel_flag: Option<&AtomicBool>) -> ParquetResult<usize> {
        check_cancelled(cancel_flag, "native spill write cancelled")?;
        let Some(cursor) = self.cursor.as_mut() else {
            self.current_chunk_rows = 0;
            return Ok(0);
        };
        if self.remaining == 0 {
            self.current_chunk_rows = 0;
            return Ok(0);
        }
        let req = self.remaining.min(self.part_chunk_rows);
        let mut out_ts = match self.chunk_part.cols[self.ts_col_idx].get_mut() {
            ColBuffer::Timestamps(v) => std::mem::replace(v, AcVec::new_in(self.allocator.clone())),
            _ => unreachable!("designated timestamp column must be ColBuffer::Timestamps"),
        };
        out_ts.clear();
        out_ts.reserve(req).map_err(|_| oom_err())?;
        let got = cursor.next_chunk_with(
            req,
            &mut self.picks,
            &mut self.active_slices,
            cancel_flag,
            |ts_block, row| {
                out_ts
                    .push(ts_block[row])
                    .map_err(|_| SpillError::out_of_memory())
            },
        )?;
        if let ColBuffer::Timestamps(v) = self.chunk_part.cols[self.ts_col_idx].get_mut() {
            *v = out_ts;
        }
        self.current_chunk_rows = got;
        if got == 0 {
            return Ok(0);
        }
        self.remaining = self.remaining.saturating_sub(got);
        self.grouped_picks.build(&self.picks, &self.active_slices)?;
        self.chunk_part.row_count = got;
        self.chunk_part.buffered_rows = got;
        self.chunk_part.is_sorted = true;
        Ok(got)
    }

    /// Materializes column `col_idx` into disjoint `chunk_part.cols[col_idx]` (keeping 0-based
    /// offsets in RAM for `fill_col_descs`!) AND appends `<col>.d` / cumulative-shifted `<col>.i`
    /// to disk, closing file descriptors before returning.
    ///
    /// Thread-safe across distinct `col_idx` values!
    pub fn materialize_and_write_column(
        &self,
        col_idx: usize,
        cancel_flag: Option<&AtomicBool>,
    ) -> ParquetResult<()> {
        check_cancelled(cancel_flag, "native spill write cancelled")?;
        if col_idx >= self.specs.len() {
            return Err(fmt_err!(
                InvalidLayout,
                "native spill col_idx {} out of bounds ({})",
                col_idx,
                self.specs.len()
            ));
        }
        if self.current_chunk_rows == 0 {
            return Ok(());
        }
        let is_first = self.chunk_idx == 0;
        // SAFETY: caller schedules distinct `col_idx` values across concurrent workers.
        let cum_off = unsafe { &mut *self.cum_data_offsets[col_idx].get() };

        if col_idx == self.ts_col_idx {
            let ts = match unsafe { self.chunk_part.cols[col_idx].as_ref_unchecked() } {
                ColBuffer::Timestamps(v) => v,
                _ => unreachable!("designated timestamp column must be ColBuffer::Timestamps"),
            };
            let mut f = open_append_or_create(&self.col_d_paths[col_idx], is_first)?;
            // SAFETY: `[i64]` is contiguous POD bytes.
            let ts_bytes = unsafe {
                slice::from_raw_parts(
                    ts.as_ptr() as *const u8,
                    ts.len() * std::mem::size_of::<i64>(),
                )
            };
            f.write_all(ts_bytes).map_err(ParquetError::from)?;
            *cum_off = cum_off.saturating_add(ts_bytes.len() as u64);
            return Ok(());
        }

        let cursor = self.cursor.as_ref().unwrap();
        let remaps_for_col = self
            .worker_col_remaps
            .as_ref()
            .and_then(|cr| cr[col_idx].as_deref());
        let col_buf = unsafe { self.chunk_part.cols[col_idx].as_mut_unchecked() };
        let ws = unsafe { &mut *self.col_scratches[col_idx].get() };

        match col_buf {
            ColBuffer::Fixed { data, .. } => {
                cursor.materialize_column(
                    col_idx,
                    self.col_kinds[col_idx],
                    &self.grouped_picks,
                    &self.active_slices,
                    remaps_for_col,
                    data,
                    &mut ws.dummy_aux,
                    &mut ws.dummy_aux_i64,
                    &mut ws.scratch,
                    cancel_flag,
                )?;
                let mut df = open_append_or_create(&self.col_d_paths[col_idx], is_first)?;
                if !data.is_empty() {
                    let prev_off = *cum_off;
                    df.write_all(data).map_err(ParquetError::from)?;
                    if data.len() >= 16 * 1024 * 1024 {
                        advise_async_writeback(&df, prev_off, data.len() as u64);
                    }
                }
                *cum_off = cum_off.saturating_add(data.len() as u64);
            }
            ColBuffer::Varchar { aux, data } => {
                cursor.materialize_column(
                    col_idx,
                    self.col_kinds[col_idx],
                    &self.grouped_picks,
                    &self.active_slices,
                    None,
                    data,
                    aux,
                    &mut ws.dummy_aux_i64,
                    &mut ws.scratch,
                    cancel_flag,
                )?;
                let mut df = open_append_or_create(&self.col_d_paths[col_idx], is_first)?;
                let base_off = *cum_off;
                if !data.is_empty() {
                    df.write_all(data).map_err(ParquetError::from)?;
                    if data.len() >= 16 * 1024 * 1024 {
                        advise_async_writeback(&df, base_off, data.len() as u64);
                    }
                }
                drop(df);

                let new_cum = base_off
                    .checked_add(data.len() as u64)
                    .ok_or_else(|| fmt_err!(InvalidLayout, "varchar data offset overflow"))?;
                if new_cum >= VARCHAR_MAX_COLUMN_SIZE as u64 {
                    return Err(fmt_err!(
                        InvalidLayout,
                        "varchar column data size exceeds 48-bit limit"
                    ));
                }

                let i_path = self.col_i_paths[col_idx].as_deref().unwrap();
                let mut inf = open_append_or_create(i_path, is_first)?;
                if !aux.is_empty() {
                    if base_off == 0 {
                        inf.write_all(aux).map_err(ParquetError::from)?;
                    } else {
                        // Shift into scratch buffer so `chunk_part.cols[col_idx].aux` stays
                        // 0-based for zero-copy `PartitionIndexStreamBuilder.pushBatch`!
                        ws.shifted_aux_buf.clear();
                        vec_reserve(&mut ws.shifted_aux_buf, aux.len())?;
                        // SAFETY: reserved `aux.len()` bytes above.
                        unsafe {
                            ws.shifted_aux_buf.set_len(aux.len());
                        }
                        shift_copy_varchar_aux(aux, &mut ws.shifted_aux_buf, base_off as i64);
                        inf.write_all(&ws.shifted_aux_buf)
                            .map_err(ParquetError::from)?;
                    }
                }
                *cum_off = new_cum;
            }
            ColBuffer::String { aux, data } | ColBuffer::Binary { aux, data } => {
                cursor.materialize_column(
                    col_idx,
                    self.col_kinds[col_idx],
                    &self.grouped_picks,
                    &self.active_slices,
                    None,
                    data,
                    &mut ws.dummy_aux,
                    aux,
                    &mut ws.scratch,
                    cancel_flag,
                )?;
                let mut df = open_append_or_create(&self.col_d_paths[col_idx], is_first)?;
                let prev_off = *cum_off;
                if !data.is_empty() {
                    df.write_all(data).map_err(ParquetError::from)?;
                    if data.len() >= 16 * 1024 * 1024 {
                        advise_async_writeback(&df, prev_off, data.len() as u64);
                    }
                }
                drop(df);

                let base_off = i64::try_from(prev_off)
                    .map_err(|_| fmt_err!(InvalidLayout, "varlen data offset overflow"))?;
                let i_path = self.col_i_paths[col_idx].as_deref().unwrap();
                let mut inf = open_append_or_create(i_path, is_first)?;
                ws.shifted_i64_buf.clear();
                let out_entries = if is_first {
                    aux.len()
                } else {
                    aux.len().saturating_sub(1)
                };
                vec_reserve(
                    &mut ws.shifted_i64_buf,
                    out_entries * std::mem::size_of::<i64>(),
                )?;
                if is_first {
                    vec_extend_slice(&mut ws.shifted_i64_buf, &0i64.to_le_bytes())?;
                }
                for &off in aux.iter().skip(1) {
                    let shifted = off
                        .checked_add(base_off)
                        .ok_or_else(|| fmt_err!(InvalidLayout, "varlen data offset overflow"))?;
                    vec_extend_slice(&mut ws.shifted_i64_buf, &shifted.to_le_bytes())?;
                }
                inf.write_all(&ws.shifted_i64_buf)
                    .map_err(ParquetError::from)?;
                *cum_off = prev_off
                    .checked_add(data.len() as u64)
                    .ok_or_else(|| fmt_err!(InvalidLayout, "varlen data offset overflow"))?;
            }
            ColBuffer::Timestamps(_) => unreachable!(),
        }
        Ok(())
    }

    /// Populates 0-based `ColBufDesc` entries with `col_top = total_rows_written` for
    /// `PartitionIndexStreamBuilder.pushBatch` (zero disk readback!).
    pub fn fill_col_descs(&self, out: &mut [ColBufDesc]) {
        unsafe {
            fill_col_buf_descs_from_slots(
                &self.chunk_part.cols,
                &self.chunk_part.remapped_syms,
                self.current_chunk_rows,
                self.total_rows_written as i64,
                out,
            );
        }
    }

    /// Advances chunk counters, releases consumed RAM blocks for this chunk, and clears
    /// `chunk_part` buffers for reuse (capped at 16 MiB per column).
    pub fn commit_chunk(&mut self) -> ParquetResult<()> {
        self.active_slices.clear();
        self.chunk_part
            .clear_cols_for_reuse_capped(&self.allocator, STAGE2_CHUNK_COL_RETAIN_CAP_BYTES)?;
        for ws in &mut self.col_scratches {
            ws.get_mut().trim_after_chunk(&self.allocator);
        }
        self.total_rows_written += self.current_chunk_rows;
        self.current_chunk_rows = 0;
        self.chunk_idx += 1;
        Ok(())
    }

    /// Consumes the merger and returns total rows written.
    pub fn finish(self: Box<Self>) -> ParquetResult<usize> {
        if self.remaining != 0 || self.current_chunk_rows != 0 {
            return Err(fmt_err!(
                InvalidLayout,
                "spilled native merger finished early: {} remaining, {} uncommitted chunk rows",
                self.remaining,
                self.current_chunk_rows
            ));
        }
        Ok(self.total_rows_written)
    }
}

// ---------------------------------------------------------------------------
// Internal helpers
// ---------------------------------------------------------------------------

fn spill_col_kind_of(spec: &ColSpec) -> SpillColKind {
    if spec.is_designated_timestamp {
        return SpillColKind::Fixed { elem_size: std::mem::size_of::<i64>() };
    }
    match spec.col_type.tag() {
        ColumnTypeTag::Varchar => SpillColKind::Varchar,
        ColumnTypeTag::String => SpillColKind::String,
        ColumnTypeTag::Binary => SpillColKind::Binary,
        _ => SpillColKind::Fixed { elem_size: spec.fixed_size },
    }
}

fn open_append_or_create(path: &Path, is_first_chunk: bool) -> ParquetResult<File> {
    let mut opts = OpenOptions::new();
    opts.create(true).write(true);
    if is_first_chunk {
        opts.truncate(true);
    } else {
        opts.append(true);
    }
    opts.open(path)
        .map_err(ParquetError::from)
        .with_context(|_| format!("could not open native column file {}", path.display()))
}

#[cfg(test)]
fn validate_encode_targets(
    targets: &[PartitionEncodeTarget],
    num_parts: usize,
) -> ParquetResult<Vec<Option<(usize, String, i32)>>> {
    if targets.len() != num_parts {
        return Err(fmt_err!(
            InvalidLayout,
            "target count {} does not match partition count {}",
            targets.len(),
            num_parts
        ));
    }
    let mut target_for_part: Vec<Option<(usize, String, i32)>> = vec![None; num_parts];
    for (out_pos, t) in targets.iter().enumerate() {
        if t.partition_idx < 0 || (t.partition_idx as usize) >= num_parts {
            return Err(fmt_err!(
                InvalidLayout,
                "partition_idx {} out of range",
                t.partition_idx
            ));
        }
        let idx = t.partition_idx as usize;
        if target_for_part[idx].is_some() {
            return Err(fmt_err!(InvalidLayout, "duplicate partition_idx {}", idx));
        }
        if t.dest_path_ptr == 0 || t.dest_path_len <= 0 {
            return Err(fmt_err!(
                InvalidLayout,
                "invalid destination path for partition {}",
                idx
            ));
        }
        if t.parquet_meta_fd < META_FD_CREATE_BESIDE_DATA {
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
        target_for_part[idx] = Some((out_pos, dest_path, t.parquet_meta_fd));
    }
    Ok(target_for_part)
}

#[cfg(test)]
fn clone_worker_sym_remaps(
    worker_sym_remaps: &[Vec<Option<AcVec<i32>>>],
) -> ParquetResult<Vec<Vec<Option<AcVec<i32>>>>> {
    let mut out = Vec::with_capacity(worker_sym_remaps.len());
    for w in worker_sym_remaps {
        let mut cols = Vec::with_capacity(w.len());
        for col_opt in w {
            let cloned = match col_opt {
                Some(v) => {
                    let mut copy = AcVec::new_in(v.allocator().clone());
                    vec_extend_slice(&mut copy, v)?;
                    Some(copy)
                }
                None => None,
            };
            cols.push(cloned);
        }
        out.push(cols);
    }
    Ok(out)
}

/// Transposes `worker_sym_remaps[worker][col]` into per-column slices `out[col][worker]`
/// (cloning only tiny `i32` symbol-table remap arrays) for lock-free column-at-a-time merge.
fn transpose_worker_sym_remaps(
    worker_sym_remaps: &[Vec<Option<AcVec<i32>>>],
    num_cols: usize,
) -> ParquetResult<ColRemaps> {
    let mut out: ColRemaps = (0..num_cols).map(|_| None).collect();
    for (c, slot) in out.iter_mut().enumerate() {
        let has_any = worker_sym_remaps
            .iter()
            .any(|w| w.get(c).is_some_and(Option::is_some));
        if !has_any {
            continue;
        }
        let mut per_worker = Vec::with_capacity(worker_sym_remaps.len());
        for w_remaps in worker_sym_remaps {
            let cloned = match w_remaps.get(c).and_then(|o| o.as_ref()) {
                Some(v) => {
                    let mut copy = AcVec::new_in(v.allocator().clone());
                    copy.extend_from_slice(v).map_err(|_| oom_err())?;
                    Some(copy)
                }
                None => None,
            };
            per_worker.push(cloned);
        }
        *slot = Some(per_worker);
    }
    Ok(out)
}

fn remap_fixed_i32_in_place(
    data: &mut AcVec<u8>,
    row_count: usize,
    remap: &[i32],
) -> ParquetResult<()> {
    let expected_bytes = row_count.checked_mul(4).ok_or_else(oom_err)?;
    if data.len() != expected_bytes {
        return Err(fmt_err!(
            InvalidLayout,
            "symbol buffer byte length {} does not match row_count {} * 4",
            data.len(),
            row_count
        ));
    }
    let base_ptr = data.as_mut_ptr();
    for r in 0..row_count {
        // SAFETY: verified `data.len() == row_count * 4`.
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
    Ok(())
}

fn remap_partition_symbols_in_place(
    part: &mut PartitionBuffer,
    specs: &[ColSpec],
    sym_remaps: &[Option<AcVec<i32>>],
) -> ParquetResult<()> {
    for (c, remap_opt) in sym_remaps.iter().enumerate() {
        let Some(remap) = remap_opt else {
            continue;
        };
        if c >= specs.len() || c >= part.cols.len() {
            return Err(fmt_err!(
                InvalidLayout,
                "symbol remap col_idx {} out of bounds ({})",
                c,
                specs.len()
            ));
        }
        if specs[c].col_type.tag() != ColumnTypeTag::Symbol {
            return Err(fmt_err!(
                InvalidLayout,
                "symbol remap supplied for non-SYMBOL column {} ('{}')",
                c,
                specs[c].name
            ));
        }
        match part.cols[c].get_mut() {
            ColBuffer::Fixed { data, elem_size, .. } => {
                if *elem_size != 4 {
                    return Err(fmt_err!(
                        InvalidLayout,
                        "symbol column {} has unexpected fixed elem_size {} (expected 4)",
                        c,
                        *elem_size
                    ));
                }
                remap_fixed_i32_in_place(data, part.buffered_rows, remap)?;
            }
            _ => {
                return Err(fmt_err!(
                    InvalidLayout,
                    "symbol column {} is not a fixed-width buffer",
                    c
                ));
            }
        }
    }
    Ok(())
}

fn collect_bloom_filter_cols(specs: &[ColSpec]) -> HashSet<usize> {
    let mut bloom_filter_cols = HashSet::new();
    for (i, spec) in specs.iter().enumerate() {
        if spec.is_bloom_filter {
            bloom_filter_cols.insert(i);
        }
    }
    bloom_filter_cols
}

fn validate_symbol_descs(
    specs: &[ColSpec],
    symbol_descs: &[SymbolEncodeDesc],
) -> ParquetResult<Vec<Option<SymbolEncodeDesc>>> {
    let mut sym_by_col: Vec<Option<SymbolEncodeDesc>> = vec![None; specs.len()];
    for &sd in symbol_descs {
        if sd.col_idx < 0 || (sd.col_idx as usize) >= specs.len() {
            return Err(fmt_err!(
                InvalidLayout,
                "symbol desc col_idx {} out of range",
                sd.col_idx
            ));
        }
        if specs[sd.col_idx as usize].col_type.tag() != ColumnTypeTag::Symbol {
            return Err(fmt_err!(
                InvalidLayout,
                "symbol desc col_idx {} ('{}') is not a SYMBOL column",
                sd.col_idx,
                specs[sd.col_idx as usize].name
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
    Ok(sym_by_col)
}

fn build_remapped_symbol_cells(
    part: &PartitionBuffer,
    sym_by_col: &[Option<SymbolEncodeDesc>],
    allocator: &QdbAllocator,
) -> ParquetResult<Vec<UnsafeCell<Option<AcVec<i32>>>>> {
    let mut remapped_syms: Vec<UnsafeCell<Option<AcVec<i32>>>> =
        Vec::with_capacity(sym_by_col.len());
    for (c, sd_opt) in sym_by_col.iter().enumerate() {
        if let Some(sd) = sd_opt {
            if sd.remap_ptr != 0 && sd.remap_len > 0 {
                // SAFETY: Java keeps remap array alive across the JNI call.
                let remap = unsafe {
                    slice::from_raw_parts(sd.remap_ptr as *const i32, sd.remap_len as usize)
                };
                let mut mapped = AcVec::new_in(allocator.clone());
                // SAFETY: called under exclusive `&mut` access to `part`.
                match unsafe { part.cols[c].as_ref_unchecked() } {
                    ColBuffer::Fixed { data, elem_size, .. } => {
                        if *elem_size != 4 {
                            return Err(fmt_err!(
                                InvalidLayout,
                                "symbol column {} has unexpected fixed elem_size {} (expected 4)",
                                c,
                                *elem_size
                            ));
                        }
                        let expected_bytes =
                            part.buffered_rows.checked_mul(4).ok_or_else(oom_err)?;
                        if data.len() != expected_bytes {
                            return Err(fmt_err!(
                                InvalidLayout,
                                "symbol column {} byte length {} does not match buffered_rows {} * 4",
                                c,
                                data.len(),
                                part.buffered_rows
                            ));
                        }
                        vec_reserve(&mut mapped, part.buffered_rows)?;
                        let base_ptr = data.as_ptr();
                        for r in 0..part.buffered_rows {
                            // SAFETY: verified `data.len() == part.buffered_rows * 4`.
                            let k =
                                unsafe { ptr::read_unaligned(base_ptr.add(r * 4) as *const i32) };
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
                    _ => {
                        return Err(fmt_err!(
                            InvalidLayout,
                            "symbol column {} is not a fixed-width buffer",
                            c
                        ));
                    }
                }
                remapped_syms.push(UnsafeCell::new(Some(mapped)));
                continue;
            }
        }
        remapped_syms.push(UnsafeCell::new(None));
    }
    Ok(remapped_syms)
}

#[allow(clippy::too_many_arguments)]
unsafe fn build_partition_view_from_slots(
    table_name: &str,
    specs: &[ColSpec],
    cols: &[ColSlot],
    remapped_syms: &[UnsafeCell<Option<AcVec<i32>>>],
    chunk_rows: usize,
    ts_col_idx: usize,
    sym_by_col: &[Option<SymbolEncodeDesc>],
    is_streaming: bool,
) -> ParquetResult<Partition> {
    let mut columns = Vec::with_capacity(specs.len());
    for (i, (spec, slot)) in specs.iter().zip(cols.iter()).enumerate() {
        let buf = unsafe { slot.as_ref_unchecked() };
        // SAFETY: `specs`, `cols`, `remapped_syms`, and `sym_by_col` outlive the `Partition`.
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
                let remapped = remapped_syms
                    .get(i)
                    .and_then(|cell| unsafe { (&*cell.get()).as_ref() });
                let prim = if let Some(rm) = remapped {
                    if rm.is_empty() {
                        &[]
                    } else {
                        unsafe { slice::from_raw_parts(rm.as_ptr() as *const u8, rm.len() * 4) }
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
                    // Streaming chunks may gain NULLs in later row groups, so keep schema Optional.
                    let nn = !is_streaming && sd.not_null_hint != 0;
                    (prim, sym_vals, sym_offs, nn)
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
                // Pass exactly chunk_rows 8-byte start offsets (the N+1 sentinel is unused by encoder).
                let sec =
                    unsafe { slice::from_raw_parts(aux.as_ptr() as *const u8, chunk_rows * 8) };
                (prim, sec, &[], false)
            }
        };

        columns.push(Column {
            id: spec.col_id,
            name: name_static,
            data_type: spec.col_type,
            row_count: chunk_rows,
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
    Ok(Partition { table: table_name.to_string(), columns })
}

#[allow(clippy::too_many_arguments)]
fn open_streamed_partition_writer(
    partition: &Partition,
    dest_path: &str,
    parquet_meta_fd: i32,
    ts_col_idx: usize,
    compression: WriterCompression,
    version: parquet2::write::Version,
    bloom_filter_cols: &HashSet<usize>,
    opts: DirectEncodeOptions,
    byte_stream_split_enabled: bool,
) -> ParquetResult<StreamedPartitionWriter> {
    let path = Path::new(dest_path);
    let file = File::create(path)
        .map_err(ParquetError::from)
        .with_context(|_| format!("could not create parquet file {}", path.display()))?;
    let sorting_columns = Some(vec![SortingColumn::new(ts_col_idx as i32, false, false)]);
    let seq_txn = SeqTxn::new(opts.seq_txn);

    let writer = ParquetWriter::new(SyncRangeWriter::new(file))
        .with_version(version)
        .with_compression(compression)
        .with_statistics(opts.statistics_enabled)
        .with_raw_array_encoding(opts.raw_array_encoding)
        .with_row_group_size(opts.row_group_size)
        .with_row_group_max_bytes(opts.row_group_max_bytes)
        .with_data_page_size(opts.data_page_size)
        .with_sorting_columns(sorting_columns.clone())
        .with_parallel(false)
        .with_bloom_filter_columns(bloom_filter_cols.clone())
        .with_bloom_filter_fpp(opts.bloom_filter_fpp)
        .with_min_compression_ratio(opts.min_compression_ratio)
        .with_squash_tracker(-1)
        .with_seq_txn(seq_txn)
        .with_adaptive_byte_stream_split(byte_stream_split_enabled);

    let (schema, additional_meta) =
        to_parquet_schema(partition, opts.raw_array_encoding, -1, seq_txn)?;
    let encodings = to_encodings(partition);
    let compressions = to_compressions(partition);
    let mut chunked = writer.chunked_with_compressions(schema, encodings, compressions)?;
    if parquet_meta_fd >= 0 || parquet_meta_fd == META_FD_CREATE_BESIDE_DATA {
        chunked.track_chunk_ascii();
    }
    let col_not_null_hints = partition.columns.iter().map(|c| c.not_null_hint).collect();
    Ok(StreamedPartitionWriter {
        chunked,
        additional_meta,
        sorting_columns,
        dest_path: dest_path.to_string(),
        parquet_meta_fd,
        seq_txn,
        col_not_null_hints,
    })
}

fn finish_streamed_writer(
    mut sw: StreamedPartitionWriter,
    table_name: &str,
    specs: &[ColSpec],
    ts_col_idx: usize,
    total_rows: usize,
    cancel_flag: Option<&AtomicBool>,
) -> ParquetResult<u64> {
    let parquet_file_size = sw
        .chunked
        .finish(sw.additional_meta)
        .with_context(|_| "ParquetWriter::finish failed".to_string())?;
    check_cancelled(cancel_flag, "direct parquet encode cancelled")?;
    if sw.parquet_meta_fd >= 0 || sw.parquet_meta_fd == META_FD_CREATE_BESIDE_DATA {
        let mut columns = Vec::with_capacity(specs.len());
        for (i, spec) in specs.iter().enumerate() {
            // SAFETY: `specs` outlives the metadata-only `Partition` consumed below.
            let name_static: &'static str =
                unsafe { std::mem::transmute::<&str, &'static str>(spec.name.as_str()) };
            columns.push(Column {
                id: spec.col_id,
                name: name_static,
                data_type: spec.col_type,
                row_count: total_rows,
                column_top: 0,
                primary_data: &[],
                secondary_data: &[],
                symbol_offsets: &[],
                designated_timestamp: i == ts_col_idx,
                not_null_hint: sw.col_not_null_hints.get(i).copied().unwrap_or(false),
                strided_timestamp_16: false,
                designated_timestamp_ascending: true,
                parquet_encoding_config: ParquetEncodingConfig::from_raw(
                    spec.parquet_encoding_config,
                ),
                dense_symbol_dictionary: false,
            });
        }
        let meta_partition = Partition { table: table_name.to_string(), columns };
        write_parquet_metadata_file(
            sw.parquet_meta_fd,
            Path::new(&sw.dest_path),
            &meta_partition,
            &sw.chunked,
            sw.sorting_columns.as_deref(),
            ts_col_idx,
            sw.seq_txn,
            parquet_file_size,
        )?;
    }
    Ok(parquet_file_size)
}

#[allow(clippy::too_many_arguments)]
fn write_parquet_metadata_file<W: Write>(
    parquet_meta_fd: i32,
    dest_path: &Path,
    partition: &Partition,
    chunked: &ChunkedWriter<W>,
    sorting_columns: Option<&[SortingColumn]>,
    ts_col_idx: usize,
    seq_txn: SeqTxn,
    parquet_file_size: u64,
) -> ParquetResult<()> {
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
    let col_infos =
        build_column_infos_from_partition(partition, chunked.schema().columns(), sorting_columns);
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

    if parquet_meta_fd == META_FD_CREATE_BESIDE_DATA {
        let meta_path = dest_path.with_file_name("_pm");
        let mut meta_file = File::create(&meta_path)
            .map_err(ParquetError::from)
            .with_context(|_| format!("could not create _pm file {}", meta_path.display()))?;
        meta_file
            .write_all(&parquet_meta_bytes)
            .map_err(ParquetError::from)
            .with_context(|_| format!("could not write _pm file {}", meta_path.display()))?;
    } else if parquet_meta_fd >= 0 {
        // ManuallyDrop ensures Rust never closes the fd — Java owns it.
        let mut meta_file: ManuallyDrop<File> =
            ManuallyDrop::new(unsafe { File::from_raw_fd_i32(parquet_meta_fd) });
        meta_file
            .write_all(&parquet_meta_bytes)
            .map_err(ParquetError::from)
            .with_context(|_| "could not write _pm file".to_string())?;
    }
    Ok(())
}

// ---------------------------------------------------------------------------
// JNI Entry Points (io.questdb.griffin.batch.ParquetPartitionSink)
// ---------------------------------------------------------------------------

#[cfg(feature = "jni-exports")]
mod jni_bridge {
    use super::*;
    use jni::objects::JClass;
    use jni::sys::{jboolean, jdouble, jint, jlong, JNI_FALSE, JNI_TRUE};
    use jni::JNIEnv;
    use std::panic::{catch_unwind, AssertUnwindSafe};

    #[allow(clippy::too_many_arguments)]
    fn parse_encode_options(
        compression_codec: jlong,
        statistics_enabled: jboolean,
        raw_array_encoding: jboolean,
        row_group_size: jlong,
        row_group_max_bytes: jlong,
        data_page_size: jlong,
        version: jint,
        bloom_filter_fpp: jdouble,
        min_compression_ratio: jdouble,
        seq_txn: jlong,
    ) -> ParquetResult<DirectEncodeOptions> {
        if row_group_max_bytes < 0 {
            return Err(fmt_err!(
                InvalidLayout,
                "negative row_group_max_bytes {}",
                row_group_max_bytes
            ));
        }
        Ok(DirectEncodeOptions {
            compression_codec,
            statistics_enabled: statistics_enabled != 0,
            raw_array_encoding: raw_array_encoding != 0,
            row_group_size: if row_group_size > 0 {
                Some(row_group_size as usize)
            } else {
                None
            },
            row_group_max_bytes: if row_group_max_bytes > 0 {
                Some(row_group_max_bytes as usize)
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
        })
    }

    unsafe fn collect_unique_worker_sinks<'a>(
        ptrs: &[*mut DirectParquetSink],
        caller: &str,
    ) -> ParquetResult<Vec<&'a mut DirectParquetSink>> {
        let mut seen = HashSet::with_capacity(ptrs.len());
        for &p in ptrs {
            if p.is_null() {
                return Err(fmt_err!(
                    InvalidLayout,
                    "null worker sink pointer in {}",
                    caller
                ));
            }
            if !seen.insert(p as usize) {
                return Err(fmt_err!(
                    InvalidLayout,
                    "duplicate worker sink pointer in {}",
                    caller
                ));
            }
        }
        let mut sinks = Vec::with_capacity(ptrs.len());
        for &p in ptrs {
            // SAFETY: verified non-null and pairwise distinct above; caller holds exclusive ownership.
            sinks.push(unsafe { &mut *p });
        }
        Ok(sinks)
    }

    unsafe fn parse_worker_symbol_remaps(
        worker_count: usize,
        specs: &[ColSpec],
        allocator: &QdbAllocator,
        remaps_ptr: *const WorkerSymbolRemap,
        remap_count: jint,
    ) -> ParquetResult<Vec<Vec<Option<AcVec<i32>>>>> {
        let num_cols = specs.len();
        let mut out: Vec<Vec<Option<AcVec<i32>>>> = (0..worker_count)
            .map(|_| (0..num_cols).map(|_| None).collect())
            .collect();
        if remap_count <= 0 {
            return Ok(out);
        }
        if remaps_ptr.is_null() {
            return Err(fmt_err!(InvalidLayout, "null worker_remaps_ptr"));
        }
        let descs = unsafe { slice::from_raw_parts(remaps_ptr, remap_count as usize) };
        for r in descs {
            if r.worker_idx < 0 || (r.worker_idx as usize) >= worker_count {
                return Err(fmt_err!(
                    InvalidLayout,
                    "worker_idx {} out of range ({})",
                    r.worker_idx,
                    worker_count
                ));
            }
            if r.col_idx < 0 || (r.col_idx as usize) >= num_cols {
                return Err(fmt_err!(
                    InvalidLayout,
                    "col_idx {} out of range ({})",
                    r.col_idx,
                    num_cols
                ));
            }
            if specs[r.col_idx as usize].col_type.tag() != ColumnTypeTag::Symbol {
                return Err(fmt_err!(
                    InvalidLayout,
                    "worker symbol remap col_idx {} ('{}') is not a SYMBOL column",
                    r.col_idx,
                    specs[r.col_idx as usize].name
                ));
            }
            if r.remap_len > 0 && r.remap_ptr == 0 {
                return Err(fmt_err!(
                    InvalidLayout,
                    "null remap_ptr with non-zero remap_len {}",
                    r.remap_len
                ));
            }
            let mut copy = AcVec::new_in(allocator.clone());
            if r.remap_len > 0 {
                let src = unsafe {
                    slice::from_raw_parts(r.remap_ptr as *const i32, r.remap_len as usize)
                };
                vec_extend_slice(&mut copy, src)?;
            }
            out[r.worker_idx as usize][r.col_idx as usize] = Some(copy);
        }
        Ok(out)
    }

    #[no_mangle]
    #[allow(clippy::too_many_arguments)]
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

        match catch_unwind(AssertUnwindSafe(create)) {
            Ok(Ok(sink)) => Box::into_raw(Box::new(sink)),
            Ok(Err(mut err)) => {
                err.add_context("error in ParquetPartitionSink.nativeCreate");
                err.into_cairo_exception().throw(env)
            }
            Err(_) => fmt_err!(InvalidLayout, "panic in ParquetPartitionSink.nativeCreate")
                .into_cairo_exception()
                .throw(env),
        }
    }

    #[no_mangle]
    pub extern "system" fn Java_io_questdb_griffin_batch_ParquetPartitionSink_nativeDestroy(
        _env: JNIEnv,
        _class: JClass,
        sink_ptr: *mut DirectParquetSink,
    ) {
        let _ = catch_unwind(AssertUnwindSafe(|| {
            if !sink_ptr.is_null() {
                // SAFETY: created by Box::into_raw in nativeCreate and destroyed once.
                let _ = unsafe { Box::from_raw(sink_ptr) };
            }
        }));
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
        match catch_unwind(AssertUnwindSafe(|| -> ParquetResult<jint> {
            if sink_ptr.is_null() || descs_ptr.is_null() || col_count <= 0 || row_count < 0 {
                return Err(fmt_err!(
                    InvalidLayout,
                    "invalid arguments to nativeAppendBatch"
                ));
            }
            // SAFETY: Java passes valid pointers for the duration of the JNI call.
            let sink = unsafe { &mut *sink_ptr };
            let descs = unsafe { slice::from_raw_parts(descs_ptr, col_count as usize) };
            sink.append_batch(descs, row_count as usize)
        })) {
            Ok(Ok(status)) => status,
            Ok(Err(mut err)) => {
                err.add_context("error in ParquetPartitionSink.nativeAppendBatch");
                err.into_cairo_exception().throw(env)
            }
            Err(_) => fmt_err!(
                InvalidLayout,
                "panic in ParquetPartitionSink.nativeAppendBatch"
            )
            .into_cairo_exception()
            .throw(env),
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

    #[no_mangle]
    pub extern "system" fn Java_io_questdb_griffin_batch_ParquetPartitionSink_nativeGetBufferedBytes(
        _env: JNIEnv,
        _class: JClass,
        sink_ptr: *const DirectParquetSink,
    ) -> jlong {
        if sink_ptr.is_null() {
            return 0;
        }
        // SAFETY: valid sink pointer.
        unsafe { (*sink_ptr).total_buffered_bytes() as jlong }
    }

    #[no_mangle]
    pub extern "system" fn Java_io_questdb_griffin_batch_ParquetPartitionSink_nativeGetAllocatedBytes(
        _env: JNIEnv,
        _class: JClass,
        sink_ptr: *const DirectParquetSink,
    ) -> jlong {
        if sink_ptr.is_null() {
            return 0;
        }
        // SAFETY: valid sink pointer.
        unsafe { (*sink_ptr).total_allocated_bytes() as jlong }
    }

    /// Writes `4 * partition_count` longs into `out_ptr`: `[flushed_rows, buffered_rows, buffered_bytes, flags]`.
    #[no_mangle]
    pub extern "system" fn Java_io_questdb_griffin_batch_ParquetPartitionSink_nativeGetPartitionStreamStates(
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
                "invalid arguments to nativeGetPartitionStreamStates"
            );
            return err.into_cairo_exception().throw(env);
        }
        // SAFETY: caller provides out_ptr with capacity * 4 i64s.
        let sink = unsafe { &*sink_ptr };
        let count = sink.partition_count().min(capacity as usize);
        let out = unsafe { slice::from_raw_parts_mut(out_ptr, count * 4) };
        for i in 0..count {
            if let Some((flushed, buffered, bytes, flags)) = sink.partition_stream_state(i) {
                out[i * 4] = flushed as i64;
                out[i * 4 + 1] = buffered as i64;
                out[i * 4 + 2] = bytes as i64;
                out[i * 4 + 3] = flags;
            }
        }
        count as jint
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
    pub extern "system" fn Java_io_questdb_griffin_batch_ParquetPartitionSink_nativeAbortStreaming(
        mut env: JNIEnv,
        _class: JClass,
        sink_ptr: *mut DirectParquetSink,
    ) {
        let env = &mut env;
        if sink_ptr.is_null() {
            return;
        }
        match catch_unwind(AssertUnwindSafe(|| {
            // SAFETY: valid sink pointer exclusively owned by caller.
            unsafe { &mut *sink_ptr }.abort_streaming_to_readable_parquet()
        })) {
            Ok(Ok(())) => {}
            Ok(Err(mut err)) => {
                err.add_context("error in ParquetPartitionSink.nativeAbortStreaming");
                err.into_cairo_exception().throw::<()>(env);
            }
            Err(_) => {
                fmt_err!(
                    InvalidLayout,
                    "panic in ParquetPartitionSink.nativeAbortStreaming"
                )
                .into_cairo_exception()
                .throw::<()>(env);
            }
        }
    }

    #[no_mangle]
    pub extern "system" fn Java_io_questdb_griffin_batch_ParquetPartitionSink_nativeConfigureSpill(
        mut env: JNIEnv,
        _class: JClass,
        sink_ptr: *mut DirectParquetSink,
        dir_ptr: *const u8,
        dir_len: jint,
        threshold_bytes: jlong,
        ram_spill_budget_bytes: jlong,
        worker_id: jint,
    ) {
        let env = &mut env;
        match catch_unwind(AssertUnwindSafe(|| -> ParquetResult<()> {
            if sink_ptr.is_null()
                || dir_ptr.is_null()
                || dir_len <= 0
                || threshold_bytes < 0
                || ram_spill_budget_bytes < 0
                || worker_id < 0
            {
                return Err(fmt_err!(
                    InvalidLayout,
                    "invalid arguments to nativeConfigureSpill"
                ));
            }
            // SAFETY: caller guarantees valid UTF-8 path bytes for this call.
            let dir_str =
                std::str::from_utf8(unsafe { slice::from_raw_parts(dir_ptr, dir_len as usize) })
                    .map_err(|e| fmt_err!(InvalidLayout, "invalid utf8 spill dir path: {}", e))?;
            let ram_budget = if ram_spill_budget_bytes > 0 {
                Some(Arc::new(AtomicUsize::new(ram_spill_budget_bytes as usize)))
            } else {
                None
            };
            // SAFETY: valid sink pointer exclusively owned by caller.
            let sink = unsafe { &mut *sink_ptr };
            sink.configure_spill_with_ram_budget(
                PathBuf::from(dir_str),
                threshold_bytes as usize,
                ram_budget,
                worker_id as u32,
            );
            Ok(())
        })) {
            Ok(Ok(())) => {}
            Ok(Err(mut err)) => {
                err.add_context("error in ParquetPartitionSink.nativeConfigureSpill");
                err.into_cairo_exception().throw::<()>(env);
            }
            Err(_) => fmt_err!(
                InvalidLayout,
                "panic in ParquetPartitionSink.nativeConfigureSpill"
            )
            .into_cairo_exception()
            .throw::<()>(env),
        }
    }

    #[no_mangle]
    pub extern "system" fn Java_io_questdb_griffin_batch_ParquetPartitionSink_nativeHasSpilled(
        _env: JNIEnv,
        _class: JClass,
        sink_ptr: *const DirectParquetSink,
    ) -> jboolean {
        if sink_ptr.is_null() {
            return JNI_FALSE;
        }
        // SAFETY: valid sink pointer owned by caller.
        if unsafe { (*sink_ptr).has_spilled() } {
            JNI_TRUE
        } else {
            JNI_FALSE
        }
    }

    #[no_mangle]
    pub extern "system" fn Java_io_questdb_griffin_batch_ParquetPartitionSink_nativeSpillBuffered(
        mut env: JNIEnv,
        _class: JClass,
        sink_ptr: *mut DirectParquetSink,
        cancel_flag_addr: jlong,
    ) {
        let env = &mut env;
        match catch_unwind(AssertUnwindSafe(|| -> ParquetResult<()> {
            if sink_ptr.is_null() {
                return Err(fmt_err!(
                    InvalidLayout,
                    "null sink_ptr in nativeSpillBuffered"
                ));
            }
            // SAFETY: caller exclusively owns `sink_ptr` and keeps `cancel_flag_addr` alive.
            let sink = unsafe { &mut *sink_ptr };
            let cancel_flag = unsafe { cancel_flag_from_addr(cancel_flag_addr as usize) };
            sink.spill_all_buffered_partitions(cancel_flag)
        })) {
            Ok(Ok(())) => {}
            Ok(Err(mut err)) => {
                err.add_context("error in ParquetPartitionSink.nativeSpillBuffered");
                err.into_cairo_exception().throw::<()>(env);
            }
            Err(_) => {
                fmt_err!(
                    InvalidLayout,
                    "panic in ParquetPartitionSink.nativeSpillBuffered"
                )
                .into_cairo_exception()
                .throw::<()>(env);
            }
        }
    }

    // --- Mode 1 Single-Sink Kernels ---

    #[no_mangle]
    pub extern "system" fn Java_io_questdb_griffin_batch_ParquetPartitionSink_nativePrepareSort(
        mut env: JNIEnv,
        _class: JClass,
        sink_ptr: *const DirectParquetSink,
        part_idx: jint,
        cancel_flag_addr: jlong,
    ) -> jint {
        let env = &mut env;
        match catch_unwind(AssertUnwindSafe(|| -> ParquetResult<jint> {
            if sink_ptr.is_null() || part_idx < 0 {
                return Err(fmt_err!(
                    InvalidLayout,
                    "invalid arguments to nativePrepareSort"
                ));
            }
            let sink = unsafe { &*sink_ptr };
            let cancel_flag = unsafe { cancel_flag_from_addr(cancel_flag_addr as usize) };
            Ok(i32::from(
                sink.prepare_sort(part_idx as usize, cancel_flag)?,
            ))
        })) {
            Ok(Ok(v)) => v,
            Ok(Err(mut err)) => {
                err.add_context("error in ParquetPartitionSink.nativePrepareSort");
                err.into_cairo_exception().throw(env)
            }
            Err(_) => fmt_err!(
                InvalidLayout,
                "panic in ParquetPartitionSink.nativePrepareSort"
            )
            .into_cairo_exception()
            .throw(env),
        }
    }

    #[no_mangle]
    pub extern "system" fn Java_io_questdb_griffin_batch_ParquetPartitionSink_nativePermuteColumn(
        mut env: JNIEnv,
        _class: JClass,
        sink_ptr: *const DirectParquetSink,
        part_idx: jint,
        col_idx: jint,
        cancel_flag_addr: jlong,
    ) {
        let env = &mut env;
        match catch_unwind(AssertUnwindSafe(|| -> ParquetResult<()> {
            if sink_ptr.is_null() || part_idx < 0 || col_idx < 0 {
                return Err(fmt_err!(
                    InvalidLayout,
                    "invalid arguments to nativePermuteColumn"
                ));
            }
            let sink = unsafe { &*sink_ptr };
            let cancel_flag = unsafe { cancel_flag_from_addr(cancel_flag_addr as usize) };
            sink.permute_column(part_idx as usize, col_idx as usize, cancel_flag)
        })) {
            Ok(Ok(())) => {}
            Ok(Err(mut err)) => {
                err.add_context("error in ParquetPartitionSink.nativePermuteColumn");
                err.into_cairo_exception().throw::<()>(env);
            }
            Err(_) => {
                fmt_err!(
                    InvalidLayout,
                    "panic in ParquetPartitionSink.nativePermuteColumn"
                )
                .into_cairo_exception()
                .throw::<()>(env);
            }
        }
    }

    #[no_mangle]
    pub extern "system" fn Java_io_questdb_griffin_batch_ParquetPartitionSink_nativeFinishSort(
        mut env: JNIEnv,
        _class: JClass,
        sink_ptr: *const DirectParquetSink,
        part_idx: jint,
    ) {
        let env = &mut env;
        match catch_unwind(AssertUnwindSafe(|| -> ParquetResult<()> {
            if sink_ptr.is_null() || part_idx < 0 {
                return Err(fmt_err!(
                    InvalidLayout,
                    "invalid arguments to nativeFinishSort"
                ));
            }
            unsafe { &*sink_ptr }.finish_sort(part_idx as usize)
        })) {
            Ok(Ok(())) => {}
            Ok(Err(mut err)) => {
                err.add_context("error in ParquetPartitionSink.nativeFinishSort");
                err.into_cairo_exception().throw::<()>(env);
            }
            Err(_) => {
                fmt_err!(
                    InvalidLayout,
                    "panic in ParquetPartitionSink.nativeFinishSort"
                )
                .into_cairo_exception()
                .throw::<()>(env);
            }
        }
    }

    #[no_mangle]
    pub extern "system" fn Java_io_questdb_griffin_batch_ParquetPartitionSink_nativeRemapSymbolColumn(
        mut env: JNIEnv,
        _class: JClass,
        sink_ptr: *const DirectParquetSink,
        part_idx: jint,
        col_idx: jint,
        remap_ptr: *const i32,
        remap_len: jlong,
        cancel_flag_addr: jlong,
    ) {
        let env = &mut env;
        match catch_unwind(AssertUnwindSafe(|| -> ParquetResult<()> {
            if sink_ptr.is_null()
                || part_idx < 0
                || col_idx < 0
                || remap_len < 0
                || (remap_len > 0 && remap_ptr.is_null())
            {
                return Err(fmt_err!(
                    InvalidLayout,
                    "invalid arguments to nativeRemapSymbolColumn"
                ));
            }
            let sink = unsafe { &*sink_ptr };
            let remap = if remap_len == 0 {
                &[]
            } else {
                unsafe { slice::from_raw_parts(remap_ptr, remap_len as usize) }
            };
            let cancel_flag = unsafe { cancel_flag_from_addr(cancel_flag_addr as usize) };
            sink.remap_symbol_column(part_idx as usize, col_idx as usize, remap, cancel_flag)
        })) {
            Ok(Ok(())) => {}
            Ok(Err(mut err)) => {
                err.add_context("error in ParquetPartitionSink.nativeRemapSymbolColumn");
                err.into_cairo_exception().throw::<()>(env);
            }
            Err(_) => fmt_err!(
                InvalidLayout,
                "panic in ParquetPartitionSink.nativeRemapSymbolColumn"
            )
            .into_cairo_exception()
            .throw::<()>(env),
        }
    }

    #[no_mangle]
    pub extern "system" fn Java_io_questdb_griffin_batch_ParquetPartitionSink_nativeReleaseRemappedSymbols(
        _env: JNIEnv,
        _class: JClass,
        sink_ptr: *const DirectParquetSink,
        part_idx: jint,
    ) {
        let _ = catch_unwind(AssertUnwindSafe(|| {
            if !sink_ptr.is_null() && part_idx >= 0 {
                unsafe { &*sink_ptr }.release_remapped_symbols(part_idx as usize);
            }
        }));
    }

    #[no_mangle]
    pub extern "system" fn Java_io_questdb_griffin_batch_ParquetPartitionSink_nativeFillColDescs(
        mut env: JNIEnv,
        _class: JClass,
        sink_ptr: *const DirectParquetSink,
        part_idx: jint,
        out_descs_ptr: *mut ColBufDesc,
        col_count: jint,
    ) {
        let env = &mut env;
        match catch_unwind(AssertUnwindSafe(|| -> ParquetResult<()> {
            if sink_ptr.is_null()
                || part_idx < 0
                || col_count < 0
                || (col_count > 0 && out_descs_ptr.is_null())
            {
                return Err(fmt_err!(
                    InvalidLayout,
                    "invalid arguments to nativeFillColDescs"
                ));
            }
            if col_count == 0 {
                return Ok(());
            }
            let sink = unsafe { &*sink_ptr };
            let out = unsafe { slice::from_raw_parts_mut(out_descs_ptr, col_count as usize) };
            sink.fill_col_descs(part_idx as usize, out)
        })) {
            Ok(Ok(())) => {}
            Ok(Err(mut err)) => {
                err.add_context("error in ParquetPartitionSink.nativeFillColDescs");
                err.into_cairo_exception().throw::<()>(env);
            }
            Err(_) => {
                fmt_err!(
                    InvalidLayout,
                    "panic in ParquetPartitionSink.nativeFillColDescs"
                )
                .into_cairo_exception()
                .throw::<()>(env);
            }
        }
    }

    #[no_mangle]
    #[allow(clippy::too_many_arguments)]
    pub extern "system" fn Java_io_questdb_griffin_batch_ParquetPartitionSink_nativeOpenEncodeSession(
        mut env: JNIEnv,
        _class: JClass,
        sink_ptr: *const DirectParquetSink,
        part_idx: jint,
        dest_path_ptr: *const u8,
        dest_path_len: jint,
        parquet_meta_fd: jint,
        symbol_descs_ptr: *const SymbolEncodeDesc,
        symbol_desc_count: jint,
        compression_codec: jlong,
        statistics_enabled: jboolean,
        raw_array_encoding: jboolean,
        row_group_size: jlong,
        row_group_max_bytes: jlong,
        data_page_size: jlong,
        version: jint,
        bloom_filter_fpp: jdouble,
        min_compression_ratio: jdouble,
        seq_txn: jlong,
        window_rgs: jint,
        byte_stream_split_enabled: jboolean,
    ) -> *mut PartitionEncodeSession {
        let env = &mut env;
        match catch_unwind(AssertUnwindSafe(
            || -> ParquetResult<*mut PartitionEncodeSession> {
                if sink_ptr.is_null()
                    || part_idx < 0
                    || dest_path_ptr.is_null()
                    || dest_path_len <= 0
                    || symbol_desc_count < 0
                    || (symbol_desc_count > 0 && symbol_descs_ptr.is_null())
                {
                    return Err(fmt_err!(
                        InvalidLayout,
                        "invalid arguments to nativeOpenEncodeSession"
                    ));
                }
                let dest_path = std::str::from_utf8(unsafe {
                    slice::from_raw_parts(dest_path_ptr, dest_path_len as usize)
                })
                .map_err(|e| fmt_err!(InvalidLayout, "invalid utf8 dest path: {}", e))?;
                let sym_descs = if symbol_desc_count == 0 {
                    &[]
                } else {
                    unsafe { slice::from_raw_parts(symbol_descs_ptr, symbol_desc_count as usize) }
                };
                let opts = parse_encode_options(
                    compression_codec,
                    statistics_enabled,
                    raw_array_encoding,
                    row_group_size,
                    row_group_max_bytes,
                    data_page_size,
                    version,
                    bloom_filter_fpp,
                    min_compression_ratio,
                    seq_txn,
                )?;
                let sink = unsafe { &*sink_ptr };
                let session = sink.open_encode_session(
                    part_idx as usize,
                    dest_path,
                    parquet_meta_fd,
                    sym_descs,
                    opts,
                    window_rgs.max(1) as usize,
                    byte_stream_split_enabled != 0,
                )?;
                Ok(Box::into_raw(session))
            },
        )) {
            Ok(Ok(ptr)) => ptr,
            Ok(Err(mut err)) => {
                err.add_context("error in ParquetPartitionSink.nativeOpenEncodeSession");
                err.into_cairo_exception().throw(env)
            }
            Err(_) => fmt_err!(
                InvalidLayout,
                "panic in ParquetPartitionSink.nativeOpenEncodeSession"
            )
            .into_cairo_exception()
            .throw(env),
        }
    }

    // --- Shared PartitionEncodeSession JNI ---

    #[no_mangle]
    pub extern "system" fn Java_io_questdb_griffin_batch_ParquetPartitionSink_nativeGetSessionRgCount(
        _env: JNIEnv,
        _class: JClass,
        session_ptr: *const PartitionEncodeSession,
    ) -> jint {
        catch_unwind(AssertUnwindSafe(|| {
            unsafe { session_ptr.as_ref() }.map_or(0, |s| s.rg_count() as jint)
        }))
        .unwrap_or(0)
    }

    #[no_mangle]
    pub extern "system" fn Java_io_questdb_griffin_batch_ParquetPartitionSink_nativeGetSessionWindowRgs(
        _env: JNIEnv,
        _class: JClass,
        session_ptr: *const PartitionEncodeSession,
    ) -> jint {
        catch_unwind(AssertUnwindSafe(|| {
            unsafe { session_ptr.as_ref() }.map_or(0, |s| s.window_rgs() as jint)
        }))
        .unwrap_or(0)
    }

    #[no_mangle]
    pub extern "system" fn Java_io_questdb_griffin_batch_ParquetPartitionSink_nativeEncodeColumnChunk(
        mut env: JNIEnv,
        _class: JClass,
        session_ptr: *const PartitionEncodeSession,
        rg_idx: jint,
        col_idx: jint,
        slot_idx: jint,
        cancel_flag_addr: jlong,
    ) {
        let env = &mut env;
        match catch_unwind(AssertUnwindSafe(|| -> ParquetResult<()> {
            if session_ptr.is_null() || rg_idx < 0 || col_idx < 0 || slot_idx < 0 {
                return Err(fmt_err!(
                    InvalidLayout,
                    "invalid arguments to nativeEncodeColumnChunk"
                ));
            }
            let session = unsafe { &*session_ptr };
            let cancel_flag = unsafe { cancel_flag_from_addr(cancel_flag_addr as usize) };
            session.encode_column_chunk(
                rg_idx as usize,
                col_idx as usize,
                slot_idx as usize,
                cancel_flag,
            )
        })) {
            Ok(Ok(())) => {}
            Ok(Err(mut err)) => {
                err.add_context("error in ParquetPartitionSink.nativeEncodeColumnChunk");
                err.into_cairo_exception().throw::<()>(env);
            }
            Err(_) => fmt_err!(
                InvalidLayout,
                "panic in ParquetPartitionSink.nativeEncodeColumnChunk"
            )
            .into_cairo_exception()
            .throw::<()>(env),
        }
    }

    #[no_mangle]
    pub extern "system" fn Java_io_questdb_griffin_batch_ParquetPartitionSink_nativeWriteEncodedWindow(
        mut env: JNIEnv,
        _class: JClass,
        session_ptr: *mut PartitionEncodeSession,
        rg_count_in_window: jint,
        cancel_flag_addr: jlong,
    ) {
        let env = &mut env;
        match catch_unwind(AssertUnwindSafe(|| -> ParquetResult<()> {
            if session_ptr.is_null() || rg_count_in_window < 0 {
                return Err(fmt_err!(
                    InvalidLayout,
                    "invalid arguments to nativeWriteEncodedWindow"
                ));
            }
            let session = unsafe { &mut *session_ptr };
            let cancel_flag = unsafe { cancel_flag_from_addr(cancel_flag_addr as usize) };
            session.write_encoded_window(rg_count_in_window as usize, cancel_flag)
        })) {
            Ok(Ok(())) => {}
            Ok(Err(mut err)) => {
                err.add_context("error in ParquetPartitionSink.nativeWriteEncodedWindow");
                err.into_cairo_exception().throw::<()>(env);
            }
            Err(_) => fmt_err!(
                InvalidLayout,
                "panic in ParquetPartitionSink.nativeWriteEncodedWindow"
            )
            .into_cairo_exception()
            .throw::<()>(env),
        }
    }

    #[no_mangle]
    pub extern "system" fn Java_io_questdb_griffin_batch_ParquetPartitionSink_nativeFinishEncodeSession(
        mut env: JNIEnv,
        _class: JClass,
        session_ptr: *mut PartitionEncodeSession,
        result_out_ptr: *mut PartitionEncodeResult,
        cancel_flag_addr: jlong,
    ) {
        let env = &mut env;
        match catch_unwind(AssertUnwindSafe(|| -> ParquetResult<()> {
            if session_ptr.is_null() {
                return Err(fmt_err!(
                    InvalidLayout,
                    "null session_ptr in nativeFinishEncodeSession"
                ));
            }
            // SAFETY: takes exclusive ownership; always freed even if `finish` errors.
            let session = unsafe { Box::from_raw(session_ptr) };
            let cancel_flag = unsafe { cancel_flag_from_addr(cancel_flag_addr as usize) };
            let res = session.finish(cancel_flag)?;
            if !result_out_ptr.is_null() {
                unsafe { result_out_ptr.write_unaligned(res) };
            }
            Ok(())
        })) {
            Ok(Ok(())) => {}
            Ok(Err(mut err)) => {
                err.add_context("error in ParquetPartitionSink.nativeFinishEncodeSession");
                err.into_cairo_exception().throw::<()>(env);
            }
            Err(_) => fmt_err!(
                InvalidLayout,
                "panic in ParquetPartitionSink.nativeFinishEncodeSession"
            )
            .into_cairo_exception()
            .throw::<()>(env),
        }
    }

    #[no_mangle]
    pub extern "system" fn Java_io_questdb_griffin_batch_ParquetPartitionSink_nativeDestroyEncodeSession(
        _env: JNIEnv,
        _class: JClass,
        session_ptr: *mut PartitionEncodeSession,
    ) {
        let _ = catch_unwind(AssertUnwindSafe(|| {
            if !session_ptr.is_null() {
                let _ = unsafe { Box::from_raw(session_ptr) };
            }
        }));
    }

    // --- Mode 2 Ordered Streaming JNI ---

    #[no_mangle]
    #[allow(clippy::too_many_arguments)]
    pub extern "system" fn Java_io_questdb_griffin_batch_ParquetPartitionSink_nativePrepareStreamFlush(
        mut env: JNIEnv,
        _class: JClass,
        sink_ptr: *mut DirectParquetSink,
        part_idx: jint,
        dest_path_ptr: *const u8,
        dest_path_len: jint,
        parquet_meta_fd: jint,
        symbol_descs_ptr: *const SymbolEncodeDesc,
        symbol_desc_count: jint,
        compression_codec: jlong,
        statistics_enabled: jboolean,
        raw_array_encoding: jboolean,
        row_group_size: jlong,
        row_group_max_bytes: jlong,
        data_page_size: jlong,
        version: jint,
        bloom_filter_fpp: jdouble,
        min_compression_ratio: jdouble,
        seq_txn: jlong,
        window_rgs: jint,
        cancel_flag_addr: jlong,
        byte_stream_split_enabled: jboolean,
    ) -> *mut StreamFlushContext {
        let env = &mut env;
        match catch_unwind(AssertUnwindSafe(
            || -> ParquetResult<*mut StreamFlushContext> {
                if sink_ptr.is_null()
                    || part_idx < 0
                    || dest_path_ptr.is_null()
                    || dest_path_len <= 0
                    || symbol_desc_count < 0
                    || (symbol_desc_count > 0 && symbol_descs_ptr.is_null())
                {
                    return Err(fmt_err!(
                        InvalidLayout,
                        "invalid arguments to nativePrepareStreamFlush"
                    ));
                }
                let dest_path = std::str::from_utf8(unsafe {
                    slice::from_raw_parts(dest_path_ptr, dest_path_len as usize)
                })
                .map_err(|e| fmt_err!(InvalidLayout, "invalid utf8 dest path: {}", e))?;
                let sym_descs = if symbol_desc_count == 0 {
                    &[]
                } else {
                    unsafe { slice::from_raw_parts(symbol_descs_ptr, symbol_desc_count as usize) }
                };
                let opts = parse_encode_options(
                    compression_codec,
                    statistics_enabled,
                    raw_array_encoding,
                    row_group_size,
                    row_group_max_bytes,
                    data_page_size,
                    version,
                    bloom_filter_fpp,
                    min_compression_ratio,
                    seq_txn,
                )?;
                let sink = unsafe { &mut *sink_ptr };
                let cancel_flag = unsafe { cancel_flag_from_addr(cancel_flag_addr as usize) };
                let ctx = sink.prepare_stream_flush(
                    part_idx as usize,
                    dest_path,
                    parquet_meta_fd,
                    sym_descs,
                    opts,
                    window_rgs.max(0) as usize,
                    cancel_flag,
                    byte_stream_split_enabled != 0,
                )?;
                Ok(Box::into_raw(ctx))
            },
        )) {
            Ok(Ok(ptr)) => ptr,
            Ok(Err(mut err)) => {
                err.add_context("error in ParquetPartitionSink.nativePrepareStreamFlush");
                err.into_cairo_exception().throw(env)
            }
            Err(_) => fmt_err!(
                InvalidLayout,
                "panic in ParquetPartitionSink.nativePrepareStreamFlush"
            )
            .into_cairo_exception()
            .throw(env),
        }
    }

    /// Writes 4 longs into `out_info_ptr`: `[rg_count, window_rgs, chunk_rows, prev_flushed_rows]`.
    #[no_mangle]
    pub extern "system" fn Java_io_questdb_griffin_batch_ParquetPartitionSink_nativeGetStreamFlushInfo(
        mut env: JNIEnv,
        _class: JClass,
        flush_ctx_ptr: *const StreamFlushContext,
        out_info_ptr: *mut i64,
    ) {
        let env = &mut env;
        match catch_unwind(AssertUnwindSafe(|| -> ParquetResult<()> {
            if flush_ctx_ptr.is_null() || out_info_ptr.is_null() {
                return Err(fmt_err!(
                    InvalidLayout,
                    "invalid arguments to nativeGetStreamFlushInfo"
                ));
            }
            let info = unsafe { &*flush_ctx_ptr }.info();
            let out = unsafe { slice::from_raw_parts_mut(out_info_ptr, 4) };
            out.copy_from_slice(&info);
            Ok(())
        })) {
            Ok(Ok(())) => {}
            Ok(Err(mut err)) => {
                err.add_context("error in ParquetPartitionSink.nativeGetStreamFlushInfo");
                err.into_cairo_exception().throw::<()>(env);
            }
            Err(_) => fmt_err!(
                InvalidLayout,
                "panic in ParquetPartitionSink.nativeGetStreamFlushInfo"
            )
            .into_cairo_exception()
            .throw::<()>(env),
        }
    }

    #[no_mangle]
    pub extern "system" fn Java_io_questdb_griffin_batch_ParquetPartitionSink_nativeFillStreamFlushColDescs(
        mut env: JNIEnv,
        _class: JClass,
        flush_ctx_ptr: *const StreamFlushContext,
        out_descs_ptr: *mut ColBufDesc,
        col_count: jint,
    ) {
        let env = &mut env;
        match catch_unwind(AssertUnwindSafe(|| -> ParquetResult<()> {
            if flush_ctx_ptr.is_null()
                || col_count < 0
                || (col_count > 0 && out_descs_ptr.is_null())
            {
                return Err(fmt_err!(
                    InvalidLayout,
                    "invalid arguments to nativeFillStreamFlushColDescs"
                ));
            }
            if col_count == 0 {
                return Ok(());
            }
            let out = unsafe { slice::from_raw_parts_mut(out_descs_ptr, col_count as usize) };
            unsafe { &*flush_ctx_ptr }.fill_col_descs(out);
            Ok(())
        })) {
            Ok(Ok(())) => {}
            Ok(Err(mut err)) => {
                err.add_context("error in ParquetPartitionSink.nativeFillStreamFlushColDescs");
                err.into_cairo_exception().throw::<()>(env);
            }
            Err(_) => fmt_err!(
                InvalidLayout,
                "panic in ParquetPartitionSink.nativeFillStreamFlushColDescs"
            )
            .into_cairo_exception()
            .throw::<()>(env),
        }
    }

    #[no_mangle]
    pub extern "system" fn Java_io_questdb_griffin_batch_ParquetPartitionSink_nativeEncodeStreamColumnChunk(
        mut env: JNIEnv,
        _class: JClass,
        flush_ctx_ptr: *const StreamFlushContext,
        rg_idx: jint,
        col_idx: jint,
        slot_idx: jint,
        cancel_flag_addr: jlong,
    ) {
        let env = &mut env;
        match catch_unwind(AssertUnwindSafe(|| -> ParquetResult<()> {
            if flush_ctx_ptr.is_null() || rg_idx < 0 || col_idx < 0 || slot_idx < 0 {
                return Err(fmt_err!(
                    InvalidLayout,
                    "invalid arguments to nativeEncodeStreamColumnChunk"
                ));
            }
            let ctx = unsafe { &*flush_ctx_ptr };
            let cancel_flag = unsafe { cancel_flag_from_addr(cancel_flag_addr as usize) };
            ctx.encode_column_chunk(
                rg_idx as usize,
                col_idx as usize,
                slot_idx as usize,
                cancel_flag,
            )
        })) {
            Ok(Ok(())) => {}
            Ok(Err(mut err)) => {
                err.add_context("error in ParquetPartitionSink.nativeEncodeStreamColumnChunk");
                err.into_cairo_exception().throw::<()>(env);
            }
            Err(_) => fmt_err!(
                InvalidLayout,
                "panic in ParquetPartitionSink.nativeEncodeStreamColumnChunk"
            )
            .into_cairo_exception()
            .throw::<()>(env),
        }
    }

    #[no_mangle]
    pub extern "system" fn Java_io_questdb_griffin_batch_ParquetPartitionSink_nativeWriteStreamWindow(
        mut env: JNIEnv,
        _class: JClass,
        flush_ctx_ptr: *mut StreamFlushContext,
        rg_count_in_window: jint,
        cancel_flag_addr: jlong,
    ) {
        let env = &mut env;
        match catch_unwind(AssertUnwindSafe(|| -> ParquetResult<()> {
            if flush_ctx_ptr.is_null() || rg_count_in_window < 0 {
                return Err(fmt_err!(
                    InvalidLayout,
                    "invalid arguments to nativeWriteStreamWindow"
                ));
            }
            let ctx = unsafe { &mut *flush_ctx_ptr };
            let cancel_flag = unsafe { cancel_flag_from_addr(cancel_flag_addr as usize) };
            ctx.write_window(rg_count_in_window as usize, cancel_flag)
        })) {
            Ok(Ok(())) => {}
            Ok(Err(mut err)) => {
                err.add_context("error in ParquetPartitionSink.nativeWriteStreamWindow");
                err.into_cairo_exception().throw::<()>(env);
            }
            Err(_) => fmt_err!(
                InvalidLayout,
                "panic in ParquetPartitionSink.nativeWriteStreamWindow"
            )
            .into_cairo_exception()
            .throw::<()>(env),
        }
    }

    #[no_mangle]
    pub extern "system" fn Java_io_questdb_griffin_batch_ParquetPartitionSink_nativeCommitStreamFlush(
        mut env: JNIEnv,
        _class: JClass,
        flush_ctx_ptr: *mut StreamFlushContext,
        finalize: jboolean,
        result_out_ptr: *mut PartitionEncodeResult,
        cancel_flag_addr: jlong,
    ) {
        let env = &mut env;
        match catch_unwind(AssertUnwindSafe(|| -> ParquetResult<()> {
            if flush_ctx_ptr.is_null() {
                return Err(fmt_err!(
                    InvalidLayout,
                    "null flush_ctx_ptr in nativeCommitStreamFlush"
                ));
            }
            // SAFETY: takes exclusive ownership; always freed even on error.
            let ctx = unsafe { Box::from_raw(flush_ctx_ptr) };
            let cancel_flag = unsafe { cancel_flag_from_addr(cancel_flag_addr as usize) };
            let res = ctx.commit(finalize != 0, cancel_flag)?;
            if !result_out_ptr.is_null() {
                unsafe { result_out_ptr.write_unaligned(res) };
            }
            Ok(())
        })) {
            Ok(Ok(())) => {}
            Ok(Err(mut err)) => {
                err.add_context("error in ParquetPartitionSink.nativeCommitStreamFlush");
                err.into_cairo_exception().throw::<()>(env);
            }
            Err(_) => fmt_err!(
                InvalidLayout,
                "panic in ParquetPartitionSink.nativeCommitStreamFlush"
            )
            .into_cairo_exception()
            .throw::<()>(env),
        }
    }

    #[no_mangle]
    pub extern "system" fn Java_io_questdb_griffin_batch_ParquetPartitionSink_nativeDestroyStreamFlush(
        _env: JNIEnv,
        _class: JClass,
        flush_ctx_ptr: *mut StreamFlushContext,
    ) {
        let _ = catch_unwind(AssertUnwindSafe(|| {
            if !flush_ctx_ptr.is_null() {
                let _ = unsafe { Box::from_raw(flush_ctx_ptr) };
            }
        }));
    }

    // --- Shared PartitionMergePlan JNI (ParallelDirectSinkContext & CopySimdCsvImporter) ---

    #[no_mangle]
    pub extern "system" fn Java_io_questdb_griffin_batch_ParquetPartitionSink_nativeGetMergePlanPartitionCount(
        _env: JNIEnv,
        _class: JClass,
        plan_ptr: *const PartitionMergePlan,
    ) -> jint {
        catch_unwind(AssertUnwindSafe(|| {
            unsafe { plan_ptr.as_ref() }.map_or(0, |p| p.partition_count() as jint)
        }))
        .unwrap_or(0)
    }

    /// Writes `count` longs: raw uncompressed bytes per partition in ascending `partition_ts` order.
    #[no_mangle]
    pub extern "system" fn Java_io_questdb_griffin_batch_ParquetPartitionSink_nativeGetMergePlanPartitionRawBytes(
        mut env: JNIEnv,
        _class: JClass,
        plan_ptr: *const PartitionMergePlan,
        out_ptr: *mut i64,
        capacity: jint,
    ) -> jint {
        let env = &mut env;
        match catch_unwind(AssertUnwindSafe(|| -> ParquetResult<jint> {
            if plan_ptr.is_null() || capacity < 0 || (capacity > 0 && out_ptr.is_null()) {
                return Err(fmt_err!(
                    InvalidLayout,
                    "invalid arguments to nativeGetMergePlanPartitionRawBytes"
                ));
            }
            let plan = unsafe { &*plan_ptr };
            let raw_bytes = plan.partition_raw_bytes();
            let count = raw_bytes.len().min(capacity as usize);
            if count > 0 {
                let out = unsafe { slice::from_raw_parts_mut(out_ptr, count) };
                for (dst, &bytes) in out.iter_mut().zip(raw_bytes.iter().take(count)) {
                    *dst = bytes.min(i64::MAX as u64) as i64;
                }
            }
            Ok(count as jint)
        })) {
            Ok(Ok(count)) => count,
            Ok(Err(mut err)) => {
                err.add_context(
                    "error in ParquetPartitionSink.nativeGetMergePlanPartitionRawBytes",
                );
                err.into_cairo_exception().throw(env)
            }
            Err(_) => fmt_err!(
                InvalidLayout,
                "panic in ParquetPartitionSink.nativeGetMergePlanPartitionRawBytes"
            )
            .into_cairo_exception()
            .throw(env),
        }
    }

    #[no_mangle]
    pub extern "system" fn Java_io_questdb_griffin_batch_ParquetPartitionSink_nativeMergePlanMergePartition(
        mut env: JNIEnv,
        _class: JClass,
        plan_ptr: *const PartitionMergePlan,
        part_idx: jint,
        sort_now: jboolean,
        cancel_flag_addr: jlong,
    ) {
        let env = &mut env;
        match catch_unwind(AssertUnwindSafe(|| -> ParquetResult<()> {
            if plan_ptr.is_null() || part_idx < 0 {
                return Err(fmt_err!(
                    InvalidLayout,
                    "invalid arguments to nativeMergePlanMergePartition"
                ));
            }
            let plan = unsafe { &*plan_ptr };
            let cancel_flag = unsafe { cancel_flag_from_addr(cancel_flag_addr as usize) };
            plan.merge_partition(part_idx as usize, sort_now != 0, cancel_flag)
        })) {
            Ok(Ok(())) => {}
            Ok(Err(mut err)) => {
                err.add_context("error in ParquetPartitionSink.nativeMergePlanMergePartition");
                err.into_cairo_exception().throw::<()>(env);
            }
            Err(_) => fmt_err!(
                InvalidLayout,
                "panic in ParquetPartitionSink.nativeMergePlanMergePartition"
            )
            .into_cairo_exception()
            .throw::<()>(env),
        }
    }

    #[no_mangle]
    pub extern "system" fn Java_io_questdb_griffin_batch_ParquetPartitionSink_nativeMergePlanPrepareSort(
        mut env: JNIEnv,
        _class: JClass,
        plan_ptr: *const PartitionMergePlan,
        part_idx: jint,
        cancel_flag_addr: jlong,
    ) -> jint {
        let env = &mut env;
        match catch_unwind(AssertUnwindSafe(|| -> ParquetResult<jint> {
            if plan_ptr.is_null() || part_idx < 0 {
                return Err(fmt_err!(
                    InvalidLayout,
                    "invalid arguments to nativeMergePlanPrepareSort"
                ));
            }
            let plan = unsafe { &*plan_ptr };
            let cancel_flag = unsafe { cancel_flag_from_addr(cancel_flag_addr as usize) };
            Ok(i32::from(
                plan.prepare_sort(part_idx as usize, cancel_flag)?,
            ))
        })) {
            Ok(Ok(v)) => v,
            Ok(Err(mut err)) => {
                err.add_context("error in ParquetPartitionSink.nativeMergePlanPrepareSort");
                err.into_cairo_exception().throw(env)
            }
            Err(_) => fmt_err!(
                InvalidLayout,
                "panic in ParquetPartitionSink.nativeMergePlanPrepareSort"
            )
            .into_cairo_exception()
            .throw(env),
        }
    }

    #[no_mangle]
    pub extern "system" fn Java_io_questdb_griffin_batch_ParquetPartitionSink_nativeMergePlanPermuteColumn(
        mut env: JNIEnv,
        _class: JClass,
        plan_ptr: *const PartitionMergePlan,
        part_idx: jint,
        col_idx: jint,
        cancel_flag_addr: jlong,
    ) {
        let env = &mut env;
        match catch_unwind(AssertUnwindSafe(|| -> ParquetResult<()> {
            if plan_ptr.is_null() || part_idx < 0 || col_idx < 0 {
                return Err(fmt_err!(
                    InvalidLayout,
                    "invalid arguments to nativeMergePlanPermuteColumn"
                ));
            }
            let plan = unsafe { &*plan_ptr };
            let cancel_flag = unsafe { cancel_flag_from_addr(cancel_flag_addr as usize) };
            plan.permute_column(part_idx as usize, col_idx as usize, cancel_flag)
        })) {
            Ok(Ok(())) => {}
            Ok(Err(mut err)) => {
                err.add_context("error in ParquetPartitionSink.nativeMergePlanPermuteColumn");
                err.into_cairo_exception().throw::<()>(env);
            }
            Err(_) => fmt_err!(
                InvalidLayout,
                "panic in ParquetPartitionSink.nativeMergePlanPermuteColumn"
            )
            .into_cairo_exception()
            .throw::<()>(env),
        }
    }

    #[no_mangle]
    pub extern "system" fn Java_io_questdb_griffin_batch_ParquetPartitionSink_nativeMergePlanFinishSort(
        mut env: JNIEnv,
        _class: JClass,
        plan_ptr: *const PartitionMergePlan,
        part_idx: jint,
    ) {
        let env = &mut env;
        match catch_unwind(AssertUnwindSafe(|| -> ParquetResult<()> {
            if plan_ptr.is_null() || part_idx < 0 {
                return Err(fmt_err!(
                    InvalidLayout,
                    "invalid arguments to nativeMergePlanFinishSort"
                ));
            }
            unsafe { &*plan_ptr }.finish_sort(part_idx as usize)
        })) {
            Ok(Ok(())) => {}
            Ok(Err(mut err)) => {
                err.add_context("error in ParquetPartitionSink.nativeMergePlanFinishSort");
                err.into_cairo_exception().throw::<()>(env);
            }
            Err(_) => fmt_err!(
                InvalidLayout,
                "panic in ParquetPartitionSink.nativeMergePlanFinishSort"
            )
            .into_cairo_exception()
            .throw::<()>(env),
        }
    }

    #[no_mangle]
    pub extern "system" fn Java_io_questdb_griffin_batch_ParquetPartitionSink_nativeMergePlanFillColDescs(
        mut env: JNIEnv,
        _class: JClass,
        plan_ptr: *const PartitionMergePlan,
        part_idx: jint,
        out_descs_ptr: *mut ColBufDesc,
        col_count: jint,
    ) {
        let env = &mut env;
        match catch_unwind(AssertUnwindSafe(|| -> ParquetResult<()> {
            if plan_ptr.is_null()
                || part_idx < 0
                || col_count < 0
                || (col_count > 0 && out_descs_ptr.is_null())
            {
                return Err(fmt_err!(
                    InvalidLayout,
                    "invalid arguments to nativeMergePlanFillColDescs"
                ));
            }
            if col_count == 0 {
                return Ok(());
            }
            let out = unsafe { slice::from_raw_parts_mut(out_descs_ptr, col_count as usize) };
            unsafe { &*plan_ptr }.fill_col_descs(part_idx as usize, out)
        })) {
            Ok(Ok(())) => {}
            Ok(Err(mut err)) => {
                err.add_context("error in ParquetPartitionSink.nativeMergePlanFillColDescs");
                err.into_cairo_exception().throw::<()>(env);
            }
            Err(_) => fmt_err!(
                InvalidLayout,
                "panic in ParquetPartitionSink.nativeMergePlanFillColDescs"
            )
            .into_cairo_exception()
            .throw::<()>(env),
        }
    }

    #[no_mangle]
    pub extern "system" fn Java_io_questdb_griffin_batch_ParquetPartitionSink_nativeMergePlanGetColumnBuffers(
        mut env: JNIEnv,
        _class: JClass,
        plan_ptr: *const PartitionMergePlan,
        part_idx: jint,
        col_idx: jint,
        out_ptr: *mut i64,
    ) {
        let env = &mut env;
        match catch_unwind(AssertUnwindSafe(|| -> ParquetResult<()> {
            if plan_ptr.is_null() || out_ptr.is_null() || part_idx < 0 || col_idx < 0 {
                return Err(fmt_err!(
                    InvalidLayout,
                    "invalid arguments to nativeMergePlanGetColumnBuffers"
                ));
            }
            let plan = unsafe { &*plan_ptr };
            let ptrs = plan
                .column_buffer_ptrs(part_idx as usize, col_idx as usize)
                .ok_or_else(|| {
                    fmt_err!(
                        InvalidLayout,
                        "merged partition {} or column {} out of bounds",
                        part_idx,
                        col_idx
                    )
                })?;
            unsafe {
                let out = slice::from_raw_parts_mut(out_ptr, 4);
                out[0] = ptrs[0] as i64;
                out[1] = ptrs[1] as i64;
                out[2] = ptrs[2] as i64;
                out[3] = ptrs[3] as i64;
            }
            Ok(())
        })) {
            Ok(Ok(())) => {}
            Ok(Err(mut err)) => {
                err.add_context("error in ParquetPartitionSink.nativeMergePlanGetColumnBuffers");
                err.into_cairo_exception().throw::<()>(env);
            }
            Err(_) => fmt_err!(
                InvalidLayout,
                "panic in ParquetPartitionSink.nativeMergePlanGetColumnBuffers"
            )
            .into_cairo_exception()
            .throw::<()>(env),
        }
    }

    #[no_mangle]
    #[allow(clippy::too_many_arguments)]
    pub extern "system" fn Java_io_questdb_griffin_batch_ParquetPartitionSink_nativeMergePlanOpenEncodeSession(
        mut env: JNIEnv,
        _class: JClass,
        plan_ptr: *const PartitionMergePlan,
        part_idx: jint,
        dest_path_ptr: *const u8,
        dest_path_len: jint,
        parquet_meta_fd: jint,
        symbol_descs_ptr: *const SymbolEncodeDesc,
        symbol_desc_count: jint,
        compression_codec: jlong,
        statistics_enabled: jboolean,
        raw_array_encoding: jboolean,
        row_group_size: jlong,
        row_group_max_bytes: jlong,
        data_page_size: jlong,
        version: jint,
        bloom_filter_fpp: jdouble,
        min_compression_ratio: jdouble,
        seq_txn: jlong,
        window_rgs: jint,
        byte_stream_split_enabled: jboolean,
    ) -> *mut PartitionEncodeSession {
        let env = &mut env;
        match catch_unwind(AssertUnwindSafe(
            || -> ParquetResult<*mut PartitionEncodeSession> {
                if plan_ptr.is_null()
                    || part_idx < 0
                    || dest_path_ptr.is_null()
                    || dest_path_len <= 0
                    || symbol_desc_count < 0
                    || (symbol_desc_count > 0 && symbol_descs_ptr.is_null())
                {
                    return Err(fmt_err!(
                        InvalidLayout,
                        "invalid arguments to nativeMergePlanOpenEncodeSession"
                    ));
                }
                let dest_path = std::str::from_utf8(unsafe {
                    slice::from_raw_parts(dest_path_ptr, dest_path_len as usize)
                })
                .map_err(|e| fmt_err!(InvalidLayout, "invalid utf8 dest path: {}", e))?;
                let sym_descs = if symbol_desc_count == 0 {
                    &[]
                } else {
                    unsafe { slice::from_raw_parts(symbol_descs_ptr, symbol_desc_count as usize) }
                };
                let opts = parse_encode_options(
                    compression_codec,
                    statistics_enabled,
                    raw_array_encoding,
                    row_group_size,
                    row_group_max_bytes,
                    data_page_size,
                    version,
                    bloom_filter_fpp,
                    min_compression_ratio,
                    seq_txn,
                )?;
                let plan = unsafe { &*plan_ptr };
                let session = plan.open_encode_session_with_bss(
                    part_idx as usize,
                    dest_path,
                    parquet_meta_fd,
                    sym_descs,
                    opts,
                    window_rgs.max(1) as usize,
                    byte_stream_split_enabled != 0,
                )?;
                Ok(Box::into_raw(session))
            },
        )) {
            Ok(Ok(ptr)) => ptr,
            Ok(Err(mut err)) => {
                err.add_context("error in ParquetPartitionSink.nativeMergePlanOpenEncodeSession");
                err.into_cairo_exception().throw(env)
            }
            Err(_) => fmt_err!(
                InvalidLayout,
                "panic in ParquetPartitionSink.nativeMergePlanOpenEncodeSession"
            )
            .into_cairo_exception()
            .throw(env),
        }
    }

    #[no_mangle]
    pub extern "system" fn Java_io_questdb_griffin_batch_ParquetPartitionSink_nativeMergePlanReleasePartition(
        _env: JNIEnv,
        _class: JClass,
        plan_ptr: *const PartitionMergePlan,
        part_idx: jint,
    ) {
        let _ = catch_unwind(AssertUnwindSafe(|| {
            if !plan_ptr.is_null() && part_idx >= 0 {
                unsafe { &*plan_ptr }.release_partition(part_idx as usize);
            }
        }));
    }

    #[no_mangle]
    pub extern "system" fn Java_io_questdb_griffin_batch_ParquetPartitionSink_nativeMergePlanDestroy(
        _env: JNIEnv,
        _class: JClass,
        plan_ptr: *mut PartitionMergePlan,
    ) {
        let _ = catch_unwind(AssertUnwindSafe(|| {
            if !plan_ptr.is_null() {
                let _ = unsafe { Box::from_raw(plan_ptr) };
            }
        }));
    }

    // --- Mode 3 SpillRunSet & SpilledParquetPartitionMerger JNI ---

    #[no_mangle]
    pub extern "system" fn Java_io_questdb_griffin_batch_ParquetPartitionSink_nativeCreateSpillRunSet(
        mut env: JNIEnv,
        _class: JClass,
        worker_sink_ptrs_addr: *const *mut DirectParquetSink,
        worker_count: jint,
        worker_remaps_ptr: *const WorkerSymbolRemap,
        worker_remap_count: jint,
        cancel_flag_addr: jlong,
    ) -> *mut SpillRunSet {
        let env = &mut env;
        match catch_unwind(AssertUnwindSafe(|| -> ParquetResult<*mut SpillRunSet> {
            if worker_count <= 0 || worker_sink_ptrs_addr.is_null() || worker_remap_count < 0 {
                return Err(fmt_err!(
                    InvalidLayout,
                    "invalid arguments to nativeCreateSpillRunSet"
                ));
            }
            let ptrs =
                unsafe { slice::from_raw_parts(worker_sink_ptrs_addr, worker_count as usize) };
            let mut sinks =
                unsafe { collect_unique_worker_sinks(ptrs, "nativeCreateSpillRunSet")? };
            let cancel_flag = unsafe { cancel_flag_from_addr(cancel_flag_addr as usize) };
            let remaps_opt = if worker_remap_count > 0 {
                let alloc = sinks[0].allocator.clone();
                Some(unsafe {
                    parse_worker_symbol_remaps(
                        sinks.len(),
                        &sinks[0].specs,
                        &alloc,
                        worker_remaps_ptr,
                        worker_remap_count,
                    )?
                })
            } else {
                None
            };
            let run_set =
                SpillRunSet::from_sink_slices(&mut sinks, remaps_opt.as_deref(), cancel_flag)?;
            Ok(Box::into_raw(Box::new(run_set)))
        })) {
            Ok(Ok(ptr)) => ptr,
            Ok(Err(mut err)) => {
                err.add_context("error in ParquetPartitionSink.nativeCreateSpillRunSet");
                err.into_cairo_exception().throw(env)
            }
            Err(_) => fmt_err!(
                InvalidLayout,
                "panic in ParquetPartitionSink.nativeCreateSpillRunSet"
            )
            .into_cairo_exception()
            .throw(env),
        }
    }

    #[no_mangle]
    pub extern "system" fn Java_io_questdb_griffin_batch_ParquetPartitionSink_nativeGetSpillRunSetPartitionCount(
        _env: JNIEnv,
        _class: JClass,
        run_set_ptr: *const SpillRunSet,
    ) -> jint {
        catch_unwind(AssertUnwindSafe(|| {
            unsafe { run_set_ptr.as_ref() }.map_or(0, |rs| rs.partition_count() as jint)
        }))
        .unwrap_or(0)
    }

    /// Writes `2 * count` longs: `[partition_ts, total_rows]` sorted ascending by `partition_ts`.
    #[no_mangle]
    pub extern "system" fn Java_io_questdb_griffin_batch_ParquetPartitionSink_nativeGetSpillRunSetPartitions(
        mut env: JNIEnv,
        _class: JClass,
        run_set_ptr: *const SpillRunSet,
        out_ptr: *mut i64,
        capacity: jint,
    ) -> jint {
        let env = &mut env;
        match catch_unwind(AssertUnwindSafe(|| -> ParquetResult<jint> {
            if run_set_ptr.is_null() || capacity < 0 || (capacity > 0 && out_ptr.is_null()) {
                return Err(fmt_err!(
                    InvalidLayout,
                    "invalid arguments to nativeGetSpillRunSetPartitions"
                ));
            }
            let run_set = unsafe { &*run_set_ptr };
            let parts = run_set.partition_summaries();
            let count = parts.len().min(capacity as usize);
            if count > 0 {
                let out = unsafe { slice::from_raw_parts_mut(out_ptr, count * 2) };
                for (i, &(pts, rows)) in parts.iter().take(count).enumerate() {
                    out[i * 2] = pts;
                    out[i * 2 + 1] = rows as i64;
                }
            }
            Ok(count as jint)
        })) {
            Ok(Ok(count)) => count,
            Ok(Err(mut err)) => {
                err.add_context("error in ParquetPartitionSink.nativeGetSpillRunSetPartitions");
                err.into_cairo_exception().throw(env)
            }
            Err(_) => fmt_err!(
                InvalidLayout,
                "panic in ParquetPartitionSink.nativeGetSpillRunSetPartitions"
            )
            .into_cairo_exception()
            .throw(env),
        }
    }

    /// Writes `count` longs: raw uncompressed bytes per partition in the same ascending
    /// `partition_ts` order as `nativeGetSpillRunSetPartitions`.
    #[no_mangle]
    pub extern "system" fn Java_io_questdb_griffin_batch_ParquetPartitionSink_nativeGetSpillRunSetPartitionRawBytes(
        mut env: JNIEnv,
        _class: JClass,
        run_set_ptr: *const SpillRunSet,
        out_ptr: *mut i64,
        capacity: jint,
    ) -> jint {
        let env = &mut env;
        match catch_unwind(AssertUnwindSafe(|| -> ParquetResult<jint> {
            if run_set_ptr.is_null() || capacity < 0 || (capacity > 0 && out_ptr.is_null()) {
                return Err(fmt_err!(
                    InvalidLayout,
                    "invalid arguments to nativeGetSpillRunSetPartitionRawBytes"
                ));
            }
            let run_set = unsafe { &*run_set_ptr };
            let raw_bytes = run_set.partition_raw_bytes();
            let count = raw_bytes.len().min(capacity as usize);
            if count > 0 {
                let out = unsafe { slice::from_raw_parts_mut(out_ptr, count) };
                for (dst, &bytes) in out.iter_mut().zip(raw_bytes.iter().take(count)) {
                    *dst = bytes.min(i64::MAX as u64) as i64;
                }
            }
            Ok(count as jint)
        })) {
            Ok(Ok(count)) => count,
            Ok(Err(mut err)) => {
                err.add_context(
                    "error in ParquetPartitionSink.nativeGetSpillRunSetPartitionRawBytes",
                );
                err.into_cairo_exception().throw(env)
            }
            Err(_) => fmt_err!(
                InvalidLayout,
                "panic in ParquetPartitionSink.nativeGetSpillRunSetPartitionRawBytes"
            )
            .into_cairo_exception()
            .throw(env),
        }
    }

    #[no_mangle]
    pub extern "system" fn Java_io_questdb_griffin_batch_ParquetPartitionSink_nativeDestroySpillRunSet(
        _env: JNIEnv,
        _class: JClass,
        run_set_ptr: *mut SpillRunSet,
    ) {
        let _ = catch_unwind(AssertUnwindSafe(|| {
            if !run_set_ptr.is_null() {
                let _ = unsafe { Box::from_raw(run_set_ptr) };
            }
        }));
    }

    #[no_mangle]
    #[allow(clippy::too_many_arguments)]
    pub extern "system" fn Java_io_questdb_griffin_batch_ParquetPartitionSink_nativeOpenSpilledParquetMerger(
        mut env: JNIEnv,
        _class: JClass,
        run_set_ptr: *const SpillRunSet,
        part_ts: jlong,
        dest_path_ptr: *const u8,
        dest_path_len: jint,
        parquet_meta_fd: jint,
        symbol_descs_ptr: *const SymbolEncodeDesc,
        symbol_desc_count: jint,
        compression_codec: jlong,
        statistics_enabled: jboolean,
        raw_array_encoding: jboolean,
        row_group_size: jlong,
        row_group_max_bytes: jlong,
        data_page_size: jlong,
        version: jint,
        bloom_filter_fpp: jdouble,
        min_compression_ratio: jdouble,
        seq_txn: jlong,
        cancel_flag_addr: jlong,
        byte_stream_split_enabled: jboolean,
    ) -> *mut SpilledParquetPartitionMerger {
        let env = &mut env;
        match catch_unwind(AssertUnwindSafe(
            || -> ParquetResult<*mut SpilledParquetPartitionMerger> {
                if run_set_ptr.is_null()
                    || dest_path_ptr.is_null()
                    || dest_path_len <= 0
                    || symbol_desc_count < 0
                    || (symbol_desc_count > 0 && symbol_descs_ptr.is_null())
                {
                    return Err(fmt_err!(
                        InvalidLayout,
                        "invalid arguments to nativeOpenSpilledParquetMerger"
                    ));
                }
                let dest_path = std::str::from_utf8(unsafe {
                    slice::from_raw_parts(dest_path_ptr, dest_path_len as usize)
                })
                .map_err(|e| fmt_err!(InvalidLayout, "invalid utf8 dest path: {}", e))?;
                let sym_descs = if symbol_desc_count == 0 {
                    &[]
                } else {
                    unsafe { slice::from_raw_parts(symbol_descs_ptr, symbol_desc_count as usize) }
                };
                let opts = parse_encode_options(
                    compression_codec,
                    statistics_enabled,
                    raw_array_encoding,
                    row_group_size,
                    row_group_max_bytes,
                    data_page_size,
                    version,
                    bloom_filter_fpp,
                    min_compression_ratio,
                    seq_txn,
                )?;
                let run_set = unsafe { &*run_set_ptr };
                let cancel_flag = unsafe { cancel_flag_from_addr(cancel_flag_addr as usize) };
                let merger = SpilledParquetPartitionMerger::open_with_bss(
                    run_set,
                    part_ts,
                    dest_path,
                    parquet_meta_fd,
                    sym_descs,
                    opts,
                    cancel_flag,
                    byte_stream_split_enabled != 0,
                )?;
                Ok(Box::into_raw(merger))
            },
        )) {
            Ok(Ok(ptr)) => ptr,
            Ok(Err(mut err)) => {
                err.add_context("error in ParquetPartitionSink.nativeOpenSpilledParquetMerger");
                err.into_cairo_exception().throw(env)
            }
            Err(_) => fmt_err!(
                InvalidLayout,
                "panic in ParquetPartitionSink.nativeOpenSpilledParquetMerger"
            )
            .into_cairo_exception()
            .throw(env),
        }
    }

    #[no_mangle]
    pub extern "system" fn Java_io_questdb_griffin_batch_ParquetPartitionSink_nativeNextSpilledParquetChunk(
        mut env: JNIEnv,
        _class: JClass,
        merger_ptr: *mut SpilledParquetPartitionMerger,
        cancel_flag_addr: jlong,
    ) -> jint {
        let env = &mut env;
        match catch_unwind(AssertUnwindSafe(|| -> ParquetResult<jint> {
            if merger_ptr.is_null() {
                return Err(fmt_err!(
                    InvalidLayout,
                    "null merger_ptr in nativeNextSpilledParquetChunk"
                ));
            }
            let merger = unsafe { &mut *merger_ptr };
            let cancel_flag = unsafe { cancel_flag_from_addr(cancel_flag_addr as usize) };
            Ok(merger.next_chunk(cancel_flag)? as jint)
        })) {
            Ok(Ok(rows)) => rows,
            Ok(Err(mut err)) => {
                err.add_context("error in ParquetPartitionSink.nativeNextSpilledParquetChunk");
                err.into_cairo_exception().throw(env)
            }
            Err(_) => fmt_err!(
                InvalidLayout,
                "panic in ParquetPartitionSink.nativeNextSpilledParquetChunk"
            )
            .into_cairo_exception()
            .throw(env),
        }
    }

    #[no_mangle]
    pub extern "system" fn Java_io_questdb_griffin_batch_ParquetPartitionSink_nativeMaterializeSpilledParquetColumn(
        mut env: JNIEnv,
        _class: JClass,
        merger_ptr: *const SpilledParquetPartitionMerger,
        col_idx: jint,
        cancel_flag_addr: jlong,
    ) {
        let env = &mut env;
        match catch_unwind(AssertUnwindSafe(|| -> ParquetResult<()> {
            if merger_ptr.is_null() || col_idx < 0 {
                return Err(fmt_err!(
                    InvalidLayout,
                    "invalid arguments to nativeMaterializeSpilledParquetColumn"
                ));
            }
            let merger = unsafe { &*merger_ptr };
            let cancel_flag = unsafe { cancel_flag_from_addr(cancel_flag_addr as usize) };
            merger.materialize_column(col_idx as usize, cancel_flag)
        })) {
            Ok(Ok(())) => {}
            Ok(Err(mut err)) => {
                err.add_context(
                    "error in ParquetPartitionSink.nativeMaterializeSpilledParquetColumn",
                );
                err.into_cairo_exception().throw::<()>(env);
            }
            Err(_) => fmt_err!(
                InvalidLayout,
                "panic in ParquetPartitionSink.nativeMaterializeSpilledParquetColumn"
            )
            .into_cairo_exception()
            .throw::<()>(env),
        }
    }

    #[no_mangle]
    pub extern "system" fn Java_io_questdb_griffin_batch_ParquetPartitionSink_nativePrepareSpilledParquetChunkEncode(
        mut env: JNIEnv,
        _class: JClass,
        merger_ptr: *mut SpilledParquetPartitionMerger,
    ) -> jint {
        let env = &mut env;
        match catch_unwind(AssertUnwindSafe(|| -> ParquetResult<jint> {
            if merger_ptr.is_null() {
                return Err(fmt_err!(
                    InvalidLayout,
                    "null merger_ptr in nativePrepareSpilledParquetChunkEncode"
                ));
            }
            Ok(unsafe { &mut *merger_ptr }.prepare_chunk_encode()? as jint)
        })) {
            Ok(Ok(rgs)) => rgs,
            Ok(Err(mut err)) => {
                err.add_context(
                    "error in ParquetPartitionSink.nativePrepareSpilledParquetChunkEncode",
                );
                err.into_cairo_exception().throw(env)
            }
            Err(_) => fmt_err!(
                InvalidLayout,
                "panic in ParquetPartitionSink.nativePrepareSpilledParquetChunkEncode"
            )
            .into_cairo_exception()
            .throw(env),
        }
    }

    #[no_mangle]
    pub extern "system" fn Java_io_questdb_griffin_batch_ParquetPartitionSink_nativeFillSpilledParquetColDescs(
        mut env: JNIEnv,
        _class: JClass,
        merger_ptr: *const SpilledParquetPartitionMerger,
        out_descs_ptr: *mut ColBufDesc,
        col_count: jint,
    ) {
        let env = &mut env;
        match catch_unwind(AssertUnwindSafe(|| -> ParquetResult<()> {
            if merger_ptr.is_null() || col_count < 0 || (col_count > 0 && out_descs_ptr.is_null()) {
                return Err(fmt_err!(
                    InvalidLayout,
                    "invalid arguments to nativeFillSpilledParquetColDescs"
                ));
            }
            if col_count == 0 {
                return Ok(());
            }
            let out = unsafe { slice::from_raw_parts_mut(out_descs_ptr, col_count as usize) };
            unsafe { &*merger_ptr }.fill_col_descs(out);
            Ok(())
        })) {
            Ok(Ok(())) => {}
            Ok(Err(mut err)) => {
                err.add_context("error in ParquetPartitionSink.nativeFillSpilledParquetColDescs");
                err.into_cairo_exception().throw::<()>(env);
            }
            Err(_) => fmt_err!(
                InvalidLayout,
                "panic in ParquetPartitionSink.nativeFillSpilledParquetColDescs"
            )
            .into_cairo_exception()
            .throw::<()>(env),
        }
    }

    #[no_mangle]
    pub extern "system" fn Java_io_questdb_griffin_batch_ParquetPartitionSink_nativeEncodeSpilledParquetColumn(
        mut env: JNIEnv,
        _class: JClass,
        merger_ptr: *const SpilledParquetPartitionMerger,
        rg_idx: jint,
        col_idx: jint,
        slot_idx: jint,
        cancel_flag_addr: jlong,
    ) {
        let env = &mut env;
        match catch_unwind(AssertUnwindSafe(|| -> ParquetResult<()> {
            if merger_ptr.is_null() || rg_idx < 0 || col_idx < 0 || slot_idx < 0 {
                return Err(fmt_err!(
                    InvalidLayout,
                    "invalid arguments to nativeEncodeSpilledParquetColumn"
                ));
            }
            let merger = unsafe { &*merger_ptr };
            let cancel_flag = unsafe { cancel_flag_from_addr(cancel_flag_addr as usize) };
            merger.encode_column(
                rg_idx as usize,
                col_idx as usize,
                slot_idx as usize,
                cancel_flag,
            )
        })) {
            Ok(Ok(())) => {}
            Ok(Err(mut err)) => {
                err.add_context("error in ParquetPartitionSink.nativeEncodeSpilledParquetColumn");
                err.into_cairo_exception().throw::<()>(env);
            }
            Err(_) => fmt_err!(
                InvalidLayout,
                "panic in ParquetPartitionSink.nativeEncodeSpilledParquetColumn"
            )
            .into_cairo_exception()
            .throw::<()>(env),
        }
    }

    #[no_mangle]
    pub extern "system" fn Java_io_questdb_griffin_batch_ParquetPartitionSink_nativeWriteSpilledParquetChunk(
        mut env: JNIEnv,
        _class: JClass,
        merger_ptr: *mut SpilledParquetPartitionMerger,
        cancel_flag_addr: jlong,
    ) {
        let env = &mut env;
        match catch_unwind(AssertUnwindSafe(|| -> ParquetResult<()> {
            if merger_ptr.is_null() {
                return Err(fmt_err!(
                    InvalidLayout,
                    "null merger_ptr in nativeWriteSpilledParquetChunk"
                ));
            }
            let merger = unsafe { &mut *merger_ptr };
            let cancel_flag = unsafe { cancel_flag_from_addr(cancel_flag_addr as usize) };
            merger.write_chunk(cancel_flag)
        })) {
            Ok(Ok(())) => {}
            Ok(Err(mut err)) => {
                err.add_context("error in ParquetPartitionSink.nativeWriteSpilledParquetChunk");
                err.into_cairo_exception().throw::<()>(env);
            }
            Err(_) => fmt_err!(
                InvalidLayout,
                "panic in ParquetPartitionSink.nativeWriteSpilledParquetChunk"
            )
            .into_cairo_exception()
            .throw::<()>(env),
        }
    }

    #[no_mangle]
    pub extern "system" fn Java_io_questdb_griffin_batch_ParquetPartitionSink_nativeFinishSpilledParquetMerger(
        mut env: JNIEnv,
        _class: JClass,
        merger_ptr: *mut SpilledParquetPartitionMerger,
        result_out_ptr: *mut PartitionEncodeResult,
        cancel_flag_addr: jlong,
    ) {
        let env = &mut env;
        match catch_unwind(AssertUnwindSafe(|| -> ParquetResult<()> {
            if merger_ptr.is_null() {
                return Err(fmt_err!(
                    InvalidLayout,
                    "null merger_ptr in nativeFinishSpilledParquetMerger"
                ));
            }
            let merger = unsafe { Box::from_raw(merger_ptr) };
            let cancel_flag = unsafe { cancel_flag_from_addr(cancel_flag_addr as usize) };
            let res = merger.finish(cancel_flag)?;
            if !result_out_ptr.is_null() {
                unsafe { result_out_ptr.write_unaligned(res) };
            }
            Ok(())
        })) {
            Ok(Ok(())) => {}
            Ok(Err(mut err)) => {
                err.add_context("error in ParquetPartitionSink.nativeFinishSpilledParquetMerger");
                err.into_cairo_exception().throw::<()>(env);
            }
            Err(_) => fmt_err!(
                InvalidLayout,
                "panic in ParquetPartitionSink.nativeFinishSpilledParquetMerger"
            )
            .into_cairo_exception()
            .throw::<()>(env),
        }
    }

    #[no_mangle]
    pub extern "system" fn Java_io_questdb_griffin_batch_ParquetPartitionSink_nativeDestroySpilledParquetMerger(
        _env: JNIEnv,
        _class: JClass,
        merger_ptr: *mut SpilledParquetPartitionMerger,
    ) {
        let _ = catch_unwind(AssertUnwindSafe(|| {
            if !merger_ptr.is_null() {
                let _ = unsafe { Box::from_raw(merger_ptr) };
            }
        }));
    }

    #[cfg(test)]
    mod jni_tests {
        use super::*;
        use crate::allocator::TestAllocatorState;

        #[test]
        fn test_jni_helpers_reject_duplicate_sinks_and_non_symbol_worker_remaps() {
            let state = TestAllocatorState::new();
            let allocator = state.allocator();
            let specs = vec![
                ColSpec {
                    name: "ts".into(),
                    col_id: 0,
                    col_type: ColumnType::new(ColumnTypeTag::Timestamp, 0),
                    parquet_encoding_config: 0,
                    is_bloom_filter: false,
                    is_designated_timestamp: true,
                    fixed_size: 8,
                },
                ColSpec {
                    name: "b".into(),
                    col_id: 1,
                    col_type: ColumnType::new(ColumnTypeTag::Byte, 0),
                    parquet_encoding_config: 0,
                    is_bloom_filter: false,
                    is_designated_timestamp: false,
                    fixed_size: 1,
                },
            ];
            let mut sink = DirectParquetSink::new(
                allocator.clone(),
                "t".into(),
                specs.clone(),
                0,
                PARTITION_BY_DAY,
                false,
                TS_SCALE_IDENTITY,
                HashSet::new(),
            )
            .unwrap();
            let ptr: *mut DirectParquetSink = &mut sink;
            let dup = [ptr, ptr];
            assert!(
                unsafe { collect_unique_worker_sinks(&dup, "test") }.is_err(),
                "duplicate worker sink pointers must be rejected before creating &mut references"
            );

            let remap_vals = [0i32, 1i32];
            let bad_remap = [WorkerSymbolRemap {
                worker_idx: 0,
                col_idx: 1, // Byte, NOT Symbol!
                remap_ptr: remap_vals.as_ptr() as u64,
                remap_len: remap_vals.len() as u64,
            }];
            assert!(
                unsafe { parse_worker_symbol_remaps(1, &specs, &allocator, bad_remap.as_ptr(), 1) }
                    .is_err(),
                "non-SYMBOL column in WorkerSymbolRemap must be rejected"
            );
            drop(sink);
            assert_eq!(state.rss_mem_used(), 0);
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

    fn test_days_from_civil(year: i64, month: i64, day: i64) -> i64 {
        let y = if month <= 2 { year - 1 } else { year };
        let era = y.div_euclid(400);
        let yoe = y - era * 400;
        let mp = if month > 2 { month - 3 } else { month + 9 };
        let doy = (153 * mp + 2) / 5 + day - 1;
        let doe = yoe * 365 + yoe / 4 - yoe / 100 + doy;
        era * 146_097 + doe - 719_468
    }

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
            bucket_timestamps_simd(&ts, &mut out, partition_buckets(pb, false).as_ref());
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
            bucket_timestamps_simd(&ts, &mut out, partition_buckets(pb, true).as_ref());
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
            let ts = test_days_from_civil(y, m, d) * DAY_MICROS as i64 + 123_456;
            let got_m = partition_floor_scalar(ts, PARTITION_BY_MONTH, false);
            let exp_m = test_days_from_civil(em_y, em_m, 1) * DAY_MICROS as i64;
            assert_eq!(got_m, exp_m, "month mismatch for {y}-{m:02}-{d:02}");

            let got_y = partition_floor_scalar(ts, PARTITION_BY_YEAR, false);
            let exp_y = test_days_from_civil(ey, 1, 1) * DAY_MICROS as i64;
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

            let (sorted_ts, order) = sort_timestamps(&ts, &alloc).unwrap();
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
            row_group_max_bytes: None,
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
            row_group_max_bytes: None,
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
        assert!(sink.partitions[0].get_mut().is_sorted);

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
            row_group_max_bytes: None,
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
            row_group_max_bytes: None,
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
            let (sorted, order) = sort_timestamps(&ts, &alloc).unwrap();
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

    #[test]
    fn test_streaming_flush_multi_row_group_reclaims_memory_and_writes_meta_beside_data() {
        let state = TestAllocatorState::new();
        let alloc = state.allocator();
        let ts_type = make_ts_micro_type();
        let long_type = ColumnType::new(ColumnTypeTag::Long, 0);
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
                name: "v".into(),
                col_id: 1,
                col_type: long_type,
                parquet_encoding_config: 0,
                is_bloom_filter: false,
                is_designated_timestamp: false,
                fixed_size: 8,
            },
        ];

        let mut sink = DirectParquetSink::new(
            alloc,
            "stream_test".into(),
            specs,
            0,
            PARTITION_BY_DAY,
            false,
            TS_SCALE_IDENTITY,
            HashSet::new(),
        )
        .unwrap();

        let tmp = tempfile::tempdir().unwrap();
        let data_path = tmp.path().join("data.parquet");
        let meta_path = tmp.path().join("_pm");
        let opts = DirectEncodeOptions {
            compression_codec: 0,
            statistics_enabled: true,
            raw_array_encoding: false,
            row_group_size: Some(2_000),
            row_group_max_bytes: None,
            data_page_size: Some(64 * 1024),
            version: 1,
            bloom_filter_fpp: 0.01,
            min_compression_ratio: 0.0,
            seq_txn: 0,
        };

        let day0 = 19_723i64 * DAY_MICROS as i64;
        for chunk in 0..4i64 {
            let mut ts = Vec::with_capacity(2_000);
            let mut vals = Vec::with_capacity(2_000);
            for i in 0..2_000i64 {
                ts.push(day0 + chunk * 10_000 + i);
                vals.push(chunk * 2_000 + i);
            }
            let descs = [
                fixed_desc(ts_type, ts.as_ptr() as *const u8, ts.len() * 8),
                fixed_desc(long_type, vals.as_ptr() as *const u8, vals.len() * 8),
            ];
            assert_eq!(sink.append_batch(&descs, ts.len()).unwrap(), APPEND_OK);
            assert!(sink.total_buffered_bytes() >= 32_000);

            let mut ctx = sink
                .prepare_stream_flush(
                    0,
                    data_path.to_str().unwrap(),
                    META_FD_CREATE_BESIDE_DATA,
                    &[],
                    opts,
                    1,
                    None,
                    false,
                )
                .unwrap();
            for rg_idx in 0..ctx.info()[0] as usize {
                for col_idx in 0..2 {
                    ctx.encode_column_chunk(rg_idx, col_idx, col_idx, None)
                        .unwrap();
                }
                ctx.write_window(1, None).unwrap();
            }
            let res = ctx.commit(chunk == 3, None).unwrap();
            assert_eq!(sink.total_buffered_bytes(), 0);
            assert_eq!(res.row_count, (chunk + 1) * 2_000);
        }

        // Calling encode_all_partitions on already-finalized partition is an O(1) no-op.
        let dest_bytes = data_path.to_str().unwrap().as_bytes();
        let targets = [PartitionEncodeTarget {
            partition_idx: 0,
            parquet_meta_fd: META_FD_CREATE_BESIDE_DATA,
            dest_path_ptr: dest_bytes.as_ptr() as u64,
            dest_path_len: dest_bytes.len() as i32,
            _pad: 0,
        }];
        let results = sink
            .encode_all_partitions(&targets, &[], opts, None)
            .unwrap();
        assert_eq!(results.len(), 1);
        assert_eq!(results[0].row_count, 8_000);
        assert!(results[0].parquet_file_size > 0);
        assert!(data_path.exists());
        assert!(meta_path.exists());
        assert!(std::fs::metadata(&meta_path).unwrap().len() > 0);

        // Verify Parquet footer has 4 row groups totaling 8_000 rows.
        let mut reader = File::open(&data_path).unwrap();
        let meta = parquet2::read::read_metadata(&mut reader).unwrap();
        assert_eq!(meta.num_rows, 8_000);
        assert_eq!(meta.row_groups.len(), 4);

        drop(sink);
        assert_eq!(state.rss_mem_used(), 0);
    }

    #[test]
    fn test_streaming_ooo_rejected_atomically_and_abort_produces_readable_parquet() {
        let state = TestAllocatorState::new();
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
            "stream_ooo".into(),
            specs,
            0,
            PARTITION_BY_DAY,
            false,
            TS_SCALE_IDENTITY,
            HashSet::new(),
        )
        .unwrap();

        let tmp = tempfile::tempdir().unwrap();
        let data_path = tmp.path().join("data.parquet");
        let opts = DirectEncodeOptions {
            compression_codec: 0,
            statistics_enabled: true,
            raw_array_encoding: false,
            row_group_size: Some(1_000),
            row_group_max_bytes: None,
            data_page_size: Some(64 * 1024),
            version: 1,
            bloom_filter_fpp: 0.01,
            min_compression_ratio: 0.0,
            seq_txn: 0,
        };

        let day0 = 19_723i64 * DAY_MICROS as i64;
        let ts1: Vec<i64> = (100..200).map(|i| day0 + i).collect();
        let d1 = [fixed_desc(
            ts_type,
            ts1.as_ptr() as *const u8,
            ts1.len() * 8,
        )];
        assert_eq!(sink.append_batch(&d1, ts1.len()).unwrap(), APPEND_OK);

        // Flush chunk 1 (not finalized yet).
        {
            let mut ctx = sink
                .prepare_stream_flush(
                    0,
                    data_path.to_str().unwrap(),
                    META_FD_CREATE_BESIDE_DATA,
                    &[],
                    opts,
                    1,
                    None,
                    false,
                )
                .unwrap();
            for rg_idx in 0..ctx.info()[0] as usize {
                ctx.encode_column_chunk(rg_idx, 0, 0, None).unwrap();
                ctx.write_window(1, None).unwrap();
            }
            ctx.commit(false, None).unwrap();
        }

        // Append valid monotonic chunk 2 (stays buffered).
        let ts2: Vec<i64> = (200..250).map(|i| day0 + i).collect();
        let d2 = [fixed_desc(
            ts_type,
            ts2.as_ptr() as *const u8,
            ts2.len() * 8,
        )];
        assert_eq!(sink.append_batch(&d2, ts2.len()).unwrap(), APPEND_OK);

        // Append OOO batch older than flushed_max_ts (199) -> must return APPEND_STREAM_OOO atomically!
        let ts_ooo = [day0 + 50, day0 + 60];
        let d_ooo = [fixed_desc(
            ts_type,
            ts_ooo.as_ptr() as *const u8,
            ts_ooo.len() * 8,
        )];
        assert_eq!(
            sink.append_batch(&d_ooo, ts_ooo.len()).unwrap(),
            APPEND_STREAM_OOO
        );
        // Verify zero mutation from rejected batch.
        assert_eq!(sink.total_rows(), 150);
        assert_eq!(
            sink.partition_stream_state(0).unwrap().0,
            100,
            "flushed_rows must stay 100"
        );
        assert_eq!(
            sink.partition_stream_state(0).unwrap().1,
            50,
            "buffered_rows must stay 50"
        );

        // Abort streaming -> closes open writer cleanly while retaining buffered_rows in RAM.
        sink.abort_streaming_to_readable_parquet().unwrap();
        let mut reader = File::open(&data_path).unwrap();
        let meta = parquet2::read::read_metadata(&mut reader).unwrap();
        assert_eq!(meta.num_rows, 100);
        let ptrs = sink.column_buffer_ptrs(0, 0).unwrap();
        assert_eq!(ptrs[1], 50 * 8);

        drop(sink);
        assert_eq!(state.rss_mem_used(), 0);
    }

    #[test]
    fn test_zero_rayon_mode1_mode2_mode3_col_descs_and_parallel_threads() {
        let state = TestAllocatorState::new();
        let alloc = state.allocator();
        let tmp = tempfile::tempdir().unwrap();

        // 0. Verify cancel_flag_from_addr semantics.
        assert!(unsafe { cancel_flag_from_addr(0) }.is_none());
        let cancel = AtomicBool::new(false);
        let cancel_addr = (&cancel as *const AtomicBool) as usize;
        let flag = unsafe { cancel_flag_from_addr(cancel_addr) }.unwrap();
        assert!(!flag.load(Ordering::Relaxed));
        cancel.store(true, Ordering::Relaxed);
        assert!(flag.load(Ordering::Relaxed));

        // 1. Mode 1: unsorted single-sink -> parallel permute_column + remap_symbol_column +
        //    ColBufDesc verification + parallel PartitionEncodeSession window encoding via std::thread::scope.
        let ts_type = make_ts_micro_type();
        let sym_type = ColumnType::new(ColumnTypeTag::Symbol, 0);
        let int_type = ColumnType::new(ColumnTypeTag::Int, 0);
        let vc_type = ColumnType::new(ColumnTypeTag::Varchar, 0);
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
                name: "val".into(),
                col_id: 2,
                col_type: int_type,
                parquet_encoding_config: 0,
                is_bloom_filter: false,
                is_designated_timestamp: false,
                fixed_size: 4,
            },
            ColSpec {
                name: "vc".into(),
                col_id: 3,
                col_type: vc_type,
                parquet_encoding_config: 0,
                is_bloom_filter: false,
                is_designated_timestamp: false,
                fixed_size: 0,
            },
        ];

        let mut sink = DirectParquetSink::new(
            alloc.clone(),
            "zero_rayon_t".into(),
            specs.clone(),
            0,
            PARTITION_BY_DAY,
            false,
            TS_SCALE_IDENTITY,
            HashSet::new(),
        )
        .unwrap();

        let n = 600usize;
        let base_ts = 19_723i64 * DAY_MICROS as i64;
        // Intentionally reversed timestamps so sort permutation runs.
        let ts_vals: Vec<i64> = (0..n).rev().map(|i| base_ts + i as i64 * 100).collect();
        let sym_vals: Vec<i32> = (0..n)
            .rev()
            .map(|i| {
                if i % 7 == 0 {
                    nulls::SYMBOL
                } else {
                    (i % 3) as i32
                }
            })
            .collect();
        let int_vals: Vec<i32> = (0..n).rev().map(|i| i as i32).collect();
        // Inlined-only VARCHAR values (all <= 9 bytes) to verify data_addr == 0 && aux_addr != 0!
        let vc_owned: Vec<String> = (0..n).rev().map(|i| format!("v{i:03}")).collect();
        let vc_aux: Vec<[u8; 16]> = vc_owned
            .iter()
            .map(|s| {
                let b = s.as_bytes();
                let mut e = [0u8; 16];
                let hdr = ((b.len() as u32) << HEADER_FLAGS_WIDTH) | (HEADER_FLAG_ASCII as u32);
                e[0..4].copy_from_slice(&hdr.to_le_bytes());
                e[8..16].copy_from_slice(&(b.as_ptr() as u64).to_le_bytes());
                e
            })
            .collect();
        let descs = [
            fixed_desc(ts_type, ts_vals.as_ptr() as *const u8, n * 8),
            fixed_desc(sym_type, sym_vals.as_ptr() as *const u8, n * 4),
            fixed_desc(int_type, int_vals.as_ptr() as *const u8, n * 4),
            ColumnDesc {
                layout: LAYOUT_VARCHAR_SLICE,
                col_type: vc_type.code(),
                data_ptr: 0,
                data_size: 0,
                aux_ptr: vc_aux.as_ptr() as u64,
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

        // Prepare sort, then permute columns concurrently via std::thread::scope (no Rayon!).
        assert!(sink.prepare_sort(0, None).unwrap());
        std::thread::scope(|s| {
            let sink_ref = &sink;
            for c in 0..specs.len() {
                s.spawn(move || {
                    sink_ref.permute_column(0, c, None).unwrap();
                });
            }
        });
        sink.finish_sort(0).unwrap();

        // Remap local symbols [0,1,2] -> global [2,0,1] into remapped_syms (preserving local keys!).
        let remap = [2i32, 0, 1];
        sink.remap_symbol_column(0, 1, &remap, None).unwrap();

        // Verify ColBufDesc layout matches PartitionIndexStreamBuilder byte-for-byte.
        let mut col_descs = [ColBufDesc::default(); 4];
        sink.fill_col_descs(0, &mut col_descs).unwrap();
        assert_ne!(col_descs[0].data_addr, 0);
        assert_eq!(col_descs[0].data_size, (n * 8) as i64);
        assert_eq!(col_descs[0].col_top, 0);
        // Verify sorted timestamps via ColBufDesc pointer.
        let sorted_ts = unsafe { slice::from_raw_parts(col_descs[0].data_addr as *const i64, n) };
        assert_eq!(sorted_ts[0], base_ts);
        assert_eq!(sorted_ts[n - 1], base_ts + (n - 1) as i64 * 100);
        // Verify SYMBOL points to globally remapped keys, while original local keys stay intact!
        let remapped_sym =
            unsafe { slice::from_raw_parts(col_descs[1].data_addr as *const i32, n) };
        assert_eq!(remapped_sym[0], nulls::SYMBOL);
        assert_eq!(remapped_sym[1], remap[1]);
        assert_eq!(remapped_sym[2], remap[2]);
        let local_ptrs = sink.column_buffer_ptrs(0, 1).unwrap();
        let local_sym = unsafe { slice::from_raw_parts(local_ptrs[0] as *const i32, n) };
        assert_eq!(local_sym[1], 1);
        assert_eq!(local_sym[2], 2);
        // Verify inlined-only VARCHAR has data_addr == 0, aux_addr != 0, aux_size == n * 16, col_top == 0!
        assert_eq!(col_descs[3].data_addr, 0);
        assert_eq!(col_descs[3].data_size, 0);
        assert_ne!(col_descs[3].aux_addr, 0);
        assert_eq!(col_descs[3].aux_size, (n * 16) as i64);
        assert_eq!(col_descs[3].col_top, 0);

        // Open bounded-window PartitionEncodeSession (window_rgs = 2, row_group_size = 200 -> 3 RGs).
        let mut sym_vals_bytes = Vec::new();
        let mut sym_offsets = Vec::new();
        for s in ["alpha", "beta", "gamma"] {
            sym_offsets.push(sym_vals_bytes.len() as u64);
            let utf16: Vec<u16> = s.encode_utf16().collect();
            sym_vals_bytes.extend_from_slice(&(utf16.len() as u32).to_le_bytes());
            for ch in utf16 {
                sym_vals_bytes.extend_from_slice(&ch.to_le_bytes());
            }
        }
        let sym_desc = SymbolEncodeDesc {
            col_idx: 1,
            not_null_hint: 0,
            values_ptr: sym_vals_bytes.as_ptr() as u64,
            values_size: sym_vals_bytes.len() as u64,
            offsets_ptr: sym_offsets.as_ptr() as u64,
            symbol_count: sym_offsets.len() as u64,
            remap_ptr: 0,
            remap_len: 0,
        };
        let opts = DirectEncodeOptions {
            compression_codec: 7, // LZ4_RAW
            statistics_enabled: true,
            raw_array_encoding: false,
            row_group_size: Some(200),
            row_group_max_bytes: None,
            data_page_size: Some(16 * 1024),
            version: 1,
            bloom_filter_fpp: 0.01,
            min_compression_ratio: 0.0,
            seq_txn: 7,
        };
        let pq_path = tmp.path().join("mode1_window.parquet");
        let pq_str = pq_path.to_string_lossy().into_owned();
        let mut session = sink
            .open_encode_session(
                0,
                &pq_str,
                META_FD_CREATE_BESIDE_DATA,
                &[sym_desc],
                opts,
                2,
                false,
            )
            .unwrap();
        assert_eq!(session.rg_count(), 3);
        assert_eq!(session.window_rgs(), 2);

        let num_cols = specs.len();
        let mut rg_base = 0usize;
        while rg_base < session.rg_count() {
            let win = (session.rg_count() - rg_base).min(session.window_rgs());
            std::thread::scope(|s| {
                let sess_ref = &*session;
                for rg_off in 0..win {
                    for col_idx in 0..num_cols {
                        let rg_idx = rg_base + rg_off;
                        let slot_idx = rg_off * num_cols + col_idx;
                        s.spawn(move || {
                            sess_ref
                                .encode_column_chunk(rg_idx, col_idx, slot_idx, None)
                                .unwrap();
                        });
                    }
                }
            });
            session.write_encoded_window(win, None).unwrap();
            rg_base += win;
        }
        let res = session.finish(None).unwrap();
        sink.release_remapped_symbols(0);
        assert_eq!(res.row_count, n as i64);
        assert!(res.parquet_file_size > 0);
        assert!(tmp.path().join("_pm").exists());

        // Compare bit-for-bit against serial encode_all_partitions!
        let pq_ref_path = tmp.path().join("mode1_ref.parquet");
        let pq_ref_str = pq_ref_path.to_string_lossy().into_owned();
        let sym_desc_with_remap = SymbolEncodeDesc {
            remap_ptr: remap.as_ptr() as u64,
            remap_len: remap.len() as u64,
            ..sym_desc
        };
        let target = PartitionEncodeTarget {
            partition_idx: 0,
            parquet_meta_fd: -1,
            dest_path_ptr: pq_ref_str.as_ptr() as u64,
            dest_path_len: pq_ref_str.len() as i32,
            _pad: 0,
        };
        sink.encode_all_partitions(&[target], &[sym_desc_with_remap], opts, None)
            .unwrap();
        assert_eq!(
            std::fs::read(&pq_path).unwrap(),
            std::fs::read(&pq_ref_path).unwrap(),
            "parallel bounded-window PartitionEncodeSession must be bit-identical to serial"
        );
        drop(sink);

        // 2. Mode 2: StreamFlushContext col_top progression across 2 chunks!
        {
            let mut s2 = DirectParquetSink::new(
                alloc.clone(),
                "mode2_t".into(),
                specs.clone(),
                0,
                PARTITION_BY_DAY,
                false,
                TS_SCALE_IDENTITY,
                HashSet::new(),
            )
            .unwrap();
            let ts_chunk1: Vec<i64> = (0..100).map(|i| base_ts + i as i64 * 10).collect();
            let ts_chunk2: Vec<i64> = (100..250).map(|i| base_ts + i as i64 * 10).collect();
            let syms_c1: Vec<i32> = vec![0; 100];
            let syms_c2: Vec<i32> = vec![1; 150];
            let ints_c1: Vec<i32> = (0..100).collect();
            let ints_c2: Vec<i32> = (100..250).collect();
            let m2_path = tmp.path().join("mode2.parquet");
            let m2_str = m2_path.to_string_lossy().into_owned();

            let d1 = [
                fixed_desc(ts_type, ts_chunk1.as_ptr() as *const u8, 100 * 8),
                fixed_desc(sym_type, syms_c1.as_ptr() as *const u8, 100 * 4),
                fixed_desc(int_type, ints_c1.as_ptr() as *const u8, 100 * 4),
                ColumnDesc {
                    layout: LAYOUT_ABSENT,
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
                },
            ];
            assert_eq!(s2.append_batch(&d1, 100).unwrap(), APPEND_OK);
            let mut f1 = s2
                .prepare_stream_flush(0, &m2_str, -1, &[sym_desc_with_remap], opts, 2, None, false)
                .unwrap();
            assert_eq!(f1.info()[2], 100);
            assert_eq!(f1.info()[3], 0);
            let mut cd1 = [ColBufDesc::default(); 4];
            f1.fill_col_descs(&mut cd1);
            assert_eq!(cd1[0].col_top, 0);
            assert_eq!(cd1[1].col_top, 0);
            assert_eq!(unsafe { *(cd1[1].data_addr as *const i32) }, remap[0]);
            for c in 0..4 {
                f1.encode_column_chunk(0, c, c, None).unwrap();
            }
            f1.write_window(1, None).unwrap();
            f1.commit(false, None).unwrap();

            let d2 = [
                fixed_desc(ts_type, ts_chunk2.as_ptr() as *const u8, 150 * 8),
                fixed_desc(sym_type, syms_c2.as_ptr() as *const u8, 150 * 4),
                fixed_desc(int_type, ints_c2.as_ptr() as *const u8, 150 * 4),
                d1[3],
            ];
            assert_eq!(s2.append_batch(&d2, 150).unwrap(), APPEND_OK);
            let mut f2 = s2
                .prepare_stream_flush(0, &m2_str, -1, &[sym_desc_with_remap], opts, 2, None, false)
                .unwrap();
            assert_eq!(f2.info()[2], 150);
            assert_eq!(f2.info()[3], 100);
            let mut cd2 = [ColBufDesc::default(); 4];
            f2.fill_col_descs(&mut cd2);
            assert_eq!(cd2[0].col_top, 100);
            assert_eq!(cd2[1].col_top, 100);
            assert_eq!(unsafe { *(cd2[1].data_addr as *const i32) }, remap[1]);
            for c in 0..4 {
                f2.encode_column_chunk(0, c, c, None).unwrap();
            }
            f2.write_window(1, None).unwrap();
            let r2 = f2.commit(true, None).unwrap();
            assert_eq!(r2.row_count, 250);
        }

        // 3. Mode 3 Spilled Native multi-chunk: verify ColBufDesc aux stays 0-based on chunk 1+
        //    while on-disk .i file is cumulatively shifted!
        {
            let spill_dir = tmp.path().join("m3_native_spill");
            let out_dir = tmp.path().join("m3_native_out");
            std::fs::create_dir_all(&out_dir).unwrap();
            let (mut workers, fx) =
                build_spilled_workers(&alloc, &spill_dir, 16 * 1024 * 1024, 2, &[70_000]);
            let run_set =
                SpillRunSet::from_workers(&mut workers, Some(&fx.worker_sym_remaps), None).unwrap();
            drop(workers);
            let mut merger = SpilledNativePartitionMerger::open(
                &run_set,
                fx.part_ts_order[0],
                out_dir.clone(),
                None,
            )
            .unwrap();
            let mut chunk_num = 0usize;
            let mut expected_top = 0i64;
            while {
                let got = merger.next_chunk(None).unwrap();
                if got > 0 {
                    std::thread::scope(|s| {
                        let m_ref = &*merger;
                        for c in 0..fx.specs.len() {
                            s.spawn(move || {
                                m_ref.materialize_and_write_column(c, None).unwrap();
                            });
                        }
                    });
                    let mut descs_out = vec![ColBufDesc::default(); fx.specs.len()];
                    merger.fill_col_descs(&mut descs_out);
                    assert_eq!(descs_out[0].col_top, expected_top);
                    // STRING col (idx 6) aux[0] in RAM MUST remain 0 even on chunk 1!
                    let str_aux0 = unsafe { *(descs_out[6].aux_addr as *const i64) };
                    assert_eq!(
                        str_aux0, 0,
                        "chunk {chunk_num} RAM STRING aux[0] must stay 0"
                    );
                    expected_top += got as i64;
                    chunk_num += 1;
                    merger.commit_chunk().unwrap();
                    true
                } else {
                    false
                }
            } {}
            assert!(
                chunk_num >= 2,
                "expected >= 2 native chunks for 70_000 rows"
            );
            assert_eq!(merger.finish().unwrap(), 70_000);
        }

        assert_eq!(
            state.rss_mem_used(),
            0,
            "zero-Rayon kernels must leak 0 bytes"
        );
    }

    struct SpillTestFixture {
        specs: Vec<ColSpec>,
        sym_vals_bytes: Vec<u8>,
        sym_offsets: Vec<u64>,
        worker_sym_remaps: Vec<Vec<Option<AcVec<i32>>>>,
        part_ts_order: Vec<i64>,
    }

    /// Builds `num_workers` spilled `DirectParquetSink` instances fed with identical deterministic
    /// out-of-order multi-run data across `part_row_counts` partitions, covering TIMESTAMP,
    /// remapped SYMBOL (with NULLs), INT (with NULLs), LONG (with NULLs), DOUBLE (with NaN),
    /// VARCHAR (NULL / empty / inline / out-of-line UTF-8), STRING (NULL / empty / UTF-16), and
    /// BINARY (NULL / empty / variable bytes).
    fn build_spilled_workers(
        alloc: &QdbAllocator,
        spill_dir: &Path,
        spill_threshold_bytes: usize,
        num_workers: usize,
        part_row_counts: &[usize],
    ) -> (Vec<DirectParquetSink>, SpillTestFixture) {
        build_spilled_workers_with_ram_budget(
            alloc,
            spill_dir,
            spill_threshold_bytes,
            None,
            num_workers,
            part_row_counts,
        )
    }

    fn build_spilled_workers_with_ram_budget(
        alloc: &QdbAllocator,
        spill_dir: &Path,
        spill_threshold_bytes: usize,
        ram_budget_bytes: Option<usize>,
        num_workers: usize,
        part_row_counts: &[usize],
    ) -> (Vec<DirectParquetSink>, SpillTestFixture) {
        let ts_type = make_ts_micro_type();
        let sym_type = ColumnType::new(ColumnTypeTag::Symbol, 0);
        let int_type = ColumnType::new(ColumnTypeTag::Int, 0);
        let long_type = ColumnType::new(ColumnTypeTag::Long, 0);
        let dbl_type = ColumnType::new(ColumnTypeTag::Double, 0);
        let vc_type = ColumnType::new(ColumnTypeTag::Varchar, 0);
        let str_type = ColumnType::new(ColumnTypeTag::String, 0);
        let bin_type = ColumnType::new(ColumnTypeTag::Binary, 0);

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
                name: "ival".into(),
                col_id: 2,
                col_type: int_type,
                parquet_encoding_config: 0,
                is_bloom_filter: false,
                is_designated_timestamp: false,
                fixed_size: 4,
            },
            ColSpec {
                name: "lval".into(),
                col_id: 3,
                col_type: long_type,
                parquet_encoding_config: 0,
                is_bloom_filter: false,
                is_designated_timestamp: false,
                fixed_size: 8,
            },
            ColSpec {
                name: "dval".into(),
                col_id: 4,
                col_type: dbl_type,
                parquet_encoding_config: 0,
                is_bloom_filter: false,
                is_designated_timestamp: false,
                fixed_size: 8,
            },
            ColSpec {
                name: "vc".into(),
                col_id: 5,
                col_type: vc_type,
                parquet_encoding_config: 0,
                is_bloom_filter: false,
                is_designated_timestamp: false,
                fixed_size: 0,
            },
            ColSpec {
                name: "sval".into(),
                col_id: 6,
                col_type: str_type,
                parquet_encoding_config: 0,
                is_bloom_filter: false,
                is_designated_timestamp: false,
                fixed_size: 0,
            },
            ColSpec {
                name: "bval".into(),
                col_id: 7,
                col_type: bin_type,
                parquet_encoding_config: 0,
                is_bloom_filter: false,
                is_designated_timestamp: false,
                fixed_size: 0,
            },
        ];

        // Global symbol table with 12 distinct values; each worker maps local keys 0..4 to a
        // distinct permuted slice so per-worker symbol remapping is thoroughly exercised.
        let mut sym_vals_bytes = Vec::<u8>::new();
        let mut sym_offsets = Vec::<u64>::new();
        for g in 0..(num_workers * 4) {
            sym_offsets.push(sym_vals_bytes.len() as u64);
            let s = format!("sym_{g:02}");
            let utf16: Vec<u16> = s.encode_utf16().collect();
            sym_vals_bytes.extend_from_slice(&(utf16.len() as i32).to_le_bytes());
            for ch in utf16 {
                sym_vals_bytes.extend_from_slice(&ch.to_le_bytes());
            }
        }

        let mut worker_sym_remaps: Vec<Vec<Option<AcVec<i32>>>> = Vec::with_capacity(num_workers);
        let mut workers: Vec<DirectParquetSink> = Vec::with_capacity(num_workers);
        let base_day = 19_723i64 * DAY_MICROS as i64;
        let part_ts_order: Vec<i64> = (0..part_row_counts.len())
            .map(|p| base_day + (p as i64) * (DAY_MICROS as i64))
            .collect();

        let shared_ram_budget = ram_budget_bytes.map(|b| Arc::new(AtomicUsize::new(b)));
        for w in 0..num_workers {
            let mut sink = DirectParquetSink::new(
                alloc.clone(),
                "spill_par_test".into(),
                specs.clone(),
                0,
                PARTITION_BY_DAY,
                false,
                TS_SCALE_IDENTITY,
                HashSet::new(),
            )
            .unwrap();
            sink.configure_spill_with_ram_budget(
                spill_dir.to_path_buf(),
                spill_threshold_bytes,
                shared_ram_budget.clone(),
                w as u32,
            );

            let mut remap = AcVec::new_in(alloc.clone());
            for k in 0..4i32 {
                // Reverse within each worker's block so remap is non-identity.
                remap.push((w as i32) * 4 + (3 - k)).unwrap();
            }
            let mut per_col: Vec<Option<AcVec<i32>>> = (0..specs.len()).map(|_| None).collect();
            per_col[1] = Some(remap);
            worker_sym_remaps.push(per_col);

            // Feed 2 interleaved runs per worker so every partition merges >= 2*num_workers runs.
            for run in 0..2usize {
                let mut ts_vals = Vec::new();
                let mut sym_vals = Vec::new();
                let mut i_vals = Vec::new();
                let mut l_vals = Vec::new();
                let mut d_vals = Vec::new();
                let mut vc_owned: Vec<Vec<u8>> = Vec::new();
                let mut vc_null_flags: Vec<bool> = Vec::new();
                let mut str_data = Vec::<u8>::new();
                let mut str_aux = vec![0i64];
                let mut bin_data = Vec::<u8>::new();
                let mut bin_aux = vec![0i64];

                for (p_idx, &p_rows) in part_row_counts.iter().enumerate() {
                    let part_ts = part_ts_order[p_idx];
                    // Partition rows split across workers and runs in reverse-scrambled order.
                    let start = (p_rows * (w * 2 + run)) / (num_workers * 2);
                    let end = (p_rows * (w * 2 + run + 1)) / (num_workers * 2);
                    for seq in (start..end).rev() {
                        // Deterministic interleaved timestamps with occasional ties across workers.
                        let t = part_ts + ((seq as i64) * 17 + ((seq % 5) as i64)) * 10;
                        ts_vals.push(t);
                        let local_sym = if seq % 9 == 0 {
                            -1i32
                        } else {
                            (seq % 4) as i32
                        };
                        sym_vals.push(local_sym);
                        i_vals.push(if seq % 11 == 0 {
                            nulls::INT
                        } else {
                            (p_idx as i32) * 100_000 + (seq as i32)
                        });
                        l_vals.push(if seq % 13 == 0 {
                            nulls::LONG
                        } else {
                            (w as i64) * 1_000_000 + (seq as i64) * 3
                        });
                        d_vals.push(if seq % 17 == 0 {
                            f64::NAN
                        } else {
                            100.0 + (seq as f64) * 0.25 + (p_idx as f64)
                        });

                        match seq % 4 {
                            0 => {
                                vc_null_flags.push(true);
                                vc_owned.push(Vec::new());
                            }
                            1 => {
                                vc_null_flags.push(false);
                                vc_owned.push(Vec::new());
                            }
                            2 => {
                                vc_null_flags.push(false);
                                vc_owned.push(format!("v{w}_{seq}").into_bytes());
                            }
                            _ => {
                                vc_null_flags.push(false);
                                vc_owned.push(
                                    format!("long_varchar_p{p_idx}_w{w}_r{run}_s{seq}_🦀")
                                        .into_bytes(),
                                );
                            }
                        }

                        match seq % 3 {
                            0 => str_data.extend_from_slice(&(-1i32).to_le_bytes()),
                            1 => str_data.extend_from_slice(&0i32.to_le_bytes()),
                            _ => {
                                let s = format!("str_p{p_idx}_{seq}_€");
                                let utf16: Vec<u16> = s.encode_utf16().collect();
                                str_data.extend_from_slice(&(utf16.len() as i32).to_le_bytes());
                                for ch in utf16 {
                                    str_data.extend_from_slice(&ch.to_le_bytes());
                                }
                            }
                        }
                        str_aux.push(str_data.len() as i64);

                        match seq % 4 {
                            0 => bin_data.extend_from_slice(&(-1i64).to_le_bytes()),
                            1 => bin_data.extend_from_slice(&0i64.to_le_bytes()),
                            2 => {
                                let b = [(p_idx & 0xFF) as u8, (seq & 0xFF) as u8, w as u8];
                                bin_data.extend_from_slice(&(b.len() as i64).to_le_bytes());
                                bin_data.extend_from_slice(&b);
                            }
                            _ => {
                                let b = [(seq % 251) as u8; 24];
                                bin_data.extend_from_slice(&(b.len() as i64).to_le_bytes());
                                bin_data.extend_from_slice(&b);
                            }
                        }
                        bin_aux.push(bin_data.len() as i64);
                    }
                }

                let n = ts_vals.len();
                if n == 0 {
                    continue;
                }
                let mut vc_slice_aux: Vec<[u8; 16]> = Vec::with_capacity(n);
                for (is_null, bytes) in vc_null_flags.iter().zip(vc_owned.iter()) {
                    let mut entry = [0u8; 16];
                    if *is_null {
                        entry[0] = HEADER_FLAG_NULL;
                    } else {
                        let flags = if bytes.is_ascii() {
                            HEADER_FLAG_ASCII as u32
                        } else {
                            0
                        };
                        let hdr = ((bytes.len() as u32) << HEADER_FLAGS_WIDTH) | flags;
                        entry[0..4].copy_from_slice(&hdr.to_le_bytes());
                        entry[8..16].copy_from_slice(&(bytes.as_ptr() as u64).to_le_bytes());
                    }
                    vc_slice_aux.push(entry);
                }

                let descs = [
                    fixed_desc(ts_type, ts_vals.as_ptr() as *const u8, n * 8),
                    fixed_desc(sym_type, sym_vals.as_ptr() as *const u8, n * 4),
                    fixed_desc(int_type, i_vals.as_ptr() as *const u8, n * 4),
                    fixed_desc(long_type, l_vals.as_ptr() as *const u8, n * 8),
                    fixed_desc(dbl_type, d_vals.as_ptr() as *const u8, n * 8),
                    ColumnDesc {
                        layout: LAYOUT_VARCHAR_SLICE,
                        col_type: vc_type.code(),
                        data_ptr: 0,
                        data_size: 0,
                        aux_ptr: vc_slice_aux.as_ptr() as u64,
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
                ];
                assert_eq!(sink.append_batch(&descs, n).unwrap(), APPEND_OK);
                sink.spill_all_buffered_partitions(None).unwrap();
            }
            workers.push(sink);
        }

        (
            workers,
            SpillTestFixture {
                specs,
                sym_vals_bytes,
                sym_offsets,
                worker_sym_remaps,
                part_ts_order,
            },
        )
    }

    fn compare_parquet_and_native_parallel_vs_serial(
        part_row_counts: &[usize],
        row_group_size: usize,
    ) {
        let state = TestAllocatorState::new();
        let alloc = state.allocator();
        let tmp = tempfile::tempdir().unwrap();
        let num_workers = 3usize;
        let num_parts = part_row_counts.len();

        let opts = DirectEncodeOptions {
            compression_codec: 7, // LZ4_RAW
            statistics_enabled: true,
            raw_array_encoding: false,
            row_group_size: Some(row_group_size),
            row_group_max_bytes: None,
            data_page_size: Some(64 * 1024),
            version: 1,
            bloom_filter_fpp: 0.01,
            min_compression_ratio: 0.0,
            seq_txn: 42,
        };

        // 1. Parquet spill: parallel (`spill_threshold = 16 MiB` -> `is_tight_budget = false`)
        //    vs tight-budget/serial (`spill_threshold = 1 MiB` -> `is_tight_budget = true`).
        let run_parquet = |label: &str,
                           threshold: usize|
         -> (Vec<PartitionEncodeResult>, Vec<PathBuf>) {
            let spill_dir = tmp.path().join(format!("pq_spill_{label}"));
            let out_dir = tmp.path().join(format!("pq_out_{label}"));
            std::fs::create_dir_all(&out_dir).unwrap();
            let (workers, fx) =
                build_spilled_workers(&alloc, &spill_dir, threshold, num_workers, part_row_counts);
            let mut dest_strs = Vec::with_capacity(num_parts);
            let mut part_dirs = Vec::with_capacity(num_parts);
            for p in 0..num_parts {
                let pdir = out_dir.join(format!("p{p}"));
                std::fs::create_dir_all(&pdir).unwrap();
                let pq_path = pdir.join("data.parquet");
                dest_strs.push(pq_path.to_string_lossy().into_owned());
                part_dirs.push(pdir);
            }
            let targets: Vec<PartitionEncodeTarget> = dest_strs
                .iter()
                .enumerate()
                .map(|(p, s)| PartitionEncodeTarget {
                    partition_idx: p as i32,
                    parquet_meta_fd: META_FD_CREATE_BESIDE_DATA,
                    dest_path_ptr: s.as_ptr() as u64,
                    dest_path_len: s.len() as i32,
                    _pad: 0,
                })
                .collect();
            let sym_desc = SymbolEncodeDesc {
                col_idx: 1,
                not_null_hint: 0,
                values_ptr: fx.sym_vals_bytes.as_ptr() as u64,
                values_size: fx.sym_vals_bytes.len() as u64,
                offsets_ptr: fx.sym_offsets.as_ptr() as u64,
                symbol_count: fx.sym_offsets.len() as u64,
                remap_ptr: 0,
                remap_len: 0,
            };
            let results = DirectParquetSink::encode_merged_spilled_parquet(
                workers,
                &fx.worker_sym_remaps,
                &fx.part_ts_order,
                &targets,
                &[sym_desc],
                opts,
                None,
            )
            .unwrap();
            (results, part_dirs)
        };

        let (res_par, dirs_par) = run_parquet("par", 16 * 1024 * 1024);
        let (res_ser, dirs_ser) = run_parquet("ser", 1024 * 1024);
        assert_eq!(res_par.len(), num_parts);
        assert_eq!(res_ser.len(), num_parts);
        for p in 0..num_parts {
            assert_eq!(res_par[p].partition_ts, res_ser[p].partition_ts);
            assert_eq!(res_par[p].row_count, part_row_counts[p] as i64);
            assert_eq!(res_par[p].row_count, res_ser[p].row_count);
            assert_eq!(res_par[p].min_ts, res_ser[p].min_ts);
            assert_eq!(res_par[p].max_ts, res_ser[p].max_ts);
            assert_eq!(res_par[p].parquet_file_size, res_ser[p].parquet_file_size);
            let pq_par = std::fs::read(dirs_par[p].join("data.parquet")).unwrap();
            let pq_ser = std::fs::read(dirs_ser[p].join("data.parquet")).unwrap();
            assert_eq!(pq_par, pq_ser, "parquet data mismatch on partition {p}");
            let pm_par = std::fs::read(dirs_par[p].join("_pm")).unwrap();
            let pm_ser = std::fs::read(dirs_ser[p].join("_pm")).unwrap();
            assert_eq!(pm_par, pm_ser, "parquet _pm mismatch on partition {p}");
        }

        // 2. Native spill: parallel (`16 MiB`) vs tight-budget/serial (`1 MiB`).
        let run_native = |label: &str, threshold: usize| -> (Vec<ColSpec>, Vec<PathBuf>) {
            let spill_dir = tmp.path().join(format!("nat_spill_{label}"));
            let out_dir = tmp.path().join(format!("nat_out_{label}"));
            std::fs::create_dir_all(&out_dir).unwrap();
            let (workers, fx) =
                build_spilled_workers(&alloc, &spill_dir, threshold, num_workers, part_row_counts);
            let mut part_dirs = Vec::with_capacity(num_parts);
            for p in 0..num_parts {
                let pdir = out_dir.join(format!("p{p}"));
                std::fs::create_dir_all(&pdir).unwrap();
                part_dirs.push(pdir);
            }
            DirectParquetSink::write_merged_spilled_native(
                workers,
                &fx.worker_sym_remaps,
                &fx.part_ts_order,
                &part_dirs,
                None,
            )
            .unwrap();
            (fx.specs, part_dirs)
        };

        let (specs, nat_par_dirs) = run_native("par", 16 * 1024 * 1024);
        let (_, nat_ser_dirs) = run_native("ser", 1024 * 1024);
        for p in 0..num_parts {
            for spec in &specs {
                let d_name = format!("{}.d", spec.name);
                let d_par = std::fs::read(nat_par_dirs[p].join(&d_name)).unwrap();
                let d_ser = std::fs::read(nat_ser_dirs[p].join(&d_name)).unwrap();
                assert_eq!(d_par, d_ser, "native {d_name} mismatch on partition {p}");
                if matches!(
                    spec.col_type.tag(),
                    ColumnTypeTag::Varchar | ColumnTypeTag::String | ColumnTypeTag::Binary
                ) {
                    let i_name = format!("{}.i", spec.name);
                    let i_par = std::fs::read(nat_par_dirs[p].join(&i_name)).unwrap();
                    let i_ser = std::fs::read(nat_ser_dirs[p].join(&i_name)).unwrap();
                    assert_eq!(i_par, i_ser, "native {i_name} mismatch on partition {p}");
                }
            }
        }

        assert_eq!(
            state.rss_mem_used(),
            0,
            "parallel and serial spill paths must leak 0 bytes"
        );
    }

    #[test]
    fn test_spilled_skewed_multi_partition_parquet_and_native_parallel_matches_serial() {
        let num_parts = std::thread::available_parallelism()
            .map_or(4, |n| n.get())
            .clamp(4, 16)
            + 4;
        let mut part_row_counts = vec![120usize; num_parts];
        let heavy_idx = num_parts / 2;
        part_row_counts[heavy_idx] = 10_500;
        part_row_counts[num_parts - 1] = 2_400;
        compare_parquet_and_native_parallel_vs_serial(&part_row_counts, 4_096);
    }

    #[test]
    fn test_spilled_single_partition_parallel_columns_matches_serial_multi_chunk() {
        // Single partition (`num_parts == 1`) with > 65_536 rows so Native hits >= 2 streaming
        // chunks (exercising multi-chunk Varchar/String/Binary offset shifting).
        compare_parquet_and_native_parallel_vs_serial(&[66_500], 32_768);
    }

    #[test]
    fn test_spilled_parallel_parquet_and_native_cancellation_no_leak() {
        let state = TestAllocatorState::new();
        let alloc = state.allocator();
        let tmp = tempfile::tempdir().unwrap();
        let cancel = AtomicBool::new(true);

        // 1. Parquet spill cancellation (pre-spilled workers cancelled at Phase 2).
        {
            let spill_dir = tmp.path().join("cancel_pq_spill");
            let out_dir = tmp.path().join("cancel_pq_out");
            std::fs::create_dir_all(&out_dir).unwrap();
            let (mut workers, fx) =
                build_spilled_workers(&alloc, &spill_dir, 16 * 1024 * 1024, 2, &[500, 1_200]);
            let run_set =
                SpillRunSet::from_workers(&mut workers, Some(&fx.worker_sym_remaps), None).unwrap();
            drop(workers);

            let dest = out_dir.join("p0.parquet").to_string_lossy().into_owned();
            let sym_desc = SymbolEncodeDesc {
                col_idx: 1,
                not_null_hint: 0,
                values_ptr: fx.sym_vals_bytes.as_ptr() as u64,
                values_size: fx.sym_vals_bytes.len() as u64,
                offsets_ptr: fx.sym_offsets.as_ptr() as u64,
                symbol_count: fx.sym_offsets.len() as u64,
                remap_ptr: 0,
                remap_len: 0,
            };
            let opts = DirectEncodeOptions {
                compression_codec: 7,
                statistics_enabled: true,
                raw_array_encoding: false,
                row_group_size: Some(4_096),
                row_group_max_bytes: None,
                data_page_size: None,
                version: 1,
                bloom_filter_fpp: 0.01,
                min_compression_ratio: 0.0,
                seq_txn: 0,
            };
            let err = run_spilled_parquet_partition_serial(
                &run_set,
                fx.part_ts_order[0],
                &dest,
                META_FD_CREATE_BESIDE_DATA,
                &[sym_desc],
                opts,
                Some(&cancel),
            )
            .unwrap_err();
            assert!(
                err.to_string().contains("cancelled"),
                "expected cancellation error, got: {err}"
            );
        }

        // 2. Native spill cancellation.
        {
            let spill_dir = tmp.path().join("cancel_nat_spill");
            let out_dir = tmp.path().join("cancel_nat_out");
            std::fs::create_dir_all(&out_dir).unwrap();
            let (workers, fx) =
                build_spilled_workers(&alloc, &spill_dir, 16 * 1024 * 1024, 2, &[500, 1_200]);
            let part_dirs: Vec<PathBuf> = (0..2)
                .map(|p| {
                    let d = out_dir.join(format!("p{p}"));
                    std::fs::create_dir_all(&d).unwrap();
                    d
                })
                .collect();
            let err = DirectParquetSink::write_merged_spilled_native(
                workers,
                &fx.worker_sym_remaps,
                &fx.part_ts_order,
                &part_dirs,
                Some(&cancel),
            )
            .unwrap_err();
            assert!(
                err.to_string().contains("cancelled"),
                "expected cancellation error, got: {err}"
            );
        }

        assert_eq!(state.rss_mem_used(), 0, "cancelled spill must leak 0 bytes");
    }

    #[test]
    fn test_direct_sink_auto_compression_encode_stream_and_spilled() {
        use parquet2::compression::Compression as Pq2Compression;

        let state = TestAllocatorState::new();
        let alloc = state.allocator();
        let tmp = tempfile::tempdir().unwrap();

        let ts_type = ColumnType::new(ColumnTypeTag::Timestamp, 0);
        let dbl_type = ColumnType::new(ColumnTypeTag::Double, 0);
        let vc_type = ColumnType::new(ColumnTypeTag::Varchar, 0);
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
                name: "smooth_dbl".into(),
                col_id: 1,
                col_type: dbl_type,
                parquet_encoding_config: 0,
                is_bloom_filter: false,
                is_designated_timestamp: false,
                fixed_size: 8,
            },
            ColSpec {
                name: "wide_vc".into(),
                col_id: 2,
                col_type: vc_type,
                parquet_encoding_config: 0,
                is_bloom_filter: false,
                is_designated_timestamp: false,
                fixed_size: 0,
            },
            ColSpec {
                name: "small_vc".into(),
                col_id: 3,
                col_type: vc_type,
                parquet_encoding_config: 0,
                is_bloom_filter: false,
                is_designated_timestamp: false,
                fixed_size: 0,
            },
        ];

        let n = 1_000usize;
        let base_ts = 19_723i64 * DAY_MICROS as i64;
        let ts_vals: Vec<i64> = (0..n).map(|i| base_ts + i as i64 * 1_000).collect();
        let dbl_vals: Vec<f64> = (0..n).map(|i| 1000.0 + i as f64 * 0.00125).collect();
        let wide_owned: Vec<String> = (0..n)
            .map(|i| {
                format!(
                    "https://direct-sink.example.com/ingest/2026/event_{i:06}?region=eu&batch=1"
                )
            })
            .collect();
        let small_owned: Vec<String> = (0..n).map(|i| format!("k{i:04}")).collect();

        let make_slice_aux = |strs: &[String]| -> Vec<[u8; 16]> {
            strs.iter()
                .map(|s| {
                    let b = s.as_bytes();
                    let mut entry = [0u8; 16];
                    let header: u32 = ((b.len() as u32) << 4) | (HEADER_FLAG_ASCII as u32);
                    entry[0..4].copy_from_slice(&header.to_le_bytes());
                    entry[8..16].copy_from_slice(&(b.as_ptr() as u64).to_le_bytes());
                    entry
                })
                .collect()
        };
        let wide_aux = make_slice_aux(&wide_owned);
        let small_aux = make_slice_aux(&small_owned);
        let make_vc_desc = |aux: &[[u8; 16]]| ColumnDesc {
            layout: LAYOUT_VARCHAR_SLICE,
            col_type: vc_type.code(),
            data_ptr: 0,
            data_size: 0,
            aux_ptr: aux.as_ptr() as u64,
            aux_size: (aux.len() * 16) as u64,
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
            fixed_desc(ts_type, ts_vals.as_ptr() as *const u8, n * 8),
            fixed_desc(dbl_type, dbl_vals.as_ptr() as *const u8, n * 8),
            make_vc_desc(&wide_aux),
            make_vc_desc(&small_aux),
        ];

        let opts_auto = DirectEncodeOptions {
            compression_codec: 8, // WRITER_COMPRESSION_AUTO (default ZSTD level 1)
            statistics_enabled: true,
            raw_array_encoding: false,
            row_group_size: Some(100_000),
            row_group_max_bytes: None,
            data_page_size: None,
            version: 1,
            bloom_filter_fpp: 0.01,
            min_compression_ratio: 1.2,
            seq_txn: 0,
        };

        // 1. Standard PartitionEncodeSession path with AUTO and BSS enabled.
        {
            let mut sink = DirectParquetSink::new(
                alloc.clone(),
                "auto_direct".into(),
                specs.clone(),
                0,
                PARTITION_BY_DAY,
                false,
                TS_SCALE_IDENTITY,
                HashSet::new(),
            )
            .unwrap();
            assert_eq!(sink.append_batch(&descs, n).unwrap(), APPEND_OK);
            let out_path = tmp.path().join("auto_normal.parquet");
            let out_str = out_path.to_string_lossy().into_owned();
            let mut session = sink
                .open_encode_session(0, &out_str, -1, &[], opts_auto, 1, true)
                .unwrap();
            for rg_idx in 0..session.rg_count() {
                for col_idx in 0..specs.len() {
                    session
                        .encode_column_chunk(rg_idx, col_idx, col_idx, None)
                        .unwrap();
                }
                session.write_encoded_window(1, None).unwrap();
            }
            let res = session.finish(None).unwrap();
            assert_eq!(res.row_count, n as i64);

            let bytes = std::fs::read(&out_path).unwrap();
            let meta = parquet2::read::read_metadata(&mut std::io::Cursor::new(&bytes)).unwrap();
            let cols = meta.row_groups[0].columns();
            assert_eq!(cols[0].compression(), Pq2Compression::Lz4Raw); // ts
            assert_eq!(cols[1].compression(), Pq2Compression::Lz4Raw); // smooth_dbl
            assert_eq!(cols[2].compression(), Pq2Compression::Zstd); // wide_vc (>= 32 KiB)
            assert_eq!(cols[3].compression(), Pq2Compression::Lz4Raw); // small_vc (< 32 KiB)
            let dbl_encs = &cols[1].column_chunk().meta_data.as_ref().unwrap().encodings;
            assert!(
                dbl_encs.contains(&parquet2::encoding::Encoding::ByteStreamSplit.into()),
                "smooth_dbl must use BYTE_STREAM_SPLIT in direct_sink under AUTO when enabled"
            );
        }

        // 1b. Same smooth_dbl with byte_stream_split_enabled=false must stay rollback-safe (no BSS).
        {
            let mut sink = DirectParquetSink::new(
                alloc.clone(),
                "auto_direct_no_bss".into(),
                specs.clone(),
                0,
                PARTITION_BY_DAY,
                false,
                TS_SCALE_IDENTITY,
                HashSet::new(),
            )
            .unwrap();
            assert_eq!(sink.append_batch(&descs, n).unwrap(), APPEND_OK);
            let out_path = tmp.path().join("auto_no_bss.parquet");
            let out_str = out_path.to_string_lossy().into_owned();
            let mut session = sink
                .open_encode_session(0, &out_str, -1, &[], opts_auto, 1, false)
                .unwrap();
            for rg_idx in 0..session.rg_count() {
                for col_idx in 0..specs.len() {
                    session
                        .encode_column_chunk(rg_idx, col_idx, col_idx, None)
                        .unwrap();
                }
                session.write_encoded_window(1, None).unwrap();
            }
            let res = session.finish(None).unwrap();
            assert_eq!(res.row_count, n as i64);

            let bytes = std::fs::read(&out_path).unwrap();
            let meta = parquet2::read::read_metadata(&mut std::io::Cursor::new(&bytes)).unwrap();
            let cols = meta.row_groups[0].columns();
            let dbl_encs = &cols[1].column_chunk().meta_data.as_ref().unwrap().encodings;
            assert!(
                !dbl_encs.contains(&parquet2::encoding::Encoding::ByteStreamSplit.into()),
                "smooth_dbl must NOT use BYTE_STREAM_SPLIT when byte_stream_split_enabled=false"
            );
        }

        // 2. Streaming prepare_stream_flush path with AUTO(3).
        {
            let mut sink = DirectParquetSink::new(
                alloc.clone(),
                "auto_stream".into(),
                specs.clone(),
                0,
                PARTITION_BY_DAY,
                false,
                TS_SCALE_IDENTITY,
                HashSet::new(),
            )
            .unwrap();
            assert_eq!(sink.append_batch(&descs, n).unwrap(), APPEND_OK);
            let out_path = tmp.path().join("auto_stream.parquet");
            let out_str = out_path.to_string_lossy().into_owned();
            let mut opts_auto3 = opts_auto;
            opts_auto3.compression_codec = (3i64 << 32) | 8;
            let mut ctx = sink
                .prepare_stream_flush(0, &out_str, -1, &[], opts_auto3, 1, None, false)
                .unwrap();
            for rg_idx in 0..ctx.info()[0] as usize {
                for col_idx in 0..specs.len() {
                    ctx.encode_column_chunk(rg_idx, col_idx, col_idx, None)
                        .unwrap();
                }
                ctx.write_window(1, None).unwrap();
            }
            let res = ctx.commit(true, None).unwrap();
            assert_eq!(res.row_count, n as i64);

            let bytes = std::fs::read(&out_path).unwrap();
            let meta = parquet2::read::read_metadata(&mut std::io::Cursor::new(&bytes)).unwrap();
            let cols = meta.row_groups[0].columns();
            assert_eq!(cols[0].compression(), Pq2Compression::Lz4Raw);
            assert_eq!(cols[1].compression(), Pq2Compression::Lz4Raw);
            assert_eq!(cols[2].compression(), Pq2Compression::Zstd);
            assert_eq!(cols[3].compression(), Pq2Compression::Lz4Raw);
        }

        // 3. Spilled multi-worker merge path with AUTO.
        {
            let spill_dir = tmp.path().join("auto_spill");
            let out_dir = tmp.path().join("auto_spill_out");
            std::fs::create_dir_all(&out_dir).unwrap();
            let (workers, fx) =
                build_spilled_workers(&alloc, &spill_dir, 16 * 1024 * 1024, 2, &[2_000, 2_000]);

            let dest_strs: Vec<String> = (0..fx.part_ts_order.len())
                .map(|p| {
                    out_dir
                        .join(format!("spilled_{p}.parquet"))
                        .to_string_lossy()
                        .into_owned()
                })
                .collect();
            let targets: Vec<PartitionEncodeTarget> = dest_strs
                .iter()
                .enumerate()
                .map(|(p, s)| PartitionEncodeTarget {
                    partition_idx: p as i32,
                    parquet_meta_fd: -1,
                    dest_path_ptr: s.as_ptr() as u64,
                    dest_path_len: s.len() as i32,
                    _pad: 0,
                })
                .collect();
            let sym_desc = SymbolEncodeDesc {
                col_idx: 1,
                not_null_hint: 0,
                values_ptr: fx.sym_vals_bytes.as_ptr() as u64,
                values_size: fx.sym_vals_bytes.len() as u64,
                offsets_ptr: fx.sym_offsets.as_ptr() as u64,
                symbol_count: fx.sym_offsets.len() as u64,
                remap_ptr: 0,
                remap_len: 0,
            };
            let results = DirectParquetSink::encode_merged_spilled_parquet(
                workers,
                &fx.worker_sym_remaps,
                &fx.part_ts_order,
                &targets,
                &[sym_desc],
                opts_auto,
                None,
            )
            .unwrap();
            assert!(!results.is_empty());
            for (r, p_str) in results.iter().zip(dest_strs.iter()) {
                assert!(r.row_count > 0);
                let bytes = std::fs::read(p_str).unwrap();
                let meta =
                    parquet2::read::read_metadata(&mut std::io::Cursor::new(&bytes)).unwrap();
                let cols = meta.row_groups[0].columns();
                // Fixed-width + SYMBOL columns stay LZ4_RAW (or Uncompressed if high-entropy).
                assert_ne!(cols[0].compression(), Pq2Compression::Zstd);
                assert_ne!(cols[1].compression(), Pq2Compression::Zstd);
                assert_ne!(cols[2].compression(), Pq2Compression::Zstd);
                assert_ne!(cols[3].compression(), Pq2Compression::Zstd);
                assert_ne!(cols[4].compression(), Pq2Compression::Zstd);
            }
        }

        assert_eq!(
            state.rss_mem_used(),
            0,
            "AUTO direct sink tests must leak 0 bytes"
        );
    }

    #[test]
    fn test_review_fixes_stream_lifecycle_symbol_bounds_schema_and_worker_id() {
        let state = TestAllocatorState::new();
        let allocator = state.allocator();
        let tmp = tempfile::tempdir().unwrap();
        let day0_micro = test_days_from_civil(2024, 1, 1) * DAY_MICROS as i64;

        let make_specs = || {
            vec![
                ColSpec {
                    name: "ts".into(),
                    col_id: 0,
                    col_type: make_ts_micro_type(),
                    parquet_encoding_config: 0,
                    is_bloom_filter: false,
                    is_designated_timestamp: true,
                    fixed_size: 8,
                },
                ColSpec {
                    name: "sym".into(),
                    col_id: 1,
                    col_type: ColumnType::new(ColumnTypeTag::Symbol, 0),
                    parquet_encoding_config: 0,
                    is_bloom_filter: false,
                    is_designated_timestamp: false,
                    fixed_size: 4,
                },
                ColSpec {
                    name: "b".into(),
                    col_id: 2,
                    col_type: ColumnType::new(ColumnTypeTag::Byte, 0),
                    parquet_encoding_config: 0,
                    is_bloom_filter: false,
                    is_designated_timestamp: false,
                    fixed_size: 1,
                },
            ]
        };

        let opts = DirectEncodeOptions {
            compression_codec: 7,
            statistics_enabled: true,
            raw_array_encoding: false,
            row_group_size: Some(2),
            row_group_max_bytes: None,
            data_page_size: None,
            version: 1,
            bloom_filter_fpp: 0.01,
            min_compression_ratio: 0.0,
            seq_txn: 1,
        };

        // 1) Finding #1 + #5: StreamFlushContext drop at rgs_written==0 restores writer;
        //    partial write + early commit or drop poisons stream state so corrupt _pm cannot be emitted.
        {
            let mut sink = DirectParquetSink::new(
                allocator.clone(),
                "stream_guard".into(),
                make_specs(),
                0,
                PARTITION_BY_DAY,
                false,
                TS_SCALE_IDENTITY,
                HashSet::new(),
            )
            .unwrap();
            let ts: Vec<i64> = (0..4).map(|i| day0_micro + i * 10).collect();
            let syms: Vec<i32> = vec![0, 0, 0, 0];
            let bytes: Vec<u8> = vec![1, 2, 3, 4];
            let descs = [
                fixed_desc(make_ts_micro_type(), ts.as_ptr() as *const u8, ts.len() * 8),
                fixed_desc(
                    ColumnType::new(ColumnTypeTag::Symbol, 0),
                    syms.as_ptr() as *const u8,
                    syms.len() * 4,
                ),
                fixed_desc(
                    ColumnType::new(ColumnTypeTag::Byte, 0),
                    bytes.as_ptr(),
                    bytes.len(),
                ),
            ];
            assert_eq!(sink.append_batch(&descs, 4).unwrap(), APPEND_OK);

            // Finding #2: non-SYMBOL column remap & symbol desc must error cleanly!
            assert!(sink.remap_symbol_column(0, 2, &[0], None).is_err());
            assert!(sink.remap_symbol_column(0, 0, &[0], None).is_err());
            let mut sym_vals = Vec::new();
            sym_vals.extend_from_slice(&1i32.to_le_bytes());
            sym_vals.extend_from_slice(&(b'a' as u16).to_le_bytes());
            let sym_offs = [0u64];
            let bad_sd = [SymbolEncodeDesc {
                col_idx: 2, // Byte column!
                not_null_hint: 0,
                values_ptr: sym_vals.as_ptr() as u64,
                values_size: sym_vals.len() as u64,
                offsets_ptr: sym_offs.as_ptr() as u64,
                symbol_count: 1,
                remap_ptr: 0,
                remap_len: 0,
            }];
            assert!(validate_symbol_descs(&sink.specs, &bad_sd).is_err());

            let mut short_buf = AcVec::new_in(allocator.clone());
            short_buf.extend_from_slice(&[0u8; 3]).unwrap();
            assert!(remap_fixed_i32_in_place(&mut short_buf, 1, &[0]).is_err());

            let ok_sd = [SymbolEncodeDesc {
                col_idx: 1,
                not_null_hint: 0,
                values_ptr: sym_vals.as_ptr() as u64,
                values_size: sym_vals.len() as u64,
                offsets_ptr: sym_offs.as_ptr() as u64,
                symbol_count: 1,
                remap_ptr: 0,
                remap_len: 0,
            }];
            let pq_path = tmp.path().join("stream_guard.parquet");

            // Case A: prepare + drop with rgs_written == 0 -> writer restored cleanly!
            {
                let ctx = sink
                    .prepare_stream_flush(
                        0,
                        pq_path.to_str().unwrap(),
                        META_FD_CREATE_BESIDE_DATA,
                        &ok_sd,
                        opts,
                        1,
                        None,
                        false,
                    )
                    .unwrap();
                assert_eq!(ctx.info()[0], 2); // 4 rows / rg_size=2 => 2 RGs
                drop(ctx);
            }
            assert!(sink.partitions[0].get_mut().stream_writer.is_some());
            assert!(!sink.partitions[0].get_mut().is_stream_corrupted);

            // Case B: write only 1 of 2 RGs, attempt over-write and early commit -> must fail and poison!
            {
                let mut ctx = sink
                    .prepare_stream_flush(
                        0,
                        pq_path.to_str().unwrap(),
                        META_FD_CREATE_BESIDE_DATA,
                        &ok_sd,
                        opts,
                        1,
                        None,
                        false,
                    )
                    .unwrap();
                for c in 0..3 {
                    ctx.encode_column_chunk(0, c, c, None).unwrap();
                }
                ctx.write_window(1, None).unwrap();
                // Cannot write 2 more RGs when only 1 remains (window_rgs == 1 anyway, check commit early).
                let early = ctx.commit(true, None);
                assert!(early.is_err(), "early commit after 1/2 RGs must fail");
            }
            assert!(sink.partitions[0].get_mut().is_stream_corrupted);
            assert!(
                sink.prepare_stream_flush(
                    0,
                    pq_path.to_str().unwrap(),
                    META_FD_CREATE_BESIDE_DATA,
                    &ok_sd,
                    opts,
                    1,
                    None,
                    false,
                )
                .is_err(),
                "subsequent stream flush on corrupted partition must fail"
            );
            assert!(
                sink.abort_streaming_to_readable_parquet().is_err(),
                "abort_streaming must fail rather than write corrupt _pm after partial chunk write"
            );
        }

        // 2) Finding #3: Mismatched worker schemas rejected in PartitionMergePlan & SpillRunSet.
        {
            let mut w0 = DirectParquetSink::new(
                allocator.clone(),
                "t".into(),
                make_specs(),
                0,
                PARTITION_BY_DAY,
                false,
                TS_SCALE_IDENTITY,
                HashSet::new(),
            )
            .unwrap();
            let mut bad_specs = make_specs();
            bad_specs[2].col_type = ColumnType::new(ColumnTypeTag::Int, 0);
            bad_specs[2].fixed_size = 4;
            let mut w1 = DirectParquetSink::new(
                allocator.clone(),
                "t".into(),
                bad_specs,
                0,
                PARTITION_BY_DAY,
                false,
                TS_SCALE_IDENTITY,
                HashSet::new(),
            )
            .unwrap();
            let mut refs = [&mut w0, &mut w1];
            assert!(PartitionMergePlan::from_sink_slices(&mut refs, Vec::new()).is_err());
            assert!(SpillRunSet::from_sink_slices(&mut refs, None, None).is_err());
        }

        // 3) Finding #4 + #7 + #9: SpillRunSet worker_id normalization when both sinks have
        //    spill_worker_id == 0, plus open_encode_session-after-spill & premature merger finish!
        {
            let build_two_worker_run_set = |tag: &str| -> SpillRunSet {
                let dir0 = tmp.path().join(format!("{tag}_sp0"));
                let dir1 = tmp.path().join(format!("{tag}_sp1"));
                std::fs::create_dir_all(&dir0).unwrap();
                std::fs::create_dir_all(&dir1).unwrap();

                let mut w0 = DirectParquetSink::new(
                    allocator.clone(),
                    "sp".into(),
                    make_specs(),
                    0,
                    PARTITION_BY_DAY,
                    false,
                    TS_SCALE_IDENTITY,
                    HashSet::new(),
                )
                .unwrap();
                let mut w1 = DirectParquetSink::new(
                    allocator.clone(),
                    "sp".into(),
                    make_specs(),
                    0,
                    PARTITION_BY_DAY,
                    false,
                    TS_SCALE_IDENTITY,
                    HashSet::new(),
                )
                .unwrap();
                // Deliberately configure BOTH sinks with identical worker_id == 0!
                w0.configure_spill_with_ram_budget(dir0, 1, None, 0);
                w1.configure_spill_with_ram_budget(dir1, 1, None, 0);

                let ts0 = [day0_micro + 10, day0_micro + 30];
                let sym0 = [0i32, 0i32];
                let b0 = [1u8, 2u8];
                let d0 = [
                    fixed_desc(make_ts_micro_type(), ts0.as_ptr() as *const u8, 16),
                    fixed_desc(
                        ColumnType::new(ColumnTypeTag::Symbol, 0),
                        sym0.as_ptr() as *const u8,
                        8,
                    ),
                    fixed_desc(ColumnType::new(ColumnTypeTag::Byte, 0), b0.as_ptr(), 2),
                ];
                assert_eq!(w0.append_batch(&d0, 2).unwrap(), APPEND_OK);
                w0.spill_all_buffered_partitions(None).unwrap();

                if tag == "full" {
                    // Finding #7: open_encode_session on spilled sink must error cleanly!
                    let dummy_pq = tmp.path().join("should_fail.parquet");
                    assert!(w0
                        .open_encode_session(
                            0,
                            dummy_pq.to_str().unwrap(),
                            META_FD_CREATE_BESIDE_DATA,
                            &[],
                            opts,
                            1,
                            false,
                        )
                        .is_err());
                }

                let ts1 = [day0_micro + 20, day0_micro + 40];
                let sym1 = [0i32, 0i32];
                let b1 = [3u8, 4u8];
                let d1 = [
                    fixed_desc(make_ts_micro_type(), ts1.as_ptr() as *const u8, 16),
                    fixed_desc(
                        ColumnType::new(ColumnTypeTag::Symbol, 0),
                        sym1.as_ptr() as *const u8,
                        8,
                    ),
                    fixed_desc(ColumnType::new(ColumnTypeTag::Byte, 0), b1.as_ptr(), 2),
                ];
                assert_eq!(w1.append_batch(&d1, 2).unwrap(), APPEND_OK);
                w1.spill_all_buffered_partitions(None).unwrap();

                // Worker 0 maps local 0 -> global 1; Worker 1 maps local 0 -> global 0.
                let mut r0 = AcVec::new_in(allocator.clone());
                r0.push(1i32).unwrap();
                let mut r1 = AcVec::new_in(allocator.clone());
                r1.push(0i32).unwrap();
                let remaps = vec![vec![None, Some(r0), None], vec![None, Some(r1), None]];

                let mut refs = [&mut w0, &mut w1];
                SpillRunSet::from_sink_slices(&mut refs, Some(&remaps), None).unwrap()
            };

            let mut sym_vals = Vec::new();
            let mut sym_offs = Vec::new();
            for s in ["w1_sym", "w0_sym"] {
                sym_offs.push(sym_vals.len() as u64);
                let u16s: Vec<u16> = s.encode_utf16().collect();
                sym_vals.extend_from_slice(&(u16s.len() as i32).to_le_bytes());
                for ch in u16s {
                    sym_vals.extend_from_slice(&ch.to_le_bytes());
                }
            }
            let sym_descs = [SymbolEncodeDesc {
                col_idx: 1,
                not_null_hint: 0,
                values_ptr: sym_vals.as_ptr() as u64,
                values_size: sym_vals.len() as u64,
                offsets_ptr: sym_offs.as_ptr() as u64,
                symbol_count: 2,
                remap_ptr: 0,
                remap_len: 0,
            }];

            // Finding #9: premature finish before reading rows must return Err!
            {
                let prem_pq_rs = build_two_worker_run_set("prem_pq");
                let part_ts = prem_pq_rs.partition_summaries()[0].0;
                let prem_pq = tmp.path().join("premature.parquet");
                let m = SpilledParquetPartitionMerger::open(
                    &prem_pq_rs,
                    part_ts,
                    prem_pq.to_str().unwrap(),
                    META_FD_CREATE_BESIDE_DATA,
                    &sym_descs,
                    opts,
                    None,
                )
                .unwrap();
                // Double-opening the same partition on the same SpillRunSet must fail with InvalidLayout!
                assert!(SpilledParquetPartitionMerger::open(
                    &prem_pq_rs,
                    part_ts,
                    prem_pq.to_str().unwrap(),
                    META_FD_CREATE_BESIDE_DATA,
                    &sym_descs,
                    opts,
                    None,
                )
                .is_err());
                assert!(m.finish(None).is_err());

                let prem_nat_rs = build_two_worker_run_set("prem_nat");
                let prem_nat = tmp.path().join("prem_nat");
                std::fs::create_dir_all(&prem_nat).unwrap();
                let nm = SpilledNativePartitionMerger::open(&prem_nat_rs, part_ts, prem_nat, None)
                    .unwrap();
                assert!(nm.finish().is_err());
            }

            let run_set = build_two_worker_run_set("full");
            assert_eq!(run_set.partition_count(), 1);
            let part_ts = run_set.partition_summaries()[0].0;

            // Full merge verifies worker 0 (ts 10, 30) got global 1 and worker 1 (ts 20, 40) got global 0!
            let out_pq = tmp.path().join("aligned.parquet");
            let mut m = SpilledParquetPartitionMerger::open(
                &run_set,
                part_ts,
                out_pq.to_str().unwrap(),
                META_FD_CREATE_BESIDE_DATA,
                &sym_descs,
                DirectEncodeOptions { row_group_size: Some(16), ..opts },
                None,
            )
            .unwrap();
            let got = m.next_chunk(None).unwrap();
            assert_eq!(got, 4);
            for c in 0..3 {
                m.materialize_column(c, None).unwrap();
            }
            let rgs = m.prepare_chunk_encode().unwrap();
            let mut col_descs = [ColBufDesc::default(); 3];
            m.fill_col_descs(&mut col_descs);
            let sym_slice =
                unsafe { slice::from_raw_parts(col_descs[1].data_addr as *const i32, 4) };
            assert_eq!(
                sym_slice,
                &[1, 0, 1, 0],
                "worker_id normalization must align worker 0->1 and worker 1->0 even when spill_worker_id collided"
            );
            for rg in 0..rgs {
                for c in 0..3 {
                    m.encode_column(rg, c, rg * 3 + c, None).unwrap();
                }
            }
            m.write_chunk(None).unwrap();
            assert_eq!(m.next_chunk(None).unwrap(), 0);
            let res = m.finish(None).unwrap();
            assert_eq!(res.row_count, 4);
        }

        assert_eq!(
            state.rss_mem_used(),
            0,
            "review fix regression tests must leak 0 bytes"
        );
    }

    #[test]
    fn test_spilled_mergers_consume_once_rss_drop_double_claim_and_cancel_zero_leak() {
        let state = TestAllocatorState::new();
        let alloc = state.allocator();
        let tmp = tempfile::tempdir().unwrap();

        let opts = DirectEncodeOptions {
            compression_codec: 7,
            statistics_enabled: true,
            raw_array_encoding: false,
            row_group_size: Some(8_192),
            row_group_max_bytes: None,
            data_page_size: None,
            version: 1,
            bloom_filter_fpp: 0.01,
            min_compression_ratio: 0.0,
            seq_txn: 1,
        };

        // 1. RAM-first SpilledParquetPartitionMerger: verify raw_bytes exposed, double-claim
        //    rejected, RAM spill blocks freed monotonically in prepare_chunk_encode, and 0 leak.
        {
            let spill_dir = tmp.path().join("consume_pq_spill");
            let out_dir = tmp.path().join("consume_pq_out");
            std::fs::create_dir_all(&out_dir).unwrap();
            let (mut workers, fx) = build_spilled_workers_with_ram_budget(
                &alloc,
                &spill_dir,
                256 * 1024,
                Some(128 * 1024 * 1024),
                2,
                &[40_000],
            );
            let run_set =
                SpillRunSet::from_workers(&mut workers, Some(&fx.worker_sym_remaps), None).unwrap();
            drop(workers);

            assert_eq!(run_set.partition_count(), 1);
            assert!(
                run_set.partition_raw_bytes()[0] > 0,
                "SpillRunSet must expose non-zero partition_raw_bytes"
            );
            let total_ram_blocks: usize = run_set.handles.iter().map(|h| h.ram_block_count()).sum();
            assert!(
                total_ram_blocks >= 4,
                "expected multi-block RAM spill, got {total_ram_blocks}"
            );

            let sym_desc = [SymbolEncodeDesc {
                col_idx: 1,
                not_null_hint: 0,
                values_ptr: fx.sym_vals_bytes.as_ptr() as u64,
                values_size: fx.sym_vals_bytes.len() as u64,
                offsets_ptr: fx.sym_offsets.as_ptr() as u64,
                symbol_count: fx.sym_offsets.len() as u64,
                remap_ptr: 0,
                remap_len: 0,
            }];
            let dest = out_dir.join("p0.parquet").to_string_lossy().into_owned();
            let mut merger = SpilledParquetPartitionMerger::open(
                &run_set,
                fx.part_ts_order[0],
                &dest,
                META_FD_CREATE_BESIDE_DATA,
                &sym_desc,
                opts,
                None,
            )
            .unwrap();

            // Second open on same partition must fail cleanly with InvalidLayout.
            assert!(SpilledParquetPartitionMerger::open(
                &run_set,
                fx.part_ts_order[0],
                &dest,
                META_FD_CREATE_BESIDE_DATA,
                &sym_desc,
                opts,
                None,
            )
            .is_err());

            let num_cols = fx.specs.len();
            let mut chunks = 0usize;
            let mut prev_live: usize = run_set
                .handles
                .iter()
                .map(|h| h.live_ram_block_count())
                .sum();
            assert!(prev_live < total_ram_blocks);
            let mut saw_mid_merge_drop = false;
            let mut reallocs_after_warmup = 0usize;
            let mut reallocs_mark = 0usize;

            while merger.next_chunk(None).unwrap() > 0 {
                for c in 0..num_cols {
                    merger.materialize_column(c, None).unwrap();
                }
                let rss_before_prep = state.rss_mem_used();
                let rgs = merger.prepare_chunk_encode().unwrap();
                assert!(merger.active_slices.is_empty());
                let cur_live: usize = run_set
                    .handles
                    .iter()
                    .map(|h| h.live_ram_block_count())
                    .sum();
                assert!(cur_live <= prev_live);
                if cur_live < prev_live {
                    // Finished RAM blocks dropped before Parquet page encoding starts!
                    assert!(
                        state.rss_mem_used() <= rss_before_prep + 128 * 1024,
                        "prepare_chunk_encode should not bloat RSS before encode"
                    );
                    prev_live = cur_live;
                    saw_mid_merge_drop = true;
                }
                for rg in 0..rgs {
                    for c in 0..num_cols {
                        merger
                            .encode_column(rg, c, rg * num_cols + c, None)
                            .unwrap();
                    }
                }
                merger.write_chunk(None).unwrap();
                chunks += 1;
                if chunks == 1 {
                    reallocs_mark = state.realloc_count();
                } else {
                    reallocs_after_warmup = state.realloc_count() - reallocs_mark;
                }
            }
            assert!(chunks >= 4, "expected >= 4 Parquet chunks, got {chunks}");
            assert!(
                saw_mid_merge_drop,
                "expected monotonic RAM block drop across multi-chunk Parquet merge"
            );
            let res = merger.finish(None).unwrap();
            assert_eq!(res.row_count, 40_000);
            for h in run_set.handles.iter() {
                assert_eq!(h.live_ram_block_count(), 0);
            }
            // Retained chunk_part buffers should keep chunk-2+ reallocs bounded!
            assert!(
                reallocs_after_warmup < 200,
                "expected low Stage-2 Parquet chunk reallocs, got {reallocs_after_warmup}"
            );
        }

        // 2. RAM-first SpilledNativePartitionMerger: verify live RAM blocks drop to 0 in
        //    commit_chunk AND mid-merge cancel leaks 0 bytes.
        {
            let spill_dir = tmp.path().join("consume_nat_spill");
            let out_dir = tmp.path().join("consume_nat_out");
            std::fs::create_dir_all(&out_dir).unwrap();
            let (mut workers, fx) = build_spilled_workers_with_ram_budget(
                &alloc,
                &spill_dir,
                256 * 1024,
                Some(128 * 1024 * 1024),
                2,
                &[70_000],
            );
            let run_set =
                SpillRunSet::from_workers(&mut workers, Some(&fx.worker_sym_remaps), None).unwrap();
            drop(workers);

            let mut merger = SpilledNativePartitionMerger::open(
                &run_set,
                fx.part_ts_order[0],
                out_dir.clone(),
                None,
            )
            .unwrap();
            assert!(SpilledNativePartitionMerger::open(
                &run_set,
                fx.part_ts_order[0],
                out_dir,
                None
            )
            .is_err());

            let num_cols = fx.specs.len();
            let mut chunks = 0usize;
            while merger.next_chunk(None).unwrap() > 0 {
                for c in 0..num_cols {
                    merger.materialize_and_write_column(c, None).unwrap();
                }
                merger.commit_chunk().unwrap();
                assert!(merger.active_slices.is_empty());
                chunks += 1;
            }
            assert!(chunks >= 2);
            assert_eq!(merger.finish().unwrap(), 70_000);
            for h in run_set.handles.iter() {
                assert_eq!(h.live_ram_block_count(), 0);
            }
        }

        // 3. Mid-merge cancellation on consuming SpilledParquetPartitionMerger leaks 0 bytes.
        {
            let spill_dir = tmp.path().join("consume_cancel_spill");
            let out_dir = tmp.path().join("consume_cancel_out");
            std::fs::create_dir_all(&out_dir).unwrap();
            let (mut workers, fx) = build_spilled_workers_with_ram_budget(
                &alloc,
                &spill_dir,
                256 * 1024,
                Some(128 * 1024 * 1024),
                2,
                &[25_000],
            );
            let run_set =
                SpillRunSet::from_workers(&mut workers, Some(&fx.worker_sym_remaps), None).unwrap();
            drop(workers);
            let sym_desc = [SymbolEncodeDesc {
                col_idx: 1,
                not_null_hint: 0,
                values_ptr: fx.sym_vals_bytes.as_ptr() as u64,
                values_size: fx.sym_vals_bytes.len() as u64,
                offsets_ptr: fx.sym_offsets.as_ptr() as u64,
                symbol_count: fx.sym_offsets.len() as u64,
                remap_ptr: 0,
                remap_len: 0,
            }];
            let dest = out_dir
                .join("cancel.parquet")
                .to_string_lossy()
                .into_owned();
            let mut merger = SpilledParquetPartitionMerger::open(
                &run_set,
                fx.part_ts_order[0],
                &dest,
                META_FD_CREATE_BESIDE_DATA,
                &sym_desc,
                opts,
                None,
            )
            .unwrap();
            assert!(merger.next_chunk(None).unwrap() > 0);
            let cancel = AtomicBool::new(true);
            assert!(merger.materialize_column(1, Some(&cancel)).is_err());
        }

        assert_eq!(
            state.rss_mem_used(),
            0,
            "consume-once spilled merger tests must leak 0 bytes"
        );
    }

    #[test]
    fn test_direct_sink_spill_retention_realloc_regression_and_idle_partition_eviction() {
        let state = TestAllocatorState::new();
        let alloc = state.allocator();
        let tmp = tempfile::tempdir().unwrap();
        let day0_micro = test_days_from_civil(2024, 1, 1) * DAY_MICROS as i64;

        let make_specs = || {
            vec![
                ColSpec {
                    name: "ts".into(),
                    col_id: 0,
                    col_type: make_ts_micro_type(),
                    parquet_encoding_config: 0,
                    is_bloom_filter: false,
                    is_designated_timestamp: true,
                    fixed_size: 8,
                },
                ColSpec {
                    name: "val".into(),
                    col_id: 1,
                    col_type: ColumnType::new(ColumnTypeTag::Long, 0),
                    parquet_encoding_config: 0,
                    is_bloom_filter: false,
                    is_designated_timestamp: false,
                    fixed_size: 8,
                },
                ColSpec {
                    name: "vc".into(),
                    col_id: 2,
                    col_type: ColumnType::new(ColumnTypeTag::Varchar, 0),
                    parquet_encoding_config: 0,
                    is_bloom_filter: false,
                    is_designated_timestamp: false,
                    fixed_size: 0,
                },
                ColSpec {
                    name: "st".into(),
                    col_id: 3,
                    col_type: ColumnType::new(ColumnTypeTag::String, 0),
                    parquet_encoding_config: 0,
                    is_bloom_filter: false,
                    is_designated_timestamp: false,
                    fixed_size: 0,
                },
            ]
        };

        // Build one reusable unsorted batch of 4_096 rows (~550 KiB/batch) using
        // LAYOUT_VARCHAR_SLICE (matching COPY CSV!) and LAYOUT_STRING (non-identity via reversed step
        // or indexed gather) so pre-sum vec_reserve & ColBuffer retention are thoroughly exercised.
        let batch_rows = 4_096usize;
        let ts_base: Vec<i64> = (0..batch_rows as i64)
            .map(|i| day0_micro + ((batch_rows as i64 - 1 - i) * 100))
            .collect();
        let vals: Vec<i64> = (0..batch_rows as i64).map(|i| i * 7).collect();

        // LAYOUT_VARCHAR_SLICE aux entries (16 bytes each: header u32, pad u32, ptr u64)
        let mut vc_backing = Vec::new();
        let mut vc_ranges = Vec::with_capacity(batch_rows);
        for i in 0..batch_rows {
            let start = vc_backing.len();
            let s = format!("varchar_slice_row_{i:06}_payload_longer_than_nine_bytes");
            vc_backing.extend_from_slice(s.as_bytes());
            vc_ranges.push((start, s.len()));
        }
        let mut vc_slice_aux = Vec::with_capacity(batch_rows * 16);
        let vc_base_ptr = vc_backing.as_ptr() as u64;
        for (start, len) in vc_ranges {
            let hdr = ((len as u32) << HEADER_FLAGS_WIDTH) | (HEADER_FLAG_ASCII as u32);
            vc_slice_aux.extend_from_slice(&hdr.to_le_bytes());
            vc_slice_aux.extend_from_slice(&0u32.to_le_bytes());
            vc_slice_aux.extend_from_slice(&(vc_base_ptr + start as u64).to_le_bytes());
        }

        // LAYOUT_STRING buffers
        let mut str_aux = Vec::with_capacity(batch_rows + 1);
        let mut str_data = Vec::new();
        str_aux.push(0i64);
        for i in 0..batch_rows {
            let s = format!("string_row_{i:05}_utf16_test");
            let u16s: Vec<u16> = s.encode_utf16().collect();
            str_data.extend_from_slice(&(u16s.len() as i32).to_le_bytes());
            for ch in u16s {
                str_data.extend_from_slice(&ch.to_le_bytes());
            }
            str_aux.push(str_data.len() as i64);
        }

        let make_descs = |ts_slice: &[i64]| -> [ColumnDesc; 4] {
            [
                fixed_desc(
                    make_ts_micro_type(),
                    ts_slice.as_ptr() as *const u8,
                    ts_slice.len() * 8,
                ),
                fixed_desc(
                    ColumnType::new(ColumnTypeTag::Long, 0),
                    vals.as_ptr() as *const u8,
                    vals.len() * 8,
                ),
                ColumnDesc {
                    layout: LAYOUT_VARCHAR_SLICE,
                    col_type: ColumnType::new(ColumnTypeTag::Varchar, 0).code(),
                    data_ptr: 0,
                    data_size: 0,
                    aux_ptr: vc_slice_aux.as_ptr() as u64,
                    aux_size: vc_slice_aux.len() as u64,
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
                    col_type: ColumnType::new(ColumnTypeTag::String, 0).code(),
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
            ]
        };

        // Part A: 20 maybe_spill cycles on 1 hot partition with threshold = 4 MiB (retention ON).
        // Verify steady-state reallocs after warm-up are drastically lower than without retention!
        {
            let spill_dir = tmp.path().join("ret_realloc");
            std::fs::create_dir_all(&spill_dir).unwrap();
            let mut sink = DirectParquetSink::new(
                alloc.clone(),
                "ret_realloc".into(),
                make_specs(),
                0,
                PARTITION_BY_DAY,
                false,
                TS_SCALE_IDENTITY,
                HashSet::new(),
            )
            .unwrap();
            let threshold = 4 * 1024 * 1024;
            sink.configure_spill_with_ram_budget(spill_dir, threshold, None, 0);

            let descs = make_descs(&ts_base);
            let mut spill_count = 0usize;
            let mut reallocs_after_warmup = 0usize;
            while spill_count < 20 {
                assert_eq!(sink.append_batch(&descs, batch_rows).unwrap(), APPEND_OK);
                if sink.maybe_spill(None).unwrap() {
                    spill_count += 1;
                    if spill_count == 2 {
                        reallocs_after_warmup = state.realloc_count();
                    }
                }
            }
            let steady_reallocs = state.realloc_count() - reallocs_after_warmup;
            // With retention + pre-summed reserve + reusable sort/spill scratch, 18 full spills
            // (144+ batches) should do far fewer than 400 reallocs (compared to thousands before).
            assert!(
                steady_reallocs < 400,
                "expected bounded steady-state reallocs across 18 maybe_spill cycles, got {steady_reallocs}"
            );

            // Public spill_all_buffered_partitions + clear_batch_scratch must release ALL retained memory!
            sink.spill_all_buffered_partitions(None).unwrap();
            sink.clear_batch_scratch();
            assert_eq!(sink.retained_idle_cap_bytes, 0);
            assert_eq!(
                state.rss_mem_used(),
                0,
                "release_buffers=true spill + clear_batch_scratch must release all tracked RSS"
            );
        }

        // Part B: 100 time-ordered partitions with threshold = 4 MiB (disk-backed).
        // Cold partitions MUST be evicted before idle retained capacity accumulates across 100 days!
        {
            let spill_dir = tmp.path().join("cold_evict");
            std::fs::create_dir_all(&spill_dir).unwrap();
            let mut sink = DirectParquetSink::new(
                alloc.clone(),
                "cold_evict".into(),
                make_specs(),
                0,
                PARTITION_BY_DAY,
                false,
                TS_SCALE_IDENTITY,
                HashSet::new(),
            )
            .unwrap();
            let threshold = 4 * 1024 * 1024;
            sink.configure_spill_with_ram_budget(spill_dir, threshold, None, 0);

            let mut peak_rss = 0usize;
            for day in 0..100i64 {
                let day_offset = day * DAY_MICROS as i64;
                let day_ts: Vec<i64> = ts_base.iter().map(|&t| t + day_offset).collect();
                let descs = make_descs(&day_ts);
                // Append 2 batches (~1.1 MiB) per day -> 100 days = ~110 MiB total across 100 partitions.
                for _ in 0..2 {
                    assert_eq!(sink.append_batch(&descs, batch_rows).unwrap(), APPEND_OK);
                    sink.maybe_spill(None).unwrap();
                    peak_rss = peak_rss.max(state.rss_mem_used());
                }
            }
            assert!(
                peak_rss < 5 * threshold,
                "100 time-ordered partitions must evict cold retained buffers (peak_rss={peak_rss}, threshold={threshold})"
            );
            sink.spill_all_buffered_partitions(None).unwrap();
            sink.clear_batch_scratch();
            assert_eq!(sink.retained_idle_cap_bytes, 0);
            assert_eq!(state.rss_mem_used(), 0);
        }

        assert_eq!(
            state.rss_mem_used(),
            0,
            "spill retention & idle eviction tests must leak 0 bytes"
        );
    }

    #[test]
    fn test_direct_sink_maybe_spill_retention_oom_falls_back_to_release() {
        let state = TestAllocatorState::new();
        let alloc = state.allocator();
        let tmp = tempfile::tempdir().unwrap();
        let spill_dir = tmp.path().join("ret_oom_fallback");
        std::fs::create_dir_all(&spill_dir).unwrap();
        let day0_micro = test_days_from_civil(2024, 1, 1) * DAY_MICROS as i64;

        let specs = vec![
            ColSpec {
                name: "ts".into(),
                col_id: 0,
                col_type: make_ts_micro_type(),
                parquet_encoding_config: 0,
                is_bloom_filter: false,
                is_designated_timestamp: true,
                fixed_size: 8,
            },
            ColSpec {
                name: "s".into(),
                col_id: 1,
                col_type: ColumnType::new(ColumnTypeTag::String, 0),
                parquet_encoding_config: 0,
                is_bloom_filter: false,
                is_designated_timestamp: false,
                fixed_size: 0,
            },
        ];

        let mut sink = DirectParquetSink::new(
            alloc.clone(),
            "ret_oom".into(),
            specs,
            0,
            PARTITION_BY_DAY,
            false,
            TS_SCALE_IDENTITY,
            HashSet::new(),
        )
        .unwrap();
        // threshold = 4 MiB => col_retain_cap = (4 MiB / 16) = 256 KiB.
        // 40_000 rows => String aux is 40_001 * 8 = ~320 KiB > 256 KiB, forcing
        // clear_cols_for_reuse_capped to drop aux and re-allocate the 8-byte sentinel.
        let threshold = 4 * 1024 * 1024;
        sink.configure_spill_with_ram_budget(spill_dir, threshold, None, 0);

        let batch_rows = 40_000usize;
        let mut s_data = Vec::<u8>::with_capacity(batch_rows * 116);
        let mut s_aux = Vec::<i64>::with_capacity(batch_rows + 1);
        s_aux.push(0);
        // 56 UTF-16 chars (112 bytes + 4-byte length = 116 B/row) => 40k rows ~ 4.64 MiB > 4 MiB.
        let payload_utf16: Vec<u16> = "a".repeat(56).encode_utf16().collect();
        for _ in 0..batch_rows {
            s_data.extend_from_slice(&(payload_utf16.len() as i32).to_le_bytes());
            for &ch in &payload_utf16 {
                s_data.extend_from_slice(&ch.to_le_bytes());
            }
            s_aux.push(s_data.len() as i64);
        }

        let make_batch = |base_seq: i64| -> Vec<i64> {
            (0..batch_rows)
                .map(|i| day0_micro + (base_seq + i as i64) * 10)
                .collect()
        };

        // Spill #1: warm SpillWriter staging buffers so spill #2 performs 0 QdbAllocator
        // allocations during spill_run (timestamps are ascending => no sort allocation).
        let ts1 = make_batch(0);
        let descs1 = [
            fixed_desc(
                make_ts_micro_type(),
                ts1.as_ptr() as *const u8,
                ts1.len() * 8,
            ),
            ColumnDesc {
                layout: LAYOUT_STRING,
                col_type: ColumnType::new(ColumnTypeTag::String, 0).code(),
                data_ptr: s_data.as_ptr() as u64,
                data_size: s_data.len() as u64,
                aux_ptr: s_aux.as_ptr() as u64,
                aux_size: (s_aux.len() * 8) as u64,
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
        assert_eq!(sink.append_batch(&descs1, batch_rows).unwrap(), APPEND_OK);
        assert!(sink.maybe_spill(None).unwrap());

        // Append batch #2 with > 256 KiB String aux so clear_cols_for_reuse_capped must re-seed.
        let ts2 = make_batch(batch_rows as i64);
        let descs2 = [
            fixed_desc(
                make_ts_micro_type(),
                ts2.as_ptr() as *const u8,
                ts2.len() * 8,
            ),
            descs1[1],
        ];
        assert_eq!(sink.append_batch(&descs2, batch_rows).unwrap(), APPEND_OK);

        // Set RSS limit = 1 byte right before maybe_spill #2: spill_run uses already-warm
        // staging buffers and succeeds, then clear_cols_for_reuse_capped deterministically hits
        // OOM trying to re-seed String::aux sentinel and must fall back cleanly to releasing cols!
        state.set_mem_rss_limit(1);
        let spilled = sink.maybe_spill(None);
        state.set_mem_rss_limit(0);
        assert!(
            spilled.unwrap(),
            "maybe_spill must succeed by falling back to releasing cols on retention OOM"
        );
        assert!(
            crate::allocator::take_last_alloc_error().is_none(),
            "retention OOM fallback must clear thread-local alloc error"
        );
        assert_eq!(sink.retained_idle_cap_bytes, 0);
        let p0 = sink.partitions[0].get_mut();
        assert!(
            p0.cols.is_empty(),
            "partition cols must be released on retention OOM"
        );
        assert_eq!(p0.idle_retained_cap_bytes, 0);
        assert_eq!(p0.spilled_rows, 2 * batch_rows);

        // Subsequent append + final spill must re-initialize cols cleanly and preserve all rows.
        let ts3 = make_batch((2 * batch_rows) as i64);
        let descs3 = [
            fixed_desc(
                make_ts_micro_type(),
                ts3.as_ptr() as *const u8,
                ts3.len() * 8,
            ),
            descs1[1],
        ];
        assert_eq!(sink.append_batch(&descs3, batch_rows).unwrap(), APPEND_OK);
        sink.spill_all_buffered_partitions(None).unwrap();
        sink.clear_batch_scratch();
        assert_eq!(sink.total_rows(), 3 * batch_rows);
        assert_eq!(sink.retained_idle_cap_bytes, 0);
        drop(sink);
        assert_eq!(
            state.rss_mem_used(),
            0,
            "retention OOM fallback test must leak 0 bytes"
        );
    }

    #[test]
    fn append_batch_oom_on_later_column_rolls_back_all_columns_to_prev_rows() {
        let state = TestAllocatorState::new();
        let alloc = state.allocator();
        let specs = vec![
            ColSpec {
                col_id: 0,
                name: "ts".to_string(),
                col_type: make_ts_micro_type(),
                parquet_encoding_config: 0,
                is_bloom_filter: false,
                is_designated_timestamp: true,
                fixed_size: 8,
            },
            ColSpec {
                col_id: 1,
                name: "a".to_string(),
                col_type: ColumnType::new(ColumnTypeTag::Int, 0),
                parquet_encoding_config: 0,
                is_bloom_filter: false,
                is_designated_timestamp: false,
                fixed_size: 4,
            },
            ColSpec {
                col_id: 2,
                name: "s".to_string(),
                col_type: ColumnType::new(ColumnTypeTag::String, 0),
                parquet_encoding_config: 0,
                is_bloom_filter: false,
                is_designated_timestamp: false,
                fixed_size: 0,
            },
        ];
        let mut sink = DirectParquetSink::new(
            alloc.clone(),
            "t".to_string(),
            specs,
            0,
            PARTITION_BY_DAY,
            false,
            TS_SCALE_IDENTITY,
            HashSet::new(),
        )
        .unwrap();

        let make_string_bufs = |items: &[Option<&str>]| -> (Vec<u8>, Vec<i64>) {
            let mut data = Vec::new();
            let mut aux = vec![0i64];
            for item in items {
                match item {
                    None => data.extend_from_slice(&(-1i32).to_le_bytes()),
                    Some(s) => {
                        let units: Vec<u16> = s.encode_utf16().collect();
                        data.extend_from_slice(&(units.len() as i32).to_le_bytes());
                        for u in units {
                            data.extend_from_slice(&u.to_le_bytes());
                        }
                    }
                }
                aux.push(data.len() as i64);
            }
            (data, aux)
        };
        let make_string_desc = |data: &[u8], aux: &[i64]| ColumnDesc {
            layout: LAYOUT_STRING,
            col_type: ColumnType::new(ColumnTypeTag::String, 0).code(),
            data_ptr: data.as_ptr() as u64,
            data_size: data.len() as u64,
            aux_ptr: aux.as_ptr() as u64,
            aux_size: (aux.len() * 8) as u64,
            index_ptr: 0,
            identity_start: 0,
            identity_step: 1,
            errors_ptr: 0,
            error_count: 0,
            symbols_or_dict: 0,
            slice_pages: 0,
            slice_pages_count: 0,
        };

        // Batch 1 succeeds with 4 rows.
        let ts1 = [1_000i64, 2_000, 3_000, 4_000];
        let a1 = [10i32, 20, 30, 40];
        let (s1_data, s1_aux) = make_string_bufs(&[Some("aa"), Some("bb"), None, Some("dd")]);
        let descs1 = [
            fixed_desc(
                make_ts_micro_type(),
                ts1.as_ptr() as *const u8,
                ts1.len() * 8,
            ),
            fixed_desc(
                ColumnType::new(ColumnTypeTag::Int, 0),
                a1.as_ptr() as *const u8,
                a1.len() * 4,
            ),
            make_string_desc(&s1_data, &s1_aux),
        ];
        assert_eq!(sink.append_batch(&descs1, 4).unwrap(), APPEND_OK);

        // Batch 2 has tiny fixed cols + huge string col that hits OOM.
        let ts2 = [5_000i64, 6_000];
        let a2 = [50i32, 60];
        let big = "x".repeat(4096);
        let (s2_data, s2_aux) = make_string_bufs(&[Some(big.as_str()), Some(big.as_str())]);
        let descs2 = [
            fixed_desc(
                make_ts_micro_type(),
                ts2.as_ptr() as *const u8,
                ts2.len() * 8,
            ),
            fixed_desc(
                ColumnType::new(ColumnTypeTag::Int, 0),
                a2.as_ptr() as *const u8,
                a2.len() * 4,
            ),
            make_string_desc(&s2_data, &s2_aux),
        ];

        // Allow room for ts2 & a2, fail on the 16 KiB UTF-16 string payload.
        let used = state.rss_mem_used();
        state.set_mem_rss_limit(used + 512);
        let res = sink.append_batch(&descs2, 2);
        state.set_mem_rss_limit(0);
        assert!(res.is_err(), "expected OOM on string column");

        // All columns in partition 0 must be rolled back consistently to 4 rows.
        assert_eq!(sink.total_rows(), 4);
        let p0 = sink.partitions[0].get_mut();
        assert_eq!(p0.buffered_rows, 4);
        assert_eq!(p0.row_count, 4);
        match p0.cols[0].get_mut() {
            ColBuffer::Timestamps(v) => assert_eq!(v.len(), 4),
            _ => unreachable!(),
        }
        match p0.cols[1].get_mut() {
            ColBuffer::Fixed { data, elem_size, .. } => assert_eq!(data.len(), 4 * *elem_size),
            _ => unreachable!(),
        }
        match p0.cols[2].get_mut() {
            ColBuffer::String { aux, data } => {
                assert_eq!(aux.len(), 5);
                assert_eq!(data.len(), aux[4] as usize);
            }
            _ => unreachable!(),
        }

        drop(sink);
        assert_eq!(state.rss_mem_used(), 0);
    }
}
