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
use std::any::Any;
use std::collections::{BTreeMap, HashMap, HashSet};
use std::fs::{File, OpenOptions};
use std::io::Write;
use std::mem::ManuallyDrop;
use std::path::{Path, PathBuf};
use std::ptr;
use std::simd::cmp::{SimdOrd, SimdPartialOrd};
use std::simd::num::SimdInt;
use std::simd::{i64x8, u64x8, Select};
use std::slice;
use std::sync::atomic::{AtomicBool, AtomicUsize, Ordering};
use std::sync::{Arc, Condvar, Mutex};
use std::time::Duration;

use parquet2::metadata::{KeyValue, SortingColumn};
use qdb_core::col_type::{nulls, ColumnType, ColumnTypeTag};
use qdb_parquet_meta::SeqTxn;
use rayon::prelude::*;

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
    version_from_i32, writer_compression_from_i64, ChunkedWriter, ParquetWriter, WriterCompression,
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

type AsyncJobDone = Arc<(Mutex<Option<Result<Box<dyn Any + Send>, ()>>>, Condvar)>;

/// Handle for a background Rayon job polled from Java with zero Rust-to-Java JNI callbacks.
///
/// Cancellation is signalled strictly through a Java-owned native `AtomicBool` byte address that
/// Rust polls while Java checks its `SqlExecutionCircuitBreaker` between `poll()` calls.
pub struct AsyncJob {
    done: AsyncJobDone,
}

impl AsyncJob {
    pub(crate) fn start<T, F>(work: F) -> *mut Self
    where
        T: Send + 'static,
        F: FnOnce() -> T + Send + 'static,
    {
        let done: AsyncJobDone = Arc::new((Mutex::new(None), Condvar::new()));
        let done_worker = Arc::clone(&done);
        POOL.spawn(move || {
            let res = std::panic::catch_unwind(std::panic::AssertUnwindSafe(work))
                .map(|val| Box::new(val) as Box<dyn Any + Send>)
                .map_err(|_| ());
            let (lock, cvar) = &*done_worker;
            let mut guard = lock.lock().unwrap_or_else(|e| e.into_inner());
            *guard = Some(res);
            cvar.notify_one();
        });
        Box::into_raw(Box::new(Self { done }))
    }

    pub(crate) fn poll(&self, wait_ms: u64) -> bool {
        let (lock, cvar) = &*self.done;
        let guard = lock.lock().unwrap_or_else(|e| e.into_inner());
        if guard.is_some() {
            return true;
        }
        let (guard, _) = cvar
            .wait_timeout(guard, Duration::from_millis(wait_ms))
            .unwrap_or_else(|e| e.into_inner());
        guard.is_some()
    }

    /// Blocks until the worker finishes, frees the handle, and returns its typed output.
    ///
    /// # Safety
    /// `job_ptr` must be a live handle returned by [`Self::start`] with the matching `T`,
    /// and must never be used again after this call.
    pub(crate) unsafe fn finish<T: Send + 'static>(job_ptr: *mut Self) -> Result<T, ()> {
        let job = unsafe { Box::from_raw(job_ptr) };
        let (lock, cvar) = &*job.done;
        let mut guard = lock.lock().unwrap_or_else(|e| e.into_inner());
        while guard.is_none() {
            guard = cvar.wait(guard).unwrap_or_else(|e| e.into_inner());
        }
        let boxed = guard.take().unwrap()?;
        boxed.downcast::<T>().map(|b| *b).map_err(|_| ())
    }

    /// Blocks until the worker finishes and drops both handle and result.
    ///
    /// # Safety
    /// `job_ptr` must be a live handle returned by [`Self::start`] and never used again.
    pub(crate) unsafe fn abort(job_ptr: *mut Self) {
        if job_ptr.is_null() {
            return;
        }
        let job = unsafe { Box::from_raw(job_ptr) };
        let (lock, cvar) = &*job.done;
        let mut guard = lock.lock().unwrap_or_else(|e| e.into_inner());
        while guard.is_none() {
            guard = cvar.wait(guard).unwrap_or_else(|e| e.into_inner());
        }
        let _ = guard.take();
    }
}

/// Interprets a Java-owned native byte address (`0` = no breaker) as `&AtomicBool`.
///
/// # Safety
/// When non-zero, `addr` must point to a live byte initialized to `0` or `1` that stays valid
/// until the async job finishes.
#[inline]
pub(crate) unsafe fn cancel_flag_from_addr<'a>(addr: usize) -> Option<&'a AtomicBool> {
    if addr == 0 {
        None
    } else {
        Some(unsafe { &*(addr as *const AtomicBool) })
    }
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

    fn reset_for_reuse(&mut self, allocator: &QdbAllocator) -> ParquetResult<()> {
        match self {
            ColBuffer::Timestamps(data) => {
                *data = AcVec::new_in(allocator.clone());
            }
            ColBuffer::Fixed { data, .. } => {
                *data = AcVec::new_in(allocator.clone());
            }
            ColBuffer::Varchar { aux, data } => {
                *aux = AcVec::new_in(allocator.clone());
                *data = AcVec::new_in(allocator.clone());
            }
            ColBuffer::String { aux, data } | ColBuffer::Binary { aux, data } => {
                let mut new_aux = AcVec::new_in(allocator.clone());
                vec_push(&mut new_aux, 0i64)?;
                *aux = new_aux;
                *data = AcVec::new_in(allocator.clone());
            }
        }
        Ok(())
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

/// Thin `Write` wrapper around `File` that triggers non-blocking Linux background writeback
/// every `32 MiB` so multi-GB partition writes overlap disk flushing with CPU encoding.
struct SyncRangeWriter {
    file: File,
    #[cfg(target_os = "linux")]
    written_bytes: u64,
    #[cfg(target_os = "linux")]
    synced_bytes: u64,
}

impl SyncRangeWriter {
    #[inline]
    fn new(file: File) -> Self {
        Self {
            file,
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
        let n = self.file.write(buf)?;
        #[cfg(target_os = "linux")]
        {
            self.written_bytes = self.written_bytes.saturating_add(n as u64);
            if self.written_bytes.saturating_sub(self.synced_bytes) >= SYNC_FILE_RANGE_CHUNK_BYTES {
                let flush_end = self.written_bytes & !4095u64;
                let len = flush_end.saturating_sub(self.synced_bytes);
                if len > 0 {
                    advise_async_writeback(&self.file, self.synced_bytes, len);
                    self.synced_bytes = flush_end;
                }
            }
        }
        Ok(n)
    }

    #[inline]
    fn flush(&mut self) -> std::io::Result<()> {
        self.file.flush()?;
        #[cfg(target_os = "linux")]
        {
            if self.synced_bytes > 0 {
                let tail = self.written_bytes.saturating_sub(self.synced_bytes);
                if tail > 0 {
                    advise_async_writeback(&self.file, self.synced_bytes, tail);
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
    cols: Vec<ColBuffer>,
    stream_writer: Option<StreamedPartitionWriter>,
    is_finalized: bool,
    finalized_file_size: u64,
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
            flushed_rows: 0,
            spilled_rows: 0,
            buffered_rows: 0,
            min_ts: i64::MAX,
            max_ts: i64::MIN,
            last_ts: i64::MIN,
            flushed_max_ts: i64::MIN,
            is_sorted: true,
            cols,
            stream_writer: None,
            is_finalized: false,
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
                cols.push(ColBuffer::new(spec, allocator)?);
            }
            self.cols = cols;
        }
        Ok(())
    }

    fn buffered_bytes(&self) -> usize {
        self.cols.iter().map(ColBuffer::buffered_bytes).sum()
    }

    fn clear_cols_for_reuse(&mut self, allocator: &QdbAllocator) -> ParquetResult<()> {
        for col in &mut self.cols {
            col.reset_for_reuse(allocator)?;
        }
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
        match &self.cols[ts_col_idx] {
            ColBuffer::Timestamps(data) => data.as_slice(),
            _ => unreachable!("designated timestamp column must be ColBuffer::Timestamps"),
        }
    }

    fn sort_if_needed(&mut self, ts_col_idx: usize, allocator: &QdbAllocator) -> ParquetResult<()> {
        if self.buffered_rows <= 1 || self.is_sorted {
            return Ok(());
        }
        // Double-check with SIMD is_non_decreasing_i64 in case batches were in-order despite conservative flag.
        if is_non_decreasing_ts_simd(self.timestamp_slice(ts_col_idx)) {
            self.is_sorted = true;
            return Ok(());
        }
        let (sorted_ts, order) = sort_timestamps(self.timestamp_slice(ts_col_idx), allocator)?;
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
    partition_by: i32,
    is_nano_ts: bool,
    buckets: Option<Buckets>,
    max_valid_ts: i64,
    ts_scale_mode: i32,
    existing_partitions: HashSet<i64>,
    partition_map: HashMap<i64, usize>,
    partitions: Vec<PartitionBuffer>,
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
        let buckets = partition_buckets(partition_by, is_nano_ts);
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
        })
    }

    /// Configures bounded-memory LZ4 columnar run spilling (Mode 3) for unsorted loads
    /// that exceed `threshold_bytes`.
    pub fn configure_spill(&mut self, dir: PathBuf, threshold_bytes: usize, worker_id: u32) {
        self.configure_spill_with_ram_budget(dir, threshold_bytes, None, worker_id);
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

    /// Spills all currently buffered partitions to this sink's LZ4 sorted-run file if
    /// `total_buffered_bytes() >= spill_threshold_bytes`. Returns `Ok(true)` if a spill ran.
    pub fn maybe_spill(&mut self, cancel_flag: Option<&AtomicBool>) -> ParquetResult<bool> {
        if self.spill_dir.is_none() || self.spill_threshold_bytes == 0 || self.has_any_streamed {
            return Ok(false);
        }
        if self.total_buffered_bytes() < self.spill_threshold_bytes {
            return Ok(false);
        }
        self.spill_all_buffered_partitions(cancel_flag)?;
        Ok(true)
    }

    /// Sorts every partition with `buffered_rows > 0` in place, writes LZ4-compressed columnar
    /// blocks to this sink's single append-only spill file, and frees all buffered `AcVec`s
    /// immediately back to `QdbAllocator`.
    pub fn spill_all_buffered_partitions(
        &mut self,
        cancel_flag: Option<&AtomicBool>,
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
        let any_buffered = self.partitions.iter().any(|p| p.buffered_rows > 0);
        if !any_buffered {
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

        for part in &mut self.partitions {
            if part.buffered_rows == 0 {
                continue;
            }
            if let Some(flag) = cancel_flag {
                if flag.load(Ordering::Relaxed) {
                    return Err(fmt_err!(Unsupported, "direct sink spill cancelled"));
                }
            }
            // Compute ONLY the timestamp sort permutation (4 B/row) without duplicating
            // whole column buffers via `permute_col_buffer`, eliminating 2x RAM spikes.
            let sort_order: Option<AcVec<u32>> = if part.buffered_rows > 1 && !part.is_sorted {
                if is_non_decreasing_ts_simd(part.timestamp_slice(ts_col_idx)) {
                    part.is_sorted = true;
                    None
                } else {
                    let (sorted_ts, order) =
                        sort_timestamps(part.timestamp_slice(ts_col_idx), allocator)?;
                    drop(sorted_ts);
                    Some(order)
                }
            } else {
                None
            };
            {
                let mut col_slices: Vec<SpillColSlice<'_>> = Vec::with_capacity(specs_len);
                for col in &part.cols {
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
                    sort_order.as_deref(),
                    cancel_flag,
                )?;
            }
            // Mark spilled immediately so any later partition failure never loses this run.
            *has_spilled = true;
            part.spilled_rows += part.buffered_rows;
            part.buffered_rows = 0;
            part.is_sorted = true;
            part.last_ts = i64::MIN;
            // Release all column AcVec allocations immediately back to QdbAllocator.
            part.cols = Vec::new();
        }
        Ok(())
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
            .map(PartitionBuffer::buffered_bytes)
            .sum()
    }

    pub fn partition_count(&self) -> usize {
        self.partitions.len()
    }

    pub fn partition_summary(&self, idx: usize) -> Option<(i64, usize, i64, i64)> {
        self.partitions
            .get(idx)
            .map(|p| (p.partition_ts, p.row_count, p.min_ts, p.max_ts))
    }

    pub fn partition_stream_state(&self, idx: usize) -> Option<(usize, usize, usize, i64)> {
        let extra = if self.has_cross_partition_ooo {
            STREAM_FLAG_CROSS_PART_OOO
        } else {
            0
        };
        self.partitions.get(idx).map(|p| {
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
            let idx = self.last_part_idx;
            if self.partitions[idx].cols.is_empty() {
                self.partitions[idx].ensure_cols_initialized(&self.specs, &self.allocator)?;
            }
            return Ok(idx);
        }
        let idx = if let Some(&existing) = self.partition_map.get(&part_ts) {
            if self.partitions[existing].cols.is_empty() {
                self.partitions[existing].ensure_cols_initialized(&self.specs, &self.allocator)?;
            }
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
                    let existing = &self.partitions[existing_idx];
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
                    let existing = &self.partitions[existing_idx];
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
            let part = &mut self.partitions[pid];

            // Gather timestamps for this partition and track min/max/sorted.
            let mut p_min = i64::MAX;
            let mut p_max = i64::MIN;
            let mut p_sorted = true;
            let mut prev_t = if part.buffered_rows > 0 {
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
            part.buffered_rows += cnt;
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

    /// Streams currently buffered rows of `part_idx` into its Parquet `ChunkedWriter<File>` and
    /// immediately frees the buffered column memory back to `QdbAllocator`. When `finalize` is
    /// `true`, finishes the Parquet footer and writes `_pm` (marking the partition finalized).
    #[allow(clippy::too_many_arguments)]
    pub fn flush_partition_chunk(
        &mut self,
        part_idx: usize,
        dest_path: &str,
        parquet_meta_fd: i32,
        symbol_descs: &[SymbolEncodeDesc],
        opts: DirectEncodeOptions,
        finalize: bool,
        cancel_flag: Option<&AtomicBool>,
    ) -> ParquetResult<PartitionEncodeResult> {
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
        if self.partitions[part_idx].is_finalized {
            let part = &self.partitions[part_idx];
            return Ok(PartitionEncodeResult {
                partition_ts: part.partition_ts,
                row_count: part.row_count as i64,
                min_ts: part.min_ts,
                max_ts: part.max_ts,
                parquet_file_size: part.finalized_file_size as i64,
            });
        }
        if let Some(flag) = cancel_flag {
            if flag.load(Ordering::Relaxed) {
                return Err(fmt_err!(
                    Unsupported,
                    "direct parquet stream flush cancelled"
                ));
            }
        }

        if self.has_spilled {
            return Err(fmt_err!(
                InvalidLayout,
                "cannot stream chunked flush after unsorted spill mode has started"
            ));
        }

        let compression = writer_compression_from_i64(opts.compression_codec)
            .with_context(|_| "CompressionCodec".to_string())?;
        let version = version_from_i32(opts.version)?;
        let bloom_filter_cols = collect_bloom_filter_cols(&self.specs);
        let sym_by_col = validate_symbol_descs(&self.specs, symbol_descs)?;

        let part = &mut self.partitions[part_idx];
        let ts_col_idx = self.ts_col_idx;
        let allocator = &self.allocator;

        if part.buffered_rows > 0 {
            part.sort_if_needed(ts_col_idx, allocator)?;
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
            let remapped_syms = build_remapped_symbols(part, &sym_by_col, allocator)?;
            let partition = build_partition_view(
                &self.table_name,
                &self.specs,
                part,
                ts_col_idx,
                &sym_by_col,
                &remapped_syms,
                true,
            )?;

            if part.stream_writer.is_none() {
                let sw = open_streamed_partition_writer(
                    &partition,
                    dest_path,
                    parquet_meta_fd,
                    ts_col_idx,
                    compression,
                    version,
                    &bloom_filter_cols,
                    opts,
                    true,
                )?;
                part.stream_writer = Some(sw);
            }

            let sw = part.stream_writer.as_mut().unwrap();
            sw.chunked
                .write_chunk_cancellable(&partition, cancel_flag)?;
            part.flushed_max_ts = last_ts;
            part.flushed_rows += part.buffered_rows;
            part.buffered_rows = 0;
            part.is_sorted = true;
            part.last_ts = i64::MIN;
            self.has_any_streamed = true;

            if finalize {
                part.cols = Vec::new();
            } else {
                part.clear_cols_for_reuse(allocator)?;
            }
        }

        let mut file_size = part.finalized_file_size;
        if finalize {
            if let Some(sw) = part.stream_writer.take() {
                file_size = finish_streamed_writer(
                    sw,
                    &self.table_name,
                    &self.specs,
                    ts_col_idx,
                    part.row_count,
                    cancel_flag,
                )?;
                part.is_finalized = true;
                part.finalized_file_size = file_size;
                part.cols = Vec::new();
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

    /// Closes any open streaming `ChunkedWriter<File>` handles into valid, readable Parquet files
    /// (writing their footers and `_pm`) while keeping un-flushed `part.cols` intact in RAM so
    /// Java can drain both already-streamed files and remaining buffered rows into `WalWriter`.
    pub fn abort_streaming_to_readable_parquet(&mut self) -> ParquetResult<()> {
        let ts_col_idx = self.ts_col_idx;
        let table_name = &self.table_name;
        let specs = &self.specs;
        for part in &mut self.partitions {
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
        Ok(())
    }

    /// Sorts (when out-of-order) and encodes all buffered partitions in parallel to `data.parquet` + `_pm`.
    /// Preserves un-streamed `self.partitions` buffers and original local SYMBOL keys intact so callers
    /// can safely fall back to WAL draining if the atomic commit declines after encoding.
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

        if self.has_spilled {
            self.spill_all_buffered_partitions(cancel_flag)?;
            let mut handles = Vec::new();
            let mut by_part_ts: SpillRunsByPartition = BTreeMap::new();
            if let Some((handle, runs)) = self.finish_spill_writer()? {
                handles.push(handle);
                for run in runs {
                    by_part_ts.entry(run.group_key).or_default().push((0, run));
                }
            }
            let part_ts_order: Vec<i64> = self.partitions.iter().map(|p| p.partition_ts).collect();
            let is_tight_budget =
                self.spill_threshold_bytes > 0 && self.spill_threshold_bytes < 8 * 1024 * 1024;
            let results = encode_spilled_runs_parquet(
                &self.allocator,
                &self.table_name,
                &self.specs,
                self.ts_col_idx,
                &handles,
                by_part_ts,
                &part_ts_order,
                None,
                targets,
                symbol_descs,
                opts,
                is_tight_budget,
                cancel_flag,
            )?;
            for part in &mut self.partitions {
                part.is_finalized = true;
                part.flushed_rows = part.row_count;
                part.buffered_rows = 0;
                part.spilled_rows = 0;
                part.cols = Vec::new();
            }
            for (t_pos, t) in targets.iter().enumerate() {
                self.partitions[t.partition_idx as usize].finalized_file_size =
                    results[t_pos].parquet_file_size.max(0) as u64;
            }
            self.has_any_streamed = true;
            return Ok(results);
        }

        let compression = writer_compression_from_i64(opts.compression_codec)
            .with_context(|_| "CompressionCodec".to_string())?;
        let version = version_from_i32(opts.version)?;
        let bloom_filter_cols = collect_bloom_filter_cols(&self.specs);
        let sym_by_col = validate_symbol_descs(&self.specs, symbol_descs)?;

        // Validate all targets before touching any partitions or files.
        let num_parts = self.partitions.len();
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

        let ts_col_idx = self.ts_col_idx;
        let allocator = &self.allocator;

        // Step 1: Sort any out-of-order buffered chunks in place (lossless; local symbol keys stay intact).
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

        // Step 2: Encode / finish every partition in parallel.
        let num_threads = POOL.current_num_threads().max(1);
        let inner_parallel = num_parts < num_threads;
        let specs = &self.specs;
        let table_name = &self.table_name;

        let encode_one = |(part, target_opt): (
            &mut PartitionBuffer,
            Option<(usize, String, i32)>,
        )|
         -> ParquetResult<(usize, PartitionEncodeResult)> {
            let (out_pos, dest_path, meta_fd) = target_opt.unwrap();
            if let Some(flag) = cancel_flag {
                if flag.load(Ordering::Relaxed) {
                    return Err(fmt_err!(Unsupported, "direct parquet encode cancelled"));
                }
            }
            if part.is_finalized {
                return Ok((
                    out_pos,
                    PartitionEncodeResult {
                        partition_ts: part.partition_ts,
                        row_count: part.row_count as i64,
                        min_ts: part.min_ts,
                        max_ts: part.max_ts,
                        parquet_file_size: part.finalized_file_size as i64,
                    },
                ));
            }
            if part.stream_writer.is_some() {
                if part.buffered_rows > 0 {
                    let remapped_syms = build_remapped_symbols(part, &sym_by_col, allocator)?;
                    let partition = build_partition_view(
                        table_name,
                        specs,
                        part,
                        ts_col_idx,
                        &sym_by_col,
                        &remapped_syms,
                        true,
                    )?;
                    let sw = part.stream_writer.as_mut().unwrap();
                    sw.chunked
                        .write_chunk_cancellable(&partition, cancel_flag)?;
                    part.flushed_max_ts = *part.timestamp_slice(ts_col_idx).last().unwrap();
                    part.flushed_rows += part.buffered_rows;
                    part.buffered_rows = 0;
                }
                let sw = part.stream_writer.take().unwrap();
                let parquet_file_size = finish_streamed_writer(
                    sw,
                    table_name,
                    specs,
                    ts_col_idx,
                    part.row_count,
                    cancel_flag,
                )?;
                part.is_finalized = true;
                part.finalized_file_size = parquet_file_size;
                part.cols = Vec::new();
                return Ok((
                    out_pos,
                    PartitionEncodeResult {
                        partition_ts: part.partition_ts,
                        row_count: part.row_count as i64,
                        min_ts: part.min_ts,
                        max_ts: part.max_ts,
                        parquet_file_size: parquet_file_size as i64,
                    },
                ));
            }

            // Non-streamed partition: remap SYMBOL columns into temporary buffers so `part.cols[c]`
            // retains its original local symbol IDs in case fallback draining runs after encode.
            let remapped_syms = build_remapped_symbols(part, &sym_by_col, allocator)?;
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
                Path::new(&dest_path),
                meta_fd,
                compression,
                version,
                &bloom_filter_cols,
                opts,
                inner_parallel,
                cancel_flag,
            )?;

            Ok((
                out_pos,
                PartitionEncodeResult {
                    partition_ts: part.partition_ts,
                    row_count: part.row_count as i64,
                    min_ts: part.min_ts,
                    max_ts: part.max_ts,
                    parquet_file_size: parquet_file_size as i64,
                },
            ))
        };

        let paired: Vec<(usize, PartitionEncodeResult)> = if num_parts >= 2 {
            POOL.install(|| {
                self.partitions
                    .par_iter_mut()
                    .zip(target_for_part.into_par_iter())
                    .map(encode_one)
                    .collect::<ParquetResult<Vec<_>>>()
            })?
        } else {
            self.partitions
                .iter_mut()
                .zip(target_for_part)
                .map(encode_one)
                .collect::<ParquetResult<Vec<_>>>()?
        };

        let mut results = vec![PartitionEncodeResult::default(); num_parts];
        for (out_pos, res) in paired {
            results[out_pos] = res;
        }
        Ok(results)
    }

    /// Merges multiple per-worker `DirectParquetSink` instances (produced by parallel CSV chunks)
    /// into a single `DirectParquetSink` with partitions sorted ascending by `partition_ts`.
    ///
    /// For each worker `w` and column `c`, if `worker_sym_remaps[w][c]` is `Some(remap)`,
    /// every non-negative local symbol key is remapped to its final global key during copy
    /// (or in-place when only one worker contributed to a partition).
    pub(crate) fn merge_worker_sinks(
        mut workers: Vec<DirectParquetSink>,
        worker_sym_remaps: &[Vec<Option<AcVec<i32>>>],
        cancel_flag: Option<&AtomicBool>,
    ) -> ParquetResult<DirectParquetSink> {
        if workers.is_empty() {
            return Err(fmt_err!(InvalidLayout, "cannot merge zero worker sinks"));
        }
        if let Some(flag) = cancel_flag {
            if flag.load(Ordering::Relaxed) {
                return Err(fmt_err!(Unsupported, "worker sink merge cancelled"));
            }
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
            if let Some(flag) = cancel_flag {
                if flag.load(Ordering::Relaxed) {
                    return Err(fmt_err!(Unsupported, "worker sink merge cancelled"));
                }
            }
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
                if let Some(flag) = cancel_flag {
                    if flag.load(Ordering::Relaxed) {
                        return Err(fmt_err!(Unsupported, "worker sink merge cancelled"));
                    }
                }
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
                merged.buffered_rows += part.row_count;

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
            buckets: partition_buckets(partition_by, is_nano_ts),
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
            scratch_ts: AcVec::new_in(allocator.clone()),
            scratch_part_ts: AcVec::new_in(allocator.clone()),
            scratch_indices: AcVec::new_in(allocator.clone()),
            scratch_counts: AcVec::new_in(allocator.clone()),
            scratch_offsets: AcVec::new_in(allocator.clone()),
            scratch_cursors: AcVec::new_in(allocator.clone()),
            scratch_part_ids: AcVec::new_in(allocator),
        })
    }

    /// Sorts all buffered partitions in place (in parallel when >= 2 partitions)
    /// and drops per-batch scratch buffers so Java can stream the sorted native
    /// column buffers to `.attachable` files via `FilesFacade`.
    pub(crate) fn sort_all_partitions(
        &mut self,
        cancel_flag: Option<&AtomicBool>,
    ) -> ParquetResult<()> {
        self.scratch_ts = AcVec::new_in(self.allocator.clone());
        self.scratch_part_ts = AcVec::new_in(self.allocator.clone());
        self.scratch_indices = AcVec::new_in(self.allocator.clone());
        self.scratch_counts = AcVec::new_in(self.allocator.clone());
        self.scratch_offsets = AcVec::new_in(self.allocator.clone());
        self.scratch_cursors = AcVec::new_in(self.allocator.clone());
        self.scratch_part_ids = AcVec::new_in(self.allocator.clone());

        let num_parts = self.partitions.len();
        if num_parts == 0 {
            return Ok(());
        }
        let ts_col_idx = self.ts_col_idx;
        let allocator = &self.allocator;

        let sort_one = |part: &mut PartitionBuffer| -> ParquetResult<()> {
            if let Some(flag) = cancel_flag {
                if flag.load(Ordering::Relaxed) {
                    return Err(fmt_err!(Unsupported, "native partition sort cancelled"));
                }
            }
            part.sort_if_needed(ts_col_idx, allocator)
        };

        if num_parts >= 2 {
            POOL.install(|| self.partitions.par_iter_mut().try_for_each(sort_one))
        } else {
            self.partitions.iter_mut().try_for_each(sort_one)
        }
    }

    /// Releases all column buffers for `part_idx` back to `QdbAllocator` once written.
    pub(crate) fn release_partition_buffers(&mut self, part_idx: usize) {
        if let Some(part) = self.partitions.get_mut(part_idx) {
            part.cols = Vec::new();
        }
    }

    /// Streams K-way merged sorted Row Groups across spilled per-worker sinks directly
    /// into `data.parquet` + `_pm` files in parallel using bounded per-partition RAM (~90 MiB).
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
        let allocator = workers[0].allocator.clone();
        let table_name = workers[0].table_name.clone();
        let specs = workers[0].specs.clone();
        let ts_col_idx = workers[0].ts_col_idx;
        let is_tight_budget = workers[0].spill_threshold_bytes > 0
            && workers[0].spill_threshold_bytes < 8 * 1024 * 1024;
        let (handles, by_part_ts) = finalize_workers_to_spill_runs(&mut workers, cancel_flag)?;
        drop(workers);

        encode_spilled_runs_parquet(
            &allocator,
            &table_name,
            &specs,
            ts_col_idx,
            &handles,
            by_part_ts,
            part_ts_order,
            Some(worker_sym_remaps),
            targets,
            symbol_descs,
            opts,
            is_tight_budget,
            cancel_flag,
        )
    }

    /// Streams K-way merged sorted chunks across spilled per-worker sinks directly into
    /// native `.attachable` column files (`<col>.d` and `<col>.i`) in parallel across both
    /// partitions (LPT-ordered) and columns, holding at most 1 open output FD per active Rayon
    /// worker thread (`<= num_threads` output FDs total, independent of column count).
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
        let allocator = workers[0].allocator.clone();
        let specs = workers[0].specs.clone();
        let ts_col_idx = workers[0].ts_col_idx;
        let spill_threshold = workers[0].spill_threshold_bytes;
        let (handles, mut by_part_ts) = finalize_workers_to_spill_runs(&mut workers, cancel_flag)?;
        drop(workers);

        let num_cols = specs.len();
        let col_kinds: Vec<SpillColKind> = specs.iter().map(spill_col_kind_of).collect();
        let col_remaps = transpose_worker_sym_remaps(worker_sym_remaps, num_cols)?;
        let is_tight_budget = spill_threshold > 0 && spill_threshold < 8 * 1024 * 1024;
        let parallel_cols = !is_tight_budget && num_cols >= 2;

        struct NativeSpillWorkItem {
            dest_dir: PathBuf,
            runs: Vec<(usize, SpillRunMeta)>,
            total_rows: usize,
        }

        struct NativeColWorkerScratch {
            out_data: AcVec<u8>,
            out_aux: AcVec<u8>,
            out_aux_i64: AcVec<i64>,
            scratch: MergeColScratch,
            shifted_i64_buf: AcVec<u8>,
        }

        impl NativeColWorkerScratch {
            fn new(allocator: &QdbAllocator) -> Self {
                Self {
                    out_data: AcVec::new_in(allocator.clone()),
                    out_aux: AcVec::new_in(allocator.clone()),
                    out_aux_i64: AcVec::new_in(allocator.clone()),
                    scratch: MergeColScratch::new(allocator.clone()),
                    shifted_i64_buf: AcVec::new_in(allocator.clone()),
                }
            }
        }

        let mut work_items: Vec<NativeSpillWorkItem> = Vec::with_capacity(part_ts_order.len());
        for (&part_ts, dest_dir) in part_ts_order.iter().zip(part_dest_dirs.iter()) {
            let runs = by_part_ts.remove(&part_ts).unwrap_or_default();
            let total_rows: usize = runs.iter().map(|(_, r)| r.total_rows).sum();
            work_items.push(NativeSpillWorkItem { dest_dir: dest_dir.clone(), runs, total_rows });
        }
        // LPT (Longest Processing Time first): launch the heaviest partitions first so skewed
        // workloads start them at t=0 and avoid single-partition tail stragglers.
        work_items.sort_by_key(|a| std::cmp::Reverse(a.total_rows));

        let write_one = |item: NativeSpillWorkItem| -> ParquetResult<()> {
            if let Some(flag) = cancel_flag {
                if flag.load(Ordering::Relaxed) {
                    return Err(fmt_err!(Unsupported, "native spill write cancelled"));
                }
            }
            let total_rows = item.total_rows;
            if total_rows == 0 {
                return Ok(());
            }
            const NATIVE_STREAM_CHUNK_ROWS: usize = 65_536;
            let part_chunk_rows = total_rows.min(NATIVE_STREAM_CHUNK_ROWS);
            let mut cursor = SpillMergeCursor::new(
                &handles,
                num_cols,
                I64AscKey { col_idx: ts_col_idx },
                item.runs,
                allocator.clone(),
            )?;
            let col_d_paths: Vec<PathBuf> = specs
                .iter()
                .map(|s| item.dest_dir.join(format!("{}.d", s.name)))
                .collect();
            let col_i_paths: Vec<Option<PathBuf>> = specs
                .iter()
                .zip(col_kinds.iter())
                .map(|(s, kind)| match kind {
                    SpillColKind::Varchar
                    | SpillColKind::String
                    | SpillColKind::Binary
                    | SpillColKind::Array => Some(item.dest_dir.join(format!("{}.i", s.name))),
                    SpillColKind::Fixed { .. } => None,
                })
                .collect();
            let mut out_ts = AcVec::new_in(allocator.clone());
            let mut picks: Vec<RowPick> = Vec::new();
            let mut active_slices: Vec<ActiveBlockSlice> = Vec::new();
            let mut grouped_picks = GroupedPicks::new();
            let mut seq_scratch = if !parallel_cols {
                Some(NativeColWorkerScratch::new(&allocator))
            } else {
                None
            };
            let mut cum_data_offsets = vec![0u64; num_cols];
            let mut chunk_idx = 0usize;
            let mut remaining = total_rows;

            loop {
                let req = remaining.min(part_chunk_rows);
                out_ts.clear();
                out_ts.reserve(req).map_err(|_| oom_err())?;
                let got = cursor.next_chunk_with(
                    req,
                    &mut picks,
                    &mut active_slices,
                    cancel_flag,
                    |ts_block, row| {
                        out_ts
                            .push(ts_block[row])
                            .map_err(|_| SpillError::out_of_memory())
                    },
                )?;
                if got == 0 {
                    break;
                }
                remaining = remaining.saturating_sub(got);

                // Write designated timestamp column `.d`.
                {
                    let mut f = open_append_or_create(&col_d_paths[ts_col_idx], chunk_idx == 0)?;
                    // SAFETY: `[i64]` is a contiguous POD byte slice.
                    let ts_bytes = unsafe {
                        slice::from_raw_parts(
                            out_ts.as_ptr() as *const u8,
                            out_ts.len() * std::mem::size_of::<i64>(),
                        )
                    };
                    f.write_all(ts_bytes).map_err(ParquetError::from)?;
                }

                // Group row picks ONCE per chunk and share read-only across all columns.
                grouped_picks.build(&picks, &active_slices)?;

                let write_one_col = |c: usize,
                                     cum_off: &mut u64,
                                     ws: &mut NativeColWorkerScratch|
                 -> ParquetResult<()> {
                    if c == ts_col_idx {
                        return Ok(());
                    }
                    if let Some(flag) = cancel_flag {
                        if flag.load(Ordering::Relaxed) {
                            return Err(fmt_err!(Unsupported, "native spill write cancelled"));
                        }
                    }
                    let remaps_for_col = col_remaps[c].as_deref();
                    cursor.materialize_column(
                        c,
                        col_kinds[c],
                        &grouped_picks,
                        &active_slices,
                        remaps_for_col,
                        &mut ws.out_data,
                        &mut ws.out_aux,
                        &mut ws.out_aux_i64,
                        &mut ws.scratch,
                        cancel_flag,
                    )?;

                    let mut df = open_append_or_create(&col_d_paths[c], chunk_idx == 0)?;
                    if !ws.out_data.is_empty() {
                        let prev_off = *cum_off;
                        df.write_all(&ws.out_data).map_err(ParquetError::from)?;
                        if ws.out_data.len() >= 16 * 1024 * 1024 {
                            advise_async_writeback(&df, prev_off, ws.out_data.len() as u64);
                        }
                    }
                    drop(df);

                    match col_kinds[c] {
                        SpillColKind::Varchar => {
                            let base_off = *cum_off;
                            if base_off > 0 {
                                shift_varchar_aux_in_place(&mut ws.out_aux, base_off)?;
                            }
                            let i_path = col_i_paths[c].as_deref().unwrap();
                            let mut inf = open_append_or_create(i_path, chunk_idx == 0)?;
                            if !ws.out_aux.is_empty() {
                                inf.write_all(&ws.out_aux).map_err(ParquetError::from)?;
                            }
                            *cum_off = base_off.checked_add(ws.out_data.len() as u64).ok_or_else(
                                || fmt_err!(InvalidLayout, "varchar data offset overflow"),
                            )?;
                            if *cum_off >= VARCHAR_MAX_COLUMN_SIZE as u64 {
                                return Err(fmt_err!(
                                    InvalidLayout,
                                    "varchar column data size exceeds 48-bit limit"
                                ));
                            }
                        }
                        SpillColKind::String | SpillColKind::Binary => {
                            let base_off = i64::try_from(*cum_off).map_err(|_| {
                                fmt_err!(InvalidLayout, "varlen data offset overflow")
                            })?;
                            let i_path = col_i_paths[c].as_deref().unwrap();
                            let mut inf = open_append_or_create(i_path, chunk_idx == 0)?;
                            ws.shifted_i64_buf.clear();
                            let out_entries = if chunk_idx == 0 {
                                ws.out_aux_i64.len()
                            } else {
                                ws.out_aux_i64.len().saturating_sub(1)
                            };
                            ws.shifted_i64_buf
                                .reserve(out_entries * std::mem::size_of::<i64>())
                                .map_err(|_| oom_err())?;
                            if chunk_idx == 0 {
                                ws.shifted_i64_buf
                                    .extend_from_slice(&0i64.to_le_bytes())
                                    .map_err(|_| oom_err())?;
                            }
                            for &off in ws.out_aux_i64.iter().skip(1) {
                                let shifted = off.checked_add(base_off).ok_or_else(|| {
                                    fmt_err!(InvalidLayout, "varlen data offset overflow")
                                })?;
                                ws.shifted_i64_buf
                                    .extend_from_slice(&shifted.to_le_bytes())
                                    .map_err(|_| oom_err())?;
                            }
                            inf.write_all(&ws.shifted_i64_buf)
                                .map_err(ParquetError::from)?;
                            *cum_off = (*cum_off)
                                .checked_add(ws.out_data.len() as u64)
                                .ok_or_else(|| {
                                    fmt_err!(InvalidLayout, "varlen data offset overflow")
                                })?;
                        }
                        SpillColKind::Fixed { .. } => {
                            *cum_off = cum_off.saturating_add(ws.out_data.len() as u64);
                        }
                        SpillColKind::Array => {
                            return Err(fmt_err!(
                                Unsupported,
                                "direct native spill does not support Array columns"
                            ));
                        }
                    }
                    Ok(())
                };

                if parallel_cols {
                    // Already running inside `POOL.install`; Rayon steals idle threads across
                    // columns for both 1-partition tables and skewed multi-partition tails.
                    cum_data_offsets
                        .par_iter_mut()
                        .enumerate()
                        .try_for_each_init(
                            || NativeColWorkerScratch::new(&allocator),
                            |ws, (c, cum_off)| write_one_col(c, cum_off, ws),
                        )?;
                } else {
                    let ws = seq_scratch.as_mut().unwrap();
                    for (c, cum_off) in cum_data_offsets.iter_mut().enumerate() {
                        write_one_col(c, cum_off, ws)?;
                    }
                }
                chunk_idx += 1;
            }
            Ok(())
        };

        if !is_tight_budget && !work_items.is_empty() {
            POOL.install(|| {
                if work_items.len() >= 2 {
                    work_items.into_par_iter().try_for_each(write_one)
                } else {
                    work_items.into_iter().try_for_each(write_one)
                }
            })
        } else {
            work_items.into_iter().try_for_each(write_one)
        }
    }
}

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

fn shift_varchar_aux_in_place(aux: &mut [u8], base_off: u64) -> ParquetResult<()> {
    for entry in aux.as_chunks_mut::<VARCHAR_AUX_ENTRY_BYTES>().0 {
        let mut off_bytes = [0u8; 8];
        off_bytes[0..6].copy_from_slice(&entry[10..16]);
        let old_off = u64::from_le_bytes(off_bytes);
        let new_off = old_off + base_off;
        if new_off >= VARCHAR_MAX_COLUMN_SIZE as u64 {
            return Err(fmt_err!(
                InvalidLayout,
                "varchar column data size exceeds 48-bit limit"
            ));
        }
        entry[10..16].copy_from_slice(&new_off.to_le_bytes()[0..6]);
    }
    Ok(())
}

/// Transposes `worker_sym_remaps[worker][col]` into per-column slices `out[col][worker]`
/// (cloning only tiny `i32` symbol-table remap arrays) for lock-free column-at-a-time merge.
#[allow(clippy::type_complexity)]
fn transpose_worker_sym_remaps(
    worker_sym_remaps: &[Vec<Option<AcVec<i32>>>],
    num_cols: usize,
) -> ParquetResult<Vec<Option<Vec<Option<AcVec<i32>>>>>> {
    let mut out: Vec<Option<Vec<Option<AcVec<i32>>>>> = (0..num_cols).map(|_| None).collect();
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

type SpillRunsByPartition = BTreeMap<i64, Vec<(usize, SpillRunMeta)>>;

fn finalize_workers_to_spill_runs(
    workers: &mut [DirectParquetSink],
    cancel_flag: Option<&AtomicBool>,
) -> ParquetResult<(Vec<SpillFileHandle>, SpillRunsByPartition)> {
    // Spill remaining buffered rows across all workers in parallel so every worker finishes
    // with uniform sorted runs on disk and releases its AcVec memory immediately.
    let flush_worker = |w: &mut DirectParquetSink| -> ParquetResult<()> {
        w.scratch_ts = AcVec::new_in(w.allocator.clone());
        w.scratch_part_ts = AcVec::new_in(w.allocator.clone());
        w.scratch_indices = AcVec::new_in(w.allocator.clone());
        w.scratch_counts = AcVec::new_in(w.allocator.clone());
        w.scratch_offsets = AcVec::new_in(w.allocator.clone());
        w.scratch_cursors = AcVec::new_in(w.allocator.clone());
        w.scratch_part_ids = AcVec::new_in(w.allocator.clone());
        w.spill_all_buffered_partitions(cancel_flag)
    };
    if workers.len() >= 2 {
        POOL.install(|| workers.par_iter_mut().try_for_each(flush_worker))?;
    } else {
        workers.iter_mut().try_for_each(flush_worker)?;
    }

    let mut handles = Vec::with_capacity(workers.len());
    let mut by_part_ts: BTreeMap<i64, Vec<(usize, SpillRunMeta)>> = BTreeMap::new();
    for w in workers.iter_mut() {
        if let Some((handle, runs)) = w.finish_spill_writer()? {
            let file_idx = handles.len();
            handles.push(handle);
            for run in runs {
                by_part_ts
                    .entry(run.group_key)
                    .or_default()
                    .push((file_idx, run));
            }
        }
    }
    Ok((handles, by_part_ts))
}

#[allow(clippy::too_many_arguments)]
fn encode_spilled_runs_parquet(
    allocator: &QdbAllocator,
    table_name: &str,
    specs: &[ColSpec],
    ts_col_idx: usize,
    handles: &[SpillFileHandle],
    mut by_part_ts: BTreeMap<i64, Vec<(usize, SpillRunMeta)>>,
    part_ts_order: &[i64],
    worker_sym_remaps: Option<&[Vec<Option<AcVec<i32>>>]>,
    targets: &[PartitionEncodeTarget],
    symbol_descs: &[SymbolEncodeDesc],
    opts: DirectEncodeOptions,
    is_tight_budget: bool,
    cancel_flag: Option<&AtomicBool>,
) -> ParquetResult<Vec<PartitionEncodeResult>> {
    let num_parts = part_ts_order.len();
    if targets.len() != num_parts {
        return Err(fmt_err!(
            InvalidLayout,
            "target count {} does not match partition count {}",
            targets.len(),
            num_parts
        ));
    }

    let compression = writer_compression_from_i64(opts.compression_codec)
        .with_context(|_| "CompressionCodec".to_string())?;
    let version = version_from_i32(opts.version)?;
    let bloom_filter_cols = collect_bloom_filter_cols(specs);
    let sym_by_col = validate_symbol_descs(specs, symbol_descs)?;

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

    let num_cols = specs.len();
    let col_kinds: Vec<SpillColKind> = specs.iter().map(spill_col_kind_of).collect();
    let col_remaps = match worker_sym_remaps {
        Some(w) => Some(transpose_worker_sym_remaps(w, num_cols)?),
        None => None,
    };
    let max_rg_rows = opts
        .row_group_size
        .unwrap_or(crate::parquet_write::DEFAULT_ROW_GROUP_SIZE)
        .max(1);
    let max_rg_bytes = normalize_max_bytes(opts.row_group_max_bytes);
    // Enable nested column-level parallelism whenever not under a tight memory budget:
    // Rayon's work-stealing pool naturally keeps outer partitions saturated while lending
    // idle cores to remaining large partitions during a skewed tail (and gives 1-partition
    // tables full-core materialization + Parquet encoding).
    let inner_parallel = !is_tight_budget;
    let parallel_cols = inner_parallel && num_cols >= 2;

    struct ParquetSpillWorkItem {
        part_ts: i64,
        out_pos: usize,
        dest_path: String,
        meta_fd: i32,
        runs: Vec<(usize, SpillRunMeta)>,
        total_rows: usize,
        total_raw_bytes: u64,
    }

    let mut work_items: Vec<ParquetSpillWorkItem> = Vec::with_capacity(num_parts);
    for (p_idx, &part_ts) in part_ts_order.iter().enumerate() {
        let (out_pos, dest_path, meta_fd) = target_for_part[p_idx].take().unwrap();
        let runs = by_part_ts.remove(&part_ts).unwrap_or_default();
        let total_rows: usize = runs.iter().map(|(_, r)| r.total_rows).sum();
        let total_raw_bytes: u64 = runs
            .iter()
            .fold(0u64, |acc, (_, r)| acc.saturating_add(r.raw_bytes));
        work_items.push(ParquetSpillWorkItem {
            part_ts,
            out_pos,
            dest_path,
            meta_fd,
            runs,
            total_rows,
            total_raw_bytes,
        });
    }
    // LPT (Longest Processing Time first): start heaviest partitions at t=0 to eliminate tail
    // stragglers; `out_pos` restores exact caller target order after parallel completion.
    work_items.sort_by_key(|a| std::cmp::Reverse(a.total_rows));

    let encode_one = |item: ParquetSpillWorkItem| -> ParquetResult<(usize, PartitionEncodeResult)> {
        if let Some(flag) = cancel_flag {
            if flag.load(Ordering::Relaxed) {
                return Err(fmt_err!(
                    Unsupported,
                    "direct parquet spill encode cancelled"
                ));
            }
        }
        let ParquetSpillWorkItem {
            part_ts,
            out_pos,
            dest_path,
            meta_fd,
            runs,
            total_rows,
            total_raw_bytes,
        } = item;
        let mut min_ts = i64::MAX;
        let mut max_ts = i64::MIN;
        if total_rows == 0 {
            return Ok((
                out_pos,
                PartitionEncodeResult {
                    partition_ts: part_ts,
                    row_count: 0,
                    min_ts,
                    max_ts,
                    parquet_file_size: 0,
                },
            ));
        }

        let mut cursor = SpillMergeCursor::new(
            handles,
            num_cols,
            I64AscKey { col_idx: ts_col_idx },
            runs,
            allocator.clone(),
        )?;
        let mut chunk_part = PartitionBuffer::new(part_ts, specs, allocator)?;
        let mut picks: Vec<RowPick> = Vec::new();
        let mut active_slices: Vec<ActiveBlockSlice> = Vec::new();
        let mut grouped_picks = GroupedPicks::new();
        let mut seq_scratch = if !parallel_cols {
            Some((
                MergeColScratch::new(allocator.clone()),
                AcVec::new_in(allocator.clone()),
                AcVec::new_in(allocator.clone()),
            ))
        } else {
            None
        };
        let chunk_rows =
            compute_spill_chunk_rows(total_rows, total_raw_bytes, max_rg_rows, max_rg_bytes);
        let part_chunk_rows = total_rows.min(chunk_rows);
        let mut remaining = total_rows;
        let mut sw_opt: Option<StreamedPartitionWriter> = None;

        loop {
            let mut out_ts = match &mut chunk_part.cols[ts_col_idx] {
                ColBuffer::Timestamps(v) => std::mem::replace(v, AcVec::new_in(allocator.clone())),
                _ => unreachable!("designated timestamp column must be ColBuffer::Timestamps"),
            };
            let req = remaining.min(part_chunk_rows);
            out_ts.clear();
            out_ts.reserve(req).map_err(|_| oom_err())?;
            let got = cursor.next_chunk_with(
                req,
                &mut picks,
                &mut active_slices,
                cancel_flag,
                |ts_block, row| {
                    out_ts
                        .push(ts_block[row])
                        .map_err(|_| SpillError::out_of_memory())
                },
            )?;
            if got > 0 {
                if min_ts == i64::MAX {
                    min_ts = out_ts[0];
                }
                max_ts = *out_ts.last().unwrap();
            }
            if let ColBuffer::Timestamps(v) = &mut chunk_part.cols[ts_col_idx] {
                *v = out_ts;
            }
            if got == 0 {
                break;
            }
            remaining = remaining.saturating_sub(got);

            // Group row picks ONCE per chunk and share read-only across all columns.
            grouped_picks.build(&picks, &active_slices)?;

            let materialize_one_col = |c: usize,
                                       col_buf: &mut ColBuffer,
                                       scratch: &mut MergeColScratch,
                                       dummy_aux: &mut AcVec<u8>,
                                       dummy_aux_i64: &mut AcVec<i64>|
             -> ParquetResult<()> {
                if c == ts_col_idx {
                    return Ok(());
                }
                if let Some(flag) = cancel_flag {
                    if flag.load(Ordering::Relaxed) {
                        return Err(fmt_err!(
                            Unsupported,
                            "direct parquet spill encode cancelled"
                        ));
                    }
                }
                let remaps_for_col = col_remaps.as_ref().and_then(|cr| cr[c].as_deref());
                match col_buf {
                    ColBuffer::Fixed { data, .. } => cursor
                        .materialize_column(
                            c,
                            col_kinds[c],
                            &grouped_picks,
                            &active_slices,
                            remaps_for_col,
                            data,
                            dummy_aux,
                            dummy_aux_i64,
                            scratch,
                            cancel_flag,
                        )
                        .map_err(ParquetError::from),
                    ColBuffer::Varchar { aux, data } => cursor
                        .materialize_column(
                            c,
                            col_kinds[c],
                            &grouped_picks,
                            &active_slices,
                            None,
                            data,
                            aux,
                            dummy_aux_i64,
                            scratch,
                            cancel_flag,
                        )
                        .map_err(ParquetError::from),
                    ColBuffer::String { aux, data } | ColBuffer::Binary { aux, data } => cursor
                        .materialize_column(
                            c,
                            col_kinds[c],
                            &grouped_picks,
                            &active_slices,
                            None,
                            data,
                            dummy_aux,
                            aux,
                            scratch,
                            cancel_flag,
                        )
                        .map_err(ParquetError::from),
                    ColBuffer::Timestamps(_) => unreachable!(),
                }
            };

            if parallel_cols {
                chunk_part
                    .cols
                    .par_iter_mut()
                    .enumerate()
                    .try_for_each_init(
                        || {
                            (
                                MergeColScratch::new(allocator.clone()),
                                AcVec::new_in(allocator.clone()),
                                AcVec::new_in(allocator.clone()),
                            )
                        },
                        |(scratch, dummy_aux, dummy_aux_i64), (c, col_buf)| {
                            materialize_one_col(c, col_buf, scratch, dummy_aux, dummy_aux_i64)
                        },
                    )?;
            } else {
                let (scratch, dummy_aux, dummy_aux_i64) = seq_scratch.as_mut().unwrap();
                for (c, col_buf) in chunk_part.cols.iter_mut().enumerate() {
                    materialize_one_col(c, col_buf, scratch, dummy_aux, dummy_aux_i64)?;
                }
            }

            chunk_part.row_count = got;
            chunk_part.buffered_rows = got;
            chunk_part.is_sorted = true;

            let remapped_syms = build_remapped_symbols(&chunk_part, &sym_by_col, allocator)?;
            let partition = build_partition_view(
                table_name,
                specs,
                &chunk_part,
                ts_col_idx,
                &sym_by_col,
                &remapped_syms,
                true,
            )?;

            if sw_opt.is_none() {
                sw_opt = Some(open_streamed_partition_writer(
                    &partition,
                    &dest_path,
                    meta_fd,
                    ts_col_idx,
                    compression,
                    version,
                    &bloom_filter_cols,
                    opts,
                    inner_parallel,
                )?);
            }
            let sw = sw_opt.as_mut().unwrap();
            sw.chunked
                .write_chunk_cancellable(&partition, cancel_flag)?;
            chunk_part.clear_cols_for_reuse(allocator)?;
        }

        let parquet_file_size = if let Some(sw) = sw_opt {
            finish_streamed_writer(sw, table_name, specs, ts_col_idx, total_rows, cancel_flag)?
        } else {
            0
        };

        Ok((
            out_pos,
            PartitionEncodeResult {
                partition_ts: part_ts,
                row_count: total_rows as i64,
                min_ts,
                max_ts,
                parquet_file_size: parquet_file_size as i64,
            },
        ))
    };

    let paired: Vec<(usize, PartitionEncodeResult)> = if !is_tight_budget && !work_items.is_empty()
    {
        POOL.install(|| {
            if work_items.len() >= 2 {
                work_items
                    .into_par_iter()
                    .map(encode_one)
                    .collect::<ParquetResult<Vec<_>>>()
            } else {
                work_items
                    .into_iter()
                    .map(encode_one)
                    .collect::<ParquetResult<Vec<_>>>()
            }
        })?
    } else {
        work_items
            .into_iter()
            .map(encode_one)
            .collect::<ParquetResult<Vec<_>>>()?
    };

    let mut results = vec![PartitionEncodeResult::default(); num_parts];
    for (out_pos, res) in paired {
        results[out_pos] = res;
    }
    Ok(results)
}

fn remap_partition_symbols_in_place(
    part: &mut PartitionBuffer,
    sym_remaps: &[Option<AcVec<i32>>],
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

fn build_remapped_symbols(
    part: &PartitionBuffer,
    sym_by_col: &[Option<SymbolEncodeDesc>],
    allocator: &QdbAllocator,
) -> ParquetResult<Vec<Option<AcVec<i32>>>> {
    let mut remapped_syms: Vec<Option<AcVec<i32>>> = Vec::with_capacity(sym_by_col.len());
    for (c, sd_opt) in sym_by_col.iter().enumerate() {
        if let Some(sd) = sd_opt {
            if sd.remap_ptr != 0 && sd.remap_len > 0 {
                // SAFETY: Java keeps remap array alive across the JNI call.
                let remap = unsafe {
                    slice::from_raw_parts(sd.remap_ptr as *const i32, sd.remap_len as usize)
                };
                let mut mapped = AcVec::new_in(allocator.clone());
                if let ColBuffer::Fixed { data, .. } = &part.cols[c] {
                    vec_reserve(&mut mapped, part.buffered_rows)?;
                    let base_ptr = data.as_ptr();
                    for r in 0..part.buffered_rows {
                        // SAFETY: symbol column stores buffered_rows 4-byte i32 keys.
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
                remapped_syms.push(Some(mapped));
                continue;
            }
        }
        remapped_syms.push(None);
    }
    Ok(remapped_syms)
}

fn build_partition_view(
    table_name: &str,
    specs: &[ColSpec],
    part: &PartitionBuffer,
    ts_col_idx: usize,
    sym_by_col: &[Option<SymbolEncodeDesc>],
    remapped_syms: &[Option<AcVec<i32>>],
    is_streaming: bool,
) -> ParquetResult<Partition> {
    let chunk_rows = part.buffered_rows;
    let mut columns = Vec::with_capacity(specs.len());
    for (i, (spec, buf)) in specs.iter().zip(part.cols.iter()).enumerate() {
        // SAFETY: `specs`, `part`, and `remapped_syms` outlive the `Partition` struct.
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
    parallel: bool,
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
        .with_parallel(parallel)
        .with_bloom_filter_columns(bloom_filter_cols.clone())
        .with_bloom_filter_fpp(opts.bloom_filter_fpp)
        .with_min_compression_ratio(opts.min_compression_ratio)
        .with_squash_tracker(-1)
        .with_seq_txn(seq_txn);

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
    if let Some(flag) = cancel_flag {
        if flag.load(Ordering::Relaxed) {
            return Err(fmt_err!(Unsupported, "direct parquet encode cancelled"));
        }
    }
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
    compression: WriterCompression,
    version: parquet2::write::Version,
    bloom_filter_cols: &HashSet<usize>,
    opts: DirectEncodeOptions,
    parallel: bool,
    cancel_flag: Option<&AtomicBool>,
) -> ParquetResult<u64> {
    let partition = build_partition_view(
        table_name,
        specs,
        part,
        ts_col_idx,
        sym_by_col,
        remapped_syms,
        false,
    )?;
    let file = File::create(dest_path)
        .map_err(ParquetError::from)
        .with_context(|_| format!("could not create parquet file {}", dest_path.display()))?;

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
    if parquet_meta_fd >= 0 || parquet_meta_fd == META_FD_CREATE_BESIDE_DATA {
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

    if parquet_meta_fd >= 0 || parquet_meta_fd == META_FD_CREATE_BESIDE_DATA {
        write_parquet_metadata_file(
            parquet_meta_fd,
            dest_path,
            &partition,
            &chunked,
            sorting_columns.as_deref(),
            ts_col_idx,
            seq_txn,
            parquet_file_size,
        )?;
    }

    Ok(parquet_file_size)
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
    pub extern "system" fn Java_io_questdb_griffin_batch_ParquetPartitionSink_nativeJobPoll(
        _env: JNIEnv,
        _class: JClass,
        job_ptr: *const AsyncJob,
        wait_ms: jlong,
    ) -> jboolean {
        if job_ptr.is_null() {
            return JNI_TRUE;
        }
        // SAFETY: live handle returned by a `native*Start` entry point.
        let done = unsafe { (*job_ptr).poll(wait_ms.max(0) as u64) };
        if done {
            JNI_TRUE
        } else {
            JNI_FALSE
        }
    }

    #[no_mangle]
    pub extern "system" fn Java_io_questdb_griffin_batch_ParquetPartitionSink_nativeJobAbort(
        _env: JNIEnv,
        _class: JClass,
        job_ptr: *mut AsyncJob,
    ) {
        let _ = catch_unwind(AssertUnwindSafe(|| {
            // SAFETY: live handle owned exclusively by the caller.
            unsafe { AsyncJob::abort(job_ptr) };
        }));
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
        // SAFETY: valid sink pointer exclusively owned by caller.
        let sink = unsafe { &mut *sink_ptr };
        if let Err(mut err) = sink.abort_streaming_to_readable_parquet() {
            err.add_context("error in ParquetPartitionSink.nativeAbortStreaming");
            err.into_cairo_exception().throw::<()>(env);
        }
    }

    #[no_mangle]
    #[allow(clippy::too_many_arguments)]
    pub extern "system" fn Java_io_questdb_griffin_batch_ParquetPartitionSink_nativeFlushPartitionStart(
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
        finalize: jboolean,
        cancel_flag_addr: jlong,
    ) -> *mut AsyncJob {
        let env = &mut env;
        if sink_ptr.is_null()
            || part_idx < 0
            || dest_path_ptr.is_null()
            || dest_path_len <= 0
            || symbol_desc_count < 0
            || row_group_max_bytes < 0
            || (symbol_desc_count > 0 && symbol_descs_ptr.is_null())
        {
            let mut err = fmt_err!(
                InvalidLayout,
                "invalid arguments to nativeFlushPartitionStart"
            );
            err.add_context("error in ParquetPartitionSink.nativeFlushPartitionStart");
            return err.into_cairo_exception().throw(env);
        }
        // SAFETY: caller guarantees valid UTF-8 path bytes for this call.
        let dest_path = match std::str::from_utf8(unsafe {
            slice::from_raw_parts(dest_path_ptr, dest_path_len as usize)
        }) {
            Ok(s) => s.to_string(),
            Err(e) => {
                let mut err = fmt_err!(InvalidLayout, "invalid utf8 dest path: {}", e);
                err.add_context("error in ParquetPartitionSink.nativeFlushPartitionStart");
                return err.into_cairo_exception().throw(env);
            }
        };

        let opts = DirectEncodeOptions {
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
        };

        let sink_addr = sink_ptr as usize;
        let sym_addr = symbol_descs_ptr as usize;
        let s_count = symbol_desc_count as usize;
        let p_idx = part_idx as usize;
        let do_finalize = finalize != 0;
        let cancel_addr = cancel_flag_addr as usize;

        AsyncJob::start(move || {
            // SAFETY: caller keeps all pointers valid until Finish/Abort returns.
            let sink = unsafe { &mut *(sink_addr as *mut DirectParquetSink) };
            let cancel_flag = unsafe { cancel_flag_from_addr(cancel_addr) };
            let sym_descs = if s_count == 0 {
                &[]
            } else {
                unsafe { slice::from_raw_parts(sym_addr as *const SymbolEncodeDesc, s_count) }
            };
            sink.flush_partition_chunk(
                p_idx,
                &dest_path,
                parquet_meta_fd,
                sym_descs,
                opts,
                do_finalize,
                cancel_flag,
            )
        })
    }

    #[no_mangle]
    pub extern "system" fn Java_io_questdb_griffin_batch_ParquetPartitionSink_nativeFlushPartitionFinish(
        mut env: JNIEnv,
        _class: JClass,
        job_ptr: *mut AsyncJob,
        result_out_ptr: *mut PartitionEncodeResult,
    ) -> jboolean {
        let env = &mut env;
        if job_ptr.is_null() {
            let err = fmt_err!(
                InvalidLayout,
                "null job handle in nativeFlushPartitionFinish"
            );
            err.into_cairo_exception().throw::<()>(env);
            return JNI_FALSE;
        }
        // SAFETY: handle returned by `nativeFlushPartitionStart`.
        let res = unsafe { AsyncJob::finish::<ParquetResult<PartitionEncodeResult>>(job_ptr) };
        match res {
            Ok(Ok(enc)) => {
                if !result_out_ptr.is_null() {
                    // SAFETY: caller provides writable `PartitionEncodeResult`.
                    unsafe { result_out_ptr.write_unaligned(enc) };
                }
                JNI_TRUE
            }
            Ok(Err(mut err)) => {
                err.add_context("error in ParquetPartitionSink.nativeFlushPartition");
                err.into_cairo_exception().throw::<()>(env);
                JNI_FALSE
            }
            Err(()) => {
                let err = fmt_err!(
                    InvalidLayout,
                    "panic inside direct parquet stream flush worker"
                );
                err.into_cairo_exception().throw::<()>(env);
                JNI_FALSE
            }
        }
    }

    #[no_mangle]
    #[allow(clippy::too_many_arguments)]
    pub extern "system" fn Java_io_questdb_griffin_batch_ParquetPartitionSink_nativeEncodeAllStart(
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
        row_group_max_bytes: jlong,
        data_page_size: jlong,
        version: jint,
        bloom_filter_fpp: jdouble,
        min_compression_ratio: jdouble,
        seq_txn: jlong,
        cancel_flag_addr: jlong,
    ) -> *mut AsyncJob {
        let env = &mut env;
        if sink_ptr.is_null()
            || target_count < 0
            || symbol_desc_count < 0
            || row_group_max_bytes < 0
            || (target_count > 0 && targets_ptr.is_null())
            || (symbol_desc_count > 0 && symbol_descs_ptr.is_null())
        {
            let mut err = fmt_err!(InvalidLayout, "invalid arguments to nativeEncodeAllStart");
            err.add_context("error in ParquetPartitionSink.nativeEncodeAllStart");
            return err.into_cairo_exception().throw(env);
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
        };

        let sink_addr = sink_ptr as usize;
        let targets_addr = targets_ptr as usize;
        let t_count = target_count as usize;
        let sym_addr = symbol_descs_ptr as usize;
        let s_count = symbol_desc_count as usize;
        let cancel_addr = cancel_flag_addr as usize;

        AsyncJob::start(move || {
            // SAFETY: caller keeps all pointers alive until Finish/Abort returns.
            let sink = unsafe { &mut *(sink_addr as *mut DirectParquetSink) };
            let cancel_flag = unsafe { cancel_flag_from_addr(cancel_addr) };
            let targets = if t_count == 0 {
                &[]
            } else {
                unsafe {
                    slice::from_raw_parts(targets_addr as *const PartitionEncodeTarget, t_count)
                }
            };
            let sym_descs = if s_count == 0 {
                &[]
            } else {
                unsafe { slice::from_raw_parts(sym_addr as *const SymbolEncodeDesc, s_count) }
            };
            sink.encode_all_partitions(targets, sym_descs, opts, cancel_flag)
        })
    }

    #[no_mangle]
    pub extern "system" fn Java_io_questdb_griffin_batch_ParquetPartitionSink_nativeEncodeAllFinish(
        mut env: JNIEnv,
        _class: JClass,
        job_ptr: *mut AsyncJob,
        results_out_ptr: *mut PartitionEncodeResult,
    ) -> jboolean {
        let env = &mut env;
        if job_ptr.is_null() {
            let err = fmt_err!(InvalidLayout, "null job handle in nativeEncodeAllFinish");
            err.into_cairo_exception().throw::<()>(env);
            return JNI_FALSE;
        }
        // SAFETY: handle returned by `nativeEncodeAllStart`.
        let res = unsafe { AsyncJob::finish::<ParquetResult<Vec<PartitionEncodeResult>>>(job_ptr) };
        match res {
            Ok(Ok(results)) => {
                if !results.is_empty() && !results_out_ptr.is_null() {
                    // SAFETY: Java allocates target_count PartitionEncodeResult entries at results_out_ptr.
                    let out = unsafe { slice::from_raw_parts_mut(results_out_ptr, results.len()) };
                    out.copy_from_slice(&results);
                }
                JNI_TRUE
            }
            Ok(Err(mut err)) => {
                err.add_context("error in ParquetPartitionSink.nativeEncodeAll");
                err.into_cairo_exception().throw::<()>(env);
                JNI_FALSE
            }
            Err(()) => {
                let err = fmt_err!(InvalidLayout, "panic inside direct parquet encode worker");
                err.into_cairo_exception().throw::<()>(env);
                JNI_FALSE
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
    ) {
        let env = &mut env;
        if sink_ptr.is_null()
            || dir_ptr.is_null()
            || dir_len <= 0
            || threshold_bytes < 0
            || ram_spill_budget_bytes < 0
        {
            let err = fmt_err!(InvalidLayout, "invalid arguments to nativeConfigureSpill");
            err.into_cairo_exception().throw::<()>(env);
            return;
        }
        // SAFETY: caller guarantees valid UTF-8 path bytes for this call.
        let dir_str = match std::str::from_utf8(unsafe {
            slice::from_raw_parts(dir_ptr, dir_len as usize)
        }) {
            Ok(s) => s,
            Err(e) => {
                let err = fmt_err!(InvalidLayout, "invalid utf8 spill dir path: {}", e);
                err.into_cairo_exception().throw::<()>(env);
                return;
            }
        };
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
            0,
        );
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
    pub extern "system" fn Java_io_questdb_griffin_batch_ParquetPartitionSink_nativeSpillBufferedStart(
        mut env: JNIEnv,
        _class: JClass,
        sink_ptr: *mut DirectParquetSink,
        cancel_flag_addr: jlong,
    ) -> *mut AsyncJob {
        let env = &mut env;
        if sink_ptr.is_null() {
            let err = fmt_err!(InvalidLayout, "null sink_ptr in nativeSpillBufferedStart");
            return err.into_cairo_exception().throw(env);
        }
        let sink_addr = sink_ptr as usize;
        let cancel_addr = cancel_flag_addr as usize;
        AsyncJob::start(move || {
            // SAFETY: caller keeps sink_ptr and cancel_flag_addr alive until Finish/Abort.
            let sink = unsafe { &mut *(sink_addr as *mut DirectParquetSink) };
            let cancel_flag = unsafe { cancel_flag_from_addr(cancel_addr) };
            sink.spill_all_buffered_partitions(cancel_flag)
        })
    }

    #[no_mangle]
    pub extern "system" fn Java_io_questdb_griffin_batch_ParquetPartitionSink_nativeSpillBufferedFinish(
        mut env: JNIEnv,
        _class: JClass,
        job_ptr: *mut AsyncJob,
    ) -> jboolean {
        let env = &mut env;
        if job_ptr.is_null() {
            let err = fmt_err!(
                InvalidLayout,
                "null job handle in nativeSpillBufferedFinish"
            );
            err.into_cairo_exception().throw::<()>(env);
            return JNI_FALSE;
        }
        // SAFETY: handle returned by `nativeSpillBufferedStart`.
        let res = unsafe { AsyncJob::finish::<ParquetResult<()>>(job_ptr) };
        match res {
            Ok(Ok(())) => JNI_TRUE,
            Ok(Err(mut err)) => {
                err.add_context("error in ParquetPartitionSink.nativeSpillBuffered");
                err.into_cairo_exception().throw::<()>(env);
                JNI_FALSE
            }
            Err(()) => {
                let err = fmt_err!(InvalidLayout, "panic inside direct parquet spill worker");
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

            let res = sink
                .flush_partition_chunk(
                    0,
                    data_path.to_str().unwrap(),
                    META_FD_CREATE_BESIDE_DATA,
                    &[],
                    opts,
                    chunk == 3,
                    None,
                )
                .unwrap();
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
        sink.flush_partition_chunk(
            0,
            data_path.to_str().unwrap(),
            META_FD_CREATE_BESIDE_DATA,
            &[],
            opts,
            false,
            None,
        )
        .unwrap();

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
    fn test_async_job_polls_and_honors_native_cancel_flag() {
        let cancel = AtomicBool::new(false);
        let cancel_addr = (&cancel as *const AtomicBool) as usize;
        let job = AsyncJob::start(move || -> u64 {
            let flag = unsafe { cancel_flag_from_addr(cancel_addr) }.unwrap();
            let mut spins = 0u64;
            while !flag.load(Ordering::Acquire) && spins < 1_000_000 {
                std::hint::spin_loop();
                spins += 1;
                if spins.is_multiple_of(1_000) {
                    std::thread::yield_now();
                }
            }
            spins
        });
        cancel.store(true, Ordering::Release);
        while !unsafe { (*job).poll(5) } {}
        let spins = unsafe { AsyncJob::finish::<u64>(job) }.unwrap();
        assert!(spins < 1_000_000);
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
            sink.configure_spill(spill_dir.to_path_buf(), spill_threshold_bytes, w as u32);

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
        // Ensure `num_parts >= POOL.current_num_threads()` with a heavily skewed partition placed
        // in the middle of `part_ts_order` so LPT reorders it to t=0 while preserving `out_pos`.
        let num_parts = POOL.current_num_threads().max(4) + 4;
        let mut part_row_counts = vec![120usize; num_parts];
        let heavy_idx = num_parts / 2;
        part_row_counts[heavy_idx] = 10_500;
        part_row_counts[num_parts - 1] = 2_400;
        compare_parquet_and_native_parallel_vs_serial(&part_row_counts, 4_096);
    }

    #[test]
    fn test_spilled_single_partition_parallel_columns_matches_serial_multi_chunk() {
        // Single partition (`num_parts == 1`) with > 65_536 rows so:
        // - Both Parquet and Native enter `POOL.install` for 1-partition full-core column execution.
        // - Native hits >= 2 streaming chunks (exercising multi-chunk Varchar/String/Binary offset
        //   shifting under parallel column execution).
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
            let (handles, by_part_ts) = finalize_workers_to_spill_runs(&mut workers, None).unwrap();
            drop(workers);

            let dest_strs: Vec<String> = (0..2)
                .map(|p| {
                    out_dir
                        .join(format!("p{p}.parquet"))
                        .to_string_lossy()
                        .into_owned()
                })
                .collect();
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
            let err = encode_spilled_runs_parquet(
                &alloc,
                "cancel_pq",
                &fx.specs,
                0,
                &handles,
                by_part_ts,
                &fx.part_ts_order,
                Some(&fx.worker_sym_remaps),
                &targets,
                &[sym_desc],
                opts,
                false,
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

        // 1. Standard encode_all_partitions path with AUTO.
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
            let target = PartitionEncodeTarget {
                partition_idx: 0,
                parquet_meta_fd: -1,
                dest_path_ptr: out_str.as_ptr() as u64,
                dest_path_len: out_str.len() as i32,
                _pad: 0,
            };
            let res = sink
                .encode_all_partitions(&[target], &[], opts_auto, None)
                .unwrap();
            assert_eq!(res[0].row_count, n as i64);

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
                "smooth_dbl must use BYTE_STREAM_SPLIT in direct_sink under AUTO"
            );
        }

        // 2. Streaming flush_stream_chunk path with AUTO(3).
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
            let res = sink
                .flush_partition_chunk(0, &out_str, -1, &[], opts_auto3, true, None)
                .unwrap();
            assert_eq!(res.row_count, n as i64);

            let bytes = std::fs::read(&out_path).unwrap();
            let meta = parquet2::read::read_metadata(&mut std::io::Cursor::new(&bytes)).unwrap();
            let cols = meta.row_groups[0].columns();
            assert_eq!(cols[0].compression(), Pq2Compression::Lz4Raw);
            assert_eq!(cols[1].compression(), Pq2Compression::Lz4Raw);
            assert_eq!(cols[2].compression(), Pq2Compression::Zstd);
            assert_eq!(cols[3].compression(), Pq2Compression::Lz4Raw);
        }

        // 3. Spilled multi-worker merge path (encode_spilled_runs_parquet) with AUTO.
        {
            let spill_dir = tmp.path().join("auto_spill");
            let out_dir = tmp.path().join("auto_spill_out");
            std::fs::create_dir_all(&out_dir).unwrap();
            let (mut workers, fx) =
                build_spilled_workers(&alloc, &spill_dir, 16 * 1024 * 1024, 2, &[2_000, 2_000]);
            let (handles, by_part_ts) = finalize_workers_to_spill_runs(&mut workers, None).unwrap();
            drop(workers);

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
            let results = encode_spilled_runs_parquet(
                &alloc,
                "auto_spilled",
                &fx.specs,
                0,
                &handles,
                by_part_ts,
                &fx.part_ts_order,
                Some(&fx.worker_sym_remaps),
                &targets,
                &[sym_desc],
                opts_auto,
                false,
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
}
