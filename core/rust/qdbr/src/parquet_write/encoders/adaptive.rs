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

//! General-purpose whole-row-group adaptive encoding selector for non-dictionary
//! `DEFAULT`-encoded columns (`DELTA_BINARY_PACKED` for integers/timestamps/dates/IPv4/geohashes,
//! and `BYTE_STREAM_SPLIT` for compressed floating-point columns).
//!
//! Invoked only after the 3-stage adaptive `RLE_DICTIONARY` selector rejects a column chunk
//! (high-cardinality columns) and only when the user has not specified an explicit per-column
//! encoding override in `ParquetEncodingConfig`.

use std::cell::RefCell;
use std::simd::cmp::SimdPartialEq;
use std::simd::num::SimdInt;
use std::simd::Simd;

use num_traits::AsPrimitive;
use parquet2::compression::{compress, CompressionOptions, GzipLevel, ZstdLevel};
use parquet2::encoding::Encoding;
use parquet2::schema::types::{PhysicalType, PrimitiveType};
use qdb_core::col_type::{nulls, ColumnTypeTag};

use crate::kernel::simd::{dispatch, Simd as Isa, SimdTask, Tier};
use crate::parquet_write::encoders::byte_stream_split;
use crate::parquet_write::encoders::helpers::partition_chunk_slice;
use crate::parquet_write::schema::Column;
use crate::parquet_write::util::transmute_slice;
use crate::parquet_write::{GeoByte, GeoInt, GeoLong, GeoShort, IPv4, Nullable};

/// Minimum logical row count for adaptive `DELTA_BINARY_PACKED` (one full 128-value Parquet block).
pub const ADAPTIVE_DELTA_MIN_ROWS: usize = 128;

/// Minimum logical row count for adaptive `BYTE_STREAM_SPLIT`.
pub const ADAPTIVE_BSS_MIN_ROWS: usize = 256;

/// Parquet `DELTA_BINARY_PACKED` block size in non-null values (4 mini-blocks x 32 values).
const DELTA_BLOCK_VALUES: usize = 128;
const DELTA_MINI_BLOCKS: usize = 4;
const DELTA_MINI_BLOCK_VALUES: usize = DELTA_BLOCK_VALUES / DELTA_MINI_BLOCKS;

/// Number of evenly-spaced sample windows across the row group for the delta probe.
const DELTA_PROBE_WINDOWS: usize = 8;

/// Hard cap on total logical rows scanned by the delta probe (bounds O(1) cost on 99%-NULL columns).
const DELTA_PROBE_MAX_SCAN_ROWS: usize = 4_096;

/// Minimum non-null deltas inside a single sampled window for its bit-width estimate to count.
const DELTA_MIN_WINDOW_DELTAS: usize = 16;

/// Minimum total non-null deltas across all sampled windows before enabling `DELTA_BINARY_PACKED`.
const DELTA_MIN_TOTAL_DELTAS: usize = 32;

/// Approximate per-block header overhead in bits (zigzag `min_delta` varint + 4 bit-width bytes).
const DELTA_BLOCK_HEADER_BITS: usize = 64;

/// Maximum average bit-width for general `Int64` (`Long` / `GeoLong`) `DELTA_BINARY_PACKED`
/// (requires >= 50% raw byte savings over 64-bit `PLAIN` before paying delta bit-unpacking).
const DELTA_MAX_AVG_BITS_I64: usize = 32;

/// Maximum average bit-width for temporal `Int64` (`Timestamp` / `Date`) `DELTA_BINARY_PACKED`.
/// Microsecond timestamps correlated with the designated timestamp (e.g., timezone-shifted local
/// timestamps +/-12h or device/client clocks with occasional dirty outliers) stay well below
/// 48 bits (>= 25% guaranteed raw byte savings over 64-bit `PLAIN`), whereas random 64-bit values
/// average 63-64 bits.
const DELTA_MAX_AVG_BITS_TEMPORAL_I64: usize = 48;

/// Number of contiguous sample windows for the floating-point `BYTE_STREAM_SPLIT` compression probe.
const BSS_PROBE_WINDOWS: usize = 4;

/// Maximum total non-null floating-point values sampled (2048 * 8B = 16 KiB, L1D-resident).
const BSS_PROBE_TARGET_VALUES: usize = 2_048;

/// Hard cap on logical rows scanned while gathering non-null float samples.
const BSS_PROBE_MAX_SCAN_ROWS: usize = 8_192;

/// Minimum non-null float samples required before deciding `BYTE_STREAM_SPLIT`.
const BSS_PROBE_MIN_VALUES: usize = 128;

/// Required compressed size ratio (`split_len * 100 <= plain_len * BSS_MAX_RATIO_PCT`, i.e. >= 15% smaller).
/// Keeps uniform `[0, 1)` random floats (~11-13% exponent-only savings under LZ4) on zero-copy PLAIN
/// while telemetry/financial/sensor floats (30-90% savings) always choose BYTE_STREAM_SPLIT.
const BSS_MAX_RATIO_PCT: usize = 85;

/// Select a non-dictionary adaptive encoding (`DELTA_BINARY_PACKED` or `BYTE_STREAM_SPLIT`)
/// for a high-cardinality `DEFAULT`-encoded column chunk after `RLE_DICTIONARY` was rejected.
///
/// Returns `Some(Encoding::DeltaBinaryPacked)` or `Some(Encoding::ByteStreamSplit)` when the
/// encoding clearly beats `PLAIN`, or `None` to keep the baseline encoding (`PLAIN` /
/// `DELTA_LENGTH_BYTE_ARRAY`).
#[allow(clippy::too_many_arguments)]
pub(crate) fn select_non_dict_encoding(
    pt: &PrimitiveType,
    column_tag: ColumnTypeTag,
    columns: &[Column],
    first_partition_start: usize,
    last_partition_end: usize,
    total_rows: usize,
    compression: CompressionOptions,
    min_compression_ratio: f64,
    allow_byte_stream_split: bool,
) -> Option<Encoding> {
    let delta_ok = match (pt.physical_type, column_tag) {
        (
            PhysicalType::Int64,
            ColumnTypeTag::Long | ColumnTypeTag::Date | ColumnTypeTag::Timestamp,
        ) => {
            let max_avg_bits = match column_tag {
                ColumnTypeTag::Timestamp | ColumnTypeTag::Date => DELTA_MAX_AVG_BITS_TEMPORAL_I64,
                _ => DELTA_MAX_AVG_BITS_I64,
            };
            let tier = Tier::detect();
            should_use_delta_with::<i64>(
                columns,
                first_partition_start,
                last_partition_end,
                total_rows,
                max_avg_bits,
                |slice, state, _| {
                    dispatch(
                        tier,
                        DeltaSliceI64Task { slice, state, max_deltas: DELTA_BLOCK_VALUES },
                    )
                },
            )
        }
        (PhysicalType::Int64, ColumnTypeTag::GeoLong) => {
            should_use_delta_generic::<GeoLong, i64, false>(
                columns,
                first_partition_start,
                last_partition_end,
                total_rows,
                DELTA_MAX_AVG_BITS_I64,
            )
        }
        (PhysicalType::Int32, ColumnTypeTag::Int) => {
            let tier = Tier::detect();
            should_use_delta_with::<i32>(
                columns,
                first_partition_start,
                last_partition_end,
                total_rows,
                16,
                |slice, state, _| {
                    dispatch(
                        tier,
                        DeltaSliceI32Task { slice, state, max_deltas: DELTA_BLOCK_VALUES },
                    )
                },
            )
        }
        (PhysicalType::Int32, ColumnTypeTag::IPv4) => should_use_delta_generic::<IPv4, i32, true>(
            columns,
            first_partition_start,
            last_partition_end,
            total_rows,
            16,
        ),
        (PhysicalType::Int32, ColumnTypeTag::GeoInt) => {
            should_use_delta_generic::<GeoInt, i32, true>(
                columns,
                first_partition_start,
                last_partition_end,
                total_rows,
                16,
            )
        }
        (PhysicalType::Int32, ColumnTypeTag::Short) => should_use_delta_generic::<i16, i32, true>(
            columns,
            first_partition_start,
            last_partition_end,
            total_rows,
            8,
        ),
        (PhysicalType::Int32, ColumnTypeTag::Char) => should_use_delta_generic::<u16, i32, true>(
            columns,
            first_partition_start,
            last_partition_end,
            total_rows,
            8,
        ),
        (PhysicalType::Int32, ColumnTypeTag::GeoShort) => {
            should_use_delta_generic::<GeoShort, i32, true>(
                columns,
                first_partition_start,
                last_partition_end,
                total_rows,
                8,
            )
        }
        (PhysicalType::Int32, ColumnTypeTag::Byte) => should_use_delta_generic::<i8, i32, true>(
            columns,
            first_partition_start,
            last_partition_end,
            total_rows,
            4,
        ),
        (PhysicalType::Int32, ColumnTypeTag::GeoByte) => {
            should_use_delta_generic::<GeoByte, i32, true>(
                columns,
                first_partition_start,
                last_partition_end,
                total_rows,
                4,
            )
        }
        (PhysicalType::Float, ColumnTypeTag::Float) => {
            if !allow_byte_stream_split {
                return None;
            }
            let probe_codec = probe_compression_codec(compression)?;
            return should_use_bss::<f32>(
                columns,
                first_partition_start,
                last_partition_end,
                total_rows,
                probe_codec,
                min_compression_ratio,
            )
            .then_some(Encoding::ByteStreamSplit);
        }
        (PhysicalType::Double, ColumnTypeTag::Double) => {
            if !allow_byte_stream_split {
                return None;
            }
            let probe_codec = probe_compression_codec(compression)?;
            return should_use_bss::<f64>(
                columns,
                first_partition_start,
                last_partition_end,
                total_rows,
                probe_codec,
                min_compression_ratio,
            )
            .then_some(Encoding::ByteStreamSplit);
        }
        _ => return None,
    };
    delta_ok.then_some(Encoding::DeltaBinaryPacked)
}

/// Maps the column's effective compression codec to a fast bounded-effort probe codec,
/// or returns `None` when compression is disabled (where `BYTE_STREAM_SPLIT` provides zero
/// size benefit).
#[inline]
fn probe_compression_codec(compression: CompressionOptions) -> Option<CompressionOptions> {
    match compression {
        CompressionOptions::Uncompressed | CompressionOptions::Lzo | CompressionOptions::Lz4 => {
            None
        }
        CompressionOptions::Lz4Raw => Some(CompressionOptions::Lz4Raw),
        CompressionOptions::Snappy => Some(CompressionOptions::Snappy),
        CompressionOptions::Zstd(_) => Some(CompressionOptions::Zstd(ZstdLevel::try_new(1).ok())),
        CompressionOptions::Gzip(level) => {
            // Gzip level 0 stores uncompressed bytes with deflate framing; skip BSS.
            if level.is_some_and(|l| l.compression_level() == 0) {
                return None;
            }
            Some(CompressionOptions::Gzip(GzipLevel::try_new(1).ok()))
        }
        CompressionOptions::Brotli(_) => {
            // Zstd(1) models LZ77 + entropy coding accurately at a fraction of Brotli probe latency.
            Some(CompressionOptions::Zstd(ZstdLevel::try_new(1).ok()))
        }
    }
}

/// Computes up to `max_windows` evenly-spaced window start positions across `0..total_rows`.
#[inline]
fn compute_window_starts<const MAX_W: usize>(
    total_rows: usize,
    window_len: usize,
) -> ([usize; MAX_W], usize) {
    let mut starts = [0usize; MAX_W];
    if total_rows == 0 || window_len == 0 {
        return (starts, 0);
    }
    if total_rows <= window_len * MAX_W {
        let mut count = 0usize;
        let mut pos = 0usize;
        while pos < total_rows && count < MAX_W {
            starts[count] = pos;
            count += 1;
            pos += window_len;
        }
        return (starts, count);
    }
    let span = total_rows - window_len;
    for (w, slot) in starts.iter_mut().enumerate() {
        *slot = if MAX_W == 1 {
            0
        } else {
            w * span / (MAX_W - 1)
        };
    }
    (starts, MAX_W)
}

/// Logical data segment (skipping leading `column_top` nulls) covering `[data_start, data_end)`.
#[derive(Clone, Copy)]
struct LogicalSegment<'a, T> {
    logical_start: usize,
    logical_end: usize,
    slice: &'a [T],
}

/// Collects typed non-top data segments across 1..N partitions for fast window slicing.
fn collect_typed_segments<'a, T>(
    columns: &'a [Column],
    first_partition_start: usize,
    last_partition_end: usize,
) -> Vec<LogicalSegment<'a, T>> {
    let num_partitions = columns.len();
    let mut segments = Vec::with_capacity(num_partitions);
    let mut logical_pos = 0usize;
    for (part_idx, column) in columns.iter().enumerate() {
        let chunk = partition_chunk_slice(
            part_idx,
            num_partitions,
            column,
            first_partition_start,
            last_partition_end,
        );
        let data_len = chunk.upper_bound - chunk.lower_bound;
        let data_start = logical_pos + chunk.adjusted_column_top;
        let data_end = data_start + data_len;
        if data_len > 0 {
            // SAFETY: Column primary_data originates from page-aligned JNI/Java buffers of valid `T`.
            let typed: &[T] = unsafe { transmute_slice(column.primary_data) };
            segments.push(LogicalSegment {
                logical_start: data_start,
                logical_end: data_end,
                slice: &typed[chunk.lower_bound..chunk.upper_bound],
            });
        }
        logical_pos = data_end;
    }
    segments
}

/// Calls `f` on each contiguous typed sub-slice overlapping logical rows `[range_start, range_end)`.
#[inline]
fn visit_range_slices<T>(
    segments: &[LogicalSegment<'_, T>],
    range_start: usize,
    range_end: usize,
    mut f: impl FnMut(&[T]) -> bool,
) {
    for seg in segments {
        if seg.logical_end <= range_start {
            continue;
        }
        if seg.logical_start >= range_end {
            break;
        }
        let lo = range_start.saturating_sub(seg.logical_start);
        let hi = range_end.min(seg.logical_end) - seg.logical_start;
        if lo < hi && !f(&seg.slice[lo..hi]) {
            break;
        }
    }
}

// ============================================================================
// SIMD Delta Probe (i64 / i32) + Generic Integer Delta Probe
// ============================================================================

#[derive(Clone, Copy)]
struct DeltaWindowState {
    has_prev: bool,
    prev: i64,
    min_delta: i64,
    /// Per-32-value mini-block maximum delta (mirrors Parquet `block_size=128, mini_blocks=4`).
    mb_max: [i64; DELTA_MINI_BLOCKS],
    mb_count: [u8; DELTA_MINI_BLOCKS],
    deltas: usize,
}

impl DeltaWindowState {
    #[inline(always)]
    fn new() -> Self {
        Self {
            has_prev: false,
            prev: 0,
            min_delta: i64::MAX,
            mb_max: [i64::MIN; DELTA_MINI_BLOCKS],
            mb_count: [0; DELTA_MINI_BLOCKS],
            deltas: 0,
        }
    }

    #[inline(always)]
    fn push_value<const WRAP32: bool>(&mut self, val: i64) {
        if self.has_prev {
            let delta = if WRAP32 {
                ((val as i32).wrapping_sub(self.prev as i32)) as i64
            } else {
                val.wrapping_sub(self.prev)
            };
            self.min_delta = self.min_delta.min(delta);
            let mb = self.deltas / DELTA_MINI_BLOCK_VALUES;
            if mb < DELTA_MINI_BLOCKS {
                self.mb_max[mb] = self.mb_max[mb].max(delta);
                self.mb_count[mb] += 1;
            }
            self.deltas += 1;
        } else {
            self.has_prev = true;
        }
        self.prev = val;
    }

    /// Exact packed bit cost of this 128-delta window under Parquet's `4 x 32` mini-block layout
    /// (excluding the fixed per-block header added by the caller).
    #[inline(always)]
    fn total_payload_bits(&self) -> usize {
        if self.deltas == 0 {
            return 0;
        }
        let mut bits = 0usize;
        for mb in 0..DELTA_MINI_BLOCKS {
            let cnt = self.mb_count[mb] as usize;
            if cnt == 0 {
                continue;
            }
            let span = self.mb_max[mb].wrapping_sub(self.min_delta) as u64;
            let bw = if span == 0 {
                0
            } else {
                (64 - span.leading_zeros()) as usize
            };
            bits += cnt * bw;
        }
        bits
    }
}

struct DeltaSliceI64Task<'a> {
    slice: &'a [i64],
    state: DeltaWindowState,
    max_deltas: usize,
}

impl SimdTask for DeltaSliceI64Task<'_> {
    type Output = (DeltaWindowState, usize);

    #[inline(always)]
    fn run<S: Isa>(self, _simd: S) -> (DeltaWindowState, usize) {
        let Self { slice, mut state, max_deltas } = self;
        let mut idx = 0usize;
        let len = slice.len();

        // Peel until we have a first non-null value so every SIMD chunk computes 8 genuine deltas.
        while !state.has_prev && idx < len {
            let v = slice[idx];
            idx += 1;
            if v != nulls::LONG {
                state.has_prev = true;
                state.prev = v;
            }
        }
        if !state.has_prev || state.deltas >= max_deltas {
            return (state, idx);
        }

        let null_v = Simd::<i64, 8>::splat(nulls::LONG);

        while idx + 8 <= len && state.deltas + 8 <= max_deltas {
            let mb = state.deltas / DELTA_MINI_BLOCK_VALUES;
            let mb_rem = DELTA_MINI_BLOCK_VALUES - (state.deltas % DELTA_MINI_BLOCK_VALUES);
            if mb_rem < 8 {
                // Scalar peel up to the next 32-value mini-block boundary so every SIMD vector
                // belongs to a single mini-block.
                let v = slice[idx];
                idx += 1;
                if v != nulls::LONG {
                    state.push_value::<false>(v);
                }
                continue;
            }

            let chunk: [i64; 8] = [
                slice[idx],
                slice[idx + 1],
                slice[idx + 2],
                slice[idx + 3],
                slice[idx + 4],
                slice[idx + 5],
                slice[idx + 6],
                slice[idx + 7],
            ];
            let cur = Simd::<i64, 8>::from_array(chunk);
            if cur.simd_ne(null_v).all() {
                let prev_arr = [
                    state.prev, chunk[0], chunk[1], chunk[2], chunk[3], chunk[4], chunk[5],
                    chunk[6],
                ];
                let deltas = cur - Simd::<i64, 8>::from_array(prev_arr);
                state.min_delta = state.min_delta.min(deltas.reduce_min());
                state.mb_max[mb] = state.mb_max[mb].max(deltas.reduce_max());
                state.mb_count[mb] += 8;
                state.prev = chunk[7];
                state.deltas += 8;
                idx += 8;
            } else {
                for &v in &chunk {
                    idx += 1;
                    if v != nulls::LONG {
                        state.push_value::<false>(v);
                        if state.deltas >= max_deltas {
                            return (state, idx);
                        }
                    }
                }
            }
        }

        while idx < len && state.deltas < max_deltas {
            let v = slice[idx];
            idx += 1;
            if v != nulls::LONG {
                state.push_value::<false>(v);
            }
        }
        (state, idx)
    }
}

struct DeltaSliceI32Task<'a> {
    slice: &'a [i32],
    state: DeltaWindowState,
    max_deltas: usize,
}

impl SimdTask for DeltaSliceI32Task<'_> {
    type Output = (DeltaWindowState, usize);

    #[inline(always)]
    fn run<S: Isa>(self, _simd: S) -> (DeltaWindowState, usize) {
        let Self { slice, mut state, max_deltas } = self;
        let mut idx = 0usize;
        let len = slice.len();

        while !state.has_prev && idx < len {
            let v = slice[idx];
            idx += 1;
            if v != nulls::INT {
                state.has_prev = true;
                state.prev = v as i64;
            }
        }
        if !state.has_prev || state.deltas >= max_deltas {
            return (state, idx);
        }

        let null_v = Simd::<i32, 16>::splat(nulls::INT);

        while idx + 16 <= len && state.deltas + 16 <= max_deltas {
            let mb = state.deltas / DELTA_MINI_BLOCK_VALUES;
            let mb_rem = DELTA_MINI_BLOCK_VALUES - (state.deltas % DELTA_MINI_BLOCK_VALUES);
            if mb_rem < 16 {
                let v = slice[idx];
                idx += 1;
                if v != nulls::INT {
                    state.push_value::<true>(v as i64);
                }
                continue;
            }

            let mut chunk = [0i32; 16];
            chunk.copy_from_slice(&slice[idx..idx + 16]);
            let cur = Simd::<i32, 16>::from_array(chunk);
            if cur.simd_ne(null_v).all() {
                let mut prev_arr = [0i32; 16];
                prev_arr[0] = state.prev as i32;
                prev_arr[1..16].copy_from_slice(&chunk[0..15]);
                let deltas = cur - Simd::<i32, 16>::from_array(prev_arr);
                state.min_delta = state.min_delta.min(deltas.reduce_min() as i64);
                state.mb_max[mb] = state.mb_max[mb].max(deltas.reduce_max() as i64);
                state.mb_count[mb] += 16;
                state.prev = chunk[15] as i64;
                state.deltas += 16;
                idx += 16;
            } else {
                for &v in &chunk {
                    idx += 1;
                    if v != nulls::INT {
                        state.push_value::<true>(v as i64);
                        if state.deltas >= max_deltas {
                            return (state, idx);
                        }
                    }
                }
            }
        }

        while idx < len && state.deltas < max_deltas {
            let v = slice[idx];
            idx += 1;
            if v != nulls::INT {
                state.push_value::<true>(v as i64);
            }
        }
        (state, idx)
    }
}

fn should_use_delta_with<T: Copy>(
    columns: &[Column],
    first_partition_start: usize,
    last_partition_end: usize,
    total_rows: usize,
    max_avg_bits: usize,
    mut scan_slice: impl FnMut(&[T], DeltaWindowState, usize) -> (DeltaWindowState, usize),
) -> bool {
    if total_rows < ADAPTIVE_DELTA_MIN_ROWS {
        return false;
    }
    let segments = collect_typed_segments::<T>(columns, first_partition_start, last_partition_end);
    if segments.is_empty() {
        return false;
    }
    let (starts, win_count) =
        compute_window_starts::<DELTA_PROBE_WINDOWS>(total_rows, DELTA_BLOCK_VALUES);
    let max_per_window_scan = DELTA_PROBE_MAX_SCAN_ROWS / win_count.max(1);

    let mut total_deltas = 0usize;
    let mut total_weighted_bits = 0usize;
    let mut scanned = 0usize;

    for (w, &win_start) in starts[..win_count].iter().enumerate() {
        if scanned >= DELTA_PROBE_MAX_SCAN_ROWS {
            break;
        }
        let next_start = if w + 1 < win_count {
            starts[w + 1]
        } else {
            total_rows
        };
        let scan_end = next_start
            .min(win_start + max_per_window_scan)
            .min(total_rows);
        let mut state = DeltaWindowState::new();
        visit_range_slices(&segments, win_start, scan_end, |slice| {
            let remaining_budget = DELTA_PROBE_MAX_SCAN_ROWS.saturating_sub(scanned);
            let (next_state, consumed) = scan_slice(slice, state, remaining_budget);
            state = next_state;
            scanned += consumed;
            state.deltas < DELTA_BLOCK_VALUES && scanned < DELTA_PROBE_MAX_SCAN_ROWS
        });
        if state.deltas >= DELTA_MIN_WINDOW_DELTAS {
            total_deltas += state.deltas;
            total_weighted_bits += state.total_payload_bits() + DELTA_BLOCK_HEADER_BITS;
        }
    }

    total_deltas >= DELTA_MIN_TOTAL_DELTAS && total_weighted_bits <= total_deltas * max_avg_bits
}

fn should_use_delta_generic<T, P, const WRAP32: bool>(
    columns: &[Column],
    first_partition_start: usize,
    last_partition_end: usize,
    total_rows: usize,
    max_avg_bits: usize,
) -> bool
where
    T: Nullable + AsPrimitive<P> + Copy,
    P: AsPrimitive<i64> + Copy + 'static,
{
    should_use_delta_with::<T>(
        columns,
        first_partition_start,
        last_partition_end,
        total_rows,
        max_avg_bits,
        |slice, mut state, budget| {
            let mut consumed = 0usize;
            for &raw in slice {
                consumed += 1;
                if !raw.is_null() {
                    let pv: P = raw.as_();
                    state.push_value::<WRAP32>(pv.as_());
                    if state.deltas >= DELTA_BLOCK_VALUES {
                        break;
                    }
                }
                if consumed >= budget {
                    break;
                }
            }
            (state, consumed)
        },
    )
}

// ============================================================================
// Bounded-Sample Floating-Point BYTE_STREAM_SPLIT Compression Probe
// ============================================================================

trait BssProbeFloat: Copy {
    fn is_nan_val(self) -> bool;
    fn encode_bss_bytes(plain_bytes: &[u8], out: &mut Vec<u8>);
}

impl BssProbeFloat for f32 {
    #[inline(always)]
    fn is_nan_val(self) -> bool {
        self.is_nan()
    }

    #[inline]
    fn encode_bss_bytes(plain_bytes: &[u8], out: &mut Vec<u8>) {
        byte_stream_split::encode_bytes_f32(plain_bytes, out);
    }
}

impl BssProbeFloat for f64 {
    #[inline(always)]
    fn is_nan_val(self) -> bool {
        self.is_nan()
    }

    #[inline]
    fn encode_bss_bytes(plain_bytes: &[u8], out: &mut Vec<u8>) {
        byte_stream_split::encode_bytes_f64(plain_bytes, out);
    }
}

fn should_use_bss<T: BssProbeFloat>(
    columns: &[Column],
    first_partition_start: usize,
    last_partition_end: usize,
    total_rows: usize,
    probe_codec: CompressionOptions,
    min_compression_ratio: f64,
) -> bool {
    if total_rows < ADAPTIVE_BSS_MIN_ROWS {
        return false;
    }
    let segments = collect_typed_segments::<T>(columns, first_partition_start, last_partition_end);
    if segments.is_empty() {
        return false;
    }
    let per_window_target = BSS_PROBE_TARGET_VALUES / BSS_PROBE_WINDOWS;
    let (starts, win_count) =
        compute_window_starts::<BSS_PROBE_WINDOWS>(total_rows, per_window_target);
    let max_per_window_scan = BSS_PROBE_MAX_SCAN_ROWS / win_count.max(1);

    let mut sampled: Vec<T> = Vec::with_capacity(BSS_PROBE_TARGET_VALUES);
    let mut scanned = 0usize;
    for (w, &win_start) in starts[..win_count].iter().enumerate() {
        if sampled.len() >= BSS_PROBE_TARGET_VALUES || scanned >= BSS_PROBE_MAX_SCAN_ROWS {
            break;
        }
        let next_start = if w + 1 < win_count {
            starts[w + 1]
        } else {
            total_rows
        };
        let scan_end = next_start
            .min(win_start + max_per_window_scan)
            .min(total_rows);
        let window_limit = (sampled.len() + per_window_target).min(BSS_PROBE_TARGET_VALUES);
        visit_range_slices(&segments, win_start, scan_end, |slice| {
            for &v in slice {
                scanned += 1;
                if !v.is_nan_val() {
                    sampled.push(v);
                    if sampled.len() >= window_limit {
                        return false;
                    }
                }
                if scanned >= BSS_PROBE_MAX_SCAN_ROWS {
                    return false;
                }
            }
            true
        });
    }

    if sampled.len() < BSS_PROBE_MIN_VALUES {
        return false;
    }

    // SAFETY: Contiguous `&[T]` (`f32`/`f64`) viewed as initialized little-endian bytes (`u8` align 1).
    let plain_bytes = unsafe {
        std::slice::from_raw_parts(
            sampled.as_ptr() as *const u8,
            std::mem::size_of_val(sampled.as_slice()),
        )
    };
    let mut split_bytes = Vec::with_capacity(plain_bytes.len());
    T::encode_bss_bytes(plain_bytes, &mut split_bytes);

    compare_compressed_sample(
        plain_bytes,
        &split_bytes,
        probe_codec,
        min_compression_ratio,
    )
}

#[inline]
fn bss_sample_wins(
    raw_len: usize,
    plain_compressed: usize,
    split_compressed: usize,
    min_compression_ratio: f64,
) -> bool {
    if plain_compressed == 0 || split_compressed == 0 {
        return false;
    }
    // Reject BYTE_STREAM_SPLIT if the page compressor would discard the compressed output
    // for falling below `min_compression_ratio`, which would emit uncompressed split pages.
    if min_compression_ratio > 1.0
        && (raw_len as f64) < (split_compressed as f64) * min_compression_ratio
    {
        return false;
    }
    let effective_plain = if min_compression_ratio > 1.0
        && (raw_len as f64) < (plain_compressed as f64) * min_compression_ratio
    {
        raw_len
    } else {
        plain_compressed
    };
    split_compressed.saturating_mul(100) <= effective_plain.saturating_mul(BSS_MAX_RATIO_PCT)
}

struct ZstdProbeState {
    compressor: zstd::bulk::Compressor<'static>,
    scratch: Vec<u8>,
}

thread_local! {
    static ZSTD_PROBE_STATE: RefCell<Option<ZstdProbeState>> = const { RefCell::new(None) };
}

fn compare_compressed_sample(
    plain_bytes: &[u8],
    split_bytes: &[u8],
    probe_codec: CompressionOptions,
    min_compression_ratio: f64,
) -> bool {
    if matches!(probe_codec, CompressionOptions::Zstd(_)) {
        return ZSTD_PROBE_STATE.with(|cell| {
            let mut guard = cell.borrow_mut();
            let state = match guard.as_mut() {
                Some(s) => s,
                None => match zstd::bulk::Compressor::new(1) {
                    Ok(compressor) => {
                        guard.insert(ZstdProbeState { compressor, scratch: Vec::new() })
                    }
                    Err(_) => return false,
                },
            };
            let bound = zstd::zstd_safe::compress_bound(plain_bytes.len().max(split_bytes.len()));
            if state.scratch.capacity() < bound {
                state.scratch.clear();
                state.scratch.reserve(bound);
            }
            let Ok(plain_compressed) = state
                .compressor
                .compress_to_buffer(plain_bytes, &mut state.scratch)
            else {
                return false;
            };
            let Ok(split_compressed) = state
                .compressor
                .compress_to_buffer(split_bytes, &mut state.scratch)
            else {
                return false;
            };
            bss_sample_wins(
                split_bytes.len(),
                plain_compressed,
                split_compressed,
                min_compression_ratio,
            )
        });
    }

    let mut comp_buf = Vec::with_capacity(plain_bytes.len() + 64);
    if compress(probe_codec, plain_bytes, &mut comp_buf).is_err() {
        return false;
    }
    let plain_compressed = comp_buf.len();
    comp_buf.clear();
    if compress(probe_codec, split_bytes, &mut comp_buf).is_err() {
        return false;
    }
    let split_compressed = comp_buf.len();
    bss_sample_wins(
        split_bytes.len(),
        plain_compressed,
        split_compressed,
        min_compression_ratio,
    )
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::parquet_write::schema::column_type_to_parquet_type;
    use crate::parquet_write::tests::make_column_with_top;
    use parquet2::schema::types::ParquetType;
    use qdb_core::col_type::ColumnType;

    fn pt_for(tag: ColumnTypeTag) -> PrimitiveType {
        match column_type_to_parquet_type(0, "c", ColumnType::new(tag, 0), false, false).unwrap() {
            ParquetType::PrimitiveType(pt) => pt,
            _ => panic!("expected primitive"),
        }
    }

    fn next_u64(state: &mut u64) -> u64 {
        let mut x = *state;
        x ^= x << 13;
        x ^= x >> 7;
        x ^= x << 17;
        *state = x;
        x
    }

    #[test]
    fn delta_probe_selects_monotonic_and_rejects_random_integers() {
        let n = 4_096usize;
        let mut rng = 0x1234_5678_9ABC_DEF0u64;

        // Monotonic timestamps (microseconds with jitter ~1ms -> bw ~11 bits <= 32)
        let mut ts_val = 1_700_000_000_000_000i64;
        let smooth_ts: Vec<i64> = (0..n)
            .map(|_| {
                ts_val += 500 + (next_u64(&mut rng) % 2_000) as i64;
                ts_val
            })
            .collect();
        let col = make_column_with_top("ts", ColumnTypeTag::Timestamp, &smooth_ts, 0, 0);
        assert_eq!(
            select_non_dict_encoding(
                &pt_for(ColumnTypeTag::Timestamp),
                ColumnTypeTag::Timestamp,
                &[col],
                0,
                n,
                n,
                CompressionOptions::Lz4Raw,
                0.0,
                true,
            ),
            Some(Encoding::DeltaBinaryPacked)
        );

        // Pre-1970 negative monotonic timestamps
        let neg_ts: Vec<i64> = (0..n)
            .map(|i| -1_000_000_000_000i64 + (i as i64) * 1_000)
            .collect();
        let col = make_column_with_top("ts", ColumnTypeTag::Timestamp, &neg_ts, 0, 0);
        assert_eq!(
            select_non_dict_encoding(
                &pt_for(ColumnTypeTag::Timestamp),
                ColumnTypeTag::Timestamp,
                &[col],
                0,
                n,
                n,
                CompressionOptions::Uncompressed,
                0.0,
                true,
            ),
            Some(Encoding::DeltaBinaryPacked)
        );

        // Uniform random i64 (WatchID-like) -> rejected (None -> PLAIN)
        let rand_i64: Vec<i64> = (0..n)
            .map(|_| {
                let v = next_u64(&mut rng) as i64;
                if v == i64::MIN {
                    0
                } else {
                    v
                }
            })
            .collect();
        let col = make_column_with_top("id", ColumnTypeTag::Long, &rand_i64, 0, 0);
        assert_eq!(
            select_non_dict_encoding(
                &pt_for(ColumnTypeTag::Long),
                ColumnTypeTag::Long,
                &[col],
                0,
                n,
                n,
                CompressionOptions::Lz4Raw,
                0.0,
                true,
            ),
            None
        );

        // Auto-increment INT with 25% NULLs -> selected
        let auto_i32: Vec<i32> = (0..n)
            .map(|i| if i % 4 == 0 { i32::MIN } else { i as i32 })
            .collect();
        let col = make_column_with_top("i", ColumnTypeTag::Int, &auto_i32, 0, 0);
        assert_eq!(
            select_non_dict_encoding(
                &pt_for(ColumnTypeTag::Int),
                ColumnTypeTag::Int,
                &[col],
                0,
                n,
                n,
                CompressionOptions::Lz4Raw,
                0.0,
                true,
            ),
            Some(Encoding::DeltaBinaryPacked)
        );

        // Random INT -> rejected
        let rand_i32: Vec<i32> = (0..n)
            .map(|_| {
                let v = next_u64(&mut rng) as i32;
                if v == i32::MIN {
                    0
                } else {
                    v
                }
            })
            .collect();
        let col = make_column_with_top("i", ColumnTypeTag::Int, &rand_i32, 0, 0);
        assert_eq!(
            select_non_dict_encoding(
                &pt_for(ColumnTypeTag::Int),
                ColumnTypeTag::Int,
                &[col],
                0,
                n,
                n,
                CompressionOptions::Lz4Raw,
                0.0,
                true,
            ),
            None
        );

        // All-NULL INT -> rejected
        let all_null = vec![i32::MIN; n];
        let col = make_column_with_top("i", ColumnTypeTag::Int, &all_null, 0, 0);
        assert_eq!(
            select_non_dict_encoding(
                &pt_for(ColumnTypeTag::Int),
                ColumnTypeTag::Int,
                &[col],
                0,
                n,
                n,
                CompressionOptions::Lz4Raw,
                0.0,
                true,
            ),
            None
        );

        // Below minimum row threshold (< 128) -> rejected
        let small: Vec<i64> = (0..127).collect();
        let col = make_column_with_top("l", ColumnTypeTag::Long, &small, 0, 0);
        assert_eq!(
            select_non_dict_encoding(
                &pt_for(ColumnTypeTag::Long),
                ColumnTypeTag::Long,
                &[col],
                0,
                127,
                127,
                CompressionOptions::Lz4Raw,
                0.0,
                true,
            ),
            None
        );
    }

    #[test]
    fn delta_probe_temporal_i64_selects_timezone_and_clock_skew_and_rejects_random_hashes() {
        let n = 4_096usize;
        let mut rng = 0x517C_C1B7_2722_0A95u64;
        let base_us = 1_700_000_000_000_000i64;

        // 1. Timezone-shifted microsecond TIMESTAMP (LocalEventTime-like: +/-12h offset -> ~37-38
        //    bit deltas, well above 32 bits yet <= 44-bit temporal threshold) -> DeltaBinaryPacked.
        let mut base = base_us;
        let tz_shifted_ts: Vec<i64> = (0..n)
            .map(|_| {
                base += 1_000 + (next_u64(&mut rng) % 5_000) as i64;
                let tz_hours = ((next_u64(&mut rng) % 25) as i64) - 12; // [-12h, +12h]
                base + tz_hours * 3_600_000_000
            })
            .collect();
        let col_tz =
            make_column_with_top("local_ts", ColumnTypeTag::Timestamp, &tz_shifted_ts, 0, 0);
        assert_eq!(
            select_non_dict_encoding(
                &pt_for(ColumnTypeTag::Timestamp),
                ColumnTypeTag::Timestamp,
                &[col_tz],
                0,
                n,
                n,
                CompressionOptions::Lz4Raw,
                0.0,
                false,
            ),
            Some(Encoding::DeltaBinaryPacked)
        );

        // 2. Client clock-skew microsecond TIMESTAMP (+/-3 days skew -> ~40-41 bit deltas) -> DeltaBinaryPacked.
        let mut base_skew = base_us;
        let skew_ts: Vec<i64> = (0..n)
            .map(|_| {
                base_skew += 500;
                let skew_us = ((next_u64(&mut rng) % 518_400_000_000) as i64) - 259_200_000_000;
                base_skew + skew_us
            })
            .collect();
        let col_skew = make_column_with_top("client_ts", ColumnTypeTag::Timestamp, &skew_ts, 0, 0);
        assert_eq!(
            select_non_dict_encoding(
                &pt_for(ColumnTypeTag::Timestamp),
                ColumnTypeTag::Timestamp,
                &[col_skew],
                0,
                n,
                n,
                CompressionOptions::Lz4Raw,
                0.0,
                false,
            ),
            Some(Encoding::DeltaBinaryPacked)
        );

        // 3. Correlated DATE column with ~37-bit millisecond delta span -> DeltaBinaryPacked.
        let col_date = make_column_with_top("d", ColumnTypeTag::Date, &tz_shifted_ts, 0, 0);
        assert_eq!(
            select_non_dict_encoding(
                &pt_for(ColumnTypeTag::Date),
                ColumnTypeTag::Date,
                &[col_date],
                0,
                n,
                n,
                CompressionOptions::Lz4Raw,
                0.0,
                false,
            ),
            Some(Encoding::DeltaBinaryPacked)
        );

        // 4. Same ~38-bit jitter pattern stored as general LONG stays PLAIN (32-bit threshold).
        let col_long_jitter =
            make_column_with_top("noisy_long", ColumnTypeTag::Long, &tz_shifted_ts, 0, 0);
        assert_eq!(
            select_non_dict_encoding(
                &pt_for(ColumnTypeTag::Long),
                ColumnTypeTag::Long,
                &[col_long_jitter],
                0,
                n,
                n,
                CompressionOptions::Lz4Raw,
                0.0,
                false,
            ),
            None
        );

        // 5. Random 64-bit hashes (URLHash / UserID -> ~63-64 bit deltas) stay PLAIN for BOTH
        //    Long and Timestamp tags.
        let rand_hashes: Vec<i64> = (0..n)
            .map(|_| {
                let v = next_u64(&mut rng) as i64;
                if v == i64::MIN {
                    1
                } else {
                    v
                }
            })
            .collect();
        let col_hash_long =
            make_column_with_top("url_hash", ColumnTypeTag::Long, &rand_hashes, 0, 0);
        assert_eq!(
            select_non_dict_encoding(
                &pt_for(ColumnTypeTag::Long),
                ColumnTypeTag::Long,
                &[col_hash_long],
                0,
                n,
                n,
                CompressionOptions::Lz4Raw,
                0.0,
                false,
            ),
            None
        );
        let col_hash_ts =
            make_column_with_top("rand_ts", ColumnTypeTag::Timestamp, &rand_hashes, 0, 0);
        assert_eq!(
            select_non_dict_encoding(
                &pt_for(ColumnTypeTag::Timestamp),
                ColumnTypeTag::Timestamp,
                &[col_hash_ts],
                0,
                n,
                n,
                CompressionOptions::Lz4Raw,
                0.0,
                false,
            ),
            None
        );
    }

    #[test]
    fn bss_probe_selects_smooth_compressed_floats_and_rejects_random_or_uncompressed() {
        let n = 4_096usize;
        let mut rng = 0xCAFE_BABE_DEAD_BEEFu64;

        // Smooth telemetry doubles (temperature / sensor around 21.5C with small drift)
        let smooth_f64: Vec<f64> = (0..n)
            .map(|i| {
                if i % 17 == 0 {
                    f64::NAN
                } else {
                    21.5 + (i as f64) * 0.00013 + ((next_u64(&mut rng) % 100) as f64) * 1e-6
                }
            })
            .collect();
        let col = make_column_with_top("d", ColumnTypeTag::Double, &smooth_f64, 0, 0);

        // Uncompressed MUST NOT choose BYTE_STREAM_SPLIT
        assert_eq!(
            select_non_dict_encoding(
                &pt_for(ColumnTypeTag::Double),
                ColumnTypeTag::Double,
                &[col],
                0,
                n,
                n,
                CompressionOptions::Uncompressed,
                0.0,
                true,
            ),
            None
        );

        // Disabled BSS gate MUST NOT choose BYTE_STREAM_SPLIT even on smooth compressed doubles
        assert_eq!(
            select_non_dict_encoding(
                &pt_for(ColumnTypeTag::Double),
                ColumnTypeTag::Double,
                &[col],
                0,
                n,
                n,
                CompressionOptions::Lz4Raw,
                0.0,
                false,
            ),
            None
        );

        // Compressed (LZ4_RAW, ZSTD, SNAPPY, GZIP) MUST choose BYTE_STREAM_SPLIT on smooth telemetry
        for codec in [
            CompressionOptions::Lz4Raw,
            CompressionOptions::Zstd(ZstdLevel::try_new(1).ok()),
            CompressionOptions::Snappy,
            CompressionOptions::Gzip(GzipLevel::try_new(6).ok()),
        ] {
            assert_eq!(
                select_non_dict_encoding(
                    &pt_for(ColumnTypeTag::Double),
                    ColumnTypeTag::Double,
                    &[col],
                    0,
                    n,
                    n,
                    codec,
                    0.0,
                    true,
                ),
                Some(Encoding::ByteStreamSplit),
                "expected ByteStreamSplit for smooth f64 under {codec:?}"
            );
        }

        // L2: A high `min_compression_ratio` that the split page cannot satisfy MUST reject
        // BYTE_STREAM_SPLIT so the writer never emits uncompressed split pages.
        assert_eq!(
            select_non_dict_encoding(
                &pt_for(ColumnTypeTag::Double),
                ColumnTypeTag::Double,
                &[col],
                0,
                n,
                n,
                CompressionOptions::Lz4Raw,
                50.0,
                true,
            ),
            None,
            "impossibly high min_compression_ratio must reject BYTE_STREAM_SPLIT"
        );
        assert_eq!(
            select_non_dict_encoding(
                &pt_for(ColumnTypeTag::Double),
                ColumnTypeTag::Double,
                &[col],
                0,
                n,
                n,
                CompressionOptions::Zstd(ZstdLevel::try_new(1).ok()),
                50.0,
                true,
            ),
            None,
            "impossibly high min_compression_ratio must reject BYTE_STREAM_SPLIT under ZSTD"
        );
        assert_eq!(
            select_non_dict_encoding(
                &pt_for(ColumnTypeTag::Double),
                ColumnTypeTag::Double,
                &[col],
                0,
                n,
                n,
                CompressionOptions::Lz4Raw,
                1.2,
                true,
            ),
            Some(Encoding::ByteStreamSplit),
            "achievable min_compression_ratio must still select BYTE_STREAM_SPLIT"
        );

        // Uniform random IEEE-754 bit noise (full exponent + mantissa entropy) -> MUST stay PLAIN
        let rand_f64: Vec<f64> = (0..n)
            .map(|_| {
                let mut bits = next_u64(&mut rng);
                // Keep finite non-NaN by clearing top exponent bit if all 1s
                if (bits & 0x7FF0_0000_0000_0000) == 0x7FF0_0000_0000_0000 {
                    bits ^= 0x0010_0000_0000_0000;
                }
                f64::from_bits(bits)
            })
            .collect();
        let col_rand = make_column_with_top("d", ColumnTypeTag::Double, &rand_f64, 0, 0);
        for codec in [
            CompressionOptions::Lz4Raw,
            CompressionOptions::Zstd(ZstdLevel::try_new(1).ok()),
            CompressionOptions::Snappy,
        ] {
            assert_eq!(
                select_non_dict_encoding(
                    &pt_for(ColumnTypeTag::Double),
                    ColumnTypeTag::Double,
                    &[col_rand],
                    0,
                    n,
                    n,
                    codec,
                    0.0,
                    true,
                ),
                None,
                "random IEEE-754 noise must stay PLAIN under {codec:?}"
            );
        }
    }

    #[test]
    fn bss_probe_codec_variants_and_f32_thresholds() {
        use parquet2::compression::BrotliLevel;

        let n = 4_096usize;
        let smooth_f64: Vec<f64> = (0..n).map(|i| 50.0 + (i as f64) * 0.001).collect();
        let col64 = make_column_with_top("d", ColumnTypeTag::Double, &smooth_f64, 0, 0);

        // Gzip(0), Lzo, and Lz4 (deprecated Hadoop framing) MUST NOT select BYTE_STREAM_SPLIT.
        for codec in [
            CompressionOptions::Gzip(GzipLevel::try_new(0).ok()),
            CompressionOptions::Lzo,
            CompressionOptions::Lz4,
        ] {
            assert_eq!(
                select_non_dict_encoding(
                    &pt_for(ColumnTypeTag::Double),
                    ColumnTypeTag::Double,
                    &[col64],
                    0,
                    n,
                    n,
                    codec,
                    0.0,
                    true,
                ),
                None,
                "codec {codec:?} must not select BYTE_STREAM_SPLIT"
            );
        }

        // Brotli uses the thread-local Zstd(1) probe and selects BYTE_STREAM_SPLIT on smooth floats.
        assert_eq!(
            select_non_dict_encoding(
                &pt_for(ColumnTypeTag::Double),
                ColumnTypeTag::Double,
                &[col64],
                0,
                n,
                n,
                CompressionOptions::Brotli(BrotliLevel::try_new(1).ok()),
                0.0,
                true,
            ),
            Some(Encoding::ByteStreamSplit)
        );

        // f32: < 256 rows -> None
        let small_f32: Vec<f32> = (0..255).map(|i| 10.0 + i as f32 * 0.01).collect();
        let col_small = make_column_with_top("f", ColumnTypeTag::Float, &small_f32, 0, 0);
        assert_eq!(
            select_non_dict_encoding(
                &pt_for(ColumnTypeTag::Float),
                ColumnTypeTag::Float,
                &[col_small],
                0,
                small_f32.len(),
                small_f32.len(),
                CompressionOptions::Lz4Raw,
                0.0,
                true,
            ),
            None
        );

        // f32: >= 256 rows but sparse (< 128 non-nulls) -> None
        let sparse_f32: Vec<f32> = (0..1_024)
            .map(|i| {
                if i % 10 == 0 {
                    10.0 + i as f32 * 0.01
                } else {
                    f32::NAN
                }
            })
            .collect();
        let col_sparse = make_column_with_top("f", ColumnTypeTag::Float, &sparse_f32, 0, 0);
        assert_eq!(
            select_non_dict_encoding(
                &pt_for(ColumnTypeTag::Float),
                ColumnTypeTag::Float,
                &[col_sparse],
                0,
                sparse_f32.len(),
                sparse_f32.len(),
                CompressionOptions::Lz4Raw,
                0.0,
                true,
            ),
            None
        );

        // f32: >= 256 rows smooth telemetry -> ByteStreamSplit when allowed, None when disabled
        let smooth_f32: Vec<f32> = (0..512).map(|i| 10.0 + i as f32 * 0.001).collect();
        let col_smooth = make_column_with_top("f", ColumnTypeTag::Float, &smooth_f32, 0, 0);
        assert_eq!(
            select_non_dict_encoding(
                &pt_for(ColumnTypeTag::Float),
                ColumnTypeTag::Float,
                &[col_smooth],
                0,
                smooth_f32.len(),
                smooth_f32.len(),
                CompressionOptions::Lz4Raw,
                0.0,
                false,
            ),
            None
        );
        assert_eq!(
            select_non_dict_encoding(
                &pt_for(ColumnTypeTag::Float),
                ColumnTypeTag::Float,
                &[col_smooth],
                0,
                smooth_f32.len(),
                smooth_f32.len(),
                CompressionOptions::Lz4Raw,
                0.0,
                true,
            ),
            Some(Encoding::ByteStreamSplit)
        );
    }

    #[test]
    fn delta_slice_simd_tasks_match_scalar_across_tiers_nulls_and_wrapping() {
        fn scalar_i64(slice: &[i64], max_deltas: usize) -> (DeltaWindowState, usize) {
            let mut st = DeltaWindowState::new();
            let mut idx = 0usize;
            while idx < slice.len() && st.deltas < max_deltas {
                let v = slice[idx];
                idx += 1;
                if v != nulls::LONG {
                    st.push_value::<false>(v);
                }
            }
            (st, idx)
        }

        fn scalar_i32(slice: &[i32], max_deltas: usize) -> (DeltaWindowState, usize) {
            let mut st = DeltaWindowState::new();
            let mut idx = 0usize;
            while idx < slice.len() && st.deltas < max_deltas {
                let v = slice[idx];
                idx += 1;
                if v != nulls::INT {
                    st.push_value::<true>(v as i64);
                }
            }
            (st, idx)
        }

        let cases_i64: Vec<Vec<i64>> = vec![
            vec![],
            vec![nulls::LONG; 25],
            vec![nulls::LONG, nulls::LONG, 42, nulls::LONG],
            // Non-null SIMD blocks + embedded NULL in middle of an 8-element chunk + tail
            (0..67)
                .map(|i| {
                    if i == 11 || i == 24 || i == 25 || i == 63 {
                        nulls::LONG
                    } else {
                        1_000 + i as i64 * 13
                    }
                })
                .collect(),
            // Extreme wrapping deltas across full SIMD chunks and NULL boundaries
            (0..40)
                .map(|i| match i % 5 {
                    0 => i64::MIN + 1,
                    1 => i64::MAX,
                    2 => nulls::LONG,
                    3 => -1,
                    _ => 0,
                })
                .collect(),
            // Pure non-null extreme wrapping inside 8-wide SIMD chunks
            (0..35)
                .map(|i| if i % 2 == 0 { i64::MIN + 1 } else { i64::MAX })
                .collect(),
        ];

        let cases_i32: Vec<Vec<i32>> = vec![
            vec![],
            vec![nulls::INT; 35],
            vec![nulls::INT, nulls::INT, 7, nulls::INT],
            // Non-null 16-wide SIMD blocks + embedded NULLs + tail
            (0..83)
                .map(|i| {
                    if i == 19 || i == 32 || i == 33 || i == 79 {
                        nulls::INT
                    } else {
                        -500 + i * 5
                    }
                })
                .collect(),
            // Extreme wrapping deltas across 16-wide SIMD chunks and NULL boundaries
            (0..55)
                .map(|i| match i % 5 {
                    0 => i32::MIN + 1,
                    1 => i32::MAX,
                    2 => nulls::INT,
                    3 => -1,
                    _ => 0,
                })
                .collect(),
            // Pure non-null extreme wrapping inside 16-wide SIMD chunks
            (0..50)
                .map(|i| if i % 2 == 0 { i32::MIN + 1 } else { i32::MAX })
                .collect(),
        ];

        for tier in crate::kernel::simd::Isa::ALL
            .iter()
            .filter_map(|&isa| Tier::new(isa).ok())
        {
            for max_deltas in [8usize, 16, 25, 127] {
                for (ci, slice) in cases_i64.iter().enumerate() {
                    let (exp, exp_idx) = scalar_i64(slice, max_deltas);
                    let (got, got_idx) = dispatch(
                        tier,
                        DeltaSliceI64Task { slice, state: DeltaWindowState::new(), max_deltas },
                    );
                    assert_eq!(
                        got_idx, exp_idx,
                        "i64 case={ci} max={max_deltas} tier={tier:?}"
                    );
                    assert_eq!(got.has_prev, exp.has_prev);
                    assert_eq!(got.prev, exp.prev);
                    assert_eq!(got.deltas, exp.deltas);
                    if exp.deltas > 0 {
                        assert_eq!(got.min_delta, exp.min_delta);
                        assert_eq!(got.mb_max, exp.mb_max);
                        assert_eq!(got.mb_count, exp.mb_count);
                        assert_eq!(got.total_payload_bits(), exp.total_payload_bits());
                    }
                }
                for (ci, slice) in cases_i32.iter().enumerate() {
                    let (exp, exp_idx) = scalar_i32(slice, max_deltas);
                    let (got, got_idx) = dispatch(
                        tier,
                        DeltaSliceI32Task { slice, state: DeltaWindowState::new(), max_deltas },
                    );
                    assert_eq!(
                        got_idx, exp_idx,
                        "i32 case={ci} max={max_deltas} tier={tier:?}"
                    );
                    assert_eq!(got.has_prev, exp.has_prev);
                    assert_eq!(got.prev, exp.prev);
                    assert_eq!(got.deltas, exp.deltas);
                    if exp.deltas > 0 {
                        assert_eq!(got.min_delta, exp.min_delta);
                        assert_eq!(got.mb_max, exp.mb_max);
                        assert_eq!(got.mb_count, exp.mb_count);
                        assert_eq!(got.total_payload_bits(), exp.total_payload_bits());
                    }
                }
            }
        }
    }

    #[test]
    fn test_delta_probe_miniblock_isolates_step_jumps() {
        // Monotonic Int64 with a single +1_000_000_000_000 (40-bit) step jump once every
        // 128 rows (e.g. session/market-close gaps or batch counter jumps). With 1x128
        // blocks this would average 40 bits (> 32 -> rejected); with Parquet's standard
        // 4x32 mini-blocks only 1 of 4 mini-blocks needs 40 bits while the other 3 need 1 bit
        // (~11 bits avg <= 32 -> selected!).
        let n = 4_096usize;
        let mut vals = Vec::with_capacity(n);
        let mut cur = 1_000i64;
        for i in 0..n {
            cur += if i > 0 && i % 128 == 70 {
                1_000_000_000_000
            } else {
                1
            };
            vals.push(cur);
        }
        let bytes: &[u8] = unsafe {
            std::slice::from_raw_parts(vals.as_ptr() as *const u8, vals.len() * size_of::<i64>())
        };
        let col = Column {
            id: 0,
            name: "step_i64",
            data_type: qdb_core::col_type::ColumnType::new(ColumnTypeTag::Long, 0),
            row_count: n,
            column_top: 0,
            primary_data: unsafe { std::mem::transmute::<&[u8], &'static [u8]>(bytes) },
            secondary_data: &[],
            symbol_offsets: &[],
            designated_timestamp: false,
            not_null_hint: true,
            strided_timestamp_16: false,
            designated_timestamp_ascending: true,
            parquet_encoding_config: crate::parquet_write::schema::ParquetEncodingConfig::from_raw(
                0,
            ),
            dense_symbol_dictionary: false,
        };
        let pt = PrimitiveType::from_physical("step_i64".to_string(), PhysicalType::Int64);
        assert_eq!(
            select_non_dict_encoding(
                &pt,
                ColumnTypeTag::Long,
                &[col],
                0,
                n,
                n,
                CompressionOptions::Lz4Raw,
                1.2,
                false,
            ),
            Some(Encoding::DeltaBinaryPacked)
        );
    }

    #[test]
    fn test_delta_probe_correlated_timestamp_with_dirty_outliers_vs_random() {
        // Correlated microsecond timestamps (~+/-12h offset) with 0.5% dirty epoch-0 outliers
        // still average <= 48 bits and select DELTA_BINARY_PACKED, while uniformly random
        // 64-bit timestamps (~64 bits) stay PLAIN.
        let n = 4_096usize;
        let base_ts = 1_700_000_000_000_000i64;
        let mut state = 0xfeed_face_cafe_beefu64;
        let mut correlated = Vec::with_capacity(n);
        let mut random_ts = Vec::with_capacity(n);
        for i in 0..n {
            state = state
                .wrapping_mul(6364136223846793005)
                .wrapping_add(1442695040888963407);
            let jitter = ((state >> 32) as i64 % 2_000_000_000) - 1_000_000_000;
            let val = if i % 211 == 50 {
                0 // dirty 1970 client clock outlier
            } else {
                base_ts + (i as i64) * 500 + jitter
            };
            correlated.push(val);
            random_ts.push((state as i64).max(i64::MIN + 1));
        }

        let make_col = |slice: &[i64]| -> Column {
            let bytes: &[u8] = unsafe {
                std::slice::from_raw_parts(
                    slice.as_ptr() as *const u8,
                    std::mem::size_of_val(slice),
                )
            };
            Column {
                id: 0,
                name: "ts",
                data_type: qdb_core::col_type::ColumnType::new(ColumnTypeTag::Timestamp, 0),
                row_count: n,
                column_top: 0,
                primary_data: unsafe { std::mem::transmute::<&[u8], &'static [u8]>(bytes) },
                secondary_data: &[],
                symbol_offsets: &[],
                designated_timestamp: false,
                not_null_hint: true,
                strided_timestamp_16: false,
                designated_timestamp_ascending: true,
                parquet_encoding_config:
                    crate::parquet_write::schema::ParquetEncodingConfig::from_raw(0),
                dense_symbol_dictionary: false,
            }
        };
        let pt = PrimitiveType::from_physical("ts".to_string(), PhysicalType::Int64);
        assert_eq!(
            select_non_dict_encoding(
                &pt,
                ColumnTypeTag::Timestamp,
                &[make_col(&correlated)],
                0,
                n,
                n,
                CompressionOptions::Lz4Raw,
                1.2,
                false,
            ),
            Some(Encoding::DeltaBinaryPacked)
        );
        assert_eq!(
            select_non_dict_encoding(
                &pt,
                ColumnTypeTag::Timestamp,
                &[make_col(&random_ts)],
                0,
                n,
                n,
                CompressionOptions::Lz4Raw,
                1.2,
                false,
            ),
            None
        );
    }
}
