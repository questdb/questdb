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

//! General-purpose `O(1)` dual-threshold Parquet row-group sizing (`max_rows` +
//! `max_uncompressed_bytes`).
//!
//! Cuts each row group at whichever threshold is reached first:
//! - Narrow schemas (time-series ticks, IoT telemetry, narrow OLAP fact tables)
//!   fill the full `max_rows` (default `262_144 = 128 * 2_048`, aligned to the
//!   batch engine's `BATCH_ROW_COUNT = 2_048` and matching the 25% adaptive
//!   dictionary cardinality cap `65_536`).
//! - Wide and ultra-wide schemas cap uncompressed row-group payload at
//!   `max_bytes` (default `256 MiB`) before encoding, bounding peak write/read
//!   working-set memory without encoding an oversized chunk first.
//!
//! All byte estimations run in `O(num_cols)` per check using zero `unsafe` code:
//! fixed columns multiply active non-top row counts by element width, while
//! variable-width columns (`VARCHAR`, `STRING`, `BINARY`, `ARRAY`) read endpoint
//! offsets directly from their auxiliary index buffers with proportional fallback
//! for non-monotonic or synthetic inputs.

use qdb_core::col_type::ColumnTypeTag;

use crate::parquet_write::schema::{Column, Partition};
use crate::parquet_write::varchar::{HEADER_FLAGS_WIDTH, HEADER_FLAG_INLINED, HEADER_FLAG_NULL};

/// Default maximum rows per Parquet row group (`128 * 2_048 = 262_144`).
pub const DEFAULT_ROW_GROUP_SIZE: usize = 262_144;

/// Default maximum uncompressed payload bytes per Parquet row group (`256 MiB`).
///
/// Allows typical narrow and ~100-column schemas to reach the full `262_144`-row
/// batch-aligned target while bounding ultra-wide schemas (hundreds of columns or
/// huge variable-length payloads) against OOM during write and read.
pub const DEFAULT_ROW_GROUP_MAX_BYTES: usize = 256 * 1024 * 1024;

/// Batch engine row quantum (`BatchRuntime.BATCH_ROW_COUNT`).
pub const BATCH_ROW_ALIGNMENT: usize = 2_048;

/// Minimum byte-capped row-group length at which we align down to
/// [`BATCH_ROW_ALIGNMENT`] (`8 * 2_048 = 16_384` rows, keeping rounding loss
/// below 12.5% while preserving exact row counts for tiny byte caps).
pub const BATCH_ALIGN_MIN_ROWS: usize = 16_384;

const VARCHAR_AUX_BYTES: usize = 16;
const ARRAY_AUX_BYTES: usize = 16;
const OFFSET_AUX_BYTES: usize = 8;

/// Uncompressed per-row storage width in bytes for fixed-width column types
/// (and `SYMBOL`, stored as 4-byte keys). Returns `0` for variable-width types
/// handled via auxiliary buffers.
#[inline]
pub(crate) const fn fixed_row_bytes(tag: ColumnTypeTag) -> usize {
    match tag {
        ColumnTypeTag::Boolean
        | ColumnTypeTag::Byte
        | ColumnTypeTag::GeoByte
        | ColumnTypeTag::Decimal8 => 1,
        ColumnTypeTag::Short
        | ColumnTypeTag::Char
        | ColumnTypeTag::GeoShort
        | ColumnTypeTag::Decimal16 => 2,
        ColumnTypeTag::Int
        | ColumnTypeTag::Float
        | ColumnTypeTag::IPv4
        | ColumnTypeTag::GeoInt
        | ColumnTypeTag::Decimal32
        | ColumnTypeTag::Symbol => 4,
        ColumnTypeTag::Long
        | ColumnTypeTag::Date
        | ColumnTypeTag::Timestamp
        | ColumnTypeTag::Double
        | ColumnTypeTag::GeoLong
        | ColumnTypeTag::Decimal64 => 8,
        ColumnTypeTag::Long128 | ColumnTypeTag::Uuid | ColumnTypeTag::Decimal128 => 16,
        ColumnTypeTag::Long256 | ColumnTypeTag::Decimal256 => 32,
        ColumnTypeTag::Varchar
        | ColumnTypeTag::VarcharSlice
        | ColumnTypeTag::String
        | ColumnTypeTag::Binary
        | ColumnTypeTag::Array => 0,
    }
}

/// Normalizes a raw `max_bytes` option (`Some(0)` -> `None`, meaning byte cap disabled).
#[inline]
pub(crate) const fn normalize_max_bytes(max_bytes: Option<usize>) -> Option<usize> {
    match max_bytes {
        Some(0) | None => None,
        Some(v) => Some(v),
    }
}

#[inline]
fn proportional_bytes(total_data_bytes: usize, active_rows: u64, total_active_rows: u64) -> u64 {
    if total_data_bytes == 0 || active_rows == 0 || total_active_rows == 0 {
        return 0;
    }
    ((total_data_bytes as u128).saturating_mul(active_rows as u128) / (total_active_rows as u128))
        as u64
}

/// Returns `(cumulative_data_end_offset, is_inlined_or_null)` for `VARCHAR` aux row `idx`.
#[inline]
fn varchar_aux_end(aux: &[u8], idx: usize) -> (u64, bool) {
    let base = idx * VARCHAR_AUX_BYTES;
    let flags = aux[base];
    let is_inlined_or_null = (flags & (HEADER_FLAG_NULL | HEADER_FLAG_INLINED)) != 0;
    let offset = u64::from_le_bytes([
        aux[base + 10],
        aux[base + 11],
        aux[base + 12],
        aux[base + 13],
        aux[base + 14],
        aux[base + 15],
        0,
        0,
    ]);
    if is_inlined_or_null {
        (offset, true)
    } else {
        let hdr = u32::from_le_bytes([aux[base], aux[base + 1], aux[base + 2], aux[base + 3]]);
        let len = (hdr >> HEADER_FLAGS_WIDTH) as u64;
        (offset.saturating_add(len), false)
    }
}

/// Returns the `.d` start offset stored in `VARCHAR` aux row `idx`, along with
/// whether the entry is inlined or NULL.
#[inline]
fn varchar_aux_start(aux: &[u8], idx: usize) -> (u64, bool) {
    let base = idx * VARCHAR_AUX_BYTES;
    let flags = aux[base];
    let is_inlined_or_null = (flags & (HEADER_FLAG_NULL | HEADER_FLAG_INLINED)) != 0;
    let offset = u64::from_le_bytes([
        aux[base + 10],
        aux[base + 11],
        aux[base + 12],
        aux[base + 13],
        aux[base + 14],
        aux[base + 15],
        0,
        0,
    ]);
    (offset, is_inlined_or_null)
}

/// Returns the `.d` start offset stored in `ARRAY` aux row `idx` (low 48 bits).
#[inline]
fn array_aux_start(aux: &[u8], idx: usize) -> u64 {
    let base = idx * ARRAY_AUX_BYTES;
    u64::from_le_bytes([
        aux[base],
        aux[base + 1],
        aux[base + 2],
        aux[base + 3],
        aux[base + 4],
        aux[base + 5],
        0,
        0,
    ])
}

/// Returns `offset + size` for `ARRAY` aux row `idx` (`ArrayAuxEntry` layout:
/// low 48 bits = offset in `.d`, bits 64..96 = byte size in `.d`).
#[inline]
fn array_aux_end(aux: &[u8], idx: usize) -> u64 {
    let base = idx * ARRAY_AUX_BYTES;
    let offset = array_aux_start(aux, idx);
    let size =
        u32::from_le_bytes([aux[base + 8], aux[base + 9], aux[base + 10], aux[base + 11]]) as u64;
    offset.saturating_add(size)
}

/// Computes the exact end byte offset in `.d` of a `STRING` entry starting at `offset`
/// (`i32` UTF-16 char length prefix; `< 0` means NULL -> 4-byte header only).
#[inline]
fn string_record_end(data: &[u8], offset: i64) -> Option<i64> {
    let off = usize::try_from(offset).ok()?;
    let hdr_end = off.checked_add(4)?;
    let hdr: [u8; 4] = data.get(off..hdr_end)?.try_into().ok()?;
    let char_len = i32::from_le_bytes(hdr);
    let record_bytes = if char_len < 0 {
        4usize
    } else {
        4usize.checked_add((char_len as usize).checked_mul(2)?)?
    };
    let end = off.checked_add(record_bytes)?;
    (end <= data.len()).then_some(end as i64)
}

/// Computes the exact end byte offset in `.d` of a `BINARY` entry starting at `offset`
/// (`i64` byte length prefix; `< 0` means NULL -> 8-byte header only).
#[inline]
fn binary_record_end(data: &[u8], offset: i64) -> Option<i64> {
    let off = usize::try_from(offset).ok()?;
    let hdr_end = off.checked_add(8)?;
    let hdr: [u8; 8] = data.get(off..hdr_end)?.try_into().ok()?;
    let byte_len = i64::from_le_bytes(hdr);
    let record_bytes = if byte_len < 0 {
        8usize
    } else {
        8usize.checked_add(usize::try_from(byte_len).ok()?)?
    };
    let end = off.checked_add(record_bytes)?;
    (end <= data.len()).then_some(end as i64)
}

#[inline]
fn read_i64_le(bytes: &[u8], idx: usize) -> i64 {
    let base = idx * OFFSET_AUX_BYTES;
    i64::from_le_bytes([
        bytes[base],
        bytes[base + 1],
        bytes[base + 2],
        bytes[base + 3],
        bytes[base + 4],
        bytes[base + 5],
        bytes[base + 6],
        bytes[base + 7],
    ])
}

/// Estimates uncompressed payload bytes of a single [`Column`] across logical
/// rows `[row_lo, row_hi)` in strict `O(1)` time without any `unsafe` code.
pub(crate) fn estimate_column_slice_bytes(col: &Column, row_lo: usize, row_hi: usize) -> u64 {
    let hi = row_hi.min(col.row_count);
    if row_lo >= hi {
        return 0;
    }
    let active_lo = row_lo.max(col.column_top);
    if active_lo >= hi {
        return 0;
    }
    let buf_lo = active_lo - col.column_top;
    let buf_hi = hi - col.column_top;
    let active_rows = (buf_hi - buf_lo) as u64;
    let total_active_rows = col.row_count.saturating_sub(col.column_top) as u64;

    let tag = col.data_type.tag();
    let fixed = fixed_row_bytes(tag);
    if fixed > 0 {
        return active_rows.saturating_mul(fixed as u64);
    }

    match tag {
        ColumnTypeTag::Varchar => {
            let aux_bytes = active_rows.saturating_mul(VARCHAR_AUX_BYTES as u64);
            let data_len = col.primary_data.len();
            if data_len == 0 {
                return aux_bytes;
            }
            let aux_count = col.secondary_data.len() / VARCHAR_AUX_BYTES;
            let data_bytes = if aux_count > 0 && buf_hi <= aux_count {
                let (mut start_off, start_synthetic) = if buf_lo == 0 {
                    varchar_aux_start(col.secondary_data, 0)
                } else {
                    varchar_aux_end(col.secondary_data, buf_lo - 1)
                };
                let (end_off, end_synthetic) = varchar_aux_end(col.secondary_data, buf_hi - 1);

                // Guard against synthetic test buffers that leave bytes 10..16 zeroed on
                // inlined/NULL entries instead of storing the running cumulative offset.
                let mut resolved_end = end_off;
                if end_synthetic && resolved_end == 0 {
                    if buf_hi == aux_count {
                        resolved_end = data_len as u64;
                    } else {
                        let (next_off, _) = varchar_aux_start(col.secondary_data, buf_hi);
                        if next_off > 0 {
                            resolved_end = next_off;
                        }
                    }
                }
                let valid = resolved_end <= data_len as u64 && resolved_end >= start_off;
                if valid && buf_lo > 0 && start_synthetic && start_off == 0 && resolved_end > 0 {
                    let (cur_off, cur_inlined) = varchar_aux_start(col.secondary_data, buf_lo);
                    if !cur_inlined && cur_off > 0 && cur_off <= resolved_end {
                        start_off = cur_off;
                    } else if cur_inlined && cur_off == 0 {
                        // Could be either a real prefix of all-inlined rows or synthetic zeroed
                        // offsets; if start_off == 0 and cur_off == 0 we keep start_off = 0.
                    }
                }

                if valid {
                    resolved_end - start_off
                } else {
                    proportional_bytes(data_len, active_rows, total_active_rows)
                }
            } else {
                proportional_bytes(data_len, active_rows, total_active_rows)
            };
            aux_bytes.saturating_add(data_bytes)
        }
        ColumnTypeTag::Array => {
            let aux_bytes = active_rows.saturating_mul(ARRAY_AUX_BYTES as u64);
            let data_len = col.primary_data.len();
            if data_len == 0 {
                return aux_bytes;
            }
            let aux_count = col.secondary_data.len() / ARRAY_AUX_BYTES;
            let data_bytes = if aux_count > 0 && buf_hi <= aux_count {
                let start_off = if buf_lo == 0 {
                    array_aux_start(col.secondary_data, 0)
                } else {
                    array_aux_end(col.secondary_data, buf_lo - 1)
                };
                let end_off = array_aux_end(col.secondary_data, buf_hi - 1);
                if end_off >= start_off
                    && end_off <= data_len as u64
                    && !(end_off == 0 && start_off == 0 && buf_hi == total_active_rows as usize)
                {
                    end_off - start_off
                } else {
                    proportional_bytes(data_len, active_rows, total_active_rows)
                }
            } else {
                proportional_bytes(data_len, active_rows, total_active_rows)
            };
            aux_bytes.saturating_add(data_bytes)
        }
        ColumnTypeTag::String | ColumnTypeTag::Binary => {
            let aux_bytes = active_rows.saturating_mul(OFFSET_AUX_BYTES as u64);
            let data_len = col.primary_data.len();
            if data_len == 0 {
                return aux_bytes;
            }
            let aux_count = col.secondary_data.len() / OFFSET_AUX_BYTES;
            let data_bytes = if aux_count > 0 && buf_lo < aux_count && buf_hi <= aux_count {
                let start_off = read_i64_le(col.secondary_data, buf_lo);
                let end_off = if buf_hi < aux_count {
                    Some(read_i64_le(col.secondary_data, buf_hi))
                } else {
                    let last_off = read_i64_le(col.secondary_data, buf_hi - 1);
                    if tag == ColumnTypeTag::String {
                        string_record_end(col.primary_data, last_off)
                    } else {
                        binary_record_end(col.primary_data, last_off)
                    }
                };
                if let Some(end_off) = end_off.filter(|&end_off| {
                    start_off >= 0 && end_off >= start_off && (end_off as usize) <= data_len
                }) {
                    (end_off - start_off) as u64
                } else {
                    proportional_bytes(data_len, active_rows, total_active_rows)
                }
            } else {
                proportional_bytes(data_len, active_rows, total_active_rows)
            };
            aux_bytes.saturating_add(data_bytes)
        }
        ColumnTypeTag::VarcharSlice => {
            let aux_bytes = active_rows.saturating_mul(VARCHAR_AUX_BYTES as u64);
            aux_bytes.saturating_add(proportional_bytes(
                col.primary_data.len(),
                active_rows,
                total_active_rows,
            ))
        }
        _ => 0,
    }
}

/// Estimates total uncompressed payload bytes across all columns of `partition`
/// for logical rows `[row_lo, row_hi)` in `O(num_cols)` time.
pub(crate) fn estimate_partition_slice_bytes(
    partition: &Partition,
    row_lo: usize,
    row_hi: usize,
) -> u64 {
    let mut total = 0u64;
    for col in &partition.columns {
        total = total.saturating_add(estimate_column_slice_bytes(col, row_lo, row_hi));
    }
    total
}

/// Aligns a byte-capped row-group length down to [`BATCH_ROW_ALIGNMENT`] when
/// `len >= BATCH_ALIGN_MIN_ROWS` so wide-table row groups stay aligned with the
/// batch engine's `2_048`-row SIMD vector width without significant rounding loss.
#[inline]
pub(crate) const fn align_byte_capped_rows(len: usize) -> usize {
    if len >= BATCH_ALIGN_MIN_ROWS {
        len & !(BATCH_ROW_ALIGNMENT - 1)
    } else {
        len
    }
}

/// Computes the exclusive end row index for the next row group starting at
/// `offset` within a partition of `partition_length` rows, stopping at whichever
/// of `max_rows` or `max_bytes` is reached first.
///
/// Guarantees strict forward progress (`end >= offset + 1` whenever
/// `offset < partition_length`), even if a single row exceeds `max_bytes`.
pub(crate) fn next_row_group_end(
    partition: &Partition,
    offset: usize,
    partition_length: usize,
    max_rows: usize,
    max_bytes: Option<usize>,
) -> usize {
    if offset >= partition_length {
        return partition_length;
    }
    let row_cap = max_rows.max(1);
    let hi_cap = offset.saturating_add(row_cap).min(partition_length);
    let Some(byte_cap) = normalize_max_bytes(max_bytes) else {
        return hi_cap;
    };
    let byte_cap_u64 = byte_cap as u64;

    // Fast path: full candidate slice fits within the byte ceiling (all narrow schemas
    // and most standard schemas pay just one O(num_cols) check per row group).
    if estimate_partition_slice_bytes(partition, offset, hi_cap) <= byte_cap_u64 {
        return hi_cap;
    }

    // Binary search for the largest `len` in `1..cand_rows` whose estimated bytes <= byte_cap.
    let cand_rows = hi_cap - offset;
    let best_len = find_max_rows_fitting_bytes(partition, offset, cand_rows, byte_cap_u64, true);
    let aligned_len = if offset + best_len < partition_length {
        align_byte_capped_rows(best_len).max(1)
    } else {
        best_len
    };
    offset + aligned_len
}

/// Binary-searches the largest prefix length `len` in `0..cand_rows` (or `1..cand_rows`
/// when `min_one` is true) starting at `offset` whose estimated uncompressed bytes
/// do not exceed `byte_cap`.
///
/// Assumes the caller has already checked that `cand_rows` exceeds `byte_cap`.
pub(crate) fn find_max_rows_fitting_bytes(
    partition: &Partition,
    offset: usize,
    cand_rows: usize,
    byte_cap: u64,
    min_one: bool,
) -> usize {
    if cand_rows == 0 {
        return 0;
    }
    let mut lo = if min_one { 1usize } else { 0usize };
    let mut hi = cand_rows; // exclusive upper bound known to exceed `byte_cap`
    while lo + 1 < hi {
        let mid = lo + (hi - lo) / 2;
        if estimate_partition_slice_bytes(partition, offset, offset + mid) <= byte_cap {
            lo = mid;
        } else {
            hi = mid;
        }
    }
    if !min_one && lo == 0 && cand_rows > 0 {
        // Check whether a single row fits before returning 0.
        if estimate_partition_slice_bytes(partition, offset, offset + 1) <= byte_cap {
            return 1;
        }
    }
    lo
}

/// Computes the target rows-per-chunk for Stage-2 spilled-run Parquet encoding
/// from a partition's total row count and total raw uncompressed payload bytes
/// accumulated across its spill runs.
pub(crate) fn compute_spill_chunk_rows(
    total_rows: usize,
    total_raw_bytes: u64,
    max_rows: usize,
    max_bytes: Option<usize>,
) -> usize {
    let row_cap = max_rows.max(1);
    let Some(byte_cap) = normalize_max_bytes(max_bytes) else {
        return row_cap;
    };
    if total_rows == 0 || total_raw_bytes == 0 {
        return row_cap;
    }
    // Average raw bytes per row (rounded up so we do not systematically overshoot).
    let avg_bytes_per_row = total_raw_bytes.div_ceil(total_rows as u64).max(1);
    let rows_for_bytes = ((byte_cap as u64) / avg_bytes_per_row)
        .max(1)
        .min(usize::MAX as u64) as usize;
    if rows_for_bytes >= row_cap {
        row_cap
    } else {
        align_byte_capped_rows(rows_for_bytes).max(1)
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::parquet_write::schema::{Column, ParquetEncodingConfig, Partition};
    use qdb_core::col_type::{encode_array_type, ColumnType};

    fn fixed_col(tag: ColumnTypeTag, row_count: usize, column_top: usize) -> Column {
        Column {
            id: 0,
            name: "c",
            data_type: ColumnType::new(tag, 0),
            row_count,
            column_top,
            primary_data: &[],
            secondary_data: &[],
            symbol_offsets: &[],
            designated_timestamp: false,
            not_null_hint: false,
            strided_timestamp_16: false,
            designated_timestamp_ascending: true,
            parquet_encoding_config: ParquetEncodingConfig::from_raw(0),
            dense_symbol_dictionary: false,
        }
    }

    fn build_varchar_col(
        values: &[Option<&[u8]>],
        column_top: usize,
        zero_inlined_offsets: bool,
    ) -> (Vec<u8>, Vec<u8>, Column) {
        let mut data = Vec::new();
        let mut aux = Vec::with_capacity(values.len() * VARCHAR_AUX_BYTES);
        for val in values {
            let mut entry = [0u8; VARCHAR_AUX_BYTES];
            let cur_off = data.len() as u64;
            match val {
                None => {
                    entry[0] = HEADER_FLAG_NULL;
                    if !zero_inlined_offsets {
                        entry[10..16].copy_from_slice(&cur_off.to_le_bytes()[..6]);
                    }
                }
                Some(bytes) if bytes.len() <= 9 => {
                    entry[0] = ((bytes.len() as u8) << HEADER_FLAGS_WIDTH) | HEADER_FLAG_INLINED;
                    entry[1..1 + bytes.len()].copy_from_slice(bytes);
                    if !zero_inlined_offsets {
                        entry[10..16].copy_from_slice(&cur_off.to_le_bytes()[..6]);
                    }
                }
                Some(bytes) => {
                    let hdr = (bytes.len() as u32) << HEADER_FLAGS_WIDTH;
                    entry[0..4].copy_from_slice(&hdr.to_le_bytes());
                    entry[4..10].copy_from_slice(&bytes[..6]);
                    entry[10..16].copy_from_slice(&cur_off.to_le_bytes()[..6]);
                    data.extend_from_slice(bytes);
                }
            }
            aux.extend_from_slice(&entry);
        }
        // Leak slices in unit tests only? No — return owned Vecs and construct Column with slice refs via helper.
        // Instead return dummy empty Column here and let helper borrow slices.
        let col = fixed_col(
            ColumnTypeTag::Varchar,
            values.len() + column_top,
            column_top,
        );
        (data, aux, col)
    }

    fn attach_buffers(mut col: Column, primary: &[u8], secondary: &[u8]) -> Column {
        // SAFETY: Only used in unit tests where `primary`/`secondary` outlive `col` within the test function.
        col.primary_data = unsafe { std::mem::transmute::<&[u8], &'static [u8]>(primary) };
        col.secondary_data = unsafe { std::mem::transmute::<&[u8], &'static [u8]>(secondary) };
        col
    }

    #[test]
    fn test_fixed_widths_and_column_top() {
        let cases = [
            (ColumnTypeTag::Boolean, 1usize),
            (ColumnTypeTag::Byte, 1),
            (ColumnTypeTag::GeoByte, 1),
            (ColumnTypeTag::Decimal8, 1),
            (ColumnTypeTag::Short, 2),
            (ColumnTypeTag::Char, 2),
            (ColumnTypeTag::GeoShort, 2),
            (ColumnTypeTag::Decimal16, 2),
            (ColumnTypeTag::Int, 4),
            (ColumnTypeTag::Float, 4),
            (ColumnTypeTag::IPv4, 4),
            (ColumnTypeTag::GeoInt, 4),
            (ColumnTypeTag::Decimal32, 4),
            (ColumnTypeTag::Symbol, 4),
            (ColumnTypeTag::Long, 8),
            (ColumnTypeTag::Date, 8),
            (ColumnTypeTag::Timestamp, 8),
            (ColumnTypeTag::Double, 8),
            (ColumnTypeTag::GeoLong, 8),
            (ColumnTypeTag::Decimal64, 8),
            (ColumnTypeTag::Long128, 16),
            (ColumnTypeTag::Uuid, 16),
            (ColumnTypeTag::Decimal128, 16),
            (ColumnTypeTag::Long256, 32),
            (ColumnTypeTag::Decimal256, 32),
        ];
        for (tag, width) in cases {
            let col = fixed_col(tag, 100, 30);
            assert_eq!(estimate_column_slice_bytes(&col, 0, 30), 0, "tag={tag:?}");
            assert_eq!(
                estimate_column_slice_bytes(&col, 20, 50),
                20 * width as u64,
                "tag={tag:?}"
            );
            assert_eq!(
                estimate_column_slice_bytes(&col, 30, 100),
                70 * width as u64,
                "tag={tag:?}"
            );
        }
    }

    #[test]
    fn test_varchar_exact_skewed_and_column_top() {
        let big = vec![b'x'; 200];
        let small = b"short";
        let values: Vec<Option<&[u8]>> = vec![
            Some(small.as_slice()), // row 10 (inlined)
            None,                   // row 11 (null)
            Some(big.as_slice()),   // row 12 (200 B in .d)
            Some(big.as_slice()),   // row 13 (200 B in .d)
            Some(small.as_slice()), // row 14 (inlined)
            Some(big.as_slice()),   // row 15 (200 B in .d)
        ];
        let (data, aux, base_col) = build_varchar_col(&values, 10, false);
        let col = attach_buffers(base_col, &data, &aux);

        // Inside column top -> 0
        assert_eq!(estimate_column_slice_bytes(&col, 0, 10), 0);
        // First 2 active rows (inlined + null): 2 * 16 aux + 0 .d
        assert_eq!(estimate_column_slice_bytes(&col, 10, 12), 32);
        // Rows 12..14 (two 200B strings): 2 * 16 + 400 = 432
        assert_eq!(estimate_column_slice_bytes(&col, 12, 14), 432);
        // Rows 14..16 (inlined + 200B): 2 * 16 + 200 = 232
        assert_eq!(estimate_column_slice_bytes(&col, 14, 16), 232);
        // Whole active slice: 6 * 16 + 600 = 696
        assert_eq!(estimate_column_slice_bytes(&col, 0, 16), 696);
    }

    #[test]
    fn test_varchar_synthetic_zeroed_inlined_offsets_fallback() {
        let big = vec![b'a'; 100];
        let values: Vec<Option<&[u8]>> = vec![
            Some(big.as_slice()),
            Some(b"ok".as_slice()), // zeroed offset in synthetic mode!
            Some(big.as_slice()),
            None,
        ];
        let (data, aux, base_col) = build_varchar_col(&values, 0, true);
        let col = attach_buffers(base_col, &data, &aux);
        // Must not under-report 0 data bytes when last row has synthetic zeroed offset.
        let est = estimate_column_slice_bytes(&col, 0, 4);
        assert_eq!(est, 4 * 16 + 200);
        // Middle slice starting after synthetic zeroed inlined row still works via cur_off.
        let mid = estimate_column_slice_bytes(&col, 2, 3);
        assert_eq!(mid, 16 + 100);
    }

    #[test]
    fn test_string_and_binary_exact_offsets() {
        // 3 rows: total byte sizes 10, 50, 20 (total 80 bytes in .d)
        let offsets: [i64; 3] = [0, 10, 60];
        let mut aux = Vec::new();
        for o in offsets {
            aux.extend_from_slice(&o.to_le_bytes());
        }

        // STRING records: 4-byte i32 char_len + 2*char_len bytes (3 -> 10B, 23 -> 50B, 8 -> 20B).
        let mut str_data = vec![0u8; 80];
        str_data[0..4].copy_from_slice(&3i32.to_le_bytes());
        str_data[10..14].copy_from_slice(&23i32.to_le_bytes());
        str_data[60..64].copy_from_slice(&8i32.to_le_bytes());
        let str_col = attach_buffers(fixed_col(ColumnTypeTag::String, 3, 0), &str_data, &aux);
        assert_eq!(estimate_column_slice_bytes(&str_col, 0, 1), 8 + 10);
        assert_eq!(estimate_column_slice_bytes(&str_col, 1, 2), 8 + 50);
        assert_eq!(estimate_column_slice_bytes(&str_col, 2, 3), 8 + 20);
        assert_eq!(estimate_column_slice_bytes(&str_col, 0, 3), 24 + 80);

        // BINARY records: 8-byte i64 byte_len + byte_len bytes (2 -> 10B, 42 -> 50B, 12 -> 20B).
        let mut bin_data = vec![0u8; 80];
        bin_data[0..8].copy_from_slice(&2i64.to_le_bytes());
        bin_data[10..18].copy_from_slice(&42i64.to_le_bytes());
        bin_data[60..68].copy_from_slice(&12i64.to_le_bytes());
        let bin_col = attach_buffers(fixed_col(ColumnTypeTag::Binary, 3, 0), &bin_data, &aux);
        assert_eq!(estimate_column_slice_bytes(&bin_col, 0, 1), 8 + 10);
        assert_eq!(estimate_column_slice_bytes(&bin_col, 1, 2), 8 + 50);
        assert_eq!(estimate_column_slice_bytes(&bin_col, 2, 3), 8 + 20);
        assert_eq!(estimate_column_slice_bytes(&bin_col, 0, 3), 24 + 80);
    }

    #[test]
    fn test_non_zero_cumulative_prefix_and_trailing_data() {
        // Simulates a sliced frame whose `primary_data` starts at partition .d offset 0
        // (carrying a 10_000-byte prefix before `buf_lo == 0` and 20_000 trailing bytes
        // after `buf_hi == aux_count`), while `secondary_data` only holds this frame's 3 rows.
        const PREFIX: usize = 10_000;
        const TRAILING: usize = 20_000;

        // 1. VARCHAR: 3 rows of 100B (split), inlined "hi", 250B (split) -> 350B payload.
        {
            let mut data = vec![0u8; PREFIX];
            let mut aux = Vec::new();
            let push_split = |data: &mut Vec<u8>, aux: &mut Vec<u8>, payload: &[u8]| {
                let off = data.len() as u64;
                data.extend_from_slice(payload);
                let mut e = [0u8; 16];
                let hdr = (payload.len() as u32) << HEADER_FLAGS_WIDTH;
                e[0..4].copy_from_slice(&hdr.to_le_bytes());
                e[4..10].copy_from_slice(&payload[..6]);
                e[10..16].copy_from_slice(&off.to_le_bytes()[..6]);
                aux.extend_from_slice(&e);
            };
            let push_inlined = |data: &Vec<u8>, aux: &mut Vec<u8>, payload: &[u8]| {
                let off = data.len() as u64;
                let mut e = [0u8; 16];
                e[0] = ((payload.len() as u8) << HEADER_FLAGS_WIDTH) | HEADER_FLAG_INLINED;
                e[1..1 + payload.len()].copy_from_slice(payload);
                e[10..16].copy_from_slice(&off.to_le_bytes()[..6]);
                aux.extend_from_slice(&e);
            };
            push_split(&mut data, &mut aux, &[b'a'; 100]);
            push_inlined(&data, &mut aux, b"hi");
            push_split(&mut data, &mut aux, &[b'b'; 250]);
            data.resize(data.len() + TRAILING, 0);

            let col = attach_buffers(fixed_col(ColumnTypeTag::Varchar, 3, 0), &data, &aux);
            assert_eq!(estimate_column_slice_bytes(&col, 0, 1), 16 + 100);
            assert_eq!(estimate_column_slice_bytes(&col, 0, 2), 32 + 100);
            assert_eq!(estimate_column_slice_bytes(&col, 0, 3), 48 + 350);
            assert_eq!(estimate_column_slice_bytes(&col, 1, 3), 32 + 250);
        }

        // 2. ARRAY: 3 rows starting at offset PREFIX (sizes 32, 0, 96 -> 128B payload).
        {
            let data = vec![0u8; PREFIX + 128 + TRAILING];
            let mut aux = Vec::new();
            for (off, sz) in [
                (PREFIX as u64, 32u32),
                ((PREFIX + 32) as u64, 0u32),
                ((PREFIX + 32) as u64, 96u32),
            ] {
                let mut e = [0u8; 16];
                e[0..6].copy_from_slice(&off.to_le_bytes()[..6]);
                e[8..12].copy_from_slice(&sz.to_le_bytes());
                aux.extend_from_slice(&e);
            }
            let mut col = fixed_col(ColumnTypeTag::Array, 3, 0);
            col.data_type = encode_array_type(ColumnTypeTag::Double, 1).unwrap();
            let col = attach_buffers(col, &data, &aux);
            assert_eq!(estimate_column_slice_bytes(&col, 0, 1), 16 + 32);
            assert_eq!(estimate_column_slice_bytes(&col, 0, 3), 48 + 128);
            assert_eq!(estimate_column_slice_bytes(&col, 1, 3), 32 + 96);
        }

        // 3. STRING: 3 rows starting at offset PREFIX (10B, 4B NULL, 24B -> 38B payload).
        {
            let mut data = vec![0u8; PREFIX + 38 + TRAILING];
            data[PREFIX..PREFIX + 4].copy_from_slice(&3i32.to_le_bytes()); // 4 + 6 = 10B
            data[PREFIX + 10..PREFIX + 14].copy_from_slice(&(-1i32).to_le_bytes()); // NULL = 4B
            data[PREFIX + 14..PREFIX + 18].copy_from_slice(&10i32.to_le_bytes()); // 4 + 20 = 24B
            let offsets: [i64; 3] = [PREFIX as i64, (PREFIX + 10) as i64, (PREFIX + 14) as i64];
            let mut aux = Vec::new();
            for o in offsets {
                aux.extend_from_slice(&o.to_le_bytes());
            }
            let col = attach_buffers(fixed_col(ColumnTypeTag::String, 3, 0), &data, &aux);
            assert_eq!(estimate_column_slice_bytes(&col, 0, 1), 8 + 10);
            assert_eq!(estimate_column_slice_bytes(&col, 1, 2), 8 + 4);
            assert_eq!(estimate_column_slice_bytes(&col, 2, 3), 8 + 24);
            assert_eq!(estimate_column_slice_bytes(&col, 0, 3), 24 + 38);
        }

        // 4. BINARY: 3 rows starting at offset PREFIX (20B, 8B NULL, 40B -> 68B payload).
        {
            let mut data = vec![0u8; PREFIX + 68 + TRAILING];
            data[PREFIX..PREFIX + 8].copy_from_slice(&12i64.to_le_bytes()); // 8 + 12 = 20B
            data[PREFIX + 20..PREFIX + 28].copy_from_slice(&(-1i64).to_le_bytes()); // NULL = 8B
            data[PREFIX + 28..PREFIX + 36].copy_from_slice(&32i64.to_le_bytes()); // 8 + 32 = 40B
            let offsets: [i64; 3] = [PREFIX as i64, (PREFIX + 20) as i64, (PREFIX + 28) as i64];
            let mut aux = Vec::new();
            for o in offsets {
                aux.extend_from_slice(&o.to_le_bytes());
            }
            let col = attach_buffers(fixed_col(ColumnTypeTag::Binary, 3, 0), &data, &aux);
            assert_eq!(estimate_column_slice_bytes(&col, 0, 1), 8 + 20);
            assert_eq!(estimate_column_slice_bytes(&col, 1, 2), 8 + 8);
            assert_eq!(estimate_column_slice_bytes(&col, 2, 3), 8 + 40);
            assert_eq!(estimate_column_slice_bytes(&col, 0, 3), 24 + 68);
        }
    }

    #[test]
    fn test_array_exact_offsets() {
        // 3 array rows: sizes 16, 0 (null), 64 -> total 80 bytes in .d
        let data = vec![0u8; 80];
        let mut aux = Vec::new();
        for (off, sz) in [(0u64, 16u32), (16u64, 0u32), (16u64, 64u32)] {
            let mut e = [0u8; 16];
            e[0..6].copy_from_slice(&off.to_le_bytes()[..6]);
            e[8..12].copy_from_slice(&sz.to_le_bytes());
            aux.extend_from_slice(&e);
        }
        let col_type = encode_array_type(ColumnTypeTag::Double, 1).unwrap();
        let mut col = fixed_col(ColumnTypeTag::Array, 3, 0);
        col.data_type = col_type;
        let col = attach_buffers(col, &data, &aux);

        assert_eq!(estimate_column_slice_bytes(&col, 0, 1), 16 + 16);
        assert_eq!(estimate_column_slice_bytes(&col, 1, 2), 16);
        assert_eq!(estimate_column_slice_bytes(&col, 2, 3), 16 + 64);
        assert_eq!(estimate_column_slice_bytes(&col, 0, 3), 48 + 80);
    }

    #[test]
    fn test_next_row_group_end_dual_threshold_and_alignment() {
        // 100 columns of LONG (800 bytes/row), 100_000 rows.
        let cols: Vec<Column> = (0..100)
            .map(|_| fixed_col(ColumnTypeTag::Long, 100_000, 0))
            .collect();
        let part = Partition { table: "wide".to_string(), columns: cols };

        // Byte cap disabled (None and Some(0)) -> hits max_rows
        assert_eq!(next_row_group_end(&part, 0, 100_000, 50_000, None), 50_000);
        assert_eq!(
            next_row_group_end(&part, 0, 100_000, 50_000, Some(0)),
            50_000
        );

        // 20 MiB / 800 B/row = 26_214 rows -> >= 16_384, aligns down to multiple of 2_048 = 24_576!
        let end = next_row_group_end(&part, 0, 100_000, 262_144, Some(20 * 1024 * 1024));
        assert_eq!(end, 24_576);
        assert_eq!(end % BATCH_ROW_ALIGNMENT, 0);

        // Tiny byte cap (10_000 B / 800 B/row = 12 rows < 16_384) -> exact 12 rows, no alignment loss!
        assert_eq!(
            next_row_group_end(&part, 0, 100_000, 262_144, Some(10_000)),
            12
        );

        // Single giant row exceeding byte cap (100 B < 800 B/row) -> strictly advances by 1 row!
        assert_eq!(next_row_group_end(&part, 0, 100_000, 262_144, Some(100)), 1);
        assert_eq!(
            next_row_group_end(&part, 99_999, 100_000, 262_144, Some(100)),
            100_000
        );

        // Alignment boundary: 16_383 stays 16_383; 16_384 aligns to 16_384; 18_000 aligns to 16_384.
        assert_eq!(align_byte_capped_rows(16_383), 16_383);
        assert_eq!(align_byte_capped_rows(16_384), 16_384);
        assert_eq!(align_byte_capped_rows(18_000), 16_384);
        assert_eq!(align_byte_capped_rows(18_432), 18_432);
    }

    #[test]
    fn test_next_row_group_end_skewed_varlen_cuts_early() {
        // First 500 rows are empty (16 B/row), next 500 rows are 10 KiB each!
        let big = vec![b'z'; 10_000];
        let mut values: Vec<Option<&[u8]>> = Vec::with_capacity(1_000);
        for _ in 0..500 {
            values.push(Some(b"".as_slice()));
        }
        for _ in 0..500 {
            values.push(Some(big.as_slice()));
        }
        let (data, aux, base_col) = build_varchar_col(&values, 0, false);
        let col = attach_buffers(base_col, &data, &aux);
        let part = Partition { table: "skewed".to_string(), columns: vec![col] };

        // Byte cap = 100_000 bytes: first 500 rows = 8_000 B, plus 9 big rows = 90_144 B -> 509 rows!
        let end1 = next_row_group_end(&part, 0, 1_000, 10_000, Some(100_000));
        assert_eq!(end1, 509);
        assert!(estimate_partition_slice_bytes(&part, 0, end1) <= 100_000);
        assert!(estimate_partition_slice_bytes(&part, 0, end1 + 1) > 100_000);

        // Next chunk starts in the heavy region: each row is 10_016 B -> 9 rows = 90_144 B <= 100_000!
        let end2 = next_row_group_end(&part, end1, 1_000, 10_000, Some(100_000));
        assert_eq!(end2 - end1, 9);
    }

    #[test]
    fn test_compute_spill_chunk_rows() {
        // Narrow table: 1M rows, 64 MiB raw (64 B/row) -> 256 MiB fits 4M rows > 262_144 -> 262_144
        assert_eq!(
            compute_spill_chunk_rows(
                1_000_000,
                64 * 1024 * 1024,
                DEFAULT_ROW_GROUP_SIZE,
                Some(DEFAULT_ROW_GROUP_MAX_BYTES)
            ),
            DEFAULT_ROW_GROUP_SIZE
        );
        // Ultra-wide table: 500K rows, 2_500 MiB raw (5_243 B/row) -> 256 MiB fits ~51_199 -> aligned 49_152
        let wide_rows = compute_spill_chunk_rows(
            500_000,
            2_500u64 * 1024 * 1024,
            DEFAULT_ROW_GROUP_SIZE,
            Some(DEFAULT_ROW_GROUP_MAX_BYTES),
        );
        assert_eq!(wide_rows % BATCH_ROW_ALIGNMENT, 0);
        assert!((40_000..=55_000).contains(&wide_rows));
        // Disabled byte cap -> full max_rows
        assert_eq!(
            compute_spill_chunk_rows(500_000, 10_000_000_000, 262_144, None),
            262_144
        );
        assert_eq!(
            compute_spill_chunk_rows(500_000, 10_000_000_000, 262_144, Some(0)),
            262_144
        );
    }

    #[test]
    fn test_parquet2_wide_schema_shares_base_type_arc_and_omits_ordinal_past_i16_max() {
        use parquet2::error::Error as Pq2Error;
        use parquet2::metadata::SchemaDescriptor;
        use parquet2::page::CompressedPage;
        use parquet2::schema::types::{FieldInfo, ParquetType, PhysicalType};
        use parquet2::schema::Repetition;
        use parquet2::write::{write_row_group, DynIter, DynStreamingIterator};
        use std::sync::Arc;

        // 1. Wide 5,000-column group shares a single `Arc<ParquetType>` across all leaf descriptors.
        const LEAF_COUNT: usize = 5_000;
        let leaves: Vec<ParquetType> = (0..LEAF_COUNT)
            .map(|i| {
                ParquetType::try_from_primitive(
                    format!("c{i}"),
                    PhysicalType::Int64,
                    Repetition::Optional,
                    None,
                    None,
                    None,
                )
                .unwrap()
            })
            .collect();
        let wide_group = ParquetType::GroupType {
            field_info: FieldInfo {
                name: "wide".to_string(),
                repetition: Repetition::Optional,
                id: None,
            },
            logical_type: None,
            converted_type: None,
            fields: leaves,
        };
        let descr = SchemaDescriptor::try_new("root".to_string(), vec![wide_group]).unwrap();
        assert_eq!(descr.columns().len(), LEAF_COUNT);
        let first_base = &descr.columns()[0].base_type;
        for col in descr.columns() {
            assert!(Arc::ptr_eq(first_base, &col.base_type));
        }

        // 2. Row group ordinal omits optional Thrift field past `i16::MAX` instead of failing.
        let mut sink = Vec::new();
        let (rg_max, _, _, _) = write_row_group(
            &mut sink,
            4,
            &[],
            DynIter::new(std::iter::empty::<
                std::result::Result<DynStreamingIterator<'_, CompressedPage, Pq2Error>, Pq2Error>,
            >()),
            &None,
            i16::MAX as usize,
            0.01,
            &[],
        )
        .unwrap();
        assert_eq!(rg_max.ordinal, Some(i16::MAX));

        let (rg_over, _, _, _) = write_row_group(
            &mut sink,
            4,
            &[],
            DynIter::new(std::iter::empty::<
                std::result::Result<DynStreamingIterator<'_, CompressedPage, Pq2Error>, Pq2Error>,
            >()),
            &None,
            i16::MAX as usize + 1,
            0.01,
            &[],
        )
        .unwrap();
        assert_eq!(rg_over.ordinal, None);
    }
}
