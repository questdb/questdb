/*******************************************************************************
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

//! JNI bindings for `ParquetMetaFileReader` (Java class
//! `io.questdb.cairo.ParquetMetaFileReader`).
//!
//! These bindings let the Java reader cache a parsed [`ParquetMetaReader`]
//! across repeated JNI calls — row-group filter pruning, row-group decode,
//! and footer field reads (`readSeqTxn0`, `readPartitionMeta0`) — instead
//! of re-parsing the `_pm` header/footer on every call. The Java side
//! allocates the native handle lazily on first use, bound to the resolved
//! MVCC snapshot, and frees it via `clear()` / `close()`.
#![allow(clippy::not_unsafe_ptr_arg_deref)]

use crate::parquet::error::{fmt_err, ParquetResult};
use crate::parquet_metadata::reader::ParquetMetaReader;
use crate::parquet_metadata::types::{SeqTxn, DEDUP_SORT_VERSION_UNSET};
use crate::parquet_read::page_index::RfPageFilterDesc;
use crate::parquet_read::ColumnFilterPacked;
use jni::objects::JClass;
use jni::sys::jboolean;
use jni::JNIEnv;
use std::slice;
use std::sync::Arc;

/// Holds a parsed [`ParquetMetaReader`] whose backing slice is owned by the
/// Java mmap. The `'static` lifetime is a documented lie — the actual data
/// is owned by Java and the Java side guarantees the data outlives this
/// reader by calling `destroyNativeReader` before unmapping the file.
///
/// SAFETY: callers MUST destroy this struct before munmapping the
/// underlying `_pm` file. The reference pattern is
/// `ParquetMetaFileReader.unmapAndClear()` in the Java tree:
/// `clear()` first, then `munmap`.
pub struct JniParquetMetaReader {
    inner: ParquetMetaReader<'static>,
    source_id: u64,
}

impl JniParquetMetaReader {
    /// Builds a reader by interpreting `[data_ptr, data_ptr + data_size)`
    /// as a `_pm` file. Validation (header/footer parsing, format version
    /// check) happens once here and is amortized across every subsequent
    /// `canSkipRowGroup` call.
    ///
    /// SAFETY: `data_ptr` must point to at least `data_size` valid bytes
    /// that remain mapped for the lifetime of the returned reader. The
    /// caller (Java side) is responsible for upholding this contract.
    unsafe fn new(data_ptr: *const u8, data_size: u64) -> ParquetResult<Self> {
        let data_size_usize = usize::try_from(data_size).map_err(|_| {
            fmt_err!(
                InvalidLayout,
                "_pm file size {} exceeds addressable range",
                data_size
            )
        })?;
        let data: &[u8] = slice::from_raw_parts(data_ptr, data_size_usize);
        // Lifetime extension: the slice borrows from a Java-owned mmap. The
        // Java side guarantees the mmap outlives this reader.
        let data: &'static [u8] = std::mem::transmute::<&[u8], &'static [u8]>(data);
        let inner = ParquetMetaReader::from_file_size(data, data_size)?;
        Ok(Self {
            inner,
            source_id: crate::parquet_read::next_parquet_source_id(),
        })
    }

    pub fn reader(&self) -> &ParquetMetaReader<'static> {
        &self.inner
    }

    #[inline]
    pub fn source_id(&self) -> u64 {
        self.source_id
    }
}

/// Parses `[addr, addr + file_size)` and returns the cached reader handle.
/// With `verify_checksum` set, also verifies the CRC32 stored in the footer
/// before returning — the Java side requests this on the once-per-open
/// parse so the verification's parse work is kept as the handle rather
/// than discarded.
#[no_mangle]
pub extern "system" fn Java_io_questdb_cairo_ParquetMetaFileReader_createNativeReader(
    mut env: JNIEnv,
    _class: JClass,
    addr: *const u8,
    file_size: u64,
    verify_checksum: jboolean,
) -> *mut JniParquetMetaReader {
    let env = &mut env;
    if addr.is_null() {
        let err = fmt_err!(InvalidLayout, "_pm file pointer is null");
        return err.into_cairo_exception().throw(env);
    }
    let res = unsafe { JniParquetMetaReader::new(addr, file_size) }.and_then(|reader| {
        if verify_checksum != 0 {
            reader.reader().verify_checksum()?;
        }
        Ok(reader)
    });
    match res {
        Ok(reader) => Arc::into_raw(Arc::new(reader)) as *mut JniParquetMetaReader,
        Err(mut err) => {
            err.add_context("error in ParquetMetaFileReader.createNativeReader");
            err.into_cairo_exception().throw(env)
        }
    }
}

#[no_mangle]
pub extern "system" fn Java_io_questdb_cairo_ParquetMetaFileReader_retainNativeReader(
    _env: JNIEnv,
    _class: JClass,
    ptr: *const JniParquetMetaReader,
) {
    if !ptr.is_null() {
        // SAFETY: caller holds a live Arc reference from createNativeReader / retainNativeReader.
        unsafe { Arc::increment_strong_count(ptr) };
    }
}

#[no_mangle]
pub extern "system" fn Java_io_questdb_cairo_ParquetMetaFileReader_destroyNativeReader(
    _env: JNIEnv,
    _class: JClass,
    ptr: *mut JniParquetMetaReader,
) {
    if !ptr.is_null() {
        // SAFETY: balances createNativeReader / retainNativeReader.
        drop(unsafe { Arc::from_raw(ptr) });
    }
}

/// Writes `(total_row_count, squash_tracker)` as two i64s to
/// `[dest_addr, dest_addr + 16)`, read off the cached reader at `ptr`.
/// `total_row_count` sums `num_rows` across every row group of the footer
/// the reader is bound to. `squash_tracker` is `-1` when the
/// `SQUASH_TRACKER` header bit is absent. Lets the enterprise build
/// retrieve both values in a single JNI call.
#[no_mangle]
pub extern "system" fn Java_io_questdb_cairo_ParquetMetaFileReader_readPartitionMeta0(
    mut env: JNIEnv,
    _class: JClass,
    ptr: *const JniParquetMetaReader,
    dest_addr: i64,
) {
    let env = &mut env;
    if ptr.is_null() {
        let err = fmt_err!(InvalidLayout, "JniParquetMetaReader pointer is null");
        let _: () = err.into_cairo_exception().throw(env);
        return;
    }
    if dest_addr == 0 {
        let err = fmt_err!(InvalidLayout, "dest_addr is null");
        let _: () = err.into_cairo_exception().throw(env);
        return;
    }
    let jni_reader = unsafe { &*ptr };
    match read_partition_meta_impl(jni_reader.reader()) {
        Ok((row_count, squash_tracker)) => unsafe {
            let dest = dest_addr as *mut i64;
            dest.write_unaligned(row_count);
            dest.add(1).write_unaligned(squash_tracker);
        },
        Err(mut err) => {
            err.add_context("error in ParquetMetaFileReader.readPartitionMeta");
            let _: () = err.into_cairo_exception().throw(env);
        }
    }
}

/// Returns `(total_row_count, squash_tracker)` from a parsed reader.
/// Split from the JNI wrapper so unit tests can exercise the row-count
/// accumulator without constructing a `JNIEnv`.
fn read_partition_meta_impl(reader: &ParquetMetaReader) -> ParquetResult<(i64, i64)> {
    let mut row_count: i64 = 0;
    for i in 0..reader.row_group_count() as usize {
        let rg = reader.row_group(i)?;
        let n = i64::try_from(rg.num_rows()).map_err(|_| {
            fmt_err!(
                InvalidLayout,
                "row group {} num_rows {} exceeds i64::MAX",
                i,
                rg.num_rows()
            )
        })?;
        row_count = row_count.checked_add(n).ok_or_else(|| {
            fmt_err!(
                InvalidLayout,
                "sum of row group row counts overflows i64 at row group {}",
                i
            )
        })?;
    }
    let squash_tracker = reader.squash_tracker().unwrap_or(-1);
    Ok((row_count, squash_tracker))
}

/// Returns the `seq_txn` of the footer the cached reader at `ptr` is bound
/// to (the snapshot the Java side resolved), `-1` when that footer's
/// `SEQ_TXN` bit is absent. A pure field read off the parsed footer; no
/// reparse.
#[no_mangle]
pub extern "system" fn Java_io_questdb_cairo_ParquetMetaFileReader_readSeqTxn0(
    mut env: JNIEnv,
    _class: JClass,
    ptr: *const JniParquetMetaReader,
) -> i64 {
    let env = &mut env;
    if ptr.is_null() {
        let err = fmt_err!(InvalidLayout, "JniParquetMetaReader pointer is null");
        return err.into_cairo_exception().throw(env);
    }
    let jni_reader = unsafe { &*ptr };
    read_seq_txn_impl(jni_reader.reader())
}

/// Returns the parsed footer's `seq_txn`, `-1` when the `SEQ_TXN` bit is
/// absent. Split from the JNI wrapper for unit tests.
fn read_seq_txn_impl(reader: &ParquetMetaReader) -> i64 {
    reader.seq_txn().unwrap_or(SeqTxn::UNSET).get()
}

#[no_mangle]
pub extern "system" fn Java_io_questdb_cairo_ParquetMetaFileReader_canSkipRowGroupInMeta0(
    mut env: JNIEnv,
    _class: JClass,
    ptr: *const JniParquetMetaReader,
    row_group_index: u32,
    filters_ptr: *const ColumnFilterPacked,
    filter_count: u32,
    filter_buf_end: u64,
) -> bool {
    let env = &mut env;
    let res = (|| -> ParquetResult<bool> {
        if ptr.is_null() || !ptr.is_aligned() {
            return Err(fmt_err!(
                InvalidLayout,
                "JniParquetMetaReader pointer is null or misaligned"
            ));
        }
        if filter_count > 0 && (filters_ptr.is_null() || !filters_ptr.is_aligned()) {
            return Err(fmt_err!(
                InvalidLayout,
                "filters pointer is null or misaligned with non-zero filter count"
            ));
        }
        debug_assert!(
            (filter_count as usize) <= 1 << 24,
            "implausible filter_count: {}",
            filter_count
        );
        let jni_reader = unsafe { &*ptr };
        let filters: &[ColumnFilterPacked] = if filter_count == 0 {
            &[]
        } else {
            unsafe { slice::from_raw_parts(filters_ptr, filter_count as usize) }
        };
        crate::parquet_metadata::skip::can_skip_row_group(
            jni_reader.reader(),
            row_group_index as usize,
            filters,
            filter_buf_end,
        )
    })();
    match res {
        Ok(skip) => skip,
        Err(mut err) => {
            err.add_context("error in ParquetMetaFileReader.canSkipRowGroup");
            err.into_cairo_exception().throw(env)
        }
    }
}

/// Evaluates static `filters` and dynamic single-key [`RfPageFilterDesc`] runtime filters against
/// `_pm` row-group statistics and inline Bloom filters.
///
/// Returns `-2` to keep the row group, `-1` when skipped by static `filters`, or `rf_idx >= 0`
/// when skipped by `rf_filters[rf_idx]`.
#[no_mangle]
#[allow(clippy::too_many_arguments)]
pub extern "system" fn Java_io_questdb_cairo_ParquetMetaFileReader_canSkipRowGroupInMetaWithRf0(
    mut env: JNIEnv,
    _class: JClass,
    ptr: *const JniParquetMetaReader,
    row_group_index: u32,
    filters_ptr: *const ColumnFilterPacked,
    filter_count: u32,
    filter_buf_end: u64,
    rf_filters_ptr: *const RfPageFilterDesc,
    rf_filter_count: i32,
) -> i32 {
    let env = &mut env;
    let res = (|| -> ParquetResult<i32> {
        if ptr.is_null() || !ptr.is_aligned() {
            return Err(fmt_err!(
                InvalidLayout,
                "JniParquetMetaReader pointer is null or misaligned"
            ));
        }
        if filter_count > 0 && (filters_ptr.is_null() || !filters_ptr.is_aligned()) {
            return Err(fmt_err!(
                InvalidLayout,
                "filters pointer is null or misaligned with non-zero filter count"
            ));
        }
        if rf_filter_count < 0 {
            return Err(fmt_err!(
                InvalidLayout,
                "negative runtime filter count {}",
                rf_filter_count
            ));
        }
        if rf_filter_count > 0 && (rf_filters_ptr.is_null() || !rf_filters_ptr.is_aligned()) {
            return Err(fmt_err!(
                InvalidLayout,
                "rf_filters pointer is null or misaligned"
            ));
        }
        debug_assert!(
            (filter_count as usize) <= 1 << 24,
            "implausible filter_count: {}",
            filter_count
        );
        let jni_reader = unsafe { &*ptr };
        let filters: &[ColumnFilterPacked] = if filter_count == 0 {
            &[]
        } else {
            unsafe { slice::from_raw_parts(filters_ptr, filter_count as usize) }
        };
        let rf_filters: &[RfPageFilterDesc] = if rf_filter_count == 0 {
            &[]
        } else {
            unsafe { slice::from_raw_parts(rf_filters_ptr, rf_filter_count as usize) }
        };
        crate::parquet_metadata::skip::can_skip_row_group_with_rf(
            jni_reader.reader(),
            row_group_index as usize,
            filters,
            filter_buf_end,
            rf_filters,
        )
    })();
    match res {
        Ok(code) => code,
        Err(mut err) => {
            err.add_context("error in ParquetMetaFileReader.canSkipRowGroupInMetaWithRf");
            err.into_cairo_exception().throw(env)
        }
    }
}

/// Returns whether row groups `[row_group_lo..=row_group_hi]` are collectively in the dedup key
/// order of `dedup_sort_version`: every row group claims `dedup_sort_version`, and at every
/// boundary between adjacent row groups whose timestamps are not strictly separated, both row
/// groups store boundary keys and `prev.last_key <= next.first_key`.
#[no_mangle]
pub extern "system" fn Java_io_questdb_cairo_ParquetMetaFileReader_isRowGroupRangeDedupKeyOrdered0(
    mut env: JNIEnv,
    _class: JClass,
    ptr: *const JniParquetMetaReader,
    row_group_lo: i32,
    row_group_hi: i32,
    dedup_sort_version: i64,
) -> bool {
    let env = &mut env;
    let res = (|| -> ParquetResult<bool> {
        if ptr.is_null() {
            return Err(fmt_err!(
                InvalidLayout,
                "JniParquetMetaReader pointer is null"
            ));
        }
        if row_group_lo < 0 || row_group_hi < row_group_lo {
            return Err(fmt_err!(
                InvalidLayout,
                "invalid row group range [{}, {}]",
                row_group_lo,
                row_group_hi
            ));
        }
        let jni_reader = unsafe { &*ptr };
        is_row_group_range_dedup_key_ordered_impl(
            jni_reader.reader(),
            row_group_lo as usize,
            row_group_hi as usize,
            dedup_sort_version,
        )
    })();
    match res {
        Ok(ordered) => ordered,
        Err(mut err) => {
            err.add_context("error in ParquetMetaFileReader.isRowGroupRangeDedupKeyOrdered");
            err.into_cairo_exception().throw(env)
        }
    }
}

fn is_row_group_range_dedup_key_ordered_impl(
    reader: &ParquetMetaReader,
    row_group_lo: usize,
    row_group_hi: usize,
    dedup_sort_version: i64,
) -> ParquetResult<bool> {
    if dedup_sort_version == DEDUP_SORT_VERSION_UNSET {
        return Ok(false);
    }
    let rg_count = reader.row_group_count() as usize;
    if row_group_hi >= rg_count {
        return Err(fmt_err!(
            InvalidLayout,
            "row group range [{}, {}] out of bounds (row_group_count={})",
            row_group_lo,
            row_group_hi,
            rg_count
        ));
    }
    let footer = reader.footer();
    for rg in row_group_lo..=row_group_hi {
        if footer.row_group_dedup_sort_version(rg)? != dedup_sort_version {
            return Ok(false);
        }
    }
    if row_group_lo == row_group_hi {
        return Ok(true);
    }
    let ts_col = reader.designated_timestamp().map(|i| i as usize);
    for rg in row_group_lo..row_group_hi {
        if let Some(ts_idx) = ts_col {
            let prev_chunk = reader.row_group(rg)?.column_chunk(ts_idx)?;
            let next_chunk = reader.row_group(rg + 1)?.column_chunk(ts_idx)?;
            let prev_flags = prev_chunk.stat_flags();
            let next_flags = next_chunk.stat_flags();
            if prev_flags.has_max_stat()
                && prev_flags.is_max_inlined()
                && next_flags.has_min_stat()
                && next_flags.is_min_inlined()
            {
                let prev_max = prev_chunk.max_stat as i64;
                let next_min = next_chunk.min_stat as i64;
                if prev_max < next_min {
                    continue;
                }
                if prev_max > next_min {
                    return Ok(false);
                }
            }
        }
        let (Some((_, prev_last)), Some((next_first, _))) = (
            reader.row_group_dedup_sort_keys(rg)?,
            reader.row_group_dedup_sort_keys(rg + 1)?,
        ) else {
            return Ok(false);
        };
        if prev_last > next_first {
            return Ok(false);
        }
    }
    Ok(true)
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::parquet_metadata::column_chunk::ColumnChunkRaw;
    use crate::parquet_metadata::row_group::RowGroupBlockBuilder;
    use crate::parquet_metadata::skip::can_skip_row_group;
    use crate::parquet_metadata::types::{
        encode_stat_sizes, Codec, ColumnFlags, FieldRepetition, StatFlags,
    };
    use crate::parquet_metadata::writer::ParquetMetaWriter;
    use crate::parquet_read::{FILTER_OP_EQ, FILTER_OP_GT, FILTER_OP_IS_NULL, FILTER_OP_LT};
    use qdb_core::col_type::ColumnTypeTag;

    /// Physical type ordinal for Int64 in the `_pm` format.
    const PHYS_INT64: u8 = 2;

    fn make_filter(
        column_index: u32,
        count: u32,
        op: u8,
        ptr: u64,
        col_type: i32,
    ) -> ColumnFilterPacked {
        ColumnFilterPacked {
            col_idx_and_count: (column_index as u64)
                | (((count as u64) & 0x00FF_FFFF) << 32)
                | ((op as u64) << 56),
            ptr,
            column_type: col_type as u64,
        }
    }

    /// Builds a `_pm` file with one Long column carrying min/max stats for
    /// each row group entry. Each entry is `(num_rows, null_count, min, max)`.
    fn build_long_parquet_meta(row_groups: &[(u64, u64, i64, i64)]) -> Vec<u8> {
        let mut writer = ParquetMetaWriter::new();
        writer
            .designated_timestamp(-1)
            .add_column(
                "val",
                0,
                ColumnTypeTag::Long as i32,
                ColumnFlags::new().with_repetition(FieldRepetition::Optional),
                0,
                PHYS_INT64,
                0,
                1,
            )
            .parquet_footer(0, 0);

        for &(num_rows, null_count, min, max) in row_groups {
            let mut rg = RowGroupBlockBuilder::new(1);
            rg.set_num_rows(num_rows);

            let mut chunk = ColumnChunkRaw::zeroed();
            chunk.codec = Codec::Uncompressed as u8;
            chunk.num_values = num_rows;
            chunk.null_count = null_count;
            chunk.stat_flags = StatFlags::new()
                .with_min(true, true)
                .with_max(true, true)
                .with_null_count()
                .0;
            chunk.stat_sizes = encode_stat_sizes(8, 8);
            chunk.min_stat = min as u64;
            chunk.max_stat = max as u64;
            rg.set_column_chunk(0, chunk).unwrap();

            writer.add_row_group(rg);
        }

        let (bytes, _) = writer.finish().unwrap();
        bytes
    }

    #[test]
    fn create_destroy_no_use() {
        let bytes = build_long_parquet_meta(&[(100, 0, 10, 200)]);
        let reader = unsafe { JniParquetMetaReader::new(bytes.as_ptr(), bytes.len() as u64) }
            .expect("reader should construct from valid _pm file");
        assert_eq!(reader.reader().column_count(), 1);
        assert_eq!(reader.reader().row_group_count(), 1);
        // Drop simulates destroyNativeReader.
    }

    #[test]
    fn create_invalid_file_too_small() {
        let buf = [0u8; 3];
        let res = unsafe { JniParquetMetaReader::new(buf.as_ptr(), buf.len() as u64) };
        assert!(res.is_err(), "expected Err for 3-byte buffer");
    }

    #[test]
    fn create_invalid_footer_length() {
        // Trailer claims a footer length larger than the file.
        let mut buf = [0u8; 20];
        buf[16..20].copy_from_slice(&0xFFFF_FFFFu32.to_le_bytes());
        let res = unsafe { JniParquetMetaReader::new(buf.as_ptr(), buf.len() as u64) };
        assert!(res.is_err(), "expected Err for invalid footer length");
    }

    #[test]
    fn can_skip_no_filters_returns_false() {
        let bytes = build_long_parquet_meta(&[(100, 0, 10, 200)]);
        let jni_reader =
            unsafe { JniParquetMetaReader::new(bytes.as_ptr(), bytes.len() as u64) }.unwrap();
        let result = can_skip_row_group(jni_reader.reader(), 0, &[], 0).unwrap();
        assert!(!result, "no filters → cannot skip");
    }

    #[test]
    fn can_skip_eq_outside_min_max_via_cached_reader() {
        // [10, 200], EQ 999 → outside range, skip.
        let bytes = build_long_parquet_meta(&[(100, 0, 10, 200)]);
        let jni_reader =
            unsafe { JniParquetMetaReader::new(bytes.as_ptr(), bytes.len() as u64) }.unwrap();
        let value: i64 = 999;
        let filter = make_filter(
            0,
            1,
            FILTER_OP_EQ,
            &value as *const i64 as u64,
            ColumnTypeTag::Long as i32,
        );
        let buf_end = unsafe { (&value as *const i64).add(1) } as u64;
        let result = can_skip_row_group(jni_reader.reader(), 0, &[filter], buf_end).unwrap();
        assert!(result, "EQ 999 outside [10,200] → skip");
    }

    #[test]
    fn can_skip_eq_inside_min_max_via_cached_reader() {
        let bytes = build_long_parquet_meta(&[(100, 0, 10, 200)]);
        let jni_reader =
            unsafe { JniParquetMetaReader::new(bytes.as_ptr(), bytes.len() as u64) }.unwrap();
        let value: i64 = 50;
        let filter = make_filter(
            0,
            1,
            FILTER_OP_EQ,
            &value as *const i64 as u64,
            ColumnTypeTag::Long as i32,
        );
        let buf_end = unsafe { (&value as *const i64).add(1) } as u64;
        let result = can_skip_row_group(jni_reader.reader(), 0, &[filter], buf_end).unwrap();
        assert!(!result, "EQ 50 inside [10,200] → cannot skip");
    }

    #[test]
    fn can_skip_lt_below_min_via_cached_reader() {
        let bytes = build_long_parquet_meta(&[(100, 0, 10, 200)]);
        let jni_reader =
            unsafe { JniParquetMetaReader::new(bytes.as_ptr(), bytes.len() as u64) }.unwrap();
        let value: i64 = 10;
        let filter = make_filter(
            0,
            1,
            FILTER_OP_LT,
            &value as *const i64 as u64,
            ColumnTypeTag::Long as i32,
        );
        let buf_end = unsafe { (&value as *const i64).add(1) } as u64;
        let result = can_skip_row_group(jni_reader.reader(), 0, &[filter], buf_end).unwrap();
        assert!(result, "LT 10 with min=10 → all values >= 10, skip");
    }

    #[test]
    fn can_skip_gt_above_max_via_cached_reader() {
        let bytes = build_long_parquet_meta(&[(100, 0, 10, 200)]);
        let jni_reader =
            unsafe { JniParquetMetaReader::new(bytes.as_ptr(), bytes.len() as u64) }.unwrap();
        let value: i64 = 200;
        let filter = make_filter(
            0,
            1,
            FILTER_OP_GT,
            &value as *const i64 as u64,
            ColumnTypeTag::Long as i32,
        );
        let buf_end = unsafe { (&value as *const i64).add(1) } as u64;
        let result = can_skip_row_group(jni_reader.reader(), 0, &[filter], buf_end).unwrap();
        assert!(result, "GT 200 with max=200 → all values <= 200, skip");
    }

    #[test]
    fn can_skip_is_null_when_no_nulls_via_cached_reader() {
        let bytes = build_long_parquet_meta(&[(100, 0, 10, 200)]);
        let jni_reader =
            unsafe { JniParquetMetaReader::new(bytes.as_ptr(), bytes.len() as u64) }.unwrap();
        let filter = make_filter(0, 0, FILTER_OP_IS_NULL, 0, ColumnTypeTag::Long as i32);
        let result = can_skip_row_group(jni_reader.reader(), 0, &[filter], 0).unwrap();
        assert!(result, "IS NULL with null_count=0 → skip");
    }

    #[test]
    fn can_skip_row_group_index_out_of_range() {
        let bytes = build_long_parquet_meta(&[(100, 0, 10, 200)]);
        let jni_reader =
            unsafe { JniParquetMetaReader::new(bytes.as_ptr(), bytes.len() as u64) }.unwrap();
        let res = can_skip_row_group(jni_reader.reader(), 5, &[], 0);
        assert!(res.is_err(), "row group index 5 out of range");
    }

    /// Builds a `_pm` with the given row-group sizes and optional
    /// squash_tracker / seq_txn values.
    fn build_parquet_meta_with_row_groups(
        row_group_sizes: &[u64],
        squash_tracker: Option<i64>,
        seq_txn: Option<i64>,
    ) -> Vec<u8> {
        let mut writer = ParquetMetaWriter::new();
        writer
            .designated_timestamp(-1)
            .add_column(
                "val",
                0,
                ColumnTypeTag::Long as i32,
                ColumnFlags::new().with_repetition(FieldRepetition::Optional),
                0,
                PHYS_INT64,
                0,
                1,
            )
            .parquet_footer(0, 0);
        if let Some(tracker) = squash_tracker {
            writer.squash_tracker(tracker);
        }
        if let Some(value) = seq_txn {
            writer.seq_txn(SeqTxn::new(value));
        }
        for &num_rows in row_group_sizes {
            let mut rg = RowGroupBlockBuilder::new(1);
            rg.set_num_rows(num_rows);
            let mut chunk = ColumnChunkRaw::zeroed();
            chunk.codec = Codec::Uncompressed as u8;
            chunk.num_values = num_rows;
            rg.set_column_chunk(0, chunk).unwrap();
            writer.add_row_group(rg);
        }
        let (bytes, _) = writer.finish().unwrap();
        bytes
    }

    #[test]
    fn read_partition_meta_sums_row_groups_and_returns_tracker() {
        let bytes = build_parquet_meta_with_row_groups(&[100, 250], Some(42), None);
        let reader = ParquetMetaReader::from_file_size(&bytes, bytes.len() as u64).unwrap();
        let (row_count, squash_tracker) = read_partition_meta_impl(&reader).unwrap();
        assert_eq!(row_count, 350);
        assert_eq!(squash_tracker, 42);
    }

    #[test]
    fn read_partition_meta_returns_neg_one_when_tracker_absent() {
        let bytes = build_parquet_meta_with_row_groups(&[10, 20, 30], None, None);
        let reader = ParquetMetaReader::from_file_size(&bytes, bytes.len() as u64).unwrap();
        let (row_count, squash_tracker) = read_partition_meta_impl(&reader).unwrap();
        assert_eq!(row_count, 60);
        assert_eq!(squash_tracker, -1);
    }

    #[test]
    fn read_partition_meta_handles_zero_row_groups() {
        // _pm with no row groups is unusual but must not underflow the accumulator.
        let bytes = build_parquet_meta_with_row_groups(&[], Some(7), None);
        let reader = ParquetMetaReader::from_file_size(&bytes, bytes.len() as u64).unwrap();
        let (row_count, squash_tracker) = read_partition_meta_impl(&reader).unwrap();
        assert_eq!(row_count, 0);
        assert_eq!(squash_tracker, 7);
    }

    #[test]
    fn read_seq_txn_returns_value_when_present() {
        let bytes = build_parquet_meta_with_row_groups(&[100], None, Some(11));
        let reader = ParquetMetaReader::from_file_size(&bytes, bytes.len() as u64).unwrap();
        assert_eq!(read_seq_txn_impl(&reader), 11);
    }

    #[test]
    fn read_seq_txn_returns_neg_one_when_absent() {
        let bytes = build_parquet_meta_with_row_groups(&[100], Some(42), None);
        let reader = ParquetMetaReader::from_file_size(&bytes, bytes.len() as u64).unwrap();
        assert_eq!(read_seq_txn_impl(&reader), -1);
    }

    #[test]
    fn read_seq_txn_selects_footer_by_committed_size() {
        // Two-footer MVCC chain: a reader bound at a committed size sees the
        // footer that size's trailer locates, so a reader at the old size
        // must yield the old seq_txn and one at the new size the new value.
        // This is the contract ParquetMetaFileReader relies on when it binds
        // the cached native reader to the resolved (possibly older)
        // snapshot size.
        use crate::parquet_metadata::types::HEADER_PARQUET_META_FILE_SIZE_OFF;
        use crate::parquet_metadata::writer::ParquetMetaUpdateWriter;

        let old_bytes = build_parquet_meta_with_row_groups(&[100], None, Some(11));
        let old_size = old_bytes.len() as u64;

        let mut updater = ParquetMetaUpdateWriter::new(&old_bytes, old_size).unwrap();
        updater.seq_txn(SeqTxn::new(12));
        let (append_bytes, new_size) = updater.finish().unwrap();

        let mut full = old_bytes;
        full.extend_from_slice(&append_bytes);
        full[HEADER_PARQUET_META_FILE_SIZE_OFF..HEADER_PARQUET_META_FILE_SIZE_OFF + 8]
            .copy_from_slice(&new_size.to_le_bytes());

        let old_reader = ParquetMetaReader::from_file_size(&full, old_size).unwrap();
        assert_eq!(read_seq_txn_impl(&old_reader), 11);
        let new_reader = ParquetMetaReader::from_file_size(&full, new_size).unwrap();
        assert_eq!(read_seq_txn_impl(&new_reader), 12);
    }

    #[test]
    fn cached_reader_handles_multiple_row_groups() {
        // Three row groups with disjoint ranges. The same JniParquetMetaReader
        // instance is reused for all three checks — this exercises the
        // cached-reader path that the refactor was built for.
        let bytes =
            build_long_parquet_meta(&[(100, 0, 0, 99), (100, 0, 100, 199), (100, 0, 200, 299)]);
        let jni_reader =
            unsafe { JniParquetMetaReader::new(bytes.as_ptr(), bytes.len() as u64) }.unwrap();

        // EQ 50 should skip rg 1 and rg 2 but not rg 0.
        let value: i64 = 50;
        let filter = make_filter(
            0,
            1,
            FILTER_OP_EQ,
            &value as *const i64 as u64,
            ColumnTypeTag::Long as i32,
        );
        let buf_end = unsafe { (&value as *const i64).add(1) } as u64;

        let r0 = can_skip_row_group(jni_reader.reader(), 0, &[filter], buf_end).unwrap();
        let r1 = can_skip_row_group(jni_reader.reader(), 1, &[filter], buf_end).unwrap();
        let r2 = can_skip_row_group(jni_reader.reader(), 2, &[filter], buf_end).unwrap();
        assert!(!r0, "rg 0 [0..99] contains 50, cannot skip");
        assert!(r1, "rg 1 [100..199] does not contain 50, skip");
        assert!(r2, "rg 2 [200..299] does not contain 50, skip");
    }

    type DedupRowGroupSpec<'a> = (i64, i64, i64, Option<(&'a [u8], &'a [u8])>);

    fn build_dedup_sorted_meta(row_groups: &[DedupRowGroupSpec<'_>]) -> Vec<u8> {
        let mut writer = ParquetMetaWriter::new();
        writer
            .designated_timestamp(0)
            .add_column(
                "ts",
                0,
                ColumnTypeTag::Timestamp as i32,
                ColumnFlags::new().with_repetition(FieldRepetition::Required),
                0,
                PHYS_INT64,
                0,
                1,
            )
            .parquet_footer(0, 0);

        for &(min_ts, max_ts, version, keys) in row_groups {
            let mut rg = RowGroupBlockBuilder::new(1);
            rg.set_num_rows(10);
            if version != DEDUP_SORT_VERSION_UNSET {
                rg.set_dedup_sort_version(version);
            }
            if let Some((first, last)) = keys {
                rg.set_dedup_sort_keys(first.to_vec(), last.to_vec());
            }

            let mut chunk = ColumnChunkRaw::zeroed();
            chunk.codec = Codec::Uncompressed as u8;
            chunk.num_values = 10;
            chunk.stat_flags = StatFlags::new().with_min(true, true).with_max(true, true).0;
            chunk.stat_sizes = encode_stat_sizes(8, 8);
            chunk.min_stat = min_ts as u64;
            chunk.max_stat = max_ts as u64;
            rg.set_column_chunk(0, chunk).unwrap();
            writer.add_row_group(rg);
        }
        writer.finish().unwrap().0
    }

    #[test]
    fn dedup_key_ordered_range_checks_tied_and_disjoint_boundaries() {
        // rg0 [ts 1..3, keys 1..5]
        // rg1 [ts 3..3, keys 5..8]  (tied ts=3, equal boundary key 5 <= 5 -> ordered)
        // rg2 [ts 3..5, keys 9..12] (tied ts=3, strict boundary key 8 < 9 -> ordered)
        // rg3 [ts 6..7, keys 1..2]  (disjoint ts 5 < 6, smaller key ok -> ordered)
        // rg4 [ts 7..8, keys 1..9]  (tied ts=7, inverted boundary key 2 > 1 -> NOT ordered)
        let bytes = build_dedup_sorted_meta(&[
            (1, 3, 7, Some((&[1], &[5]))),
            (3, 3, 7, Some((&[5], &[8]))),
            (3, 5, 7, Some((&[9], &[12]))),
            (6, 7, 7, Some((&[1], &[2]))),
            (7, 8, 7, Some((&[1], &[9]))),
        ]);
        let reader = ParquetMetaReader::from_file_size(&bytes, bytes.len() as u64).unwrap();

        assert!(is_row_group_range_dedup_key_ordered_impl(&reader, 0, 0, 7).unwrap());
        assert!(is_row_group_range_dedup_key_ordered_impl(&reader, 0, 2, 7).unwrap());
        assert!(is_row_group_range_dedup_key_ordered_impl(&reader, 0, 3, 7).unwrap());
        assert!(!is_row_group_range_dedup_key_ordered_impl(&reader, 3, 4, 7).unwrap());
        assert!(!is_row_group_range_dedup_key_ordered_impl(&reader, 0, 4, 7).unwrap());
        assert!(!is_row_group_range_dedup_key_ordered_impl(&reader, 0, 2, 8).unwrap());
        assert!(!is_row_group_range_dedup_key_ordered_impl(
            &reader,
            0,
            2,
            DEDUP_SORT_VERSION_UNSET
        )
        .unwrap());
    }

    #[test]
    fn dedup_key_ordered_range_rejects_missing_keys_on_tied_boundary() {
        let bytes = build_dedup_sorted_meta(&[(3, 3, 7, Some((&[1], &[5]))), (3, 3, 7, None)]);
        let reader = ParquetMetaReader::from_file_size(&bytes, bytes.len() as u64).unwrap();
        assert!(is_row_group_range_dedup_key_ordered_impl(&reader, 0, 0, 7).unwrap());
        assert!(is_row_group_range_dedup_key_ordered_impl(&reader, 1, 1, 7).unwrap());
        assert!(!is_row_group_range_dedup_key_ordered_impl(&reader, 0, 1, 7).unwrap());
    }

    #[test]
    fn arc_retain_and_release_keeps_reader_alive_across_threads() {
        let bytes = build_dedup_sorted_meta(&[(1, 3, 7, Some((&[1], &[5]))), (4, 6, 7, None)]);
        let reader = unsafe { JniParquetMetaReader::new(bytes.as_ptr(), bytes.len() as u64) }
            .expect("valid _pm bytes");
        let ptr = Arc::into_raw(Arc::new(reader)) as *mut JniParquetMetaReader;
        let addr = ptr as usize;

        // Retain 4 extra references, spawn concurrent readers, then drop the original before
        // workers finish so Arc refcounting is exercised under contention.
        for _ in 0..4 {
            unsafe { Arc::increment_strong_count(ptr) };
        }
        let handles: Vec<_> = (0..4)
            .map(|_| {
                std::thread::spawn(move || {
                    let p = addr as *const JniParquetMetaReader;
                    let r = unsafe { &*p };
                    assert_eq!(r.reader().row_group_count(), 2);
                    assert_eq!(r.reader().column_count(), 1);
                    drop(unsafe { Arc::from_raw(p) });
                })
            })
            .collect();
        // Drop the creator's reference while worker threads still hold retained Arcs.
        drop(unsafe { Arc::from_raw(ptr) });
        for h in handles {
            h.join().unwrap();
        }
    }
}
