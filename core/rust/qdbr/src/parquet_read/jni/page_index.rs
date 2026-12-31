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

//! JNI bindings for Parquet Page Index (`OffsetIndex` + `ColumnIndex`), page-level
//! min/max/null pruning, coalesced explicit-IO index loading, and intra-row-group
//! page-aligned slicing.

use std::ops::Range;
use std::slice;
use std::sync::Arc;

use jni::objects::{JClass, JLongArray};
use jni::JNIEnv;

use crate::allocator::QdbAllocator;
use crate::parquet::error::{fmt_err, ParquetResult};
use crate::parquet_metadata::jni::reader::JniParquetMetaReader;
use crate::parquet_metadata::skip::{
    compute_rg_page_slices_in_meta, prune_row_group_pages_in_meta_with_rf,
};
use crate::parquet_read::column_chunk::ByteRange;
use crate::parquet_read::page_index::{FilePageIndex, RfPageFilterDesc, RowRangeResult};
use crate::parquet_read::{ColumnFilterPacked, DecodeContext, ParquetDecoder};

/// Buffer descriptor triple passed from Java for explicit-IO index reads:
/// `(file_offset, buf_addr, buf_len)`.
#[repr(C)]
#[derive(Clone, Copy)]
pub struct IoBufferSlice {
    pub file_offset: u64,
    pub buf_addr: u64,
    pub buf_len: u64,
}

unsafe fn decode_io_buffers<'a>(
    buf_meta_ptr: *const IoBufferSlice,
    buf_count: i32,
) -> ParquetResult<Vec<(u64, &'a [u8])>> {
    if buf_count <= 0 {
        return Ok(Vec::new());
    }
    if buf_meta_ptr.is_null() || !buf_meta_ptr.is_aligned() {
        return Err(fmt_err!(
            InvalidLayout,
            "io buffer meta pointer is null or misaligned"
        ));
    }
    let count = buf_count as usize;
    let metas = unsafe { slice::from_raw_parts(buf_meta_ptr, count) };
    let mut out: Vec<(u64, &'a [u8])> = Vec::with_capacity(count);
    for meta in metas {
        if meta.buf_len == 0 {
            out.push((meta.file_offset, &[]));
            continue;
        }
        if meta.buf_addr == 0 {
            return Err(fmt_err!(InvalidLayout, "io buffer address is null"));
        }
        let len = usize::try_from(meta.buf_len)
            .map_err(|_| fmt_err!(InvalidLayout, "io buffer length exceeds usize"))?;
        let slice = unsafe { slice::from_raw_parts(meta.buf_addr as *const u8, len) };
        out.push((meta.file_offset, slice));
    }
    Ok(out)
}

/// Writes `RowRangeResult` into `(out_ranges_ptr, out_max_ranges)` using the contract:
/// - `-1` = `All`
/// - `0` = `Empty`
/// - `N > 0` = `N` `(lo, hi)` `i64` pairs written
/// - `< -1` = buffer too small; `needed = -(ret + 2)` pairs required.
unsafe fn write_prune_result(
    result: RowRangeResult,
    out_ranges_ptr: *mut i64,
    out_max_ranges: i32,
) -> ParquetResult<i32> {
    match result {
        RowRangeResult::All => Ok(-1),
        RowRangeResult::Empty => Ok(0),
        RowRangeResult::Ranges(ranges) => {
            let count = ranges.len();
            if count == 0 {
                return Ok(0);
            }
            let max_ranges = out_max_ranges.max(0) as usize;
            if count > max_ranges {
                let needed = i32::try_from(count).unwrap_or(i32::MAX - 2);
                return Ok(-(needed.saturating_add(2)));
            }
            if out_ranges_ptr.is_null() {
                return Err(fmt_err!(InvalidLayout, "outRanges pointer is null"));
            }
            let dst = unsafe { slice::from_raw_parts_mut(out_ranges_ptr, count * 2) };
            for (i, r) in ranges.iter().enumerate() {
                dst[i * 2] = r.start as i64;
                dst[i * 2 + 1] = r.end as i64;
            }
            Ok(count as i32)
        }
    }
}

/// Writes slice ranges into `(out_ranges_ptr, out_max_ranges)` using the contract:
/// - `0` = empty
/// - `N > 0` = `N` `(lo, hi)` `i64` pairs written
/// - `< 0` = buffer too small; `needed = -ret` pairs required.
unsafe fn write_slice_result(
    slices: &[Range<usize>],
    out_ranges_ptr: *mut i64,
    out_max_ranges: i32,
) -> ParquetResult<i32> {
    let count = slices.len();
    if count == 0 {
        return Ok(0);
    }
    let max_ranges = out_max_ranges.max(0) as usize;
    if count > max_ranges {
        let needed = i32::try_from(count).unwrap_or(i32::MAX);
        return Ok(-needed);
    }
    if out_ranges_ptr.is_null() {
        return Err(fmt_err!(InvalidLayout, "outRanges pointer is null"));
    }
    let dst = unsafe { slice::from_raw_parts_mut(out_ranges_ptr, count * 2) };
    for (i, r) in slices.iter().enumerate() {
        dst[i * 2] = r.start as i64;
        dst[i * 2 + 1] = r.end as i64;
    }
    Ok(count as i32)
}

#[no_mangle]
pub extern "system" fn Java_io_questdb_cairo_ParquetMetaFileReader_createPageIndexFromFooter0(
    _env: JNIEnv,
    _class: JClass,
    allocator: *const QdbAllocator,
    footer_ptr: *const u8,
    footer_len: i64,
    row_group_count: i32,
    column_count: i32,
) -> *const FilePageIndex {
    if allocator.is_null()
        || footer_ptr.is_null()
        || footer_len <= 0
        || row_group_count <= 0
        || column_count <= 0
    {
        return std::ptr::null();
    }
    let Ok(len) = usize::try_from(footer_len) else {
        return std::ptr::null();
    };
    let footer_bytes = unsafe { slice::from_raw_parts(footer_ptr, len) };
    let alloc = unsafe { &*allocator }.clone();
    match FilePageIndex::from_thrift_footer(
        footer_bytes,
        row_group_count as usize,
        column_count as usize,
        alloc,
    ) {
        Some(arc) => Arc::into_raw(arc),
        None => std::ptr::null(),
    }
}

#[no_mangle]
pub extern "system" fn Java_io_questdb_cairo_ParquetMetaFileReader_retainPageIndex0(
    _env: JNIEnv,
    _class: JClass,
    page_index_ptr: *const FilePageIndex,
) {
    if !page_index_ptr.is_null() {
        // SAFETY: caller holds a live Arc reference created by createPageIndexFromFooter0.
        unsafe { Arc::increment_strong_count(page_index_ptr) };
    }
}

#[no_mangle]
pub extern "system" fn Java_io_questdb_cairo_ParquetMetaFileReader_releasePageIndex0(
    _env: JNIEnv,
    _class: JClass,
    page_index_ptr: *const FilePageIndex,
) {
    if !page_index_ptr.is_null() {
        // SAFETY: balances createPageIndexFromFooter0 / retainPageIndex0.
        drop(unsafe { Arc::from_raw(page_index_ptr) });
    }
}

#[no_mangle]
#[allow(clippy::too_many_arguments)]
pub extern "system" fn Java_io_questdb_cairo_ParquetMetaFileReader_planRgIndexRanges0(
    mut env: JNIEnv,
    _class: JClass,
    page_index_ptr: *const FilePageIndex,
    row_group_index: i32,
    filters_ptr: *const ColumnFilterPacked,
    filter_count: i32,
    offset_cols_ptr: *const i32,
    offset_cols_count: i32,
    file_size: i64,
    gap_bytes: i64,
    out_ranges_ptr: *mut u64,
    out_max_ranges: i32,
) -> i32 {
    if page_index_ptr.is_null() || row_group_index < 0 || file_size <= 0 {
        return 0;
    }
    let res = (|| -> ParquetResult<i32> {
        let page_index = unsafe { &*page_index_ptr };
        let mut filter_cols = Vec::new();
        if filter_count > 0 {
            if filters_ptr.is_null() {
                return Err(fmt_err!(InvalidLayout, "filters pointer is null"));
            }
            let filters = unsafe { slice::from_raw_parts(filters_ptr, filter_count as usize) };
            filter_cols.reserve(filters.len());
            for f in filters {
                filter_cols.push((f.col_idx_and_count & 0xFFFF_FFFF) as usize);
            }
        }
        let mut offset_cols = Vec::new();
        if offset_cols_count > 0 {
            if offset_cols_ptr.is_null() {
                return Err(fmt_err!(InvalidLayout, "offsetCols pointer is null"));
            }
            let raw_cols =
                unsafe { slice::from_raw_parts(offset_cols_ptr, offset_cols_count as usize) };
            offset_cols.reserve(raw_cols.len());
            for &c in raw_cols {
                if c >= 0 {
                    offset_cols.push(c as usize);
                }
            }
        }
        let mut ranges: Vec<ByteRange> = Vec::new();
        page_index.plan_rg_index_ranges(
            row_group_index as usize,
            &filter_cols,
            &offset_cols,
            file_size as u64,
            gap_bytes.max(0) as u64,
            &mut ranges,
        );
        let count = ranges.len();
        if count == 0 {
            return Ok(0);
        }
        let max_ranges = out_max_ranges.max(0) as usize;
        if count > max_ranges {
            return Ok(-(i32::try_from(count).unwrap_or(i32::MAX)));
        }
        if out_ranges_ptr.is_null() {
            return Err(fmt_err!(InvalidLayout, "outRanges pointer is null"));
        }
        let dst = unsafe { slice::from_raw_parts_mut(out_ranges_ptr, count * 2) };
        for (i, r) in ranges.iter().enumerate() {
            dst[i * 2] = r.lo;
            dst[i * 2 + 1] = r.hi;
        }
        Ok(count as i32)
    })();
    match res {
        Ok(n) => n,
        Err(mut err) => {
            err.add_context("error in ParquetMetaFileReader.planRgIndexRanges");
            err.into_cairo_exception().throw(&mut env)
        }
    }
}

#[no_mangle]
#[allow(clippy::too_many_arguments)]
pub extern "system" fn Java_io_questdb_cairo_ParquetMetaFileReader_loadRgOffsetIndexes0(
    mut env: JNIEnv,
    _class: JClass,
    page_index_ptr: *const FilePageIndex,
    pm_reader_ptr: *const JniParquetMetaReader,
    row_group_index: i32,
    file_size: i64,
    buf_meta_ptr: *const IoBufferSlice,
    buf_count: i32,
    cols_ptr: *const i32,
    cols_count: i32,
) {
    if page_index_ptr.is_null()
        || pm_reader_ptr.is_null()
        || row_group_index < 0
        || file_size <= 0
        || buf_count <= 0
        || cols_count <= 0
    {
        return;
    }
    let res = (|| -> ParquetResult<()> {
        let page_index = unsafe { &*page_index_ptr };
        let reader = unsafe { &*pm_reader_ptr }.reader();
        let rg_idx = row_group_index as usize;
        if rg_idx >= reader.row_group_count() as usize {
            return Ok(());
        }
        if cols_ptr.is_null() {
            return Err(fmt_err!(InvalidLayout, "cols pointer is null"));
        }
        let raw_cols = unsafe { slice::from_raw_parts(cols_ptr, cols_count as usize) };
        let mut cols = Vec::with_capacity(raw_cols.len());
        for &c in raw_cols {
            if c >= 0 {
                cols.push(c as usize);
            }
        }
        if cols.is_empty() {
            return Ok(());
        }
        let buffers = unsafe { decode_io_buffers(buf_meta_ptr, buf_count) }?;
        let rg_block = reader.row_group(rg_idx)?;
        let rg_rows = rg_block.num_rows() as usize;
        page_index.load_offset_indexes_from_buffers(
            rg_idx,
            &cols,
            file_size as u64,
            rg_rows,
            &buffers,
            |c| {
                rg_block
                    .column_chunk(c)
                    .ok()
                    .map(|cc| (cc.byte_range_start, cc.total_compressed))
            },
        );
        Ok(())
    })();
    if let Err(mut err) = res {
        err.add_context("error in ParquetMetaFileReader.loadRgOffsetIndexes");
        let _: () = err.into_cairo_exception().throw(&mut env);
    }
}

#[no_mangle]
#[allow(clippy::too_many_arguments)]
pub extern "system" fn Java_io_questdb_cairo_ParquetMetaFileReader_pruneRowGroupPagesInMetaWithRf0(
    mut env: JNIEnv,
    _class: JClass,
    pm_reader_ptr: *const JniParquetMetaReader,
    page_index_ptr: *const FilePageIndex,
    row_group_index: i32,
    file_size: i64,
    file_ptr: *const u8,
    buf_meta_ptr: *const IoBufferSlice,
    buf_count: i32,
    filters_ptr: *const ColumnFilterPacked,
    filter_count: i32,
    filter_buf_end: u64,
    rf_filters_ptr: *const RfPageFilterDesc,
    rf_filter_count: i32,
    out_rf_stats_ptr: *mut i64,
    out_ranges_ptr: *mut i64,
    out_max_ranges: i32,
) -> i32 {
    let res = (|| -> ParquetResult<i32> {
        let (filters, rf_filters, out_rf_stats) = unsafe {
            validate_and_zero_rf_page_prune_inputs(
                filters_ptr,
                filter_count,
                rf_filters_ptr,
                rf_filter_count,
                out_rf_stats_ptr,
                out_ranges_ptr,
                out_max_ranges,
            )?
        };
        if page_index_ptr.is_null() || (filter_count == 0 && rf_filter_count == 0) || file_size <= 0
        {
            return Ok(-1);
        }
        if !page_index_ptr.is_aligned() {
            return Err(fmt_err!(
                InvalidLayout,
                "FilePageIndex pointer is misaligned"
            ));
        }
        if pm_reader_ptr.is_null() || !pm_reader_ptr.is_aligned() {
            return Err(fmt_err!(
                InvalidLayout,
                "JniParquetMetaReader pointer is null or misaligned"
            ));
        }
        if row_group_index < 0 {
            return Err(fmt_err!(
                InvalidLayout,
                "negative row group index {}",
                row_group_index
            ));
        }
        let reader = unsafe { &*pm_reader_ptr }.reader();
        let page_index = unsafe { &*page_index_ptr };
        let result = if !file_ptr.is_null() {
            let len = usize::try_from(file_size)
                .map_err(|_| fmt_err!(InvalidLayout, "file size exceeds usize"))?;
            let file_slice = unsafe { slice::from_raw_parts(file_ptr, len) };
            prune_row_group_pages_in_meta_with_rf(
                reader,
                page_index,
                row_group_index as usize,
                file_size as u64,
                &[(0u64, file_slice)],
                filters,
                filter_buf_end,
                rf_filters,
                out_rf_stats,
            )?
        } else if buf_count > 0 {
            if buf_meta_ptr.is_null() || !buf_meta_ptr.is_aligned() {
                return Err(fmt_err!(
                    InvalidLayout,
                    "IO buffer metadata pointer is null or misaligned"
                ));
            }
            let buffers = unsafe { decode_io_buffers(buf_meta_ptr, buf_count) }?;
            prune_row_group_pages_in_meta_with_rf(
                reader,
                page_index,
                row_group_index as usize,
                file_size as u64,
                &buffers,
                filters,
                filter_buf_end,
                rf_filters,
                out_rf_stats,
            )?
        } else {
            RowRangeResult::All
        };
        unsafe { write_prune_result(result, out_ranges_ptr, out_max_ranges) }
    })();
    match res {
        Ok(v) => v,
        Err(mut err) => {
            err.add_context("error in ParquetMetaFileReader.pruneRowGroupPagesInMetaWithRf");
            err.into_cairo_exception().throw(&mut env)
        }
    }
}

#[no_mangle]
#[allow(clippy::too_many_arguments)]
pub extern "system" fn Java_io_questdb_cairo_ParquetMetaFileReader_computeRgPageSlicesInMeta0(
    mut env: JNIEnv,
    _class: JClass,
    pm_reader_ptr: *const JniParquetMetaReader,
    page_index_ptr: *const FilePageIndex,
    row_group_index: i32,
    file_size: i64,
    file_ptr: *const u8,
    projected_cols_ptr: *const i32,
    projected_cols_count: i32,
    row_lo: i32,
    row_hi: i32,
    target_slices: i32,
    min_slice_rows: i32,
    out_ranges_ptr: *mut i64,
    out_max_ranges: i32,
) -> i32 {
    if row_lo >= row_hi || row_lo < 0 {
        return 0;
    }
    let res = (|| -> ParquetResult<i32> {
        if page_index_ptr.is_null() || target_slices <= 1 || min_slice_rows <= 0 {
            let single = row_lo as usize..row_hi as usize;
            return unsafe {
                write_slice_result(slice::from_ref(&single), out_ranges_ptr, out_max_ranges)
            };
        }
        if pm_reader_ptr.is_null() {
            return Err(fmt_err!(
                InvalidLayout,
                "JniParquetMetaReader pointer is null"
            ));
        }
        if row_group_index < 0 {
            return Err(fmt_err!(
                InvalidLayout,
                "negative row group index {}",
                row_group_index
            ));
        }
        let reader = unsafe { &*pm_reader_ptr }.reader();
        let page_index = unsafe { &*page_index_ptr };
        let file_data = if !file_ptr.is_null() && file_size > 0 {
            let len = usize::try_from(file_size)
                .map_err(|_| fmt_err!(InvalidLayout, "file size exceeds usize"))?;
            Some(unsafe { slice::from_raw_parts(file_ptr, len) })
        } else {
            None
        };
        let projected_cols: &[i32] = if projected_cols_ptr.is_null() || projected_cols_count <= 0 {
            &[]
        } else {
            unsafe { slice::from_raw_parts(projected_cols_ptr, projected_cols_count as usize) }
        };
        let mut slices = Vec::new();
        compute_rg_page_slices_in_meta(
            reader,
            page_index,
            row_group_index as usize,
            file_size.max(0) as u64,
            file_data,
            projected_cols,
            row_lo as usize,
            row_hi as usize,
            target_slices as usize,
            min_slice_rows as usize,
            &mut slices,
        )?;
        unsafe { write_slice_result(&slices, out_ranges_ptr, out_max_ranges) }
    })();
    match res {
        Ok(v) => v,
        Err(mut err) => {
            err.add_context("error in ParquetMetaFileReader.computeRgPageSlicesInMeta");
            err.into_cairo_exception().throw(&mut env)
        }
    }
}

#[no_mangle]
pub extern "system" fn Java_io_questdb_griffin_engine_table_parquet_ParquetPartitionDecoder_setPageIndex(
    _env: JNIEnv,
    _class: JClass,
    ctx: *mut DecodeContext,
    page_index_ptr: *const FilePageIndex,
) {
    if let Some(ctx) = unsafe { ctx.as_mut() } {
        ctx.page_index = page_index_ptr;
    }
}

#[no_mangle]
#[allow(clippy::not_unsafe_ptr_arg_deref)]
pub extern "system" fn Java_io_questdb_griffin_engine_table_parquet_ParquetFileDecoder_hasPageIndex0(
    _env: JNIEnv,
    _class: JClass,
    decoder: *const ParquetDecoder,
) -> bool {
    if decoder.is_null() {
        return false;
    }
    unsafe { &*decoder }.has_page_index()
}

#[no_mangle]
#[allow(clippy::not_unsafe_ptr_arg_deref)]
pub extern "system" fn Java_io_questdb_griffin_engine_table_parquet_ParquetFileDecoder_pageIndexByteSpan0(
    env: JNIEnv,
    _class: JClass,
    decoder: *const ParquetDecoder,
    file_size: i64,
    out_span: JLongArray,
) -> bool {
    if decoder.is_null() || !decoder.is_aligned() || file_size <= 0 || out_span.is_null() {
        return false;
    }
    let Ok(len) = env.get_array_length(&out_span) else {
        let _ = env.exception_clear();
        return false;
    };
    if len < 2 {
        return false;
    }
    let decoder = unsafe { &*decoder };
    let Some(span) = decoder.page_index_byte_span(file_size as u64) else {
        return false;
    };
    // `checked_index_range` guarantees `0 < span.start < span.end <= file_size as u64 <= i64::MAX as u64`.
    let pair = [span.start as i64, span.end as i64];
    match env.set_long_array_region(&out_span, 0, &pair) {
        Ok(()) => true,
        Err(_) => {
            let _ = env.exception_clear();
            false
        }
    }
}

#[no_mangle]
#[allow(clippy::not_unsafe_ptr_arg_deref)]
pub extern "system" fn Java_io_questdb_griffin_engine_table_parquet_ParquetFileDecoder_hasBloomFilters0(
    _env: JNIEnv,
    _class: JClass,
    decoder: *const ParquetDecoder,
) -> bool {
    if decoder.is_null() || !decoder.is_aligned() {
        return false;
    }
    unsafe { &*decoder }.metadata.has_bloom_filters()
}

#[no_mangle]
#[allow(clippy::too_many_arguments)]
pub extern "system" fn Java_io_questdb_griffin_engine_table_parquet_ParquetFileDecoder_planRgBloomRanges0(
    mut env: JNIEnv,
    _class: JClass,
    decoder: *const ParquetDecoder,
    row_group_index: i32,
    cols_ptr: *const i32,
    cols_count: i32,
    file_size: i64,
    gap_bytes: i64,
    out_ranges_ptr: *mut u64,
    out_max_ranges: i32,
) -> i32 {
    if decoder.is_null()
        || !decoder.is_aligned()
        || row_group_index < 0
        || cols_count <= 0
        || file_size <= 0
    {
        return 0;
    }
    let res = (|| -> ParquetResult<i32> {
        let decoder = unsafe { &*decoder };
        if cols_ptr.is_null() || !cols_ptr.is_aligned() {
            return Err(fmt_err!(
                InvalidLayout,
                "cols pointer is null or misaligned"
            ));
        }
        let raw_cols = unsafe { slice::from_raw_parts(cols_ptr, cols_count as usize) };
        let mut cols = Vec::with_capacity(raw_cols.len());
        for &c in raw_cols {
            if c >= 0 {
                cols.push(c as usize);
            }
        }
        if cols.is_empty() {
            return Ok(0);
        }
        let mut ranges: Vec<ByteRange> = Vec::new();
        decoder.plan_rg_bloom_ranges(
            row_group_index as usize,
            &cols,
            file_size as u64,
            gap_bytes.max(0) as u64,
            &mut ranges,
        );
        let count = ranges.len();
        if count == 0 {
            return Ok(0);
        }
        let max_ranges = out_max_ranges.max(0) as usize;
        if count > max_ranges {
            return Ok(-(i32::try_from(count).unwrap_or(i32::MAX)));
        }
        if out_ranges_ptr.is_null() || !out_ranges_ptr.is_aligned() {
            return Err(fmt_err!(
                InvalidLayout,
                "outRanges pointer is null or misaligned"
            ));
        }
        let dst = unsafe { slice::from_raw_parts_mut(out_ranges_ptr, count * 2) };
        for (i, r) in ranges.iter().enumerate() {
            dst[i * 2] = r.lo;
            dst[i * 2 + 1] = r.hi;
        }
        Ok(count as i32)
    })();
    match res {
        Ok(n) => n,
        Err(mut err) => {
            err.add_context("error in ParquetFileDecoder.planRgBloomRanges");
            err.into_cairo_exception().throw(&mut env)
        }
    }
}

/// Evaluates static `filters` and dynamic single-key [`RfPageFilterDesc`] runtime filters against
/// a Parquet file's row-group stats and Bloom filters (supporting both mmap `file_ptr` and
/// explicit-IO `buf_meta_ptr`).
///
/// Returns `-2` to keep the row group, `-1` when skipped by static `filters`, or `rf_idx >= 0`
/// when skipped by `rf_filters[rf_idx]`.
#[no_mangle]
#[allow(clippy::too_many_arguments)]
pub extern "system" fn Java_io_questdb_griffin_engine_table_parquet_ParquetFileDecoder_canSkipRowGroupWithRf0(
    mut env: JNIEnv,
    _class: JClass,
    decoder: *const ParquetDecoder,
    row_group_index: u32,
    file_ptr: *const u8,
    file_size: u64,
    buf_meta_ptr: *const IoBufferSlice,
    buf_count: i32,
    filters_ptr: *const ColumnFilterPacked,
    filter_count: u32,
    filter_buf_end: u64,
    rf_filters_ptr: *const RfPageFilterDesc,
    rf_filter_count: i32,
) -> i32 {
    let res = (|| -> ParquetResult<i32> {
        if decoder.is_null() || !decoder.is_aligned() {
            return Err(fmt_err!(
                InvalidLayout,
                "decoder pointer is null or misaligned"
            ));
        }
        if filter_count > 0 && (filters_ptr.is_null() || !filters_ptr.is_aligned()) {
            return Err(fmt_err!(
                InvalidLayout,
                "filters pointer is null or misaligned"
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
        let decoder = unsafe { &*decoder };
        let filters = if filter_count == 0 {
            &[]
        } else {
            unsafe { slice::from_raw_parts(filters_ptr, filter_count as usize) }
        };
        let rf_filters = if rf_filter_count == 0 {
            &[]
        } else {
            unsafe { slice::from_raw_parts(rf_filters_ptr, rf_filter_count as usize) }
        };
        if !file_ptr.is_null() && file_size > 0 {
            let len = usize::try_from(file_size).map_err(|_| {
                fmt_err!(
                    InvalidLayout,
                    "file size {} exceeds addressable range",
                    file_size
                )
            })?;
            let file_slice = unsafe { slice::from_raw_parts(file_ptr, len) };
            decoder.can_skip_row_group_with_rf(
                row_group_index,
                &[(0u64, file_slice)],
                filters,
                filter_buf_end,
                rf_filters,
            )
        } else if buf_count > 0 {
            let buffers = unsafe { decode_io_buffers(buf_meta_ptr, buf_count) }?;
            decoder.can_skip_row_group_with_rf(
                row_group_index,
                &buffers,
                filters,
                filter_buf_end,
                rf_filters,
            )
        } else {
            decoder.can_skip_row_group_with_rf(
                row_group_index,
                &[],
                filters,
                filter_buf_end,
                rf_filters,
            )
        }
    })();
    match res {
        Ok(code) => code,
        Err(mut err) => {
            err.add_context("error in ParquetFileDecoder.canSkipRowGroupWithRf");
            err.into_cairo_exception().throw(&mut env)
        }
    }
}

#[no_mangle]
#[allow(clippy::too_many_arguments)]
pub extern "system" fn Java_io_questdb_griffin_engine_table_parquet_ParquetFileDecoder_pruneRowGroupPagesWithRf0(
    mut env: JNIEnv,
    _class: JClass,
    decoder: *const ParquetDecoder,
    row_group_index: i32,
    file_size: i64,
    file_ptr: *const u8,
    buf_meta_ptr: *const IoBufferSlice,
    buf_count: i32,
    filters_ptr: *const ColumnFilterPacked,
    filter_count: i32,
    filter_buf_end: u64,
    rf_filters_ptr: *const RfPageFilterDesc,
    rf_filter_count: i32,
    out_rf_stats_ptr: *mut i64,
    out_ranges_ptr: *mut i64,
    out_max_ranges: i32,
) -> i32 {
    let res = (|| -> ParquetResult<i32> {
        let (filters, rf_filters, out_rf_stats) = unsafe {
            validate_and_zero_rf_page_prune_inputs(
                filters_ptr,
                filter_count,
                rf_filters_ptr,
                rf_filter_count,
                out_rf_stats_ptr,
                out_ranges_ptr,
                out_max_ranges,
            )?
        };
        if (filter_count == 0 && rf_filter_count == 0) || file_size <= 0 {
            return Ok(-1);
        }
        if decoder.is_null() || !decoder.is_aligned() {
            return Err(fmt_err!(
                InvalidLayout,
                "decoder pointer is null or misaligned"
            ));
        }
        if row_group_index < 0 {
            return Err(fmt_err!(
                InvalidLayout,
                "negative row group index {}",
                row_group_index
            ));
        }
        let decoder = unsafe { &*decoder };
        let result = if !file_ptr.is_null() {
            let len = usize::try_from(file_size)
                .map_err(|_| fmt_err!(InvalidLayout, "file size exceeds usize"))?;
            let file_slice = unsafe { slice::from_raw_parts(file_ptr, len) };
            decoder.prune_row_group_pages_from_buffers_with_rf(
                row_group_index as u32,
                file_size as u64,
                &[(0u64, file_slice)],
                filters,
                filter_buf_end,
                rf_filters,
                out_rf_stats,
            )?
        } else if buf_count > 0 {
            if buf_meta_ptr.is_null() || !buf_meta_ptr.is_aligned() {
                return Err(fmt_err!(
                    InvalidLayout,
                    "IO buffer metadata pointer is null or misaligned"
                ));
            }
            let buffers = unsafe { decode_io_buffers(buf_meta_ptr, buf_count) }?;
            decoder.prune_row_group_pages_from_buffers_with_rf(
                row_group_index as u32,
                file_size as u64,
                &buffers,
                filters,
                filter_buf_end,
                rf_filters,
                out_rf_stats,
            )?
        } else {
            RowRangeResult::All
        };
        unsafe { write_prune_result(result, out_ranges_ptr, out_max_ranges) }
    })();
    match res {
        Ok(v) => v,
        Err(mut err) => {
            err.add_context("error in ParquetFileDecoder.pruneRowGroupPagesWithRf");
            err.into_cairo_exception().throw(&mut env)
        }
    }
}

#[no_mangle]
#[allow(clippy::too_many_arguments)]
pub extern "system" fn Java_io_questdb_griffin_engine_table_parquet_ParquetFileDecoder_planRgIndexRanges0(
    mut env: JNIEnv,
    _class: JClass,
    decoder: *const ParquetDecoder,
    row_group_index: i32,
    filters_ptr: *const ColumnFilterPacked,
    filter_count: i32,
    offset_cols_ptr: *const i32,
    offset_cols_count: i32,
    file_size: i64,
    gap_bytes: i64,
    out_ranges_ptr: *mut u64,
    out_max_ranges: i32,
) -> i32 {
    if decoder.is_null() || row_group_index < 0 || file_size <= 0 {
        return 0;
    }
    let res = (|| -> ParquetResult<i32> {
        let decoder = unsafe { &*decoder };
        let mut filter_cols = Vec::new();
        if filter_count > 0 {
            if filters_ptr.is_null() {
                return Err(fmt_err!(InvalidLayout, "filters pointer is null"));
            }
            let filters = unsafe { slice::from_raw_parts(filters_ptr, filter_count as usize) };
            filter_cols.reserve(filters.len());
            for f in filters {
                filter_cols.push((f.col_idx_and_count & 0xFFFF_FFFF) as usize);
            }
        }
        let mut offset_cols = Vec::new();
        if offset_cols_count > 0 {
            if offset_cols_ptr.is_null() {
                return Err(fmt_err!(InvalidLayout, "offsetCols pointer is null"));
            }
            let raw_cols =
                unsafe { slice::from_raw_parts(offset_cols_ptr, offset_cols_count as usize) };
            offset_cols.reserve(raw_cols.len());
            for &c in raw_cols {
                if c >= 0 {
                    offset_cols.push(c as usize);
                }
            }
        }
        let mut ranges: Vec<ByteRange> = Vec::new();
        decoder.plan_rg_index_ranges(
            row_group_index as usize,
            &filter_cols,
            &offset_cols,
            file_size as u64,
            gap_bytes.max(0) as u64,
            &mut ranges,
        );
        let count = ranges.len();
        if count == 0 {
            return Ok(0);
        }
        let max_ranges = out_max_ranges.max(0) as usize;
        if count > max_ranges {
            return Ok(-(i32::try_from(count).unwrap_or(i32::MAX)));
        }
        if out_ranges_ptr.is_null() {
            return Err(fmt_err!(InvalidLayout, "outRanges pointer is null"));
        }
        let dst = unsafe { slice::from_raw_parts_mut(out_ranges_ptr, count * 2) };
        for (i, r) in ranges.iter().enumerate() {
            dst[i * 2] = r.lo;
            dst[i * 2 + 1] = r.hi;
        }
        Ok(count as i32)
    })();
    match res {
        Ok(n) => n,
        Err(mut err) => {
            err.add_context("error in ParquetFileDecoder.planRgIndexRanges");
            err.into_cairo_exception().throw(&mut env)
        }
    }
}

#[no_mangle]
#[allow(clippy::too_many_arguments)]
pub extern "system" fn Java_io_questdb_griffin_engine_table_parquet_ParquetFileDecoder_loadRgOffsetIndexes0(
    mut env: JNIEnv,
    _class: JClass,
    decoder: *const ParquetDecoder,
    row_group_index: i32,
    file_size: i64,
    buf_meta_ptr: *const IoBufferSlice,
    buf_count: i32,
    cols_ptr: *const i32,
    cols_count: i32,
) {
    if decoder.is_null()
        || row_group_index < 0
        || file_size <= 0
        || buf_count <= 0
        || cols_count <= 0
    {
        return;
    }
    let res = (|| -> ParquetResult<()> {
        let decoder = unsafe { &*decoder };
        if cols_ptr.is_null() {
            return Err(fmt_err!(InvalidLayout, "cols pointer is null"));
        }
        let raw_cols = unsafe { slice::from_raw_parts(cols_ptr, cols_count as usize) };
        let mut cols = Vec::with_capacity(raw_cols.len());
        for &c in raw_cols {
            if c >= 0 {
                cols.push(c as usize);
            }
        }
        if cols.is_empty() {
            return Ok(());
        }
        let buffers = unsafe { decode_io_buffers(buf_meta_ptr, buf_count) }?;
        decoder.load_rg_offset_indexes_from_buffers(
            row_group_index as usize,
            &cols,
            file_size as u64,
            &buffers,
        );
        Ok(())
    })();
    if let Err(mut err) = res {
        err.add_context("error in ParquetFileDecoder.loadRgOffsetIndexes");
        let _: () = err.into_cairo_exception().throw(&mut env);
    }
}

#[no_mangle]
#[allow(clippy::too_many_arguments)]
pub extern "system" fn Java_io_questdb_griffin_engine_table_parquet_ParquetFileDecoder_pruneRowGroupPagesFromBuffers0(
    mut env: JNIEnv,
    _class: JClass,
    decoder: *const ParquetDecoder,
    row_group_index: i32,
    file_size: i64,
    buf_meta_ptr: *const IoBufferSlice,
    buf_count: i32,
    filters_ptr: *const ColumnFilterPacked,
    filter_count: i32,
    filter_buf_end: u64,
    out_ranges_ptr: *mut i64,
    out_max_ranges: i32,
) -> i32 {
    if filter_count <= 0 || buf_count <= 0 || file_size <= 0 {
        return -1;
    }
    let res = (|| -> ParquetResult<i32> {
        if decoder.is_null() {
            return Err(fmt_err!(InvalidLayout, "decoder pointer is null"));
        }
        if row_group_index < 0 {
            return Err(fmt_err!(
                InvalidLayout,
                "negative row group index {}",
                row_group_index
            ));
        }
        if filters_ptr.is_null() {
            return Err(fmt_err!(InvalidLayout, "filters pointer is null"));
        }
        let decoder = unsafe { &*decoder };
        let buffers = unsafe { decode_io_buffers(buf_meta_ptr, buf_count) }?;
        let filters = unsafe { slice::from_raw_parts(filters_ptr, filter_count as usize) };
        let result = decoder.prune_row_group_pages_from_buffers(
            row_group_index as u32,
            file_size as u64,
            &buffers,
            filters,
            filter_buf_end,
        )?;
        unsafe { write_prune_result(result, out_ranges_ptr, out_max_ranges) }
    })();
    match res {
        Ok(v) => v,
        Err(mut err) => {
            err.add_context("error in ParquetFileDecoder.pruneRowGroupPagesFromBuffers");
            err.into_cairo_exception().throw(&mut env)
        }
    }
}

#[no_mangle]
#[allow(clippy::too_many_arguments)]
pub extern "system" fn Java_io_questdb_griffin_engine_table_parquet_ParquetFileDecoder_pruneRowGroupPages0(
    mut env: JNIEnv,
    _class: JClass,
    decoder: *const ParquetDecoder,
    row_group_index: i32,
    file_ptr: *const u8,
    file_size: i64,
    filters_ptr: *const ColumnFilterPacked,
    filter_count: i32,
    filter_buf_end: u64,
    out_ranges_ptr: *mut i64,
    out_max_ranges: i32,
) -> i32 {
    if filter_count <= 0 || file_ptr.is_null() || file_size <= 0 {
        return -1;
    }
    let res = (|| -> ParquetResult<i32> {
        if decoder.is_null() {
            return Err(fmt_err!(InvalidLayout, "decoder pointer is null"));
        }
        if row_group_index < 0 {
            return Err(fmt_err!(
                InvalidLayout,
                "negative row group index {}",
                row_group_index
            ));
        }
        if filters_ptr.is_null() {
            return Err(fmt_err!(InvalidLayout, "filters pointer is null"));
        }
        let decoder = unsafe { &*decoder };
        let len = usize::try_from(file_size)
            .map_err(|_| fmt_err!(InvalidLayout, "file size exceeds usize"))?;
        let file_data = unsafe { slice::from_raw_parts(file_ptr, len) };
        let filters = unsafe { slice::from_raw_parts(filters_ptr, filter_count as usize) };
        let result = decoder.prune_row_group_pages(
            row_group_index as u32,
            file_data,
            filters,
            filter_buf_end,
        )?;
        unsafe { write_prune_result(result, out_ranges_ptr, out_max_ranges) }
    })();
    match res {
        Ok(v) => v,
        Err(mut err) => {
            err.add_context("error in ParquetFileDecoder.pruneRowGroupPages");
            err.into_cairo_exception().throw(&mut env)
        }
    }
}

#[no_mangle]
#[allow(clippy::too_many_arguments)]
pub extern "system" fn Java_io_questdb_griffin_engine_table_parquet_ParquetFileDecoder_computeRgPageSlices0(
    mut env: JNIEnv,
    _class: JClass,
    decoder: *const ParquetDecoder,
    row_group_index: i32,
    file_ptr: *const u8,
    file_size: i64,
    projected_cols_ptr: *const i32,
    projected_cols_count: i32,
    row_lo: i32,
    row_hi: i32,
    target_slices: i32,
    min_slice_rows: i32,
    out_ranges_ptr: *mut i64,
    out_max_ranges: i32,
) -> i32 {
    if row_lo >= row_hi || row_lo < 0 {
        return 0;
    }
    let res = (|| -> ParquetResult<i32> {
        if decoder.is_null() || file_size <= 0 || target_slices <= 1 || min_slice_rows <= 0 {
            let single = row_lo as usize..row_hi as usize;
            return unsafe {
                write_slice_result(slice::from_ref(&single), out_ranges_ptr, out_max_ranges)
            };
        }
        if row_group_index < 0 {
            return Err(fmt_err!(
                InvalidLayout,
                "negative row group index {}",
                row_group_index
            ));
        }
        let decoder = unsafe { &*decoder };
        let file_data = if !file_ptr.is_null() {
            let len = usize::try_from(file_size)
                .map_err(|_| fmt_err!(InvalidLayout, "file size exceeds usize"))?;
            Some(unsafe { slice::from_raw_parts(file_ptr, len) })
        } else {
            None
        };
        let projected_cols: &[i32] = if projected_cols_ptr.is_null() || projected_cols_count <= 0 {
            &[]
        } else {
            unsafe { slice::from_raw_parts(projected_cols_ptr, projected_cols_count as usize) }
        };
        let mut slices = Vec::new();
        decoder.compute_rg_page_slices_opt(
            row_group_index as u32,
            file_size as u64,
            file_data,
            projected_cols,
            row_lo as usize,
            row_hi as usize,
            target_slices as usize,
            min_slice_rows as usize,
            &mut slices,
        )?;
        unsafe { write_slice_result(&slices, out_ranges_ptr, out_max_ranges) }
    })();
    match res {
        Ok(v) => v,
        Err(mut err) => {
            err.add_context("error in ParquetFileDecoder.computeRgPageSlices");
            err.into_cairo_exception().throw(&mut env)
        }
    }
}

/// Validates pointer non-nullness, alignment, and non-negative counts for RF page-index pruning,
/// and unconditionally zero-fills `out_rf_stats` before any early return so callers never observe
/// stale or uninitialized memory.
unsafe fn validate_and_zero_rf_page_prune_inputs<'a>(
    filters_ptr: *const ColumnFilterPacked,
    filter_count: i32,
    rf_filters_ptr: *const RfPageFilterDesc,
    rf_filter_count: i32,
    out_rf_stats_ptr: *mut i64,
    out_ranges_ptr: *mut i64,
    out_max_ranges: i32,
) -> ParquetResult<(
    &'a [ColumnFilterPacked],
    &'a [RfPageFilterDesc],
    &'a mut [i64],
)> {
    if filter_count < 0 {
        return Err(fmt_err!(
            InvalidLayout,
            "negative filter count {}",
            filter_count
        ));
    }
    if rf_filter_count < 0 {
        return Err(fmt_err!(
            InvalidLayout,
            "negative runtime filter count {}",
            rf_filter_count
        ));
    }
    if out_max_ranges < 0 {
        return Err(fmt_err!(
            InvalidLayout,
            "negative out_max_ranges {}",
            out_max_ranges
        ));
    }
    if filter_count > 0 && (filters_ptr.is_null() || !filters_ptr.is_aligned()) {
        return Err(fmt_err!(
            InvalidLayout,
            "filters pointer is null or misaligned"
        ));
    }
    if rf_filter_count > 0
        && (rf_filters_ptr.is_null()
            || !rf_filters_ptr.is_aligned()
            || out_rf_stats_ptr.is_null()
            || !out_rf_stats_ptr.is_aligned())
    {
        return Err(fmt_err!(
            InvalidLayout,
            "runtime filter page descriptor or stats pointer is null or misaligned"
        ));
    }
    if out_max_ranges > 0 && (out_ranges_ptr.is_null() || !out_ranges_ptr.is_aligned()) {
        return Err(fmt_err!(
            InvalidLayout,
            "out_ranges pointer is null or misaligned"
        ));
    }
    let filters = if filter_count > 0 {
        unsafe { slice::from_raw_parts(filters_ptr, filter_count as usize) }
    } else {
        &[]
    };
    let rf_filters = if rf_filter_count > 0 {
        unsafe { slice::from_raw_parts(rf_filters_ptr, rf_filter_count as usize) }
    } else {
        &[]
    };
    let out_rf_stats = if rf_filter_count > 0 {
        let len = (rf_filter_count as usize)
            .checked_mul(2)
            .ok_or_else(|| fmt_err!(InvalidLayout, "rf_filter_count overflow"))?;
        let s = unsafe { slice::from_raw_parts_mut(out_rf_stats_ptr, len) };
        s.fill(0);
        s
    } else {
        &mut []
    };
    Ok((filters, rf_filters, out_rf_stats))
}

#[cfg(test)]
mod tests {
    use super::*;
    use std::ptr::null;

    #[test]
    fn rf_page_prune_ffi_validation_rejects_negative_counts_and_misaligned_ptrs_and_zeros_stats() {
        let dummy_rf = [RfPageFilterDesc { parquet_col_idx: 0, qdb_col_type: 0, rf: null() }];
        let mut stats = [999i64, 888i64];
        let mut ranges = [0i64; 4];

        // Negative filter_count / rf_filter_count / out_max_ranges rejected.
        assert!(unsafe {
            validate_and_zero_rf_page_prune_inputs(
                null(),
                -1,
                dummy_rf.as_ptr(),
                1,
                stats.as_mut_ptr(),
                ranges.as_mut_ptr(),
                2,
            )
        }
        .is_err());
        assert!(unsafe {
            validate_and_zero_rf_page_prune_inputs(
                null(),
                0,
                null(),
                -1,
                stats.as_mut_ptr(),
                ranges.as_mut_ptr(),
                2,
            )
        }
        .is_err());
        assert!(unsafe {
            validate_and_zero_rf_page_prune_inputs(
                null(),
                0,
                dummy_rf.as_ptr(),
                1,
                stats.as_mut_ptr(),
                ranges.as_mut_ptr(),
                -1,
            )
        }
        .is_err());

        // Null and misaligned pointers rejected.
        assert!(unsafe {
            validate_and_zero_rf_page_prune_inputs(
                null(),
                0,
                null(),
                1,
                stats.as_mut_ptr(),
                ranges.as_mut_ptr(),
                2,
            )
        }
        .is_err());
        let mut unaligned_buf = [0u8; 64];
        let misaligned_rf = unsafe { unaligned_buf.as_ptr().add(1) as *const RfPageFilterDesc };
        let misaligned_stats = unsafe { unaligned_buf.as_mut_ptr().add(1) as *mut i64 };
        assert!(!misaligned_rf.is_aligned());
        assert!(!misaligned_stats.is_aligned());
        assert!(unsafe {
            validate_and_zero_rf_page_prune_inputs(
                null(),
                0,
                misaligned_rf,
                1,
                stats.as_mut_ptr(),
                ranges.as_mut_ptr(),
                2,
            )
        }
        .is_err());
        assert!(unsafe {
            validate_and_zero_rf_page_prune_inputs(
                null(),
                0,
                dummy_rf.as_ptr(),
                1,
                misaligned_stats,
                ranges.as_mut_ptr(),
                2,
            )
        }
        .is_err());

        // Valid call MUST zero-fill pre-existing garbage in out_rf_stats immediately.
        let (_, _, zeroed) = unsafe {
            validate_and_zero_rf_page_prune_inputs(
                null(),
                0,
                dummy_rf.as_ptr(),
                1,
                stats.as_mut_ptr(),
                ranges.as_mut_ptr(),
                2,
            )
        }
        .unwrap();
        assert_eq!(zeroed, &[0, 0]);
        assert_eq!(stats, [0, 0]);
    }
}
