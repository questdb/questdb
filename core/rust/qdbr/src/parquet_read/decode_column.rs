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

//! Standalone column chunk decode functions that accept explicit metadata
//! parameters instead of reading from a `FileMetaData` struct. These are
//! the building blocks for the `_pm` decode path where metadata comes from
//! the `_pm` sidecar file rather than the parquet footer.

use std::cmp;

use parquet2::compression::Compression;
use parquet2::metadata::Descriptor;
use parquet2::read::{SlicePageReader, SlicedPage};
use parquet2::schema::types::{FieldInfo, PhysicalType, PrimitiveType};
use parquet2::schema::Repetition;
use qdb_core::col_type::{ColumnType, ColumnTypeTag};

use crate::allocator::{AcVec, QdbAllocator};
use crate::parquet::error::{fmt_err, ParquetErrorExt, ParquetResult};
use crate::parquet::qdb_metadata::QdbMetaCol;
use crate::parquet_read::column_sink::var::fixup_varchar_slice_spill_pointers;
use crate::parquet_read::decode::{
    decode_page, decode_page_filtered, decompress_sliced_data, decompress_sliced_data_into,
    decompress_sliced_dict, page_row_count, resize_decompress_buffer,
    sliced_data_requires_decompression, sliced_page_row_count, TopRowsSink,
};
use crate::parquet_read::decode_progress::{
    chunk_bytes, ChunkProgress, ChunkState, KeptBytes, KeptDict, KeptPage, PageEntry,
    ProgressParts, SharedPage, WindowDecode, WindowPages,
};
use crate::parquet_read::page::{DataPage, DictPage};
use crate::parquet_read::row_groups::{
    decompress_varchar_slice_data, decompress_varchar_slice_dict, varchar_slice_page_persists,
};
use crate::parquet_read::PageBufferPool;
use crate::parquet_read::{ColumnChunkBuffers, DecodeContext};
use std::sync::Arc;

/// Decode a single i64 timestamp value from a column chunk. Both the `_pm`
/// read path (`decode_single_ts_from_pm`) and the Mig941 backfill path
/// (`decode_single_ts_value_from_parquet`) call this after resolving their
/// own descriptors and byte ranges.
///
/// # Safety
/// `allocator` must point to a valid `QdbAllocator` that outlives this call.
#[allow(clippy::too_many_arguments, clippy::not_unsafe_ptr_arg_deref)]
pub fn decode_single_timestamp_value(
    allocator: *const QdbAllocator,
    file_data: &[u8],
    col_start: usize,
    col_len: usize,
    compression: Compression,
    descriptor: Descriptor,
    num_values: i64,
    column_name: &str,
    row_group_index: usize,
    row_lo: usize,
    row_hi: usize,
) -> ParquetResult<i64> {
    let col_info = QdbMetaCol {
        column_type: ColumnType::new(ColumnTypeTag::Timestamp, 0),
        column_top: 0,
        format: None,
        ascii: None,
        id: None,
    };
    let mut ctx = DecodeContext::new(file_data.as_ptr(), file_data.len() as u64);
    // Safety: caller guarantees `allocator` points to a valid QdbAllocator
    // for the duration of this call.
    let alloc = unsafe { &*allocator }.clone();
    let mut bufs = ColumnChunkBuffers::new(alloc);
    // A stale or corrupt `_pm`/footer can record a byte range past the parquet
    // mmap; surface it as Err rather than slice-panic out of the JNI boundary.
    let col_data = col_start
        .checked_add(col_len)
        .and_then(|col_end| file_data.get(col_start..col_end))
        .ok_or_else(|| {
            fmt_err!(
                InvalidType,
                "column chunk range {}..{} exceeds file data length {}",
                col_start,
                col_start.saturating_add(col_len),
                file_data.len()
            )
        })?;
    decode_column_chunk_with_params(
        &mut ctx,
        &mut bufs,
        col_data,
        compression,
        descriptor,
        num_values,
        col_info,
        row_lo,
        row_hi,
        column_name,
        row_group_index,
        true,
        false,
        None,
    )?;
    if bufs.data_vec.len() < 8 {
        return Err(fmt_err!(
            InvalidType,
            "decoded timestamp buffer too small: {}",
            bufs.data_vec.len()
        ));
    }
    Ok(i64::from_le_bytes(bufs.data_vec[..8].try_into().unwrap()))
}

/// Builds a [`Descriptor`] from `_pm` column descriptor fields.
///
/// `logical_type` and `converted_type` are set to `None` — the decode
/// dispatch (Phase 1C) no longer depends on them. `field_info.name` is left
/// empty for the same reason: the decode path never reads it (error context
/// carries the column name separately), and a non-empty name would be cloned
/// into every `SlicedDataPage` the page reader yields.
pub fn reconstruct_descriptor(
    physical_type_u8: u8,
    fixed_byte_len: i32,
    max_rep_level: u8,
    max_def_level: u8,
    repetition: Repetition,
) -> Descriptor {
    let physical_type = match physical_type_u8 {
        0 => PhysicalType::Boolean,
        1 => PhysicalType::Int32,
        2 => PhysicalType::Int64,
        3 => PhysicalType::Int96,
        4 => PhysicalType::Float,
        5 => PhysicalType::Double,
        6 => PhysicalType::ByteArray,
        7 => PhysicalType::FixedLenByteArray(fixed_byte_len as usize),
        _ => PhysicalType::Int64, // fallback; will fail at decode dispatch
    };
    Descriptor {
        primitive_type: PrimitiveType {
            field_info: FieldInfo { name: String::new(), repetition, id: None },
            logical_type: None,
            converted_type: None,
            physical_type,
        },
        max_def_level: max_def_level as i16,
        max_rep_level: max_rep_level as i16,
    }
}

/// Decode a column chunk given explicit metadata parameters.
///
/// This is the core decode loop extracted from `ParquetDecoder::decode_column_chunk()`.
/// It creates a `SlicePageReader` from the given byte range and iterates pages.
///
/// With a `window`, the decode is a window of the chunk that a row group decoded in windows
/// reads through its progress, see [`decode_window`]: each page of the row group decompresses
/// once whatever the number of windows.
#[allow(clippy::too_many_arguments)]
pub fn decode_column_chunk_with_params(
    ctx: &mut DecodeContext,
    bufs: &mut ColumnChunkBuffers,
    col_data: &[u8],
    compression: Compression,
    descriptor: Descriptor,
    num_values: i64,
    col_info: QdbMetaCol,
    row_lo: usize,
    row_hi: usize,
    column_name: &str,
    row_group_index: usize,
    // When false, the existing buffer contents are kept and this chunk is appended
    // after them. Used to decode a contiguous run of row groups into one buffer
    // (see parquet_meta_decode::decode_row_group_range). The var-size sinks write
    // absolute data_vec offsets, so appended chunks stay internally consistent.
    reset_bufs: bool,
    // Whether the decode records the column-top rows of the chunk from its definition levels,
    // see row_groups::decode_records_top_rows. An appended chunk adds to those of the chunks
    // before it, at its own rows of the buffer.
    records_top_rows: bool,
    window: Option<WindowDecode<'_>>,
) -> ParquetResult<usize> {
    let is_varchar_slice = col_info.column_type.tag() == ColumnTypeTag::VarcharSlice;

    let DecodeContext {
        decompress_buffer,
        dict_decompress_buffer,
        varchar_slice_buf_pool,
        varchar_slice_dict_bufs_scratch: varchar_slice_dict_bufs,
        ..
    } = ctx;

    if reset_bufs {
        bufs.reset_for_decode(varchar_slice_buf_pool);
    }
    let mut top_rows = records_top_rows.then(|| bufs.take_top_rows());

    let mut varchar_slice_page_bufs: Vec<Vec<u8>> = Vec::new();
    varchar_slice_dict_bufs.clear();

    let chunk = ChunkSource {
        col_data,
        compression,
        descriptor,
        num_values,
        col_info,
        column_name,
        row_group_index,
    };
    let row_count = match window {
        Some(window) => decode_window(
            chunk,
            window,
            WindowRows::Range,
            row_lo,
            row_hi,
            bufs,
            &mut top_rows,
            decompress_buffer,
            &mut varchar_slice_page_bufs,
            varchar_slice_buf_pool,
        )?,
        None => {
            let page_reader = SlicePageReader::from_parts(
                col_data,
                0,
                col_data.len(),
                compression,
                chunk.descriptor,
                num_values,
                col_data.len(),
            )?;
            let mut dict = None;
            let mut row_count = 0usize;
            for maybe_page in page_reader {
                match maybe_page? {
                    SlicedPage::Dict(dict_page) => {
                        dict = Some(if is_varchar_slice {
                            decompress_varchar_slice_dict(
                                dict_page,
                                varchar_slice_dict_bufs,
                                varchar_slice_buf_pool,
                                bufs,
                            )?
                        } else {
                            decompress_sliced_dict(dict_page, dict_decompress_buffer)?
                        });
                    }
                    SlicedPage::Data(page) => {
                        let page_row = row_count;
                        let page_row_count =
                            match sliced_page_row_count(&page, col_info.column_type) {
                                Some(page_row_count) => {
                                    if row_lo < checked_row_end(page_row, page_row_count)?
                                        && row_hi > page_row
                                    {
                                        let page = decompress_data_page(
                                            is_varchar_slice,
                                            &page,
                                            decompress_buffer,
                                            &mut varchar_slice_page_bufs,
                                            varchar_slice_buf_pool,
                                            bufs,
                                        )?;
                                        decode_page_rows(
                                            &page,
                                            dict.as_ref(),
                                            bufs,
                                            col_info,
                                            page_row,
                                            page_row_count,
                                            row_lo,
                                            row_hi,
                                            top_rows.as_mut(),
                                            column_name,
                                            row_group_index,
                                            None,
                                        )?;
                                    }
                                    page_row_count
                                }
                                None => {
                                    let page = decompress_data_page(
                                        is_varchar_slice,
                                        &page,
                                        decompress_buffer,
                                        &mut varchar_slice_page_bufs,
                                        varchar_slice_buf_pool,
                                        bufs,
                                    )?;
                                    let page_row_count =
                                        page_row_count(&page, col_info.column_type)?;
                                    if row_lo < checked_row_end(page_row, page_row_count)?
                                        && row_hi > page_row
                                    {
                                        decode_page_rows(
                                            &page,
                                            dict.as_ref(),
                                            bufs,
                                            col_info,
                                            page_row,
                                            page_row_count,
                                            row_lo,
                                            row_hi,
                                            top_rows.as_mut(),
                                            column_name,
                                            row_group_index,
                                            None,
                                        )?;
                                    }
                                    page_row_count
                                }
                            };
                        row_count = page_row + page_row_count;
                    }
                }
            }
            row_count
        }
    };
    finish_chunk_decode(
        is_varchar_slice,
        bufs,
        &mut varchar_slice_page_bufs,
        varchar_slice_dict_bufs,
        top_rows,
        row_count,
    )
}

/// Ends the decode of a chunk into `bufs`: hands them the page buffers their VarcharSlice values
/// point into and the column-top rows the decode recorded, and returns `row_count`.
fn finish_chunk_decode(
    is_varchar_slice: bool,
    bufs: &mut ColumnChunkBuffers,
    varchar_slice_page_bufs: &mut Vec<Vec<u8>>,
    varchar_slice_dict_bufs: &mut Vec<Vec<u8>>,
    top_rows: Option<AcVec<[u64; 2]>>,
    row_count: usize,
) -> ParquetResult<usize> {
    finish_varchar_slice(
        is_varchar_slice,
        bufs,
        varchar_slice_page_bufs,
        varchar_slice_dict_bufs,
    );
    if let Some(top_rows) = top_rows {
        bufs.restore_top_rows(top_rows);
    }
    bufs.refresh_ptrs()?;
    Ok(row_count)
}

/// A column chunk and what its decode needs to know of it.
struct ChunkSource<'a> {
    col_data: &'a [u8],
    compression: Compression,
    descriptor: Descriptor,
    num_values: i64,
    col_info: QdbMetaCol,
    column_name: &'a str,
    row_group_index: usize,
}

/// The rows of `[row_lo, row_hi)` a window of a chunk decodes.
enum WindowRows<'a> {
    /// All of them.
    Range,
    /// Those at these ascending offsets from `row_lo`, packed.
    Filter(&'a [i64]),
}

/// Decodes a window of rows of `chunk` through the progress of `window`, of a row group decoded in
/// windows that ascend or descend, see `DecodeProgress::begin`, and keeps the shared pages its
/// VarcharSlice values point into in the pages of `window`. The first window reads the directory of
/// the chunk's data pages from their headers and keeps the dictionary decompressed. Each window
/// decompresses the pages that hold its rows but the page the window before it kept, and keeps the
/// page of its edge row in the direction of the windows when the rows of that page continue past
/// it: its last row for ascending windows, its first for descending ones. So each page of a row
/// group decompresses once whatever the number of windows, but a page whose header does not count
/// its rows, a V1 page of a LIST-encoded array, which the directory decompresses to count them. A
/// filtered window decompresses no page without a row of its own. Returns the rows of the chunk for
/// a range, as a decode of the whole chunk does, and the rows decoded for a filter.
#[allow(clippy::too_many_arguments)]
fn decode_window(
    chunk: ChunkSource<'_>,
    window: WindowDecode<'_>,
    rows: WindowRows<'_>,
    row_lo: usize,
    row_hi: usize,
    bufs: &mut ColumnChunkBuffers,
    top_rows: &mut Option<AcVec<[u64; 2]>>,
    decompress_buffer: &mut Vec<u8>,
    varchar_slice_page_bufs: &mut Vec<Vec<u8>>,
    varchar_slice_buf_pool: &mut PageBufferPool,
) -> ParquetResult<usize> {
    let ChunkSource {
        col_data,
        compression,
        descriptor,
        num_values,
        col_info,
        column_name,
        row_group_index,
    } = chunk;
    let WindowDecode { progress, pages: chunk_pages } = window;
    let allocator = bufs.data_vec.allocator().clone();
    let ProgressParts { state, is_descending, decompressed_pages, .. } = resume_chunk(
        col_data,
        compression,
        descriptor.clone(),
        num_values,
        col_info.column_type,
        row_group_index,
        progress,
        &allocator,
        decompress_buffer,
    )?;
    let col_len = col_data.len();
    let is_varchar_slice = col_info.column_type.tag() == ColumnTypeTag::VarcharSlice;
    let dict = match state.dict.as_ref() {
        Some(kept) => {
            // the VarcharSlice values of a window point into the dictionary, which the window then
            // holds; the first window that holds it counts it
            if let (true, KeptBytes::Shared(page)) = (is_varchar_slice, &kept.bytes) {
                chunk_pages.share(page, !state.is_dict_counted);
                state.is_dict_counted = true;
            }
            Some(DictPage {
                buffer: kept.bytes.bytes(col_data)?,
                num_values: kept.num_values,
                is_sorted: kept.is_sorted,
            })
        }
        None => None,
    };
    // the first row the window decodes and the row past its last
    let (first_row, end_row, decoded) = match rows {
        WindowRows::Range => (row_lo, row_hi, None),
        WindowRows::Filter(filter) => match (filter.first(), filter.last()) {
            (Some(&first), Some(&last)) => (
                row_lo.saturating_add(first as usize),
                row_lo.saturating_add(last as usize).saturating_add(1),
                Some(filter.len()),
            ),
            _ => (row_lo, row_lo, Some(0)),
        },
    };
    let chunk_rows = state.pages.last().map_or(0, |p| p.row + p.rows);
    let pages = &state.pages[state.pages.partition_point(|p| p.row + p.rows <= first_row)..];
    let window_pages = &pages[..pages.partition_point(|p| p.row < end_row)];
    let mut kept_out = None;
    if let Some(start) = window_pages.first() {
        let mut kept_in = state.page.take();
        let page_reader = SlicePageReader::from_parts(
            col_data,
            start.offset,
            col_len - start.offset,
            compression,
            descriptor,
            num_values - start.seen_values,
            col_len,
        )?;
        let mut filter_idx = 0;
        for (entry, maybe_page) in window_pages.iter().zip(page_reader) {
            let SlicedPage::Data(page) = maybe_page? else {
                return Err(fmt_err!(
                    InvalidLayout,
                    "dictionary page after the data pages of column {:?}",
                    column_name
                ));
            };
            let page_end = entry.row + entry.rows;
            let page_filter = match rows {
                WindowRows::Range => None,
                WindowRows::Filter(filter) => {
                    let lo = filter_idx;
                    filter_idx += filter[lo..]
                        .partition_point(|&r| row_lo.saturating_add(r as usize) < page_end);
                    Some(&filter[lo..filter_idx])
                }
            };
            if page_filter.is_some_and(<[i64]>::is_empty) {
                continue;
            }
            // the page of the window's edge row whose rows continue past it stays for the next window
            let is_kept = if is_descending {
                entry.row < first_row && first_row < page_end
            } else {
                entry.row < end_row && end_row < page_end
            };
            let kept = kept_in.take_if(|k| k.row == entry.row);
            let is_referenced = match kept.as_ref() {
                Some(kept) => kept.is_referenced,
                None => is_varchar_slice && varchar_slice_page_persists(&page),
            };
            let shared = match kept.as_ref().map(|k| &k.bytes) {
                Some(KeptBytes::Shared(shared)) => {
                    if is_referenced {
                        chunk_pages.share(shared, false);
                    }
                    Some(shared.clone())
                }
                Some(KeptBytes::Chunk(_, _)) => None,
                None => {
                    let is_decompressed = sliced_data_requires_decompression(&page);
                    *decompressed_pages += u64::from(is_decompressed);
                    if is_referenced || is_kept && is_decompressed {
                        let shared = fill_shared_page(&page, &allocator)?;
                        if is_referenced {
                            chunk_pages.share(&shared, true);
                        }
                        Some(shared)
                    } else {
                        None
                    }
                }
            };
            let data_page = match (kept.as_ref(), shared.as_ref()) {
                (_, Some(shared)) => DataPage {
                    header: &page.header,
                    descriptor: &page.descriptor,
                    buffer: shared.bytes(),
                },
                (Some(kept), None) => DataPage {
                    header: &page.header,
                    descriptor: &page.descriptor,
                    buffer: kept.bytes.bytes(col_data)?,
                },
                (None, None) => decompress_data_page(
                    is_varchar_slice,
                    &page,
                    decompress_buffer,
                    varchar_slice_page_bufs,
                    varchar_slice_buf_pool,
                    bufs,
                )?,
            };
            let referenced = if is_referenced {
                Some(&mut *chunk_pages)
            } else {
                None
            };
            match page_filter {
                None => decode_page_rows(
                    &data_page,
                    dict.as_ref(),
                    bufs,
                    col_info,
                    entry.row,
                    entry.rows,
                    row_lo,
                    row_hi,
                    top_rows.as_mut(),
                    column_name,
                    row_group_index,
                    referenced,
                )?,
                Some(page_filter) => decode_filtered_page_rows::<false>(
                    &data_page,
                    dict.as_ref(),
                    bufs,
                    col_info,
                    entry.row,
                    entry.rows,
                    row_lo,
                    0,
                    0,
                    page_filter,
                    top_rows.as_mut(),
                    column_name,
                    row_group_index,
                    referenced,
                )?,
            }
            if is_kept {
                let bytes = match (kept, shared) {
                    (Some(kept), _) => kept.bytes,
                    (None, Some(shared)) => KeptBytes::Shared(shared),
                    (None, None) => {
                        let (start, len) = kept_chunk_range(col_data, page.buffer)?;
                        KeptBytes::Chunk(start, len)
                    }
                };
                kept_out = Some(KeptPage { bytes, is_referenced, row: entry.row });
            }
        }
    }
    state.page = kept_out;
    Ok(decoded.unwrap_or(chunk_rows))
}

/// Begins a decode through `progress` of chunk `col_data`, see [`ChunkProgress::begin`], and
/// reads the directory of its pages first unless the progress resumes the chunk.
#[allow(clippy::too_many_arguments)]
fn resume_chunk<'p>(
    col_data: &[u8],
    compression: Compression,
    descriptor: Descriptor,
    num_values: i64,
    column_type: ColumnType,
    row_group_index: usize,
    progress: &'p mut ChunkProgress,
    allocator: &QdbAllocator,
    decompress_buffer: &mut Vec<u8>,
) -> ParquetResult<ProgressParts<'p>> {
    let parts = progress.begin(col_data, row_group_index, column_type, allocator)?;
    if !parts.is_resumed {
        read_page_directory(
            parts.state,
            parts.decompressed_pages,
            col_data,
            compression,
            descriptor,
            num_values,
            column_type,
            allocator,
            decompress_buffer,
        )?;
    }
    Ok(parts)
}

/// The bytes of the decompressed pages that a decode of rows `[row_lo, row_hi)` of chunk
/// `col_data` through `progress` would hold, which a reader reserves before the decode, see
/// [`ChunkState::window_bytes`]: it begins the decode of the chunk, reading the directory of its
/// pages unless the progress resumes the chunk, so the decode resumes it.
#[allow(clippy::too_many_arguments)]
pub fn window_page_bytes(
    ctx: &mut DecodeContext,
    allocator: &QdbAllocator,
    col_data: &[u8],
    compression: Compression,
    descriptor: Descriptor,
    num_values: i64,
    column_type: ColumnType,
    row_group_index: usize,
    row_lo: usize,
    row_hi: usize,
    progress: &mut ChunkProgress,
) -> ParquetResult<usize> {
    let parts = resume_chunk(
        col_data,
        compression,
        descriptor,
        num_values,
        column_type,
        row_group_index,
        progress,
        allocator,
        &mut ctx.decompress_buffer,
    )?;
    Ok(parts.state.window_bytes(row_lo, row_hi))
}

/// Reads the directory of the data pages of the chunk `col_data` into `state` from their
/// headers, with the bytes each takes decompressed, and keeps its dictionary decompressed. A
/// page whose header does not count its rows decompresses to count them.
#[allow(clippy::too_many_arguments)]
fn read_page_directory(
    state: &mut ChunkState,
    decompressed_pages: &mut u64,
    col_data: &[u8],
    compression: Compression,
    descriptor: Descriptor,
    num_values: i64,
    column_type: ColumnType,
    allocator: &QdbAllocator,
    decompress_buffer: &mut Vec<u8>,
) -> ParquetResult<()> {
    let col_len = col_data.len();
    let page_reader = SlicePageReader::from_parts(
        col_data,
        0,
        col_len,
        compression,
        descriptor,
        num_values,
        col_len,
    )?;
    let mut offset = 0;
    let mut seen_values = 0;
    let mut row = 0;
    for maybe_page in page_reader {
        match maybe_page? {
            SlicedPage::Dict(dict_page) => {
                let is_compressed = dict_page.compression != Compression::Uncompressed;
                *decompressed_pages += u64::from(is_compressed);
                let bytes = if is_compressed {
                    KeptBytes::Shared(SharedPage::fill(
                        dict_page.uncompressed_size,
                        allocator,
                        |buf| {
                            resize_decompress_buffer(buf, dict_page.uncompressed_size, true)?;
                            parquet2::compression::decompress(
                                dict_page.compression,
                                dict_page.buffer,
                                buf,
                            )
                            .map_err(Into::into)
                        },
                    )?)
                } else {
                    let (start, len) = kept_chunk_range(col_data, dict_page.buffer)?;
                    KeptBytes::Chunk(start, len)
                };
                state.dict = Some(KeptDict {
                    bytes,
                    num_values: dict_page.num_values,
                    is_sorted: dict_page.is_sorted,
                });
                offset = page_end_offset(col_data, dict_page.buffer)?;
            }
            SlicedPage::Data(page) => {
                let is_referenced = column_type.tag() == ColumnTypeTag::VarcharSlice
                    && varchar_slice_page_persists(&page);
                let bytes = if is_referenced || sliced_data_requires_decompression(&page) {
                    page.uncompressed_size
                } else {
                    0
                };
                let rows = match sliced_page_row_count(&page, column_type) {
                    Some(rows) => rows,
                    None => {
                        *decompressed_pages += u64::from(sliced_data_requires_decompression(&page));
                        page_row_count(
                            &decompress_sliced_data(&page, decompress_buffer)?,
                            column_type,
                        )?
                    }
                };
                state.pages.push(PageEntry {
                    offset,
                    seen_values,
                    row,
                    rows,
                    bytes,
                    is_referenced,
                })?;
                row = checked_row_end(row, rows)?;
                seen_values += page.num_values() as i64;
                offset = page_end_offset(col_data, page.buffer)?;
            }
        }
    }
    Ok(())
}

fn fill_shared_page(
    page: &parquet2::read::SlicedDataPage<'_>,
    allocator: &crate::allocator::QdbAllocator,
) -> ParquetResult<Arc<SharedPage>> {
    SharedPage::fill(page.uncompressed_size, allocator, |buf| {
        decompress_sliced_data_into(page, buf, true)
    })
}

/// Decodes the rows of `[row_lo, row_hi)` that page `page`, the rows from `page_row` on, holds.
/// The VarcharSlice values of a page that a window shares with its progress point into it: the
/// window's `referenced` pages count its bytes for the share of its rows the window decodes, see
/// `WindowPages::count_rows`.
#[allow(clippy::too_many_arguments)]
fn decode_page_rows(
    page: &DataPage,
    dict: Option<&DictPage>,
    bufs: &mut ColumnChunkBuffers,
    col_info: QdbMetaCol,
    page_row: usize,
    page_row_count: usize,
    row_lo: usize,
    row_hi: usize,
    top_rows: TopRowsSink<'_>,
    column_name: &str,
    row_group_index: usize,
    referenced: Option<&mut WindowPages>,
) -> ParquetResult<()> {
    let lo = row_lo.saturating_sub(page_row);
    let hi = cmp::min(page_row_count, row_hi - page_row);
    decode_page(page, dict, bufs, col_info, lo, hi, top_rows).with_context(|_| {
        format!(
            "could not decode page for column {:?} in row group {}",
            column_name, row_group_index,
        )
    })?;
    if let Some(pages) = referenced {
        pages.count_rows(page.buffer.len(), hi.saturating_sub(lo), page_row_count);
    }
    Ok(())
}

/// Decodes the rows `rows_filter` of page `page` like `decode_page_filtered`, counting the page in
/// the window's `referenced` pages as `decode_page_rows` does, for the rows the filter keeps.
#[allow(clippy::too_many_arguments)]
fn decode_filtered_page_rows<const FILL_NULLS: bool>(
    page: &DataPage,
    dict: Option<&DictPage>,
    bufs: &mut ColumnChunkBuffers,
    col_info: QdbMetaCol,
    page_row_start: usize,
    page_row_count: usize,
    row_lo: usize,
    lo: usize,
    hi: usize,
    rows_filter: &[i64],
    top_rows: TopRowsSink<'_>,
    column_name: &str,
    row_group_index: usize,
    referenced: Option<&mut WindowPages>,
) -> ParquetResult<()> {
    decode_page_filtered::<FILL_NULLS>(
        page,
        dict,
        bufs,
        col_info,
        page_row_start,
        page_row_count,
        row_lo,
        lo,
        hi,
        rows_filter,
        top_rows,
    )
    .with_context(|_| {
        format!(
            "could not decode page for column {:?} in row group {}",
            column_name, row_group_index
        )
    })?;
    if let Some(pages) = referenced {
        pages.count_rows(page.buffer.len(), rows_filter.len(), page_row_count);
    }
    Ok(())
}

fn checked_row_end(page_row: usize, page_row_count: usize) -> ParquetResult<usize> {
    page_row.checked_add(page_row_count).ok_or_else(|| {
        fmt_err!(
            InvalidLayout,
            "row count overflow: {} + page rows {}",
            page_row,
            page_row_count
        )
    })
}

/// The offset in `chunk` past `bytes`, a page the chunk's page reader sliced out of it.
fn page_end_offset(chunk: &[u8], bytes: &[u8]) -> ParquetResult<usize> {
    let (start, len) = kept_chunk_range(chunk, bytes)?;
    Ok(start + len)
}

fn kept_chunk_range(chunk: &[u8], bytes: &[u8]) -> ParquetResult<(usize, usize)> {
    chunk_bytes(chunk, bytes)
        .ok_or_else(|| fmt_err!(InvalidLayout, "page outside its column chunk"))
}

/// Decode a column chunk with row filtering given explicit metadata parameters.
///
/// With a `window`, the decode of the rows the filter keeps, packed, is a window of the chunk
/// that a row group decoded in windows reads through its progress, see [`decode_window`]; a
/// decode that fills the other rows with NULLs takes none.
#[allow(clippy::too_many_arguments)]
pub fn decode_column_chunk_filtered_with_params<const FILL_NULLS: bool>(
    ctx: &mut DecodeContext,
    bufs: &mut ColumnChunkBuffers,
    col_data: &[u8],
    compression: Compression,
    descriptor: Descriptor,
    num_values: i64,
    col_info: QdbMetaCol,
    row_lo: usize,
    row_hi: usize,
    rows_filter: &[i64],
    column_name: &str,
    row_group_index: usize,
    records_top_rows: bool,
    window: Option<WindowDecode<'_>>,
) -> ParquetResult<usize> {
    if let Some(window) = window {
        if FILL_NULLS {
            return Err(fmt_err!(
                InvalidLayout,
                "a decode that fills the rows a filter skips takes no progress"
            ));
        }
        let is_varchar_slice = col_info.column_type.tag() == ColumnTypeTag::VarcharSlice;
        let DecodeContext {
            decompress_buffer,
            varchar_slice_buf_pool,
            varchar_slice_dict_bufs_scratch: varchar_slice_dict_bufs,
            ..
        } = ctx;
        bufs.reset_for_decode(varchar_slice_buf_pool);
        let mut top_rows = records_top_rows.then(|| bufs.take_top_rows());
        let mut varchar_slice_page_bufs: Vec<Vec<u8>> = Vec::new();
        varchar_slice_dict_bufs.clear();
        let decoded = decode_window(
            ChunkSource {
                col_data,
                compression,
                descriptor,
                num_values,
                col_info,
                column_name,
                row_group_index,
            },
            window,
            WindowRows::Filter(rows_filter),
            row_lo,
            row_hi,
            bufs,
            &mut top_rows,
            decompress_buffer,
            &mut varchar_slice_page_bufs,
            varchar_slice_buf_pool,
        )?;
        return finish_chunk_decode(
            is_varchar_slice,
            bufs,
            &mut varchar_slice_page_bufs,
            varchar_slice_dict_bufs,
            top_rows,
            decoded,
        );
    }
    let col_len = col_data.len();
    let page_reader = SlicePageReader::from_parts(
        col_data,
        0,
        col_len,
        compression,
        descriptor,
        num_values,
        col_len,
    )?;

    let mut dict = None;
    let mut page_row_start = 0usize;
    let mut filter_idx = 0usize;
    let filter_count = rows_filter.len();
    let is_varchar_slice = col_info.column_type.tag() == ColumnTypeTag::VarcharSlice;

    let DecodeContext {
        decompress_buffer,
        dict_decompress_buffer,
        varchar_slice_buf_pool,
        varchar_slice_dict_bufs_scratch: varchar_slice_dict_bufs,
        ..
    } = ctx;

    bufs.reset_for_decode(varchar_slice_buf_pool);
    let mut top_rows = records_top_rows.then(|| bufs.take_top_rows());

    let mut varchar_slice_page_bufs: Vec<Vec<u8>> = Vec::new();
    varchar_slice_dict_bufs.clear();

    for maybe_page in page_reader {
        let sliced_page = maybe_page?;

        match sliced_page {
            SlicedPage::Dict(dict_page) => {
                let page = if is_varchar_slice {
                    decompress_varchar_slice_dict(
                        dict_page,
                        varchar_slice_dict_bufs,
                        varchar_slice_buf_pool,
                        bufs,
                    )?
                } else {
                    decompress_sliced_dict(dict_page, dict_decompress_buffer)?
                };
                dict = Some(page);
            }
            SlicedPage::Data(page) => {
                let page_row_count_opt = sliced_page_row_count(&page, col_info.column_type);

                if let Some(page_row_count) = page_row_count_opt {
                    let page_end = page_row_start.checked_add(page_row_count).ok_or_else(|| {
                        fmt_err!(
                            InvalidLayout,
                            "page_end overflow: {} + {}",
                            page_row_start,
                            page_row_count
                        )
                    })?;
                    if page_end <= row_lo {
                        page_row_start = page_end;
                        continue;
                    }
                    if page_row_start >= row_hi {
                        break;
                    }

                    let page_filter_start = filter_idx;
                    if filter_count - filter_idx <= 64 {
                        while filter_idx < filter_count
                            && (rows_filter[filter_idx] as usize).saturating_add(row_lo) < page_end
                        {
                            filter_idx += 1;
                        }
                    } else {
                        filter_idx += rows_filter[filter_idx..]
                            .partition_point(|&r| (r as usize).saturating_add(row_lo) < page_end);
                    }

                    if FILL_NULLS {
                        let lo = row_lo.saturating_sub(page_row_start);
                        let hi = (row_hi - page_row_start).min(page_row_count);
                        let page = decompress_data_page(
                            is_varchar_slice,
                            &page,
                            decompress_buffer,
                            &mut varchar_slice_page_bufs,
                            varchar_slice_buf_pool,
                            bufs,
                        )?;
                        decode_filtered_page_rows::<true>(
                            &page,
                            dict.as_ref(),
                            bufs,
                            col_info,
                            page_row_start,
                            page_row_count,
                            row_lo,
                            lo,
                            hi,
                            &rows_filter[page_filter_start..filter_idx],
                            top_rows.as_mut(),
                            column_name,
                            row_group_index,
                            None,
                        )?;
                    } else if page_filter_start < filter_idx {
                        let page = decompress_data_page(
                            is_varchar_slice,
                            &page,
                            decompress_buffer,
                            &mut varchar_slice_page_bufs,
                            varchar_slice_buf_pool,
                            bufs,
                        )?;
                        decode_filtered_page_rows::<false>(
                            &page,
                            dict.as_ref(),
                            bufs,
                            col_info,
                            page_row_start,
                            page_row_count,
                            row_lo,
                            0,
                            0,
                            &rows_filter[page_filter_start..filter_idx],
                            top_rows.as_mut(),
                            column_name,
                            row_group_index,
                            None,
                        )?;
                    }
                    page_row_start = page_end;
                } else {
                    if page_row_start >= row_hi || (!FILL_NULLS && filter_idx >= filter_count) {
                        break;
                    }

                    let page = decompress_data_page(
                        is_varchar_slice,
                        &page,
                        decompress_buffer,
                        &mut varchar_slice_page_bufs,
                        varchar_slice_buf_pool,
                        bufs,
                    )?;
                    let page_row_count = page_row_count(&page, col_info.column_type)?;
                    let page_end = page_row_start.checked_add(page_row_count).ok_or_else(|| {
                        fmt_err!(
                            InvalidLayout,
                            "page_end overflow: {} + {}",
                            page_row_start,
                            page_row_count
                        )
                    })?;

                    if page_end <= row_lo {
                        page_row_start = page_end;
                        continue;
                    }

                    let page_filter_start = filter_idx;
                    if filter_count - filter_idx <= 64 {
                        while filter_idx < filter_count
                            && (rows_filter[filter_idx] as usize).saturating_add(row_lo) < page_end
                        {
                            filter_idx += 1;
                        }
                    } else {
                        filter_idx += rows_filter[filter_idx..]
                            .partition_point(|&r| (r as usize).saturating_add(row_lo) < page_end);
                    }

                    if FILL_NULLS {
                        let lo = row_lo.saturating_sub(page_row_start);
                        let hi = (row_hi - page_row_start).min(page_row_count);
                        decode_filtered_page_rows::<true>(
                            &page,
                            dict.as_ref(),
                            bufs,
                            col_info,
                            page_row_start,
                            page_row_count,
                            row_lo,
                            lo,
                            hi,
                            &rows_filter[page_filter_start..filter_idx],
                            top_rows.as_mut(),
                            column_name,
                            row_group_index,
                            None,
                        )?;
                    } else if page_filter_start < filter_idx {
                        decode_filtered_page_rows::<false>(
                            &page,
                            dict.as_ref(),
                            bufs,
                            col_info,
                            page_row_start,
                            page_row_count,
                            row_lo,
                            0,
                            0,
                            &rows_filter[page_filter_start..filter_idx],
                            top_rows.as_mut(),
                            column_name,
                            row_group_index,
                            None,
                        )?;
                    }
                    page_row_start = page_end;
                    if !FILL_NULLS && filter_idx >= filter_count {
                        break;
                    }
                }
            }
        };
    }

    finish_varchar_slice(
        is_varchar_slice,
        bufs,
        &mut varchar_slice_page_bufs,
        varchar_slice_dict_bufs,
    );
    if let Some(top_rows) = top_rows {
        bufs.restore_top_rows(top_rows);
    }
    bufs.refresh_ptrs()?;
    if FILL_NULLS {
        Ok(row_hi - row_lo)
    } else {
        Ok(filter_count)
    }
}

fn decompress_data_page<'a>(
    is_varchar_slice: bool,
    page: &'a parquet2::read::SlicedDataPage<'a>,
    decompress_buffer: &'a mut Vec<u8>,
    varchar_slice_page_bufs: &'a mut Vec<Vec<u8>>,
    varchar_slice_buf_pool: &mut PageBufferPool,
    bufs: &mut ColumnChunkBuffers,
) -> ParquetResult<crate::parquet_read::page::DataPage<'a>> {
    if is_varchar_slice {
        decompress_varchar_slice_data(
            page,
            decompress_buffer,
            varchar_slice_page_bufs,
            varchar_slice_buf_pool,
            bufs,
        )
    } else {
        decompress_sliced_data(page, decompress_buffer)
    }
}

fn finish_varchar_slice(
    is_varchar_slice: bool,
    bufs: &mut ColumnChunkBuffers,
    varchar_slice_page_bufs: &mut Vec<Vec<u8>>,
    varchar_slice_dict_bufs: &mut Vec<Vec<u8>>,
) {
    if is_varchar_slice {
        if !bufs.data_vec.is_empty() {
            fixup_varchar_slice_spill_pointers(bufs);
        }
        // Move dict buffers in too — aux entries from
        // RleDictVarcharSliceDecoder hold raw pointers into them and
        // require them to outlive the column chunk decode.
        varchar_slice_page_bufs.append(varchar_slice_dict_bufs);
        bufs.page_buffers.append(varchar_slice_page_bufs);
    }
}

#[cfg(test)]
mod tests {
    use super::reconstruct_descriptor;
    use parquet2::schema::types::PhysicalType;
    use parquet2::schema::Repetition;

    use std::io::Cursor;
    use std::sync::Arc;

    use parquet::basic::Repetition as P1Repetition;
    use parquet::data_type::Int64Type;
    use parquet::file::properties::{WriterProperties, WriterVersion};
    use parquet::file::writer::SerializedFileWriter;
    use parquet::format::KeyValue;
    use parquet::schema::types::Type;
    use parquet2::read::read_metadata_with_size;
    use qdb_core::col_type::{ColumnType, ColumnTypeTag};

    use crate::allocator::TestAllocatorState;
    use crate::parquet::qdb_metadata::QdbMetaCol;
    use crate::parquet_read::{ColumnChunkBuffers, DecodeContext};

    /// Write a parquet file containing a single REQUIRED INT64 column
    /// with values `0, 1, 2, ..., row_count - 1`.
    fn write_i64_parquet(row_count: usize) -> Vec<u8> {
        let data: Vec<i64> = (0..row_count as i64).collect();
        let schema = Arc::new(
            Type::group_type_builder("schema")
                .with_fields(vec![Arc::new(
                    Type::primitive_type_builder("col", parquet::basic::Type::INT64)
                        .with_repetition(P1Repetition::REQUIRED)
                        .build()
                        .unwrap(),
                )])
                .build()
                .unwrap(),
        );
        let props = Arc::new(
            WriterProperties::builder()
                .set_writer_version(WriterVersion::PARQUET_2_0)
                .set_dictionary_enabled(false)
                .set_key_value_metadata(Some(vec![KeyValue::new(
                    "questdb".to_string(),
                    format!(
                        r#"{{"version":1,"schema":[{{"column_type":{},"column_top":0}}]}}"#,
                        ColumnTypeTag::Long as u8
                    ),
                )]))
                .build(),
        );

        let mut cursor = Cursor::new(Vec::new());
        let mut writer = SerializedFileWriter::new(&mut cursor, schema, props).unwrap();
        let mut rg = writer.next_row_group().unwrap();
        if let Some(mut col) = rg.next_column().unwrap() {
            col.typed::<Int64Type>()
                .write_batch(&data, None, None)
                .unwrap();
            col.close().unwrap();
        }
        rg.close().unwrap();
        writer.close().unwrap();
        cursor.into_inner()
    }

    /// Decode a row range `[row_lo, row_hi)` from the first (and only) column
    /// of the given parquet buffer. Returns the raw decoded data bytes.
    fn decode_row_range(buf: &[u8], row_lo: usize, row_hi: usize) -> Vec<u8> {
        let tas = TestAllocatorState::new();
        let allocator = tas.allocator();
        let buf_len = buf.len() as u64;

        let mut cursor = Cursor::new(buf);
        let metadata = read_metadata_with_size(&mut cursor, buf_len).unwrap();
        let schema_col = &metadata.schema_descr.columns()[0];
        let desc = &schema_col.descriptor;
        let prim = &desc.primitive_type;

        let descriptor = super::reconstruct_descriptor(
            2, // Int64
            0,
            desc.max_rep_level as u8,
            desc.max_def_level as u8,
            prim.field_info.repetition,
        );

        let rg = &metadata.row_groups[0];
        let chunk = &rg.columns()[0];
        let (col_start, col_len) = chunk.byte_range();
        let compression = chunk.compression();
        let num_values = chunk.num_values();

        let col_info = QdbMetaCol {
            column_type: ColumnType::new(ColumnTypeTag::Long, 0),
            column_top: 0,
            format: None,
            ascii: None,
            id: None,
        };

        let mut ctx = DecodeContext::new(buf.as_ptr(), buf_len);
        let mut bufs = ColumnChunkBuffers::new(allocator);

        let col_start = col_start as usize;
        let col_len = col_len as usize;
        super::decode_column_chunk_with_params(
            &mut ctx,
            &mut bufs,
            &buf[col_start..col_start + col_len],
            compression,
            descriptor,
            num_values,
            col_info,
            row_lo,
            row_hi,
            "col",
            0,
            true,
            false,
            None,
        )
        .unwrap();

        bufs.data_vec.to_vec()
    }

    /// Interpret a byte slice as a sequence of little-endian i64 values.
    fn read_i64s(data: &[u8]) -> Vec<i64> {
        assert_eq!(data.len() % 8, 0, "data length must be a multiple of 8");
        data.as_chunks::<8>()
            .0
            .iter()
            .map(|c| i64::from_le_bytes(*c))
            .collect()
    }

    #[test]
    fn reconstruct_boolean() {
        let desc = reconstruct_descriptor(0, 0, 0, 1, Repetition::Optional);
        assert_eq!(desc.primitive_type.physical_type, PhysicalType::Boolean);
    }

    #[test]
    fn reconstruct_int32() {
        let desc = reconstruct_descriptor(1, 0, 0, 1, Repetition::Required);
        assert_eq!(desc.primitive_type.physical_type, PhysicalType::Int32);
    }

    #[test]
    fn reconstruct_int64() {
        let desc = reconstruct_descriptor(2, 0, 0, 0, Repetition::Required);
        assert_eq!(desc.primitive_type.physical_type, PhysicalType::Int64);
    }

    #[test]
    fn reconstruct_int96() {
        let desc = reconstruct_descriptor(3, 0, 0, 1, Repetition::Optional);
        assert_eq!(desc.primitive_type.physical_type, PhysicalType::Int96);
    }

    #[test]
    fn reconstruct_float() {
        let desc = reconstruct_descriptor(4, 0, 0, 1, Repetition::Optional);
        assert_eq!(desc.primitive_type.physical_type, PhysicalType::Float);
    }

    #[test]
    fn reconstruct_double() {
        let desc = reconstruct_descriptor(5, 0, 0, 0, Repetition::Required);
        assert_eq!(desc.primitive_type.physical_type, PhysicalType::Double);
    }

    #[test]
    fn reconstruct_byte_array() {
        let desc = reconstruct_descriptor(6, 0, 0, 1, Repetition::Optional);
        assert_eq!(desc.primitive_type.physical_type, PhysicalType::ByteArray);
    }

    #[test]
    fn reconstruct_flba_16() {
        let desc = reconstruct_descriptor(7, 16, 0, 1, Repetition::Optional);
        assert_eq!(
            desc.primitive_type.physical_type,
            PhysicalType::FixedLenByteArray(16)
        );
    }

    #[test]
    fn reconstruct_flba_32() {
        let desc = reconstruct_descriptor(7, 32, 0, 1, Repetition::Optional);
        assert_eq!(
            desc.primitive_type.physical_type,
            PhysicalType::FixedLenByteArray(32)
        );
    }

    #[test]
    fn reconstruct_flba_arbitrary() {
        let desc = reconstruct_descriptor(7, 5, 0, 0, Repetition::Required);
        assert_eq!(
            desc.primitive_type.physical_type,
            PhysicalType::FixedLenByteArray(5)
        );
    }

    #[test]
    fn reconstruct_invalid_phys_fallback() {
        let desc = reconstruct_descriptor(99, 0, 0, 0, Repetition::Required);
        assert_eq!(desc.primitive_type.physical_type, PhysicalType::Int64);
    }

    #[test]
    fn reconstruct_logical_converted_always_none() {
        let type_ids: &[(u8, PhysicalType)] = &[
            (0, PhysicalType::Boolean),
            (1, PhysicalType::Int32),
            (2, PhysicalType::Int64),
            (3, PhysicalType::Int96),
            (4, PhysicalType::Float),
            (5, PhysicalType::Double),
            (6, PhysicalType::ByteArray),
            (7, PhysicalType::FixedLenByteArray(12)),
        ];
        for &(phys_id, ref expected_phys) in type_ids {
            let flba_len = if phys_id == 7 { 12 } else { 0 };
            let desc = reconstruct_descriptor(phys_id, flba_len, 0, 0, Repetition::Required);
            assert_eq!(&desc.primitive_type.physical_type, expected_phys);
            assert!(
                desc.primitive_type.logical_type.is_none(),
                "logical_type should be None for phys_id={}",
                phys_id
            );
            assert!(
                desc.primitive_type.converted_type.is_none(),
                "converted_type should be None for phys_id={}",
                phys_id
            );
        }
    }

    #[test]
    fn reconstruct_preserves_rep_def_leaves_name_empty() {
        // rep=2, def=3
        let desc = reconstruct_descriptor(2, 0, 2, 3, Repetition::Repeated);
        assert_eq!(desc.max_rep_level, 2);
        assert_eq!(desc.max_def_level, 3);
        // The decode path never reads the name, so it is left empty.
        assert!(desc.primitive_type.field_info.name.is_empty());
        assert_eq!(
            desc.primitive_type.field_info.repetition,
            Repetition::Repeated
        );

        // rep=0, def=0, Required
        let desc = reconstruct_descriptor(1, 0, 0, 0, Repetition::Required);
        assert_eq!(desc.max_rep_level, 0);
        assert_eq!(desc.max_def_level, 0);
        assert!(desc.primitive_type.field_info.name.is_empty());
        assert_eq!(
            desc.primitive_type.field_info.repetition,
            Repetition::Required
        );

        // rep=1, def=1, Optional
        let desc = reconstruct_descriptor(5, 0, 1, 1, Repetition::Optional);
        assert_eq!(desc.max_rep_level, 1);
        assert_eq!(desc.max_def_level, 1);
        assert!(desc.primitive_type.field_info.name.is_empty());
        assert_eq!(
            desc.primitive_type.field_info.repetition,
            Repetition::Optional
        );

        // field_info.id is always None
        assert!(desc.primitive_type.field_info.id.is_none());
    }

    #[test]
    fn reconstruct_flba_zero_length() {
        let desc = reconstruct_descriptor(7, 0, 0, 0, Repetition::Required);
        assert_eq!(
            desc.primitive_type.physical_type,
            PhysicalType::FixedLenByteArray(0)
        );
    }

    #[test]
    fn row_range_single_first_row() {
        let buf = write_i64_parquet(10);
        let data = decode_row_range(&buf, 0, 1);
        assert_eq!(data.len(), 8, "expected exactly 1 i64 (8 bytes)");
        let values = read_i64s(&data);
        assert_eq!(values, vec![0i64]);
    }

    #[test]
    fn row_range_single_last_row() {
        let row_count = 10usize;
        let buf = write_i64_parquet(row_count);
        let data = decode_row_range(&buf, row_count - 1, row_count);
        assert_eq!(data.len(), 8, "expected exactly 1 i64 (8 bytes)");
        let values = read_i64s(&data);
        assert_eq!(values, vec![(row_count - 1) as i64]);
    }

    #[test]
    fn row_range_middle_slice() {
        let buf = write_i64_parquet(20);
        let data = decode_row_range(&buf, 5, 10);
        assert_eq!(data.len(), 5 * 8, "expected 5 i64 values (40 bytes)");
        let values = read_i64s(&data);
        assert_eq!(values, vec![5, 6, 7, 8, 9]);
    }

    #[test]
    fn truncated_column_chunk_returns_error() {
        let buf = write_i64_parquet(5);
        let tas = TestAllocatorState::new();
        let allocator = tas.allocator();
        let buf_len = buf.len() as u64;

        let mut cursor = Cursor::new(&*buf);
        let metadata = read_metadata_with_size(&mut cursor, buf_len).unwrap();
        let schema_col = &metadata.schema_descr.columns()[0];
        let desc = &schema_col.descriptor;
        let prim = &desc.primitive_type;

        let descriptor = super::reconstruct_descriptor(
            2,
            0,
            desc.max_rep_level as u8,
            desc.max_def_level as u8,
            prim.field_info.repetition,
        );

        let rg = &metadata.row_groups[0];
        let chunk = &rg.columns()[0];
        let (col_start, col_len) = chunk.byte_range();
        let compression = chunk.compression();
        let num_values = chunk.num_values();

        let col_info = QdbMetaCol {
            column_type: ColumnType::new(ColumnTypeTag::Long, 0),
            column_top: 0,
            format: None,
            ascii: None,
            id: None,
        };

        // Truncate the column chunk so the page reader can't parse a full page.
        let full = &buf[col_start as usize..col_start as usize + col_len as usize];
        let truncated = &full[..full.len() / 2];
        let mut ctx = DecodeContext::new(buf.as_ptr(), buf_len);
        let mut bufs = ColumnChunkBuffers::new(allocator);

        let result = super::decode_column_chunk_with_params(
            &mut ctx,
            &mut bufs,
            truncated,
            compression,
            descriptor,
            num_values,
            col_info,
            0,
            5,
            "col",
            0,
            true,
            false,
            None,
        );
        assert!(result.is_err(), "expected error for truncated column chunk");
    }

    #[test]
    fn invalid_byte_range_returns_error() {
        let buf = write_i64_parquet(5);
        let tas = TestAllocatorState::new();
        let allocator = tas.allocator();
        let buf_len = buf.len() as u64;

        let mut cursor = Cursor::new(&*buf);
        let metadata = read_metadata_with_size(&mut cursor, buf_len).unwrap();
        let schema_col = &metadata.schema_descr.columns()[0];
        let desc = &schema_col.descriptor;
        let prim = &desc.primitive_type;

        let descriptor = super::reconstruct_descriptor(
            2,
            0,
            desc.max_rep_level as u8,
            desc.max_def_level as u8,
            prim.field_info.repetition,
        );

        let rg = &metadata.row_groups[0];
        let chunk = &rg.columns()[0];
        let (col_start, _) = chunk.byte_range();
        let compression = chunk.compression();
        let num_values = chunk.num_values();
        let col_start = col_start as usize;
        let alloc_ptr = &allocator as *const _;

        // A stale or corrupt `_pm`/footer can claim a byte range past the
        // parquet mmap, or one whose start+len overflows usize. Both must
        // surface as Err, never slice-panic out of the JNI boundary.
        for (start, len) in [
            (col_start, buf.len()),  // start + len runs past end of file_data
            (buf.len() + 1, 1),      // start alone is past end of file_data
            (col_start, usize::MAX), // start + len overflows usize
        ] {
            let result = super::decode_single_timestamp_value(
                alloc_ptr,
                &buf,
                start,
                len,
                compression,
                descriptor.clone(),
                num_values,
                "ts",
                0,
                0,
                5,
            );
            assert!(
                result.is_err(),
                "expected Err for out-of-bounds range start={} len={}",
                start,
                len,
            );
        }
    }

    #[test]
    fn column_type_new_raw_tests() {
        // code 0 should return None (undefined type)
        assert!(
            ColumnType::new_raw(0).is_none(),
            "ColumnType::new_raw(0) should be None"
        );

        // valid type codes should return Some
        let long_code = ColumnTypeTag::Long as i32; // 6
        let ct = ColumnType::new_raw(long_code);
        assert!(
            ct.is_some(),
            "ColumnType::new_raw({}) should be Some",
            long_code
        );
        let ct = ct.unwrap();
        assert_eq!(ct.tag(), ColumnTypeTag::Long);
        assert_eq!(ct.code(), long_code);

        // negative codes are non-zero, so new_raw succeeds
        let neg = ColumnType::new_raw(-1);
        assert!(
            neg.is_some(),
            "ColumnType::new_raw(-1) should be Some (non-zero)"
        );
    }
}
