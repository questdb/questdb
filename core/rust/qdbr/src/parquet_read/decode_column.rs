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

use crate::allocator::QdbAllocator;
use crate::parquet::error::{fmt_err, ParquetErrorExt, ParquetResult};
use crate::parquet::qdb_metadata::QdbMetaCol;
use crate::parquet_read::column_sink::var::fixup_varchar_slice_spill_pointers;
use crate::parquet_read::decode::{
    decode_page, decode_page_filtered, decompress_sliced_data, decompress_sliced_dict,
    page_row_count, sliced_page_row_count,
};
use crate::parquet_read::plain_page::decode_plain_page;
use crate::parquet_read::row_groups::{
    decompress_varchar_slice_data, decompress_varchar_slice_dict,
};
use crate::parquet_read::PageBufferPool;
use crate::parquet_read::{ColumnChunkBuffers, DecodeContext};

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
) -> ParquetResult<usize> {
    let DecodeContext {
        decompress_buffer,
        dict_decompress_buffer,
        varchar_slice_buf_pool,
        varchar_slice_page_bufs_scratch: varchar_slice_page_bufs,
        varchar_slice_dict_bufs_scratch: varchar_slice_dict_bufs,
        zstd_dctx,
        ..
    } = ctx;

    if reset_bufs {
        bufs.reset_for_decode(varchar_slice_buf_pool);
    }
    if row_lo >= row_hi {
        bufs.refresh_ptrs()?;
        return Ok(0);
    }

    let col_len = col_data.len();
    let mut page_reader = SlicePageReader::from_parts(
        col_data,
        0,
        col_len,
        compression,
        descriptor,
        num_values,
        col_len,
    )?;

    let mut dict = None;
    let mut row_count = 0usize;
    let is_varchar_slice = col_info.column_type.tag() == ColumnTypeTag::VarcharSlice;

    let mut top_rows = records_top_rows.then(|| bufs.take_top_rows());

    varchar_slice_page_bufs.clear();
    varchar_slice_dict_bufs.clear();

    // Skip preceding data pages without parsing their full headers.
    row_count += page_reader.skip_data_pages(row_lo)?;
    while let Some(maybe_page) = page_reader.next() {
        let sliced_page = maybe_page?;

        match sliced_page {
            SlicedPage::Dict(dict_page) => {
                let page = if is_varchar_slice {
                    decompress_varchar_slice_dict(
                        dict_page,
                        varchar_slice_dict_bufs,
                        varchar_slice_buf_pool,
                        bufs,
                        zstd_dctx,
                    )?
                } else {
                    decompress_sliced_dict(dict_page, dict_decompress_buffer, zstd_dctx)?
                };
                dict = Some(page);
                row_count += page_reader.skip_data_pages(row_lo.saturating_sub(row_count))?;
            }
            SlicedPage::Data(page) => {
                let page_row_count_opt = sliced_page_row_count(&page, col_info.column_type);

                if let Some(page_row_count) = page_row_count_opt {
                    let row_count_end = row_count.checked_add(page_row_count).ok_or_else(|| {
                        fmt_err!(
                            InvalidLayout,
                            "row count overflow: {} + page rows {}",
                            row_count,
                            page_row_count
                        )
                    })?;
                    let page_row_hi = cmp::min(page_row_count, row_hi - row_count);
                    if row_lo <= row_count
                        && top_rows.is_none()
                        && decode_plain_page(
                            &page,
                            col_info.column_type,
                            page_row_hi,
                            &mut bufs.data_vec,
                        )?
                    {
                        // The values are in place.
                    } else if row_lo < row_count_end && row_hi > row_count {
                        let page = decompress_data_page(
                            is_varchar_slice,
                            &page,
                            decompress_buffer,
                            varchar_slice_page_bufs,
                            varchar_slice_buf_pool,
                            bufs,
                            zstd_dctx,
                        )?;
                        decode_page(
                            &page,
                            dict.as_ref(),
                            bufs,
                            col_info,
                            row_lo.saturating_sub(row_count),
                            cmp::min(page_row_count, row_hi - row_count),
                            top_rows.as_mut(),
                        )
                        .with_context(|_| {
                            format!(
                                "could not decode page for column {:?} in row group {}",
                                column_name, row_group_index,
                            )
                        })?;
                    }
                    row_count = row_count_end;
                    if row_count >= row_hi {
                        break;
                    }
                } else {
                    let page = decompress_data_page(
                        is_varchar_slice,
                        &page,
                        decompress_buffer,
                        varchar_slice_page_bufs,
                        varchar_slice_buf_pool,
                        bufs,
                        zstd_dctx,
                    )?;
                    let page_row_count = page_row_count(&page, col_info.column_type)?;
                    let row_count_end = row_count.checked_add(page_row_count).ok_or_else(|| {
                        fmt_err!(
                            InvalidLayout,
                            "row count overflow: {} + page rows {}",
                            row_count,
                            page_row_count
                        )
                    })?;

                    if row_lo < row_count_end && row_hi > row_count {
                        decode_page(
                            &page,
                            dict.as_ref(),
                            bufs,
                            col_info,
                            row_lo.saturating_sub(row_count),
                            cmp::min(page_row_count, row_hi - row_count),
                            top_rows.as_mut(),
                        )
                        .with_context(|_| {
                            format!(
                                "could not decode page for column {:?} in row group {}",
                                column_name, row_group_index,
                            )
                        })?;
                    }
                    row_count = row_count_end;
                    if row_count >= row_hi {
                        break;
                    }
                }
            }
        };
    }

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
    Ok(row_count.min(row_hi).saturating_sub(row_lo))
}

/// Decode a column chunk with row filtering given explicit metadata parameters.
///
/// With `FILL_NULLS` the rows keep their positions. The rows that do not pass the filter read NULL
/// then, unless `leaves_gaps` is set: their contents are undefined in that case.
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
    leaves_gaps: bool,
) -> ParquetResult<usize> {
    let filter_count = rows_filter.len();
    let DecodeContext {
        decompress_buffer,
        dict_decompress_buffer,
        varchar_slice_buf_pool,
        varchar_slice_page_bufs_scratch: varchar_slice_page_bufs,
        varchar_slice_dict_bufs_scratch: varchar_slice_dict_bufs,
        zstd_dctx,
        ..
    } = ctx;

    bufs.reset_for_decode(varchar_slice_buf_pool);
    bufs.leaves_gaps = leaves_gaps;
    if row_lo >= row_hi || (!FILL_NULLS && filter_count == 0) {
        bufs.refresh_ptrs()?;
        return Ok(0);
    }

    let col_len = col_data.len();
    let mut page_reader = SlicePageReader::from_parts(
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
    let is_varchar_slice = col_info.column_type.tag() == ColumnTypeTag::VarcharSlice;

    let mut top_rows = records_top_rows.then(|| bufs.take_top_rows());

    varchar_slice_page_bufs.clear();
    varchar_slice_dict_bufs.clear();

    page_row_start += page_reader.skip_data_pages(row_lo)?;
    while let Some(maybe_page) = page_reader.next() {
        let sliced_page = maybe_page?;

        match sliced_page {
            SlicedPage::Dict(dict_page) => {
                let page = if is_varchar_slice {
                    decompress_varchar_slice_dict(
                        dict_page,
                        varchar_slice_dict_bufs,
                        varchar_slice_buf_pool,
                        bufs,
                        zstd_dctx,
                    )?
                } else {
                    decompress_sliced_dict(dict_page, dict_decompress_buffer, zstd_dctx)?
                };
                dict = Some(page);
                page_row_start +=
                    page_reader.skip_data_pages(row_lo.saturating_sub(page_row_start))?;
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
                    debug_assert!(page_row_start < row_hi);

                    let page_row_hi = page_end.min(row_hi);
                    let page_filter_start = filter_idx;
                    if filter_count - filter_idx <= 64 {
                        while filter_idx < filter_count
                            && (rows_filter[filter_idx] as usize).saturating_add(row_lo)
                                < page_row_hi
                        {
                            filter_idx += 1;
                        }
                    } else {
                        filter_idx += rows_filter[filter_idx..].partition_point(|&r| {
                            (r as usize).saturating_add(row_lo) < page_row_hi
                        });
                    }

                    if FILL_NULLS {
                        let lo = row_lo.saturating_sub(page_row_start);
                        let hi = (row_hi - page_row_start).min(page_row_count);
                        let page = decompress_data_page(
                            is_varchar_slice,
                            &page,
                            decompress_buffer,
                            varchar_slice_page_bufs,
                            varchar_slice_buf_pool,
                            bufs,
                            zstd_dctx,
                        )?;
                        decode_page_filtered::<true>(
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
                        )
                        .with_context(|_| {
                            format!(
                                "could not decode page for column {:?} in row group {}",
                                column_name, row_group_index
                            )
                        })?;
                    } else if page_filter_start < filter_idx {
                        let page = decompress_data_page(
                            is_varchar_slice,
                            &page,
                            decompress_buffer,
                            varchar_slice_page_bufs,
                            varchar_slice_buf_pool,
                            bufs,
                            zstd_dctx,
                        )?;
                        decode_page_filtered::<false>(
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
                        )
                        .with_context(|_| {
                            format!(
                                "could not decode page for column {:?} in row group {}",
                                column_name, row_group_index
                            )
                        })?;
                    }
                    page_row_start = page_end;
                    if page_row_start >= row_hi || (!FILL_NULLS && filter_idx >= filter_count) {
                        break;
                    }
                } else {
                    debug_assert!(page_row_start < row_hi);
                    debug_assert!(FILL_NULLS || filter_idx < filter_count);

                    let page = decompress_data_page(
                        is_varchar_slice,
                        &page,
                        decompress_buffer,
                        varchar_slice_page_bufs,
                        varchar_slice_buf_pool,
                        bufs,
                        zstd_dctx,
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

                    let page_row_hi = page_end.min(row_hi);
                    let page_filter_start = filter_idx;
                    if filter_count - filter_idx <= 64 {
                        while filter_idx < filter_count
                            && (rows_filter[filter_idx] as usize).saturating_add(row_lo)
                                < page_row_hi
                        {
                            filter_idx += 1;
                        }
                    } else {
                        filter_idx += rows_filter[filter_idx..].partition_point(|&r| {
                            (r as usize).saturating_add(row_lo) < page_row_hi
                        });
                    }

                    if FILL_NULLS {
                        let lo = row_lo.saturating_sub(page_row_start);
                        let hi = (row_hi - page_row_start).min(page_row_count);
                        decode_page_filtered::<true>(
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
                        )
                        .with_context(|_| {
                            format!(
                                "could not decode page for column {:?} in row group {}",
                                column_name, row_group_index
                            )
                        })?;
                    } else if page_filter_start < filter_idx {
                        decode_page_filtered::<false>(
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
                        )
                        .with_context(|_| {
                            format!(
                                "could not decode page for column {:?} in row group {}",
                                column_name, row_group_index
                            )
                        })?;
                    }
                    page_row_start = page_end;
                    if page_row_start >= row_hi || (!FILL_NULLS && filter_idx >= filter_count) {
                        break;
                    }
                }
            }
        };
    }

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
    if FILL_NULLS {
        Ok(page_row_start.min(row_hi).saturating_sub(row_lo))
    } else {
        Ok(filter_idx)
    }
}

fn decompress_data_page<'a>(
    is_varchar_slice: bool,
    page: &'a parquet2::read::SlicedDataPage<'a>,
    decompress_buffer: &'a mut Vec<u8>,
    varchar_slice_page_bufs: &'a mut Vec<Vec<u8>>,
    varchar_slice_buf_pool: &mut PageBufferPool,
    bufs: &mut ColumnChunkBuffers,
    zstd_dctx: &mut Option<zstd::zstd_safe::DCtx<'static>>,
) -> ParquetResult<crate::parquet_read::page::DataPage<'a>> {
    if is_varchar_slice {
        decompress_varchar_slice_data(
            page,
            decompress_buffer,
            varchar_slice_page_bufs,
            varchar_slice_buf_pool,
            bufs,
            zstd_dctx,
        )
    } else {
        decompress_sliced_data(page, decompress_buffer, zstd_dctx)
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
        // Move dict buffers in too -- aux entries from
        // RleDictVarcharSliceDecoder hold raw pointers into them and
        // require them to outlive the column chunk decode.
        bufs.page_buffers.append(varchar_slice_page_bufs);
        bufs.page_buffers.append(varchar_slice_dict_bufs);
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
        let mut ctx = DecodeContext::new(buf.as_ptr(), buf.len() as u64);
        decode_row_range_in(&mut ctx, buf, row_lo, row_hi)
    }

    /// `decode_row_range` with a decode context the caller keeps across decodes.
    fn decode_row_range_in(
        ctx: &mut DecodeContext,
        buf: &[u8],
        row_lo: usize,
        row_hi: usize,
    ) -> Vec<u8> {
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

        let mut bufs = ColumnChunkBuffers::new(allocator);

        let col_start = col_start as usize;
        let col_len = col_len as usize;
        super::decode_column_chunk_with_params(
            ctx,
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

    // A REQUIRED INT64 column of `0..row_count` in pages of `page_rows` rows, as `version` pages,
    // optionally with a dictionary, compressed with `compression`.
    fn write_paged_i64_parquet(
        row_count: usize,
        page_rows: usize,
        version: WriterVersion,
        is_dictionary: bool,
        compression: parquet::basic::Compression,
    ) -> Vec<u8> {
        let data: Vec<i64> = (0..row_count as i64).map(|v| v % 1000).collect();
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
                .set_writer_version(version)
                .set_dictionary_enabled(is_dictionary)
                .set_data_page_row_count_limit(page_rows)
                .set_write_batch_size(page_rows)
                .set_compression(compression)
                .build(),
        );
        let mut cursor = Cursor::new(Vec::new());
        let mut writer = SerializedFileWriter::new(&mut cursor, schema, props).unwrap();
        let mut rg = writer.next_row_group().unwrap();
        if let Some(mut col) = rg.next_column().unwrap() {
            for batch in data.chunks(page_rows) {
                col.typed::<Int64Type>()
                    .write_batch(batch, None, None)
                    .unwrap();
            }
            col.close().unwrap();
        }
        rg.close().unwrap();
        writer.close().unwrap();
        cursor.into_inner()
    }

    fn data_page_count(buf: &[u8]) -> usize {
        let mut cursor = Cursor::new(buf);
        let metadata = read_metadata_with_size(&mut cursor, buf.len() as u64).unwrap();
        let chunk = &metadata.row_groups[0].columns()[0];
        parquet2::read::SlicePageReader::new(buf, chunk, 1 << 20)
            .unwrap()
            .filter(|p| matches!(p, Ok(parquet2::read::SlicedPage::Data(_))))
            .count()
    }

    #[test]
    fn row_ranges_of_a_paged_chunk_decode_their_rows() {
        let row_count = 100usize;
        for version in [WriterVersion::PARQUET_1_0, WriterVersion::PARQUET_2_0] {
            for is_dictionary in [false, true] {
                let buf = write_paged_i64_parquet(
                    row_count,
                    8,
                    version,
                    is_dictionary,
                    parquet::basic::Compression::UNCOMPRESSED,
                );
                assert!(
                    data_page_count(&buf) >= 12,
                    "{version:?} dict {is_dictionary}"
                );
                for lo in 0..=row_count {
                    for hi in [lo, lo + 1, lo + 7, lo + 8, lo + 9, lo + 33, row_count] {
                        let hi = hi.min(row_count);
                        let values = read_i64s(&decode_row_range(&buf, lo, hi));
                        let expected: Vec<i64> = (lo as i64..hi as i64).map(|v| v % 1000).collect();
                        assert_eq!(
                            values, expected,
                            "{version:?} dict {is_dictionary} rows [{lo}, {hi})"
                        );
                    }
                }
            }
        }
    }

    fn has_compressed_page(buf: &[u8]) -> bool {
        let mut cursor = Cursor::new(buf);
        let metadata = read_metadata_with_size(&mut cursor, buf.len() as u64).unwrap();
        let chunk = &metadata.row_groups[0].columns()[0];
        parquet2::read::SlicePageReader::new(buf, chunk, 1 << 20)
            .unwrap()
            .any(|page| match page.unwrap() {
                parquet2::read::SlicedPage::Dict(dict) => {
                    dict.compression != parquet2::compression::Compression::Uncompressed
                }
                parquet2::read::SlicedPage::Data(data) => {
                    crate::parquet_read::decode::sliced_data_requires_decompression(&data)
                }
            })
    }

    #[test]
    fn compressed_chunks_decode_with_one_zstd_context_per_decode_context() {
        use crate::parquet_read::decompress::ZSTD_DCTX_CREATED;
        use parquet::basic::{Compression as P1Compression, ZstdLevel};

        let row_count = 100usize;
        let zstd = P1Compression::ZSTD(ZstdLevel::default());
        for compression in [zstd, P1Compression::LZ4_RAW, P1Compression::SNAPPY] {
            for version in [WriterVersion::PARQUET_1_0, WriterVersion::PARQUET_2_0] {
                for is_dictionary in [false, true] {
                    let label = format!("{compression:?} {version:?} dict {is_dictionary}");
                    let buf =
                        write_paged_i64_parquet(row_count, 8, version, is_dictionary, compression);
                    assert!(data_page_count(&buf) >= 12, "{label}");
                    ZSTD_DCTX_CREATED.set(0);
                    let mut ctx = DecodeContext::new(buf.as_ptr(), buf.len() as u64);
                    for (lo, hi) in [(0, row_count), (37, 61), (row_count - 1, row_count)] {
                        let values = read_i64s(&decode_row_range_in(&mut ctx, &buf, lo, hi));
                        let expected: Vec<i64> = (lo as i64..hi as i64).map(|v| v % 1000).collect();
                        assert_eq!(values, expected, "{label} rows [{lo}, {hi})");
                    }
                    // The writer stores a V2 page uncompressed when compression does not shrink it.
                    let has_zstd_page = compression == zstd && has_compressed_page(&buf);
                    if compression == zstd && version == WriterVersion::PARQUET_1_0 {
                        assert!(has_zstd_page, "{label}");
                    }
                    assert_eq!(
                        ZSTD_DCTX_CREATED.get(),
                        usize::from(has_zstd_page),
                        "{label}"
                    );
                    assert_eq!(ctx.zstd_dctx.is_some(), has_zstd_page, "{label}");
                }
            }
        }
    }

    // A chunk of `page_count` uncompressed V1 INT64 data pages of `page_rows` values each,
    // optionally preceded by a PLAIN dictionary page. Data page `bad_page` declares an encoding
    // that no reader of its full header accepts.
    fn build_handmade_chunk(
        page_count: usize,
        page_rows: i32,
        bad_page: usize,
        dict_data_encoding: Option<parquet_format_safe::Encoding>,
    ) -> Vec<u8> {
        use parquet2::encoding::hybrid_rle::encode_u32;
        use parquet2::read::levels::get_bit_width;
        use parquet_format_safe::thrift::protocol::TCompactOutputProtocol;
        use parquet_format_safe::{
            DataPageHeader, DictionaryPageHeader, Encoding, PageHeader, PageType,
        };

        let mut out = Vec::new();
        let write_page = |out: &mut Vec<u8>, header: &PageHeader, body: &[u8]| {
            let mut protocol = TCompactOutputProtocol::new(&mut *out);
            header.write_to_out_protocol(&mut protocol).unwrap();
            out.extend_from_slice(body);
        };

        let total_rows = page_count * page_rows as usize;
        // Offset dictionary values so RLE_DICTIONARY decodes verify the dictionary was applied.
        let value_offset = if dict_data_encoding.is_some() {
            1000
        } else {
            0
        };

        if dict_data_encoding.is_some() {
            let dict_body: Vec<u8> = (0..total_rows as i64)
                .flat_map(|i| (value_offset + i).to_le_bytes())
                .collect();
            let dict_header = PageHeader {
                type_: PageType::DICTIONARY_PAGE,
                uncompressed_page_size: dict_body.len() as i32,
                compressed_page_size: dict_body.len() as i32,
                crc: None,
                data_page_header: None,
                index_page_header: None,
                dictionary_page_header: Some(DictionaryPageHeader {
                    num_values: total_rows as i32,
                    encoding: Encoding::PLAIN,
                    is_sorted: None,
                }),
                data_page_header_v2: None,
            };
            write_page(&mut out, &dict_header, &dict_body);
        }

        let data_encoding = dict_data_encoding.unwrap_or(Encoding::PLAIN);
        for page in 0..page_count {
            let base = page * page_rows as usize;
            let body: Vec<u8> = if data_encoding == Encoding::RLE_DICTIONARY {
                let indices = base as u32..(base + page_rows as usize) as u32;
                let bit_width = get_bit_width(total_rows.saturating_sub(1) as i16);
                let mut buf = vec![bit_width as u8];
                encode_u32(&mut buf, indices, page_rows as usize, bit_width).unwrap();
                buf
            } else {
                (base..base + page_rows as usize)
                    .flat_map(|i| (value_offset + i as i64).to_le_bytes())
                    .collect()
            };
            let header = PageHeader {
                type_: PageType::DATA_PAGE,
                uncompressed_page_size: body.len() as i32,
                compressed_page_size: body.len() as i32,
                crc: None,
                data_page_header: Some(DataPageHeader {
                    num_values: page_rows,
                    encoding: if page == bad_page {
                        Encoding(99)
                    } else {
                        data_encoding
                    },
                    definition_level_encoding: Encoding::RLE,
                    repetition_level_encoding: Encoding::RLE,
                    statistics: None,
                }),
                index_page_header: None,
                dictionary_page_header: None,
                data_page_header_v2: None,
            };
            write_page(&mut out, &header, &body);
        }
        out
    }

    fn handmade_chunk(page_count: usize, page_rows: i32, bad_page: usize) -> Vec<u8> {
        build_handmade_chunk(page_count, page_rows, bad_page, None)
    }

    fn handmade_dict_chunk(
        page_count: usize,
        page_rows: i32,
        bad_page: usize,
        data_encoding: parquet_format_safe::Encoding,
    ) -> Vec<u8> {
        build_handmade_chunk(page_count, page_rows, bad_page, Some(data_encoding))
    }

    fn decode_handmade_with_count(
        chunk: &[u8],
        total: i64,
        row_lo: usize,
        row_hi: usize,
    ) -> crate::parquet::error::ParquetResult<(usize, Vec<i64>)> {
        let tas = TestAllocatorState::new();
        let mut ctx = DecodeContext::new(chunk.as_ptr(), chunk.len() as u64);
        let mut bufs = ColumnChunkBuffers::new(tas.allocator());
        let decoded = super::decode_column_chunk_with_params(
            &mut ctx,
            &mut bufs,
            chunk,
            parquet2::compression::Compression::Uncompressed,
            reconstruct_descriptor(2, 0, 0, 0, Repetition::Required),
            total,
            QdbMetaCol {
                column_type: ColumnType::new(ColumnTypeTag::Long, 0),
                column_top: 0,
                format: None,
                ascii: None,
                id: None,
            },
            row_lo,
            row_hi,
            "col",
            0,
            true,
            false,
        )?;
        Ok((decoded, read_i64s(&bufs.data_vec)))
    }

    fn decode_handmade(
        chunk: &[u8],
        total: i64,
        row_lo: usize,
        row_hi: usize,
    ) -> crate::parquet::error::ParquetResult<Vec<i64>> {
        decode_handmade_with_count(chunk, total, row_lo, row_hi).map(|(_, values)| values)
    }

    #[test]
    fn row_range_skips_the_pages_before_it_without_reading_their_full_headers() {
        // Page 1 has a header that a full read rejects: a range past it decodes, because the
        // decode reaches its first page through the headers' row counts alone.
        let chunk = handmade_chunk(5, 10, 1);
        assert_eq!(
            decode_handmade(&chunk, 50, 20, 30).unwrap(),
            (20..30).collect::<Vec<i64>>()
        );
        assert_eq!(
            decode_handmade(&chunk, 50, 45, 50).unwrap(),
            (45..50).collect::<Vec<i64>>()
        );
        assert!(decode_handmade(&chunk, 50, 10, 20).is_err());
        assert!(decode_handmade(&chunk, 50, 5, 15).is_err());
    }

    #[test]
    fn row_range_skips_pages_after_dictionary_page_without_reading_their_full_headers() {
        use parquet_format_safe::Encoding;

        // `skip_data_pages` before the loop stops at the dictionary page; only the skip right
        // after it bypasses page 1's corrupt header.
        for encoding in [Encoding::PLAIN, Encoding::RLE_DICTIONARY] {
            let chunk = handmade_dict_chunk(5, 10, 1, encoding);
            assert_eq!(
                decode_handmade(&chunk, 50, 20, 30).unwrap(),
                (1020..1030).collect::<Vec<i64>>(),
                "{encoding:?}"
            );
            assert_eq!(
                decode_handmade(&chunk, 50, 45, 50).unwrap(),
                (1045..1050).collect::<Vec<i64>>(),
                "{encoding:?}"
            );
            assert!(decode_handmade(&chunk, 50, 10, 20).is_err(), "{encoding:?}");
            assert!(decode_handmade(&chunk, 50, 5, 15).is_err(), "{encoding:?}");
        }
    }

    fn decode_handmade_filtered_with_count<const FILL_NULLS: bool>(
        chunk: &[u8],
        total: i64,
        row_lo: usize,
        row_hi: usize,
        rows_filter: &[i64],
    ) -> crate::parquet::error::ParquetResult<(usize, Vec<i64>)> {
        let tas = TestAllocatorState::new();
        let mut ctx = DecodeContext::new(chunk.as_ptr(), chunk.len() as u64);
        let mut bufs = ColumnChunkBuffers::new(tas.allocator());
        let decoded = super::decode_column_chunk_filtered_with_params::<FILL_NULLS>(
            &mut ctx,
            &mut bufs,
            chunk,
            parquet2::compression::Compression::Uncompressed,
            reconstruct_descriptor(2, 0, 0, 0, Repetition::Required),
            total,
            QdbMetaCol {
                column_type: ColumnType::new(ColumnTypeTag::Long, 0),
                column_top: 0,
                format: None,
                ascii: None,
                id: None,
            },
            row_lo,
            row_hi,
            rows_filter,
            "col",
            0,
            false,
            false,
        )?;
        Ok((decoded, read_i64s(&bufs.data_vec)))
    }

    fn expected_null_filled(len: usize, entries: &[(usize, i64)]) -> Vec<i64> {
        let mut out = vec![i64::MIN; len];
        for &(idx, val) in entries {
            out[idx] = val;
        }
        out
    }

    #[test]
    fn filtered_row_range_skips_the_pages_before_it_without_reading_their_full_headers() {
        let chunk = handmade_chunk(5, 10, 1);
        assert_eq!(
            decode_handmade_filtered_with_count::<false>(&chunk, 50, 20, 40, &[1, 5, 12, 19])
                .unwrap(),
            (4, vec![21, 25, 32, 39])
        );
        assert!(
            decode_handmade_filtered_with_count::<false>(&chunk, 50, 10, 30, &[1, 15]).is_err()
        );
    }

    #[test]
    fn filtered_row_range_skips_pages_after_dictionary_page_without_reading_their_full_headers() {
        use parquet_format_safe::Encoding;

        for encoding in [Encoding::PLAIN, Encoding::RLE_DICTIONARY] {
            let chunk = handmade_dict_chunk(5, 10, 1, encoding);
            assert_eq!(
                decode_handmade_filtered_with_count::<false>(&chunk, 50, 20, 40, &[1, 5, 12, 19])
                    .unwrap(),
                (4, vec![1021, 1025, 1032, 1039]),
                "{encoding:?}"
            );
            assert_eq!(
                decode_handmade_filtered_with_count::<true>(&chunk, 50, 25, 45, &[0, 5, 19])
                    .unwrap(),
                (
                    20,
                    expected_null_filled(20, &[(0, 1025), (5, 1030), (19, 1044)]),
                ),
                "{encoding:?}"
            );
            assert!(
                decode_handmade_filtered_with_count::<false>(&chunk, 50, 10, 30, &[1, 15]).is_err(),
                "{encoding:?}"
            );
            assert!(
                decode_handmade_filtered_with_count::<true>(&chunk, 50, 10, 30, &[1, 15]).is_err(),
                "{encoding:?}"
            );
        }
    }

    #[test]
    fn row_range_stops_at_its_last_page() {
        // Page 3 has a header that a full read rejects: a range that ends before it decodes.
        let chunk = handmade_chunk(5, 10, 3);
        assert_eq!(
            decode_handmade(&chunk, 50, 0, 30).unwrap(),
            (0..30).collect::<Vec<i64>>()
        );
        assert_eq!(
            decode_handmade(&chunk, 50, 12, 18).unwrap(),
            (12..18).collect::<Vec<i64>>()
        );
        assert!(decode_handmade(&chunk, 50, 25, 31).is_err());
    }

    #[test]
    fn filtered_row_range_stops_at_row_hi() {
        // Page 3 (rows 30..40) has a corrupt header: both filtered modes stop at row_hi <= 30
        // without calling page_reader.next() on page 3.
        let chunk = handmade_chunk(5, 10, 3);

        assert_eq!(
            decode_handmade_filtered_with_count::<true>(&chunk, 50, 0, 30, &[1, 15, 29]).unwrap(),
            (30, expected_null_filled(30, &[(1, 1), (15, 15), (29, 29)]))
        );
        assert_eq!(
            decode_handmade_filtered_with_count::<true>(&chunk, 50, 12, 28, &[0, 5]).unwrap(),
            (16, expected_null_filled(16, &[(0, 12), (5, 17)]))
        );
        assert!(decode_handmade_filtered_with_count::<true>(&chunk, 50, 25, 31, &[0]).is_err());

        assert_eq!(
            decode_handmade_filtered_with_count::<false>(&chunk, 50, 0, 30, &[1, 15, 29]).unwrap(),
            (3, vec![1, 15, 29])
        );
        // Filter entry past row_hi leaves filter_idx < filter_count, so the page_row_start >=
        // row_hi break alone prevents reading corrupt page 3.
        assert_eq!(
            decode_handmade_filtered_with_count::<false>(&chunk, 50, 0, 30, &[1, 15, 29, 35])
                .unwrap(),
            (3, vec![1, 15, 29])
        );
        assert_eq!(
            decode_handmade_filtered_with_count::<false>(&chunk, 50, 12, 28, &[0, 15]).unwrap(),
            (2, vec![12, 27])
        );
        assert!(decode_handmade_filtered_with_count::<false>(&chunk, 50, 25, 35, &[0, 6]).is_err());
    }

    #[test]
    fn filtered_skip_stops_after_last_matched_row() {
        // Page 2 (rows 20..30) has a corrupt header still inside [row_lo, row_hi):
        // FILL_NULLS = false stops right after page 1 once it decodes all matched rows.
        let chunk = handmade_chunk(5, 10, 2);

        assert_eq!(
            decode_handmade_filtered_with_count::<false>(&chunk, 50, 0, 50, &[2, 15]).unwrap(),
            (2, vec![2, 15])
        );
        assert_eq!(
            decode_handmade_filtered_with_count::<false>(&chunk, 50, 10, 50, &[0, 9]).unwrap(),
            (2, vec![10, 19])
        );
        // FILL_NULLS = true still needs pages up to row_hi = 50, so it hits corrupt page 2.
        assert!(decode_handmade_filtered_with_count::<true>(&chunk, 50, 0, 50, &[2, 15]).is_err());
        assert!(
            decode_handmade_filtered_with_count::<false>(&chunk, 50, 0, 50, &[2, 15, 25]).is_err()
        );
    }

    #[test]
    fn empty_range_and_empty_filter_do_not_read_corrupt_pages() {
        let corrupt_header = handmade_chunk(3, 10, 0);
        let garbage = [0xFFu8; 16];

        for chunk in [&corrupt_header[..], &garbage[..]] {
            for (lo, hi) in [(0, 0), (10, 10), (15, 10)] {
                assert_eq!(
                    decode_handmade_with_count(chunk, 30, lo, hi).unwrap(),
                    (0, vec![])
                );
                assert_eq!(
                    decode_handmade_filtered_with_count::<true>(chunk, 30, lo, hi, &[]).unwrap(),
                    (0, vec![])
                );
                assert_eq!(
                    decode_handmade_filtered_with_count::<true>(chunk, 30, lo, hi, &[0]).unwrap(),
                    (0, vec![])
                );
                assert_eq!(
                    decode_handmade_filtered_with_count::<false>(chunk, 30, lo, hi, &[0]).unwrap(),
                    (0, vec![])
                );
            }
            assert_eq!(
                decode_handmade_filtered_with_count::<false>(chunk, 30, 10, 30, &[]).unwrap(),
                (0, vec![])
            );
        }

        // Empty range honors reset_bufs: false preserves prior data, true clears it.
        let valid = handmade_chunk(2, 5, usize::MAX);
        let tas = TestAllocatorState::new();
        let mut ctx = DecodeContext::new(valid.as_ptr(), valid.len() as u64);
        let mut bufs = ColumnChunkBuffers::new(tas.allocator());
        let col_info = QdbMetaCol {
            column_type: ColumnType::new(ColumnTypeTag::Long, 0),
            column_top: 0,
            format: None,
            ascii: None,
            id: None,
        };
        let mut decode = |bufs: &mut ColumnChunkBuffers, chunk: &[u8], lo, hi, reset_bufs| {
            super::decode_column_chunk_with_params(
                &mut ctx,
                bufs,
                chunk,
                parquet2::compression::Compression::Uncompressed,
                reconstruct_descriptor(2, 0, 0, 0, Repetition::Required),
                10,
                col_info,
                lo,
                hi,
                "col",
                0,
                reset_bufs,
                false,
            )
            .unwrap()
        };

        assert_eq!(decode(&mut bufs, &valid, 0, 3, true), 3);
        assert_eq!(read_i64s(&bufs.data_vec), vec![0, 1, 2]);

        assert_eq!(decode(&mut bufs, &garbage, 5, 5, false), 0);
        assert_eq!(read_i64s(&bufs.data_vec), vec![0, 1, 2]);
        assert_eq!(bufs.data_size, 3 * 8);

        assert_eq!(decode(&mut bufs, &garbage, 5, 5, true), 0);
        assert!(bufs.data_vec.is_empty());
        assert_eq!(bufs.data_size, 0);
    }

    #[test]
    fn partial_range_returns_decoded_row_count() {
        let chunk = handmade_chunk(5, 10, usize::MAX);

        for (lo, hi, expected) in [
            (0, 50, 0..50),
            (0, 1, 0..1),
            (12, 18, 12..18),
            (12, 35, 12..35),
            (35, 100, 35..50),
            (60, 70, 0..0),
        ] {
            assert_eq!(
                decode_handmade_with_count(&chunk, 50, lo, hi).unwrap(),
                (expected.len(), expected.map(|v| v as i64).collect())
            );
        }

        assert_eq!(
            decode_handmade_filtered_with_count::<true>(&chunk, 50, 35, 100, &[0, 5]).unwrap(),
            (15, expected_null_filled(15, &[(0, 35), (5, 40)]))
        );
        assert_eq!(
            decode_handmade_filtered_with_count::<false>(&chunk, 50, 35, 100, &[0, 5, 20]).unwrap(),
            (2, vec![35, 40])
        );
        // Filter partitioning clamps to mid-page row_hi even when the page holds the extra row.
        assert_eq!(
            decode_handmade_filtered_with_count::<false>(&chunk, 50, 35, 45, &[0, 5, 12]).unwrap(),
            (2, vec![35, 40])
        );
        assert_eq!(
            decode_handmade_filtered_with_count::<true>(&chunk, 50, 35, 45, &[0, 5, 12]).unwrap(),
            (10, expected_null_filled(10, &[(0, 35), (5, 40)]))
        );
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

    fn write_compressed_varchar_chunk(
        row_count: usize,
        page_rows: usize,
        is_dictionary: bool,
    ) -> Vec<u8> {
        use parquet::basic::Compression as P1Compression;
        use parquet::data_type::{ByteArray, ByteArrayType};

        let values: Vec<ByteArray> = (0..row_count)
            .map(|i| ByteArray::from(format!("varchar_value_{}", i % 4).as_str()))
            .collect();
        let field = Type::primitive_type_builder("s", parquet::basic::Type::BYTE_ARRAY)
            .with_repetition(P1Repetition::REQUIRED)
            .build()
            .unwrap();
        let schema = Arc::new(
            Type::group_type_builder("schema")
                .with_fields(vec![Arc::new(field)])
                .build()
                .unwrap(),
        );
        let props = Arc::new(
            WriterProperties::builder()
                .set_writer_version(WriterVersion::PARQUET_1_0)
                .set_compression(P1Compression::SNAPPY)
                .set_dictionary_enabled(is_dictionary)
                .set_data_page_row_count_limit(page_rows)
                .set_write_batch_size(page_rows)
                .build(),
        );
        let mut cursor = Cursor::new(Vec::new());
        let mut writer = SerializedFileWriter::new(&mut cursor, schema, props).unwrap();
        let mut rg = writer.next_row_group().unwrap();
        let mut col = rg.next_column().unwrap().unwrap();
        for batch in values.chunks(page_rows) {
            col.typed::<ByteArrayType>()
                .write_batch(batch, None, None)
                .unwrap();
        }
        col.close().unwrap();
        rg.close().unwrap();
        writer.close().unwrap();

        let buf = cursor.into_inner();
        let meta = read_metadata_with_size(&mut Cursor::new(&*buf), buf.len() as u64).unwrap();
        let (start, len) = meta.row_groups[0].columns()[0].byte_range();
        buf[start as usize..(start + len) as usize].to_vec()
    }

    fn assert_varchar_slice_rows(aux: &[u8], expected_rows: &[usize]) {
        for (out_idx, &row) in expected_rows.iter().enumerate() {
            let base = out_idx * 16;
            let header = u32::from_le_bytes(aux[base..base + 4].try_into().unwrap());
            assert_eq!(header & 0x4, 0, "expected non-null varchar slice");
            let len = (header >> 4) as usize;
            let ptr = u64::from_le_bytes(aux[base + 8..base + 16].try_into().unwrap()) as *const u8;
            // Safety: `ptr` points into `bufs.page_buffers` or `bufs.data_vec`, which are live.
            let actual = unsafe { std::slice::from_raw_parts(ptr, len) };
            assert_eq!(actual, format!("varchar_value_{}", row % 4).as_bytes());
        }
    }

    #[test]
    fn varchar_slice_reuses_page_bufs_scratch() {
        const ROWS: usize = 24;
        let all_rows: Vec<usize> = (0..ROWS).collect();
        let col_info = QdbMetaCol {
            column_type: ColumnType::new(ColumnTypeTag::VarcharSlice, 0),
            column_top: 0,
            format: None,
            ascii: Some(true),
            id: None,
        };
        let desc = reconstruct_descriptor(6, 0, 0, 0, Repetition::Required);
        let tas = TestAllocatorState::new();
        let mut bufs = ColumnChunkBuffers::new(tas.allocator());
        let alloc = |v: &Vec<Vec<u8>>| (v.as_ptr(), v.capacity());
        let decode = |ctx: &mut DecodeContext, bufs: &mut ColumnChunkBuffers, chunk: &[u8]| {
            super::decode_column_chunk_with_params(
                ctx,
                bufs,
                chunk,
                super::Compression::Snappy,
                desc.clone(),
                ROWS as i64,
                col_info,
                0,
                ROWS,
                "s",
                0,
                true,
                false,
            )
            .unwrap()
        };
        let decode_filtered = |ctx: &mut DecodeContext,
                               bufs: &mut ColumnChunkBuffers,
                               chunk: &[u8],
                               filter: &[i64]| {
            super::decode_column_chunk_filtered_with_params::<false>(
                ctx,
                bufs,
                chunk,
                super::Compression::Snappy,
                desc.clone(),
                ROWS as i64,
                col_info,
                0,
                ROWS,
                filter,
                "s",
                0,
                false,
                false,
            )
            .unwrap()
        };

        let plain = write_compressed_varchar_chunk(ROWS, 8, false);
        let mut ctx = DecodeContext::new(plain.as_ptr(), plain.len() as u64);
        assert_eq!(ctx.varchar_slice_page_bufs_scratch.capacity(), 0);
        assert_eq!(decode(&mut ctx, &mut bufs, &plain), ROWS);
        assert!(ctx.varchar_slice_page_bufs_scratch.is_empty());
        let page_alloc = alloc(&ctx.varchar_slice_page_bufs_scratch);
        assert!(page_alloc.1 > 0);
        assert!(bufs.page_buffers.len() >= 3);
        assert_varchar_slice_rows(&bufs.aux_vec, &all_rows);

        ctx.varchar_slice_page_bufs_scratch
            .push(b"stale_p".to_vec());
        ctx.varchar_slice_dict_bufs_scratch
            .push(b"stale_d".to_vec());
        assert_eq!(decode(&mut ctx, &mut bufs, &plain), ROWS);
        assert!(ctx.varchar_slice_page_bufs_scratch.is_empty());
        assert!(ctx.varchar_slice_dict_bufs_scratch.is_empty());
        assert_eq!(alloc(&ctx.varchar_slice_page_bufs_scratch), page_alloc);
        assert!(bufs
            .page_buffers
            .iter()
            .all(|b| b.as_slice() != b"stale_p" && b.as_slice() != b"stale_d"));

        let mut fctx = DecodeContext::new(plain.as_ptr(), plain.len() as u64);
        assert_eq!(fctx.varchar_slice_page_bufs_scratch.capacity(), 0);
        let filter = [0i64, 9, 17, 23];
        assert_eq!(
            decode_filtered(&mut fctx, &mut bufs, &plain, &filter),
            filter.len()
        );
        assert!(fctx.varchar_slice_page_bufs_scratch.is_empty());
        let filt_alloc = alloc(&fctx.varchar_slice_page_bufs_scratch);
        assert!(filt_alloc.1 > 0);
        assert_varchar_slice_rows(&bufs.aux_vec, &[0, 9, 17, 23]);

        fctx.varchar_slice_page_bufs_scratch
            .push(b"stale_f".to_vec());
        assert_eq!(
            decode_filtered(&mut fctx, &mut bufs, &plain, &filter),
            filter.len()
        );
        assert!(fctx.varchar_slice_page_bufs_scratch.is_empty());
        assert_eq!(alloc(&fctx.varchar_slice_page_bufs_scratch), filt_alloc);
        assert!(bufs.page_buffers.iter().all(|b| b.as_slice() != b"stale_f"));

        // Dictionary pages drain `dict_bufs_scratch` directly without allocating `page_bufs_scratch`.
        let dict = write_compressed_varchar_chunk(ROWS, 8, true);
        let mut dctx = DecodeContext::new(dict.as_ptr(), dict.len() as u64);
        assert_eq!(decode(&mut dctx, &mut bufs, &dict), ROWS);
        assert!(dctx.varchar_slice_dict_bufs_scratch.is_empty());
        let dict_alloc = alloc(&dctx.varchar_slice_dict_bufs_scratch);
        assert!(dict_alloc.1 > 0);
        assert_eq!(dctx.varchar_slice_page_bufs_scratch.capacity(), 0);
        assert_eq!(bufs.page_buffers.len(), 1);
        assert_varchar_slice_rows(&bufs.aux_vec, &all_rows);

        assert_eq!(decode(&mut dctx, &mut bufs, &dict), ROWS);
        assert!(dctx.varchar_slice_dict_bufs_scratch.is_empty());
        assert_eq!(alloc(&dctx.varchar_slice_dict_bufs_scratch), dict_alloc);
        assert_eq!(dctx.varchar_slice_page_bufs_scratch.capacity(), 0);
    }
}
