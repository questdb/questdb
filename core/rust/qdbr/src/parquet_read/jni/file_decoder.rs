use std::io::Cursor;
use std::slice;

use crate::allocator::QdbAllocator;
use crate::parquet::error::{fmt_err, ParquetResult};
use crate::parquet_read::column_chunk::FileExtents;
use crate::parquet_read::decode_progress::WantedRows;
use crate::parquet_read::jni::{validate_jni_column_types, DecodeMode};
use crate::parquet_read::meta::{ColumnStatsRequest, ColumnStatsResult, MAX_FOOTER_BYTES};
use crate::parquet_read::page_index::FilePageIndex;
use crate::parquet_read::row_groups::{
    file_source_of, prefetch_mmap_rg_range, FileSource, ParquetColumnIndex,
};
use crate::parquet_read::{
    ColumnFilterPacked, ColumnMeta, DecodeContext, ParquetDecoder, RowGroupBuffers,
};
use jni::objects::JClass;
use jni::JNIEnv;
use qdb_core::col_type::ColumnType;
use std::mem::{offset_of, size_of};

#[no_mangle]
#[allow(clippy::not_unsafe_ptr_arg_deref)]
pub extern "system" fn Java_io_questdb_griffin_engine_table_parquet_ParquetFileDecoder_create(
    mut env: JNIEnv,
    _class: JClass,
    allocator: *const QdbAllocator,
    file_ptr: *const u8, // mmapped file's address
    file_size: u64,      // mmapped file's size
) -> *mut ParquetDecoder {
    let env = &mut env;
    if allocator.is_null() {
        let err = fmt_err!(InvalidLayout, "allocator pointer is null");
        return err.into_cairo_exception().throw(env);
    }
    if file_ptr.is_null() {
        let err = fmt_err!(InvalidLayout, "file pointer is null");
        return err.into_cairo_exception().throw(env);
    }
    let file_size_usize = match usize::try_from(file_size) {
        Ok(v) => v,
        Err(_) => {
            let err = fmt_err!(
                InvalidLayout,
                "file size {} exceeds addressable range",
                file_size
            );
            return err.into_cairo_exception().throw(env);
        }
    };
    let buf = unsafe { slice::from_raw_parts(file_ptr, file_size_usize) };
    let mut reader: Cursor<&[u8]> = Cursor::new(buf);
    let allocator = unsafe { &*allocator }.clone();
    match ParquetDecoder::read(allocator, &mut reader, file_size) {
        Ok(decoder) => Box::into_raw(Box::new(decoder)),
        Err(mut err) => {
            err.add_context(format!(
                "could not read parquet file with read size {file_size}"
            ));
            err.add_context("error in PartitionDecoder.create");
            err.into_cairo_exception().throw(env)
        }
    }
}

#[no_mangle]
#[allow(clippy::not_unsafe_ptr_arg_deref)]
pub extern "system" fn Java_io_questdb_griffin_engine_table_parquet_ParquetFileDecoder_createFromFooter(
    mut env: JNIEnv,
    _class: JClass,
    allocator: *const QdbAllocator,
    footer_ptr: *const u8,
    footer_len: u64,
) -> *mut ParquetDecoder {
    let env = &mut env;
    if allocator.is_null() {
        let err = fmt_err!(InvalidLayout, "allocator pointer is null");
        return err.into_cairo_exception().throw(env);
    }
    if footer_ptr.is_null() {
        let err = fmt_err!(InvalidLayout, "footer pointer is null");
        return err.into_cairo_exception().throw(env);
    }
    if footer_len == 0 || footer_len > MAX_FOOTER_BYTES as u64 {
        let err = fmt_err!(
            InvalidLayout,
            "invalid parquet footer size {} (must be in 1..={})",
            footer_len,
            MAX_FOOTER_BYTES
        );
        return err.into_cairo_exception().throw(env);
    }
    let footer_len_usize = footer_len as usize;
    let footer = unsafe { slice::from_raw_parts(footer_ptr, footer_len_usize) };
    let allocator = unsafe { &*allocator }.clone();
    match ParquetDecoder::read_from_footer(allocator, footer) {
        Ok(decoder) => Box::into_raw(Box::new(decoder)),
        Err(mut err) => {
            err.add_context(format!(
                "could not parse parquet footer of size {footer_len}"
            ));
            err.add_context("error in ParquetFileDecoder.createFromFooter");
            err.into_cairo_exception().throw(env)
        }
    }
}

#[no_mangle]
#[allow(clippy::not_unsafe_ptr_arg_deref, clippy::too_many_arguments)]
pub extern "system" fn Java_io_questdb_griffin_engine_table_parquet_ParquetFileDecoder_listMissing(
    mut env: JNIEnv,
    _class: JClass,
    decoder: *const ParquetDecoder,
    ctx: *mut DecodeContext,
    allocator: *const QdbAllocator,
    columns: *const (ParquetColumnIndex, ColumnType),
    column_count: u32,
    row_group_index: u32,
    row_group_lo: u32,
    row_group_hi: u32,
    rows: *const i64,
    row_count: usize,
) {
    let res = (|| -> ParquetResult<()> {
        let decoder = unsafe { decoder.as_ref() }
            .ok_or_else(|| fmt_err!(InvalidLayout, "decoder pointer is null"))?;
        let ctx = unsafe { ctx.as_mut() }
            .ok_or_else(|| fmt_err!(InvalidLayout, "decode context pointer is null"))?;
        let allocator = unsafe { allocator.as_ref() }
            .ok_or_else(|| fmt_err!(InvalidType, "allocator pointer is null"))?;
        if columns.is_null() && column_count > 0 {
            return Err(fmt_err!(InvalidLayout, "columns pointer is null"));
        }
        if rows.is_null() && row_count > 0 {
            return Err(fmt_err!(InvalidLayout, "filtered rows pointer is null"));
        }
        let FileSource::Extents(extents) = file_source_of(ctx)? else {
            return Err(fmt_err!(InvalidType, "a mapped file misses nothing"));
        };
        let columns = if column_count == 0 {
            &[]
        } else {
            // SAFETY: Java passes `column_count` pairs.
            unsafe { slice::from_raw_parts(columns, column_count as usize) }
        };
        validate_jni_column_types(columns)?;
        let first = row_group_lo as usize;
        let wanted = if rows.is_null() {
            WantedRows::Range(first..row_group_hi as usize)
        } else {
            // SAFETY: Java passes `row_count` rows.
            let offsets = unsafe { slice::from_raw_parts(rows, row_count) };
            WantedRows::List { first, offsets }
        };
        decoder.list_missing(ctx, allocator, extents, columns, row_group_index, &wanted)
    })();
    if let Err(mut err) = res {
        err.add_context("error in ParquetFileDecoder.listMissing");
        err.into_cairo_exception().throw(&mut env)
    }
}

#[no_mangle]
#[allow(clippy::not_unsafe_ptr_arg_deref)]
pub extern "system" fn Java_io_questdb_griffin_engine_table_parquet_ParquetFileDecoder_chunkOffset(
    mut env: JNIEnv,
    _class: JClass,
    decoder: *const ParquetDecoder,
    row_group_index: u32,
    column_index: u32,
) -> i64 {
    let res = (|| -> ParquetResult<i64> {
        let decoder = unsafe { decoder.as_ref() }
            .ok_or_else(|| fmt_err!(InvalidLayout, "decoder pointer is null"))?;
        let (offset, _) = decoder.chunk_byte_range(row_group_index, column_index)?;
        i64::try_from(offset)
            .map_err(|_| fmt_err!(InvalidLayout, "chunk offset {} exceeds i64", offset))
    })();
    match res {
        Ok(offset) => offset,
        Err(mut err) => {
            err.add_context("error in ParquetFileDecoder.chunkOffset");
            err.into_cairo_exception().throw(&mut env)
        }
    }
}

#[no_mangle]
#[allow(clippy::not_unsafe_ptr_arg_deref)]
pub extern "system" fn Java_io_questdb_griffin_engine_table_parquet_ParquetFileDecoder_chunkSize(
    mut env: JNIEnv,
    _class: JClass,
    decoder: *const ParquetDecoder,
    row_group_index: u32,
    column_index: u32,
) -> i64 {
    let res = (|| -> ParquetResult<i64> {
        let decoder = unsafe { decoder.as_ref() }
            .ok_or_else(|| fmt_err!(InvalidLayout, "decoder pointer is null"))?;
        let (_, size) = decoder.chunk_byte_range(row_group_index, column_index)?;
        i64::try_from(size).map_err(|_| fmt_err!(InvalidLayout, "chunk size {} exceeds i64", size))
    })();
    match res {
        Ok(size) => size,
        Err(mut err) => {
            err.add_context("error in ParquetFileDecoder.chunkSize");
            err.into_cairo_exception().throw(&mut env)
        }
    }
}

#[no_mangle]
#[allow(clippy::not_unsafe_ptr_arg_deref)]
pub extern "system" fn Java_io_questdb_griffin_engine_table_parquet_ParquetFileDecoder_dictionaryPageSize(
    mut env: JNIEnv,
    _class: JClass,
    decoder: *const ParquetDecoder,
    row_group_index: u32,
    column_index: u32,
) -> i64 {
    let res = (|| -> ParquetResult<i64> {
        let decoder = unsafe { decoder.as_ref() }
            .ok_or_else(|| fmt_err!(InvalidLayout, "decoder pointer is null"))?;
        let size = decoder.dictionary_page_size(row_group_index, column_index)?;
        i64::try_from(size)
            .map_err(|_| fmt_err!(InvalidLayout, "dictionary page size {} exceeds i64", size))
    })();
    match res {
        Ok(size) => size,
        Err(mut err) => {
            err.add_context("error in ParquetFileDecoder.dictionaryPageSize");
            err.into_cairo_exception().throw(&mut env)
        }
    }
}

#[no_mangle]
#[allow(clippy::not_unsafe_ptr_arg_deref)]
pub extern "system" fn Java_io_questdb_griffin_engine_table_parquet_ParquetFileDecoder_destroy(
    _env: JNIEnv,
    _class: JClass,
    decoder: *mut ParquetDecoder,
) {
    if decoder.is_null() {
        return;
    }

    drop(unsafe { Box::from_raw(decoder) });
}

#[no_mangle]
pub extern "system" fn Java_io_questdb_griffin_engine_table_parquet_ParquetFileDecoder_createDecodeContext(
    _env: JNIEnv,
    _class: JClass,
    file_ptr: *const u8,
    file_size: u64,
) -> *mut DecodeContext {
    Box::into_raw(Box::new(DecodeContext::new(file_ptr, file_size)))
}

#[no_mangle]
#[allow(clippy::not_unsafe_ptr_arg_deref)]
pub extern "system" fn Java_io_questdb_griffin_engine_table_parquet_ParquetFileDecoder_rebindDecodeContext(
    _env: JNIEnv,
    _class: JClass,
    ctx: *mut DecodeContext,
    file_ptr: *const u8,
    file_size: u64,
    extents: *const FileExtents,
    page_index: *const FilePageIndex,
    prefetch_lookahead_rgs: i32,
) {
    if let Some(ctx) = unsafe { ctx.as_mut() } {
        let mapped = if prefetch_lookahead_rgs < 0 {
            DecodeContext::PREFETCH_SUPPRESSED
        } else {
            prefetch_lookahead_rgs.min(DecodeContext::MAX_PREFETCH_LOOKAHEAD_RGS as i32) as u8
        };
        ctx.rebind(file_ptr, file_size, extents, page_index, mapped);
    }
}

#[no_mangle]
#[allow(clippy::not_unsafe_ptr_arg_deref)]
pub extern "system" fn Java_io_questdb_griffin_engine_table_parquet_ParquetFileDecoder_destroyDecodeContext(
    _env: JNIEnv,
    _class: JClass,
    ctx: *mut DecodeContext,
) {
    if !ctx.is_null() {
        drop(unsafe { Box::from_raw(ctx) });
    }
}

#[allow(clippy::too_many_arguments)]
fn decode_row_group_impl<const MODE: u8>(
    env: &mut JNIEnv,
    decoder: *const ParquetDecoder,
    ctx: *mut DecodeContext,
    row_group_bufs: *mut RowGroupBuffers,
    column_offset: usize,
    columns: *const (ParquetColumnIndex, ColumnType),
    column_count: u32,
    row_group_index: u32,
    row_group_lo: u32,
    row_group_hi: u32,
    filtered_rows_ptr: *const i64,
    filtered_rows_count: usize,
) -> u32 {
    let res = (|| -> ParquetResult<usize> {
        if decoder.is_null() {
            return Err(fmt_err!(InvalidLayout, "decoder pointer is null"));
        }
        if ctx.is_null() {
            return Err(fmt_err!(InvalidLayout, "decode context pointer is null"));
        }
        if row_group_bufs.is_null() {
            return Err(fmt_err!(InvalidLayout, "row group buffers pointer is null"));
        }
        if columns.is_null() {
            return Err(fmt_err!(InvalidLayout, "columns pointer is null"));
        }
        match MODE {
            x if x == DecodeMode::NoFilter as u8 => {}
            _ => {
                if filtered_rows_ptr.is_null() && filtered_rows_count > 0 {
                    return Err(fmt_err!(InvalidLayout, "filtered rows pointer is null"));
                }
                let row_group_span = row_group_hi.saturating_sub(row_group_lo) as usize;
                if filtered_rows_count > row_group_span {
                    return Err(fmt_err!(
                        InvalidLayout,
                        "filtered rows count {} exceeds row group span {}",
                        filtered_rows_count,
                        row_group_span
                    ));
                }
            }
        }

        let decoder = unsafe { &*decoder };
        let ctx = unsafe { &mut *ctx };
        let row_group_bufs = unsafe { &mut *row_group_bufs };
        let columns = unsafe { slice::from_raw_parts(columns, column_count as usize) };
        let filtered_rows = if filtered_rows_ptr.is_null() {
            &[]
        } else {
            unsafe { slice::from_raw_parts(filtered_rows_ptr, filtered_rows_count) }
        };

        validate_jni_column_types(columns).and_then(|()| match MODE {
            x if x == DecodeMode::NoFilter as u8 => decoder.decode_row_group(
                ctx,
                row_group_bufs,
                columns,
                row_group_index,
                row_group_lo,
                row_group_hi,
            ),
            x if x == DecodeMode::FilterSkip as u8 => decoder.decode_row_group_filtered::<false>(
                ctx,
                row_group_bufs,
                column_offset,
                columns,
                row_group_index,
                row_group_lo,
                row_group_hi,
                filtered_rows,
            ),
            _ => decoder.decode_row_group_filtered::<true>(
                ctx,
                row_group_bufs,
                column_offset,
                columns,
                row_group_index,
                row_group_lo,
                row_group_hi,
                filtered_rows,
            ),
        })
    })();

    match res {
        Ok(row_count) => row_count as u32,
        Err(mut err) => {
            let (context_msg, method_name) = match MODE {
                x if x == DecodeMode::NoFilter as u8 => (
                    format!("could not decode row group {row_group_index}"),
                    "error in PartitionDecoder.decodeRowGroup",
                ),
                x if x == DecodeMode::FilterSkip as u8 => (
                    format!("could not decode row group {row_group_index} with row filter"),
                    "error in PartitionDecoder.decodeRowGroupWithRowFilter",
                ),
                _ => (
                    format!(
                        "could not decode row group {row_group_index} with row filter (fill nulls)"
                    ),
                    "error in PartitionDecoder.decodeRowGroupWithRowFilterFillNulls",
                ),
            };
            err.add_context(context_msg);
            err.add_context(method_name);
            err.into_cairo_exception().throw(env)
        }
    }
}

#[no_mangle]
pub extern "system" fn Java_io_questdb_griffin_engine_table_parquet_ParquetFileDecoder_canSkipRowGroup0(
    mut env: JNIEnv,
    _class: JClass,
    decoder: *const ParquetDecoder,
    row_group_index: u32,
    file_ptr: *const u8,
    file_size: u64,
    filters: *const ColumnFilterPacked,
    filter_count: u32,
    filter_buf_end: u64,
) -> bool {
    let env = &mut env;
    let res = (|| -> ParquetResult<bool> {
        if decoder.is_null() {
            return Err(fmt_err!(InvalidLayout, "decoder pointer is null"));
        }
        if filters.is_null() && filter_count > 0 {
            return Err(fmt_err!(InvalidLayout, "filters pointer is null"));
        }
        let decoder = unsafe { &*decoder };
        let filters = if filter_count == 0 {
            &[]
        } else {
            unsafe { slice::from_raw_parts(filters, filter_count as usize) }
        };
        let file_data = if file_ptr.is_null() {
            &[]
        } else {
            let file_size = usize::try_from(file_size).map_err(|_| {
                fmt_err!(
                    InvalidLayout,
                    "file size {} exceeds addressable range",
                    file_size
                )
            })?;
            unsafe { slice::from_raw_parts(file_ptr, file_size) }
        };

        decoder.can_skip_row_group(row_group_index, file_data, filters, filter_buf_end)
    })();

    match res {
        Ok(can_skip) => can_skip,
        Err(mut err) => {
            err.add_context(format!(
                "could not check bloom filter for row group {row_group_index}"
            ));
            err.add_context("error in PartitionDecoder.canSkipRowGroup");
            err.into_cairo_exception().throw(env)
        }
    }
}

const QUESTDB_ENCODING_PLAIN: i32 = 1;
const QUESTDB_ENCODING_RLE_DICTIONARY: i32 = 2;
const QUESTDB_ENCODING_DELTA_LENGTH_BYTE_ARRAY: i32 = 3;
const QUESTDB_ENCODING_DELTA_BINARY_PACKED: i32 = 4;
const QUESTDB_ENCODING_BYTE_STREAM_SPLIT: i32 = 5;

// Parquet spec encoding ordinals (from parquet.thrift Encoding enum).
const PARQUET_ENCODING_PLAIN: i32 = 0;
const PARQUET_ENCODING_DELTA_BINARY_PACKED: i32 = 5;
const PARQUET_ENCODING_DELTA_LENGTH_BYTE_ARRAY: i32 = 6;
const PARQUET_ENCODING_RLE_DICTIONARY: i32 = 8;
const PARQUET_ENCODING_BYTE_STREAM_SPLIT: i32 = 9;

fn questdb_encoding_id_to_parquet_encoding(encoding_id: i32) -> ParquetResult<i32> {
    match encoding_id {
        QUESTDB_ENCODING_PLAIN => Ok(PARQUET_ENCODING_PLAIN),
        QUESTDB_ENCODING_RLE_DICTIONARY => Ok(PARQUET_ENCODING_RLE_DICTIONARY),
        QUESTDB_ENCODING_DELTA_LENGTH_BYTE_ARRAY => Ok(PARQUET_ENCODING_DELTA_LENGTH_BYTE_ARRAY),
        QUESTDB_ENCODING_DELTA_BINARY_PACKED => Ok(PARQUET_ENCODING_DELTA_BINARY_PACKED),
        QUESTDB_ENCODING_BYTE_STREAM_SPLIT => Ok(PARQUET_ENCODING_BYTE_STREAM_SPLIT),
        _ => Err(fmt_err!(
            InvalidType,
            "unsupported parquet encoding id {}",
            encoding_id
        )),
    }
}

#[no_mangle]
#[allow(clippy::not_unsafe_ptr_arg_deref)]
pub extern "system" fn Java_io_questdb_griffin_engine_table_parquet_ParquetFileDecoder_rowGroupColumnHasEncoding(
    mut env: JNIEnv,
    _class: JClass,
    decoder: *const ParquetDecoder,
    row_group_index: u32,
    column_index: u32,
    encoding_id: i32,
) -> bool {
    let env = &mut env;
    let res = (|| -> ParquetResult<bool> {
        if decoder.is_null() {
            return Err(fmt_err!(InvalidLayout, "decoder pointer is null"));
        }

        let parquet_encoding = questdb_encoding_id_to_parquet_encoding(encoding_id)?;
        let decoder = unsafe { &*decoder };
        decoder.row_group_column_has_encoding(row_group_index, column_index, parquet_encoding)
    })();

    match res {
        Ok(has_encoding) => has_encoding,
        Err(mut err) => {
            err.add_context(format!(
                "could not read encodings for row group {}, column {}",
                row_group_index, column_index
            ));
            err.add_context("error in PartitionDecoder.rowGroupColumnHasEncoding");
            err.into_cairo_exception().throw(env)
        }
    }
}

#[no_mangle]
pub extern "system" fn Java_io_questdb_griffin_engine_table_parquet_ParquetFileDecoder_decodeRowGroup(
    mut env: JNIEnv,
    _class: JClass,
    decoder: *const ParquetDecoder,
    ctx: *mut DecodeContext,
    row_group_bufs: *mut RowGroupBuffers,
    columns: *const (ParquetColumnIndex, ColumnType),
    column_count: u32,
    row_group_index: u32,
    row_group_lo: u32,
    row_group_hi: u32,
) -> u32 {
    let env = &mut env;
    decode_row_group_impl::<{ DecodeMode::NoFilter as u8 }>(
        env,
        decoder,
        ctx,
        row_group_bufs,
        0,
        columns,
        column_count,
        row_group_index,
        row_group_lo,
        row_group_hi,
        std::ptr::null(),
        0,
    )
}

/// The bytes of the decompressed pages that `decodeRowGroup` of rows `[row_group_lo,
/// row_group_hi)` would hold, through the progress the decode context holds when it has one, see
/// `ParquetDecoder::window_page_bytes`.
#[no_mangle]
pub extern "system" fn Java_io_questdb_griffin_engine_table_parquet_ParquetFileDecoder_windowPageBytes(
    mut env: JNIEnv,
    _class: JClass,
    decoder: *const ParquetDecoder,
    ctx: *mut DecodeContext,
    allocator: *const QdbAllocator,
    columns: *const (ParquetColumnIndex, ColumnType),
    column_count: u32,
    row_group_index: u32,
    row_group_lo: u32,
    row_group_hi: u32,
) -> i64 {
    let res = (|| -> ParquetResult<usize> {
        if decoder.is_null() {
            return Err(fmt_err!(InvalidLayout, "decoder pointer is null"));
        }
        if ctx.is_null() {
            return Err(fmt_err!(InvalidLayout, "decode context pointer is null"));
        }
        let allocator = unsafe { allocator.as_ref() }
            .ok_or_else(|| fmt_err!(InvalidLayout, "allocator pointer is null"))?;
        if columns.is_null() && column_count > 0 {
            return Err(fmt_err!(InvalidLayout, "columns pointer is null"));
        }
        let columns = if columns.is_null() {
            &[]
        } else {
            unsafe { slice::from_raw_parts(columns, column_count as usize) }
        };
        validate_jni_column_types(columns)?;
        unsafe { &*decoder }.window_page_bytes(
            unsafe { &mut *ctx },
            allocator,
            columns,
            row_group_index,
            row_group_lo,
            row_group_hi,
        )
    })();
    match res {
        Ok(bytes) => i64::try_from(bytes).unwrap_or(i64::MAX),
        Err(mut err) => {
            err.add_context(format!(
                "could not measure the pages of row group {row_group_index}"
            ));
            err.add_context("error in ParquetFileDecoder.windowPageBytes");
            err.into_cairo_exception().throw(&mut env)
        }
    }
}

#[no_mangle]
pub extern "system" fn Java_io_questdb_griffin_engine_table_parquet_ParquetFileDecoder_decodeRowGroupWithRowFilter(
    mut env: JNIEnv,
    _class: JClass,
    decoder: *const ParquetDecoder,
    ctx: *mut DecodeContext,
    row_group_bufs: *mut RowGroupBuffers,
    column_offset: u32,
    columns: *const (ParquetColumnIndex, ColumnType),
    column_count: u32,
    row_group_index: u32,
    row_group_lo: u32,
    row_group_hi: u32,
    filtered_rows_ptr: *const i64,
    filtered_rows_size: i64,
) {
    let env = &mut env;
    let filtered_rows_count = if filtered_rows_size < 0 {
        0usize
    } else {
        filtered_rows_size as usize
    };
    decode_row_group_impl::<{ DecodeMode::FilterSkip as u8 }>(
        env,
        decoder,
        ctx,
        row_group_bufs,
        column_offset as usize,
        columns,
        column_count,
        row_group_index,
        row_group_lo,
        row_group_hi,
        filtered_rows_ptr,
        filtered_rows_count,
    );
}

#[no_mangle]
pub extern "system" fn Java_io_questdb_griffin_engine_table_parquet_ParquetFileDecoder_decodeRowGroupWithRowFilterFillNulls(
    mut env: JNIEnv,
    _class: JClass,
    decoder: *const ParquetDecoder,
    ctx: *mut DecodeContext,
    row_group_bufs: *mut RowGroupBuffers,
    column_offset: u32,
    columns: *const (ParquetColumnIndex, ColumnType),
    column_count: u32,
    row_group_index: u32,
    row_group_lo: u32,
    row_group_hi: u32,
    filtered_rows_ptr: *const i64,
    filtered_rows_size: i64,
) {
    let env = &mut env;
    let filtered_rows_count = if filtered_rows_size < 0 {
        0usize
    } else {
        filtered_rows_size as usize
    };
    decode_row_group_impl::<{ DecodeMode::FilterFillNulls as u8 }>(
        env,
        decoder,
        ctx,
        row_group_bufs,
        column_offset as usize,
        columns,
        column_count,
        row_group_index,
        row_group_lo,
        row_group_hi,
        filtered_rows_ptr,
        filtered_rows_count,
    );
}

#[no_mangle]
#[allow(clippy::not_unsafe_ptr_arg_deref)]
pub extern "system" fn Java_io_questdb_griffin_engine_table_parquet_ParquetFileDecoder_aggregateColumnStats0(
    mut env: JNIEnv,
    _class: JClass,
    decoder: *const ParquetDecoder,
    requests_ptr: *const ColumnStatsRequest,
    request_count: u32,
    results_ptr: *mut ColumnStatsResult,
) -> bool {
    let env = &mut env;
    let res = (|| -> ParquetResult<bool> {
        if decoder.is_null() {
            return Err(fmt_err!(InvalidLayout, "decoder pointer is null"));
        }
        if request_count == 0 {
            return Ok(true);
        }
        if requests_ptr.is_null() {
            return Err(fmt_err!(InvalidLayout, "requests pointer is null"));
        }
        if results_ptr.is_null() {
            return Err(fmt_err!(InvalidLayout, "results pointer is null"));
        }
        let count = request_count as usize;
        if !count
            .checked_mul(size_of::<ColumnStatsResult>())
            .is_some_and(|n| n <= isize::MAX as usize)
        {
            return Err(fmt_err!(
                InvalidLayout,
                "column stats request count {} exceeds addressable range",
                request_count
            ));
        }
        let decoder = unsafe { &*decoder };
        let requests = unsafe { slice::from_raw_parts(requests_ptr, count) };
        let results = unsafe { slice::from_raw_parts_mut(results_ptr, count) };
        decoder.aggregate_column_stats(requests, results)
    })();

    match res {
        Ok(ok) => ok,
        Err(mut err) => {
            err.add_context("error in ParquetFileDecoder.aggregateColumnStats");
            err.into_cairo_exception().throw(env)
        }
    }
}

#[no_mangle]
#[allow(clippy::not_unsafe_ptr_arg_deref)]
pub extern "system" fn Java_io_questdb_griffin_engine_table_parquet_ParquetFileDecoder_areRowGroupsInTimestampOrder(
    mut env: JNIEnv,
    _class: JClass,
    decoder: *const ParquetDecoder,
    timestamp_column_index: u32,
) -> bool {
    let env = &mut env;
    let res = (|| -> ParquetResult<bool> {
        if decoder.is_null() {
            return Err(fmt_err!(InvalidLayout, "decoder pointer is null"));
        }
        let decoder = unsafe { &*decoder };
        decoder.are_row_groups_in_timestamp_order(timestamp_column_index)
    })();

    match res {
        Ok(is_ordered) => is_ordered,
        Err(mut err) => {
            err.add_context("error in PartitionDecoder.areRowGroupsInTimestampOrder");
            err.into_cairo_exception().throw(env)
        }
    }
}

#[no_mangle]
#[allow(clippy::not_unsafe_ptr_arg_deref)]
pub extern "system" fn Java_io_questdb_griffin_engine_table_parquet_ParquetFileDecoder_rowGroupMinTimestamp(
    mut env: JNIEnv,
    _class: JClass,
    decoder: *const ParquetDecoder,
    file_ptr: *const u8,
    file_size: u64,
    row_group_index: u32,
    timestamp_column_index: u32,
) -> i64 {
    let env = &mut env;
    let res = (|| -> ParquetResult<i64> {
        if decoder.is_null() {
            return Err(fmt_err!(InvalidLayout, "decoder pointer is null"));
        }
        if file_ptr.is_null() {
            return Err(fmt_err!(InvalidLayout, "file pointer is null"));
        }

        let decoder = unsafe { &*decoder };
        decoder.row_group_min_timestamp(
            file_ptr,
            file_size,
            row_group_index,
            timestamp_column_index,
        )
    })();

    match res {
        Ok(ts) => ts,
        Err(mut err) => {
            err.add_context(format!(
                "could not get min timestamp for row group {row_group_index}"
            ));
            err.add_context("error in PartitionDecoder.rowGroupMinTimestamp");
            err.into_cairo_exception().throw(env)
        }
    }
}

#[no_mangle]
#[allow(clippy::not_unsafe_ptr_arg_deref)]
pub extern "system" fn Java_io_questdb_griffin_engine_table_parquet_ParquetFileDecoder_rowGroupMaxTimestamp(
    mut env: JNIEnv,
    _class: JClass,
    decoder: *const ParquetDecoder,
    file_ptr: *const u8,
    file_size: u64,
    row_group_index: u32,
    timestamp_column_index: u32,
) -> i64 {
    let env = &mut env;
    let res = (|| -> ParquetResult<i64> {
        if decoder.is_null() {
            return Err(fmt_err!(InvalidLayout, "decoder pointer is null"));
        }
        if file_ptr.is_null() {
            return Err(fmt_err!(InvalidLayout, "file pointer is null"));
        }

        let decoder = unsafe { &*decoder };
        decoder.row_group_max_timestamp(
            file_ptr,
            file_size,
            row_group_index,
            timestamp_column_index,
        )
    })();

    match res {
        Ok(ts) => ts,
        Err(mut err) => {
            err.add_context(format!(
                "could not get max timestamp for row group {row_group_index}"
            ));
            err.add_context("error in PartitionDecoder.rowGroupMaxTimestamp");
            err.into_cairo_exception().throw(env)
        }
    }
}

// See PartitionDecoder for more info on the returned value format.
#[no_mangle]
#[allow(clippy::not_unsafe_ptr_arg_deref)]
pub extern "system" fn Java_io_questdb_griffin_engine_table_parquet_ParquetFileDecoder_findRowGroupByTimestamp(
    mut env: JNIEnv,
    _class: JClass,
    decoder: *const ParquetDecoder,
    file_ptr: *const u8,
    file_size: u64,
    timestamp: i64,
    row_lo: usize,
    row_hi: usize,
    timestamp_index: u32,
) -> u64 {
    let env = &mut env;
    let res = (|| -> ParquetResult<u64> {
        if decoder.is_null() {
            return Err(fmt_err!(InvalidLayout, "decoder pointer is null"));
        }
        if file_ptr.is_null() {
            return Err(fmt_err!(InvalidLayout, "file pointer is null"));
        }

        let decoder = unsafe { &*decoder };
        decoder.find_row_group_by_timestamp(
            file_ptr,
            file_size,
            timestamp,
            row_lo,
            row_hi,
            timestamp_index,
        )
    })();

    match res {
        Ok(row_group_index) => row_group_index,
        Err(mut err) => {
            err.add_context(format!("could not find row group by timestamp {timestamp}"));
            err.add_context("error in PartitionDecoder.findRowGroupByTimestamp");
            err.into_cairo_exception().throw(env)
        }
    }
}

#[no_mangle]
pub extern "system" fn Java_io_questdb_griffin_engine_table_parquet_ParquetFileDecoder_columnCountOffset(
    _env: JNIEnv,
    _class: JClass,
) -> usize {
    offset_of!(ParquetDecoder, col_count)
}

#[no_mangle]
pub extern "system" fn Java_io_questdb_griffin_engine_table_parquet_ParquetFileDecoder_rowCountOffset(
    _env: JNIEnv,
    _class: JClass,
) -> usize {
    offset_of!(ParquetDecoder, row_count)
}

#[no_mangle]
pub extern "system" fn Java_io_questdb_griffin_engine_table_parquet_ParquetFileDecoder_rowGroupCountOffset(
    _env: JNIEnv,
    _class: JClass,
) -> usize {
    offset_of!(ParquetDecoder, row_group_count)
}

#[no_mangle]
pub extern "system" fn Java_io_questdb_griffin_engine_table_parquet_ParquetFileDecoder_rowGroupSizesPtrOffset(
    _env: JNIEnv,
    _class: JClass,
) -> usize {
    offset_of!(ParquetDecoder, row_group_sizes_ptr)
}

#[no_mangle]
pub extern "system" fn Java_io_questdb_griffin_engine_table_parquet_ParquetFileDecoder_timestampIndexOffset(
    _env: JNIEnv,
    _class: JClass,
) -> usize {
    offset_of!(ParquetDecoder, timestamp_index)
}

#[no_mangle]
pub extern "system" fn Java_io_questdb_griffin_engine_table_parquet_ParquetFileDecoder_columnsPtrOffset(
    _env: JNIEnv,
    _class: JClass,
) -> usize {
    offset_of!(ParquetDecoder, columns_ptr)
}

#[no_mangle]
pub extern "system" fn Java_io_questdb_griffin_engine_table_parquet_ParquetFileDecoder_columnRecordTypeOffset(
    _env: JNIEnv,
    _class: JClass,
) -> usize {
    offset_of!(ColumnMeta, column_type)
}

#[no_mangle]
pub extern "system" fn Java_io_questdb_griffin_engine_table_parquet_ParquetFileDecoder_columnRecordNamePtrOffset(
    _env: JNIEnv,
    _class: JClass,
) -> usize {
    offset_of!(ColumnMeta, name_ptr)
}

#[no_mangle]
pub extern "system" fn Java_io_questdb_griffin_engine_table_parquet_ParquetFileDecoder_columnRecordNameSizeOffset(
    _env: JNIEnv,
    _class: JClass,
) -> usize {
    offset_of!(ColumnMeta, name_size)
}

#[no_mangle]
pub extern "system" fn Java_io_questdb_griffin_engine_table_parquet_ParquetFileDecoder_columnIdsOffset(
    _env: JNIEnv,
    _class: JClass,
) -> usize {
    offset_of!(ColumnMeta, id)
}

#[no_mangle]
pub extern "system" fn Java_io_questdb_griffin_engine_table_parquet_ParquetFileDecoder_columnRecordSize(
    _env: JNIEnv,
    _class: JClass,
) -> usize {
    size_of::<ColumnMeta>()
}

#[no_mangle]
#[allow(clippy::not_unsafe_ptr_arg_deref, clippy::too_many_arguments)]
pub extern "system" fn Java_io_questdb_griffin_engine_table_parquet_ParquetFileDecoder_prefetchRowGroupRange(
    _env: JNIEnv,
    _class: JClass,
    decoder: *const ParquetDecoder,
    file_ptr: *const u8,
    file_size: u64,
    columns: *const (ParquetColumnIndex, ColumnType),
    column_count: u32,
    rg_lo: i32,
    rg_hi: i32,
    max_bytes: i64,
    is_backward: jni::sys::jboolean,
) -> i64 {
    if decoder.is_null()
        || file_ptr.is_null()
        || file_size == 0
        || columns.is_null()
        || column_count == 0
        || rg_lo < 0
        || rg_hi <= rg_lo
        || max_bytes <= 0
    {
        return 0;
    }
    let Ok(file_len) = usize::try_from(file_size) else {
        return 0;
    };
    if file_len > isize::MAX as usize {
        return 0;
    }
    let col_len = column_count as usize;
    if !col_len
        .checked_mul(size_of::<(ParquetColumnIndex, ColumnType)>())
        .is_some_and(|n| n <= isize::MAX as usize)
    {
        return 0;
    }
    let Ok(cap) = usize::try_from(max_bytes) else {
        return 0;
    };
    // SAFETY: Java passes a live decoder, mapped file slice, and `column_count` column pairs,
    // both verified to stay within `isize::MAX` bytes.
    let decoder = unsafe { &*decoder };
    let file_data = unsafe { slice::from_raw_parts(file_ptr, file_len) };
    let cols = unsafe { slice::from_raw_parts(columns, col_len) };
    let planned = prefetch_mmap_rg_range(
        file_data,
        rg_lo as usize,
        rg_hi as usize,
        decoder.row_group_count as usize,
        is_backward != 0,
        cols,
        cap,
        |rg, col| {
            decoder
                .metadata
                .row_groups
                .get(rg)?
                .columns()
                .get(col)
                .map(|m| m.byte_range())
        },
    );
    planned as i64
}

#[no_mangle]
pub extern "system" fn Java_io_questdb_griffin_engine_table_parquet_ParquetFileDecoder_unusedBytesOffset(
    _env: JNIEnv,
    _class: JClass,
) -> usize {
    offset_of!(ParquetDecoder, unused_bytes)
}
