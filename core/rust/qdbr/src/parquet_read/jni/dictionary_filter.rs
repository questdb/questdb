use crate::allocator::QdbAllocator;
use crate::kernel::expr::state::State;
use crate::parquet::error::{fmt_err, ParquetResult};
use crate::parquet_metadata::jni::reader::JniParquetMetaReader;
use crate::parquet_read::column_chunk::FileExtents;
use crate::parquet_read::dictionary_filter::{
    Chunks, Claim, DictionaryFilter, FilterChunk, RfDictFilterDesc,
};
use crate::parquet_read::jni::partition_decoder::PmCall;
use crate::parquet_read::jni::validate_jni_column_types;
use crate::parquet_read::parquet_meta_decode::{
    filter_chunk, filter_chunk_for_rf, ColumnChunkSource,
};
use crate::parquet_read::row_groups::{file_source_of, FileSource, ParquetColumnIndex};
use crate::parquet_read::{DecodeContext, ParquetDecoder};
use jni::objects::JClass;
use jni::JNIEnv;
use qdb_core::col_type::ColumnType;
use std::slice;

/// The index of a column that the file lacks, whose rows are NULL.
const ABSENT: ParquetColumnIndex = -1;

#[no_mangle]
pub extern "system" fn Java_io_questdb_griffin_engine_table_parquet_ParquetDictionaryFilter_create(
    mut env: JNIEnv,
    _class: JClass,
    allocator: *const QdbAllocator,
) -> *mut DictionaryFilter {
    match unsafe { allocator.as_ref() } {
        Some(allocator) => Box::into_raw(Box::new(DictionaryFilter::new(allocator))),
        None => fmt_err!(InvalidLayout, "allocator pointer is null")
            .into_cairo_exception()
            .throw(&mut env),
    }
}

#[no_mangle]
pub extern "system" fn Java_io_questdb_griffin_engine_table_parquet_ParquetDictionaryFilter_destroy(
    _env: JNIEnv,
    _class: JClass,
    filter: *mut DictionaryFilter,
) {
    if !filter.is_null() {
        drop(unsafe { Box::from_raw(filter) });
    }
}

#[no_mangle]
pub extern "system" fn Java_io_questdb_griffin_engine_table_parquet_ParquetDictionaryFilter_forgetChunks(
    _env: JNIEnv,
    _class: JClass,
    filter: *mut DictionaryFilter,
) {
    // SAFETY: the driver of the filter owns it.
    if let Some(filter) = unsafe { filter.as_mut() } {
        filter.forget_chunks();
    }
}

/// Writes the rows that the last test left, see [`DictionaryFilter::list_rows`], to `target`,
/// which has room for all of them.
#[no_mangle]
pub extern "system" fn Java_io_questdb_griffin_engine_table_parquet_ParquetDictionaryFilter_listRows(
    _env: JNIEnv,
    _class: JClass,
    filter: *const DictionaryFilter,
    first: i32,
    is_descending: bool,
    target: *mut u32,
) {
    // SAFETY: the driver of the filter owns it.
    if let (Some(filter), Ok(first)) = (unsafe { filter.as_ref() }, usize::try_from(first)) {
        let count = filter.applied().count as usize;
        if !target.is_null() {
            // SAFETY: Java passes room for the rows, which nothing else uses meanwhile.
            let target = unsafe { slice::from_raw_parts_mut(target, count) };
            filter.list_rows(first, is_descending, target);
        }
    }
}

/// Tests the filter of `state` for the rows `[row_lo, row_hi)` of a row group whose metadata a
/// `_pm` file has, see [`DictionaryFilter::apply`], through the progress of `ctx`. For a file
/// without a mapping, whose address is null, it may tell the owner of the extents what to read
/// before the same call goes on. `columns` holds the index in the file and the
/// type of each column of the scan: [`ABSENT`] for one that is NULL, a smaller index for one
/// whose pages do not tell its values.
#[no_mangle]
#[allow(clippy::too_many_arguments)]
pub extern "system" fn Java_io_questdb_griffin_engine_table_parquet_ParquetDictionaryFilter_applyPartition(
    mut env: JNIEnv,
    _class: JClass,
    filter: *mut DictionaryFilter,
    state: *mut State,
    ctx: *mut DecodeContext,
    parquet_file_ptr: *const u8,
    parquet_file_size: u64,
    parquet_meta_reader_ptr: *const JniParquetMetaReader,
    columns: *const (ParquetColumnIndex, ColumnType),
    column_count: u32,
    consumed_bits: *const u64,
    consumed_bits_len: u32,
    row_group_index: u32,
    row_lo: u32,
    row_hi: u32,
    share: i64,
    initial_kept_ptr: *const u64,
    initial_kept_count: i32,
) {
    let result = PmCall::of(
        ctx,
        parquet_file_ptr,
        parquet_file_size,
        parquet_meta_reader_ptr,
        columns,
        column_count,
    )
    .and_then(|call| {
        let PmCall {
            ctx,
            source,
            parquet_meta_reader,
            meta_source_id,
            col_pairs,
        } = call;
        // SAFETY: the driver of the filter owns both, and the decode context.
        let (filter, state) = unsafe { both(filter, state) }?;
        let consumed = unsafe { consumed_slice(consumed_bits, consumed_bits_len) }?;
        let row_count = (row_hi as usize).saturating_sub(row_lo as usize);
        let initial_kept =
            unsafe { initial_kept_slice(initial_kept_ptr, initial_kept_count, row_count) }?;
        let mut claim = Claim {
            state,
            row_group: row_group_index as usize,
            rows: row_lo as usize..row_hi as usize,
            share: share as usize,
        };
        let extents = match source {
            ColumnChunkSource::Extents(extents) => Some(extents),
            _ => None,
        };
        let gap_bytes = extents.map_or(0, FileExtents::gap_bytes);
        let page_index_ptr = ctx.page_index;
        let mut chunks = chunks_of(ctx, gap_bytes)?;
        let result = filter.apply_with_initial_kept(
            &mut claim,
            &mut chunks,
            column_count,
            initial_kept,
            |column| {
                find(col_pairs, column, |index, ty| {
                    let row_group = row_group_index as usize;
                    let offset_index = if !page_index_ptr.is_null() {
                        parquet_meta_reader
                            .row_group(row_group)
                            .ok()
                            .and_then(|rg| {
                                let rg_rows = rg.num_rows() as usize;
                                let c = rg.column_chunk(index as usize).ok()?;
                                // SAFETY: caller keeps page_index alive for this JNI call.
                                let pi = unsafe { &*page_index_ptr };
                                match source {
                                    ColumnChunkSource::File(file_data) => pi
                                        .get_or_load_offset_index_from_file(
                                            row_group,
                                            index as usize,
                                            file_data,
                                            c.byte_range_start,
                                            c.total_compressed,
                                            rg_rows,
                                        ),
                                    ColumnChunkSource::Extents(_) => {
                                        pi.get_cached_offset_index(row_group, index as usize)
                                    }
                                    ColumnChunkSource::Buffers(_) => None,
                                }
                            })
                    } else {
                        None
                    };
                    Ok(
                        filter_chunk(source, parquet_meta_reader, index, ty, row_group)?
                            .with_source_id(meta_source_id)
                            .with_consumed(is_column_consumed(consumed, column))
                            .with_offset_index(offset_index)
                            // SAFETY: caller keeps page_index alive for this JNI call.
                            .with_borrowed_page_index(unsafe { page_index_ptr.as_ref() }),
                    )
                })
            },
        );
        if let Some(extents) = extents {
            extents.set_missing(chunks.missing);
        }
        result
    });
    if let Err(mut error) = result {
        error.add_context(format!("could not filter row group {row_group_index}"));
        error.into_cairo_exception().throw(&mut env)
    }
}

/// Tests one or more published single-key [`RuntimeFilter`]s against the RLE dictionaries of a
/// `_pm`-backed Parquet partition row group, across both `mmap` and explicit `io`/`direct_io`.
#[no_mangle]
#[allow(clippy::too_many_arguments)]
pub extern "system" fn Java_io_questdb_griffin_engine_table_parquet_ParquetDictionaryFilter_applyPartitionRf(
    mut env: JNIEnv,
    _class: JClass,
    filter: *mut DictionaryFilter,
    rf_filters_ptr: *const RfDictFilterDesc,
    rf_filter_count: i32,
    ctx: *mut DecodeContext,
    parquet_file_ptr: *const u8,
    parquet_file_size: u64,
    parquet_meta_reader_ptr: *const JniParquetMetaReader,
    columns: *const (ParquetColumnIndex, ColumnType),
    column_count: u32,
    consumed_bits: *const u64,
    consumed_bits_len: u32,
    row_group_index: u32,
    row_lo: u32,
    row_hi: u32,
) {
    let result = PmCall::of(
        ctx,
        parquet_file_ptr,
        parquet_file_size,
        parquet_meta_reader_ptr,
        columns,
        column_count,
    )
    .and_then(|call| {
        let PmCall {
            ctx,
            source,
            parquet_meta_reader,
            meta_source_id,
            col_pairs,
        } = call;
        if filter.is_null() || !filter.is_aligned() {
            return Err(fmt_err!(
                InvalidLayout,
                "filter pointer is null or misaligned"
            ));
        }
        // SAFETY: the driver owns `filter`, alignment checked above, and keeps every RF handle alive for this call.
        let filter = unsafe { &mut *filter };
        let rf_filters = unsafe { rf_dict_filters_slice(rf_filters_ptr, rf_filter_count) }?;
        let consumed = unsafe { consumed_slice(consumed_bits, consumed_bits_len) }?;
        let extents = match source {
            ColumnChunkSource::Extents(extents) => Some(extents),
            _ => None,
        };
        let gap_bytes = extents.map_or(0, FileExtents::gap_bytes);
        let page_index_ptr = ctx.page_index;
        let mut chunks = chunks_of(ctx, gap_bytes)?;
        let result = filter.apply_runtime_filters(
            rf_filters,
            row_group_index as usize,
            row_lo as usize..row_hi as usize,
            &mut chunks,
            column_count,
            |column| {
                find(col_pairs, column, |index, ty| {
                    let row_group = row_group_index as usize;
                    let offset_index = if !page_index_ptr.is_null() {
                        parquet_meta_reader
                            .row_group(row_group)
                            .ok()
                            .and_then(|rg| {
                                let rg_rows = rg.num_rows() as usize;
                                let c = rg.column_chunk(index as usize).ok()?;
                                // SAFETY: caller keeps page_index alive for this JNI call.
                                let pi = unsafe { &*page_index_ptr };
                                match source {
                                    ColumnChunkSource::File(file_data) => pi
                                        .get_or_load_offset_index_from_file(
                                            row_group,
                                            index as usize,
                                            file_data,
                                            c.byte_range_start,
                                            c.total_compressed,
                                            rg_rows,
                                        ),
                                    ColumnChunkSource::Extents(_) => {
                                        pi.get_cached_offset_index(row_group, index as usize)
                                    }
                                    ColumnChunkSource::Buffers(_) => None,
                                }
                            })
                    } else {
                        None
                    };
                    Ok(
                        filter_chunk_for_rf(source, parquet_meta_reader, index, ty, row_group)?
                            .with_source_id(meta_source_id)
                            .with_consumed(is_column_consumed(consumed, column))
                            .with_offset_index(offset_index)
                            // SAFETY: caller keeps page_index alive for this JNI call.
                            .with_borrowed_page_index(unsafe { page_index_ptr.as_ref() }),
                    )
                })
            },
        );
        if let Some(extents) = extents {
            extents.set_missing(chunks.missing);
        }
        result
    });
    if let Err(mut error) = result {
        error.add_context(format!("could not rf-filter row group {row_group_index}"));
        error.into_cairo_exception().throw(&mut env)
    }
}

/// As `applyPartition`, for the file of `decoder`, whose footer has the metadata.
#[no_mangle]
#[allow(clippy::too_many_arguments)]
pub extern "system" fn Java_io_questdb_griffin_engine_table_parquet_ParquetDictionaryFilter_applyFile(
    mut env: JNIEnv,
    _class: JClass,
    filter: *mut DictionaryFilter,
    state: *mut State,
    decoder: *const ParquetDecoder,
    ctx: *mut DecodeContext,
    columns: *const (ParquetColumnIndex, ColumnType),
    column_count: u32,
    consumed_bits: *const u64,
    consumed_bits_len: u32,
    row_group_index: u32,
    row_lo: u32,
    row_hi: u32,
    share: i64,
    initial_kept_ptr: *const u64,
    initial_kept_count: i32,
) {
    let run = || -> ParquetResult<()> {
        // SAFETY: the driver of the filter owns the three, and the decoder outlives the call.
        let (filter, state) = unsafe { both(filter, state) }?;
        let (decoder, ctx) = unsafe { (decoder.as_ref(), ctx.as_mut()) };
        let (Some(decoder), Some(ctx)) = (decoder, ctx) else {
            return Err(fmt_err!(InvalidLayout, "decoder pointer is null"));
        };
        if columns.is_null() {
            return Err(fmt_err!(InvalidLayout, "columns pointer is null"));
        }
        // SAFETY: Java passes `column_count` pairs.
        let columns = unsafe { slice::from_raw_parts(columns, column_count as usize) };
        validate_jni_column_types(columns)?;
        let consumed = unsafe { consumed_slice(consumed_bits, consumed_bits_len) }?;
        let row_count = (row_hi as usize).saturating_sub(row_lo as usize);
        let initial_kept =
            unsafe { initial_kept_slice(initial_kept_ptr, initial_kept_count, row_count) }?;
        let mut claim = Claim {
            state,
            row_group: row_group_index as usize,
            rows: row_lo as usize..row_hi as usize,
            share: share as usize,
        };
        let source = file_source_of(ctx)?;
        let extents = match source {
            FileSource::Extents(extents) => Some(extents),
            FileSource::File(_) => None,
        };
        let gap_bytes = extents.map_or(0, FileExtents::gap_bytes);
        let mut chunks = chunks_of(ctx, gap_bytes)?;
        let result = filter.apply_with_initial_kept(
            &mut claim,
            &mut chunks,
            column_count,
            initial_kept,
            |column| {
                find(columns, column, |index, ty| {
                    Ok(decoder
                        .filter_chunk_from_source(source, index, ty, row_group_index, row_hi)?
                        .with_consumed(is_column_consumed(consumed, column)))
                })
            },
        );
        if let Some(extents) = extents {
            extents.set_missing(chunks.missing);
        }
        result
    };
    if let Err(mut error) = run() {
        error.add_context(format!("could not filter row group {row_group_index}"));
        error.into_cairo_exception().throw(&mut env)
    }
}

/// Tests one or more published single-key [`RuntimeFilter`]s against the RLE dictionaries of
/// `decoder`'s Parquet file (`read_parquet()`), whose footer holds the metadata.
#[no_mangle]
#[allow(clippy::too_many_arguments)]
pub extern "system" fn Java_io_questdb_griffin_engine_table_parquet_ParquetDictionaryFilter_applyFileRf(
    mut env: JNIEnv,
    _class: JClass,
    filter: *mut DictionaryFilter,
    rf_filters_ptr: *const RfDictFilterDesc,
    rf_filter_count: i32,
    decoder: *const ParquetDecoder,
    ctx: *mut DecodeContext,
    columns: *const (ParquetColumnIndex, ColumnType),
    column_count: u32,
    consumed_bits: *const u64,
    consumed_bits_len: u32,
    row_group_index: u32,
    row_lo: u32,
    row_hi: u32,
) {
    let run = || -> ParquetResult<()> {
        if filter.is_null() || !filter.is_aligned() {
            return Err(fmt_err!(
                InvalidLayout,
                "filter pointer is null or misaligned"
            ));
        }
        // SAFETY: the driver owns `filter` and `ctx`, keeps `decoder` and every RF handle alive.
        let filter = unsafe { &mut *filter };
        let (decoder, ctx) = unsafe { (decoder.as_ref(), ctx.as_mut()) };
        let (Some(decoder), Some(ctx)) = (decoder, ctx) else {
            return Err(fmt_err!(InvalidLayout, "decoder pointer is null"));
        };
        if columns.is_null() {
            return Err(fmt_err!(InvalidLayout, "columns pointer is null"));
        }
        // SAFETY: Java passes `column_count` pairs.
        let columns = unsafe { slice::from_raw_parts(columns, column_count as usize) };
        validate_jni_column_types(columns)?;
        let rf_filters = unsafe { rf_dict_filters_slice(rf_filters_ptr, rf_filter_count) }?;
        let consumed = unsafe { consumed_slice(consumed_bits, consumed_bits_len) }?;
        let source = file_source_of(ctx)?;
        let extents = match source {
            FileSource::Extents(extents) => Some(extents),
            FileSource::File(_) => None,
        };
        let gap_bytes = extents.map_or(0, FileExtents::gap_bytes);
        let mut chunks = chunks_of(ctx, gap_bytes)?;
        let result = filter.apply_runtime_filters(
            rf_filters,
            row_group_index as usize,
            row_lo as usize..row_hi as usize,
            &mut chunks,
            column_count,
            |column| {
                find(columns, column, |index, ty| {
                    Ok(decoder
                        .filter_chunk_from_source_for_rf(
                            source,
                            index,
                            ty,
                            row_group_index,
                            row_hi,
                        )?
                        .with_consumed(is_column_consumed(consumed, column)))
                })
            },
        );
        if let Some(extents) = extents {
            extents.set_missing(chunks.missing);
        }
        result
    };
    if let Err(mut error) = run() {
        error.add_context(format!("could not rf-filter row group {row_group_index}"));
        error.into_cairo_exception().throw(&mut env)
    }
}

/// # Safety
/// Each pointer is null or that of a live object that nothing else uses for `'a`.
unsafe fn both<'a>(
    filter: *mut DictionaryFilter,
    state: *mut State,
) -> ParquetResult<(&'a mut DictionaryFilter, &'a mut State)> {
    // SAFETY: forwarded to the caller.
    match unsafe { (filter.as_mut(), state.as_mut()) } {
        (Some(filter), Some(state)) => Ok((filter, state)),
        _ => Err(fmt_err!(InvalidLayout, "filter pointer is null")),
    }
}

/// The chunks that the tests of a claim read through the progress of `ctx`.
fn chunks_of(ctx: &mut DecodeContext, gap_bytes: usize) -> ParquetResult<Chunks<'_>> {
    // SAFETY: the owner of the progress sets it for the call and keeps it meanwhile; it is an
    // allocation of its own.
    let progress = unsafe { ctx.progress.as_mut() }
        .ok_or_else(|| fmt_err!(InvalidLayout, "dictionary filter without a decode progress"))?;
    ctx.missing.clear();
    Ok(Chunks { progress, gap_bytes, missing: &mut ctx.missing })
}

unsafe fn rf_dict_filters_slice<'a>(
    ptr: *const RfDictFilterDesc,
    count: i32,
) -> ParquetResult<&'a [RfDictFilterDesc]> {
    if count < 0 {
        return Err(fmt_err!(
            InvalidLayout,
            "negative rf filter count {}",
            count
        ));
    }
    if count == 0 {
        return Ok(&[]);
    }
    if ptr.is_null() || !ptr.is_aligned() {
        return Err(fmt_err!(
            InvalidLayout,
            "rf filters pointer is null or misaligned"
        ));
    }
    // SAFETY: caller guarantees `count` initialized `RfDictFilterDesc` entries at `ptr`.
    Ok(unsafe { slice::from_raw_parts(ptr, count as usize) })
}

/// # Safety
/// `bits` is null when `len == 0`, or points to `len` initialized `u64` words.
unsafe fn consumed_slice<'a>(bits: *const u64, len: u32) -> ParquetResult<&'a [u64]> {
    if len == 0 {
        return Ok(&[]);
    }
    if bits.is_null() || !bits.is_aligned() {
        return Err(fmt_err!(
            InvalidLayout,
            "consumed column bits pointer is null or misaligned"
        ));
    }
    // SAFETY: forwarded to the caller.
    Ok(unsafe { slice::from_raw_parts(bits, len as usize) })
}

/// # Safety
/// When non-null, `bits` points to `row_count.div_ceil(64)` initialized `u64` words.
unsafe fn initial_kept_slice<'a>(
    bits: *const u64,
    kept_count: i32,
    row_count: usize,
) -> ParquetResult<Option<(&'a [u64], usize)>> {
    if bits.is_null() {
        return Ok(None);
    }
    if kept_count < 0 {
        return Err(fmt_err!(
            InvalidLayout,
            "negative initial_kept_count {}",
            kept_count
        ));
    }
    if !bits.is_aligned() {
        return Err(fmt_err!(
            InvalidLayout,
            "initial kept bits pointer is misaligned"
        ));
    }
    let words = row_count.div_ceil(64);
    // SAFETY: forwarded to the caller.
    Ok(Some((
        unsafe { slice::from_raw_parts(bits, words) },
        kept_count as usize,
    )))
}

fn is_column_consumed(consumed_bits: &[u64], column: u32) -> bool {
    if consumed_bits.is_empty() {
        return true;
    }
    let idx = (column as usize) >> 6;
    let bit = 1u64 << (column & 63);
    consumed_bits.get(idx).is_some_and(|&word| word & bit != 0)
}

/// The chunk of column `column` of the scan, which `chunk` finds by its index in the file.
fn find<'c>(
    columns: &[(ParquetColumnIndex, ColumnType)],
    column: u32,
    chunk: impl FnOnce(ParquetColumnIndex, ColumnType) -> ParquetResult<FilterChunk<'c>>,
) -> ParquetResult<FilterChunk<'c>> {
    match columns.get(column as usize) {
        Some(&(ABSENT, _)) => Ok(FilterChunk::Null),
        Some(&(index, ty)) if index >= 0 => chunk(index, ty),
        _ => Ok(FilterChunk::Unusable),
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use std::ptr::null;

    #[test]
    fn rf_dict_filters_slice_rejects_hostile_inputs() {
        // Negative count must be rejected (prevents u32 wrap-around OOB read).
        assert!(unsafe { rf_dict_filters_slice(null(), -1) }.is_err());
        // Positive count with null pointer must be rejected.
        assert!(unsafe { rf_dict_filters_slice(null(), 1) }.is_err());
        // Positive count with misaligned pointer must be rejected.
        let buf = [0u8; 64];
        let misaligned = unsafe { buf.as_ptr().add(1) as *const RfDictFilterDesc };
        assert!(!misaligned.is_aligned());
        assert!(unsafe { rf_dict_filters_slice(misaligned, 1) }.is_err());
        // Zero count with null pointer is valid and returns empty slice.
        assert!(unsafe { rf_dict_filters_slice(null(), 0) }
            .unwrap()
            .is_empty());
    }
}
